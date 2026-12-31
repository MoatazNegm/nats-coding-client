#!/usr/bin/env python3
"""supervisor_runner (coder client 1.6): the go-ahead gate. Used as QNX_RUNNER, it makes sure that no coder starts on
a task before the master's go-ahead (plan sections 7, 13.1, 14.1), and hands the task to the client supervisor (the
AI agent of this node) only then. Called by the client as CMD <task_dir>, for one task:

1. Checks the slice against the supervisor's records (client_records seen): exhausted -> sends the status
   `exhausted` and ends the task with no result; given_up -> ends it with no result (its code is sent again).
2. Claims: records the event `claim`, then sends the status `claim` through the running client (the same request
   files as `./app.sh status TASK claim`). Starts nothing.
3. Waits for tasks/<id>/go.json (the client writes it when the master's `go` notice comes). While the master is up
   (`health`: master_down false) it sends `claim` again every 10 minutes; after 30 minutes with no go it records
   `claim_timeout`, sends the status `claim_timeout` and ends the task with no result (a refusal: no failure counts).
   While the master is down (no `alive` for 65 minutes) the 30 minutes do not run out: it waits up to the task's hard
   limit (QNX_TASK_TIMEOUT, 6 hours), then ends with claim_timeout. When the master comes back, `claim` goes again
   at once and the 30 minutes start again. A withdraw or drop makes the client stop this runner at once.
   (1.6.7) The handshake: the client keeps sending the claim by itself (every 2 minutes) until the master's receipt
   (`got`, tasks/<id>/got.json); the 30 minutes start only once the master has confirmed the claim, so a claim lost on
   the way never runs out as a missing go.
4. On go: writes tasks/<id>/handoff.json {task_id, slice, round, repo_dir, base, go_at, task_dir, run, deadline,
   seen}, runs QNX_SUPERVISOR_CMD TASK_ID HANDOFF_PATH when set (the operator's command that wakes the supervisor;
   never required) and waits for the supervisor's answer in the task directory:
   - result.json {"outcome": "pass", "steps": [...], "findings": [...]} (the form every runner writes; only `pass`:
     the hand-over of a finished change): exit 0, and the client scans the change and opens the pull request.
     (1.6.0) Right before that the gate sends the done stats as the status done:m<MODEL>:e<EFFORT>:k<KTOKENS>:s<SECONDS>,
     from done.json {"model", "effort", "ktokens", "seconds"} next to result.json (written first, by
     `records totals --slice S --out <task_dir>/done.json`), else from the records (`records totals`).
   - giveup.json {"code": "exhausted" | "drop:ambiguous" | "not_reproducible" | "split"}: the status of that code is sent and the task ends with no
     result, as a refused one.
   Write either one whole (write a .tmp file, then rename it). No answer by the hard limit: the client stops this
   runner (runner_timeout).

Ending a task with no result: refused.json {"code": C} in the task directory and exit 0 (client.py REFUSALS).
Exit codes: 0 (result.json or refused.json is there), 2 a bad call, 4 the supervisor's answer is not of the agreed
form (the client sends error/runner_failed and publishes nothing), 5 the hard limit passed (only when the client
did not stop it first), 6 the client that started this runner is gone. Times can be made short for tests
(--claim-every, --claim-timeout, --poll, --limit, --margin). The runner's own log: tasks/<id>/runner.log."""
import argparse, json, os, secrets, shlex, subprocess, sys, time
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from qnx_common import ID_RE, Refused, now, read_json, write_json  # noqa: E402
import client_records as cr                                                   # noqa: E402
import client                                                                 # noqa: E402  (health, ask_running)

GIVEUP = ("exhausted", "drop:ambiguous", "not_reproducible", "split")   # the supervisor's own end of a task (plan 7, 6.2;
                                                                # 1.6.6: the problem is not reproducible, twice)
STALE = ("handoff.json", "result.json", "giveup.json", "refused.json", "done.json")   # of an earlier run (a restart)
HARD_LIMIT = 21600                            # plan 14.1: 6 hours, when the client does not say (QNX_TASK_TIMEOUT)


class Gate:
    def __init__(self, a):
        self.a = a
        self.td = os.path.abspath(a.task_dir)
        self.tid = os.path.basename(self.td)
        tasks = os.path.dirname(self.td)
        if not ID_RE.fullmatch(self.tid) or os.path.basename(tasks) != "tasks" or not os.path.isdir(self.td):
            raise Refused("bad_task_dir", "CMD <state dir>/tasks/<task id>")
        if os.environ.get("QNX_TASK_ID", self.tid) != self.tid:
            raise Refused("bad_task_dir", "QNX_TASK_ID names another task")
        self.sd = os.path.dirname(tasks)
        self.slice = cr.slice_of(self.tid)
        m = cr.ROUND_RE.search(self.tid)
        self.round = int(m.group(1)) if m and m.start() > 0 else None
        self.limit = a.limit if a.limit is not None else float(os.environ.get("QNX_TASK_TIMEOUT") or HARD_LIMIT)
        self.margin = a.margin if a.margin is not None else max(5.0, min(120.0, self.limit * 0.02))
        self.t0 = time.monotonic()
        self.ppid = os.getppid()
        self.wake_proc = None

    # ---------- small helpers ----------
    def f(self, name):
        return os.path.join(self.td, name)

    def log(self, *words):
        with open(self.f("runner.log"), "a") as fh:
            fh.write("%s %s\n" % (time.strftime("%H:%M:%S"), " ".join(str(w) for w in words)))

    def rec(self, cmd, **kw):
        """One record of the supervisor's records (client_records), in this process; a refusal is logged, never fatal."""
        a = argparse.Namespace(**dict(dict.fromkeys(("round", "step", "model", "effort", "cause", "outcome", "kind",
                                                     "code", "note", "sql", "out")), cmd=cmd, state_dir=self.sd,
                                      slice=self.slice, **kw))
        try:
            return cr.run(a)
        except Refused as r:
            self.log("records", cmd, "refused", r.code)
            return {"ok": False, "code": r.code}

    def status(self, code, tries=1):
        """The status CODE, sent through the running client (./app.sh status uses the same request files).
        Returns the exit code of that command: 0 acknowledged, 2 refused, 3 not sent."""
        rc = 3
        for i in range(max(1, tries)):
            answered, rc, msg = client.ask_running(self.sd, {"kind": "status", "task_id": self.tid, "code": code},
                                                   wait=self.a.ask_wait)
            self.log("status", code, "->", rc, msg[:160])
            if rc != 3:
                break
            if i + 1 < tries:
                time.sleep(self.a.poll)
        return rc

    def master_down(self):
        try:
            return bool(client.health(self.sd)["master_down"])
        except Exception:
            return False

    def orphaned(self):
        return os.getppid() != self.ppid                 # the client that started this runner is gone

    def load(self, name):
        """(value, bad): value is the parsed file or None; bad is True when it is there but does not parse."""
        try:
            return read_json(self.f(name)), False
        except (OSError, ValueError):
            return None, os.path.exists(self.f(name))

    def refuse(self, code, send=True):
        """End the task with no result: the status first (a few tries), then refused.json; exit 0."""
        sent = self.status(code, tries=3) == 0 if send else False
        write_json(self.f("refused.json"), {"code": code, "status_sent": sent, "at": now()})
        self.log("task ends with no result:", code, "(status sent)" if sent else "(status NOT acknowledged)" if send else "")
        return 0

    # ---------- the steps ----------
    def run(self):
        for n in STALE:                                   # a run after a restart starts afresh (the repo is new too)
            try:
                os.remove(self.f(n))
            except FileNotFoundError:
                pass
        self.log("gate up for", self.tid, "limit %gs" % self.limit)
        seen = self.rec("seen")
        self.seen = {k: seen.get(k) for k in ("status", "next_step", "last_model", "last_effort")}
        if seen.get("status") == "given_up":              # (1.17.2) before a restart: the master may not know it yet
            gave = seen.get("gave_up")
            return self.refuse(gave, send=True) if gave in GIVEUP else self.refuse("given_up", send=False)
        if seen.get("status") == "exhausted":
            self.rec("event", kind="refused", code="exhausted")
            return self.refuse("exhausted")
        if os.path.exists(self.f("go.json")):             # the go-ahead came before a restart: no claim again
            self.log("go.json is there already: no claim, hand-over at once")
        else:
            rc = self.wait_go()
            if rc is not None:
                return rc
        return self.hand_over()

    def claim_got(self):
        """(1.6.7) True when the master confirmed this task's claim (the client wrote tasks/<id>/got.json on its got)."""
        g = read_json(self.f("got.json")) if os.path.exists(self.f("got.json")) else None
        return isinstance(g, dict) and "claim" in g

    def claim(self, first):
        self.rec("event", kind="claim", code="first" if first else "again")    # write before acting (14.2)
        return self.status("claim")

    def wait_go(self):
        """None when go.json is there; otherwise the exit code of a refusal (claim_timeout, a give-up) or 6."""
        t = time.monotonic()
        ok = self.claim(True) != 3          # 3: not sent, tried again after --retry
        start, last, tried = t, t if ok else None, t
        was_down = self.master_down()
        end = self.t0 + self.limit - self.margin           # the hard limit ends the wait, before the client stops us
        while True:
            if os.path.exists(self.f("giveup.json")):
                return self.give_up()
            if os.path.exists(self.f("go.json")):
                self.log("go")
                return None
            if self.orphaned():
                self.log("the client is gone: stop")
                return 6
            t = time.monotonic()
            if t >= end:
                self.rec("event", kind="claim_timeout", code="hard_limit")
                return self.refuse("claim_timeout")
            down = self.master_down()
            if down != was_down:
                self.log("master", "down: the wait goes on to the hard limit" if down else "up again: claim again")
            if was_down and not down:                      # the master is back: claim at once, the 30 minutes anew
                start = t
                last, tried = (t if self.claim(False) != 3 else None), t
            was_down = down
            if not self.claim_got():                       # (1.6.7) the master has not confirmed the claim (got): the
                start = t                                  # client sends it again by itself; the 30 minutes start only
            if not down:                                   # once the master has it
                if t - start >= self.a.claim_timeout:
                    self.rec("event", kind="claim_timeout", code="no_go")
                    return self.refuse("claim_timeout")
                due = (last is None and t - tried >= self.a.retry) or (last is not None and t - last >= self.a.claim_every)
                if due:
                    tried = t
                    if self.claim(False) != 3:
                        last = t
            time.sleep(self.a.poll)

    def hand_over(self):
        go = read_json(self.f("go.json")) or {}
        h = {"task_id": self.tid, "slice": self.slice, "round": self.round, "task_dir": self.td,
             "repo_dir": os.environ.get("QNX_REPO_DIR") or None, "base": os.environ.get("QNX_REPO_BASE") or None,
             "go_at": go.get("go_at"), "run": secrets.token_hex(4), "deadline": now() + int(max(0, self.limit -
                                                                                               (time.monotonic() - self.t0))),
             "seen": self.seen}
        self.rec("event", kind="handoff", code="go")
        write_json(self.f("handoff.json"), h)
        self.log("handed over to the client supervisor: handoff.json, run", h["run"])
        self.wake()
        end = self.t0 + self.limit + self.a.grace          # the client stops this runner first (runner_timeout)
        bad_since = {}
        while True:
            if self.wake_proc is not None and self.wake_proc.poll() is not None:
                self.log("wake command ended, exit", self.wake_proc.returncode)
                self.wake_proc = None
            for name, judge in (("giveup.json", self.give_up), ("result.json", self.take_result)):
                v, bad = self.load(name)
                if v is not None or bad:
                    rc = judge(v) if name == "result.json" else judge()
                    if rc is not None:
                        return rc
                    if name not in bad_since:
                        bad_since[name] = time.monotonic()
                        self.log(name, "is there but not (yet) of the agreed form: %s" % (
                            "only outcome pass hands over a change (to give up: giveup.json)" if name == "result.json"
                            else "code exhausted, drop:ambiguous, not_reproducible or split"))
                    if time.monotonic() - bad_since[name] >= self.a.settle:
                        self.log(name, "is not of the agreed form: the task ends as runner_failed")
                        return 4
            if self.orphaned():
                self.log("the client is gone: stop")
                return 6
            if time.monotonic() >= end:
                self.log("no answer from the supervisor by the hard limit")
                return 5
            time.sleep(self.a.poll)

    def take_result(self, r):
        """0 for a result of the agreed form (outcome pass, coded lists); None while it is not (it may still be written)."""
        if isinstance(r, dict) and r.get("outcome") == "pass" and set(r) <= {"outcome", "steps", "findings"} and \
                isinstance(r.get("steps", []), list) and isinstance(r.get("findings", []), list):
            self.log("result.json from the supervisor: pass; the client scans the change and opens the pull request")
            self.send_done()
            return 0
        return None

    def send_done(self):
        """(1.6.0) The done stats go to the master as the status done:m<MODEL>:e<EFFORT>:k<KTOKENS>:s<SECONDS>, right
        before the gate ends with the pass: from done.json (the supervisor writes it with `records totals --out`),
        else from the records themselves (`records totals`). With neither the pass still goes (no work is held back);
        the master then asks with done_ask and the supervisor sends the status by hand."""
        code, d, bad = None, *self.load("done.json")
        if d is not None or bad:
            try:
                code = cr.done_of(d)
            except Refused as r:
                self.log("done.json is not of the agreed form:", r.code, "(the totals of the records are used)")
        if code is None:
            t = self.rec("totals")
            code = t.get("code") if t.get("ok") else None
        if code is None:
            self.rec("event", kind="done_stats", code="missing")
            self.log("no done stats (no done.json, no records usage): the master will ask for them (done_ask)")
            return None
        self.rec("event", kind="done_stats", code=code)                    # write before acting (14.2)
        rc = self.status(code, tries=3)
        self.log("done stats", code, "sent" if rc == 0 else "NOT acknowledged (rc %d): the master will ask for them" % rc)
        return rc

    def give_up(self):
        g, _bad = self.load("giveup.json")
        code = g.get("code") if isinstance(g, dict) else None
        if code not in GIVEUP:
            return None
        self.rec("event", kind="giveup", code=code)
        return self.refuse(code)

    def wake(self):
        cmd = self.a.wake
        if not cmd:
            return
        try:
            out = open(self.f("wake.log"), "ab")
            self.wake_proc = subprocess.Popen(shlex.split(cmd) + [self.tid, self.f("handoff.json")], stdin=subprocess.DEVNULL,
                                              stdout=out, stderr=out, cwd=self.td, start_new_session=True)
            out.close()
            self.log("wake command started")
        except (OSError, ValueError) as e:
            self.log("wake command could not be started:", type(e).__name__, "(the supervisor finds handoff.json itself)")


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("task_dir")
    ap.add_argument("--limit", type=float, default=None, help="seconds: the task's hard limit (default QNX_TASK_TIMEOUT, "
                                                               "else 21600)")
    ap.add_argument("--claim-every", type=float, default=600.0, help="seconds between two claims (plan: 10 minutes)")
    ap.add_argument("--claim-timeout", type=float, default=1800.0, help="seconds with no go while the master is up "
                                                                       "(plan: 30 minutes)")
    ap.add_argument("--retry", type=float, default=30.0, help="seconds before a claim that was not sent goes again")
    ap.add_argument("--poll", type=float, default=2.0, help="seconds between two looks at the task directory")
    ap.add_argument("--margin", type=float, default=None, help="seconds before the hard limit at which a wait for go ends")
    ap.add_argument("--grace", type=float, default=30.0, help="seconds after the hard limit at which this runner ends by "
                                                             "itself (the client stops it first)")
    ap.add_argument("--settle", type=float, default=10.0, help="seconds an answer file may stay unreadable (being written)")
    ap.add_argument("--ask-wait", type=float, default=40.0, help="seconds to wait for the running client's answer")
    ap.add_argument("--wake", default=os.environ.get("QNX_SUPERVISOR_CMD", ""),
                    help="the command that wakes the supervisor: CMD TASK_ID HANDOFF_PATH (default QNX_SUPERVISOR_CMD)")
    a = ap.parse_args(argv)
    try:
        g = Gate(a)
    except Refused as r:
        print("supervisor_runner: %s" % r, file=sys.stderr)
        return 2
    try:
        return g.run()
    except Exception as e:
        g.log("stopped:", type(e).__name__, str(e)[:160])
        raise


if __name__ == "__main__":
    sys.exit(main())
