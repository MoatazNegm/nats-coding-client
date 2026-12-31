#!/usr/bin/env python3
"""client_selftest_gate (coder client 1.6): proves the go-ahead gate (tools/supervisor_runner.py used as the runner)
without a broker, in a throwaway directory. A real client (client.py) runs the task with the gate as its runner; a
fake broker keeps every status the client sends; this test plays the master (go, withdraw, drop notices) and the
client supervisor (it answers handoff.json with result.json or giveup.json). The plan's times are made short by the
gate's own options (10 minutes -> 0.4 s, 30 minutes -> 1.2 s, the 6-hour limit -> a few seconds). Prints PASS/FAIL
per step and RESULT; exit 0 or 1."""
import argparse, asyncio, json, os, shutil, subprocess, sys, time
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import qnx_common as q            # noqa: E402
import client as c                # noqa: E402
import client_records as cr       # noqa: E402
import client_selftest16 as t16   # noqa: E402  (the throwaway client, the fake broker, a signed notice)

RES = []
def step(ok, text):
    RES.append(bool(ok))
    print("%s: %s" % ("PASS" if ok else "FAIL", text), flush=True)

GATE = "%s %s --claim-every 0.4 --claim-timeout 1.2 --retry 0.3 --poll 0.05 --margin 0.8 --settle 0.4 --ask-wait 5" % (
    sys.executable, os.path.join(HERE, "supervisor_runner.py"))
WAKE = "sh -c 'cp \"$2\" \"$2.woke\"' wake"


class Run:
    """One task of one fresh client: the gate as the runner, a fake broker, this test as master and supervisor."""
    def __init__(self, d, name, tid="s-7k2q9xw4-r3", limit=8.0, master_up=True, repo=None):
        self.d = os.path.join(d, name)
        os.makedirs(self.d, mode=0o700)
        self.mkey, self.seq = q.Key(q.new_seed()[0]), q.SeqStore()
        self.cl = t16.make_client(self.d, self.mkey.pub)
        self.cl.a.runner, self.cl.a.fixer, self.cl.a.task_timeout = GATE, "off", limit
        self.cl.nc, self.cl.flush_lock = t16.FakeNC(), asyncio.Lock()
        self.tid, self.sd = tid, self.cl.dir
        self.td = os.path.join(self.sd, "tasks", tid)
        os.makedirs(self.td, mode=0o700)
        os.makedirs(os.path.join(self.td, "files"))
        self.task = {"task_id": tid, "task_hash": "a" * 64, "name": "s", "description": "s", "needs": ["api"],
                     "files": [], "expires_at": q.now() + 3600}
        if repo:
            self.task["repo"] = repo
            self.cl.repo_allow = [os.path.dirname(repo["url"])]
        q.write_json(os.path.join(self.td, "task.json"), self.task)
        self.cl.st["tasks"][tid] = {"env": {"data": self.task}}
        q.write_json(os.path.join(self.sd, "master_seen.json"), {"last_alive": q.now() - (0 if master_up else 4000)})
        self.elapsed = None

    def note(self, typ, **extra):
        return self.cl.take_notice(t16.notice(self.mkey, self.seq, self.cl.cid, typ, self.tid, **extra))

    def states(self):
        return [e["data"]["state"] for s, e in self.cl.nc.sent if s.endswith(".up.status")]

    def f(self, name):
        return os.path.join(self.td, name)

    def go(self, supervisor=None, max_s=20.0):
        async def main():
            self.cl.st["running"] = self.tid
            rl = asyncio.ensure_future(self.cl.requests_loop())
            t0 = time.monotonic()
            rt = asyncio.ensure_future(self.cl.run_task(self.tid))
            sv = asyncio.ensure_future(supervisor(self)) if supervisor else None
            try:
                await asyncio.wait_for(asyncio.shield(rt), max_s)
            finally:
                self.t_end = time.monotonic()
                self.elapsed = self.t_end - t0
                for t in (rl, sv, rt):
                    if t and not t.done():
                        t.cancel()
                for proc in self.cl.procs.values():
                    if proc.returncode is None:
                        proc.kill()
        asyncio.run(main())
        return self.cl.st["done"].get(self.tid) or {}

    async def wait_for(self, what, s=10.0):
        end = time.monotonic() + s
        while time.monotonic() < end:
            if what():
                return True
            await asyncio.sleep(0.05)
        return False

    def events(self):
        return cr.query(self.sd, "SELECT kind, code FROM events ORDER BY id")["rows"]


def answer(path, obj):
    """The supervisor writes its answer whole: a .tmp file, then a rename."""
    q.write_json(path + ".tmp", obj)
    os.replace(path + ".tmp", path)


def git(cwd, *a):
    return subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@t.invalid", "-c", "init.defaultBranch=main"] +
                          list(a), cwd=cwd, check=True, capture_output=True, text=True).stdout.strip()


def master_repo(d):
    """A master's temp repo in the lab: a local bare repository with one commit on main."""
    w, b = os.path.join(d, "work"), os.path.join(d, "repos", "master.git")
    os.makedirs(w)
    git(w, "init", "-q", "-b", "main")
    with open(os.path.join(w, "TASK.md"), "w") as f:
        f.write("make hello.txt say hello\n")
    git(w, "add", "-A")
    git(w, "commit", "-q", "-m", "slice")
    os.makedirs(os.path.dirname(b))
    git(d, "clone", "-q", "--bare", w, b)
    return {"url": b, "ref": "main", "base": git(w, "rev-parse", "HEAD")}


def test_go_handoff_result(d):
    repo = master_repo(os.path.join(d, "git"))
    r = Run(d, "go", repo=repo)
    seen = {}

    async def sup(r):
        await r.wait_for(lambda: "claim" in r.states())
        seen["before_go"] = (os.path.exists(r.f("handoff.json")), list(r.states()))
        r.note("go")
        await r.wait_for(lambda: os.path.exists(r.f("handoff.json")))
        h = q.read_json(r.f("handoff.json"))
        seen["handoff"] = h
        await r.wait_for(lambda: os.path.exists(r.f("handoff.json.woke")), 5)
        seen["woke"] = os.path.exists(r.f("handoff.json.woke"))
        with open(os.path.join(h["repo_dir"], "hello.txt"), "w") as f:     # the coder's change
            f.write("hello\n")
        answer(r.f("result.json"), {"outcome": "pass", "steps": [], "findings": []})

    os.environ["QNX_SUPERVISOR_CMD"] = WAKE           # the client hands it to the runner (client.RUNNER_PASS)
    try:
        done = r.go(sup)
    finally:
        os.environ.pop("QNX_SUPERVISOR_CMD", None)
    h = seen.get("handoff") or {}
    step(seen.get("before_go", (True, []))[0] is False and seen["before_go"][1][:2] == ["started", "claim"],
         "the gate sends claim (through the running client) and hands nothing over before the master's go")
    step(set(h) == {"task_id", "slice", "round", "repo_dir", "base", "go_at", "task_dir", "run", "deadline", "seen"} and
         h["task_id"] == r.tid and h["slice"] == "s-7k2q9xw4" and h["round"] == 3 and h["base"] == repo["base"] and
         h["repo_dir"] == os.path.join(r.td, "repo") and isinstance(h["go_at"], int) and h["seen"]["status"] == "new" and
         h["seen"]["next_step"] == 1 and h["deadline"] > q.now() and seen.get("woke"),
         "go -> handoff.json {task_id, slice, round, repo_dir, base, go_at, ...}; QNX_SUPERVISOR_CMD TASK HANDOFF is run")
    res = r.cl.st["outbox"].get(r.tid) or {}
    pulls = git(repo["url"], "for-each-ref", "--format=%(refname)", "refs/pull")
    step(done.get("outcome") == "pass" and res.get("outcome") == "pass" and (res.get("repo") or {}).get("ref") == "pull/1/head"
         and pulls == "refs/pull/1/head" and "claim_timeout" not in r.states() and os.path.exists(r.f("patch.diff")),
         "the supervisor's result.json -> the gate exits 0: the client scans the change and opens the pull request (pull/1/head)")
    ev = r.events()
    step(["claim", "first"] in ev and ["handoff", "go"] in ev and not os.path.exists(r.f("refused.json")),
         "records: the events claim and handoff (written before the status goes)")


def test_claim_timeout(d):
    r = Run(d, "timeout", limit=8.0)

    async def confirm(r):                           # (1.6.7) the master confirms the claim (got); no go follows
        await r.wait_for(lambda: "claim" in r.states())
        r.note("got", code="claim")

    done = r.go(confirm)
    st = r.states()
    seen = cr.run(argparse.Namespace(cmd="seen", state_dir=r.sd, slice=r.tid))
    ev = r.events()
    step(st[0] == "started" and st.count("claim") >= 3 and st[-1] == "claim_timeout" and 1.1 < r.elapsed < 5,
         "no go while the master is up: claim again every 10 minutes (here 0.4 s), claim_timeout after 30 (here 1.2 s)")
    step(done.get("outcome") == "refused" and done.get("code") == "claim_timeout" and not r.cl.st["outbox"] and
         not os.path.exists(r.f("handoff.json")) and seen["status"] == "new" and seen["failures"] == 0 and
         ["claim_timeout", "no_go"] in ev and ["claim", "again"] in ev,
         "claim_timeout: the client refuses the task with NO result and no failure (done as refused, nothing in the outbox)")
    r2 = Run(d, "unconfirmed", limit=3.5)
    done2 = r2.go()
    ev2 = r2.events()
    step(done2.get("code") == "claim_timeout" and ["claim_timeout", "hard_limit"] in ev2 and
         ["claim_timeout", "no_go"] not in ev2 and 2.4 < r2.elapsed < 3.4 and
         any(e["code"] == "claim" for e in r2.cl.st.get("status_out", {}).values()),
         "(1.6.7) a claim the master never confirmed (no got) never runs out as a missing go: the client keeps it to send "
         "again by itself, and only the hard limit ends the wait")


def test_master_down(d):
    r = Run(d, "down", limit=8.0, master_up=False)

    async def sup(r):
        await asyncio.sleep(2.6)                    # longer than the 30 minutes (here 1.2 s)
        r.note("go")
        await r.wait_for(lambda: os.path.exists(r.f("handoff.json")))
        answer(r.f("result.json"), {"outcome": "pass", "steps": [{"n": 1, "r": "ok"}], "findings": []})

    done = r.go(sup)
    st = r.states()
    step(done.get("outcome") == "pass" and st == ["started", "claim"] and r.elapsed > 2.5,
         "master down (no alive for 65 minutes): the wait goes past 30 minutes with no claim_timeout and no claim "
         "again; the go that comes later is handed over")
    r2 = Run(d, "down-limit", limit=3.5, master_up=False)
    done2 = r2.go()
    step(done2.get("code") == "claim_timeout" and r2.states()[-1] == "claim_timeout" and 2.4 < r2.elapsed < 3.4,
         "master down and no go: the hard limit (QNX_TASK_TIMEOUT) ends the wait, just before the client would stop "
         "the runner, as claim_timeout")
    r3 = Run(d, "back", limit=8.0, master_up=False)

    async def back(r):
        await asyncio.sleep(1.5)
        q.write_json(os.path.join(r.sd, "master_seen.json"), {"last_alive": q.now()})   # alive again
        await r.wait_for(lambda: r.states().count("claim") >= 2)
        r.note("got", code="claim")

    t0 = time.monotonic()
    done3 = r3.go(back)
    step(done3.get("code") == "claim_timeout" and r3.states().count("claim") >= 2 and time.monotonic() - t0 > 2.6,
         "the master back (alive): claim again at once, and the 30 minutes start again from then")


def test_withdraw(d):
    r = Run(d, "withdraw", limit=8.0)
    at = {}

    async def sup(r):
        await r.wait_for(lambda: "claim" in r.states())
        at["t"] = time.monotonic()
        r.note("withdraw")

    done = r.go(sup)
    step(done.get("outcome") == "withdrawn" and not r.cl.st["outbox"] and "claim_timeout" not in r.states() and
         r.t_end - at["t"] < 0.6 and r.cl.procs[r.tid].returncode is not None,
         "withdraw while the gate waits for go: the client stops it at once (no result, no claim_timeout)")
    r2 = Run(d, "drop", limit=8.0)

    async def sup2(r):
        await r.wait_for(lambda: "claim" in r.states())
        r.note("go")
        await r.wait_for(lambda: os.path.exists(r.f("handoff.json")))
        await asyncio.sleep(0.3)
        at["t"] = time.monotonic()
        r.note("drop", code="silent")

    done2 = r2.go(sup2)
    step(done2.get("outcome") == "withdrawn" and not r2.cl.st["outbox"] and not cr.given_up_read(r2.sd, "s-7k2q9xw4") and
         r2.t_end - at["t"] < 0.6 and not os.path.exists(r2.f("result.json")),
         "drop after the hand-over: the client stops the gate at once; no result; (1.17.2) no bar")


def test_giveup(d):
    r = Run(d, "giveup", limit=8.0)

    async def sup(r):
        await r.wait_for(lambda: "claim" in r.states())
        r.note("go")
        await r.wait_for(lambda: os.path.exists(r.f("handoff.json")))
        answer(r.f("giveup.json"), {"code": "drop:ambiguous"})

    done = r.go(sup)
    step(done.get("outcome") == "refused" and done.get("code") == "drop:ambiguous" and r.states()[-1] == "drop:ambiguous"
         and not r.cl.st["outbox"] and ["giveup", "drop:ambiguous"] in r.events() and
         cr.given_up_read(r.sd, "s-7k2q9xw4") == "drop:ambiguous",
         "giveup.json {code: drop:ambiguous}: the status drop:ambiguous goes, the task ends with no result")
    rn = Run(d, "notrepro", limit=8.0)

    async def supn(r):
        await r.wait_for(lambda: "claim" in r.states())
        r.note("go")
        await r.wait_for(lambda: os.path.exists(r.f("handoff.json")))
        answer(r.f("giveup.json"), {"code": "not_reproducible"})

    donen = rn.go(supn)
    step(donen.get("outcome") == "refused" and donen.get("code") == "not_reproducible" and
         rn.states()[-1] == "not_reproducible" and not rn.cl.st["outbox"],
         "(1.6.6) giveup.json {code: not_reproducible}: the master learns that this client found nothing to fix; no result")
    r2 = Run(d, "exhausted", limit=8.0)
    cr.run(argparse.Namespace(cmd="exhausted", state_dir=r2.sd, slice="s-7k2q9xw4"))
    done2 = r2.go()
    step(done2.get("code") == "exhausted" and r2.states() == ["started", "exhausted"] and not r2.cl.st["outbox"],
         "a slice the records name exhausted: the status exhausted, no claim, no result")
    r3 = Run(d, "badanswer", limit=8.0)

    async def sup3(r):
        await r.wait_for(lambda: "claim" in r.states())
        r.note("go")
        await r.wait_for(lambda: os.path.exists(r.f("handoff.json")))
        answer(r.f("result.json"), {"outcome": "fail", "steps": [], "findings": []})

    done3 = r3.go(sup3)
    res = r3.cl.st["outbox"].get(r3.tid) or {}
    r4 = Run(d, "badgiveup", limit=8.0)

    async def sup4(r):
        await r.wait_for(lambda: "claim" in r.states())
        r.note("go")
        await r.wait_for(lambda: os.path.exists(r.f("handoff.json")))
        answer(r.f("giveup.json"), {"code": "tired"})

    done4 = r4.go(sup4)
    res4 = r4.cl.st["outbox"].get(r4.tid) or {}
    step(done3.get("outcome") == "error" and res.get("findings") == [{"code": "runner_failed"}] and not res.get("repo") and
         done4.get("outcome") == "error" and res4.get("findings") == [{"code": "runner_failed"}] and
         r4.states() == ["started", "claim"],
         "an answer not of the agreed form (result.json not pass, a bad giveup code): runner_failed, nothing published")


def test_done_stats(d):
    """(1.6.0) the gate sends the done stats (status done:...) right before it ends with the pass."""
    def usage(sd, rnd, role, model, effort, mn, en, tokens, seconds):
        cr.run(argparse.Namespace(cmd="usage", state_dir=sd, slice="s-7k2q9xw4", round=rnd, role=role, model=model,
                                  effort=effort, mn=mn, en=en, tokens=tokens, seconds=seconds))

    def supervisor(mode):
        async def sup(r):
            await r.wait_for(lambda: "claim" in r.states())
            r.note("go")
            await r.wait_for(lambda: os.path.exists(r.f("handoff.json")))
            if mode != "none":
                usage(r.sd, 2, "coder", "small-1", "high", 1, 3, 41000, 1500)       # round 2 of this client, earlier
                usage(r.sd, 3, "coder", "big-2", "medium", 2, 2, 30000, 1200)       # this round: a step up
                usage(r.sd, 3, "client-validator", "small-1", "low", 1, 1, 8000, 300)
            if mode == "file":
                rc, tot = t16.records(r.sd, "totals", "--slice", "s-7k2q9xw4", "--out", r.f("done.json"))
            elif mode == "none":
                answer(r.f("done.json"), {"model": "m", "effort": "e", "ktokens": 0, "seconds": 1})   # not of the form
            answer(r.f("result.json"), {"outcome": "pass", "steps": [], "findings": []})
        return sup

    want = "done:mbig-2:emedium:k79:s3000"
    r = Run(d, "done-file", limit=8.0)
    done = r.go(supervisor("file"))
    st = r.states()
    step(done.get("outcome") == "pass" and st[-1] == want and st.count(want) == 1 and ["done_stats", want] in r.events()
         and (r.cl.st["outbox"].get(r.tid) or {}).get("outcome") == "pass",
         "pass with done.json (records totals --out): the gate sends the status %s (rounds summed, highest model and "
         "effort), then the pass is published" % want)
    r2 = Run(d, "done-records", limit=8.0)
    done2 = r2.go(supervisor("records"))
    step(done2.get("outcome") == "pass" and r2.states()[-1] == want,
         "pass with no done.json: the gate takes the totals from the records itself and sends the same done status")
    r3 = Run(d, "done-none", limit=8.0)
    done3 = r3.go(supervisor("none"))
    step(done3.get("outcome") == "pass" and not any(x.startswith("done:") for x in r3.states()) and
         ["done_stats", "missing"] in r3.events() and (r3.cl.st["outbox"].get(r3.tid) or {}).get("outcome") == "pass",
         "a done.json not of the form and no usage in the records: no done status (the master will ask), and the pass "
         "still goes (no work is held back)")


def test_restart_and_unit(d):
    r = Run(d, "restart", limit=8.0)
    q.write_json(r.f("go.json"), {"go_at": q.now() - 60})               # the go came before a restart
    answer(r.f("result.json"), {"outcome": "pass", "steps": [], "findings": []})   # of the run before: stale
    seen = {}

    async def sup(r):
        await r.wait_for(lambda: os.path.exists(r.f("handoff.json")))
        seen["stale_gone"] = not os.path.exists(r.f("result.json"))
        answer(r.f("result.json"), {"outcome": "pass", "steps": [], "findings": []})

    done = r.go(sup)
    step(done.get("outcome") == "pass" and r.states() == ["started"] and seen.get("stale_gone"),
         "after a restart with go.json there: no claim again; a result.json of the run before is removed, a new hand-over")
    td = os.path.join(d, "unit", "tasks", "t-0123456789")
    os.makedirs(td)
    q.write_json(os.path.join(td, "refused.json"), {"code": "anything"})
    a = c.runner_refusal(td)
    q.write_json(os.path.join(td, "refused.json"), {"code": "claim_timeout"})
    b = c.runner_refusal(td)
    with open(os.path.join(td, "refused.json"), "w") as f:
        f.write("{")
    step(a is None and b == "claim_timeout" and c.runner_refusal(td) is None and
         c.runner_refusal(os.path.join(d, "none")) is None,
         "client: refused.json counts only with one of the agreed codes (REFUSALS)")
    p = subprocess.run([sys.executable, os.path.join(HERE, "supervisor_runner.py"), d], capture_output=True, text=True)
    step(p.returncode == 2 and "bad_task_dir" in p.stderr, "the gate called on anything but <state>/tasks/<task id>: exit 2")
    with open(os.path.join(os.path.dirname(HERE), "config.env.example")) as f:
        conf = f.read()
    step("QNX_TASK_TIMEOUT=21600" in conf and "QNX_SUPERVISOR_CMD=" in conf and "supervisor_runner.py" in conf,
         "config.env.example: QNX_TASK_TIMEOUT=21600 (6 hours), the gate runner and QNX_SUPERVISOR_CMD")


def test_device_paths(d):
    """A path that is (or links to) /dev/null is written into, never renamed over (the guard runs on a link,
    so a broken guard would only replace the link)."""
    link = os.path.join(d, "null-link")
    os.symlink(os.devnull, link)
    q.write_json(link, {"a": 1})
    a = os.path.islink(link)
    cr.write_whole(link, {"a": 1})
    b = os.path.islink(link)
    q.write_pid(link)
    step(a and b and os.path.islink(link), "a write to /dev/null (write_json, records totals --out, pid file) "
         "leaves the device in place")

def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--dir", required=True)
    d = os.path.abspath(ap.parse_args().dir)
    shutil.rmtree(d, ignore_errors=True)
    os.makedirs(d, mode=0o700)
    try:
        for t in (test_go_handoff_result, test_claim_timeout, test_master_down, test_withdraw, test_giveup,
                  test_done_stats, test_restart_and_unit,
                  test_device_paths):
            t(d)
    except Exception as e:
        import traceback
        traceback.print_exc()
        step(False, "self-test stopped: %s %s" % (type(e).__name__, str(e)[:160]))
    finally:
        shutil.rmtree(d, ignore_errors=True)
    print("RESULT: %s (client gate self-test, %d of %d steps)" % ("PASS" if all(RES) else "FAIL", sum(RES), len(RES)))
    sys.exit(0 if all(RES) else 1)


if __name__ == "__main__":
    main()
