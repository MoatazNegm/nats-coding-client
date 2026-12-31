#!/usr/bin/env python3
"""client_selftest16 (coder client 1.6): proves the 1.6 parts of the client without a broker, in a throwaway directory:
the new notices (alive, received, go, reject, answered, drop, warn_loop, done_ask) and their records, a result sent again on
`alive`, barred slices (offer, task), the status command and its codes (done: too), health, the notices listing, and
client_records (usage and totals too). The keys here are throwaway keys made for this test only. Prints PASS/FAIL per step and RESULT;
exit 0 or 1."""
import argparse, asyncio, contextlib, io, json, os, shutil, sqlite3, stat, subprocess, sys, time
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import qnx_common as q          # noqa: E402
import client as c              # noqa: E402
import client_dr                # noqa: E402
import client_records as cr     # noqa: E402

RES = []
def step(ok, text):
    RES.append(bool(ok))
    print("%s: %s" % ("PASS" if ok else "FAIL", text), flush=True)

def refused(fn, code):
    try:
        fn()
    except q.Refused as r:
        return r.code == code
    return False

CA = "-----BEGIN CERTIFICATE-----\nselftest\n-----END CERTIFICATE-----\n"
TID, SLICE = "s-7k2q9xw4-r3", "s-7k2q9xw4"


class Reply:
    def __init__(self, data):
        self.data = data

class FakeNC:
    """The broker's side of nc.request: answers {"ok": true} (or raises), keeps what was sent."""
    def __init__(self, ok=True, fail=False):
        self.sent, self.ok, self.fail = [], ok, fail
        self.is_connected = True
    async def request(self, subject, data, timeout=5):
        if self.fail:
            raise asyncio.TimeoutError()
        self.sent.append((subject, q.loads(data)))
        return Reply(q.canon({"ok": self.ok, "code": "" if self.ok else "bad_status"}))


def make_client(d, mpub):
    seed, pub = q.new_seed()
    key = q.Key(seed)
    kf = os.path.join(d, "key.json")
    body = {"format": "qnx-client-key/1", "seed": seed, "public_key": pub, "cid": key.cid, "broker_url": "tls://localhost:4222",
            "ca_pem": CA, "master_public_key": mpub, "client_release_sha256": "", "lab": True}
    fd = os.open(kf, os.O_WRONLY | os.O_CREAT, 0o600)
    with os.fdopen(fd, "w") as f:
        json.dump(body, f)
    a = argparse.Namespace(key_file=kf, no_release_check=True, state_dir=os.path.join(d, "state"), caps="api",
                           repo_allow="https://", runner_env="", result_root="", terms_file=None, offer_hold=10.0,
                           ready_only=1, fix_owner="", fix_host="github.com", fixer="auto", reply="pr", pr_cmd="",
                           unpublish_cmd="", publish_cmd="", result_url_base="", result_keep_days=7.0, patch_max_mb=8.0,
                           announce_interval=60.0, session_wait=1.0, task_timeout=10.0, runner="true")
    cl = c.Client(a)
    cl.flushed = 0
    async def flush():
        cl.flushed += 1
    cl.flush_outbox = flush                           # no broker: a flush is only counted
    cl.session_ev = asyncio.Event()                   # made by run() in the running client
    return cl


def notice(mkey, seq, cid, typ, tid="", signer="master", **extra):
    data = dict({"to": cid, "type": typ, "task_id": tid}, **extra)
    return q.seal(mkey, "notice", data, seq, cid=signer, task_id=tid)


def lines(path):
    try:
        with open(path) as f:
            return [json.loads(x) for x in f if x.strip()]
    except OSError:
        return []


def records(sd, *argv):
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        rc = cr.main(list(argv) + ["--state-dir", sd])
    text = out.getvalue()
    return rc, (json.loads(text) if text.count("\n") == 1 else {"_lines": text})


def test_notices(d):
    mkey, skey = q.Key(q.new_seed()[0]), q.Key(q.new_seed()[0])
    seq = q.SeqStore()
    cl = make_client(d, mkey.pub)
    sd = cl.dir
    cid = cl.cid
    loop = asyncio.new_event_loop()
    run = loop.run_until_complete
    async def take(env):
        return cl.take_notice(env)

    # alive: task_id "" is taken for alive only; master_seen.json; recorded under notices/_master.jsonl (mode 600)
    out = run(take(notice(mkey, seq, cid, "alive")))
    ms = q.read_json(os.path.join(sd, "master_seen.json")) or {}
    mf = os.path.join(sd, "notices", "_master.jsonl")
    step(out == {"ok": True} and isinstance(ms.get("last_alive"), int) and abs(ms["last_alive"] - q.now()) < 5 and
         len(lines(mf)) == 1 and stat.S_IMODE(os.stat(mf).st_mode) == 0o600 and lines(mf)[0]["data"]["type"] == "alive",
         "alive (task_id empty) is taken: master_seen.json {last_alive}; the signed envelope is kept in notices/_master.jsonl (mode 600)")
    out = run(take(notice(mkey, seq, cid, "update", code="release")))
    un = q.read_json(os.path.join(sd, "update_needed.json")) or {}
    step(out == {"ok": True} and un.get("release") == c.release_hash()[:32] and len(lines(mf)) == 2 and
         refused(lambda: run(take(notice(mkey, seq, cid, "update", TID))), "bad_notice"),
         "(1.6.2) update (no task id): update_needed.json names this release for the supervisor; recorded in _master")
    step(refused(lambda: run(take(notice(mkey, seq, cid, "alive", TID))), "bad_notice") and
         refused(lambda: run(take(notice(mkey, seq, cid, "go", ""))), "bad_notice") and
         refused(lambda: run(take(notice(mkey, seq, cid, "received", "../x"))), "bad_notice"),
         "an empty task id is taken for alive only; alive naming a task, or go / received without a plain task id, is refused")
    step(refused(lambda: run(take(notice(mkey, seq, cid, "reject", TID, code="free text here"))), "bad_notice") and
         refused(lambda: run(take(notice(mkey, seq, cid, "reject", TID, why="x"))), "bad_notice") and
         refused(lambda: run(take(notice(mkey, seq, cid, "warn:loop", TID))), "bad_notice"),
         "a new notice carries only {to, type, task_id} and a short code: free text, another field or an unknown type is refused")
    # a notice of another key, a copy, the standby without and with a delegation note
    step(refused(lambda: run(take(notice(q.Key(q.new_seed()[0]), seq, cid, "alive"))), "bad_signature"),
         "a notice that the master did not sign is refused")
    env = notice(mkey, seq, cid, "answered", TID)
    run(take(env))
    step(refused(lambda: run(take(env)), "replay_nonce") and len(lines(os.path.join(sd, "notices", TID + ".jsonl"))) == 1,
         "the same notice twice is refused the second time (recorded once)")
    sb = notice(skey, seq, cid, "alive", signer="standby")
    step(refused(lambda: run(take(sb)), "not_delegated"), "alive signed by a standby with no delegation note is refused")
    client_dr.take_broker(sd, skey.pub)                                    # (1.6.5) the broker names the standby
    by_broker = run(take(notice(skey, seq, cid, "alive", signer="standby")))
    client_dr.take_broker(sd, "")
    gone = refused(lambda: run(take(notice(skey, seq, cid, "alive", signer="standby"))), "not_delegated")
    step(by_broker == {"ok": True} and gone and not client_dr.take_broker(sd, "not a key"),
         "(1.6.5) with no note, the standby that the broker names is followed like the primary; none named: refused")
    k3 = q.Key(q.new_seed()[0])                                             # (1.6.8) a further master of the network
    no3 = refused(lambda: run(take(notice(k3, seq, cid, "alive", signer="m3"))), "not_delegated")
    ch = client_dr.take_masters(sd, {"m3": k3.pub, "master": q.Key(q.new_seed()[0]).pub, "m4": "not a key"})
    by3 = run(take(notice(k3, seq, cid, "alive", signer="m3")))
    wrong3 = refused(lambda: run(take(notice(q.Key(q.new_seed()[0]), seq, cid, "alive", signer="m3"))), "bad_signature")
    kept = q.read_json(os.path.join(sd, client_dr.MASTERS_FILE))
    client_dr.take_masters(sd, {})
    step(no3 and ch and by3 == {"ok": True} and wrong3 and kept == {"m3": k3.pub} and
         refused(lambda: run(take(notice(k3, seq, cid, "alive", signer="m3"))), "not_delegated"),
         "(1.6.8) a further master that the broker names is followed (never a primary key from the broker); gone: refused")
    other = q.Key(q.new_seed()[0])
    client_dr.take_broker(sd, other.pub)
    revoke = q.seal(mkey, "delegation", {"standby_public_key": "", "serial": 1}, seq, cid="master")
    client_dr.take(sd, mkey.pub, revoke)
    step(refused(lambda: run(take(notice(other, seq, cid, "alive", signer="standby"))), "not_delegated"),
         "(1.6.5) a note of the primary that revokes the standby wins over the broker's word")
    os.remove(os.path.join(sd, client_dr.FILE))
    os.remove(os.path.join(sd, client_dr.BROKER_FILE))
    note = q.seal(mkey, "delegation", {"standby_public_key": skey.pub, "serial": 1}, seq, cid="master")
    client_dr.take(sd, mkey.pub, note)
    step(run(take(notice(skey, seq, cid, "alive", signer="standby"))) == {"ok": True} and len(lines(mf)) == 5,
         "alive signed by the delegated standby is taken (delegation note of the primary)")

    # received / go: marked only for a task this client holds; recorded either way
    os.makedirs(os.path.join(sd, "tasks", TID), mode=0o700)
    run(take(notice(mkey, seq, cid, "received", TID)))
    run(take(notice(mkey, seq, cid, "go", TID)))
    rv = q.read_json(os.path.join(sd, "tasks", TID, "received.json")) or {}
    gj = q.read_json(os.path.join(sd, "tasks", TID, "go.json")) or {}
    step(isinstance(rv.get("received_at"), int) and isinstance(gj.get("go_at"), int) and
         [e["data"]["type"] for e in lines(os.path.join(sd, "notices", TID + ".jsonl"))] == ["answered", "received", "go"],
         "received -> tasks/<tid>/received.json, go -> tasks/<tid>/go.json; both recorded in notices/<tid>.jsonl")
    other = "s-aaaa1111-r1"
    run(take(notice(mkey, seq, cid, "go", other)))
    step(not os.path.exists(os.path.join(sd, "tasks", other)) and len(lines(os.path.join(sd, "notices", other + ".jsonl"))) == 1,
         "go for a task this client does not hold makes no task folder; it is only recorded")
    for typ in ("reject", "answered", "warn_loop"):
        run(take(notice(mkey, seq, cid, typ, "s-bbbb2222-r1", code="loop_seen" if typ == "warn_loop" else "bad_fix")))
    got = lines(os.path.join(sd, "notices", "s-bbbb2222-r1.jsonl"))
    step([e["data"]["type"] for e in got] == ["reject", "answered", "warn_loop"] and got[0]["data"]["code"] == "bad_fix" and
         not os.path.exists(os.path.join(sd, "tasks", "s-bbbb2222-r1")),
         "reject, answered and warn_loop are only recorded (with their code)")

    # drop: the slice goes into barred.json, the task leaves the queue (as a withdraw); a running one is cancelled
    cl.st["queue"].append(TID)
    cl.st["tasks"][TID] = {"env": {}}
    run(take(notice(mkey, seq, cid, "drop", TID, code="silent")))
    b = cr.barred_read(sd)
    step(TID not in cl.st["queue"] and TID not in cl.st["tasks"] and b.get(SLICE, {}).get("task_id") == TID and
         b[SLICE].get("code") == "silent" and stat.S_IMODE(os.stat(os.path.join(sd, "barred.json")).st_mode) == 0o600,
         "drop: the slice ID goes into barred.json (mode 600) and the task leaves the queue like a withdraw")
    cl.st["running"] = "s-cccc3333-r2"
    run(take(notice(mkey, seq, cid, "drop", "s-cccc3333-r2")))
    step("s-cccc3333-r2" in cl.cancelled and "s-cccc3333" in cr.barred_read(sd), "drop of the running task cancels it (no result goes)")
    cl.st["running"] = None
    cl.st["queue"].append("t-old0000001")
    run(take(notice(mkey, seq, cid, "withdraw", "t-old0000001")))
    step("t-old0000001" not in cl.st["queue"] and len(lines(os.path.join(sd, "notices", "t-old0000001.jsonl"))) == 1,
         "the notices of before (withdraw) work as before, and are recorded too")

    # barred offer and task
    off = {"q": "q1", "task_id": "s-7k2q9xw4-r4", "window": 1}
    a1 = cl.take_offer(off)
    a2 = cl.take_offer({"q": "q2", "task_id": "s-dddd4444-r1", "window": 1})
    step(a1 is None and a2 is not None and q.loads(a2)["data"]["ready"] is True,
         "an offer of a barred slice (another round too) is not answered at all; another slice is answered")
    cl.offer = None
    records(sd, "exhausted", "--slice", "s-exha0001")
    a3 = cl.take_offer({"q": "q3", "task_id": "s-exha0001-r9", "window": 1})
    step(a3 is None, "(1.12.3) an offer of a slice the records name exhausted is never answered")
    cl.offer = None
    task = {"task_id": "s-7k2q9xw4-r5", "task_hash": "a" * 64, "name": "s", "description": "s", "needs": ["api"],
            "files": [], "expires_at": q.now() + 600}
    tenv = q.seal(mkey, "task", task, seq, cid="master", task_id=task["task_id"], expires_at=task["expires_at"])
    ans = q.loads(cl.take_task({"task": tenv}))["data"]
    step(ans["state"] == "refused" and ans["reason"] == "barred" and "s-7k2q9xw4-r5" not in cl.st["queue"],
         "a task of a barred slice that reaches the client anyway is refused with the reason barred")

    # results: kept when the broker takes them; sent again on alive when the master never said received
    cl.nc, cl.flush_lock = FakeNC(), asyncio.Lock()
    r1 = q.make_result("s-eeee5555-r1", "a" * 64, "pass")
    os.makedirs(os.path.join(sd, "tasks", "s-eeee5555-r1"), mode=0o700)
    cl.st["done"]["s-eeee5555-r1"] = {"at": q.now(), "outcome": "pass", "task_expires_at": q.now() + 600}
    cl.st["outbox"]["s-eeee5555-r1"] = r1
    run(c.Client._flush_outbox(cl))
    sp = os.path.join(sd, "tasks", "s-eeee5555-r1", "sent-result.json")
    sr = q.read_json(sp) or {}
    step(not cl.st["outbox"] and sr.get("result") == r1 and sr.get("key") == "s-eeee5555-r1" and
         cl.nc.sent[0][1]["kind"] == "result",
         "a result the broker took is kept with its time (tasks/<tid>/sent-result.json)")
    n0 = cl.resend_unreceived()
    sr["at"] = q.now() - 700
    q.write_json(sp, sr)
    before = cl.flushed
    run(take(notice(mkey, seq, cid, "alive")))
    step(n0 == 0 and cl.st["outbox"].get("s-eeee5555-r1") == r1 and cl.flushed == before + 1,
         "alive: a result sent more than 10 minutes ago with no received goes back into the outbox (not one sent just now)")
    cl.st["outbox"].clear()
    q.write_json(os.path.join(sd, "tasks", "s-eeee5555-r1", "received.json"), {"received_at": q.now()})
    n1 = cl.resend_unreceived()
    q.write_json(os.path.join(sd, "tasks", "s-eeee5555-r1", "received.json"), {"received_at": sr["at"] - 5})
    os.makedirs(os.path.join(sd, "receipts"), exist_ok=True)
    q.write_json(os.path.join(sd, "receipts", "s-eeee5555-r1.json"), {})
    n2 = cl.resend_unreceived()
    os.remove(os.path.join(sd, "receipts", "s-eeee5555-r1.json"))
    cl.st["done"]["s-eeee5555-r1"]["task_expires_at"] = q.now() - q.RESULT_TTL - 10
    n3 = cl.resend_unreceived()
    cl.st["done"]["s-eeee5555-r1"]["task_expires_at"] = q.now() + 600
    n4 = cl.resend_unreceived()
    step((n1, n2, n3, n4) == (0, 0, 0, 1),
         "no copy after a received or a receipt that came after the send, nor once the task's results stopped living; "
         "a received older than the send does not count")
    cl.st["outbox"].clear()

    # the status command: the agreed codes only; one signed status {task_id, state}
    good = ("claim", "ack:reject", "ask:3", "drop:ambiguous", "exhausted", "appeal:power", "claim_timeout",
            "p:coder:m2:e3:fix:a4", "p:client-validator:m1:e2:check:a1")
    bad = ("started", "progress", "files_received", "free text", "ask:x", "appeal:", "p:coder:m2:e3:fix", "claim ",
           "x" * 65, "payroll.app")
    step(all(c.check_status_code(x) == x and q.check_status({"task_id": TID, "state": x}) for x in good) and
         all(refused(lambda x=x: c.check_status_code(x), "bad_status_code") for x in bad),
         "status codes: the agreed forms pass (and pass the broker's check); free text, another form and this program's own states are refused")
    cl.nc = FakeNC()
    ans = run(cl.handle_request({"kind": "status", "task_id": TID, "code": "claim"}))
    subj, env = cl.nc.sent[-1]
    step(ans["ok"] and subj.endswith(".up.status") and env["kind"] == "status" and env["task_id"] == TID and
         env["data"] == {"task_id": TID, "state": "claim"} and env["expires_at"] > q.now() + 3600,
         "./app.sh status TASK CODE: the running client signs and sends {task_id, state: CODE}")
    step(refused(lambda: run(cl.handle_request({"kind": "status", "task_id": TID, "code": "hello world"})), "bad_status_code"),
         "the running client refuses a bad code too (nothing is sent)")
    cl.nc = FakeNC(fail=True)
    a3 = run(cl.handle_request({"kind": "status", "task_id": TID, "code": "claim"}))
    cl.nc = FakeNC(ok=False)
    a4 = run(cl.handle_request({"kind": "status", "task_id": TID, "code": "claim"}))
    step(a3 == dict(a3, ok=False, rc=3) and a4["ok"] is False and "rc" not in a4,
         "no answer from the broker: not sent (exit 3, send again); refused by the broker: exit 2")
    py = [sys.executable, os.path.join(HERE, "client.py")]
    p1 = subprocess.run(py + ["status", TID, "free text", "--state-dir", sd], capture_output=True, text=True)
    p2 = subprocess.run(py + ["status", TID, "claim", "--state-dir", os.path.join(d, "nostate")], capture_output=True, text=True)
    step(p1.returncode == 2 and "bad_status_code" in p1.stderr and p2.returncode == 3 and "does not run" in p2.stderr,
         "the command refuses a bad code before anything (exit 2) and says when the client does not run (exit 3)")

    # notices listing: decoded data, newest last; a session's passwords are not printed
    run(take(notice(mkey, seq, cid, "session", "s-ffff6666-r1", users=[{"user": "s-1", "password": "pw-not-shown-1234"}],
                    ready=True)))
    o = io.StringIO()
    with contextlib.redirect_stdout(o):
        c.show_notices(sd)
    allv = [json.loads(x) for x in o.getvalue().splitlines()]
    o2 = io.StringIO()
    with contextlib.redirect_stdout(o2):
        c.show_notices(sd, TID, last=2)
    two = [json.loads(x) for x in o2.getvalue().splitlines()]
    step(len(allv) >= 10 and "pw-not-shown" not in o.getvalue() and all("to" not in x and x["signer"] in ("master", "standby", "m3")
                                                                         for x in allv) and
         [x["type"] for x in two] == ["go", "drop"] and two[1]["code"] == "silent",
         "notices [TASK] [--last N]: decoded data, one JSON line each; a session's passwords are not printed")
    loop.close()
    return cl


def test_handshake(d):
    """(1.6.7) every status waits for the master's receipt (got) and goes again by itself; a repeated notice is not new."""
    d = os.path.join(d, "hs")
    os.makedirs(d, mode=0o700)
    mkey, seq = q.Key(q.new_seed()[0]), q.SeqStore()
    cl = make_client(d, mkey.pub)
    tid = "s-a1b2c3d4-r1"
    os.makedirs(os.path.join(cl.dir, "tasks", tid), mode=0o700)
    loop = asyncio.new_event_loop()
    run = loop.run_until_complete
    cl.nc = FakeNC(fail=True)                                  # the network is gone: not sent, kept
    a1 = run(cl.send_status(tid, "claim"))
    e1 = dict(cl.st["status_out"].get(tid + "|claim") or {})
    cl.nc = FakeNC()                                           # back: the round sends it again
    cl.st["status_out"][tid + "|claim"]["last"] = 0
    async def one_round():
        t = asyncio.ensure_future(cl.status_loop())
        await asyncio.sleep(10.3)
        t.cancel()
    q.write_json(os.path.join(cl.dir, "master_seen.json"), {"last_alive": q.now()})
    run(one_round())
    again = [e["data"]["state"] for s_, e in cl.nc.sent if s_.endswith(".up.status")]
    e2 = dict(cl.st["status_out"].get(tid + "|claim") or {})
    out = cl.take_notice(notice(mkey, seq, cl.cid, "got", tid, code="claim"))
    gone = tid + "|claim" not in cl.st["status_out"]
    g = q.read_json(os.path.join(cl.dir, "tasks", tid, "got.json")) or {}
    step(a1.get("rc") == 3 and e1.get("broker") is False and again == ["claim"] and e2.get("broker") is True and
         e2.get("tries") == 2 and out == {"ok": True} and gone and "claim" in g,
         "(1.6.7) a status the broker never took is kept and goes again by itself; once the broker has it, it still "
         "waits for the master's receipt (got), which ends it (tasks/<id>/got.json)")
    # while the master is away (no note of it for 35 minutes) a status the broker took goes again only every 30 minutes;
    # a note of the master (alive) makes every unconfirmed status go at once
    cl.nc = FakeNC()
    run(cl.send_status(tid, "ask:1"))
    q.write_json(os.path.join(cl.dir, "master_seen.json"), {"last_alive": q.now() - 4000})
    cl.st["status_out"][tid + "|ask:1"]["last"] = q.now() - 300
    n0 = len(cl.nc.sent)
    run(one_round())
    away = len(cl.nc.sent) - n0
    cl.take_notice(notice(mkey, seq, cl.cid, "alive"))
    run(one_round())
    back = [e["data"]["state"] for s_, e in cl.nc.sent[n0:] if s_.endswith(".up.status")]
    step(away == 0 and back == ["ask:1"],
         "(1.6.7) the master away: no resend flood (the broker keeps it); the master seen again: it goes at once")
    # the master sends a notice again until this app answers: a repeat is answered and not taken as a new one
    o1 = cl.take_notice(notice(mkey, seq, cl.cid, "reject", tid, code="bad_patch"))
    o2 = cl.take_notice(notice(mkey, seq, cl.cid, "reject", tid, code="bad_patch"))
    recs = lines(os.path.join(cl.dir, "notices", tid + ".jsonl"))
    o3 = cl.take_notice(notice(mkey, seq, cl.cid, "withdraw", tid))
    step(o1 == {"ok": True} and o2 == {"ok": True, "again": True} and
         len([x for x in recs if x["data"]["type"] == "reject"]) == 1 and o3 == {"ok": True} and
         not any(e["task_id"] == tid for e in cl.st["status_out"].values()),
         "(1.6.7) a notice the master sends again (its first answer was lost) is answered and kept once; a withdraw "
         "ends the statuses of that task that wait for a receipt")
    loop.close()


def test_health(d, cl):
    sd = cl.dir
    t = q.now()
    real = c.pid_running
    try:
        c.pid_running = lambda p: None
        h0 = c.health(sd, t)
        c.pid_running = lambda p: 1234
        q.write_json(os.path.join(sd, "status.json"), {"connected": True, "registered": True, "started": t - 100, "down_since": None})
        q.write_json(os.path.join(sd, "master_seen.json"), {"last_alive": t - 60})
        h1 = c.health(sd, t)
        q.write_json(os.path.join(sd, "status.json"), {"connected": True, "registered": False, "started": t - 1000, "down_since": t - 301})
        q.write_json(os.path.join(sd, "master_seen.json"), {"last_alive": t - 3901})
        h2 = c.health(sd, t)
        q.write_json(os.path.join(sd, "status.json"), {"connected": False, "registered": False, "started": t - 1000, "down_since": t - 100})
        os.remove(os.path.join(sd, "master_seen.json"))
        h3 = c.health(sd, t)
        q.write_json(os.path.join(sd, "status.json"), {"connected": True, "registered": True, "started": t - 4000, "down_since": None})
        h4 = c.health(sd, t)
    finally:
        c.pid_running = real
    keys = {"client_running", "connected", "registered", "last_alive_ago_s", "master_down", "broker_down"}
    step(set(h0) == keys and h0["client_running"] is False and h0["connected"] is False and h0["broker_down"] is None,
         "health: a client that does not run is not connected; broker_down is unknown (null)")
    step(h1 == {"client_running": True, "connected": True, "registered": True, "last_alive_ago_s": 60, "master_down": False,
                "broker_down": False}, "health: connected, registered, alive a minute ago: nothing is down")
    step(h2["broker_down"] is True and h2["master_down"] is True and h2["last_alive_ago_s"] == 3901,
         "health: not registered for 5 minutes = broker down; no alive for 65 minutes = master down")
    step(h3["broker_down"] is False and h3["last_alive_ago_s"] is None and h3["master_down"] is False and h4["master_down"] is True,
         "health: down for less than 5 minutes is not yet broker down; no alive ever counts from the client's start")
    # the running client keeps down_since in status.json
    cl.info.update(connected=True, registered=True); cl.save()
    s1 = q.read_json(os.path.join(sd, "status.json"))
    cl.info.update(registered=False); cl.save()
    s2 = q.read_json(os.path.join(sd, "status.json"))
    step(s1["down_since"] is None and isinstance(s2["down_since"], int) and isinstance(s2["started"], int),
         "the running client writes down_since (None while connected and registered) and started into status.json")


def test_records(d):
    sd = os.path.join(d, "rec")
    step(cr.slice_of(TID) == SLICE and cr.slice_of(SLICE) == SLICE and cr.slice_of("t-0123456789") == "t-0123456789" and
         cr.slice_of("s-abc-r") == "s-abc-r" and cr.slice_of("-r3") == "-r3",
         "slice_of: the part before the last -r<digits>; a task id with no round is its own slice")
    rc0, o0 = records(sd, "seen", "--slice", SLICE)
    mode = stat.S_IMODE(os.stat(os.path.join(sd, "records.sqlite")).st_mode)
    step(rc0 == 0 and o0["status"] == "new" and o0["next_step"] == 1 and o0["last_model"] is None and mode == 0o600,
         "records seen: a new slice is new, next step 1 (records.sqlite is made mode 600)")
    records(sd, "attempt", "--slice", SLICE, "--round", "3", "--model", "m2", "--effort", "e3", "--step", "1")
    _, o1 = records(sd, "seen", "--slice", TID)
    records(sd, "failure", "--slice", SLICE, "--step", "1", "--model", "m2", "--effort", "e3", "--cause", "critical_bug")
    _, o2 = records(sd, "seen", "--slice", SLICE)
    records(sd, "attempt", "--slice", SLICE, "--round", "4", "--model", "m2", "--effort", "e4", "--step", "2")
    rc3, o3 = records(sd, "failure", "--slice", SLICE, "--step", "2", "--model", "m2", "--effort", "e4", "--cause", "reject")
    _, o4 = records(sd, "seen", "--slice", SLICE)
    step(o1["status"] == "working" and o2["status"] == "failed" and o2["next_step"] == 2 and o2["last_model"] == "m2" and
         rc3 == 0 and o3["next_step"] == 3 and o4["next_step"] == 3 and o4["last_effort"] == "e4" and o4["failures"] == 2,
         "attempt -> working; failure -> failed, next step one above the highest failed step, last model and effort")
    records(sd, "exhausted", "--slice", SLICE)
    records(sd, "failure", "--slice", SLICE, "--step", "3", "--model", "m3", "--effort", "e1", "--cause", "late")
    _, o5 = records(sd, "seen", "--slice", SLICE)
    step(o5["status"] == "exhausted", "exhausted stays exhausted (a later failure does not undo it)")
    records(sd, "bar", "--slice", "s-gggg7777")
    _, o6 = records(sd, "seen", "--slice", "s-gggg7777")
    cr.bar_add(sd, "s-hhhh8888", "s-hhhh8888-r1", "silent")
    _, o7 = records(sd, "seen", "--slice", "s-hhhh8888")
    step(o6["status"] == "barred" and "s-gggg7777" in cr.barred_read(sd) and o7["status"] == "barred",
         "bar: barred in the records and in barred.json (the running client refuses its offers); a drop the client "
         "kept in barred.json shows as barred too")
    records(sd, "attempt", "--slice", "s-iiii9999", "--round", "1", "--model", "m1", "--effort", "e1", "--step", "1")
    rc8, o8 = records(sd, "done", "--slice", "s-iiii9999", "--outcome", "pr_sent")
    _, o9 = records(sd, "seen", "--slice", "s-iiii9999")
    rce, oe = records(sd, "event", "--kind", "progress", "--slice", SLICE, "--code", "p:coder:m2:e3:fix:a4", "--note",
                      "coder at step two")
    step(rc8 == 0 and o9["status"] == "new" and rce == 0 and oe["ok"], "done ends the work (no failure: new again); event keeps a coded line and a short note")
    bads = [records(sd, "event", "--kind", "x", "--slice", SLICE, "--note", "n" * 201),
            records(sd, "event", "--kind", "x", "--slice", SLICE, "--note", "-----BEGIN PRIVATE KEY-----"),
            records(sd, "event", "--kind", "free text", "--slice", SLICE),
            records(sd, "seen", "--slice", "a b"),
            records(sd, "attempt", "--slice", SLICE, "--round", "0", "--model", "m", "--effort", "e", "--step", "1"),
            records(sd, "failure", "--slice", SLICE, "--step", "1", "--model", "m", "--effort", "e")]
    step([b[1].get("code") for b in bads] == ["bad_note", "bad_note", "bad_kind", "bad_slice", "bad_round", "missing_cause"] and
         all(b[0] == 2 for b in bads),
         "refused with a code (exit 2): a note over 200 characters or key-like, free text as a code, a bad slice ID, a bad number, a missing field")
    rq, oq = records(sd, "query", "--sql", "SELECT slice, step, cause FROM failures ORDER BY id")
    n_before = len(oq["rows"])
    w = [records(sd, "query", "--sql", s)[1].get("code") for s in (
        "DELETE FROM failures", "SELECT 1; DELETE FROM failures", "WITH x AS (SELECT 1) DELETE FROM failures",
        "WITH x AS (SELECT 1) INSERT INTO bars VALUES ('s-x', 1)", "ATTACH DATABASE '/tmp/x' AS y")]
    _, oq2 = records(sd, "query", "--sql", "SELECT COUNT(*) FROM failures")
    step(rq == 0 and oq["columns"] == ["slice", "step", "cause"] and oq["rows"][0] == [SLICE, 1, "critical_bug"] and
         w[0] == "not_select" and w[1] == "not_select" and w[2] == "bad_query" and w[3] == "bad_query" and
         w[4] == "not_select" and oq2["rows"] == [[n_before]],
         "query: one SELECT on the file opened read-only; a write, a second statement or ATTACH is refused and changes nothing")
    p = subprocess.run([sys.executable, os.path.join(HERE, "client_records.py"), "seen", "--slice", SLICE],
                       capture_output=True, text=True, env=dict(os.environ, QNX_STATE_DIR=sd))
    step(p.returncode == 0 and p.stdout.count("\n") == 1 and json.loads(p.stdout)["status"] == "exhausted",
         "client_records.py prints ONE line of JSON and finds the state directory in QNX_STATE_DIR")


def test_done(d):
    """(1.6.0) the done stats: the done: status code, the master's done_ask notice, records usage and totals."""
    dd = os.path.join(d, "done")
    os.makedirs(dd, mode=0o700)
    mkey, seq = q.Key(q.new_seed()[0]), q.SeqStore()
    cl = make_client(dd, mkey.pub)
    sd = cl.dir
    loop = asyncio.new_event_loop()
    run = loop.run_until_complete
    good = ("done:mm2:ehigh:k53:s900", "done:mclaude-opus-5.5:emax:k1:s1", "done:m" + "a" * 40 + ":e" + "b" * 8 + ":k1:s1")
    bad = ("done:mm2:ehigh:k0:s900", "done:mm2:ehigh:k53", "done:mx:y:ehigh:k1:s1", "done:m:ehigh:k1:s1",
           "done:mm2:ehigh:k1:s-5", "done:mm2:e high:k1:s1", "done:m" + "a" * 40 + ":e" + "b" * 12 + ":k1:s1",
           "done:mm2:ehigh:k1:s1:x", "done")
    step(all(c.check_status_code(x) == x and q.check_status({"task_id": TID, "state": x}) and cr.parse_done(x)
             for x in good) and all(refused(lambda x=x: c.check_status_code(x), "bad_status_code") and
                                    cr.parse_done(x) is None for x in bad),
         "done:mMODEL:eEFFORT:kKTOKENS:sSECONDS is an agreed status code (and passes the broker's check); a zero, a missing "
         "part, a ':' in a name, a space or over 64 characters is refused")
    cl.nc = FakeNC()
    ans = run(cl.handle_request({"kind": "status", "task_id": TID, "code": good[0]}))
    subj, env = cl.nc.sent[-1]
    step(ans["ok"] and subj.endswith(".up.status") and env["data"] == {"task_id": TID, "state": good[0]},
         "./app.sh status TASK done:... is signed and sent by the running client as {task_id, state: CODE}")
    step(refused(lambda: run(cl.handle_request({"kind": "status", "task_id": TID, "code": bad[0]})), "bad_status_code"),
         "the running client refuses a malformed done code (nothing is sent)")
    # the master's done_ask: the ask number 1..5 is required; accepted and recorded
    out = cl.take_notice(notice(mkey, seq, cl.cid, "done_ask", TID, code="2"))
    got = lines(os.path.join(sd, "notices", TID + ".jsonl"))
    step(out == {"ok": True} and [(e["data"]["type"], e["data"]["code"]) for e in got] == [("done_ask", "2")] and
         all(refused(lambda k=k: cl.take_notice(notice(mkey, seq, cl.cid, "done_ask", TID, **k)), "bad_notice")
             for k in ({}, {"code": "6"}, {"code": "0"}, {"code": "x"})) and
         refused(lambda: cl.take_notice(notice(mkey, seq, cl.cid, "done_ask", "")), "bad_notice"),
         "done_ask (code = the ask number 1..5) is taken and recorded in notices/<task>.jsonl; with no number, another "
         "number or no task id it is refused")
    # records usage: one subagent run; names that can ride in the done code only
    S = "s-done0001"
    runs = (("1", "coder", "small-1", "high", 1, 3, 30500, 1200), ("1", "client-validator", "small-1", "low", 1, 1, 9000, 300),
            ("2", "coder", "big-2", "low", 2, 1, 20000, 900), ("2", "coder", "small-1", "max", 1, 4, 1, 1))
    rcs = [records(sd, "usage", "--slice", S + "-r" + r, "--round", r, "--role", ro, "--model", m, "--effort", e,
                   "--mn", str(mn), "--en", str(en), "--tokens", str(t), "--seconds", str(sec))[0]
           for r, ro, m, e, mn, en, t, sec in runs]
    bads = [records(sd, "usage", "--slice", S, "--round", "1", "--role", "coder", *x)[1].get("code") for x in (
        ("--model", "m:2", "--effort", "e", "--mn", "1", "--en", "1", "--tokens", "1", "--seconds", "1"),
        ("--model", "m2", "--effort", "e", "--mn", "1", "--en", "1", "--tokens", "-1", "--seconds", "1"),
        ("--model", "m2", "--effort", "e", "--mn", "0", "--en", "1", "--tokens", "1", "--seconds", "1"),
        ("--model", "m2", "--effort", "e", "--mn", "1", "--en", "1", "--tokens", "1"))]
    out_p = os.path.join(dd, "done.json")
    rc, tot = records(sd, "totals", "--slice", S, "--out", out_p)
    dj = q.read_json(out_p) or {}
    step(rcs == [0, 0, 0, 0] and bads == ["bad_model", "bad_tokens", "bad_mn", "missing_seconds"] and rc == 0 and
         tot["model"] == "big-2" and tot["effort"] == "low" and tot["tokens"] == 59501 and tot["ktokens"] == 60 and
         tot["seconds"] == 2401 and tot["runs"] == 4 and tot["rounds"] == 2 and tot["code"] == "done:mbig-2:elow:k60:s2401",
         "records totals over two rounds: tokens and seconds summed over every run (coder, validator, retries), k rounded "
         "up; the highest model and effort by the ladder (model 2 at effort 1 beats model 1 at effort 4)")
    step(dj == {"model": "big-2", "effort": "low", "ktokens": 60, "seconds": 2401} and cr.done_of(dj) == tot["code"] and
         stat.S_IMODE(os.stat(out_p).st_mode) == 0o600 and records(sd, "totals", "--slice", "s-none0000")[1]["code"] == "no_usage",
         "totals --out writes done.json {model, effort, ktokens, seconds} whole (mode 600); a slice with no run: no_usage")
    long_m = "m" * 40
    records(sd, "usage", "--slice", "s-long0001", "--round", "1", "--role", "coder", "--model", long_m, "--effort", "e" * 30,
            "--mn", "1", "--en", "1", "--tokens", "5", "--seconds", "5")
    step(records(sd, "totals", "--slice", "s-long0001")[1].get("code") == "code_too_long" and
         refused(lambda: cr.done_of({"model": "m", "effort": "e", "ktokens": 0, "seconds": 1}), "bad_done") and
         refused(lambda: cr.done_of({"model": "m", "effort": "e", "ktokens": 1, "seconds": 1, "x": 1}), "bad_done"),
         "a done code over 64 characters is refused (code_too_long); done.json with a zero or another field is refused")
    loop.close()


def test_app(d):
    """./app.sh with a throwaway config: status alone is the service status; status TASK CODE, health, notices, records."""
    root = os.path.dirname(HERE)
    sd = os.path.join(d, "app-state")
    os.makedirs(sd, mode=0o700)
    conf = os.path.join(d, "app.env")
    with open(conf, "w") as f:
        f.write("QNX_HOME=%s\nQNX_KEY_FILE=%s\nQNX_STATE_DIR=%s\nQNX_CAPS=api\nQNX_NS_PID_FILE=\nQNX_PYTHON=%s\n" % (
            d, os.path.join(d, "key.json"), sd, sys.executable))
    env = dict(os.environ, QNX_CONFIG=conf)
    sh = lambda *a: subprocess.run([os.path.join(root, "app.sh")] + list(a), capture_output=True, text=True, env=env, cwd=root)
    s0, s1, h, n, r = sh("status"), sh("status", TID, "claim"), sh("health"), sh("notices"), sh("records", "seen", "--slice", SLICE)
    s2 = sh("status", TID, "free text")
    with open(os.path.join(root, "VERSION")) as f:
        ver = f.read().strip()
    step("app: coder-client version %s" % ver in s0.stdout and "client: stopped" in s0.stdout and
         s1.returncode == 3 and "does not run" in s1.stderr and s2.returncode == 2 and "bad_status_code" in s2.stderr,
         "./app.sh status is still the service status; ./app.sh status TASK CODE sends a code (refused / not running told)")
    step(h.returncode == 0 and json.loads(h.stdout)["client_running"] is False and n.returncode == 0 and n.stdout == "" and
         r.returncode == 0 and json.loads(r.stdout)["status"] == "new" and os.path.exists(os.path.join(sd, "records.sqlite")),
         "./app.sh health, ./app.sh notices and ./app.sh records reach their tools with the configured state directory")
    step(ver == "1.17.1" and c.CLIENT_VERSION == "coder-1.6" and q.CODE_RE.fullmatch(c.announce_version()) and
         c.announce_version() == "coder-1.6:" + c.release_hash()[:32],
         "version 1.17.1 (VERSION); the client announces coder-1.6 and its release (a short code the broker passes on)")


def test_yield(d):
    """(1.17.0) a client on a master's host leaves a new offer to the other clients for a time."""
    sub = os.path.join(d, "yield")
    os.makedirs(sub, mode=0o700)
    _, mpub = q.new_seed()
    cl = make_client(sub, mpub)

    def offer(tid, **extra):
        cl.offer = None
        return cl.take_offer(dict({"q": "q-" + tid, "task_id": tid, "window": 1}, **extra))

    def age(tid, seconds):
        cl.st["offer_seen"][tid] = [time.time() - seconds, time.time()]

    step(offer("s-yyyy0001-r1") is not None and "offer_seen" not in cl.st,
         "(1.17.0) no QNX_YIELD_S: an offer is answered at once, nothing is noted")
    cl.a.yield_s, cl.a.yield_cat1_s = 600.0, 120.0
    a1 = offer("s-yyyy0002-r1")
    age("s-yyyy0002-r1", 590)
    a2 = offer("s-yyyy0002-r1")
    age("s-yyyy0002-r1", 601)
    a3 = offer("s-yyyy0002-r1")
    step(a1 is None and a2 is None and a3 is not None and q.loads(a3)["data"]["ready"] is True,
         "(1.17.0) QNX_YIELD_S=600: a new offer is not answered; answered once nobody took it for 10 minutes")
    offer("s-yyyy0003-r1")
    age("s-yyyy0003-r1", 121)
    plain = offer("s-yyyy0003-r1", cat=2)
    one = offer("s-yyyy0003-r1", cat=1)
    step(plain is None and one is not None, "(1.17.0) an offer marked category 1 waits 2 minutes only")
    cl.st["offer_seen"]["s-yyyy0004-r1"] = [time.time() - 5000, time.time() - 4000]
    a4 = offer("s-yyyy0004-r1")
    step(a4 is None and time.time() - cl.st["offer_seen"]["s-yyyy0004-r1"][0] < 60,
         "(1.17.0) a task not offered for a long time starts its wait again")
    cl.st["done"]["s-yyyy0005-r1"] = {"at": q.now()}
    step(cl.yield_left("s-yyyy0005-r1", {}) == 0 and cl.yield_left("s-yyyy0006-r1", {}) > 590,
         "(1.17.0) work already held or done here never waits")


def test_wake(d):
    """(1.6.3) records wake: when the client supervisor is needed, in codes only."""
    import re
    sd = os.path.join(d, "wake")
    hd = os.path.join(sd, "helpers")
    os.makedirs(os.path.join(sd, "notices"))
    os.makedirs(hd)
    codes = re.compile(r"^[a-z]+(:[0-9]+)?$")
    rc, a = records(sd, "wake", "--helpers", hd)
    records(sd, "wake", "--helpers", hd, "--begin")
    rc2, b = records(sd, "wake", "--helpers", hd)
    step(rc == 0 and a.get("why") == ["daily"] and rc2 == 1 and b.get("wake") is False,
         "wake: the first check asks for the daily update; after a pass began, nothing is needed (exit 1)")
    def add(name, typ, text=""):
        with open(os.path.join(sd, "notices", name + ".jsonl"), "a") as f:
            f.write(json.dumps({"data": {"type": typ, "task_id": "", "code": text}, "cid": "master"}) + "\n")
    add("_master", "alive")
    _, al = records(sd, "wake", "--helpers", hd)
    add(TID, "reject", "critical_bug")
    add("_master", "update")
    rc3, n = records(sd, "wake", "--helpers", hd)
    step(al.get("wake") is False and rc3 == 0 and n.get("why") == ["notices:2"] and
         all(codes.match(x) for x in n["why"]) and "critical_bug" not in json.dumps(n),
         "wake: the routine alive wakes no one; a notice for a task and an update do (codes only)")
    records(sd, "wake", "--helpers", hd, "--begin")
    td = os.path.join(sd, "tasks", TID)
    os.makedirs(td)
    q.write_json(os.path.join(td, "handoff.json"), {"task_id": TID, "run": "ab12cd34", "deadline": q.now() + 3600})
    q.write_json(os.path.join(sd, "state.json"), {"tasks": {TID: {}}})
    os.makedirs(os.path.join(hd, "coder-" + SLICE + "-1"))
    open(os.path.join(hd, "coder-" + SLICE + "-1", "done"), "w").close()
    _, h = records(sd, "wake", "--helpers", hd)
    records(sd, "wake", "--helpers", hd, "--begin")
    _, h2 = records(sd, "wake", "--helpers", hd)
    w = q.read_json(os.path.join(sd, "wake.json"))
    w["pass"] -= 1600
    q.write_json(os.path.join(sd, "wake.json"), w)
    _, r = records(sd, "wake", "--helpers", hd)
    open(os.path.join(td, "result.json"), "w").close()
    _, r2 = records(sd, "wake", "--helpers", hd)
    step(h.get("why") == ["handoff:1", "helpers:1"] and h.get("in_work") == 1 and h2.get("wake") is False and
         r.get("why") == ["report"] and r2.get("wake") is False,
         "wake: a new hand-over and a finished helper wake the supervisor once; a task in work brings a pass every "
         "25 to 30 minutes (the p: status), and no more once its result is written")


def test_stages(d):
    """(1.7.0) the work's stages: each start and finish kept and turned into the status st:... for the master's stage
    engine; the next step by script: the validator after the coder, the coder again one ladder step up after a failed
    validation, hand over after a passed one, exhausted past the top."""
    import contextlib, io
    sd = os.path.join(d, "stages")
    os.makedirs(sd)
    old = os.environ.get("QNX_LADDER")
    os.environ["QNX_LADDER"] = "cheap:low,high"
    def rec(*args):
        o = io.StringIO()
        with contextlib.redirect_stdout(o):
            cr.main(list(args) + ["--state-dir", sd])
        return json.loads(o.getvalue().strip().splitlines()[-1])
    S = "s-abcd1234"
    st = lambda role, ev, it, **k: rec("stage", "--slice", S + "-r1", "--round", "1", "--role", role, "--ev", ev, "--model",
                                       "cheap", "--effort", k.get("effort", "low"), "--iter", str(it),
                                       *(["--outcome", k["o"]] if "o" in k else []))
    n0 = rec("next", "--slice", S)
    a1 = st("coder", "start", 1)
    st("coder", "finish", 1)
    n1 = rec("next", "--slice", S)
    no = rec("stage", "--slice", S, "--round", "1", "--role", "validator", "--ev", "finish", "--model", "cheap", "--effort",
             "low", "--iter", "1")
    st("validator", "finish", 1, o="wrong_output")
    n2 = rec("next", "--slice", S)
    st("coder", "start", 2, effort="high")
    st("coder", "finish", 2, effort="high")
    st("validator", "finish", 2, effort="high", o="crash")
    os.environ["QNX_SPLIT_AT"] = "0"                   # (1.13.0) off: the ladder alone
    n3 = rec("next", "--slice", S)
    os.environ.pop("QNX_SPLIT_AT")
    long = cl_code = None
    try:
        cl_code = cr.stage_code("validator", "finish", 1234, 123, "m" * 16, "e" * 12, "a" * 30)
    except q.Refused as r:
        long = r.code
    ok_status = bool(c.STATUS_CODE_RE.match(a1["status_code"]))
    step(n0["do"] == "coder" and n0["model"] == "cheap" and n0["effort"] == "low" and a1["status_code"] ==
         "st:coder:start:r1:i1:mcheap:elow" and ok_status and n1["do"] == "validator" and no.get("code") == "missing_outcome"
         and n2["do"] == "coder" and n2["effort"] == "high" and n2["iter"] == 2 and n3["do"] == "exhausted" and
         (long or len(cl_code) <= 64),
         "(1.7.0) stages: each start and finish becomes the status st:... (at most 64 characters); the next step by "
         "script: the validator, then the coder again one ladder step up, exhausted past the top")
    n4 = rec("next", "--slice", S)                     # the default QNX_SPLIT_AT (3), a ladder of 2 steps
    rec("event", "--slice", S, "--kind", "giveup", "--code", "split")
    n5 = rec("next", "--slice", S)
    step(n4["do"] == "split" and n4["failed"] == 2 and n5["do"] == "exhausted",
         "(1.13.0) a higher model did not help (QNX_SPLIT_AT failed validations, or the whole ladder when it is shorter): "
         "ask the master for smaller slices before giving up, once per slice; asked already: exhausted")
    st("coder", "start", 3, effort="high")
    st("coder", "finish", 3, effort="high")
    st("validator", "finish", 3, effort="high", o="pass")
    step(rec("next", "--slice", S)["do"] == "hand_over", "(1.7.0) a passed validation: hand over")
    M = "s-abcd5678"                                 # (1.14.0) non-critical faults again and again
    for i in range(1, 4):
        rec("stage", "--slice", M + "-r1", "--round", "1", "--role", "coder", "--ev", "start", "--model", "cheap",
            "--effort", "low", "--iter", str(i))
        rec("stage", "--slice", M + "-r1", "--round", "1", "--role", "coder", "--ev", "finish", "--model", "cheap",
            "--effort", "low", "--iter", str(i))
        rec("stage", "--slice", M + "-r1", "--round", "1", "--role", "validator", "--ev", "finish", "--model", "cheap",
            "--effort", "low", "--iter", str(i), "--outcome", "minor")
        if i == 2:
            m2 = rec("next", "--slice", M)
    m3 = rec("next", "--slice", M)
    step(m2["do"] == "coder_fix" and m2["step"] == 1 and m3["do"] == "coder_fix" and m3["step"] == 2,
         "(1.14.0) small faults three times in a row count as one failure: the fix goes one ladder step up")
    if old is None:
        os.environ.pop("QNX_LADDER", None)
    else:
        os.environ["QNX_LADDER"] = old


def test_chat(d):
    """(1.8.0) free chat with the masters through the broker: any master's message is checked, kept once and confirmed;
    an ask or do waits on the supervisor (wake chat:N) until answered or closed; a question names a slice held here."""
    d = os.path.join(d, "chat")
    os.makedirs(d, mode=0o700)
    mkey, seq = q.Key(q.new_seed()[0]), q.SeqStore()
    cl = make_client(d, mkey.pub)
    sd, cid = cl.dir, cl.cid
    import client_chat as cc
    loop = asyncio.new_event_loop()
    run = loop.run_until_complete
    def msg(i, kind="ask", text="Which app version runs there?", key=mkey, to=None, signer="master"):
        return q.seal(key, "cchat", {"to": to or cid, "type": "say", "id": i, "kind": kind, "text": text, "re": ""},
                      seq, cid=signer)
    o1 = cl.take_chat(msg("k-000000000001"))
    o2 = cl.take_chat(msg("k-000000000001"))
    o3 = cl.take_chat(msg("k-000000000002", kind="do", text="Update your app, then restart it."))
    o4 = cl.take_chat(msg("k-000000000003", kind="talk", text="Thanks for the quick fix."))
    ins = [x["id"] for x in cc.lines(os.path.join(sd, "chat-in.jsonl"), cc.IN_RE)]
    step(o1 == o2 == o3 == o4 == {"ok": True, "got": True} and ins == ["k-000000000001", "k-000000000002", "k-000000000003"]
         and stat.S_IMODE(os.stat(os.path.join(sd, "chat-in.jsonl")).st_mode) == 0o600 and
         refused(lambda: cl.take_chat(msg("k-000000000004", key=q.Key(q.new_seed()[0]))), "bad_signature") and
         refused(lambda: cl.take_chat(msg("k-000000000005", to="AAAAAAAAAAA2")), "not_for_me") and
         refused(lambda: cl.take_chat(msg("k-000000000006", signer="m3")), "not_delegated"),
         "(1.8.0) a master's message is checked against its key, kept once (mode 600) and confirmed; a forged one, one "
         "for another client, or one of a master the broker never named is refused")
    w = cr.wake(sd, begin=True)
    step(cc.open_ids(sd) == ["k-000000000001", "k-000000000002"] and "chat:2" in w["why"],
         "(1.8.0) an ask and a do wait on the supervisor (wake chat:2); a plain note does not")
    cl.nc = FakeNC()
    a1 = run(cl.handle_request({"kind": "chat", "task_id": "", "re": "k-000000000001", "text": "coder-1.8.0"}))
    c1 = cc.close(sd, "k-000000000002")
    tid = "s-a1b2c3d4-r1"
    r_none = refused(lambda: run(cl.handle_request({"kind": "chat", "task_id": "", "re": "", "text": "Two decimals?"})),
                     "no_slice")
    r_not = refused(lambda: run(cl.handle_request({"kind": "chat", "task_id": tid, "re": "", "text": "Two decimals?"})),
                    "not_your_slice")
    cl.st["queue"].append(tid)
    a2 = run(cl.handle_request({"kind": "chat", "task_id": tid, "re": "", "text": "Should the total keep two decimals?"}))
    r_sec = refused(lambda: run(cl.handle_request({"kind": "chat", "task_id": tid, "re": "",
                                                   "text": "token ghp_" + "a" * 36})), "secret_in_text")
    ups = [(s_, e) for s_, e in cl.nc.sent if s_.endswith(".up.chat")]
    step(a1.get("ok") and c1.get("ok") and a2.get("ok") and r_none and r_not and r_sec and len(ups) == 2 and
         ups[0][1]["data"]["re"] == "k-000000000001" and ups[1][1]["task_id"] == tid and cc.open_ids(sd) == [] and
         len(cc.lines(os.path.join(sd, "chat-out.jsonl"), cc.OUT_RE)) == 2,
         "(1.8.0) an answer names the master's message; a question names a slice held here (no_slice, not_your_slice); "
         "a secret is refused; an answer or a close ends the wait")
    cl.nc = FakeNC(ok=False)
    r_b = refused(lambda: run(cl.handle_request({"kind": "chat", "task_id": tid, "re": "", "text": "And the sign?"})),
                  "bad_status")
    cl.nc = FakeNC(fail=True)
    a3 = run(cl.handle_request({"kind": "chat", "task_id": tid, "re": "", "text": "And the sign?"}))
    step(r_b and a3.get("rc") == 3 and len(cc.lines(os.path.join(sd, "chat-out.jsonl"), cc.OUT_RE)) == 2,
         "(1.8.0) the broker's refusal is passed back; no broker: not sent (exit 3, send it again); neither is kept as sent")
    loop.close()


def test_brokers(d):
    """(1.12.0) the brokers this client connects to, all at once: the key file's first, then the working copy of the
    shared list (brokers.json); a list LEARNED from a dispatcher (1.10/1.11, no "source") is never used; at most 9."""
    import client_brokers as cb
    d = os.path.join(d, "brokers")
    os.makedirs(d, mode=0o700)
    cl = make_client(d, q.Key(q.new_seed()[0]).pub)
    one = cl.brokers()
    q.write_json(cl.p("brokers.json"), {"brokers": ["tls://b1.example:4222"], "turn": 3, "at": q.now()})   # 1.11's file
    learned = cl.brokers()
    cb.working_write(cl.dir, ["tls://b1.example:4222", "tls://localhost:4222", "tls://b2.example:4222", "http://bad:1"] +
                     ["tls://n%d.example:4222" % i for i in range(10)], "local")
    many = cl.brokers()
    step(one == ["tls://localhost:4222"] and learned == one and not hasattr(cl, "learn_brokers") and
         many[:3] == ["tls://localhost:4222", "tls://b1.example:4222", "tls://b2.example:4222"] and len(many) == 9,
         "(1.12.0) the key file's broker first, then the working copy's (no repeat, a bad address left out, at most 9); "
         "a list learned from a dispatcher (1.10/1.11) is not used; one broker alone: as before")


def test_lost(d):
    """(1.12.3) a dead helper uses no step; a lower-model try can be reopened; an exhausted slice is left alone."""
    sd = os.path.join(d, "lost")
    os.makedirs(sd)
    old = os.environ.get("QNX_LADDER")
    os.environ["QNX_LADDER"] = "sonnet:high;opus:medium,high,max"
    S = "s-lost0001"
    at = ["--slice", S, "--round", "5"]
    me = lambda m, e: ["--model", m, "--effort", e]

    def run(*argv):
        return records(sd, *argv)[1]               # a refusal is its JSON: the code is what is checked

    def stage(role, ev, m, e, *more):
        return run("stage", *at, "--role", role, "--ev", ev, "--iter", "1", *me(m, e), *more)

    try:
        for k, (m, e) in enumerate([("sonnet", "high"), ("opus", "medium"), ("opus", "high")], 1):
            run("failure", "--slice", S, "--step", str(k), *me(m, e), "--cause", "wrong_output")
        run("attempt", *at, "--step", "4", *me("opus", "max"))
        stage("coder", "start", "opus", "max")
        r = run("lost", "--slice", S, "--step", "4", *me("opus", "max"), "--cause", "context_overflow")
        n = run("next", "--slice", S)
        step(r.get("step") == 4 and (n.get("do"), n.get("step")) == ("coder", 4) and
             run("seen", "--slice", S)["failures"] == 3, "records lost: no failure, the coder again at step 4")
        step(run("attempt", *at, "--step", "4", *me("sonnet", "max")).get("code") == "below_step" and
             run("failure", "--slice", S, "--step", "4", *me("opus", "max"), "--cause", "context_overflow")
             .get("code") == "not_a_failure", "an attempt below the step and a no-result failure are refused")
        run("usage", *at, "--role", "coder", *me("sonnet", "high"), "--mn", "1", "--en", "3", "--tokens", "9",
            "--seconds", "9")
        step(run("failure", "--slice", S, "--step", "4", *me("opus", "max"), "--cause", "long_lines")
             .get("code") == "step_not_run", "a coder that ran below the step uses no step")
        db = sqlite3.connect(os.path.join(sd, "records.sqlite"))     # the row an older app recorded
        db.execute("INSERT INTO failures(at, slice, step, model, effort, cause) VALUES (?, ?, 4, 'opus', 'max', "
                   "'long_lines')", (int(time.time()), S))
        db.commit()
        db.close()
        stage("validator", "finish", "sonnet", "high", "--outcome", "long_lines")
        run("exhausted", "--slice", S)
        step(cr.exhausted_read(sd, S) and not cr.exhausted_read(sd, "s-other001"), "the offer gate sees exhausted")
        step(run("reopen", "--slice", S, "--step", "3").get("code") == "not_top_step", "only the top step reopens")
        r = run("reopen", "--slice", S, "--step", "4")
        n = run("next", "--slice", S)
        seen = run("seen", "--slice", S)
        step(r.get("next_step") == 4 and (n.get("do"), n.get("step"), n.get("model"), n.get("effort")) ==
             ("coder", 4, "opus", "max") and (seen["status"], seen["failures"]) == ("failed", 3) and
             not cr.exhausted_read(sd, S), "reopen: step 4 given back on the step's own model, no longer exhausted")
        step(run("reopen", "--slice", S, "--step", "3").get("code") == "step_was_run", "a real try stays used")
        run("attempt", *at, "--step", "4", *me("opus", "max"))
        run("usage", *at, "--role", "coder", *me("opus", "max"), "--mn", "2", "--en", "5", "--tokens", "9",
            "--seconds", "9")
        run("failure", "--slice", S, "--step", "4", *me("opus", "max"), "--cause", "wrong_output")
        step(run("reopen", "--slice", S, "--step", "4").get("code") == "step_was_run" and
             run("next", "--slice", S).get("do") != "hand_over" and run("seen", "--slice", S)["next_step"] == 5,
             "the normal limit holds after a real try at the step")
    finally:
        if old is None:
            os.environ.pop("QNX_LADDER", None)
        else:
            os.environ["QNX_LADDER"] = old


def test_chores(d):
    """(1.14.0) the timed chores: the daily update by the clock (and at once after the master's update notice), the
    restart once no task is held, what needs thinking in the brief; the wake lists brief:N, not daily."""
    import asyncio
    import client_records as cr
    d = os.path.join(d, "chores")
    os.makedirs(d, mode=0o700)
    cl = make_client(d, q.Key(q.new_seed()[0]).pub)
    os.environ["QNX_SELF_RESTART"] = "0"
    auto0 = os.environ.pop("QNX_AUTO_UPDATE", None)                                  # selftest.sh turns it off
    out = ("UPDATED client-supervisor 111111111111..222222222222 files=1 diff=/x/skill.diff\n"
           "APP_UPDATED 333333333333..444444444444\n")
    calls = []
    def run(args):
        calls.append(args)
        return out
    loop = asyncio.new_event_loop()
    try:
        ch0 = loop.run_until_complete(cl.chores_round(time.time(), run=run))       # just started: not yet
        q.write_json(cl.p("update_needed.json"), {"at": 1})
        cl.st["running"] = "s-abcd1234-r1"
        ch1 = loop.run_until_complete(cl.chores_round(time.time(), run=run))       # the master asked: at once
        b1 = cr.brief_rows(cl.dir)
        cl.st["running"] = None
        ch2 = loop.run_until_complete(cl.chores_round(time.time(), run=run))       # no task held: the restart
        b2 = cr.brief_rows(cl.dir)
    finally:
        loop.close()
        os.environ["QNX_SELF_RESTART"] = "0"
        if auto0 is not None:
            os.environ["QNX_AUTO_UPDATE"] = auto0
    step(len(calls) == 1 and "update" not in ch0 and ch1.get("restart") == "444444444444" and
         not os.path.exists(cl.p("update_needed.json")) and [i["topic"] for i in b1] == ["skill"] and
         "restart" not in ch2 and sorted(i["topic"] for i in b2) == ["restart", "skill"],
         "(1.14.0) the chores: the master's update notice runs app-update at once; the skill's change goes into the "
         "brief; the restart waits until no task is held")
    sd2, sk = os.path.join(d, "once"), []            # a skipped app update with the skill up to date: told once
    os.makedirs(sd2)
    for i in range(2):
        cr.brief_done(sd2, all_=True) if i else None
        cr.brief_forget(sd2, ("skill_skipped",))     # what a run with UP_TO_DATE and APP_SKIPPED forgets
        sk.append(cr.brief_add(sd2, "app_skipped", "local_changes x", "skipped", once=True))
    cr.brief_forget(sd2, ("app_skipped",))           # APP_UP_TO_DATE: the next skip is news again
    sk.append(cr.brief_add(sd2, "app_skipped", "local_changes x", "skipped", once=True))
    step(sk == [True, False, True], "(1.14.0) a skipped app update, twice, with the skill up to date: told once; "
         "after a good app update, again")
    w = cr.wake(cl.dir, begin=True)
    step(any(x.startswith("brief:2") for x in w["why"]) and "daily" not in w["why"] and
         cr.brief_done(cl.dir, all_=True)["done"] and not any(x.startswith("brief") for x in cr.wake(cl.dir)["why"]),
         "(1.14.0) the wake lists brief:N (never daily while the chores run); brief done clears it")


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--dir", required=True)
    d = os.path.abspath(ap.parse_args().dir)
    shutil.rmtree(d, ignore_errors=True)
    os.makedirs(d, mode=0o700)
    try:
        cl = test_notices(d)
        test_health(d, cl)
        test_handshake(d)
        test_records(d)
        test_done(d)
        test_app(d)
        test_wake(d)
        test_yield(d)
        test_stages(d)
        test_lost(d)
        test_chat(d)
        test_brokers(d)
        test_chores(d)
    except Exception as e:
        import traceback
        traceback.print_exc()
        step(False, "self-test stopped: %s %s" % (type(e).__name__, str(e)[:160]))
    finally:
        shutil.rmtree(d, ignore_errors=True)
    print("RESULT: %s (client 1.6 self-test, %d of %d steps)" % ("PASS" if all(RES) else "FAIL", sum(RES), len(RES)))
    sys.exit(0 if all(RES) else 1)


if __name__ == "__main__":
    main()
