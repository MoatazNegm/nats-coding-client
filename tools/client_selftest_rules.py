#!/usr/bin/env python3
"""client_selftest_rules (1.17.2), the user's rules of 2026-12-31: a drop is no bar and a give-up counts for that one slice; a
helper is poked after 15 minutes and stopped 3 minutes later, its retry one ladder step up; of several open offers the lowest
category is taken. No broker, a throwaway directory. Prints PASS/FAIL per step and RESULT; exit 0 or 1."""
import argparse, asyncio, os, shutil, sys, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import client_poke as cp
import client_records as cr
import qnx_common as q
import client_selftest16 as t16

RES = []
def step(ok, text):
    RES.append(bool(ok))
    print("%s: %s" % ("PASS" if ok else "FAIL", text), flush=True)


def test_bar(d):
    os.makedirs(d, mode=0o700)
    mkey, seq = q.Key(q.new_seed()[0]), q.SeqStore()
    cl = t16.make_client(d, mkey.pub)
    sd = cl.dir
    rec = lambda *a: t16.records(sd, *a)[1]
    def offer(slc, rnd=2):
        cl.offer = None
        return cl.take_offer({"q": "q" + slc, "task_id": "%s-r%d" % (slc, rnd), "window": 1}) is not None
    q.write_json(os.path.join(sd, "barred.json"), {"s-drop0001": {"at": 1, "task_id": "s-drop0001-r1", "code": "silent"}})
    cl.st["queue"].append("s-drop0001-r1")
    cl.st["tasks"]["s-drop0001-r1"] = {"env": {}}
    cl.take_notice(t16.notice(mkey, seq, cl.cid, "drop", "s-drop0001-r1", code="silent"))
    step("s-drop0001-r1" not in cl.st["queue"] and offer("s-drop0001") and rec("seen", "--slice", "s-drop0001")["status"] == "new",
         "a master's drop ends the round and bars nothing: the next round of the slice is taken; a bar of an older app is gone")
    rec("event", "--kind", "giveup", "--slice", "s-gave0001", "--code", "split")
    rec("bar", "--slice", "s-gave0002")
    step(not offer("s-gave0001") and not offer("s-gave0001", 7) and not offer("s-gave0002") and offer("s-gave0003") and
         rec("seen", "--slice", "s-gave0001")["status"] == "given_up",
         "a slice this client gave up is not taken again, in any round; every other slice is")
    rec("reopen", "--slice", "s-gave0001")
    step(offer("s-gave0001") and rec("seen", "--slice", "s-gave0001")["gave_up"] is None, "records reopen: it is taken again")
    step(rec("reopen", "--slice", "s-gave0003").get("code") == "missing_step", "reopen of a slice not given up still names its step")
    rec("exhausted", "--slice", "s-exha0001")
    step(not offer("s-exha0001") and rec("seen", "--slice", "s-exha0001")["status"] == "exhausted" and offer("s-exha0002"),
         "barred only where the highest step of the ladder failed: that slice, no other")


def test_poke(d):
    sd, hd = os.path.join(d, "s"), os.path.join(d, "h")
    f = os.path.join(hd, "coder-s-poke0001-1")
    os.makedirs(sd)
    os.makedirs(f)
    now = time.time()
    has = lambda n: os.path.exists(os.path.join(f, n))
    def put(n, at):
        open(os.path.join(f, n), "a").close()
        os.utime(os.path.join(f, n), (now + at, now + at))
    def round_(at):                                       # a round every 10 minutes at the latest, as the manager's timer
        w = q.read_json(os.path.join(sd, cp.TICK))
        if w:
            q.write_json(os.path.join(sd, cp.TICK), dict(w, at=now + at - 60))
        out = cp.tick(sd, hd, now + at)
        for n in ("poke",):
            if has(n) and abs(os.path.getmtime(os.path.join(f, n)) - time.time()) < 30:
                os.utime(os.path.join(f, n), (now + at, now + at))      # the test's clock
        return out
    name = os.path.basename(f)
    put("started", 0)
    put("status.log", 600)
    a, b = round_(890), round_(910)
    inbox = open(os.path.join(f, "inbox.md")).read()
    step(a == {"poke": [], "stop": []} and b["poke"] == [name] and has("poke") and inbox.count("POKE") == 1,
         "at work for 15 minutes: poked (a file, a line in its inbox, the manager is told), not before")
    put("poked", 920)
    c1 = round_(1000)
    put("status.log", 1010)
    c2, c3 = round_(1200), round_(1820)
    step(c1 == c2 == {"poke": [], "stop": []} and c3["poke"] == [name] and not has("stop"),
         "a line in status.log within 3 minutes is the sign of life; poked again 15 minutes after the last poke")
    put("poked", 1830)
    e1, e2 = round_(2005), round_(2015)
    step(e1["stop"] == [] and e2["stop"] == [name] and has("stop") and has("silent"), "no line 3 minutes after the message: stopped")
    w1 = t16.records(sd, "wake", "--helpers", hd)[1]
    put("ended", 2020)
    w2 = t16.records(sd, "wake", "--helpers", hd, "--begin")[1]
    w3 = t16.records(sd, "wake", "--helpers", hd)[1]
    step("helpers:1" in w1["why"] and w1.get("stop") == [name] and "stop" not in w2 and "helpers:1" not in w3["why"],
         "the wake names it once for the supervisor and, until its run is ended, for the manager")
    g = os.path.join(hd, "coder-s-poke0002-1")
    os.makedirs(g)
    f = g
    put("started", 0)
    round_(910)
    x1, x2 = round_(1600), round_(1700)
    step(x1["poke"] and not x1["stop"] and x2["stop"] == [os.path.basename(g)],
         "the manager never came: 13 minutes after the poke the line in the inbox counts")
    h = os.path.join(hd, "coder-s-poke0003-1")
    os.makedirs(h)
    f = h
    put("started", 0)
    round_(910)
    put("poked", 915)
    y = cp.tick(sd, hd, now + 9000)
    step(y["stop"] == [] or os.path.basename(h) not in y["stop"], "a down time of the app or the manager is no silence")


def test_retry(d):
    sd = os.path.join(d, "s")
    os.makedirs(sd)
    old = os.environ.get("QNX_LADDER")
    os.environ["QNX_LADDER"] = "sonnet:high;opus:medium,high"
    S = "s-retr0001"
    rec = lambda *a: t16.records(sd, *a)[1]
    def stage(role, ev, m, e, *more):
        rec("stage", "--slice", S, "--round", "1", "--role", role, "--ev", ev, "--iter", "1", "--model", m, "--effort", e, *more)
    lost = lambda role, k, m, e, why: rec("lost", "--slice", S, "--step", str(k), "--model", m, "--effort", e, "--cause", why, "--role", role)
    nxt = lambda: (lambda n: (n.get("do"), n.get("step"), n.get("model"), n.get("effort")))(rec("next", "--slice", S))
    try:
        stage("coder", "start", "sonnet", "high")
        lost("coder", 1, "sonnet", "high", "context_overflow")
        a = nxt()
        lost("coder", 1, "sonnet", "high", "silent")
        b = nxt()
        step(a == ("coder", 1, "sonnet", "high") and b == ("coder", 2, "opus", "medium"),
             "a coder stopped for silence: the retry is one step up; one that died of another cause: the same step, as before")
        stage("coder", "finish", "opus", "medium")
        stage("validator", "start", "opus", "medium")
        lost("validator", 2, "opus", "medium", "silent")
        step(nxt() == ("validator", 3, "opus", "high"), "a validator stopped for silence: the new one is one step up")
        lost("coder", 3, "opus", "high", "silent")
        lost("coder", 3, "opus", "high", "silent")
        stage("coder", "finish", "opus", "high")
        rec("failure", "--slice", S, "--step", "2", "--model", "opus", "--effort", "medium", "--cause", "wrong_output")
        lost("coder", 3, "opus", "high", "silent")
        n, s = nxt(), rec("seen", "--slice", S)
        step(n[:2] == ("coder", 3) and s["status"] != "exhausted" and
             rec("failure", "--slice", S, "--step", "3", "--model", "opus", "--effort", "high", "--cause", "silent")["code"] == "not_a_failure",
             "silence at the highest step stays there: it never bars this client")
    finally:
        os.environ.pop("QNX_LADDER") if old is None else os.environ.update(QNX_LADDER=old)


class Msg:
    def __init__(self, cid, o, said):
        self.subject, self.data, self.reply, self.o, self.said = "qnx.c.%s.down.offer" % cid, q.canon(o), "r", o, said
    async def respond(self, out):
        self.said.append((self.o["task_id"], q.loads(out)["data"]["ready"]))


def test_category(d):
    os.makedirs(d, mode=0o700)
    cl = t16.make_client(d, q.Key(q.new_seed()[0]).pub)
    n = [0]
    def offers(*cats, gap=0.0):
        """The offers come one after the other; who was answered ready, and whether it was at once."""
        said, first = [], []
        cl.offer = None
        async def go():
            for c in cats:
                n[0] += 1
                o = {"q": "q%d" % n[0], "task_id": "s-c%s-%04d-r1" % (c, n[0]), "window": 3}
                if c is not None:
                    o["cat"] = c
                await cl.on_down(Msg(cl.cid, o, said))
                first.append(len(said))
                await asyncio.sleep(gap)
            await asyncio.sleep(0.6)
        asyncio.run(go())
        return [t.split("-")[1] for t, ready in said if ready], first[0] == 1
    step(offers(100, 2, 5) == (["c2"], False), "offers of category 100, 2 and 5 open: 2 is taken")
    step(offers(2, 1) == (["c1"], False) and offers(1, 2) == (["c1"], True), "category 1 is answered at once, also while others wait")
    step(offers(None, None) == (["cNone"], True), "offers with no category: the first one, at once, as before")
    step(offers(7, None) == (["c7"], False) and offers(100, 100)[0] == ["c100"], "one with no category counts as 100; of the same category the first")
    cl.a.yield_s = 600.0
    step(offers(2, 3) == ([], False), "a client on a master's host still leaves them to the others first")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dir", required=True)
    d = os.path.abspath(ap.parse_args().dir)
    shutil.rmtree(d, ignore_errors=True)
    os.makedirs(d, mode=0o700)
    try:
        for t in (test_bar, test_poke, test_retry, test_category):
            t(os.path.join(d, t.__name__))
    except Exception:
        import traceback
        traceback.print_exc()
        step(False, "self-test stopped")
    finally:
        shutil.rmtree(d, ignore_errors=True)
    print("RESULT: %d of %d steps passed" % (sum(RES), len(RES)))
    return 0 if all(RES) else 1


if __name__ == "__main__":
    sys.exit(main())
