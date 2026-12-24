#!/usr/bin/env python3
"""client_selftest_capacity (1.15.0): proves the capacity of the client (QNX_CAPACITY, --capacity) without a broker, in
a throwaway directory. The real worker of a real client runs, with the go-ahead gate as its runner and a fake broker;
this test plays the broker (offer, grant, task), the master (go, withdraw) and the client supervisor. Capacity 1 (the
default) behaves as before; capacity 2 runs two tasks side by side, each with its own folder, hand-over, deadline and
wake item. Prints PASS/FAIL per step and RESULT; exit 0 or 1."""
import argparse, asyncio, os, shutil, subprocess, sys, time
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import qnx_common as q                  # noqa: E402
import client as c                      # noqa: E402
import client_records as cr             # noqa: E402
import client_selftest16 as t16         # noqa: E402
import client_selftest_gate as tg       # noqa: E402  (the gate with short times)

RES = []
def step(ok, text):
    RES.append(bool(ok))
    print("%s: %s" % ("PASS" if ok else "FAIL", text), flush=True)

A, B, C = "s-aaaa0001-r1", "s-bbbb0001-r1", "s-cccc0001-r1"


class Net:
    """One client with its worker, a fake broker and the master's key."""
    def __init__(self, d, name, capacity=None, runner=tg.GATE):
        self.d = os.path.join(d, name)
        os.makedirs(self.d, mode=0o700)
        self.mkey, self.seq = q.Key(q.new_seed()[0]), q.SeqStore()
        self.cl = cl = t16.make_client(self.d, self.mkey.pub)
        cl.a.runner, cl.a.fixer, cl.a.task_timeout = runner, "off", 60.0
        cl.capacity = capacity or cl.capacity
        cl.announces = []
        async def announce(s=None):
            cl.announces.append(cl.holding())
        cl.announce = announce
        q.write_json(os.path.join(cl.dir, "master_seen.json"), {"last_alive": q.now()})
        self.n = 0

    def offer(self, tid):
        self.n += 1
        a = self.cl.take_offer({"q": "q%d" % self.n, "task_id": tid, "window": 2})
        return q.loads(a)["data"] if a else None

    def give(self, tid):
        """The broker's grant and the signed task, after a `ready`. The state the client answers."""
        exp = q.now() + 3600
        task = {"task_id": tid, "task_hash": "a" * 64, "name": "s", "description": "s", "needs": ["api"], "files": [],
                "expires_at": exp}
        self.cl.take_grant({"q": "q%d" % self.n, "task_id": tid, "by": "ready"})
        env = q.seal(self.mkey, "task", task, self.seq, cid="master", task_id=tid, expires_at=exp)
        return q.loads(self.cl.take_task({"task": env}))["data"]["state"]

    def note(self, typ, tid, **extra):
        return self.cl.take_notice(t16.notice(self.mkey, self.seq, self.cl.cid, typ, tid, **extra))

    def f(self, tid, name):
        return os.path.join(self.cl.dir, "tasks", tid, name)

    def status(self):
        return q.read_json(os.path.join(self.cl.dir, "status.json"))

    def run(self, script):
        """The worker and the requests loop run while the script plays the others; then both are stopped as run() does."""
        async def main():
            cl = self.cl
            cl.nc, cl.flush_lock = t16.FakeNC(), asyncio.Lock()
            cl.wake, cl.fix_ev, cl.session_ev = asyncio.Event(), asyncio.Event(), asyncio.Event()
            loops = [asyncio.ensure_future(cl.worker()), asyncio.ensure_future(cl.requests_loop())]
            cl.wake.set()
            try:
                await asyncio.wait_for(script(self), 40)
            finally:
                for t in loops + list(cl.slots):
                    t.cancel()
                for p in cl.procs.values():
                    if p.returncode is None:
                        p.kill()
                await asyncio.sleep(0.1)
        asyncio.run(main())


async def until(what, s=10.0):
    end = time.monotonic() + s
    while time.monotonic() < end:
        if what():
            return True
        await asyncio.sleep(0.05)
    return False


def test_one(d):
    n, r = Net(d, "one"), {}
    async def script(n):
        cl = n.cl
        r["ready"] = n.offer(A)
        r["a"] = n.give(A)
        await until(lambda: cl.st["running"] == A)
        r["b"] = n.offer(B)
        n.note("go", A)
        r["hand"] = await until(lambda: os.path.exists(n.f(A, "handoff.json")))
        r["said"] = list(cl.announces)
        tg.answer(n.f(A, "result.json"), {"outcome": "pass", "steps": [], "findings": []})
        r["done"] = await until(lambda: cl.st["running"] is None)
        await asyncio.sleep(0.1)
        r["b2"] = n.offer(B)
    n.run(script)
    step(n.cl.capacity == 1 and r["ready"]["ready"] is True and r["a"] == "started" and r["b"] is None and r["hand"]
         and r["said"] == [] and n.cl.st["more"] == [],
         "capacity 1 (the default): with a task running an offer is not answered and nothing more is announced")
    step(r["done"] and n.cl.st["done"][A]["outcome"] == "pass" and n.cl.announces == [[]] and r["b2"]["ready"] is True,
         "capacity 1: the task ends, the client announces itself free and answers the next offer")


def test_two(d):
    n, r = Net(d, "two", 2), {}
    async def script(n):
        cl = n.cl
        n.offer(A); r["a"] = n.give(A)
        await until(lambda: cl.st["running"] == A)
        await asyncio.sleep(0.05)
        r["said"] = list(cl.announces)
        r["again"] = n.offer("s-aaaa0001-r2")                   # another round of the slice that runs
        r["ob"] = n.offer(B)
        r["other"] = n.offer(C)                                 # one offer in hand at a time, as before
        r["b"] = n.give(B)
        await until(lambda: cl.running() == [A, B])
        r["c"] = n.offer(C)
        r["st"] = n.status()
        n.note("go", A)
        await until(lambda: os.path.exists(n.f(A, "handoff.json")))
        r["only_a"] = not os.path.exists(n.f(B, "handoff.json"))
        r["w1"] = cr.wake(cl.dir, begin=True)
        await asyncio.sleep(1.1)
        n.note("go", B)
        await until(lambda: os.path.exists(n.f(B, "handoff.json")))
        r["w2"] = cr.wake(cl.dir, begin=True)
        r["ha"], r["hb"] = q.read_json(n.f(A, "handoff.json")), q.read_json(n.f(B, "handoff.json"))
        tg.answer(n.f(A, "result.json"), {"outcome": "pass", "steps": [], "findings": []})
        r["a_done"] = await until(lambda: A in cl.st["done"] and cl.running() == [B])
        r["b_runs"] = cl.procs[B].returncode is None and A not in cl.procs
        await asyncio.sleep(0.1)
        r["said2"] = cl.announces[-1]
        r["oc"] = n.offer(C); r["c2"] = n.give(C)
        await until(lambda: cl.running() == [B, C])
        n.note("withdraw", C)
        r["c_gone"] = await until(lambda: cl.running() == [B])
        r["b_still"] = cl.procs[B].returncode is None
        tg.answer(n.f(B, "result.json"), {"outcome": "pass", "steps": [], "findings": []})
        r["b_done"] = await until(lambda: cl.running() == [])
    n.run(script)
    cl = n.cl
    step(r["a"] == "started" and r["said"] == [[A]] and r["ob"]["ready"] is True and r["ob"]["busy"] is False and r["b"] == "started",
         "capacity 2: with one task running the client announces again and answers `ready`; the second task starts at once")
    step(r["again"] is None and r["other"] is None and r["c"] is None,
         "capacity 2: no answer to another round of a slice that runs here, to a second offer while one is in hand, or "
         "with two tasks running")
    step(r["st"]["running"] == A and r["st"]["more"] == [B] and r["st"]["capacity"] == 2,
         "status.json names both tasks and the capacity")
    step(r["only_a"] and r["ha"]["task_dir"] != r["hb"]["task_dir"] and r["ha"]["run"] != r["hb"]["run"] and
         r["ha"]["slice"] != r["hb"]["slice"] and isinstance(r["ha"]["deadline"], int) and isinstance(r["hb"]["deadline"], int),
         "each task has its own go-ahead, folder, hand-over run and deadline: the go of one never starts the other")
    step("handoff:1" in r["w1"]["why"] and "tasks" not in r["w1"] and "handoff:1" in r["w2"]["why"] and
         r["w2"]["in_work"] == 2 and r["w2"]["tasks"] == [A, B],
         "the wake: one hand-over item per task; with two tasks in work it names both")
    step(r["a_done"] and r["b_runs"] and r["said2"] == [B] and r["oc"]["ready"] is True and r["c2"] == "started",
         "the end of one task leaves the other running and frees one slot: the next offer is won")
    step(r["c_gone"] and r["b_still"] and cl.st["done"][C]["outcome"] == "withdrawn" and C not in cl.st["outbox"],
         "a withdraw stops only its own task: the other runner goes on")
    step(r["b_done"] and cl.st["done"][B]["outcome"] == "pass" and sorted(cl.st["outbox"]) == [A, B] and not cl.st["tasks"],
         "both results are signed, each for its own task; nothing is left held")


def test_over_and_restart(d):
    n, r = Net(d, "over", 2), {}
    async def script(n):
        cl = n.cl
        for t in (A, B):
            n.offer(t); n.give(t)
            await until(lambda: t in cl.running())
        n.note("withdraw", B, code="over_capacity")
        await until(lambda: cl.running() == [A])
        r["held"] = n.offer(C)
        cl.over_until = 0
        r["later"] = n.offer(C)
        cl.offer = None
        n.offer(B.replace("bbbb", "dddd")); r["d"] = n.give(B.replace("bbbb", "dddd"))
        await until(lambda: len(cl.running()) == 2)
    n.run(script)                                               # stopped with two tasks running
    step(r["held"] is None and r["later"]["ready"] is True,
         "withdraw over_capacity (the masters allow fewer tasks): one task at a time for a while, then two again")
    D = B.replace("bbbb", "dddd")
    kept = q.read_json(os.path.join(n.cl.dir, "state.json"))
    os.makedirs(os.path.join(n.d, "again"), mode=0o700)         # the same state in a new place: this process still
    shutil.copy(os.path.join(n.cl.dir, "state.json"), os.path.join(n.d, "again", "state.json"))   # holds the lock
    again = c.Client(argparse.Namespace(**dict(vars(n.cl.a), state_dir=os.path.join(n.d, "again"))))
    step(kept["running"] == A and kept["more"] == [D] and not kept["outbox"] and again.st["queue"] == [A, D] and
         again.running() == [] and again.capacity == 1 and again.full(),
         "a stop with two tasks running sends no result; after the restart both wait first in the queue, also with the "
         "capacity set back to 1")
    def code(v):
        return subprocess.run([sys.executable, os.path.join(HERE, "client.py"), "queue", "--state-dir", n.cl.dir],
                              env=dict(os.environ, QNX_CAPACITY=v), stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    good, bad = code("2"), [code(v).returncode for v in ("0", "x", "99")]
    step(good.returncode == 0 and code("").returncode == 0 and all(bad), "QNX_CAPACITY: 1 to %d; empty is 1; anything "
         "else is refused at the start" % c.CAPACITY_MAX)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--dir", required=True)
    d = os.path.abspath(ap.parse_args().dir)
    shutil.rmtree(d, ignore_errors=True)
    os.makedirs(d, mode=0o700)
    try:
        for t in (test_one, test_two, test_over_and_restart):
            t(d)
    except Exception as e:
        import traceback
        traceback.print_exc()
        step(False, "self-test stopped: %s %s" % (type(e).__name__, str(e)[:160]))
    finally:
        shutil.rmtree(d, ignore_errors=True)
    print("RESULT: %s (client capacity self-test, %d of %d steps)" % ("PASS" if all(RES) else "FAIL", sum(RES), len(RES)))
    sys.exit(0 if all(RES) else 1)


if __name__ == "__main__":
    main()
