#!/usr/bin/env python3
"""client_selftest_brokers (coder client 1.12.0): independent brokers, the client connected to ALL of them at once.

Part A needs no broker (throwaway directory and keys): the list of brokers (parse, bounds, the working copy, a list
learned from a dispatcher ignored), the GitHub contents API against a LOCAL fake of it (read, last good copy, the token's
rules, ./app.sh brokers list|add|remove|refresh with the file's sha and a conflict), and the routing of the running
client with one fake connection per broker (the busy rule over brokers, a task on its broker, a broker down, chat back
the way it came, every broker its own announce).
Part B (--server-bin NATS_SERVER --broker-tools BROKER_APP/tools) starts THREE local standalone brokers (one authority,
no link between them) and a hostile TLS endpoint, plays the master on each, and runs a real client: offers from two
brokers reach it, the busy rule, a task stays on its broker, one broker down and back, the list re-read from the fake
GitHub, the brokers command, a chat answer back through its broker, leave to every broker. Without those two options
Part B is skipped (said once, not a failure). No network: every address is 127.0.0.1.
Prints PASS/FAIL per step and RESULT; exit 0 or 1."""
import argparse, asyncio, base64, contextlib, hashlib, http.server, io, json, os, shutil, signal, ssl, subprocess, sys
import threading, time
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import qnx_common as q            # noqa: E402
import client as c                # noqa: E402
import client_brokers as cb       # noqa: E402
import client_selftest16 as t16   # noqa: E402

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

KEYURL = "tls://localhost:4222"
B2, B3 = "tls://b2.test:4222", "tls://b3.test:4222"


# ---------- a local fake of the GitHub contents API ----------
class FakeGitHub:
    """GET/PUT /repos/OWNER/NAME/contents/PATH (?ref=REF), as GitHub answers them: the file in base64 with its sha;
    a PUT must name the sha it changes (else 409). Only the right Bearer token is answered (else 401)."""
    def __init__(self, token, repo="o/brokers", path="brokers.json", ref="main", text=""):
        self.token, self.repo, self.path, self.ref = token, repo, path, ref
        self.text, self.commits, self.calls, self.meddle, self.lock = text, [], [], None, threading.Lock()
        fake = self
        class H(http.server.BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass
            def answer(self, code, obj):
                b = json.dumps(obj).encode()
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(b)))
                self.end_headers()
                self.wfile.write(b)
            def route(self, method):
                path, _, query = self.path.partition("?")
                fake.calls.append((method, self.path, fake.token in self.path))
                if self.headers.get("Authorization") != "Bearer " + fake.token:
                    return self.answer(401, {"message": "Bad credentials"})
                if path != "/repos/%s/contents/%s" % (fake.repo, fake.path):
                    return self.answer(404, {"message": "Not Found"})
                with fake.lock:
                    if method == "GET":
                        if query != "ref=" + fake.ref:
                            return self.answer(404, {"message": "No commit found for the ref"})
                        b64 = base64.b64encode(fake.text.encode()).decode()
                        return self.answer(200, {"type": "file", "encoding": "base64", "sha": fake.sha(),
                                                 "content": "\n".join(b64[i:i + 60] for i in range(0, len(b64), 60))})
                    body = json.loads(self.rfile.read(int(self.headers.get("Content-Length") or 0)) or b"{}")
                    if fake.meddle:                                   # another supervisor's change comes first
                        fake.text, fake.meddle = fake.meddle(fake.text), None
                    if body.get("sha") != fake.sha() or body.get("branch") != fake.ref:
                        return self.answer(409, {"message": "does not match"})
                    fake.text = base64.b64decode(body["content"]).decode()
                    fake.commits.append(body.get("message"))
                    return self.answer(200, {"content": {"sha": fake.sha()}, "commit": {"message": body.get("message")}})
            def do_GET(self):
                self.route("GET")
            def do_PUT(self):
                self.route("PUT")
        self.srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), H)
        self.port = self.srv.server_address[1]
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()
    def sha(self):
        return hashlib.sha1(("blob %d\0" % len(self.text.encode())).encode() + self.text.encode()).hexdigest()
    def close(self):
        self.srv.shutdown()
        self.srv.server_close()


def token_file(d, text="ghp_selftest0123456789abcdefABCDEF0123"):
    p = os.path.join(d, "gh-token")
    with open(os.open(p, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w") as f:
        f.write(text + "\n")
    return p, text


def list_cfg(port, tf, **kw):
    env = {"QNX_BROKER_LIST_REPO": "o/brokers", "QNX_BROKER_LIST_PATH": "brokers.json", "QNX_BROKER_LIST_REF": "main",
           "QNX_GIT_API": "http://127.0.0.1:%d" % port, "QNX_GIT_TOKEN_FILE": tf}
    env.update(kw)
    return cb.config(env)


def test_list(d):
    j = json.dumps({"brokers": ["tls://a.example:4222", "tls://b.example:443", "http://x:1", "tls://bad host:1",
                                "tls://a.example:4222", "tls://z.example:70000"], "note": "kept"})
    p1 = cb.parse_list(j)
    p2 = cb.parse_list("# the brokers\n\ntls://a.example:4222\n  tls://b.example:443  \nnot an address\n")
    p3 = cb.parse_list('["tls://a.example:4222"]')
    step(p1 == (["tls://a.example:4222", "tls://b.example:443"], ["http://x:1", "tls://bad host:1", "tls://z.example:70000"])
         and p2 == (["tls://a.example:4222", "tls://b.example:443"], ["not an address"]) and p3[0] == ["tls://a.example:4222"]
         and cb.parse_list("") == ([], []) and cb.parse_list('{"brokers": []}') == ([], []) and
         refused(lambda: cb.parse_list("{not json"), "bad_list") and refused(lambda: cb.parse_list('{"x": 1}'), "bad_list"),
         "the list file: JSON {brokers: [...]} or [...] or one tls://HOST:PORT per line (# comments); a bad entry is left "
         "out and named, never used; JSON of another shape is refused (the last good copy stays)")
    many = ["tls://n%d.example:4222" % i for i in range(12)]
    step(cb.effective(KEYURL, []) == [KEYURL] and cb.effective(KEYURL, [B2, KEYURL, B2, "x"]) == [KEYURL, B2] and
         len(cb.effective(KEYURL, many)) == cb.MAX_BROKERS == 9 and cb.effective(KEYURL, many)[0] == KEYURL and
         cb.split(KEYURL, many)[1] == many[8:] and cb.LIST_MAX == 8 and cb.split(KEYURL, many[:8])[1] == [],
         "the brokers in use: the key file's always first (and alone with an empty list), no repeat, at most 9 in all; "
         "the entries over the bound are named (left out); a repo list of 8 (the most add allows) loses none")
    spelled = ["tls://LOCALHOST:4222", "tls://localhost.:4222", "tls://Localhost:04222", "tls://B2.Test:4222", "tls://b2.test.:4222"]
    step(cb.effective(KEYURL, spelled) == [KEYURL, B2] and cb.parse_list(json.dumps({"brokers": spelled}))[0] ==
         [KEYURL, B2] and cb.norm_url("tls://A.Example.:0443") == "tls://a.example:443" and
         cb.parse_list("tls://B3.TEST:4222\ntls://b3.test.:4222\n") == ([B3], []),
         "(fix F4) one broker written two ways (case, a trailing dot, a leading zero in the port) is ONE entry: the host "
         "is put in lower case without a trailing dot before repeats are removed")
    cfg = cb.config({})
    off = cb.config({"QNX_BROKER_LIST_REPO": "", "QNX_BROKER_LIST_EVERY": "1"})
    step((cfg["repo"], cfg["path"], cfg["ref"], cfg["every"], cfg["api"]) ==
         ("MoatazNegm/qnx-broker-list", "brokers.json", "main", 300, "https://api.github.com") and off["repo"] == "" and
         off["every"] == 5 and refused(lambda: cb.check_config(off), "no_repo") and
         cb.config({"QNX_GIT_TOKEN_FILE": "/a", "QNX_BROKER_LIST_TOKEN_FILE": "/b"})["token_file"] == "/b",
         "settings (F2): repo MoatazNegm/qnx-broker-list, brokers.json, main, every 300 s by default; an EMPTY repo turns "
         "the repo off (the working copy alone); a separate read-only token file may be named")
    bad_api = [cb.config({"QNX_GIT_API": a}) for a in ("http://api.github.com", "http://10.0.0.5:80", "https://u:p@h",
                                                       "ftp://h")]
    step(all(refused(lambda x=x: cb.check_config(x), "bad_api") for x in bad_api) and
         cb.check_config(cb.config({"QNX_GIT_API": "http://127.0.0.1:9"})) is None and
         refused(lambda: cb.check_config(cb.config({"QNX_BROKER_LIST_REPO": "o/../x"})), "bad_list_config") and
         refused(lambda: cb.check_config(cb.config({"QNX_BROKER_LIST_PATH": "../x"})), "bad_list_config"),
         "the token goes only to https:// (or this node's own loopback, the lab); repo, path and ref are plain names")
    tf, tok = token_file(d)
    os.chmod(tf, 0o644)
    wide = refused(lambda: cb.read_token(tf), "bad_token_file")
    os.chmod(tf, 0o600)
    two, _ = token_file(os.path.join(d, "two") if os.makedirs(os.path.join(d, "two")) is None else d, "a b")
    link = os.path.join(d, "tok-link")
    os.symlink(tf, link)
    try:
        cb.read_token(tf + "-none")
        no_msg = ""
    except q.Refused as r:
        no_msg = r.code
    step(cb.read_token(tf) == tok and wide and refused(lambda: cb.read_token(two), "bad_token_file") and
         refused(lambda: cb.read_token(link), "bad_token_file") and no_msg == "no_token" and
         refused(lambda: cb.read_token(""), "no_token"),
         "the token file: a plain file of this user, mode 600, one line (a wider mode, a link, two words: refused)")
    sd = os.path.join(d, "state")
    os.makedirs(sd)
    q.write_json(os.path.join(sd, "brokers.json"), {"brokers": [B2], "turn": 2, "at": q.now()})   # 1.11's learned list
    learned = cb.working_urls(sd)
    cb.working_write(sd, [B2, "tls://bad host:1", B3], "local")
    w = cb.working_read(sd)
    step(learned == [] and cb.working_urls(sd) == [B2, B3] and w["source"] == "local" and
         os.stat(os.path.join(sd, "brokers.json")).st_mode & 0o777 == 0o600,
         "the working copy: a list LEARNED from a dispatcher (1.10/1.11, no source) is ignored; the copy is mode 600")


def test_github(d):
    tf, tok = token_file(d)
    gh = FakeGitHub(tok, text=json.dumps({"brokers": [B2], "note": "the owner's"}, indent=2) + "\n")
    sd = os.path.join(d, "gstate")
    os.makedirs(sd, mode=0o700)
    try:
        cfg = list_cfg(gh.port, tf)
        old, new, bad = cb.refresh(sd, cfg)
        w1 = cb.working_read(sd)
        step(old == [] and new == [B2] and w1["brokers"] == [B2] and w1["source"] == "github:o/brokers@main:brokers.json"
             and w1["sha"] == gh.sha() and not any(x[2] for x in gh.calls),
             "refresh: the repo's list (contents API, the file's sha) becomes the working copy; the token is never in a URL")
        n = len(gh.calls)
        r_tok = refused(lambda: cb.refresh(sd, list_cfg(gh.port, token_file(os.path.join(d, "x") if os.makedirs(
            os.path.join(d, "x")) is None else d, "wrong-token-0000")[0])), "token_refused")
        r_none = refused(lambda: cb.refresh(sd, list_cfg(gh.port, "")), "no_token")
        no_call = len(gh.calls) == n + 1                    # the wrong token asked once; no token file: no call at all
        gh.path = "other.json"
        r_404 = refused(lambda: cb.refresh(sd, cfg), "not_found")
        gh.path = "brokers.json"
        step(r_tok and r_none and no_call and r_404 and cb.working_urls(sd) == [B2],
             "GitHub refuses the token / no token file (no call made) / no such file: refused with a code, the last good "
             "copy stays")
        gh.close()
        step(refused(lambda: cb.refresh(sd, cfg), "unreachable") and cb.working_urls(sd) == [B2],
             "GitHub not reachable: refused (unreachable), the last good copy stays")
        gh = FakeGitHub(tok, text="# brokers of the lab\ntls://b2.test:4222\n")
        conf = os.path.join(d, "app.env")
        kf = os.path.join(d, "key.json")
        t16.make_client(os.path.join(d, "kc") if os.makedirs(os.path.join(d, "kc")) is None else d, q.Key(q.new_seed()[0]).pub)
        shutil.copy(os.path.join(d, "kc", "key.json"), kf)
        os.chmod(kf, 0o600)
        with open(conf, "w") as f:
            f.write("QNX_HOME=%s\nQNX_KEY_FILE=%s\nQNX_STATE_DIR=%s\nQNX_CAPS=api\nQNX_NS_PID_FILE=\nQNX_PYTHON=%s\n"
                    "QNX_BROKER_LIST_REPO=o/brokers\nQNX_BROKER_LIST_PATH=brokers.json\nQNX_BROKER_LIST_REF=main\n"
                    "QNX_GIT_API=http://127.0.0.1:%d\nQNX_GIT_TOKEN_FILE=%s\n" % (d, kf, sd, sys.executable, gh.port, tf))
        root = os.path.dirname(HERE)
        env = dict(os.environ, QNX_CONFIG=conf)
        def app(*a):
            p = subprocess.run([os.path.join(root, "app.sh"), "brokers"] + list(a), capture_output=True, text=True,
                               env=env, cwd=root)
            try:
                return p.returncode, json.loads(p.stdout.strip().splitlines()[-1])
            except (ValueError, IndexError):
                return p.returncode, {"_out": p.stdout[-300:], "_err": p.stderr[-300:]}
        rc1, a1 = app("add", B3)
        rc2, a2 = app("add", B3)
        rc3, a3 = app("add", "tls://bad host:1")
        rc4, a4 = app("remove", "tls://nothere.test:1")
        rc4b, a4b = app("add", "tls://B3.TEST.:4222")
        step((rc4b, a4b.get("code")) == (2, "duplicate"), "(fix F4) brokers add of a listed broker in another spelling "
                                                          "(case, trailing dot): refused duplicate")
        step(rc1 == 0 and a1["brokers"] == [B2, B3] and gh.text == "# brokers of the lab\ntls://b2.test:4222\n" + B3 + "\n"
             and gh.commits == ["brokers: add " + B3] and cb.working_urls(sd) == [B2, B3] and
             (rc2, a2.get("code")) == (2, "duplicate") and (rc3, a3.get("code")) == (2, "bad_url") and
             (rc4, a4.get("code")) == (2, "not_listed"),
             "./app.sh brokers add: one commit 'brokers: add URL' with the file's sha (its form and comment kept), the "
             "working copy renewed; a duplicate, a bad address or removing one not listed is refused (exit 2)")
        gh.meddle = lambda text: text + "tls://other.test:4222\n"       # another supervisor adds one meanwhile
        rc5, a5 = app("remove", "tls://B2.Test:4222")              # (fix F4) any spelling of it
        step(rc5 == 0 and a5["brokers"] == [B3, "tls://other.test:4222"] and a5["tries"] == 2 and
             "tls://other.test:4222" in gh.text and B2 not in gh.text and gh.commits[-1] == "brokers: remove " + B2,
             "./app.sh brokers remove after another's change: the conflict (409) is read again and retried; the other "
             "entry is NOT lost")
        gh.text = json.dumps({"brokers": ["tls://n%d.test:4222" % i for i in range(8)]})
        rc6, a6 = app("add", B2)
        rc7, a7 = app("refresh")
        rc8, a8 = app("list")
        step((rc6, a6.get("code")) == (2, "list_full") and rc7 == 0 and a7["changed"] and len(a7["brokers"]) == 8 and
             rc8 == 0 and len(a8["repo"]["brokers"]) == 8 and a8["working"]["brokers"] == a8["repo"]["brokers"] and
             a8["in_use"][0] == KEYURL and len(a8["in_use"]) == 9 and "left_out" not in a8 and
             tok not in json.dumps([a1, a5, a7, a8]),
             "the list is bounded (the repo holds 8: add refused list_full; with the key file's broker 9 in use, none "
             "dropped); refresh re-reads at once; list shows the working copy, the repo copy and the brokers in use (key "
             "file's first); the token is never shown")
        gh.text = json.dumps({"brokers": ["tls://n%d.test:4222" % i for i in range(10)]})   # edited by hand: 10
        rc7b, a7b = app("refresh")
        rc8b, a8b = app("list")
        step(rc7b == 0 and rc8b == 0 and len(a8b["in_use"]) == 9 and
             a8b.get("left_out") == ["tls://n8.test:4222", "tls://n9.test:4222"],
             "(fix) a list edited by hand over the bound: 9 in use (the key file's first), the entries left out are named")
        gh.close()
        rc9, a9 = app("refresh")
        step(rc9 == 3 and a9.get("code") == "unreachable" and len(cb.working_urls(sd)) == 10,
             "./app.sh brokers refresh with GitHub away: exit 3 (not done), the working copy kept")
    finally:
        try:
            gh.close()
        except Exception:
            pass


# ---------- the routing of the running client, with one fake connection per broker ----------
class FakeNC(t16.FakeNC):
    def __init__(self):
        super().__init__()
    async def request(self, subject, data, timeout=5):
        if not self.is_connected:
            raise asyncio.TimeoutError()
        return await super().request(subject, data, timeout)


def three_fakes(d, mpub):
    cl = t16.make_client(d, mpub)
    cl.flush_outbox = c.Client.flush_outbox.__get__(cl)    # the real flush (make_client counts it only)
    cl.flush_lock, cl.wake = asyncio.Lock(), asyncio.Event()
    cl.want, cl.sessions = [KEYURL, B2, B3], {}
    for u in cl.want:
        s = cl.sessions[u] = c.BrokerSession(u)
        s.nc = FakeNC()
    return cl


def sent(cl, u, what):
    return [e for s_, e in cl.sessions[u].nc.sent if s_.endswith(".up." + what)]


def test_routing(d):
    d = os.path.join(d, "route")
    os.makedirs(d, mode=0o700)
    mkey, seq = q.Key(q.new_seed()[0]), q.SeqStore()
    cl = three_fakes(d, mkey.pub)
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    run = loop.run_until_complete
    # busy as a whole: an offer of B2 while an offer of the key file's broker is in hand, then while a task runs
    o1 = cl.take_offer({"q": "q1", "task_id": "s-aaaa0001-r1", "window": 2}, KEYURL)
    o2 = cl.take_offer({"q": "q2", "task_id": "s-bbbb0001-r1", "window": 2}, B2)
    o2b = cl.take_offer({"q": "q1", "task_id": "s-bbbb0001-r1", "window": 2}, B2)   # the same q, another broker
    step(o1 is not None and q.loads(o1)["data"]["ready"] is True and o2 is None and o2b is None and B2 in cl.passed,
         "busy as a whole: with an offer of one broker in hand an offer of another broker is not answered (the same q "
         "from another broker is another offer)")
    cl.offer_withdrawn({"q": "q1"}, B2)                        # a withdraw of ANOTHER broker does not end it
    kept = cl.offer is not None
    cl.offer_withdrawn({"q": "q1"}, KEYURL)
    run(asyncio.sleep(0.05))
    told = [e["data"]["holding"] for e in sent(cl, B2, "announce")]
    step(kept and cl.offer is None and told == [[]] and not sent(cl, B3, "announce") and not cl.passed,
         "the offer ends only by its own broker's withdraw; the broker whose offer was left unanswered meanwhile is "
         "told at once (an announce) so it offers its held task again")
    task = {"task_id": "s-cccc0001-r1", "task_hash": "a" * 64, "name": "s", "description": "s", "needs": ["api"],
            "files": [], "expires_at": q.now() + 3600}
    tenv = q.seal(mkey, "task", task, seq, cid="master", task_id=task["task_id"], expires_at=task["expires_at"])
    cl.take_offer({"q": "q3", "task_id": task["task_id"], "window": 2}, B3)
    cl.take_grant({"q": "q3", "task_id": task["task_id"], "by": "ready"}, B3)
    ans = q.loads(cl.take_task({"task": tenv}, B3))["data"]
    st = q.read_json(cl.p("state.json"))
    o4 = cl.take_offer({"q": "q4", "task_id": "s-dddd0001-r1", "window": 2}, KEYURL)
    step(ans["state"] == "started" and st["tasks"][task["task_id"]]["broker"] == B3 and o4 is None,
         "a task taken from a broker keeps that broker in its record (state.json); with it in hand no broker's offer is "
         "answered")
    tid = task["task_id"]
    cl.st["queue"].remove(tid)
    cl.st["running"] = tid
    run(cl.send_status(tid, "claim"))
    run(cl.send_progress(tid))
    cl.st["done"][tid] = {"at": q.now(), "outcome": "pass", "task_expires_at": task["expires_at"]}
    cl.keep_broker(tid, cl.st["done"][tid])
    cl.st["tasks"].pop(tid)
    cl.st["running"] = None
    cl.st["outbox"][tid] = q.make_result(tid, "a" * 64, "pass")
    run(c.Client._flush_outbox(cl))
    used = [u for u in cl.want if sent(cl, u, "status") or sent(cl, u, "result")]
    step(sum(len(sent(cl, u, "status")) for u in cl.want) == 2 and len(used) >= 2 and len(sent(cl, B3, "result")) == 1 and
         not cl.st["outbox"] and cl.st["done"][tid]["broker"] == B3,
         "(1.16.0) status, progress and result take turns among the brokers; the task's broker also gets the result "
         "(the done record keeps it after the task record goes)")
    before = sum(len(sent(cl, u, "result")) for u in cl.want)
    cl.sessions[B3].nc.is_connected = False                    # its broker goes down
    a_st = run(cl.send_status(tid, "ask:1"))
    cl.st["outbox"][tid] = q.make_result(tid, "a" * 64, "pass", note="again")
    run(c.Client._flush_outbox(cl))
    step(a_st.get("rc") != 3 and tid in cl.st["outbox"] and
         sum(len(sent(cl, u, "result")) for u in cl.want) == before and cl.any_up().url == KEYURL,
         "(1.16.0) its broker down: the status goes through another broker; the result waits in the outbox until the "
         "task's broker can note it")
    cl.sessions[B3].nc.is_connected = True
    run(c.Client._flush_outbox(cl))
    cl.st["status_out"][tid + "|ask:1"]["last"] = 0
    async def one_round():
        t = asyncio.ensure_future(cl.status_loop())
        await asyncio.sleep(10.3)
        t.cancel()
    q.write_json(cl.p("master_seen.json"), {"last_alive": q.now()})
    run(one_round())
    step(not cl.st["outbox"] and "ask:1" in [e["data"]["state"] for u in cl.want for e in sent(cl, u, "status")] and
         len(sent(cl, B3, "result")) == 2,
         "the broker back: the waiting result goes out and the task's broker gets it")
    # chat: the answer goes back through the broker the master's message came from
    msg = q.seal(mkey, "cchat", {"to": cl.cid, "type": "say", "id": "k-00000000000a", "kind": "ask", "text": "Version?",
                                 "re": ""}, seq, cid="master")
    cl.take_chat(msg, B2)
    a1 = run(cl.handle_request({"kind": "chat", "task_id": "", "re": "k-00000000000a", "text": "1.12.0"}))
    a2 = run(cl.handle_request({"kind": "chat", "task_id": tid, "re": "", "text": "Two decimals?"}))
    step(a1["ok"] and a2["ok"] and [e["data"]["re"] for e in sent(cl, B2, "chat")] == ["k-00000000000a"] and
         [e["task_id"] for e in sent(cl, B3, "chat")] == [tid] and not sent(cl, KEYURL, "chat"),
         "chat: the answer goes back through the broker the master's message came from; a question about a slice "
         "through the broker of that task")
    cl.sessions[B2].nc.is_connected = False
    a3 = run(cl.handle_request({"kind": "chat", "task_id": "", "re": "k-00000000000a", "text": "again"}))
    cl.sessions[B2].nc.is_connected = True
    step(a3.get("rc") == 3 and len(sent(cl, B2, "chat")) == 1 and not sent(cl, KEYURL, "chat"),
         "chat: that broker down: NOT sent (exit 3, send it again), never through another broker")
    # announce: every broker its own envelope; one sequence for all, growing at each broker
    for u in cl.want:
        cl.sessions[u].nc.sent.clear()
    run(cl.announce())
    run(cl.announce())
    anns = {u: sent(cl, u, "announce") for u in cl.want}
    nonces = [e["nonce"] for v in anns.values() for e in v]
    grow = all(len(v) == 2 and v[0]["seq"] < v[1]["seq"] for v in anns.values())
    stj = q.read_json(cl.p("status.json"))
    step(len(nonces) == 6 and len(set(nonces)) == 6 and grow and stj["registered"] is True and
         set(stj["brokers"]) == set(cl.want) and all(b["registered"] for b in stj["brokers"].values()),
         "announce goes to every broker, each its own signed envelope (new nonce); the one sequence grows at each "
         "broker; status.json names every broker connected and registered")
    # health: one broker down is no broker_down; none up for 5 minutes is
    for u in (B2, B3):
        cl.sessions[u].nc.is_connected = False
    cl.sync_info()
    real = c.pid_running
    try:
        c.pid_running = lambda p: 1234
        h1 = c.health(cl.dir)
        s = q.read_json(cl.p("status.json"))
        s.update(connected=False, registered=False, down_since=q.now() - 400)
        for b in s["brokers"].values():
            b.update(connected=False, registered=False, down_since=q.now() - 400)
        q.write_json(cl.p("status.json"), s)
        h2 = c.health(cl.dir)
    finally:
        c.pid_running = real
    step(h1["broker_down"] is False and h1["registered"] is True and h1["brokers"][B2]["connected"] is False and
         h1["brokers"][KEYURL]["registered"] is True and h2["broker_down"] is True and
         all(b["broker_down"] for b in h2["brokers"].values()),
         "health: two brokers down while one is up and registered is NOT broker_down (each broker named); no broker "
         "up and registered for 5 minutes is")
    # a task taken before 1.12.0 names no broker: the first broker up; a broker that left the list: the message waits
    cl.st["done"]["t-legacy0001"] = {"at": q.now(), "outcome": "pass", "task_expires_at": q.now() + 600}
    leg = cl.route("t-legacy0001").url
    cl.st["done"]["t-gone000001"] = {"at": q.now(), "outcome": "pass", "task_expires_at": q.now() + 600,
                                     "broker": "tls://gone.test:4222"}
    step(leg == KEYURL and cl.route("t-gone000001") is None,
         "a task taken before 1.12.0 (no broker kept) goes through the first broker up; a task of a broker that left "
         "the list waits (route: none)")
    # the same task given again by another broker: it lives there from now on
    cl.move_task(tid, B2)
    step(cl.broker_of(tid) == B2, "the same task given again by another broker (the master dispatched it anew): it "
                                  "lives on that broker from now on")
    loop.close()
    asyncio.set_event_loop(None)


class FakeMsg:
    def __init__(self, subject, data):
        self.subject, self.data, self.reply, self.answer = subject, data, "_INBOX.r", None
    async def respond(self, b):
        self.answer = q.loads(b)


def test_fixes(d):
    """(1.12.0 fixes) The one check of 'every broker refuses this key' on both paths; one broker written two ways;
    a grant that is not for the offer in hand."""
    d = os.path.join(d, "fixes")
    os.makedirs(d, mode=0o700)
    mkey = q.Key(q.new_seed()[0])
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    run = loop.run_until_complete
    try:
        # finding 4: a grant that is not for the offer in hand
        cl = three_fakes(os.path.join(d, "g") if os.makedirs(os.path.join(d, "g")) is None else d, mkey.pub)
        cl.take_offer({"q": "g1", "task_id": "s-ffff0001-r1", "window": 2}, KEYURL)
        mine = cl.take_grant({"q": "g1", "task_id": "s-ffff0001-r1", "by": "ready"}, KEYURL) == {"ok": True}
        late = refused(lambda: cl.take_grant({"q": "g2", "task_id": "s-ffff0002-r1", "by": "ready"}, B2), "not_ready")
        sameq = refused(lambda: cl.take_grant({"q": "g1", "task_id": "s-ffff0001-r1", "by": "ready"}, B2), "not_ready")
        kept = cl.offer["q"] == "g1" and cl.offer["broker"] == KEYURL and cl.offer["granted"]
        m = FakeMsg("qnx.c.%s.down.grant" % cl.cid, q.canon({"q": "g9", "task_id": "s-ffff0009-r1", "by": "ready"}))
        run(cl.on_down(m, B3))
        cl.offer, cl.st["running"] = None, "s-ffff0001-r1"
        busy = refused(lambda: cl.take_grant({"q": "g3", "task_id": "s-ffff0003-r1", "by": "ready"}, B3), "not_ready")
        cl.a.ready_only = 0
        rr = cl.take_grant({"q": "g4", "task_id": "s-ffff0004-r1", "by": "round_robin"}, B2) == {"ok": True}
        cl.a.ready_only = 1
        cl.offer, cl.st["running"] = None, None
        free = cl.take_grant({"q": "g5", "task_id": "s-ffff0005-r1", "by": "ready"}, B3) == {"ok": True}
        step(mine and late and sameq and kept and m.answer == {"ok": False, "code": "not_ready"} and busy and rr and free
             and "refused: not for the offer in hand" in open(cl.p("client.log")).read(),
             "(fix 4) several brokers: a grant that is not for the offer in hand (another q, or the same q of another "
             "broker) is refused (the dispatcher hears ok false) while an offer is in hand or a task runs; the offer in "
             "hand stays; a round-robin grant with QNX_READY_ONLY=0 and a grant to a free client are taken")
        one = t16.make_client(os.path.join(d, "o") if os.makedirs(os.path.join(d, "o")) is None else d, mkey.pub)
        one.nc = t16.FakeNC()
        one.st["running"] = "s-ffff0001-r1"
        one.offer = {"q": "x1", "task_id": "s-ffff0006-r1", "until": time.time() + 30, "granted": False, "broker": KEYURL}
        g1 = one.take_grant({"q": "x2", "task_id": "s-ffff0007-r1", "by": "ready"}, KEYURL)
        step(g1 == {"ok": True} and one.offer["q"] == "x2",
             "(fix 4) one broker alone: every grant is taken, as before (1.11 took it too)")
        # finding 1: every broker refuses this key: ONE check for the error callback and the re-open path
        cl = three_fakes(os.path.join(d, "r") if os.makedirs(os.path.join(d, "r")) is None else d, mkey.pub)
        cl.stop = asyncio.Event()
        r1 = cl.key_refused(cl.sessions[B2])
        alive = not cl.stop.is_set() and cl.info["refused"] == ""
        cl.sessions[B3].dup_of = KEYURL                       # parked as the same broker: it does not count
        r2 = cl.key_refused(cl.sessions[KEYURL])
        step(r1 is False and alive and r2 is True and cl.stop.is_set() and cl.info["refused"] == "key_refused",
             "(fix 1) one broker of three refuses the key: only it is said to; when every broker (an entry parked as the "
             "same broker as another left aside) refuses it the client stops (key_refused)")
        real_first = c.RETRY_FIRST
        c.RETRY_FIRST = 0.05
        try:
            for n in (1, 3):
                cl = three_fakes(os.path.join(d, "s%d" % n) if os.makedirs(os.path.join(d, "s%d" % n)) is None else d, mkey.pub)
                if n == 1:
                    cl.want, cl.sessions = [KEYURL], {KEYURL: cl.sessions[KEYURL]}
                cl.stop = asyncio.Event()
                opens = []
                async def refusing(s, opens=opens):           # the broker answers every new connection: refused
                    opens.append(s.url)
                    s.error = "nats: 'Authorization Violation'"
                    s.auth_errors += 1
                    return False
                cl.open_session = refusing
                for s in cl.ordered():
                    s.nc = None                              # the NATS client gave up its own tries: the session opens anew
                async def go():
                    ts = [asyncio.ensure_future(cl.session_loop(s)) for s in cl.ordered()]
                    try:
                        await asyncio.wait_for(cl.stop.wait(), 8)
                    except asyncio.TimeoutError:
                        pass
                    for t in ts:
                        t.cancel()
                    await asyncio.gather(*ts, return_exceptions=True)
                run(go())
                lg = open(cl.p("client.log")).read()
                step(cl.stop.is_set() and cl.info["refused"] == "key_refused" and len(opens) >= 3 * n and
                     (n == 1 or "every broker of the list refuses this key" in lg),
                     "(fix 1) %s: the key refused when the session opens the connection again (after the NATS client's "
                     "own tries) stops the client (key_refused, exit 4), as one broker alone always did" % (
                         "one broker alone" if n == 1 else "three brokers, all refusing"))
        finally:
            c.RETRY_FIRST = real_first
        # finding 2: one broker under two names (an IP for its name, an alias): the same server id
        cl = three_fakes(os.path.join(d, "u") if os.makedirs(os.path.join(d, "u")) is None else d, mkey.pub)
        s0, s2 = cl.sessions[KEYURL], cl.sessions[B2]
        s0.server_id = "NSRV1"
        tw = cl.twin_of(s2, "NSRV1")
        cl.park_dup(s2, tw)
        cl.park_dup(s2, tw)
        cl.st["done"]["t-dupl000001"] = {"at": q.now(), "outcome": "pass", "task_expires_at": q.now() + 600, "broker": B2}
        cl.sync_info()
        stj = q.read_json(cl.p("status.json"))
        lg = open(cl.p("client.log")).read()
        step(tw is s0 and cl.twin_of(s2, "NSRV2") is None and cl.twin_of(s0, "NSRV1") is None and s2.dup_of == KEYURL and
             cl.route("t-dupl000001") is s0 and stj["brokers"][B2]["error"].startswith("same broker as " + KEYURL) and
             lg.count("is the same broker as") == 1 and c.server_id_of(type("N", (), {"_server_info": {"server_id": "X"}})()) == "X",
             "(fix F4) a list entry whose connection reaches the same NATS server (server id) as another is parked: not "
             "connected twice, said once in the log and in status.json; a task of it goes through the live connection")
    finally:
        loop.close()
        asyncio.set_event_loop(None)


def test_one_broker(d):
    """G: one broker alone behaves as before: the key file's broker, the old setter of one connection, the old log."""
    d = os.path.join(d, "one")
    os.makedirs(d, mode=0o700)
    cl = t16.make_client(d, q.Key(q.new_seed()[0]).pub)
    f = t16.FakeNC()
    cl.nc = f
    step(cl.brokers() == [KEYURL] and cl.nc is f and list(cl.sessions) == [KEYURL] and not cl.multi() and
         cl.route("t-anything01").nc is f and cl.at(cl.sessions[KEYURL]) == "",
         "one broker alone: the key file's; every message goes through its one connection; the log lines as before")


# ---------- Part B: three local brokers ----------
PORTS, HPORTS, HOSTILE, RELAY = (14221, 14222, 14223), (18221, 18222, 18223), 14229, 14230


class Relay:
    """A plain TCP relay to a broker (TLS passes through it untouched): down() closes every connection and turns new
    ones away, so the client cannot reach the broker while the broker itself (and the master's link to it) runs on."""
    def __init__(self, port, target):
        self.port, self.target, self.up, self.ws, self.srv = port, target, True, [], None
    async def start(self):
        self.srv = await asyncio.start_server(self.handle, "127.0.0.1", self.port)
    async def handle(self, r, w):
        if not self.up:
            w.close()
            return
        try:
            ur, uw = await asyncio.open_connection("127.0.0.1", self.target)
        except OSError:
            w.close()
            return
        self.ws += [w, uw]
        async def pipe(a, b):
            try:
                while True:
                    data = await a.read(65536)
                    if not data:
                        break
                    b.write(data)
                    await b.drain()
            except Exception:
                pass
            finally:
                b.close()
        await asyncio.gather(pipe(r, uw), pipe(ur, w))
    def down(self):
        self.up = False
        for w in self.ws:
            w.close()
        self.ws = []
    def close(self):
        self.down()
        if self.srv:
            self.srv.close()


def sh(*a, **kw):
    return subprocess.run(list(a), capture_output=True, text=True, **kw)


def make_pki(pd):
    os.makedirs(pd, mode=0o700)
    ec = ["-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes"]
    with open(os.path.join(pd, "san.ext"), "w") as f:
        f.write("subjectAltName=DNS:localhost,IP:127.0.0.1")
    for ca in ("ca", "evil"):
        r = sh("openssl", "req", "-x509", *ec, "-keyout", ca + ".key", "-out", ca + ".crt", "-days", "2", "-subj",
               "/CN=qnx-test-" + ca, "-addext", "basicConstraints=critical,CA:TRUE", "-addext",
               "keyUsage=critical,keyCertSign,cRLSign", cwd=pd)
        r2 = sh("openssl", "req", *ec, "-keyout", ca + "-srv.key", "-out", ca + "-srv.csr", "-subj", "/CN=localhost", cwd=pd)
        r3 = sh("openssl", "x509", "-req", "-in", ca + "-srv.csr", "-CA", ca + ".crt", "-CAkey", ca + ".key",
                "-CAcreateserial", "-out", ca + "-srv.crt", "-days", "2", "-extfile", "san.ext", cwd=pd)
        if r.returncode or r2.returncode or r3.returncode:
            raise RuntimeError("openssl: %s" % (r.stderr + r2.stderr + r3.stderr)[-200:])
    return {k: os.path.join(pd, v) for k, v in (("ca", "ca.crt"), ("crt", "ca-srv.crt"), ("key", "ca-srv.key"),
                                                 ("evil_crt", "evil-srv.crt"), ("evil_key", "evil-srv.key"))}


async def flow(d, server_bin, btools):
    pki = make_pki(os.path.join(d, "pki"))
    url = ["tls://localhost:%d" % p for p in PORTS]
    bdirs = [os.path.join(d, "b%d" % i) for i in range(3)]
    mkey, mseq, ckey = q.Key(q.new_seed()[0]), q.SeqStore(), q.Key(q.new_seed()[0])
    py = sys.executable
    for i in range(3):
        r = sh(py, os.path.join(btools, "broker_setup.py"), "--dir", bdirs[i], "--master-public-key", mkey.pub,
               "--server-bin", server_bin, "--tls-cert", pki["crt"], "--tls-key", pki["key"], "--ca-cert", pki["ca"],
               "--listen", "127.0.0.1:%d" % PORTS[i], "--http-port", str(HPORTS[i]))
        r2 = sh(py, os.path.join(btools, "broker_ctl.py"), "start", "--dir", bdirs[i], "--offer-window", "2",
                "--deliver-timeout", "4")
        if r.returncode or r2.returncode:
            raise RuntimeError("broker %d: %s %s" % (i, r.stdout[-200:], r2.stdout[-300:]))
    events = [[], [], []]
    m = []
    for i in range(3):
        nc = await q.connect(url[i], mkey, q.S.inbox("m"), ca_file=pki["ca"])
        async def on_evt(msg, i=i):
            events[i].append(q.loads(msg.data))
        await nc.subscribe("qnx.b.evt.>", cb=on_evt)
        kl = {"version": 1, "terms_sha256": "", "keys": [{"public_key": ckey.pub, "role": "client", "serves": ""}]}
        r = await q.request_json(nc, q.S.KEYS_SET, q.seal(mkey, "keys", kl, mseq, cid="master"), timeout=8)
        if r.get("applied") != 1:
            raise RuntimeError("key list not applied on broker %d: %s" % (i, r))
        m.append(nc)
    step(True, "three standalone brokers (one authority, no link between them) run; the master's key list is applied "
               "on each")
    # a hostile endpoint: a TLS server whose certificate comes from ANOTHER authority
    got_bytes = []
    async def hostile(reader, writer):
        try:
            got_bytes.append(len(await asyncio.wait_for(reader.read(4096), 3)))
        except Exception:
            got_bytes.append(0)
        writer.close()
    ectx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ectx.load_cert_chain(pki["evil_crt"], pki["evil_key"])
    hsrv = await asyncio.start_server(hostile, "127.0.0.1", HOSTILE, ssl=ectx)
    evil = "tls://localhost:%d" % HOSTILE
    # the client: key file names broker 0; the list (fake GitHub) names brokers 1 and 2
    tf, tok = token_file(d)
    gh = FakeGitHub(tok, text=json.dumps({"brokers": [url[1], url[2]]}) + "\n")
    sd = os.path.join(d, "client")
    os.makedirs(sd, mode=0o700)
    kf = os.path.join(d, "client-key.json")
    with open(os.open(kf, os.O_WRONLY | os.O_CREAT, 0o600), "w") as f:
        json.dump({"format": "qnx-client-key/1", "seed": ckey.seed_for_connect(), "public_key": ckey.pub, "cid": ckey.cid,
                   "broker_url": url[0], "ca_pem": open(pki["ca"]).read(), "master_public_key": mkey.pub,
                   "client_release_sha256": "", "lab": True}, f)
    runner = os.path.join(d, "runner.py")
    with open(runner, "w") as f:
        f.write("import json, os, sys, time\ntd = sys.argv[1]\nrel = os.path.join(os.path.dirname(os.path.dirname(td)), "
                "'release-' + os.path.basename(td))\nend = time.time() + 90\nwhile not os.path.exists(rel) and "
                "time.time() < end:\n    time.sleep(0.1)\njson.dump({'outcome': 'pass', 'steps': [], 'findings': []}, "
                "open(os.path.join(td, 'result.json'), 'w'))\n")
    env = dict(os.environ, QNX_BROKER_LIST_REPO="o/brokers", QNX_BROKER_LIST_PATH="brokers.json", QNX_BROKER_LIST_REF="main",
               QNX_BROKER_LIST_EVERY="5", QNX_GIT_API="http://127.0.0.1:%d" % gh.port, QNX_GIT_TOKEN_FILE=tf)
    out = open(os.path.join(d, "client.out"), "w")
    cp = subprocess.Popen([py, os.path.join(HERE, "client.py"), "run", "--key-file", kf, "--state-dir", sd, "--caps", "api",
                           "--runner", "%s %s" % (py, runner), "--announce-interval", "3", "--offer-hold", "1",
                           "--task-timeout", "120", "--fixer", "off", "--session-wait", "5"], stdout=out, stderr=out, env=env)
    cid = ckey.cid
    def status():
        try:
            return q.read_json(os.path.join(sd, "status.json")) or {}
        except ValueError:
            return {}
    def state():
        try:
            return q.read_json(os.path.join(sd, "state.json")) or {}
        except ValueError:
            return {}
    def reg(u):
        return ((status().get("brokers") or {}).get(u) or {}).get("registered") is True
    async def wait(pred, secs):
        end = time.time() + secs
        while time.time() < end:
            if pred():
                return True
            await asyncio.sleep(0.2)
        return pred()
    def ev(i, typ, **kw):
        return [e for e in events[i] if e.get("type") == typ and all((e.get("body") or {}).get(k) == v for k, v in kw.items())]
    async def put(i, tid):
        task = {"task_id": tid, "task_hash": q.task_hash("t", "t", ["api"], []), "name": "t", "description": "t",
                "needs": ["api"], "files": [], "expires_at": q.now() + 900}
        return await q.request_json(m[i], q.S.TASK_PUT, q.seal(mkey, "task", task, mseq, cid="master", task_id=tid,
                                                              expires_at=task["expires_at"]), timeout=8)
    def release(tid):
        open(os.path.join(sd, "release-" + tid), "w").close()
    def log():
        try:
            return open(os.path.join(sd, "client.log")).read()
        except OSError:
            return ""
    async def resend(i):
        await q.request_json(m[i], q.S.ACK, q.seal(mkey, "ack", {"upto": 0, "epoch": "", "resend": True}, mseq,
                                                 cid="master"), timeout=6)
    ver, other = [1, 1, 1], q.Key(q.new_seed()[0]).pub
    async def keys(i, with_client):
        """The master's key list on broker i, this client's key in it or not."""
        ver[i] += 1
        ks = [{"public_key": other, "role": "client", "serves": ""}] + \
             ([{"public_key": ckey.pub, "role": "client", "serves": ""}] if with_client else [])
        r = await q.request_json(m[i], q.S.KEYS_SET, q.seal(mkey, "keys", {"version": ver[i], "terms_sha256": "", "keys": ks},
                                                           mseq, cid="master"), timeout=8)
        return r.get("applied") == ver[i]
    def start(sdx, key_file=None, **extra):
        """A client of this key with its own state directory, no list repo (a local working copy or none)."""
        o = open(sdx + ".out", "w")
        p = subprocess.Popen([py, os.path.join(HERE, "client.py"), "run", "--key-file", key_file or kf, "--state-dir", sdx, "--caps",
                              "api", "--runner", "%s %s" % (py, runner), "--announce-interval", "3", "--offer-hold", "1",
                              "--task-timeout", "120", "--fixer", "off", "--session-wait", "5"], stdout=o, stderr=o,
                             env=dict(os.environ, QNX_BROKER_LIST_REPO="", **extra))
        return p, o
    def end(p, o):
        if p.poll() is None:
            p.send_signal(signal.SIGTERM)
            try:
                p.wait(20)
            except subprocess.TimeoutExpired:
                p.kill()
        o.close()
    def stat_of(sdx):
        try:
            return q.read_json(os.path.join(sdx, "status.json")) or {}
        except (OSError, ValueError):
            return {}
    def text(p):
        try:
            return open(p).read()
        except OSError:
            return ""
    async def fixes():
        """(1.12.0 fixes) on the real brokers: one broker written two ways; the key refused when the connection is opened
        again (one broker alone, as before); one broker refusing while the others accept, then all."""
        # F4: the key file names localhost:P0; the list names 127.0.0.1:P0 (the certificate names both) and LOCALHOST:P0
        sd2 = os.path.join(d, "client-dup")
        os.makedirs(sd2, mode=0o700)
        alias = "tls://127.0.0.1:%d" % PORTS[0]
        cb.working_write(sd2, [alias, "tls://LOCALHOST:%d" % PORTS[0]], "local")
        n0 = len(ev(0, "client.duplicate", cid=cid))
        p2, o2 = start(sd2)
        try:
            up2 = await wait(lambda: stat_of(sd2).get("registered") is True, 30)
            await asyncio.sleep(10)
            n1 = len(ev(0, "client.duplicate", cid=cid))
            await put(0, "s-f0000001-r1")
            okF = await wait(lambda: ev(0, "task.assigned", task_id="s-f0000001-r1", cid=cid), 20)
            open(os.path.join(sd2, "release-s-f0000001-r1"), "w").close()
            okFr = await wait(lambda: ev(0, "result", task_id="s-f0000001-r1"), 20)
            await asyncio.sleep(8)
            n2 = len(ev(0, "client.duplicate", cid=cid))
            bs = stat_of(sd2).get("brokers") or {}
            lg2 = text(os.path.join(sd2, "client.log"))
            same = [u for u, v in bs.items() if "same broker as" in (v.get("error") or "")]
            step(up2 and okF and okFr and n2 == n1 and n1 - n0 <= 4 and set(bs) == {url[0], alias} and len(same) == 1 and
                 lg2.count("disconnected from the broker") <= 2 and p2.poll() is None,
                 "(fix F4) one broker written three ways (key file localhost, list 127.0.0.1 and LOCALHOST): LOCALHOST is "
                 "the same entry; 127.0.0.1 reaches the same server id and is parked (%s); client.duplicate events %d "
                 "at the start, %d after that (0 wanted); a task and its result go through; no loop of connections" % (
                     same, n1 - n0, n2 - n1))
        finally:
            end(p2, o2)
        # G: one broker alone, its key removed while connected: the client stops with exit 4 (the error callback)
        sd3 = os.path.join(d, "client-refused1")
        os.makedirs(sd3, mode=0o700)
        p3, o3 = start(sd3)
        try:
            up3 = await wait(lambda: stat_of(sd3).get("registered") is True, 30)
            k3 = await keys(0, False)
            gone3 = await wait(lambda: p3.poll() is not None, 90)
            step(up3 and k3 and gone3 and p3.returncode == 4 and stat_of(sd3).get("refused") == "key_refused" and
                 "the broker refuses this key" in text(sd3 + ".out"),
                 "(G) one broker alone, its key removed while connected: the client stops, exit %s, refused=%r, as "
                 "before" % (p3.returncode, stat_of(sd3).get("refused")))
        finally:
            end(p3, o3)
        # G / fix 1 (the reviewer's run C3): one broker alone, out of reach longer than the NATS client's own tries
        # (lowered to 2 here; 60 in use), its key removed meanwhile: the key is refused only when the session opens the
        # connection again, and the client must stop with exit 4 as one broker always did (1.12.0 retried for ever)
        sd5 = os.path.join(d, "client-reopen1")
        os.makedirs(sd5, mode=0o700)
        rk = os.path.join(d, "relay-key.json")
        kb = json.load(open(kf))
        kb["broker_url"] = "tls://localhost:%d" % RELAY
        with open(os.open(rk, os.O_WRONLY | os.O_CREAT, 0o600), "w") as f:
            json.dump(kb, f)
        relay = Relay(RELAY, PORTS[0])
        await relay.start()
        k6 = await keys(0, True)
        p5, o5 = start(sd5, rk, QNX_TEST_RECONNECT_TRIES="2")
        try:
            lg5 = lambda: text(os.path.join(sd5, "client.log"))
            up5 = await wait(lambda: stat_of(sd5).get("registered") is True, 30)
            relay.down()
            closed5 = await wait(lambda: "connection closed: tried again" in lg5(), 40)   # 1.12: the session's own back-off
            k7 = await keys(0, False)                       # removed while the client cannot reach the broker
            relay.up = True
            gone5 = await wait(lambda: p5.poll() is not None, 120)
            reopen = closed5 or not hasattr(c, "BrokerSession")   # (1.11 has no sessions: it retries for ever itself)
            step(k6 and up5 and k7 and gone5 and p5.returncode == 4 and stat_of(sd5).get("refused") == "key_refused" and
                 "the broker refuses this key" in text(sd5 + ".out") and reopen,
                 "(fix 1, G) one broker alone out of reach longer than the NATS client's tries, its key removed meanwhile: "
                 "refused when the connection is opened again, the client stops, exit %s, refused=%r, as before%s" % (
                     p5.returncode, stat_of(sd5).get("refused"), " (via the re-open)" if closed5 else ""))
        finally:
            end(p5, o5)
            relay.close()
        # one broker refuses the key while two accept; then the two drop it too (refused on the re-open)
        sd4 = os.path.join(d, "client-refused3")
        os.makedirs(sd4, mode=0o700)
        k4 = await keys(0, True) and await keys(1, False)   # (broker 0 lost the key in the step before)
        cb.working_write(sd4, [url[1], url[2]], "local")
        p4, o4 = start(sd4, QNX_TEST_RECONNECT_TRIES="2")
        try:
            b1 = lambda: (stat_of(sd4).get("brokers") or {}).get(url[1]) or {}
            up4 = await wait(lambda: all(((stat_of(sd4).get("brokers") or {}).get(u) or {}).get("registered") for u in
                                         (url[0], url[2])) and "uthorization" in (b1().get("error") or ""), 40)
            await asyncio.sleep(8)
            st4 = stat_of(sd4)
            step(k4 and up4 and p4.poll() is None and not st4.get("refused") and b1().get("connected") is False,
                 "one broker refuses the key while two accept: the client runs on the two, names the refusing one "
                 "(error %r), refused=%r" % (b1().get("error"), st4.get("refused")))
            k5 = await keys(0, False) and await keys(2, False)
            gone4 = await wait(lambda: p4.poll() is not None, 120)
            step(k5 and gone4 and p4.returncode == 4 and stat_of(sd4).get("refused") == "key_refused" and
                 "every broker of the list refuses this key" in text(os.path.join(sd4, "client.log")),
                 "(fix 1) then the two drop the key too (refused when their connections are opened again): every broker "
                 "refuses it, the client stops, exit %s" % p4.returncode)
        finally:
            end(p4, o4)
    try:
        ok = await wait(lambda: all(reg(u) for u in url), 40)
        h = json.loads(sh(py, os.path.join(HERE, "client.py"), "health", "--state-dir", sd).stdout or "{}")
        step(ok and cp.poll() is None and all(ev(i, "register.announce", cid=cid) for i in range(3)) and
             h.get("registered") is True and set(h.get("brokers") or {}) == set(url),
             "the client holds a connection to EVERY broker of its list at once (the key file's, then the two the list "
             "repo names, read at the start) and is registered on each; health names each one")
        # offers from two brokers reach the one client; the busy rule over brokers; a task stays on its broker
        await put(0, "s-a0000001-r1")
        okA = await wait(lambda: ev(0, "task.assigned", task_id="s-a0000001-r1", cid=cid), 20)
        await put(1, "s-b0000001-r1")
        heldB = await wait(lambda: ev(1, "task.held", task_id="s-b0000001-r1"), 15)
        notB = not ev(1, "task.assigned", task_id="s-b0000001-r1")
        step(okA and heldB and notB and "offer s-b0000001-r1 not answered (coder rule: only a free client competes; busy" in log(),
             "the busy rule over brokers: while the client works a task of broker 1, broker 2's offer is not answered "
             "(its task is held there, never queued on the busy client)")
        release("s-a0000001-r1")
        okRes = await wait(lambda: ev(0, "result", task_id="s-a0000001-r1"), 20)
        okB = await wait(lambda: ev(1, "task.assigned", task_id="s-b0000001-r1", cid=cid), 25)
        step(okRes and okB, "free again: the result goes to broker 1, the client announces to every broker and broker 2's "
                            "held task is offered again and given to it: offers from two brokers reach the one client")
        release("s-b0000001-r1")
        okResB = await wait(lambda: ev(1, "result", task_id="s-b0000001-r1"), 20)
        await asyncio.sleep(1)
        cross = [ev(i, "result", task_id=t) + ev(i, "status", task_id=t) for i, t in
                 ((1, "s-a0000001-r1"), (2, "s-a0000001-r1"), (0, "s-b0000001-r1"), (2, "s-b0000001-r1"))]
        recs = state().get("done") or {}
        step(okResB and ev(0, "result", task_id="s-a0000001-r1") and ev(1, "result", task_id="s-b0000001-r1") and (recs.get("s-a0000001-r1") or {}).get("broker") == url[0] and
             (recs.get("s-b0000001-r1") or {}).get("broker") == url[1],
             "(1.16.0) messages take turns among the brokers and each task's result also reaches the broker that "
             "dispatched it (the task record keeps the broker)")
        # one broker down and back
        await put(2, "s-c0000001-r1")
        okC = await wait(lambda: ev(2, "task.assigned", task_id="s-c0000001-r1", cid=cid), 20)
        r = sh(py, os.path.join(btools, "broker_ctl.py"), "stop", "--dir", bdirs[2])
        down = await wait(lambda: not reg(url[2]) and not ((status().get("brokers") or {}).get(url[2]) or {}).get("connected"), 20)
        release("s-c0000001-r1")
        waits = await wait(lambda: "s-c0000001-r1" in (state().get("outbox") or {}), 30)
        await put(0, "s-d0000001-r1")
        okD = await wait(lambda: ev(0, "task.assigned", task_id="s-d0000001-r1", cid=cid), 20)
        release("s-d0000001-r1")
        okDr = await wait(lambda: ev(0, "result", task_id="s-d0000001-r1"), 20)
        h2 = json.loads(sh(py, os.path.join(HERE, "client.py"), "health", "--state-dir", sd).stdout or "{}")
        step(okC and r.returncode == 0 and down and waits and okD and okDr and h2.get("broker_down") is False and
             h2.get("registered") is True and h2["brokers"][url[2]]["connected"] is False and
             not any(ev(i, "result", task_id="s-c0000001-r1") for i in (0, 1)),
             "broker 3 down: its task's result waits in the outbox (never sent through another broker), the other "
             "brokers go on (a task of broker 1 is taken and answered), health is not broker_down")
        r = sh(py, os.path.join(btools, "broker_ctl.py"), "start", "--dir", bdirs[2], "--offer-window", "2",
               "--deliver-timeout", "4")
        back = await wait(lambda: reg(url[2]), 90)
        sentC = await wait(lambda: "s-c0000001-r1" not in (state().get("outbox") or {}), 30)
        await wait(lambda: m[2].is_connected, 20)
        for _ in range(20):
            if ev(2, "result", task_id="s-c0000001-r1"):
                break
            try:
                await resend(2)
            except Exception:
                pass
            await asyncio.sleep(1)
        step(r.returncode == 0 and back and sentC and ev(2, "result", task_id="s-c0000001-r1") and
             not any(ev(i, "result", task_id="s-c0000001-r1") for i in (0, 1)),
             "broker 3 back: the client connects and registers again by itself and the waiting result goes to broker "
             "3 (and only there)")
        # chat: a master's message through broker 2; the answer goes back through broker 2
        k = await q.request_json(m[1], "qnx.m.cchat", q.seal(mkey, "cchat", {"to": cid, "type": "say", "id": "k-0000000000c1",
                                 "kind": "ask", "text": "Which version runs there?", "re": ""}, mseq, cid="master"), timeout=6)
        await wait(lambda: "k-0000000000c1" in ((state().get("chat_from") or {})), 10)
        ca = sh(py, os.path.join(HERE, "client_chat.py"), "answer", "--re", "k-0000000000c1", "--text", "coder 1.12.0",
                "--state-dir", sd)
        okChat = await wait(lambda: ev(1, "client.chat", cid=cid), 10)
        step(k.get("delivered") is True and ca.returncode == 0 and okChat and not ev(0, "client.chat") and
             not ev(2, "client.chat"),
             "chat: the answer to a master's message goes back through the broker the message came from")
        # the list: removed in the repo -> the connection is closed; added again -> connected again (no restart)
        gh.text = json.dumps({"brokers": [url[2]]}) + "\n"
        gone = await wait(lambda: url[1] not in (status().get("brokers") or {}), 25)
        left = await wait(lambda: ev(1, "register.remove", cid=cid, why="left"), 10)
        step(gone and left and reg(url[0]) and reg(url[2]) and cp.poll() is None,
             "the list re-read from the repo (every 5 s here): a broker taken out is closed (it is told: leave), the "
             "others stay, no restart")
        conf = os.path.join(d, "app.env")
        with open(conf, "w") as f:
            f.write("QNX_HOME=%s\nQNX_KEY_FILE=%s\nQNX_STATE_DIR=%s\nQNX_CAPS=api\nQNX_NS_PID_FILE=\nQNX_PYTHON=%s\n"
                    "QNX_BROKER_LIST_REPO=o/brokers\nQNX_BROKER_LIST_PATH=brokers.json\nQNX_BROKER_LIST_REF=main\n"
                    "QNX_GIT_API=http://127.0.0.1:%d\nQNX_GIT_TOKEN_FILE=%s\n" % (d, kf, sd, py, gh.port, tf))
        app = lambda *a: subprocess.run([os.path.join(os.path.dirname(HERE), "app.sh"), "brokers"] + list(a),
                                        capture_output=True, text=True, env=dict(os.environ, QNX_CONFIG=conf),
                                        cwd=os.path.dirname(HERE))
        a1 = app("add", url[1])
        again = await wait(lambda: reg(url[1]), 30)
        a2 = app("add", evil)
        tried = await wait(lambda: ((status().get("brokers") or {}).get(evil) or {}).get("error"), 30)
        st = (status().get("brokers") or {}).get(evil) or {}
        step(a1.returncode == 0 and again and a2.returncode == 0 and tried and st.get("connected") is False and
             not any(got_bytes) and all(reg(u) for u in url),
             "./app.sh brokers add: the running client connects to the added broker within seconds; a hostile entry "
             "(another authority's certificate) is only a connection that fails the check: nothing is sent to it, the "
             "others stay registered")
        a3 = app("remove", evil)
        gone2 = await wait(lambda: evil not in (status().get("brokers") or {}), 25)
        gh.close()
        await asyncio.sleep(7)
        kept = all(reg(u) for u in url) and "broker list not read from GitHub: unreachable" in log()
        a4 = app("list")
        lst = json.loads(a4.stdout.strip().splitlines()[-1]) if a4.stdout.strip() else {}
        step(a3.returncode == 0 and gone2 and kept and lst.get("repo", {}).get("error") == "unreachable" and
             lst.get("working", {}).get("brokers") == [url[2], url[1]] and set(lst.get("connections") or {}) == set(url),
             "./app.sh brokers remove closes it; GitHub away: the last good copy stays and every connection with it; "
             "list shows the working copy, the repo error and the connections")
    finally:
        if cp.poll() is None:
            cp.send_signal(signal.SIGTERM)
            try:
                cp.wait(20)
            except subprocess.TimeoutExpired:
                cp.kill()
        await asyncio.sleep(1)
        lefts = [bool(ev(i, "register.remove", cid=cid, why="left")) for i in range(3)]
        step(cp.returncode == 0 and all(lefts) and status().get("connected") is False,
             "the client stops: it tells every broker that it leaves (%s)" % lefts)
        # G: one broker alone (an empty list, no repo): everything as before, on a real broker
        sd1 = os.path.join(d, "client1")
        os.makedirs(sd1, mode=0o700)
        out1 = open(os.path.join(d, "client1.out"), "w")
        cp1 = subprocess.Popen([py, os.path.join(HERE, "client.py"), "run", "--key-file", kf, "--state-dir", sd1, "--caps",
                                "api", "--runner", "%s %s" % (py, runner), "--announce-interval", "3", "--offer-hold", "1",
                                "--task-timeout", "120", "--fixer", "off", "--session-wait", "5"], stdout=out1, stderr=out1,
                               env=dict(os.environ, QNX_BROKER_LIST_REPO=""))
        try:
            st1 = lambda: q.read_json(os.path.join(sd1, "status.json")) or {}
            ok1 = await wait(lambda: st1().get("registered") is True, 30)
            await put(0, "s-e0000001-r1")
            okE = await wait(lambda: ev(0, "task.assigned", task_id="s-e0000001-r1", cid=cid), 20)
            open(os.path.join(sd1, "release-s-e0000001-r1"), "w").close()
            okEr = await wait(lambda: ev(0, "result", task_id="s-e0000001-r1"), 20)
            h1 = json.loads(sh(py, os.path.join(HERE, "client.py"), "health", "--state-dir", sd1).stdout or "{}")
            lg1 = open(os.path.join(sd1, "client.log")).read()
            # observable as on 1.11 (no field of 1.12 is asked): registered, the task and its result, health, the log
            step(ok1 and okE and okEr and h1.get("registered") is True and h1.get("broker_down") is False and
                 "brokers" not in h1 and "(broker " not in lg1 and "client up: connected to localhost:%d as" % PORTS[0] in lg1
                 and st1().get("connected") is True and not cb.working_read(sd1),
                 "one broker alone (an empty list, no repo): the key file's broker only, the task and its result through "
                 "it; health and the log lines as before")
        except Exception as e:
            step(False, "one broker alone: %s %s" % (type(e).__name__, str(e)[:120]))
        finally:
            cp1.send_signal(signal.SIGTERM)
            try:
                cp1.wait(20)
            except subprocess.TimeoutExpired:
                cp1.kill()
            out1.close()
        try:
            await fixes()
        except Exception as e:
            import traceback
            traceback.print_exc()
            step(False, "the fixes on real brokers: %s %s" % (type(e).__name__, str(e)[:160]))
        hsrv.close()
        for nc in m:
            try:
                await nc.close()
            except Exception:
                pass
        for b in bdirs:
            sh(py, os.path.join(btools, "broker_ctl.py"), "stop", "--dir", b)
        try:
            gh.close()
        except Exception:
            pass
        out.close()


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--dir", required=True)
    ap.add_argument("--server-bin", default=os.environ.get("QNX_TEST_SERVER_BIN", ""),
                    help="Part B: the nats-server binary (QNX_TEST_SERVER_BIN)")
    ap.add_argument("--broker-tools", default=os.environ.get("QNX_TEST_BROKER_TOOLS", ""),
                    help="Part B: the broker app's tools directory (QNX_TEST_BROKER_TOOLS)")
    ap.add_argument("--part", choices=["a", "b", "all"], default="all")
    a = ap.parse_args()
    d = os.path.abspath(a.dir)
    shutil.rmtree(d, ignore_errors=True)
    os.makedirs(d, mode=0o700)
    try:
        if a.part in ("a", "all"):
            for t in (test_list, test_github, test_routing, test_fixes, test_one_broker):
                t(os.path.join(d, t.__name__) if os.makedirs(os.path.join(d, t.__name__)) is None else d)
        if a.part in ("b", "all"):
            if a.server_bin and a.broker_tools:
                bd = os.path.join(d, "three")
                os.makedirs(bd, mode=0o700)
                asyncio.run(asyncio.wait_for(flow(bd, a.server_bin, a.broker_tools), 600))
            else:
                print("NOTE: part B (three local brokers) skipped: give --server-bin and --broker-tools", flush=True)
    except Exception as e:
        import traceback
        traceback.print_exc()
        step(False, "self-test stopped: %s %s" % (type(e).__name__, str(e)[:200]))
    finally:
        if os.environ.get("QNX_TEST_KEEP"):
            print("NOTE: kept %s" % d)
        else:
            shutil.rmtree(d, ignore_errors=True)
    print("RESULT: %s (client brokers self-test, %d of %d steps)" % ("PASS" if all(RES) and RES else "FAIL", sum(RES), len(RES)))
    sys.exit(0 if all(RES) and RES else 1)


if __name__ == "__main__":
    main()
