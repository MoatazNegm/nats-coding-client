#!/usr/bin/env python3
"""client_selftest: proves the client program without a broker, in a throwaway directory.
The key file used here is a throwaway made for this test only (a real key file comes from the user).
Prints PASS/FAIL per step and RESULT; exit 0 or 1."""
import argparse, re, json, os, shutil, subprocess, sys
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import qnx_common as q
import client as c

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

def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--dir", required=True)
    d = os.path.abspath(ap.parse_args().dir)
    shutil.rmtree(d, ignore_errors=True)
    os.makedirs(d, mode=0o700)
    try:
        seed, pub = q.new_seed()
        mpub = q.new_seed()[1]
        key = q.Key(seed)
        body = {"format": "qnx-client-key/1", "seed": seed, "public_key": pub, "cid": key.cid, "broker_url": "tls://localhost:4222",
                "ca_pem": CA, "master_public_key": mpub, "client_release_sha256": c.release_hash(), "lab": True}
        kf = os.path.join(d, "key.json")
        def write(b, mode=0o600):
            if os.path.exists(kf):
                os.remove(kf)
            fd = os.open(kf, os.O_WRONLY | os.O_CREAT, mode)
            with os.fdopen(fd, "w") as f:
                json.dump(b, f)
            os.chmod(kf, mode)
        write(body)
        k2 = c.load_key_file(kf)[1]
        step(k2.pub == pub and seed not in repr(k2), "a mode-600 key file loads; the seed is not shown")
        write(body, 0o644)
        step(refused(lambda: c.load_key_file(kf), "key_file_mode"), "a key file with a wider mode is refused")
        write(dict(body, public_key=mpub))
        step(refused(lambda: c.load_key_file(kf), "bad_key_file"), "a key file whose seed and public key differ is refused")
        write(dict(body, client_release_sha256="0" * 64))
        step(c.load_key_file(kf)[1].pub == pub and re.match(r"^coder-1\.6:[0-9a-f]{32}$", c.announce_version()) and
             q.CODE_RE.match(c.announce_version()),
             "(1.6.1) the key is the identity only: an older key file pinning another release still loads; the release "
             "travels in the announce instead (a code the broker passes on)")
        write(dict(body, broker_url="nats://localhost:4222"))
        step(refused(lambda: c.load_key_file(kf), "bad_key_file"), "a broker address without TLS is refused")
        step(refused(lambda: q.check_tags(["can do everything"], vocab=q.VOCAB), "bad_capabilities"), "capabilities are coded tags from the vocabulary only")
        mkey = q.Key(q.new_seed()[0])
        task = {"task_id": "t-selftest01", "task_hash": "a" * 64, "name": "s", "description": "s", "needs": ["api"], "files": [],
                "expires_at": q.now() + 60}
        env = q.seal(mkey, "task", task, q.SeqStore(), cid="master", task_id="t-selftest01", expires_at=task["expires_at"])
        ok = q.open_env(env, mkey.pub, kind="task", cid="master") == task
        step(ok and refused(lambda: q.open_env(env, mpub, kind="task", cid="master"), "bad_signature"),
             "a task is accepted only with the pinned master key's signature")
        td = os.path.join(d, "tasks", "t-selftest01")
        os.makedirs(os.path.join(td, "files"))
        open(os.path.join(td, "files", "sheet.md"), "w").write("# s\n")
        json.dump(task, open(os.path.join(td, "task.json"), "w"))
        r = subprocess.run([sys.executable, os.path.join(HERE, "sample_runner.py"), td])
        out = json.load(open(os.path.join(td, "result.json")))
        res = q.make_result("t-selftest01", "a" * 64, out["outcome"], out["steps"], out["findings"])
        step(r.returncode == 0 and res["outcome"] == "pass" and len(res["result_hash"]) == 64, "the sample runner gives a coded result")
        step(refused(lambda: q.make_result("t-selftest01", "a" * 64, "pass", [], [{"code": "free text is not a code"}]), "not_coded"),
             "free text in a result is refused before anything is sent")
        seq = q.SeqStore(os.path.join(d, "seq.json"))
        e1, e2 = q.seal(key, "announce", {}, seq), q.seal(key, "announce", {}, seq)
        step(e1["nonce"] != e2["nonce"] and e2["seq"] > e1["seq"], "every announce is a new signed envelope (new nonce, growing sequence number)")
        good = {"url": "git://git.example/r-0123456789abcdef.git", "ref": "main", "base": "0" * 40, "bytes": 10}
        step(q.check_repo_ref(dict(good)) == good and
             refused(lambda: q.check_repo_ref(dict(good, url="ext::sh -c id")), "bad_repo_url") and
             refused(lambda: q.check_repo_ref(dict(good, url="https://u:tok@git.example/r.git")), "bad_repo_url") and
             refused(lambda: q.check_repo_ref(dict(good, key="x")), "bad_repo_ref"),
             "the name of a task's temp repo is a plain git URL: a transport that runs a command, a password in the URL or a key field is refused")
        # the scan before a result repo is published (the repo is PUBLIC) and the runner's minimal environment
        if shutil.which("git"):
            rd = os.path.join(d, "scan")
            os.makedirs(os.path.join(rd, "ui"))
            open(os.path.join(rd, "ui", "a.js"), "w").write("a\n")
            def g(*args):
                return q.git_run(rd, *args, name="selftest").stdout.decode().strip()
            g("init", "-q", "-b", "main"); g("add", "-A"); g("commit", "-q", "-m", "base")
            base = g("rev-parse", "HEAD")
            open(os.path.join(rd, "ui", "a.js"), "a").write("b\n")
            open(os.path.join(rd, "ui", "notes.js"), "w").write("-----BEGIN PRIVATE KEY-----\n")
            open(os.path.join(rd, ".env"), "w").write("A=1\n")
            os.symlink("/etc/hostname", os.path.join(rd, "ui", "l.js"))
            g("add", "-A", "-f"); g("commit", "-q", "-m", "work")
            hits = q.scan_change(rd, base, g("rev-parse", "HEAD"), q.deny_rules_of([]))
            step(hits == [(".env", ".env"), ("ui/l.js", "a link"), ("ui/notes.js", "content rule 1")],
                 "the scan before a result repo is published finds a denied name, a key-like text and a link, and not the clean edit")
        else:
            step(True, "the scan before a result repo is published (skipped: git is not installed; needed only for the capability repo)")
        # (apps 1.2.0) a fixer's result and progress line: only a repo NAME and one short line travel
        th = "a" * 64
        r = q.make_result("t-0123456789abcdef", th, "pass", fix_repo="https://github.com/Owner/qnx-fix-demo-20261208", note="fixed the guard")
        step(r["fix_repo"] == "https://github.com/Owner/qnx-fix-demo-20261208" and q.check_result(r) and
             q.check_result(q.make_result("t-0123456789abcdef", th, "fail", fix_repo="https://git.lab/Owner/qnx-fix-x")),
             "a result may name a fix repo (https://HOST/OWNER/NAME) and carry one short note")
        step(all(refused(lambda v=v: q.check_fix_repo(v), "bad_fix_repo") for v in
                 ("https://u:p@github.com/o/r", "git@github.com:o/r", "o/r?token=1", "a b", "https://h:99/o/r", "", "-x",
                  "qnx-fix-no-owner", "Owner/qnx-fix-x", "https://github.com/name")),
             "a fix repo with a user, password, port, query or space, without an owner, or without https://HOST is refused (bad_fix_repo)")
        step(q.travel_fix_repo("qnx-fix-legacy") is None and q.travel_fix_repo("qnx-fix-legacy", "o") ==
             "https://github.com/o/qnx-fix-legacy" and q.travel_fix_repo("o/n", None, "git.lab") == "https://git.lab/o/n"
             and q.travel_fix_repo("https://u:p@github.com/o/n") is None and q.travel_fix_repo(None) is None,
             "a fix repo kept before G6 is qualified when an owner is known, else left out (never raises)")
        step(q.qualify_fix_repo("o/n") == "https://github.com/o/n" and q.qualify_fix_repo("n", "o", "git.lab") ==
             "https://git.lab/o/n" and refused(lambda: q.qualify_fix_repo("n"), "bad_fix_repo"),
             "a fix repo travels as https://HOST/OWNER/NAME; a bare NAME without an owner is refused")
        h1 = q.make_result("t-0123456789abcdef", th, "pass", fix_repo="https://github.com/o/a")["result_hash"]
        h2 = q.make_result("t-0123456789abcdef", th, "pass", fix_repo="https://github.com/o/b")["result_hash"]
        h3 = q.make_result("t-0123456789abcdef", th, "pass", fix_repo="https://github.com/o/a", note="x")["result_hash"]
        h0 = q.make_result("t-0123456789abcdef", th, "pass")["result_hash"]
        step(len({h0, h1, h2, h3}) == 4 and h0 == q.result_hash("pass", [], []) and q.core_hash(r) == h0,
             "the result hash covers the fix repo and the note (a result without them keeps its old hash)")
        step(all(refused(lambda v=v: q.check_note(v), "bad_note") for v in
                 ("x" * 301, "two\nlines", "see https://u:pw@host/x", "", "-----BEGIN PRIVATE KEY-----")),
             "a note longer than 300 characters, of two lines, with a URL with a password or a key-like text is refused (bad_note)")
        step(q.check_status({"task_id": "t-1", "state": "progress", "phase": "waiting_fixer", "note": "working, no result yet"})
             and refused(lambda: q.check_status({"state": "free text here"}), "not_coded"),
             "a progress status carries a note; every other field of a status stays a short code")
        step(refused(lambda: q.check_result(dict(r, extra="x")), "bad_result"), "a result with any other extra field is refused")
        # (apps 1.3.0) the size rule: 50 KiB of file content per message, 96 KiB per message
        t0 = {"task_id": "t-0123456789abcdef", "task_hash": th, "name": "s", "description": "s", "needs": ["api", "repo"],
              "files": [{"name": "a.md", "sha256": th, "bytes": q.INLINE_MAX}], "expires_at": 1}
        fr = {"url": "git://git.example/f-0123456789abcdef.git", "ref": "files",
              "files": [{"name": "big.txt", "sha256": th, "bytes": q.INLINE_MAX + 1}]}
        step(q.check_task(dict(t0)) and q.check_task(dict(t0, files_repo=fr)) and
             refused(lambda: q.check_task(dict(t0, files=[dict(t0["files"][0], bytes=q.INLINE_MAX + 1)])), "bad_task") and
             refused(lambda: q.check_task(dict(t0, files_repo=dict(fr, url="https://u:p@git.example/f.git"))), "bad_repo_url"),
             "a task file of more than 50 KiB never comes inline: the signed task names a files repo (no password in its URL)")
        big = [{"code": "f%03d_%s" % (i, "x" * 58), "step": i, "sev": "s" * 60} for i in range(500)]
        rc = c.fit_result("t-0123456789abcdef", th, "fail", [{"n": i, "r": "y" * 60} for i in range(500)], big)
        step(rc["findings"][-1] == {"code": "result_cut"} and len(q.canon(rc)) < q.MSG_MAX - 1024 and q.check_result(rc) and
             refused(lambda: q.check_msg_size(b"x" * (q.MSG_MAX + 1)), "too_large"),
             "a result larger than 96 KiB is cut to fit (finding result_cut); no message above MSG_MAX is sent")
        os.environ["QNX_SELFTEST_HOSTCRED"] = "x"
        try:
            names = c.RUNNER_ENV + tuple(c.runner_env_names("QNX_SELFTEST_OK"))
            step("QNX_SELFTEST_HOSTCRED" not in names and "PATH" in names and "QNX_SELFTEST_OK" in names and
                 not any(n.startswith("QNX_") for n in c.RUNNER_ENV),
                 "the runner gets a minimal environment (PATH, HOME ... and the names in QNX_RUNNER_ENV), never the client's own")
        finally:
            del os.environ["QNX_SELFTEST_HOSTCRED"]
    except Exception as e:
        step(False, "self-test stopped: %s %s" % (type(e).__name__, str(e)[:120]))
    finally:
        shutil.rmtree(d, ignore_errors=True)
    print("RESULT: %s (client self-test, %d of %d steps)" % ("PASS" if all(RES) else "FAIL", sum(RES), len(RES)))
    sys.exit(0 if all(RES) else 1)

if __name__ == "__main__":
    main()
