#!/usr/bin/env python3
"""client_check: health check of a client. One PASS/FAIL line per point, then RESULT; exit 0 or 1.
A running client is judged from its own status file (no second connection with the same key is opened);
a stopped one is checked by a short connection."""
import argparse, asyncio, os, stat, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from qnx_common import Refused, S, connect, lock_holder, pid_running, read_json
from client import load_key_file, runner_env_names, RUNNER_ENV, SECRET_NAME_RE

def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--key-file", required=True)
    ap.add_argument("--state-dir", required=True)
    ap.add_argument("--no-release-check", action="store_true")
    ap.add_argument("--ns-gone", action="store_true",
                    help="set by check.sh (lab): the running client sits in a network namespace that is not the lab broker's present one")
    ap.add_argument("--runner-env", default="", help="QNX_RUNNER_ENV: the names the runner gets besides the minimal set")
    ap.add_argument("--token-file", default="", help="QNX_GIT_TOKEN_FILE: the file with the git host credential, when one is used")
    a = ap.parse_args()
    res = []
    def point(ok, text, hint=""):
        res.append(bool(ok))
        print("%s: %s%s" % ("PASS" if ok else "FAIL", text, "" if ok or not hint else " -> " + hint))
    kf = key = None
    try:
        mode = stat.S_IMODE(os.stat(a.key_file).st_mode)
        point(mode == 0o600, "the key file is mode 600", "chmod 600 %s" % a.key_file)
        kf, key = load_key_file(a.key_file, not a.no_release_check)
        point(True, "the key file is a valid qnx-client-key/1 file for cid %s" % key.cid)
    except OSError:
        point(False, "the key file is there", "set QNX_KEY_FILE to the file you got from the user")
    except Refused as r:
        point(False, "the key file is valid (%s)" % r.code, "ask the user for a new key file")
    names = runner_env_names(a.runner_env)
    print("INFO: the runner gets a minimal environment (%s when set, the QNX_* values of its task)%s; never the client's own"
          % (", ".join(RUNNER_ENV[:4]) + " ...", " plus QNX_RUNNER_ENV: " + ", ".join(names) if names else ""))
    for n in names:
        if SECRET_NAME_RE.search(n):
            print("WARN: QNX_RUNNER_ENV hands %s to the runner and its name looks like a credential: whatever a runner can "
                  "read can end up in a PUBLIC result repo -> take it out of QNX_RUNNER_ENV" % n)
    if a.token_file:
        try:
            st = os.lstat(a.token_file)
            point(stat.S_ISREG(st.st_mode) and stat.S_IMODE(st.st_mode) in (0o600, 0o400) and st.st_uid == os.getuid(),
                  "the git host credential file (QNX_GIT_TOKEN_FILE) is a plain file of this user, mode 600",
                  "chmod 600 %s (it is never printed and never given to the runner)" % a.token_file)
        except OSError:
            point(False, "the git host credential file (QNX_GIT_TOKEN_FILE) is there", "put the token into that file, mode 600")
    running = bool(pid_running(os.path.join(a.state_dir, "client.pid")))   # the shared identity test
    async def reach():
        nc = await connect(kf["broker_url"], key, S.inbox(key.cid), ca_pem=kf["ca_pem"], name="qnx-client-check",
                           allow_reconnect=False, connect_timeout=4)
        await nc.close()
    if running:
        st = read_json(os.path.join(a.state_dir, "status.json")) or {}
        point(True, "the client runs")
        if a.ns_gone:
            point(False, "the running client sits in the lab broker's present network namespace",
                  "the lab namespace was made anew after this client started; it is cut off for good: ./app.sh restart")
        hint = "is the broker running? see client.log"
        if not st.get("connected") and key:
            # The running client is cut off. Does a NEW connection with the same key file get through? Then the
            # broker is fine and it is the running process that is stale: it keeps the key file, the authority
            # and (lab) the network namespace it was started with.
            try:
                asyncio.run(reach())
                hint = ("a new connection with this key file gets through, the running client does not: it keeps the key "
                        "file, the authority and (lab) the network namespace it was started with: ./app.sh restart")
            except Exception as e:
                hint = "a new connection fails too (%s): is the broker running (its ./app.sh check)? see client.log" % (
                    str(e)[:60] or type(e).__name__)
        point(st.get("connected"), "connected to the broker", hint)
        point(st.get("registered"), "registered by its announce (%d announces so far)" % st.get("announces", 0),
              "announce refused: %s" % (st.get("announce_code") or ("no answer; is the dispatcher running?" if st.get("connected")
                                                                     else "not connected (see the line above)")))
        bs = st.get("brokers") if isinstance(st.get("brokers"), dict) else {}
        if len(bs) > 1:                                  # (1.12.0) every broker of the list has its own connection
            for u, b in bs.items():
                b = b if isinstance(b, dict) else {}
                print("INFO: broker %s: %s, %s%s" % (u, "connected" if b.get("connected") else "NOT connected",
                                                     "registered" if b.get("registered") else "NOT registered",
                                                     " (%s)" % b["error"] if b.get("error") else ""))
        print("INFO: in progress: %s; queued: %d; done: %d; results not yet acknowledged: %d" % (
            ", ".join(([st["running"]] if st.get("running") else []) + (st.get("more") or [])) or "-", len(st.get("queue", [])), len(st.get("done", [])), len(st.get("outbox", []))))
    else:
        held, hp, _ = lock_holder(os.path.join(a.state_dir, "client.pid"))   # one install, one client: the lock says more
        point(False, "the client runs", "./app.sh start" if not held else
              "a client of this install runs WITHOUT a pid file (pid %s holds the lock client.lock: still starting, or its "
              "pid file was removed): ./app.sh restart ends it and starts a new one" % (hp or "?"))
        if key:
            try:
                asyncio.run(reach())
                point(True, "the broker is reachable and accepts this key")
            except Exception as e:
                point(False, "the broker is reachable and accepts this key (%s)" % (str(e)[:60] or type(e).__name__),
                      "Authorization Violation = the key is not in the master's applied list; other errors = broker down or wrong authority")
    print("RESULT: %s (check)" % ("PASS" if all(res) else "FAIL"))
    sys.exit(0 if all(res) else 1)

if __name__ == "__main__":
    main()
