#!/usr/bin/env python3
"""client_chat: (coder client 1.8.0, broker 1.7.0) free chat between this client and the masters, THROUGH THE BROKER.

Any master of the network (primary or not) may write to this client:
  - talk  plain words;
  - ask   a question about this client, its app or its subagents: answer it (`answer`), plainly and truly;
  - do    an instruction: do it. The client's user has already approved every such instruction (the user's rule).
          Two limits stay: never send or show a seed, key, token or password, and never destroy the host's services.
The app takes each message once, keeps it (chat-in.jsonl in the state directory, mode 600) and confirms it to the
master at once (the receipt); the master sends it again every 2 minutes until that receipt.

This client may ask a master ONLY about the slice it holds: the expected output, the expected behaviour of the fix,
or the problem inside the current fix. A question names that slice's task id (--task); the broker refuses one that
names no slice this client holds (no_slice, not_your_slice). Never ask for more code, for the app's other functions,
or where the stubs sit and how the slice was split: the master refuses, and records it as suspicious behaviour.

  send --task TASK_ID --text TEXT | --text-file FILE    a question about the slice this client holds
  answer --re K-ID --text TEXT | --text-file FILE        the answer to a master's message
  close --re K-ID                                        a master's message that needs no words back (done)
  list [--open] [--last N]                               both sides, oldest first; --open: what waits on you
  clean                                                  (daily) messages older than a week leave the files
Every command prints ONE line of JSON; send/answer exit 0 sent, 2 refused, 3 not sent (the client does not run, or
the broker was not reached: send it again)."""
import argparse, json, os, re, secrets, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from qnx_common import Locked, Refused, denied_text, now, read_json, ID_RE

KINDS = ("talk", "ask", "do")
IN_RE = re.compile(r"^k-[0-9a-f]{12}$")          # a master's message
OUT_RE = re.compile(r"^c-[0-9a-f]{12}$")         # this client's
MAX = 2000
KEEP = 7 * 86400
SEATS = {"master": "primary", "standby": "standby"}


def check_text(text):
    text = str(text or "").strip()
    if not text or len(text) > MAX or any(ch not in "\n\t" and not ch.isprintable() for ch in text):
        raise Refused("bad_text", "1 to %d printable characters" % MAX)
    if denied_text(text.encode()):
        raise Refused("secret_in_text", "the text looks like it holds a secret: never send one")
    return text


def lines(path, rx):
    out = []
    try:
        with open(path) as f:
            for ln in f:
                try:
                    x = json.loads(ln)
                except ValueError:
                    continue
                if isinstance(x, dict) and isinstance(x.get("id"), str) and rx.match(x["id"]):
                    out.append(x)
    except OSError:
        pass
    return out


def append(path, obj):
    with Locked(path):
        new = not os.path.exists(path)
        with open(path, "a") as f:
            f.write(json.dumps(obj, sort_keys=True) + "\n")
        if new:
            os.chmod(path, 0o600)


def take_in(sd, signer, d, at):
    """The running client's part: a master's message, its signature already checked (signer: master, standby, m3..).
    Refused bad_chat for a wrong shape. False when it is here already."""
    if not isinstance(d, dict) or d.get("type") != "say" or not isinstance(d.get("id"), str) or not IN_RE.match(d["id"]) \
            or d.get("kind", "talk") not in KINDS or not (d.get("re", "") == "" or OUT_RE.match(str(d.get("re")))):
        raise Refused("bad_chat")
    text = check_text(d.get("text"))
    path = os.path.join(sd, "chat-in.jsonl")
    if any(x["id"] == d["id"] for x in lines(path, IN_RE)):
        return False
    append(path, {"id": d["id"], "at": at, "got_at": now(), "from": SEATS.get(signer, signer),
                  "kind": d.get("kind") or "talk", "re": d.get("re") or "", "text": text})
    return True


def new_out(sd, text, tid="", re_id=""):
    """A message of this client, checked, with its id: {id, task_id, re, text} (kept when the broker took it)."""
    text = check_text(text)
    if re_id and not IN_RE.match(re_id):
        raise Refused("bad_re", "the id (k-...) of the master's message")
    if re_id and not any(x["id"] == re_id for x in lines(os.path.join(sd, "chat-in.jsonl"), IN_RE)):
        raise Refused("unknown_re", "no master's message %s here (chat list)" % re_id)
    if tid and not ID_RE.fullmatch(tid):
        raise Refused("bad_task_id")
    if not re_id and not tid:
        raise Refused("no_slice", "a question names the slice it is about: --task TASK_ID")
    return {"id": "c-" + secrets.token_hex(6), "task_id": tid, "re": re_id, "text": text}


def sent(sd, m):
    append(os.path.join(sd, "chat-out.jsonl"), dict(m, at=now()))


def handled(sd):
    h = {x.get("re") for x in lines(os.path.join(sd, "chat-out.jsonl"), OUT_RE) if x.get("re")}
    return h | {x["id"] for x in lines(os.path.join(sd, "chat-done.jsonl"), IN_RE)}


def open_ids(sd):
    """The masters' messages that wait on this client: an ask or a do with no answer or close yet."""
    done = handled(sd)
    return sorted(x["id"] for x in lines(os.path.join(sd, "chat-in.jsonl"), IN_RE)
                  if x.get("kind") in ("ask", "do") and x["id"] not in done)


def list_(sd, only_open=False, last=30):
    op = set(open_ids(sd))
    out = [dict(x, frm="me") for x in lines(os.path.join(sd, "chat-out.jsonl"), OUT_RE)]
    out += [dict(x, open=x["id"] in op) for x in lines(os.path.join(sd, "chat-in.jsonl"), IN_RE)]
    if only_open:
        out = [x for x in out if x.get("open")]
    out.sort(key=lambda x: x.get("at") or 0)
    return {"ok": True, "open": len(op), "messages": out[-last:]}


def close(sd, re_id):
    if not re_id or not IN_RE.match(re_id) or \
            not any(x["id"] == re_id for x in lines(os.path.join(sd, "chat-in.jsonl"), IN_RE)):
        raise Refused("unknown_re", "the id (k-...) of a master's message here")
    append(os.path.join(sd, "chat-done.jsonl"), {"id": re_id, "at": now()})
    return {"ok": True}


def clean(sd):
    gone = 0
    for name, rx in (("chat-out.jsonl", OUT_RE), ("chat-in.jsonl", IN_RE), ("chat-done.jsonl", IN_RE)):
        path = os.path.join(sd, name)
        if not os.path.exists(path):
            continue
        with Locked(path):
            all_ = lines(path, rx)
            keep = [x for x in all_ if now() - int(x.get("at") or 0) <= KEEP]
            gone += len(all_) - len(keep)
            with open(path, "w") as f:
                f.write("".join(json.dumps(x, sort_keys=True) + "\n" for x in keep))
    return {"ok": True, "removed": gone}


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("cmd", choices=["send", "answer", "close", "list", "clean"])
    ap.add_argument("--state-dir", default=os.environ.get("QNX_STATE_DIR", ""))
    ap.add_argument("--task", default="")
    ap.add_argument("--re", default="")
    ap.add_argument("--text")
    ap.add_argument("--text-file")
    ap.add_argument("--open", action="store_true")
    ap.add_argument("--last", type=int, default=30)
    a = ap.parse_args()
    rc = 0
    try:
        if not a.state_dir:
            raise Refused("no_state_dir", "--state-dir or QNX_STATE_DIR")
        sd = os.path.abspath(a.state_dir)
        text = a.text
        if a.text_file:
            with open(a.text_file) as f:
                text = f.read()
        if a.cmd in ("send", "answer"):
            if a.cmd == "send" and (a.re or not a.task):
                raise Refused("no_slice", "a question names the slice it is about: --task TASK_ID")
            if a.cmd == "answer" and not a.re:
                raise Refused("bad_re", "--re: the id (k-...) of the master's message")
            new_out(sd, text, a.task, a.re)                      # checked here first: nothing to send otherwise
            from client import ask_running
            from qnx_common import pid_running
            if not pid_running(os.path.join(sd, "client.pid")):
                out, rc = {"ok": False, "code": "not_running", "detail": "the client does not run: nothing was sent"}, 3
            else:
                answered, rc, msg = ask_running(sd, {"kind": "chat", "task_id": a.task, "re": a.re, "text": text})
                out = {"ok": answered and rc == 0, "detail": msg}
                if not answered:
                    rc = 3
        elif a.cmd == "close":
            out = close(sd, a.re)
        elif a.cmd == "list":
            out = list_(sd, a.open, a.last)
        else:
            out = clean(sd)
        print(json.dumps(out, sort_keys=True))
        sys.exit(rc)
    except Refused as r:
        print(json.dumps({"ok": False, "code": r.code, "detail": r.detail}))
        sys.exit(2)


if __name__ == "__main__":
    main()
