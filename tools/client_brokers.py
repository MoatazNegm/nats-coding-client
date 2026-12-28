#!/usr/bin/env python3
"""client_brokers: (coder client 1.12.0) the LIST OF BROKERS this client connects to, every one at the same time.

Independent brokers: each broker of the list is a complete broker with its own dispatcher; there is no link between
them. The client holds one connection to EVERY broker of the list and listens on all of them (client.py). The list:
  - the working copy: <state dir>/brokers.json {"brokers": ["tls://HOST:PORT", ...], "source": ..., ...}. The key file's
    broker_url is always used FIRST and is the fallback when the list is empty or unreadable; at most MAX_BROKERS (9)
    brokers are used in all (the key file's one included; the repo's list holds at most 8, LIST_MAX). An address is
    taken in one spelling (host in lower case, no trailing dot: norm_url), so one broker written two ways is one.
  - its source: a file in a PRIVATE GitHub repo, read through the GitHub contents API with the GitHub token this node
    already has (QNX_GIT_TOKEN_FILE; QNX_BROKER_LIST_TOKEN_FILE names another, read-only one). Settings: QNX_BROKER_LIST_REPO
    (owner/name, default MoatazNegm/qnx-broker-list; empty: no repo, the working copy is used as it is),
    QNX_BROKER_LIST_PATH (default brokers.json), QNX_BROKER_LIST_REF (default main), QNX_BROKER_LIST_EVERY (seconds
    between two reads by the running client, default 300, at least 5), QNX_GIT_API (default https://api.github.com).
    The file is JSON ({"brokers": [...]} or a list) or plain text (one tls://HOST:PORT per line, # starts a comment).
  - when GitHub cannot be read (no token, a token that may not read the repo, no network) the LAST GOOD COPY stays.
  - a working copy without "source" is the 1.10/1.11 list LEARNED from a dispatcher: it is ignored (never used).
A wrong or hostile entry is only a connection attempt that fails: every broker must show a certificate of the authority
the key file pins (and the name in it), and nothing is sent before the TLS handshake. Every change of the list is logged.

  list                      the working copy, the repo copy, the brokers in use (and their connections when the
                            client runs); one line of JSON
  add tls://HOST:PORT       add a broker to the repo's list (contents API with the file's sha; re-read and retried
                            on a conflict, no other entry is lost); then the working copy is renewed
  remove tls://HOST:PORT    take a broker out of the repo's list (the same way)
  refresh                   read the repo's list now and renew the working copy (the running client follows within
                            a few seconds: it opens the new connections and closes the removed ones)
Exit codes: 0 done, 2 refused (a bad address, a duplicate, not listed, the list is full: 8 entries), 3 not done (GitHub not
reached or the token refused: nothing changed; try again). The token is never printed, logged or put in a URL."""
import argparse, base64, json, os, re, stat, sys, time, urllib.error, urllib.parse, urllib.request
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from qnx_common import Locked, Refused, now, read_json, write_json   # noqa: E402

BROKER_URL_RE = re.compile(r"^tls://[A-Za-z0-9.-]{1,253}:[0-9]{1,5}$")
MAX_BROKERS = 9                                  # brokers used in all, the key file's one included
LIST_MAX = MAX_BROKERS - 1                       # (1.12.0 fix) entries the repo's list may hold (`brokers add`): with the
                                                 # key file's broker 9 in all, so effective() never drops one it took
LIST_FILE = "brokers.json"
DEFAULT_REPO, DEFAULT_PATH, DEFAULT_REF, DEFAULT_EVERY, EVERY_MIN = "MoatazNegm/qnx-broker-list", "brokers.json", "main", 300, 5
DEFAULT_API = "https://api.github.com"
REPO_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9-]{0,38}/[A-Za-z0-9._-]{1,100}$")
PATH_RE = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9._-]{0,99}(/[A-Za-z0-9_][A-Za-z0-9._-]{0,99}){0,9}$")
REF_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._/-]{0,99}$")
TEXT_MAX = 64 * 1024                             # the largest list file taken
TRIES = 5                                        # add / remove: tries on a conflict (another change came first)


def norm_url(u):
    """(1.12.0 fix, F4) One spelling for one address: tls://HOST:PORT with HOST in lower case and without a trailing dot,
    PORT without leading zeros (tls://LOCALHOST.:04222 -> tls://localhost:4222). Names and certificates are not case
    sensitive, so this connects to the same broker; anything else (not a str, no tls://) comes back as it is."""
    if not isinstance(u, str):
        return u
    s = u.strip()
    if s[:6].lower() != "tls://" or ":" not in s[6:]:
        return u
    host, port = s[6:].rsplit(":", 1)
    host = host.lower()
    if host.endswith(".") and not host.endswith(".."):
        host = host[:-1]
    if port.isdigit() and 0 < len(port) <= 6:
        port = str(int(port))
    return "tls://%s:%s" % (host, port)


def valid_url(u):
    """A broker address: tls://HOST:PORT, HOST letters, digits, dots and dashes, PORT 1..65535."""
    if not isinstance(u, str) or not BROKER_URL_RE.match(u):
        return False
    host, port = u[len("tls://"):].rsplit(":", 1)
    return 0 < int(port) < 65536 and host[0] not in ".-" and host[-1] not in ".-" and ".." not in host


def parse_list(text):
    """(addresses, bad entries) of a list file: JSON {"brokers": [...]} or [...], or plain text (one address per line;
    empty lines and lines that begin with # are left out). A bad entry is left out (and named), never used; a file
    that is JSON of another shape is Refused bad_list (the last good copy stays)."""
    text = text.lstrip("\ufeff")
    s = text.strip()
    if s[:1] in ("{", "["):
        try:
            o = json.loads(s)
        except ValueError:
            raise Refused("bad_list", "the list file is not valid JSON")
        items = o.get("brokers") if isinstance(o, dict) else o
        if not isinstance(items, list):
            raise Refused("bad_list", "JSON list file without a \"brokers\" list")
    else:
        items = [x.strip() for x in s.splitlines()]
        items = [x for x in items if x and not x.startswith("#")]
    out, bad = [], []
    for x in items:
        n = norm_url(x)                              # (1.12.0 fix) one spelling: a repeat in another case is no new one
        if valid_url(n):
            if n not in out:
                out.append(n)
        else:
            bad.append(str(x)[:80])
    return out, bad


def split(key_url, urls):
    """(used, left out): the brokers used, in order, the key file's first, then the list's (each address in one
    spelling, norm_url; no repeat, the key file's broker in another spelling is a repeat), at most MAX_BROKERS in all;
    and the valid entries left out by that bound (the client logs them; `brokers list` names them)."""
    out, seen, left = [key_url], {norm_url(key_url)}, []
    for u in urls or []:
        n = norm_url(u)
        if valid_url(n) and n not in seen:
            seen.add(n)
            (out if len(out) < MAX_BROKERS else left).append(n)
    return out, left


def effective(key_url, urls):
    """The brokers used, in order (split): the key file's first, then the list's, at most MAX_BROKERS in all."""
    return split(key_url, urls)[0]


# ---------- the working copy (<state dir>/brokers.json) ----------
def working_read(sd):
    """The working copy, or None: a file without "source" is the 1.10/1.11 list learned from a dispatcher (ignored)."""
    try:
        w = read_json(os.path.join(sd, LIST_FILE))
    except (OSError, ValueError):
        return None
    if not isinstance(w, dict) or not isinstance(w.get("source"), str) or not isinstance(w.get("brokers"), list):
        return None
    return w


def working_urls(sd):
    w = working_read(sd)
    return [n for n in (norm_url(u) for u in w["brokers"]) if valid_url(n)] if w else []


def working_write(sd, urls, source, sha="", checked_at=None):
    """Write the working copy whole (atomic, mode 600, under its lock). Returns the list that was there before."""
    path = os.path.join(sd, LIST_FILE)
    with Locked(path):
        old = working_read(sd)
        write_json(path, {"brokers": list(urls), "source": source, "sha": sha or "", "changed_at":
                          (old or {}).get("changed_at") if old and old.get("brokers") == list(urls) else now(),
                          "checked_at": checked_at or now()})
    return [u for u in (old or {}).get("brokers", []) if valid_url(u)] if old else []


# ---------- settings and the GitHub contents API ----------
def config(env=None):
    """The list's settings from the environment (config.env). QNX_BROKER_LIST_REPO unset: the default repo; set and
    empty: no repo (the working copy alone)."""
    env = os.environ if env is None else env
    every = env.get("QNX_BROKER_LIST_EVERY") or str(DEFAULT_EVERY)
    try:
        every = max(EVERY_MIN, int(float(every)))
    except ValueError:
        every = DEFAULT_EVERY
    return {"repo": (env.get("QNX_BROKER_LIST_REPO") if "QNX_BROKER_LIST_REPO" in env else DEFAULT_REPO).strip(),
            "path": (env.get("QNX_BROKER_LIST_PATH") or DEFAULT_PATH).strip(),
            "ref": (env.get("QNX_BROKER_LIST_REF") or DEFAULT_REF).strip(), "every": every,
            "api": (env.get("QNX_GIT_API") or DEFAULT_API).strip().rstrip("/"),
            "token_file": (env.get("QNX_BROKER_LIST_TOKEN_FILE") or env.get("QNX_GIT_TOKEN_FILE") or "").strip()}


def source_of(cfg):
    return "github:%s@%s:%s" % (cfg["repo"], cfg["ref"], cfg["path"])


def check_config(cfg):
    if not cfg["repo"]:
        raise Refused("no_repo", "QNX_BROKER_LIST_REPO is empty: no repo list (the working copy is used as it is)")
    if not REPO_RE.match(cfg["repo"]) or not PATH_RE.match(cfg["path"]) or ".." in cfg["path"].split("/") or \
            not REF_RE.match(cfg["ref"]) or ".." in cfg["ref"]:
        raise Refused("bad_list_config", "QNX_BROKER_LIST_REPO (owner/name), _PATH or _REF is not a plain name")
    api = urllib.parse.urlsplit(cfg["api"])
    loop = api.scheme == "http" and api.hostname in ("127.0.0.1", "localhost") and api.port
    if not (api.scheme == "https" or loop) or api.username or api.password or api.query or api.fragment:
        raise Refused("bad_api", "QNX_GIT_API must begin with https:// (the token is never sent in the clear)")


def read_token(path):
    """The token from the token file: a plain file of this user, mode 600 or 400, one line. Its text never appears
    in an exception, a log line or an output."""
    if not path:
        raise Refused("no_token", "no token file (QNX_GIT_TOKEN_FILE, or QNX_BROKER_LIST_TOKEN_FILE): the list repo is private")
    try:
        st = os.lstat(path)
    except OSError:
        raise Refused("no_token", "the token file named by QNX_GIT_TOKEN_FILE is not there")
    if not stat.S_ISREG(st.st_mode) or st.st_uid != os.getuid() or stat.S_IMODE(st.st_mode) not in (0o600, 0o400):
        raise Refused("bad_token_file", "the token file must be a plain file of this user, mode 600 (it is not read)")
    try:
        with open(path) as f:
            t = f.read(4096)
    except (OSError, UnicodeDecodeError):
        raise Refused("bad_token_file", "the token file cannot be read")
    t = t.strip()
    if not t or any(ch.isspace() or ch in "\"'\\" for ch in t) or not t.isprintable():
        raise Refused("bad_token_file", "the token file must hold the token on one line and nothing else")
    return t


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None                               # never followed: the token would go to another address


_OPENER = urllib.request.build_opener(_NoRedirect)


def _call(cfg, method, url, body=None, timeout=15):
    """One API call: (HTTP status, JSON answer or {}). Refused unreachable when no answer came."""
    req = urllib.request.Request(url, method=method, data=None if body is None else json.dumps(body).encode())
    req.add_header("Accept", "application/vnd.github+json")
    req.add_header("X-GitHub-Api-Version", "2022-11-28")
    req.add_header("User-Agent", "qnx-broker-list")
    req.add_header("Authorization", "Bearer " + read_token(cfg["token_file"]))
    if body is not None:
        req.add_header("Content-Type", "application/json")
    try:
        with _OPENER.open(req, timeout=timeout) as r:
            status, raw = r.status, r.read(TEXT_MAX * 2)
    except urllib.error.HTTPError as e:
        status, raw = e.code, (e.read(4096) if e.fp else b"")
    except (urllib.error.URLError, OSError, ValueError) as e:
        reason = getattr(e, "reason", e)
        raise Refused("unreachable", "GitHub was not reached (%s)" % (type(reason).__name__ if not isinstance(reason, str) else reason[:60]))
    try:
        obj = json.loads(raw.decode("utf-8")) if raw else {}
    except ValueError:
        obj = {}
    return status, obj if isinstance(obj, dict) else {}


def _contents_url(cfg):
    return "%s/repos/%s/contents/%s" % (cfg["api"], cfg["repo"], urllib.parse.quote(cfg["path"]))


def _refused_by(status, what):
    if status in (401, 403):
        return Refused("token_refused", "GitHub refused the token (HTTP %d) for %s: may it read the private list repo?" % (status, what))
    if status == 404:
        return Refused("not_found", "GitHub answered 404 for %s: the repo or the file is not there, or the token may not "
                                    "read the private repo" % what)
    if status in (300, 301, 302, 303, 307, 308):
        return Refused("redirected", "GitHub answered with a redirect (HTTP %d) for %s: not followed" % (status, what))
    return Refused("github_http_%d" % status if 100 <= status < 600 else "github_failed", "GitHub answered HTTP %d for %s" % (status, what))


def fetch(cfg):
    """The repo copy: {"text", "sha", "brokers", "bad"}. Refused (with a code) when it cannot be read."""
    check_config(cfg)
    status, o = _call(cfg, "GET", _contents_url(cfg) + "?ref=" + urllib.parse.quote(cfg["ref"], safe=""))
    if status != 200:
        raise _refused_by(status, "the list file")
    if o.get("type") != "file" or o.get("encoding") != "base64" or not isinstance(o.get("content"), str) or \
            not isinstance(o.get("sha"), str):
        raise Refused("bad_list", "the answer is not one file (a directory, or a file larger than the API shows)")
    try:
        raw = base64.b64decode("".join(o["content"].split()), validate=True)
        text = raw.decode("utf-8")
    except (ValueError, UnicodeDecodeError):
        raise Refused("bad_list", "the list file is not UTF-8 text")
    if len(raw) > TEXT_MAX:
        raise Refused("bad_list", "the list file is larger than %d bytes" % TEXT_MAX)
    urls, bad = parse_list(text)
    return {"text": text, "sha": o["sha"], "brokers": urls, "bad": bad}


def refresh(sd, cfg):
    """Read the repo copy and renew the working copy. Returns (old list, new list, bad entries). Refused when the repo
    cannot be read: then the working copy (the last good copy) is left as it is."""
    got = fetch(cfg)
    old = working_write(sd, got["brokers"], source_of(cfg), got["sha"])
    return old, got["brokers"], got["bad"]


def edited(text, url, add):
    """The list file's text with url added (at the end) or removed, in the file's own form (JSON stays JSON with its
    other keys, plain text keeps its comments and order)."""
    s = text.strip()
    if not s:
        return json.dumps({"brokers": [url] if add else []}, indent=2) + "\n"
    if s[:1] in ("{", "["):
        o = json.loads(s)
        items = o["brokers"] if isinstance(o, dict) else o
        items = items + [url] if add else [x for x in items if norm_url(x) != url]
        if isinstance(o, dict):
            o["brokers"] = items
        else:
            o = items
        return json.dumps(o, indent=2) + "\n"
    lines = text.splitlines()
    if add:
        return "\n".join(lines + [url]) + "\n"
    return "\n".join(x for x in lines if norm_url(x.strip()) != url) + "\n"


def change(cfg, url, add, sd=None):
    """add / remove one broker in the repo's list (contents API PUT with the file's sha: a change made meanwhile by
    someone else gives a conflict, and then the file is read again and the change made again on it, so no other
    entry is lost). Returns the new list; renews the working copy when sd is given. (1.12.0 fix) The address is taken
    in one spelling (norm_url): tls://B2.example.:4222 is a duplicate of tls://b2.example:4222, and removes it. The
    repo's list holds at most LIST_MAX (8) entries: with the key file's broker, MAX_BROKERS (9) in all."""
    url = norm_url(url)
    if not valid_url(url):
        raise Refused("bad_url", "a broker address is tls://HOST:PORT (HOST letters, digits, dots, dashes)")
    check_config(cfg)
    for attempt in range(TRIES):
        got = fetch(cfg)
        if add and url in got["brokers"]:
            raise Refused("duplicate", "%s is in the list already" % url)
        if not add and url not in got["brokers"]:
            raise Refused("not_listed", "%s is not in the list" % url)
        if add and len(got["brokers"]) >= LIST_MAX:
            raise Refused("list_full", "the list holds %d brokers already (at most %d, the key file's broker makes %d)" % (
                len(got["brokers"]), LIST_MAX, MAX_BROKERS))
        try:
            text = edited(got["text"], url, add)
        except (ValueError, KeyError, TypeError):
            raise Refused("bad_list", "the list file cannot be changed safely: change it by hand")
        if parse_list(text)[0] != ([u for u in got["brokers"]] + [url] if add else [u for u in got["brokers"] if u != url]):
            raise Refused("bad_list", "the list file cannot be changed safely: change it by hand")
        msg = "brokers: %s %s" % ("add" if add else "remove", url)
        status, o = _call(cfg, "PUT", _contents_url(cfg), {"message": msg, "branch": cfg["ref"], "sha": got["sha"],
                                                         "content": base64.b64encode(text.encode()).decode()})
        if status in (200, 201):
            sha = ((o.get("content") or {}).get("sha") if isinstance(o.get("content"), dict) else "") or ""
            new = parse_list(text)[0]
            if sd:
                working_write(sd, new, source_of(cfg), sha)
            return {"brokers": new, "commit": msg, "tries": attempt + 1}
        if status in (409, 422) and attempt + 1 < TRIES:   # the file changed since it was read: read it again
            time.sleep(0.5 * (attempt + 1))
            continue
        if status in (409, 422):
            raise Refused("conflict", "the list file kept changing under this change (%d tries): nothing was changed" % TRIES)
        raise _refused_by(status, "the change of the list file")
    raise Refused("conflict", "nothing was changed")


# ---------- the command (./app.sh brokers ...) ----------
def key_links(key_file):
    """The broker links a text key file names ([] for a JSON key file)."""
    try:
        from client import load_key_file
        return load_key_file(key_file)[0].get("brokers") or [] if key_file else []
    except (Exception, SystemExit):
        return []


def key_broker(key_file):
    """The key file's broker_url (only that field is used; nothing else of the file is shown)."""
    if not key_file:
        return ""
    try:
        from client import load_key_file
        return load_key_file(key_file)[0]["broker_url"]
    except (Exception, SystemExit):
        return ""


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("cmd", choices=["list", "add", "remove", "refresh"])
    ap.add_argument("url", nargs="?", default="")
    ap.add_argument("--state-dir", default=os.environ.get("QNX_STATE_DIR", ""))
    ap.add_argument("--key-file", default=os.environ.get("QNX_KEY_FILE", ""))
    a = ap.parse_args(argv)
    cfg = config()
    out, rc = {"ok": True}, 0
    try:
        if not a.state_dir:
            raise Refused("no_state_dir", "--state-dir or QNX_STATE_DIR")
        sd = os.path.abspath(a.state_dir)
        links = key_links(a.key_file)
        if links:                                             # (1.16.0) the key file names the brokers: no repo
            if a.cmd != "list":
                raise Refused("no_repo", "the key file names the brokers: change its lines and restart the client")
            print(json.dumps({"ok": True, "in_use": split(links[0], links)[0], "source": "key file"}, sort_keys=True))
            return 0
        if a.cmd in ("add", "remove"):
            if not a.url:
                raise Refused("bad_url", "usage: brokers %s tls://HOST:PORT" % a.cmd)
            out.update(change(cfg, a.url, a.cmd == "add", sd if os.path.isdir(sd) else None))
            out["note"] = "the repo's list is changed; the running client follows within a few seconds (every app " \
                          "that reads this list follows at its next read)"
        elif a.cmd == "refresh":
            old, new, bad = refresh(sd, cfg)
            out.update(brokers=new, changed=old != new, added=[u for u in new if u not in old],
                       removed=[u for u in old if u not in new], bad=bad)
        else:
            w = working_read(sd)
            out["working"] = {k: w.get(k) for k in ("brokers", "source", "sha", "checked_at", "changed_at")} if w else None
            try:
                got = fetch(cfg)
                out["repo"] = {"brokers": got["brokers"], "sha": got["sha"], "bad": got["bad"], "source": source_of(cfg)}
            except Refused as r:
                out["repo"] = {"error": r.code, "detail": r.detail, "source": source_of(cfg) if cfg["repo"] else ""}
            kb = key_broker(a.key_file)
            out["in_use"], left = split(kb, working_urls(sd)) if kb else (working_urls(sd)[:MAX_BROKERS], working_urls(sd)[MAX_BROKERS:])
            if left:
                out["left_out"] = left                # (1.12.0 fix) over the bound of 9: not used (the client logs them)
            st = read_json(os.path.join(sd, "status.json")) if os.path.exists(os.path.join(sd, "status.json")) else None
            from qnx_common import pid_running
            if isinstance(st, dict) and pid_running(os.path.join(sd, "client.pid")) and isinstance(st.get("brokers"), dict):
                out["connections"] = {u: {k: v.get(k) for k in ("connected", "registered")} for u, v in st["brokers"].items()
                                      if isinstance(v, dict)}
    except Refused as r:
        out, rc = {"ok": False, "code": r.code, "detail": r.detail}, 2 if r.code in (
            "bad_url", "duplicate", "not_listed", "list_full", "no_state_dir", "bad_list", "bad_list_config", "bad_api",
            "no_repo") else 3
    print(json.dumps(out, sort_keys=True))
    return rc


if __name__ == "__main__":
    sys.exit(main())
