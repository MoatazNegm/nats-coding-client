#!/usr/bin/env python3
"""coder client: the client (contributor node) of the CODER channel, built on the QNX NATS client (plan 18.3-18.7).

The coder rules (coder client 1.5):
- The coder master asks through the broker for a fix or a new feature; its signed task carries the request in
  detail and the NAME of a temporary git repo with the code. No code goes through the broker.
- Clients compete: the broker offers the task to every capable client; a client answers ONLY when it is free
  (nothing runs, nothing waits, no other offer in hand), and the first free client that answers wins it. A busy
  client (1.15.0: one that holds as many tasks as its capacity, --capacity, QNX_CAPACITY, default 1)
  does not answer at all (--ready-only, QNX_READY_ONLY=1, the default), so the broker never queues a task on
  it: when no client is free the task waits at the broker (held, no_answer) and is offered again on the next
  announce. A client announces at once when it has finished a task.
- The winner is busy until it has finished. Its reply is a PULL REQUEST to the master's temp repo (--reply pr,
  the default): the change is pushed and the pull request opened (on GitHub by --pr-cmd, examples/pr-github.sh:
  fork, push, open the pull request; in the lab: the ref refs/pull/N/head of the master's local temp repo), and
  the signed result names only {url: the master's temp repo, ref: pull/N/head, head: the commit}.

run           connect with the key file from the user, announce, answer the broker's offers (ready when idle),
              take tasks, keep the own queue on disk, run one task at a time (QNX_CAPACITY: more), send signed results; for a
              task with code: clone the temp git repo the signed task names, let the runner work in
              it, scan the runner's change for secrets (deny list by name and by content, links), and only
              then put the work into this client's OWN temp repo (public) and name that repo in the result
check         only prove the connection: key file, pinned authority, key accepted by the broker
queue         show the own queue and what is in progress
result        (a fixer) the result of a task that waits for a fixer, or a later result of a task that is done:
              result TASK_ID --repo OWNER/NAME [--outcome pass|fail|blocked|error] [--note TEXT]; the running client signs
              and sends it (only the repo NAME and one short line travel, never code). Without --outcome the first
              result is a pass; a later result keeps the outcome the task has (a note alone never makes a pass)
progress      (a fixer) one short line about the work on a task: progress TASK_ID TEXT; kept by the running client,
              sent at once, and given as the answer when the master asks (ask-progress)
status        (coder 1.6, the client supervisor) status TASK_ID CODE: one signed status with a code of the agreed
              forms (claim, ack:reject, ask:N, drop:ambiguous, exhausted, appeal:REASON, claim_timeout,
              p:ROLE:mN:eN:STEP:aN, done:mMODEL:eEFFORT:kKTOKENS:sSECONDS), sent by the running client; exit 0
              acknowledged, 2 refused, 3 not sent
notices       (coder 1.6) notices [TASK_ID] [--last N]: the master's notices this client accepted, decoded, one JSON
              line each (notices/<task>.jsonl, notices/_master.jsonl for alive)
health        (coder 1.6) one JSON line: client_running, connected, registered, last_alive_ago_s, master_down (no
              alive for 65 minutes), broker_down (not connected or not registered for 5 minutes); (1.12.0) with
              several brokers: connected / registered = at least one broker, broker_down = NO broker up and registered
              for 5 minutes, and "brokers" names each one
(1.12.0) Independent brokers: the client holds ONE connection to EVERY broker of its list (the key file's broker first,
then the shared list's, tools/client_brokers.py; ./app.sh brokers list|add|remove|refresh) and listens on all of them.
The client is busy as a whole (one running task, one queue, one offer in hand for all brokers). A task stays on the
broker it came from: its claim, statuses, progress, result, files_received and session go back through that broker (a
message for a broker that is down waits and goes when it is back); a chat answer goes back the way the master's
message came. Announce and leave go to every broker.
(coder 1.6, the go-ahead gate) A runner may END a task with NO result: it writes tasks/<id>/refused.json {"code": C}
(C one of claim_timeout, exhausted, drop:ambiguous, given_up, not_reproducible, split: REFUSALS) and exits 0. Nothing is published and nothing is
sent: the task is done here with the outcome "refused", as a withdrawn one (no failure counts at the master; the
runner has sent the status that says why). tools/supervisor_runner.py is that runner: it claims, waits for the master's
`go`, hands the task to the client supervisor and returns its answer. The runner gets QNX_TASK_TIMEOUT (seconds, the
hard limit after which this client stops it) and, when set, QNX_SUPERVISOR_CMD.
release-hash  print the sha256 of this client program's release (1.6.1: the master checks it, never the key file)
(1.3.0, the size rule) A task file larger than 50 KiB does not come through the broker: the signed task names a files
repo (files_repo {url, ref, files}); the client fetches it like a task's temp repo (the same allow list, git without
any credential), checks every file's size and sha256, puts the files beside the inline task files (tasks/<id>/files)
and tells the master with the signed status files_received (the master then deletes the files repo). A mismatch: the
task ends blocked, code files_fetch_failed, nothing of the files repo is used. No message of this client is larger
than MSG_MAX (96 KiB): a result whose steps and findings would make it larger is cut to fit, from the end, and carries
the finding result_cut (the runner's whole result stays in tasks/<id>/result.json on this node). When the master
has fetched this client's result repo it sends the notice repo_received: the client then deletes that repo (here,
and on its git host with --unpublish-cmd). The session bridge never sends a body larger than 50 KiB: it answers 413
body_too_large instead.
The client only dials out. It pins the certificate authority and the master's public key from the
key file, acts on a task or a note only with a valid master signature, and never prints the seed."""
import argparse, asyncio, base64, errno, glob, hashlib, json, os, random, re, secrets, shlex, shutil, signal, subprocess, sys, time, traceback
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from qnx_common import _task_dir, _plain  # noqa: E402  (validator run 28) the spool readers that never follow a link
from qnx_common import (Key, Refused, ReplayGuard, S, SeqStore, VOCAB, append_line, canon, check_chunk, check_files,
                        check_tags, check_task, connect, die, loads, make_result, now, open_env, read_json,
                        read_secret_file, request_json, result_expiry, seal, sha256hex, store_chunk, valid_pub, write_json,
                        answer_headers, b64e, b64d, single_instance, write_pid, HEX64_RE, CODE_RE,
                        allow_list, git_env, publish_repo, url_allowed, check_repo_url,
                        deny_file_lines, deny_rules_of, NO_REDIRECT,
                        check_fix_repo, check_note, pid_running, ID_RE, OUTCOMES, qualify_fix_repo, travel_fix_repo,
                        INLINE_MAX, MSG_MAX, check_msg_size, STATUS_STATES, unpublish_repo)
from client_names import scan_result  # noqa: E402  (1.17.1) the scan before a result repo is published
import client_dr  # noqa: E402  (1.4.0) a delegated standby master
import client_chat  # noqa: E402  (1.8.0) free chat with the masters through the broker
from client_records import slice_of, exhausted_read, given_up_read  # noqa: E402  slices this client failed or gave up
from qnx_common import RESULT_TTL  # noqa: E402
import client_brokers as cb  # noqa: E402  (1.12.0) the list of brokers: every one at the same time

CLIENT_VERSION = "coder-1.6"                 # coder client 1.6 (from qnxc-1.4): replies as a pull request on the
                                             # master's temp repo, answers an offer only when free (ready only);
                                             # 1.6: the notices of the keep-the-channel-open rules
GATHER_S = 0.4                                # (1.17.2) offers with a category wait this long for the others, lowest first
YIELD_FORGET_S = 900.0                        # (1.17.0) an offer not seen this long starts its wait again
DEP_DIRS = ("node_modules", "bower_components", ".pnpm-store", ".venv")   # (1.12.1) installed dependencies: never in a result
DEP_MARK = "# qnx-client: installed dependencies"
# (coder 1.6) the master's notices of plan sections 5, 12 and 13. Each one carries only {to, type, task_id} and, for
# some, one short code (code); `alive` names no task (task_id ""). They are recorded (notices/<task>.jsonl) for the
# client supervisor, who acts on them: go, reject, answered, warn_loop are only recorded here.
NOTICE_NEW = ("alive", "received", "go", "reject", "answered", "drop", "warn_loop", "done_ask", "update",
              "got")                       # (1.6.7) got: the master's receipt of one status of this client (code = it)
NOTICE_ONCE = ("go", "reject", "answered", "drop", "warn_loop", "done_ask", "withdraw")   # (1.6.7) a repeat is not new
DONE_ASK_RE = re.compile(r"^[1-5]$")        # (1.6.0) done_ask: the master's ask number for the done stats, 1..5
NOTICE_FIELDS = {"to", "type", "task_id", "code"}
MASTER_FILE = "_master"                      # notices/_master.jsonl: notices that name no task (alive)
RESEND_AFTER = 120                           # a result sent this long ago with no `received` goes again (1.6.7: 2 minutes)
STATUS_RETRY = 120                           # (1.6.7) a status the master has not confirmed (no got) goes again this often
STATUS_RETRY_AWAY = 1800                     # (1.6.7) ... this often while the master is not seen (the broker keeps it)
MASTER_FRESH_S = 35 * 60                     # (1.6.7) a notice of the master this recent: it counts as up (alive is 30 min)
STATUS_LIFE = 7 * 86400                      # (1.6.7) an unconfirmed status is sent again for a week at most
STATUS_OUT_MAX = 300
MASTER_DOWN_S = 65 * 60                      # no `alive` this long: the master is down (plan 13.4)
BROKER_DOWN_S = 5 * 60                       # not connected or not registered this long: the broker is unreachable
# (coder 1.6) the status codes a client supervisor sends (./app.sh status TASK CODE): the agreed vocabulary only, so
# nothing but a short code of a known form travels. started / progress / files_received are this program's own.
# (1.6.0) done:m<MODEL>:e<EFFORT>:k<KTOKENS>:s<SECONDS>: the done stats of the task (client_records.DONE_RE), at most
# 64 characters like every code (CODE_RE)
STATUS_CODE_RE = re.compile(r"^(claim|ack:reject|drop:ambiguous|exhausted|not_reproducible|split|claim_timeout|ask:[1-9][0-9]{0,2}"
                            r"|appeal:[a-z][a-z0-9_]{0,31}"
                            r"|done:m[A-Za-z0-9_.-]{1,40}:e[A-Za-z0-9_.-]{1,40}:k[1-9][0-9]{0,8}:s[1-9][0-9]{0,8}"
                            r"|p:[a-z][a-z0-9_-]{0,23}:m[0-9]{1,2}:e[0-9]{1,2}:[a-z][a-z0-9_-]{0,23}:a[0-9]{1,3}"
                            # (1.7.0) a stage of the work, for the master's stage engine (client_records.STAGE_RE)
                            r"|st:(?:coder|validator):(?:start|finish):r[0-9]{1,4}:i[0-9]{1,3}:m[A-Za-z0-9_.-]{1,16}"
                            r":e[A-Za-z0-9_.-]{1,12}(?::o[a-z][a-z0-9_]{0,15})?)$")
CAPACITY_MAX = 4          # (1.15.0) the most tasks one client runs at the same time (QNX_CAPACITY)
OVER_CAPACITY_S = 1800    # after a withdraw over_capacity: one task at a time for this long
SPOOL_KEEP = 86400           # (validator run 22) seconds the files of a task that never came stay in spool/
ID_OK = re.compile(r"^[A-Za-z0-9_-]{6,64}$")   # a task id that can name a directory of spool/ (as ID_RE: no dot)
# The runner does NOT get the client's environment (a credential of this node could sit in it and end up in a
# PUBLIC result repo). It gets these names when they are set, the QNX_TASK_* / QNX_SESSION_FILE / QNX_BRIDGE_URL /
# QNX_REPO_* values of its task, and the names the operator lists himself (--runner-env, QNX_RUNNER_ENV).
RUNNER_ENV = ("PATH", "HOME", "LANG", "LC_ALL", "LC_CTYPE", "TZ", "TMPDIR", "USER", "LOGNAME", "SHELL", "TERM")
ENV_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,99}$")
RUNNER_PASS = ("QNX_SUPERVISOR_CMD",)     # (coder 1.6) the operator's own settings for the shipped gate runner
# (coder 1.6) the codes with which a runner ends a task with NO result (tasks/<id>/refused.json): each is a refusal
# that counts as no failure, never a verdict on work (plan 13.1: claim_timeout; section 7: exhausted, drop:ambiguous)
REFUSALS = ("claim_timeout", "exhausted", "drop:ambiguous", "given_up", "not_reproducible", "split")   # (1.6.6) not_reproducible
SECRET_NAME_RE = re.compile(r"(?i)token|secret|passw|credential|private|api_?key|_key$|^key|auth|seed|cookie")

def runner_env_names(text):
    """The operator's own list of environment names for the runner (comma separated); a bad name ends the start."""
    names = [x.strip() for x in (text or "").split(",") if x.strip()]
    for n in names:
        if not ENV_NAME_RE.match(n):
            die("--runner-env (QNX_RUNNER_ENV) takes NAMES of environment variables, comma separated; %r is not a name "
                "(never a NAME=VALUE pair, never a value)" % n[:40])
    return names
HERE = os.path.dirname(os.path.abspath(__file__))
APP_SH = os.path.join(os.path.dirname(HERE), "app.sh")
CHORE_EVERY, CHORE_FIRST = 60, 1800                               # (1.14.0) the timed chores
CHORE_UPDATE_EVERY = int(os.environ.get("QNX_UPDATE_EVERY") or 7200)   # the user's order: an update check every 2 hours
CONTAINER_SKIPS = ("read_only", "not_a_checkout", "git_refused")  # a container: the operator updates the host clone
FIXER_MODES = ("auto", "all", "off")   # which tasks wait for a fixer's result instead of the runner (--fixer, QNX_FIXER)

def announce_version():
    """(1.6.1) The announce's client_version: CLIENT_VERSION and the first 32 hex characters of the release hash
    (the broker's code field allows [A-Za-z0-9_.:-], 64 at most; it passes it to the master unchanged)."""
    return "%s:%s" % (CLIENT_VERSION, release_hash()[:32])

def release_hash():
    h = hashlib.sha256()
    for p in sorted(glob.glob(os.path.join(HERE, "*.py"))):
        h.update(os.path.basename(p).encode() + b"\0" + open(p, "rb").read() + b"\0")
    return h.hexdigest()

TEXT_KEY = "QNXKEY1."


def parse_text_key(text):
    """(1.16.0) The TEXT key file: line 1 is the client key (QNXKEY1.<base64url of seed, master public key and
    authority>), every further line a broker link. Returns the same record as the JSON key file, plus "brokers"."""
    lines = [x.strip() for x in text.split("\n") if x.strip() and not x.strip().startswith("#")]
    try:
        body = lines[0][len(TEXT_KEY):]
        inner = json.loads(base64.urlsafe_b64decode(body + "=" * (-len(body) % 4)).decode("utf-8"))
        seed, master, ca = inner["seed"], inner["master_public_key"], inner["ca_pem"]
    except (ValueError, KeyError, TypeError, IndexError):
        raise Refused("bad_key_file", "the key line cannot be read")
    links = lines[1:]
    if not links or len(links) > cb.MAX_BROKERS or not all(x.startswith("tls://") for x in links):
        raise Refused("bad_key_file", "after the key line: 1 to %d broker links (tls://host:port), one per line" % cb.MAX_BROKERS)
    key = Key(seed)
    return {"format": "qnx-client-key/1", "seed": seed, "public_key": key.pub, "cid": key.cid, "broker_url": links[0],
            "brokers": links, "ca_pem": ca, "master_public_key": master, "client_release_sha256": "", "lab": False}


def load_key_file(path, release_check=True):
    """The key file from the user: seed, broker address, authority to pin, master public key. (1.6.1) The key is the
    client's IDENTITY only: client_release_sha256 is still read (older key files carry it) but no longer checked, so
    an app update never needs a new key. The master checks the release instead: the announce carries it
    (announce_version()), and a release the master does not know gets no go-ahead and an `update` notice.
    release_check is kept for the callers and does nothing."""
    text = read_secret_file(path)                            # refuses any mode but 600
    need = {"format", "seed", "public_key", "cid", "broker_url", "ca_pem", "master_public_key",
            "client_release_sha256", "lab"}
    if text.startswith(TEXT_KEY):
        kf = parse_text_key(text)
        need = need | {"brokers"}
    else:
        kf = loads(text)
    if not isinstance(kf, dict) or set(kf) != need or kf["format"] != "qnx-client-key/1":
        raise Refused("bad_key_file", "not a qnx-client-key/1 file")
    key = Key(kf["seed"])
    if key.pub != kf["public_key"] or key.cid != kf["cid"]:
        raise Refused("bad_key_file", "the seed does not match the public key in the file")
    if not valid_pub(kf["master_public_key"]):
        raise Refused("bad_key_file", "master public key")
    if not kf["broker_url"].startswith("tls://") or "BEGIN CERTIFICATE" not in kf["ca_pem"]:
        raise Refused("bad_key_file", "broker address must be tls:// and an authority must be given")
    return kf, key


BROKER_URL_RE = cb.BROKER_URL_RE
# (1.12.0) independent brokers: one connection to EVERY broker of the list (client_brokers), each with its own reconnect
RECONNECT_TRIES = 60          # the NATS client's own tries (about one a second) after a connection was lost; then the
                              # session tries again by itself with a back-off (RETRY_FIRST doubled up to RETRY_MAX)
try:                          # (1.12.0 fix) a self-test lowers it (QNX_TEST_RECONNECT_TRIES) to reach the re-open path fast
    RECONNECT_TRIES = max(1, int(os.environ.get("QNX_TEST_RECONNECT_TRIES") or RECONNECT_TRIES))
except ValueError:
    pass
AUTH_REFUSALS = 3             # "Authorization Violation" this many times in a row: the broker refuses this key
RETRY_FIRST, RETRY_MAX = 2.0, 60.0
LIST_POLL = 5                 # seconds between two looks at the working copy of the list (a change made by
                              # ./app.sh brokers is followed within this time)
CHAT_FROM_MAX = 500           # the masters' chat messages whose broker is remembered (the answer goes back that way)


class BrokerDown(ConnectionError):
    """(1.12.0) The broker a message must go through is not connected now (or left the list): nothing was sent."""


class BrokerSession:
    """(1.12.0) One broker of the list: its own NATS connection with its own reconnect, error / disconnect / reconnect
    callbacks, its own subscription to this client's down subjects (the client's one on_down handler), its own
    announce loop and registered flag, and a back-off while it cannot be reached. The client's own state (running,
    queue, the offer in hand) stays ONE for all brokers (the busy rule)."""
    def __init__(self, url):
        self.url, self.nc, self.task = url, None, None
        self.registered, self.closing, self.refused = False, False, ""
        self.announces, self.code, self.error, self.auth_errors = 0, "", "", 0
        self.backoff, self.retry_at, self.down_since = RETRY_FIRST, 0.0, now()
        self.standby, self.masters = None, None          # what this broker named in its last announce answer (DR)
        self.wake = None                                 # made in the running loop: ends a wait of the session early
        self.server_id = ""                              # (1.12.0 fix) the NATS server id of its live connection
        self.dup_of = ""                                 # (1.12.0 fix) the list entry that is the SAME broker (same
                                                         # server id): this one is not connected while that one is in use

    @property
    def up(self):
        return self.nc is not None and bool(getattr(self.nc, "is_connected", False)) and not self.closing

    @property
    def host(self):
        return self.url[len("tls://"):]


def server_id_of(nc):
    """(1.12.0 fix) The id the NATS server gave in its INFO on this connection ("" when it cannot be read)."""
    info = getattr(nc, "_server_info", None)
    sid = info.get("server_id") if isinstance(info, dict) else None
    return sid if isinstance(sid, str) else ""


NOT_JUDGED = ("not_open", "not_assigned", "task_hash_mismatch")   # a refusal of the master, not a verdict on a result

def judged(d):
    """True for the data of a receipt that carries a real verdict on a result."""
    return d.get("verdict") in ("accepted", "rejected") and d.get("why") not in NOT_JUDGED


def copy_spool(root, tid, files, dst):
    """(validator run 28) spool/ and tasks/ on two filesystems (no rename between them): the manifest's files are
    copied into dst, each read without following a link (a linked or plain-file task folder is Refused bad_spool);
    a file that is missing or not plain is not copied (check_files then says missing_file); the spool entry goes."""
    try:
        dfd = _task_dir(root, tid)
    except FileNotFoundError:
        return
    except Refused:
        drop_entry(os.path.join(root, tid))                          # a link leaves as itself
        raise
    try:
        os.makedirs(dst, mode=0o700)
        for f in files:
            try:
                fd = _plain(dfd, f["name"], os.O_RDONLY)
            except (FileNotFoundError, Refused):
                continue
            with os.fdopen(fd, "rb") as fh:
                b = fh.read(f["bytes"] + 1)
            with os.fdopen(os.open(os.path.join(dst, f["name"]), os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                                   0o600), "wb") as out:
                out.write(b)
    finally:
        os.close(dfd)
    drop_entry(os.path.join(root, tid))

def drop_entry(p):
    """(validator run 27) Remove p itself: a link or a file is unlinked (never what it points to), a folder removed."""
    try:
        if os.path.islink(p) or not os.path.isdir(p):
            os.unlink(p)
        else:
            shutil.rmtree(p, ignore_errors=True)
    except FileNotFoundError:
        pass

def check_status_code(c):
    """(coder 1.6) A status code of the client supervisor: CODE_RE and one of the agreed forms (STATUS_CODE_RE)."""
    if not isinstance(c, str) or not CODE_RE.fullmatch(c) or not STATUS_CODE_RE.fullmatch(c):
        raise Refused("bad_status_code", "one of claim, ack:reject, ask:N, drop:ambiguous, exhausted, not_reproducible, split, appeal:REASON, "
                                         "claim_timeout, p:ROLE:mN:eN:STEP:aN, done:mMODEL:eEFFORT:kN:sN (64 at most)")
    return c


def runner_refusal(td):
    """(coder 1.6) The code of tasks/<id>/refused.json when the runner ended the task with a refusal (REFUSALS), else
    None. A file that does not parse, or names another code, is no refusal (the runner's result counts as before)."""
    try:
        r = read_json(os.path.join(td, "refused.json"))
    except (OSError, ValueError):
        return None
    return r["code"] if isinstance(r, dict) and r.get("code") in REFUSALS else None


def check_new_notice(d):
    """(coder 1.6) A notice of the new types carries {to, type, task_id} and at most one short code: `alive` names no
    task (task_id ""), every other one a plain task id. Anything else is refused bad_notice."""
    tid = d.get("task_id")
    if set(d) - NOTICE_FIELDS or not isinstance(tid, str):
        raise Refused("bad_notice")
    if d["type"] in ("alive", "update"):              # (1.6.1) update: this app release is not one the master knows
        if tid != "":
            raise Refused("bad_notice")
    elif not ID_RE.fullmatch(tid) or tid == MASTER_FILE:
        raise Refused("bad_notice")
    if "code" in d and (not isinstance(d["code"], str) or not CODE_RE.fullmatch(d["code"])):
        raise Refused("bad_notice")
    if d["type"] == "done_ask" and not (isinstance(d.get("code"), str) and DONE_ASK_RE.fullmatch(d["code"])):
        raise Refused("bad_notice")                  # (1.6.0) the ask number 1..5 is required
    if d["type"] == "got" and not isinstance(d.get("code"), str):
        raise Refused("bad_notice")                  # (1.6.7) the status it confirms is required
    return d


class Client:
    def __init__(self, a):
        self.a = a
        self.kf, self.key = load_key_file(a.key_file, not a.no_release_check)
        self.cid, self.master = self.key.cid, self.kf["master_public_key"]
        self.dir = os.path.abspath(a.state_dir)
        os.makedirs(self.dir, mode=0o700, exist_ok=True)
        # One install (one state directory), one client: the lock is taken BEFORE the queue is read and the broker
        # is asked, and kept until this process ends. A second client on the same --state-dir ends here: REFUSED,
        # exit code 5 (two would both announce, both take tasks and write the same queue).
        single_instance(self.p("client.pid"), "client", stale=[self.p("status.json")])
        self.caps = check_tags([c for c in a.caps.split(",") if c], vocab=VOCAB)
        if "repo" in self.caps and not shutil.which("git"):
            die("the capability 'repo' (tasks with a temp git repo) needs git on this node: install git, or "
                "take 'repo' out of the capabilities")
        self.repo_allow = allow_list(a.repo_allow)
        self.runner_names = runner_env_names(a.runner_env)
        for n in self.runner_names:
            if SECRET_NAME_RE.search(n):
                self.log("WARNING: --runner-env (QNX_RUNNER_ENV) hands %s to the runner and its name looks like a credential: "
                         "whatever a runner can read can end up in a PUBLIC result repo" % n)
        self.result_root = os.path.abspath(a.result_root or self.p("result-repos"))
        self.offer = None                                     # the offer this client said 'ready' to, until grant or withdraw
        # (1.12.0) one session per broker of the list (key file's first); want = the list in use, in its order
        self.sessions, self.want = {}, []
        self.open_offers = []                                 # (1.17.2) offers with a category, a moment before the answer
        self.passed = set()                                   # brokers whose offer was left unanswered for another's
        self.list_error = ""
        self.outbox_said = set()                              # results whose wait for their broker was logged
        self.terms = ""
        if a.terms_file:
            with open(a.terms_file, "rb") as f:
                self.terms = sha256hex(f.read())             # announcing this hash is the acceptance (18.3)
        self.st = read_json(self.p("state.json")) or {"queue": [], "running": None, "tasks": {}, "done": {},
                                                      "outbox": {}, "seen": {}, "sessions": {}}
        # (1.15.0) capacity: how many tasks run at the same time here (QNX_CAPACITY, default 1). `running` is the first
        # of them, as ever; `more` holds the others (always empty with capacity 1).
        self.capacity = max(1, min(CAPACITY_MAX, int(getattr(a, "capacity", 1) or 1)))
        self.over_until = 0                                   # the master said over_capacity: one task until then
        self.st.setdefault("more", [])
        self.st.setdefault("waiting", {})                     # task id -> {since, result}: tasks that wait for a fixer
        self.st.setdefault("progress", {})                    # task id -> {note, at}: the fixer's last progress line
        if self.running():                                    # tasks cut off by a restart run again first
            self.st["queue"][:0] = self.running()
            self.st["running"], self.st["more"] = None, []
        self.guard = ReplayGuard(self.st["seen"])
        self.seq = SeqStore(self.p("seq.json"))
        self.left, self.auth_errors, self.procs, self.cancelled = False, 0, {}, set()
        self.slots = set()                                    # (1.15.0) the asyncio tasks of the tasks that run
        self.info = {"cid": self.cid, "connected": False, "registered": False, "announces": 0, "refused": "",
                     "started": now(), "down_since": now()}   # (1.6) since when not connected or not registered
        # The status file says "not connected, not registered" from the first moment of this run, before the broker
        # is asked: a reader never sees what an earlier run (ended by kill -9) left behind as if it were now.
        self.save()

    def p(self, *n):
        return os.path.join(self.dir, *n)

    def log(self, *a):
        with open(self.p("client.log"), "a") as f:
            f.write("%s %s\n" % (time.strftime("%H:%M:%S"), " ".join(str(x) for x in a)))

    def save(self):
        # (coder 1.6) down_since: when this run was last seen not connected or not registered (None while both
        # hold); ./app.sh health tells "broker down" from it (5 minutes, plan 13.4)
        if self.info["connected"] and self.info["registered"]:
            self.info["down_since"] = None
        elif not self.info.get("down_since"):
            self.info["down_since"] = now()
        write_json(self.p("state.json"), self.st)
        write_json(self.p("status.json"), dict(self.info, running=self.st["running"], more=self.st["more"],
                                               capacity=self.capacity, queue=self.st["queue"],
                                               offer=(self.offer or {}).get("task_id", ""),
                                               done=sorted(self.st["done"]), outbox=sorted(self.st["outbox"]),
                                               pid=os.getpid(), written=int(time.time())))

    def sealed(self, kind, data, task_id="", expires_at=None):
        """A NEW signed envelope, encoded. (1.3.0) Never larger than MSG_MAX: Refused too_large, nothing is sent."""
        return check_msg_size(canon(seal(self.key, kind, data, self.seq, task_id=task_id, expires_at=expires_at)))

    def brokers(self):
        """(1.12.0) The brokers this client connects to, ALL at the same time: its key file's first, then those of the
        working copy of the shared list (brokers.json, from the private list repo; client_brokers), at most 9. A
        list learned from a dispatcher (1.10/1.11) is not used. One address alone: as before."""
        return cb.effective(self.kf["broker_url"], self.listed())

    def listed(self):
        """The broker links beside the first one: the key file's own (text key file), else the working copy's."""
        return self.kf.get("brokers") or cb.working_urls(self.dir)

    # ---------- (1.12.0) the broker sessions: which connection a message goes through ----------
    def ordered(self):
        """The sessions in the order of the list (the key file's broker first)."""
        return [self.sessions[u] for u in self.want if u in self.sessions] + \
               [s for u, s in self.sessions.items() if u not in self.want]

    @property
    def nc(self):
        """The connection of the first broker of the list (the key file's), or None: for a caller of one broker.
        Messages go through route()."""
        for s in self.ordered():
            return s.nc
        return None

    @nc.setter
    def nc(self, nc):
        """One broker alone, the key file's, on the given connection (a caller of one broker; the self-tests' fake)."""
        s = BrokerSession(self.kf["broker_url"])
        s.nc = nc
        self.sessions, self.want = {s.url: s}, [s.url]

    def broker_of(self, tid):
        """The broker a task came from (kept in its record in state.json: tasks, then done), or None."""
        for rec in (self.st["tasks"].get(tid), self.st["done"].get(tid)):
            if isinstance(rec, dict) and isinstance(rec.get("broker"), str) and rec["broker"]:
                return rec["broker"]
        return None

    def any_up(self):
        """The first broker of the list that is connected now, or None."""
        return next((s for s in self.ordered() if s.up), None)

    def route(self, tid=""):
        """(1.12.0, decision A) The session a message about task tid goes through: the broker the task came from, for
        its whole life (claim, status, progress, result, files_received, session bridge). A task of a broker that is
        down: that session (nothing is sent now; the message waits and goes when it is back). A task of a broker that
        left the list: None (the message waits). A task that names no broker (taken before 1.12.0) and a message about
        no task: the first broker that is up. Status and result messages do not use this: they take turns (carrier)."""
        b = self.broker_of(tid) if tid else None
        if b:
            s = self.sessions.get(b)
            if s is not None and s.dup_of and s.dup_of in self.sessions:   # (1.12.0 fix) the same broker under the
                return self.sessions[s.dup_of]                            # other spelling: its live connection
            return s
        return self.any_up()

    def carrier(self, tid=""):
        """(1.16.0, user 2026-12-28) Round robin for status and result messages, task or not: the brokers that are up
        take turns (every broker passes them to the masters, which all listen on all brokers and accept a client's
        messages in any order). None up, or one broker alone: as route(). Offers, chat, files and sessions stay with
        the task's broker: only it knows them."""
        ups = [s for s in self.ordered() if s.up and not s.dup_of]
        if len(ups) < 2:
            return self.route(tid)
        self.turn = getattr(self, "turn", -1) + 1
        return ups[self.turn % len(ups)]

    async def request(self, tid, subject, data, timeout=5, s=None):
        """nc.request through the session of route(tid) (or s); BrokerDown when it is not connected (nothing sent)."""
        kind = subject.rsplit(".", 1)[-1]
        s = s or (self.carrier(tid) if kind in ("status", "result") else self.route(tid))
        if s is None or not s.up:
            raise BrokerDown("broker %s not connected" % (s.host if s else "-"))
        return await s.nc.request(subject, data, timeout=timeout)

    def keep_broker(self, tid, rec):
        """The done record of a task keeps the broker of its task record (the task record goes when it ends)."""
        b = self.broker_of(tid)
        if b and isinstance(rec, dict):
            rec.setdefault("broker", b)
        return rec

    def multi(self):
        return len(self.sessions) > 1

    def at(self, s):
        """' (broker HOST)' in a log line when there are several brokers; nothing with one (the log as before)."""
        return " (broker %s)" % s.host if s is not None and self.multi() else ""

    def sync_info(self):
        """status.json: connected / registered for every broker, and overall (connected: any broker; registered: any
        broker connected AND registered, so broker_down counts only when NO broker is up and registered)."""
        ss = self.ordered()
        if ss:
            t = now()
            for s in ss:
                if s.up and s.registered:
                    s.down_since = None
                elif not s.down_since:
                    s.down_since = t
            self.info["connected"] = any(s.up for s in ss)
            self.info["registered"] = any(s.up and s.registered for s in ss)
            self.info["brokers"] = {s.url: {"connected": s.up, "registered": s.up and s.registered,
                                            "announces": s.announces, "code": s.code, "error": s.error,
                                            "down_since": s.down_since} for s in ss}
        self.save()

    def running(self):
        """(1.15.0) The tasks that run now, at most `capacity` of them (one with the default)."""
        return ([self.st["running"]] if self.st["running"] else []) + list(self.st.get("more") or [])

    def holding(self):
        return self.running() + list(self.st["queue"])

    def room(self):
        """(1.15.0) How many tasks may be held now: the capacity; 1 for a while after the master's over_capacity."""
        return 1 if time.time() < self.over_until else self.capacity

    def busy(self):
        return len(self.running()) >= self.room()

    def full(self):
        return len(self.holding()) >= self.room()

    def slot_take(self, tid):
        if self.st["running"] is None:
            self.st["running"] = tid
        else:
            self.st["more"].append(tid)

    def slot_free(self, tid):
        if tid in self.st["more"]:
            self.st["more"].remove(tid)
        elif self.st["running"] == tid:
            self.st["running"] = self.st["more"].pop(0) if self.st["more"] else None

    # ---------- connection and announce ----------
    async def run(self):
        self.wake, self.stop, self.session_ev = asyncio.Event(), asyncio.Event(), asyncio.Event()   # in the running loop
        self.fix_ev = asyncio.Event()                         # a fixer's result came (./app.sh result)
        self.fr_logged = set()                                # (1.2.1) tasks whose kept fix repo was logged as legacy
        self.flush_lock = asyncio.Lock()
        self.spool_stuck = set()                              # (validator run 23) spool entries said once
        self.list_cfg = cb.config()
        if self.kf.get("brokers"):                            # (1.16.0) the key file names the brokers: no repo is read
            self.list_cfg["repo"] = ""
        # (1.12.0) one connection to EVERY broker of the list, made at the same time. The start fails (as before) only
        # when NO broker can be connected; a broker that cannot is tried again by its own session, with a back-off.
        self.want = self.brokers()
        self.sessions = {u: BrokerSession(u) for u in self.want}
        oks = await asyncio.gather(*(self.open_session(s) for s in self.ordered()))
        if not any(oks):
            self.info["refused"] = "connect_failed"; self.save()
            first = self.ordered()[0]
            die("cannot connect: %s" % (first.error or "no broker reached") +
                ("" if not self.multi() else " (%d brokers of the list, none reached)" % len(self.sessions)), 4)
        for s, ok in zip(self.ordered(), oks):
            if not ok and not s.dup_of:
                self.retry_later(s)
                self.log("broker", s.host, "not reached at the start:", s.error, "(tried again by itself with a back-off)")
        self.say_left_out()
        self.sync_info()
        up = [s for s in self.ordered() if s.up]
        self.log("client up: connected to", ", ".join((s.nc.connected_url.netloc if getattr(s.nc, "connected_url", None)
                                                       else s.host) for s in up), "as", self.cid, "capabilities",
                 ",".join(self.caps), "queue", len(self.st["queue"]), "running", ",".join(self.running()) or "-",
                 *(["capacity", self.capacity] if self.capacity > 1 else []),
                 *(["brokers up", "%d of %d" % (len(up), len(self.sessions))] if self.multi() else []))
        write_pid(self.p("client.pid"))                   # number + start time: the identity test of every reader
        for sg in (signal.SIGTERM, signal.SIGINT):
            asyncio.get_event_loop().add_signal_handler(sg, self.stop.set)
        for s in self.ordered():
            s.task = asyncio.ensure_future(self.session_loop(s))
        tasks = [asyncio.ensure_future(self.worker()), asyncio.ensure_future(self.requests_loop()),
                 asyncio.ensure_future(self.status_loop()), asyncio.ensure_future(self.list_loop()),
                 asyncio.ensure_future(self.chores_loop())]
        self.wake.set()
        await self.stop.wait()
        for t in tasks + list(self.slots) + [s.task for s in self.ordered() if s.task]:
            t.cancel()
        for proc in self.procs.values():
            if proc.returncode is None:
                proc.kill()
        self.log("stop: leaving the broker%s; queue kept on disk:" % ("s" if self.multi() else ""), len(self.st["queue"]),
                 "running:", ",".join(self.running()) or "-")
        self.left = True
        await asyncio.gather(*(self.close_session(s, leave=True) for s in self.ordered()))
        self.info.update(connected=False, registered=False)
        for b in (self.info.get("brokers") or {}).values():
            b.update(connected=False, registered=False)
        self.save()
        if self.info["refused"]:
            die("the broker refuses this key (not in the key list)", 4)

    def session_callbacks(self, s):
        """The error / disconnect / reconnect / closed callbacks of one broker's connection."""
        async def err(e):
            if "authorization violation" in str(e).lower():
                s.auth_errors += 1
                if s.auth_errors >= AUTH_REFUSALS and not self.key_refused(s):   # only this one refuses: closed,
                    asyncio.ensure_future(self.drop_conn(s, RETRY_MAX))        # tried again later
        async def disc():
            s.registered = False
            self.sync_info()
            if not s.closing:                                 # closed on purpose (taken out of the list, stop): not said
                self.log("disconnected from the broker%s (it is tried again by itself)" % self.at(s))
        async def reco():
            s.auth_errors, s.refused = 0, ""
            sid = server_id_of(s.nc)                          # (a restarted server has a new id)
            twin = self.twin_of(s, sid)
            if twin is not None:                              # (1.12.0 fix) back on the server another entry is on:
                self.park_dup(s, twin)                        # parked, never two connections that close each other
                asyncio.ensure_future(self.drop_conn(s, RETRY_MAX))
                return
            s.server_id = sid or s.server_id
            self.sync_info()
            self.log("connected again%s: announcing again, holding" % self.at(s), len(self.holding()))
            asyncio.ensure_future(self.announce(s))           # after a reconnect: announce again, with holding
        async def closed():
            if s.wake is not None:                            # the NATS client gave up (or it was closed): the
                s.wake.set()                                  # session tries again by itself, with a back-off
        return dict(error_cb=err, disconnected_cb=disc, reconnected_cb=reco, closed_cb=closed)

    def key_refused(self, s):
        """(1.12.0 fix) Broker s refuses this key, seen on its live connection (the error callback) or when the session
        opens it again (session_loop, after the NATS client gave up its own tries): ONE check for both. When EVERY broker
        of the list refuses it (an entry parked as the same broker as another does not count) the client ends: exit 4,
        refused key_refused, as one broker alone always did. Else only s is said to refuse it; True when the client ends."""
        was, s.refused = s.refused, "key_refused"
        if all(x.refused for x in self.sessions.values() if not x.dup_of):
            if self.multi() and not self.info["refused"]:
                self.log("every broker of the list refuses this key: the client stops")
            self.info["refused"] = "key_refused"     # every broker refuses this key: the client ends
            self.stop.set()
            return True
        if not was:                                  # said once (it is tried again every minute)
            self.log("broker", s.host, "refuses this key (not in its key list): closed, tried again later")
        return False

    def twin_of(self, s, sid):
        """(1.12.0 fix, F4) Another list entry whose live connection is on the same NATS server (sid), or None."""
        if not sid:
            return None
        return next((x for x in self.ordered() if x is not s and x.server_id == sid and not x.closing and not x.dup_of), None)

    def park_dup(self, s, twin):
        """(1.12.0 fix, F4) s is the same broker as twin (one broker written two ways: case, an IP for a name, a DNS
        alias): it is not connected (the broker keeps one connection per key and would close the older one, so two
        would close each other for ever). It stays parked while twin is in the list; messages of its tasks go through
        twin (route)."""
        first = s.dup_of != twin.url
        s.dup_of, s.refused, s.auth_errors, s.server_id = twin.url, "", 0, ""
        s.error = "same broker as %s (the same server id): not connected twice" % twin.url
        if first:
            self.log("broker", s.host, "is the same broker as", twin.host, "(the same server id): not connected twice; "
                     "it stays unused while", twin.host, "is in the list (write each broker once in the list)")

    async def open_session(self, s):
        """Connect one broker: a probe first (a refusal shows at once), then the connection that stays, with its own
        subscription to this client's down subjects. True when it is up; s.error says why not."""
        try:
            probe = await connect(s.url, self.key, S.inbox(self.cid), ca_pem=self.kf["ca_pem"], name="qnx-client-probe",
                                  allow_reconnect=False)
            twin = self.twin_of(s, server_id_of(probe))
            await probe.close()
            if twin is not None:                             # (1.12.0 fix) the same broker as another entry
                self.park_dup(s, twin)
                return False
            nc = await connect(s.url, self.key, S.inbox(self.cid), ca_pem=self.kf["ca_pem"], name="qnx-client",
                               max_reconnect_attempts=RECONNECT_TRIES, **self.session_callbacks(s))
        except Exception as e:
            s.error = str(e)[:120] or type(e).__name__
            if "authorization violation" in s.error.lower():
                s.auth_errors += 1                          # (1.12.0 fix) counted as on a live connection; the
            return False                                    # caller (session_loop) asks key_refused()
        if s.closing:
            await nc.close()
            return False
        sid = server_id_of(nc)
        twin = self.twin_of(s, sid)                          # (1.12.0 fix) checked and noted with no wait between:
        if twin is not None:                                 # two entries connected at the same time cannot both stay
            await nc.close()
            self.park_dup(s, twin)
            return False
        s.server_id, s.dup_of = sid, ""
        async def down(msg, _url=s.url):                     # the one handler of the client, told the broker
            await self.on_down(msg, _url)
        try:
            await nc.subscribe(S.down(self.cid, "*"), queue="one", cb=down)
        except Exception as e:
            s.error = "subscribe: %s" % type(e).__name__
            s.server_id = ""
            await nc.close()
            return False
        s.nc, s.error, s.refused, s.auth_errors, s.backoff, s.retry_at = nc, "", "", 0, RETRY_FIRST, 0.0
        return True

    def retry_later(self, s, wait=None):
        """The next try of a broker that could not be connected: RETRY_FIRST, doubled each time up to RETRY_MAX."""
        w = wait if wait is not None else s.backoff
        s.retry_at = time.time() + w * (0.8 + 0.4 * random.random())
        s.backoff = min(max(s.backoff, RETRY_FIRST) * 2, RETRY_MAX)

    async def drop_conn(self, s, wait):
        nc, s.nc = s.nc, None
        s.registered, s.server_id = False, ""
        self.retry_later(s, wait)
        self.sync_info()
        try:
            await nc.close()
        except Exception:
            pass

    async def nap(self, s, secs):
        s.wake.clear()
        try:
            await asyncio.wait_for(s.wake.wait(), max(0.05, secs))
        except asyncio.TimeoutError:
            pass

    async def session_loop(self, s):
        """One broker's own life: connected (or tried again with a back-off, never in the way of the others), one
        announce every --announce-interval while it is up (plan 18.4, Review 8)."""
        s.wake = asyncio.Event()
        said = ""
        while not s.closing:
            if s.nc is not None and getattr(s.nc, "is_closed", False):
                s.nc, s.registered, s.server_id = None, False, ""   # the NATS client gave up its reconnect: our back-off now
                self.retry_later(s, RETRY_FIRST)
                self.sync_info()
                self.log("broker", s.host, "connection closed: tried again by itself with a back-off")
            if s.nc is None and s.dup_of:                     # (1.12.0 fix) the same broker as another entry: parked
                if s.dup_of in self.sessions and not self.sessions[s.dup_of].closing:
                    await self.nap(s, RETRY_MAX)
                    continue
                self.log("broker", s.host, "was the same broker as", s.dup_of[len("tls://"):], "which left the list: connecting")
                s.dup_of, s.error, s.retry_at = "", "", 0.0
            if s.nc is None:
                if time.time() < s.retry_at:
                    await self.nap(s, s.retry_at - time.time())
                    continue
                if not await self.open_session(s):
                    if s.dup_of:
                        self.sync_info()
                        continue
                    if s.auth_errors >= AUTH_REFUSALS and self.key_refused(s):   # (1.12.0 fix) the one check,
                        self.sync_info()                                         # also on this path
                        return
                    self.retry_later(s, RETRY_MAX if s.refused else RETRY_FIRST if s.auth_errors else None)
                    if s.error != said:
                        said = s.error
                        self.log("broker", s.host, "not reached:", s.error, "(next try in about %.0f s)" % (s.retry_at - time.time()))
                    self.sync_info()
                    continue
                said = ""
                self.log("connected to the broker", s.host, "(%d of %d brokers up)" % (
                    len([x for x in self.sessions.values() if x.up]), len(self.sessions)))
                self.sync_info()
            await self.announce(s)
            await self.nap(s, self.a.announce_interval)

    async def close_session(self, s, leave=False):
        """Close one broker's connection (a broker taken out of the list, or the client stops); with leave, the broker
        is told first (its dispatcher takes this client out of its register)."""
        s.closing = True
        if s.task and s.task is not asyncio.current_task():
            s.task.cancel()
        nc, s.registered = s.nc, False
        if nc is not None and leave and getattr(nc, "is_connected", False):
            try:
                await nc.request(S.up(self.cid, "leave"), self.sealed("leave", {}), timeout=2)
            except Exception:
                pass
        if nc is not None:
            try:
                await nc.close()
            except Exception:
                pass

    async def list_loop(self):
        """(1.12.0) The list of brokers: read from the private list repo at the start and every QNX_BROKER_LIST_EVERY
        seconds (the last good copy stays when GitHub cannot be read); the working copy looked at every LIST_POLL
        seconds; a change opens the new connections and closes the removed ones, without a restart."""
        cfg, last = self.list_cfg, 0.0
        while True:
            if cfg["repo"] and time.time() - last >= cfg["every"]:
                last = time.time()
                try:
                    old, new, bad = await asyncio.get_event_loop().run_in_executor(None, cb.refresh, self.dir, cfg)
                    if self.list_error:
                        self.log("broker list read from GitHub again (%s)" % cb.source_of(cfg))
                    self.list_error = ""
                    if old != new:
                        self.log("broker list changed (%s): now %s; added %s; removed %s" % (
                            cb.source_of(cfg), ", ".join(new) or "none (the key file's broker only)",
                            ", ".join(u for u in new if u not in old) or "-", ", ".join(u for u in old if u not in new) or "-"))
                    if bad:
                        self.log("broker list: %d entr%s left out (not tls://HOST:PORT)" % (len(bad), "y" if len(bad) == 1 else "ies"))
                except Refused as r:
                    if r.code != self.list_error:
                        self.list_error = r.code
                        self.log("broker list not read from GitHub: %s (%s); the last good copy stays (%d broker(s))" % (
                            r.code, r.detail[:160], len(cb.working_urls(self.dir))))
                except Exception as e:
                    if self.list_error != type(e).__name__:
                        self.list_error = type(e).__name__
                        self.log("broker list not read from GitHub:", type(e).__name__, "(the last good copy stays)")
            try:
                await self.follow_list()
            except Exception:
                self.log("error", traceback.format_exc()[-400:])
            await asyncio.sleep(LIST_POLL)

    async def follow_list(self):
        """The connections follow the list in use: a new broker gets its session, a removed one is closed."""
        want = self.brokers()
        if want == self.want:
            return
        added = [u for u in want if u not in self.sessions]
        removed = [u for u in self.sessions if u not in want]
        self.want = want
        for x in self.sessions.values():                  # (1.12.0 fix) an entry parked as the same broker as a
            if x.dup_of in removed and x.wake is not None:  # removed one connects now
                x.wake.set()
        for u in removed:
            s = self.sessions.pop(u)
            held = [t for t in self.holding() + list(self.st["outbox"]) if self.broker_of(t.split("~")[0]) == u]
            self.log("broker", s.host, "taken out of the list: its connection is closed" +
                     (" (%d task(s) of it still here: their messages wait until it is in the list again)" % len(held) if held else ""))
            await self.close_session(s, leave=True)
        for u in added:
            s = self.sessions[u] = BrokerSession(u)
            s.task = asyncio.ensure_future(self.session_loop(s))
            self.log("broker", s.host, "added to the list: connecting")
        self.sessions = {u: self.sessions[u] for u in self.want if u in self.sessions}
        self.log("brokers in use:", ", ".join(self.want))
        self.say_left_out()
        self.sync_info()

    def say_left_out(self):
        """(1.12.0 fix) The list's entries over the bound (9 brokers in all, the key file's first) are not used: logged
        once for each list that has them (the repo holds at most 8, so only a list edited by hand has them)."""
        left = cb.split(self.kf["broker_url"], self.listed())[1]
        if left and left != getattr(self, "left_said", None):
            self.log("broker list: %d entr%s NOT used (at most %d brokers in all, the key file's first): %s" % (
                len(left), "y" if len(left) == 1 else "ies", cb.MAX_BROKERS, ", ".join(left)))
        self.left_said = left

    async def announce(self, s=None):
        """One announce = one NEW signed envelope (new nonce, sequence number, time). (1.12.0) To ONE broker (s), or to
        every broker of the list (s None): each gets its own envelope."""
        self.old_spool()
        if s is None:
            await asyncio.gather(*(self.announce_one(x) for x in self.ordered()))
        elif not await self.announce_one(s):
            return
        self.sync_info()
        await self.flush_outbox()

    async def announce_one(self, s):
        if self.left or not s.up:
            return False
        caps = list(self.caps) + ([client_dr.MASTERS_TAG] if client_dr.MASTERS_TAG not in self.caps else [])   # (1.6.8)
        d = {"capabilities": caps, "client_version": announce_version(), "holding": self.holding(),
             "terms_sha256": self.terms}
        try:
            was = s.registered
            res = loads((await s.nc.request(S.up(self.cid, "announce"), self.sealed("announce", d), timeout=5)).data)
            s.registered = bool(res.get("ok"))
            # logged when the answer changes AND for the first answer of a run (a client that starts unregistered
            # and is refused would otherwise say nothing about why)
            if s.registered != was or not s.announces or res.get("code", "") != s.code:
                self.log(("announce answered by the broker%s: registered" % self.at(s)) if res.get("ok") else
                         "announce answered by the broker%s: NOT registered, code %s" % (self.at(s), res.get("code", "")))
            s.announces += 1
            s.code = res.get("code", "")
            self.info["announces"] += 1
            self.info["announce_code"] = s.code
            if isinstance(res, dict) and res.get("delegation"):  # (1.4.0) the latest note of the primary
                try:
                    if client_dr.take(self.dir, self.master, res["delegation"]):
                        self.log("delegation note kept: standby", client_dr.standby_key(self.dir, self.master)[:8] or "revoked")
                except Refused as r:
                    self.log("delegation note refused", r.code)
            if isinstance(res, dict) and "standby_public_key" in res:   # (1.6.5) the standby the broker names
                s.standby = res["standby_public_key"]
            if isinstance(res, dict) and isinstance(res.get("masters"), dict):   # (1.6.8) every master of the network
                s.masters = res["masters"]
            self.take_dr()
            # (1.12.0) "brokers" of a joined network (broker 1.8/1.9) is NOT used: the list comes from brokers.json
        except Exception as e:
            s.registered = False
            self.log("announce not answered%s" % self.at(s), type(e).__name__)
        return True

    def take_dr(self):
        """(1.12.0) The standby and the further masters as the brokers name them: the first broker of the list that
        names them counts (the same with one broker as before; no flip between brokers that differ)."""
        ss = self.ordered()
        sb = next((s.standby for s in ss if s.standby is not None), None)
        if sb is not None and client_dr.take_broker(self.dir, sb):
            self.log("standby named by the broker:", (sb or "none")[:8])
        ms = next((s.masters for s in ss if s.masters is not None), None)
        if ms is not None and client_dr.take_masters(self.dir, ms):
            self.log("masters of the network named by the broker:", ",".join(sorted(
                k for k in ms if k in client_dr.NET_IDS)) or "none besides the pair")

    # ---------- what the broker sends down ----------
    async def on_down(self, msg, broker=None):
        """Every broker's down subjects come here (one handler for all; broker = the URL of the broker it came from).
        The checks run on the ONE client state, so an offer of any broker meets the same busy rule."""
        what = msg.subject.rsplit(".", 1)[1]
        try:
            if what == "offer":
                o = loads(msg.data)
                if self.gather_offer(o, msg, broker):         # (1.17.2) answered with the others that are open now
                    return
                out = self.take_offer(o, broker)
            elif what == "grant":
                out = canon(self.take_grant(loads(msg.data), broker))
            elif what == "withdraw":
                return self.offer_withdrawn(loads(msg.data), broker)
            elif what == "busy":                              # (the question of a broker before the offers)
                q = loads(msg.data).get("q", "")
                out = self.sealed("busy", {"re": str(q)[:64], "busy": self.busy(),
                                           "queued": len(self.st["queue"])})
            elif what == "file":
                c = check_chunk(loads(msg.data))
                if c["task_id"] in self.st["tasks"] or c["task_id"] in self.st["done"]:
                    out = canon({"ok": True, "known": True})
                else:
                    store_chunk(self.p("spool"), c)
                    out = canon({"ok": True})
            elif what == "task":
                out = self.take_task(loads(msg.data), broker)
            elif what == "notice":
                out = canon(self.take_notice(loads(msg.data)))
            elif what == "chat":                              # (1.8.0) a master's words for this client
                out = canon(self.take_chat(loads(msg.data), broker))
            elif what == "delegation":                        # (1.4.0) the primary names (or revokes) its standby
                kept = client_dr.take(self.dir, self.master, loads(msg.data))
                if kept:
                    self.log("delegation note kept: standby", client_dr.standby_key(self.dir, self.master)[:8] or "revoked")
                out = canon({"ok": True, "kept": kept})
            else:
                return
        except Refused as r:
            self.log("refused", what, r.code)
            out = canon({"ok": False, "code": r.code})
        except Exception:
            self.log("error", traceback.format_exc()[-400:])
            out = canon({"ok": False, "code": "internal"})
        if msg.reply and out is not None:                     # (coder 1.5) None: an offer this busy client leaves unanswered
            await msg.respond(out)

    def gather_offer(self, o, msg, broker):
        """(1.17.2, the user's rule) Several offers open: the lowest category is taken. An offer that carries one ("cat": 1 to
        999) other than 1 waits a moment (GATHER_S, at most a quarter of its window), then all that came are answered,
        lowest category first; one without a category that comes meanwhile counts as 100. An offer of category 1, and any
        offer with no category when none waits, is answered at once (False): then the first one is taken, as before."""
        cat = offer_cat(o)
        if cat == 1 or (cat is None and not self.open_offers):
            return False
        self.open_offers.append((100 if cat is None else cat, len(self.open_offers), o, msg, broker))
        if len(self.open_offers) == 1:
            w = o.get("window")
            w = float(w) if isinstance(w, (int, float)) and not isinstance(w, bool) else 3.0
            asyncio.ensure_future(self.answer_gathered(min(GATHER_S, max(w, 0.0) / 4)))
        return True

    async def answer_gathered(self, wait):
        await asyncio.sleep(wait)
        todo, self.open_offers = sorted(self.open_offers, key=lambda x: x[:2]), []
        for _cat, _n, o, msg, broker in todo:
            try:
                out = self.take_offer(o, broker)
            except Refused as r:
                self.log("refused offer", r.code)
                out = canon({"ok": False, "code": r.code})
            except Exception:
                self.log("error", traceback.format_exc()[-400:])
                out = canon({"ok": False, "code": "internal"})
            if msg.reply and out is not None:
                try:
                    await msg.respond(out)
                except Exception as e:                        # its broker went away: the others are still answered
                    self.log("offer", str(o.get("task_id", ""))[:64], "answer not sent:", type(e).__name__)

    def take_offer(self, o, broker=None):
        """The broker offers a task to every capable client at once. 'ready' = fewer tasks held (running or in the
        own queue) than the capacity (1.15.0; default 1: nothing runs, nothing waits) and no other offer is in hand; the first ready client gets the task. A ready answer holds
        this client for that offer until the grant, the withdraw, or the end of the offer's time.
        (1.12.0) The client is busy as a whole: the offers of EVERY broker meet these same checks (one capacity,
        one queue, one offer in hand, whichever broker it came from); an offer is told apart by its broker and q."""
        if not isinstance(o, dict):
            raise Refused("bad_offer")
        q, tid = str(o.get("q", ""))[:64], str(o.get("task_id", ""))[:64]
        where = " (broker %s)" % broker[len("tls://"):] if broker and self.multi() else ""
        gave = given_up_read(self.dir, slice_of(tid))         # (1.17.2) this client gave this one slice up
        if gave:
            self.log("offer", tid, "not answered: this client gave its slice", slice_of(tid), "up (%s)" % gave)
            return None
        if exhausted_read(self.dir, slice_of(tid)):           # (1.12.3) exhausted here: never answered, so never
            self.log("offer", tid, "not answered: the records name its slice", slice_of(tid), "exhausted")
            return None                                       # assigned to this client again (records reopen)
        if (read_json(self.p("chores.json")) or {}).get("restart"):   # (1.14.0) updated: no new task before the restart
            self.log("offer", tid, "not answered: the client restarts for its update once its tasks are done")
            return None
        if slice_of(tid) in [slice_of(t) for t in self.running()] and self.room() > 1:   # (1.15.0) the records are per
            self.log("offer", tid, "not answered: a task of its slice", slice_of(tid), "runs here")   # slice: one round
            return None                                                                               # at a time
        left = self.yield_left(tid, o)                        # (1.17.0) a master runs on this host: others first
        if left > 0:
            self.log("offer", tid, "not answered: this host runs a master, the other clients go first (%d s left)" % left)
            return None
        w = o.get("window")
        w = min(max(float(w), 0.0), 60.0) if isinstance(w, (int, float)) and not isinstance(w, bool) else 3.0
        busy, full = self.busy(), self.full()
        other = bool(self.offer and self.offer["until"] > time.time() and
                     (self.offer["q"] != q or self.offer.get("broker") != broker))
        ready = not full and not other and not self.left
        if ready:
            self.offer = {"q": q, "task_id": tid, "until": time.time() + w + self.a.offer_hold, "granted": False,
                          "broker": broker}
            self.save()
        elif self.a.ready_only:                               # (coder 1.5) a client that is not free does not answer:
            if broker and other and not full:
                self.passed.add(broker)                       # (1.12.0) told again when that offer ends with no task
            self.log("offer", tid, "not answered (coder rule: only a free client competes;",   # the broker never
                     "busy" if full else "another offer in hand", ")" + where)   # queues it here
            return None
        self.log("offer", tid, "answered", "ready" if ready else ("busy" if full else "not ready (another offer in hand)"))
        return self.sealed("offer_answer", {"re": q, "task_id": tid, "ready": ready, "busy": busy,
                                            "queued": len(self.st["queue"])})

    def yield_left(self, tid, o, at=None):
        """(1.17.0, user 2026-12-31) Seconds this client still leaves the offer of `tid` to the other clients. Set
        (--yield-s, QNX_YIELD_S) on a client whose host also runs a master. The wait counts from the first offer of this
        task (this round) seen here; the broker offers a held task again at every announce, so a task that no other
        client took is answered once the wait is over. 0: answer now (off, work already held or done here, or the wait
        is over). An offer that says category 1 ("cat": 1) waits --yield-cat1-s only."""
        wait = float(getattr(self.a, "yield_s", 0) or 0)
        if wait <= 0 or tid in self.st["tasks"] or tid in self.st["done"]:
            return 0.0
        if str(o.get("cat", "")) == "1":
            wait = min(wait, max(0.0, float(getattr(self.a, "yield_cat1_s", 120))))
        at = time.time() if at is None else at
        seen = self.st.setdefault("offer_seen", {})           # task id -> [first offer, last offer]
        for k in [k for k, v in seen.items() if at - v[1] > YIELD_FORGET_S]:
            del seen[k]                                       # not offered for long: it was not waiting
        first = seen.get(tid, [at])[0]
        seen[tid] = [first, at]
        self.save()
        return max(0.0, first + wait - at)

    def take_grant(self, g, broker=None):
        """The broker gives this client the task of an offer (by 'ready': it answered ready first; by
        'round_robin': nobody was ready and it is this client's turn to queue it). The task follows."""
        if not isinstance(g, dict):
            raise Refused("bad_grant")
        q, tid = str(g.get("q", ""))[:64], str(g.get("task_id", ""))[:64]
        # (1.12.0 fix) several brokers: a grant that is not for the offer in hand (same q, same broker) is refused while
        # this client is busy or holds another offer (a late grant of one broker would else queue a second task beside
        # another broker's). A round-robin grant with QNX_READY_ONLY=0 is the old "queue it" rule and is taken. One
        # broker alone: every grant is taken, as before (1.11 never checked it).
        mine = bool(self.offer and self.offer["q"] == q and self.offer.get("broker") == broker)
        if self.multi() and not mine and not (str(g.get("by", "")) == "round_robin" and not self.a.ready_only):
            busy = self.full()
            other = bool(self.offer and self.offer["until"] > time.time())
            if busy or other:
                self.log("grant", tid, "refused: not for the offer in hand (%s)" % ("busy" if busy else "another offer in hand") +
                         (" (broker %s)" % broker[len("tls://"):] if broker else ""))
                raise Refused("not_ready")
        self.offer = {"q": q, "task_id": tid, "until": time.time() + 60.0, "granted": True, "broker": broker}
        self.log("grant", tid, "by", str(g.get("by", ""))[:16] + (" (broker %s)" % broker[len("tls://"):]
                                                                   if broker and self.multi() else ""))
        self.save()
        return {"ok": True}

    def offer_withdrawn(self, wd, broker=None):
        """The offer is over: another client got the task (or the task was withdrawn or held)."""
        if isinstance(wd, dict) and self.offer and self.offer["q"] == str(wd.get("q", "")) and \
                self.offer.get("broker") == broker:
            self.log("offer withdrawn", self.offer["task_id"])
            tid = self.offer["task_id"]
            if self.offer["granted"] and ID_OK.match(tid) and tid not in self.st["tasks"] and tid not in self.st["done"]:
                shutil.rmtree(self.p("spool", tid), ignore_errors=True)   # (validator run 22) the files that came for
            self.offer = None                                            # a grant that ended: they leave at once
            self.save()
            self.tell_passed()

    def tell_passed(self):
        """(1.12.0) Free again with no task: the brokers whose offers were left unanswered meanwhile (another broker's
        offer was in hand) get an announce now, so they offer their held tasks again at once."""
        urls, self.passed = self.passed, set()
        ss = [s for s in self.ordered() if s.url in urls]
        if ss:
            try:
                for s in ss:
                    asyncio.ensure_future(self.announce(s))
            except RuntimeError:                              # no running loop (a caller outside the client)
                pass

    def old_spool(self):
        """(validator run 22) Files of a task that never came (a grant that ended while this client was stopped):
        a spool directory older than a day that belongs to no task here leaves."""
        try:
            names = os.listdir(self.p("spool"))
        except OSError:
            return
        for n in names:
            p = self.p("spool", n)
            try:                                             # (validator run 24) one entry that fails or is gone
                if n in self.st["tasks"] or time.time() - os.lstat(p).st_mtime <= SPOOL_KEEP:   # meanwhile never
                    continue                                 # stops the pass: the next entry
                if os.path.islink(p) or not os.path.isdir(p):    # (validator run 23) never followed: the entry itself
                    try:
                        os.unlink(p)
                    except OSError:
                        pass
                else:
                    shutil.rmtree(p, ignore_errors=True)
                if not os.path.lexists(p):                       # (validator run 23) said only when it is gone
                    self.log("spool of task", n[:64], "removed: older than a day, the task never came")
                elif n not in self.spool_stuck:                  # and an entry that can not go is said once
                    self.spool_stuck.add(n)
                    self.log("spool entry", n[:64], "is older than a day and could not be removed: remove it by hand")
            except OSError:
                continue

    def take_task(self, m, broker=None):
        """A task (after a grant). (1.12.0) Its broker is kept in its record (state.json): every message about it goes
        back through that broker (route). The same task given again by another broker (the master dispatched it
        anew there) lives on that broker from now on."""
        env = m.get("task") if isinstance(m, dict) else None
        nonce = env.get("nonce", "") if isinstance(env, dict) else ""
        tid, place, reason = "", 0, ""
        try:
            pub, signer = client_dr.signer_of(self.dir, self.master, env)  # (1.4.0) the primary or its delegated standby
            d = open_env(env, pub, kind="task", cid=signer)                 # the master's signature, expiry
            check_task(d)
            tid = d["task_id"]
            if env["task_id"] != tid:
                raise Refused("bad_task")
            if tid not in self.st["done"] and tid not in self.holding() and given_up_read(self.dir, slice_of(tid)):
                raise Refused("gave_it_up", slice_of(tid))      # (1.17.2)
            if tid in self.st["done"] or tid in self.holding():
                self.move_task(tid, broker)
            if tid in self.st["done"]:
                state = "done"
            elif tid in self.running():
                state = "started"
            elif tid in self.st["queue"]:
                state, place = "queued", self.st["queue"].index(tid) + 1
            else:
                td = self.p("tasks", tid)
                os.makedirs(self.p("tasks"), mode=0o700, exist_ok=True)
                drop_entry(td)
                os.makedirs(td, mode=0o700)
                try:
                    # (validator run 27) the spool entry itself is moved first into the task's own folder, where only
                    # this client writes, and checked there: a link or a plain file moves as itself and is refused
                    # bad_spool, also for a task with no files; nothing is read through it and no swap comes between
                    got = os.path.join(td, tid)
                    try:
                        os.rename(self.p("spool", tid), got)
                    except FileNotFoundError:
                        pass
                    except OSError as e:
                        if e.errno != errno.EXDEV:
                            raise Refused("bad_spool", tid)
                        copy_spool(self.p("spool"), tid, d["files"], got)   # (validator run 28) spool on another disk
                    check_files(td, d)                                      # sha256 and size of every file
                    if os.path.islink(got) or (os.path.lexists(got) and not os.path.isdir(got)):
                        raise Refused("bad_spool", tid)
                    if os.path.lexists(got):
                        os.rename(got, os.path.join(td, "files"))
                    else:
                        os.makedirs(os.path.join(td, "files"))
                except BaseException:
                    drop_entry(td)                                          # a link leaves as itself
                    raise
                write_json(self.p("tasks", tid, "task.json"), d)
                self.st["tasks"][tid] = dict({"env": env}, **({"broker": broker} if broker else {}))
                if self.offer and self.offer["task_id"] == tid:             # the granted task is here
                    self.offer = None
                idle = not self.full()
                self.st["queue"].append(tid)                                # the client's own queue, first in first out
                state, place = ("started", 0) if idle else ("queued", len(self.st["queue"]))
                self.save()
                self.wake.set()
                self.log("task taken", tid, "needs", ",".join(d["needs"]), "->", state, "place", place, "(own queue: %d)" % len(self.st["queue"]),
                         *(["broker", broker[len("tls://"):]] if broker and self.multi() else []))
        except Refused as r:
            state, reason = "refused", r.code
            self.log("task refused", r.code)
        return self.sealed("task_answer", {"re": nonce, "task_id": tid, "state": state, "place": place,
                                           "reason": reason}, task_id=tid if tid else "")

    def take_chat(self, env, broker=None):
        """(1.8.0) A master's message (talk, ask, do): any master of the network, checked against its own key. Kept once
        (chat-in.jsonl) and confirmed at once (the receipt); the client supervisor reads and answers it.
        (1.12.0) The broker it came through is kept: the answer goes back through that broker (its dispatcher knows
        the message; another would refuse the answer, unknown_re)."""
        pub, signer = client_dr.signer_of(self.dir, self.master, env)
        d = open_env(env, pub, kind="cchat", cid=signer, guard=self.guard, signer=signer, check_seq=False)
        if not isinstance(d, dict) or d.get("to") != self.cid:
            raise Refused("not_for_me")
        if client_chat.take_in(self.dir, signer, d, env.get("issued_at") or now()):
            self.log("chat from master", signer, d.get("kind", "talk"), d["id"])
        if broker and isinstance(d.get("id"), str):
            cf = self.st.setdefault("chat_from", {})
            cf[d["id"]] = {"broker": broker, "at": now()}
            if len(cf) > CHAT_FROM_MAX:
                for k in sorted(cf, key=lambda k: cf[k].get("at", 0))[:len(cf) - CHAT_FROM_MAX]:
                    cf.pop(k, None)
            self.save()
        self.master_seen()
        return {"ok": True, "got": True}

    def move_task(self, tid, broker):
        """(1.12.0) A task this client holds came again from another broker: it lives there from now on."""
        if not broker:
            return
        old = self.broker_of(tid)
        if old == broker:
            return
        for rec in (self.st["tasks"].get(tid), self.st["done"].get(tid)):
            if isinstance(rec, dict):
                rec["broker"] = broker
        if old:
            self.log("task", tid, "given again by the broker", broker[len("tls://"):], "(it came from",
                     old[len("tls://"):] + "): its messages go there from now on")
        self.save()

    def take_notice(self, env):
        pub, signer = client_dr.signer_of(self.dir, self.master, env)      # (1.4.0) the primary or its delegated standby
        d = open_env(env, pub, kind="notice", cid=signer, guard=self.guard, signer=signer,
                     check_seq=False)                                       # signature, expiry, replay (nonce)
        if not isinstance(d, dict) or d.get("to") != self.cid:
            raise Refused("not_for_me")
        tid, typ = str(d.get("task_id", "")), d.get("type")
        if typ in NOTICE_NEW:
            check_new_notice(d)
        self.master_seen()                                                  # (1.6.7) any note of the master: it is up
        if typ in NOTICE_ONCE:                                              # (1.6.7) the master sends a note again
            once = "%s|%s|%s" % (typ, tid, d.get("code", ""))               # until this app answers it: a repeat is
            seen = self.st.setdefault("notices_once", {})                   # answered, never taken as a new one
            if once in seen:
                self.log("notice", typ, "for", tid or "-", "came again (the answer to the first was lost): answered again")
                return {"ok": True, "again": True}
            seen[once] = now()
            if len(seen) > 2000:
                for k in sorted(seen, key=seen.get)[:len(seen) - 2000]:
                    seen.pop(k, None)
        if typ == "session":
            self.st["sessions"][tid] = d
            self.session_ev.set()
        elif typ == "receipt":
            # receipts/<task>.json is the contributor's proof (11.8), kept with the master's signature. The FIRST
            # receipt that carries a real verdict stays: a later note that only says the task is closed
            # (rejected / not_open ...), or that names another verdict, never replaces it; it is kept beside it,
            # signed, in receipts/<task>.later.jsonl. The same verdict sent again just renews the file.
            os.makedirs(self.p("receipts"), mode=0o700, exist_ok=True)
            path = self.p("receipts", tid + ".json")
            old = (read_json(path) or {}).get("data") or {}
            if judged(old) and (not judged(d) or d.get("verdict") != old.get("verdict")):
                append_line(self.p("receipts", tid + ".later.jsonl"), env)
                self.log("receipt for", tid, "kept as it is (%s / %s); a later note (%s / %s) was put aside" % (
                    old.get("verdict"), old.get("why"), d.get("verdict"), d.get("why")))
            else:
                write_json(path, env)
        elif typ == "progress_ask":                                         # the master asks how the work goes
            q = str(d.get("q", ""))
            if not CODE_RE.fullmatch(q):
                raise Refused("bad_notice")
            self.log("progress asked by the master for", tid)
            asyncio.ensure_future(self.send_progress(tid, q))
        elif typ == "repo_received":                                        # (1.3.0) the master has this client's
            rr = self.st.setdefault("result_repos", {}).pop(tid, None)      # result repo: it may go now
            if rr:
                asyncio.ensure_future(self.drop_result_repo(tid, rr))
            else:
                self.log("repo_received for", tid, ": this client holds no result repo of it (removed already)")
        elif typ == "withdraw":
            if d.get("code") == "over_capacity" and self.capacity > 1:      # (1.15.0) the masters allow fewer tasks
                self.over_until = time.time() + OVER_CAPACITY_S             # than QNX_CAPACITY: no churn of claims
                self.log("over_capacity: the masters' allowance is below QNX_CAPACITY=%d: one task at a time for %d "
                         "minutes" % (self.capacity, OVER_CAPACITY_S // 60))
            self.cancel_task(tid)
            self.status_forget(tid)
        elif typ == "got":                                                  # (1.6.7) the master has this status
            self.status_got(tid, d["code"])
        elif typ == "alive":                                                # (coder 1.6) the master is up
            if self.resend_unreceived():                                    # results it may never have had
                asyncio.ensure_future(self.flush_outbox())
            self.status_due_now()                                           # (1.6.7) and statuses it never confirmed
        elif typ == "update":                                               # (1.6.1) the master does not know this
            write_json(self.p("update_needed.json"), {"at": now(), "release": release_hash()[:32],  # release: the
                                                      "code": d.get("code", "")})   # supervisor updates the app
            self.log("notice update: the master does not know this app release; the supervisor updates the app "
                     "(./app.sh notices _master)")
        elif typ in ("received", "go"):                                     # (coder 1.6) the result reached the
            self.mark_task(tid, typ)                                        # master / the go-ahead to code
        elif typ == "drop":                                                 # (1.17.2) this round ends here, as with a
            self.log("notice drop: the master took back", tid, d.get("code", ""))   # withdraw; no bar: the slice may be
            self.cancel_task(tid)                                           # offered to this client again
            self.status_forget(tid)
        elif typ == "done_ask":                                             # (1.6.0) the master has no done stats:
            self.log("notice done_ask", d["code"], "for", tid, "(the supervisor sends the done: status again; recorded: "
                     "./app.sh notices %s)" % tid)                          # the client supervisor answers it
        elif typ in ("reject", "answered", "warn_loop"):                    # (coder 1.6) for the client supervisor
            self.log("notice", typ, "for", tid, d.get("code", ""), "(recorded: ./app.sh notices %s)" % tid)
        else:
            raise Refused("bad_notice")
        self.record_notice(tid, env)
        self.save()
        return {"ok": True}

    def cancel_task(self, tid):
        """withdraw (and drop): a queued task leaves the queue, a running one is stopped and sends no result."""
        if tid in self.st["queue"]:
            self.st["queue"].remove(tid)
            self.st["tasks"].pop(tid, None)
        elif tid in self.running():
            self.cancelled.add(tid)
            proc = self.procs.get(tid)                        # this task's own runner; the others go on
            if proc and proc.returncode is None:
                proc.kill()

    def record_notice(self, tid, env):
        """(coder 1.6) Every accepted notice, its signed envelope as it came, one line in notices/<task>.jsonl (mode
        600; notices/_master.jsonl for one that names no task). The client supervisor reads them (./app.sh notices)."""
        key = tid if ID_RE.fullmatch(tid) and tid != MASTER_FILE else MASTER_FILE
        os.makedirs(self.p("notices"), mode=0o700, exist_ok=True)
        append_line(self.p("notices", key + ".jsonl"), env)

    def mark_task(self, tid, typ):
        """(coder 1.6) received -> tasks/<tid>/received.json, go -> tasks/<tid>/go.json ({"<typ>_at": time}), only for a
        task this client took (its folder is there); otherwise the notice is only recorded."""
        td = self.p("tasks", tid)
        if not os.path.isdir(td) or os.path.islink(td):
            return self.log("notice", typ, "for", tid, ": this client does not hold that task (only recorded)")
        write_json(os.path.join(td, typ + ".json"), {typ + "_at": now()})
        self.log("notice", typ, "for", tid, "kept: tasks/%s/%s.json" % (tid, typ))

    def got_by_master(self, tid, since):
        """True when the master said it has a result of tid sent at `since` or later: a `received` notice, or a
        receipt (the master's verdict, or its refusal), that came after it. This client's own clock on both sides."""
        r = read_json(self.p("tasks", tid, "received.json")) or {}
        if isinstance(r, dict) and isinstance(r.get("received_at"), int) and r["received_at"] >= since:
            return True
        for f in (tid + ".json", tid + ".later.jsonl"):
            try:
                if os.stat(self.p("receipts", f)).st_mtime >= since:
                    return True
            except OSError:
                pass
        return False

    def resend_unreceived(self, t=None):
        """(coder 1.6, plan 13.4) On `alive`: a result the broker took more than RESEND_AFTER seconds ago that the
        master never confirmed (no `received`, no receipt since) goes back into the outbox. The master counts only
        the first copy. Not after its task's results stop living at the broker (task end + RESULT_TTL). Returns the
        number put back."""
        t, n = t or now(), 0
        for tid, dn in list(self.st["done"].items()):
            if not ID_RE.fullmatch(tid):
                continue
            sr = read_json(self.p("tasks", tid, "sent-result.json"))
            if not isinstance(sr, dict) or not isinstance(sr.get("result"), dict) or not isinstance(sr.get("at"), int):
                continue
            key = sr.get("key") if isinstance(sr.get("key"), str) else tid
            if key in self.st["outbox"] or t - sr["at"] <= RESEND_AFTER or self.got_by_master(tid, sr["at"]):
                continue
            if t > int((dn or {}).get("task_expires_at") or 0) + RESULT_TTL:
                continue
            self.st["outbox"][key] = sr["result"]
            n += 1
            self.log("result of", tid, "sent again: the master is up (alive) and never said it has it (no received)")
        if n:
            self.save()
        return n

    # ---------- (1.14.0) the timed chores: the supervisor's mechanical rules, by the clock ----------
    async def chores_loop(self):
        """Every minute: the daily skill and app update (and at once after the master's `update` notice), the restart
        once no task is held; what needs thinking goes into the brief (client_records brief; the wake: brief:N)."""
        if os.environ.get("QNX_CHORES", "1") == "0":
            return
        t0 = time.time()
        while True:
            try:
                await asyncio.sleep(CHORE_EVERY)
                await self.chores_round(t0)
            except asyncio.CancelledError:
                raise
            except Exception:
                self.log("chores error", traceback.format_exc()[-300:])

    async def chores_round(self, t0, run=None):
        import client_records as cr
        p = self.p("chores.json")
        ch = read_json(p) or {}
        ch["at"] = now()
        asked = os.path.exists(self.p("update_needed.json"))
        auto = os.environ.get("QNX_AUTO_UPDATE", "1") != "0"
        due = auto and time.time() - t0 >= CHORE_FIRST and now() - int(ch.get("update") or 0) >= CHORE_UPDATE_EVERY
        if due or (asked and auto):
            ch["update"] = now()
            write_json(p, ch)                                   # a run that fails is not tried again every minute
            out = await asyncio.to_thread(run or self.app_cmd, ["app-update"])
            heads = {l.split()[0] for l in out.splitlines() if l.split()}
            if heads & {"UP_TO_DATE", "UPDATED"}:          # that part went well: its next skip is news again
                cr.brief_forget(self.dir, ("skill_skipped",))
            if heads & {"APP_UP_TO_DATE", "APP_UPDATED"}:
                cr.brief_forget(self.dir, ("app_skipped",))
            for line in out.splitlines():
                w = line.split()
                if not w:
                    continue
                if w[0] == "UPDATED" and len(w) >= 3:
                    diff = next((x[5:] for x in w if x.startswith("diff=")), "")
                    cr.brief_add(self.dir, "skill", w[2].split("..")[-1][:12],
                                 "the skill changed: diff=%s; read it and the changed rules" % diff)
                elif w[0] == "SKIPPED" and len(w) >= 3 and w[2] not in CONTAINER_SKIPS:
                    cr.brief_add(self.dir, "skill_skipped", " ".join(w[2:]), "the skill update was skipped: %s" % " ".join(w[2:]),
                                 once=True)
                elif w[0] == "APP_UPDATED" and len(w) >= 2:
                    ch["restart"] = w[1].split("..")[-1][:12]
                elif w[0] == "APP_SKIPPED" and len(w) >= 2 and (w[1] not in CONTAINER_SKIPS or asked):
                    # in a container the operator updates the host clone; after the master's update notice the
                    # operator must know now: until then this client gets no go-ahead
                    cr.brief_add(self.dir, "app_skipped", " ".join(w[1:]) + (" asked" if asked else ""),
                                 "the app update was skipped%s: %s" % (
                        " (the master asked for it: no go-ahead until the update)" if asked else "", " ".join(w[1:])),
                        once=True)
            if asked:
                try:
                    os.replace(self.p("update_needed.json"), self.p("update_needed.done.json"))
                except OSError:
                    pass
            self.log("chores: app-update:", " | ".join(out.strip().splitlines()[-3:])[:300])
        tried = ch.get("restart_tried") or {}
        if tried and tried.get("pid") != os.getpid():      # (1.14.0) the new process runs: the restart worked
            ch.pop("restart_tried", None)
        elif tried and now() - int(tried.get("at") or 0) > 600:   # still the old process: the operator is told
            ch.pop("restart_tried", None)
            cr.brief_add(self.dir, "restart_failed", str(tried.get("new") or "app"), "the app restart after its update "
                         "did not happen: run ./app.sh restart and read its output")
        if ch.get("restart") and not self.holding():
            new = ch.pop("restart")
            if os.environ.get("QNX_SELF_RESTART", "1") != "0":
                ch["restart_tried"] = {"new": new, "pid": os.getpid(), "at": now()}
            write_json(p, ch)
            if os.environ.get("QNX_SELF_RESTART", "1") != "0":
                self.log("chores: the app was updated to", new, "and no task is held: restarting")
                subprocess.Popen(["/bin/sh", "-c", "sleep 3; exec \"$0\" restart", APP_SH], cwd=os.path.dirname(APP_SH),
                                 env=dict(os.environ, QNX_STATE_DIR=self.dir, QNX_KEY_FILE=os.path.abspath(self.a.key_file)),
                                 stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                                 start_new_session=True)
            else:
                cr.brief_add(self.dir, "restart", new, "the app was updated to %s: restart it (./app.sh restart)" % new)
            return ch
        write_json(p, ch)
        return ch

    def app_cmd(self, args):
        env = dict(os.environ, QNX_STATE_DIR=self.dir, QNX_KEY_FILE=os.path.abspath(self.a.key_file))
        r = subprocess.run([APP_SH] + list(args), cwd=os.path.dirname(APP_SH), stdout=subprocess.PIPE,
                           stderr=subprocess.STDOUT, timeout=900, env=env)
        return r.stdout.decode("utf-8", "replace")

    # ---------- the own queue: at most `capacity` tasks in progress at a time (1.15.0; default 1) ----------
    async def worker(self):
        while True:
            await self.wake.wait()
            self.wake.clear()
            while self.st["queue"] and len(self.running()) < self.capacity:
                tid = self.st["queue"].pop(0)
                self.slot_take(tid)
                self.save()
                t = asyncio.ensure_future(self.one_task(tid))
                self.slots.add(t)
                t.add_done_callback(self.slots.discard)
                if self.a.ready_only and self.capacity > 1 and not self.full():
                    self.passed = set()                        # still room beside this task: the brokers offer their
                    try:                                       # held tasks again at once
                        await self.announce()
                    except Exception:
                        self.log("error", traceback.format_exc()[-600:])

    async def one_task(self, tid):
        """One slot: the task from its start to its result; then the slot is free and the queue goes on. A stop of the
        client cancels it: the task stays in `running` on disk and runs again after the restart."""
        try:
            await self.run_task(tid)
        except Exception:
            self.log("error", traceback.format_exc()[-600:])
        self.slot_free(tid)
        self.procs.pop(tid, None)
        self.keep_broker(tid, self.st["done"].get(tid))        # (1.12.0) the done record keeps the task's broker
        self.st["tasks"].pop(tid, None)
        self.st["sessions"].pop(tid, None)
        self.save()
        try:
            if self.a.ready_only and not self.st["queue"]:
                self.passed = set()                            # (1.12.0) every broker is told now
                await self.announce()                          # (coder 1.5) free again: the broker tries its held tasks
            else:                                              # now (announce also sends the outbox)
                await self.flush_outbox()
        except Exception:
            self.log("error", traceback.format_exc()[-600:])
        self.wake.set()                                        # the next one of the queue

    async def run_task(self, tid):
        task = self.st["tasks"][tid]["env"]["data"]
        try:
            # a status lives as long as its task (not 5 minutes): the broker keeps it for a master that is away
            await self.send_status(tid, "started")                  # (1.6.7) kept until the master confirms it
        except Exception:
            pass
        self.log("task started", tid)
        env = {k: os.environ[k] for k in RUNNER_ENV + RUNNER_PASS + tuple(self.runner_names) if k in os.environ}
        env.update(QNX_TASK_ID=tid, QNX_TASK_DIR=self.p("tasks", tid),        # a minimal environment, see RUNNER_ENV
                   QNX_TASK_TIMEOUT="%g" % self.a.task_timeout)            # (1.6) the limit after which it is stopped
        server, res, refusal = None, None, None
        bref, repo, patch, ran = task.get("repo"), None, None, False
        if task.get("files_repo") and tid not in self.cancelled and res is None:   # (1.3.0) the task's large files
            try:
                await self.fetch_files(tid, task["files_repo"])
                await self.files_received(tid, task)
            except Exception as e:
                self.log("files repo not taken", tid, getattr(e, "code", type(e).__name__),
                         str(getattr(e, "detail", "") or e)[:200])
                res = ("blocked", [], [{"code": "files_fetch_failed"}])
        if "k1" in task["needs"]:                                           # black-box task: wait for the session note
            t0 = time.time()
            while tid not in self.st["sessions"] and time.time() - t0 < self.a.session_wait and tid not in self.cancelled:
                self.session_ev.clear()
                try:
                    await asyncio.wait_for(self.session_ev.wait(), 0.5)
                except asyncio.TimeoutError:
                    pass
            if tid not in self.st["sessions"]:
                res = ("blocked", [], [{"code": "no_session"}])
            else:
                sf = self.p("tasks", tid, "session.json")
                write_json(sf, self.st["sessions"][tid])
                server = await asyncio.start_server(lambda r, w: self.bridge(tid, r, w), "127.0.0.1", 0)
                env.update(QNX_SESSION_FILE=sf, QNX_BRIDGE_URL="http://127.0.0.1:%d" % server.sockets[0].getsockname()[1])
        fix = None
        if res is None and bref and tid not in self.cancelled:              # a task with code: its temp git repo
            try:
                repo = await self.fetch_repo(tid, bref)
                env.update(QNX_REPO_DIR=repo, QNX_REPO_BASE=bref["base"])
            except Refused as r:
                self.log("repo not taken", tid, r.code, r.detail[:160])
                res = ("blocked", [], [{"code": r.code}])
            except Exception as e:
                self.log("repo not taken", tid, type(e).__name__, str(e)[:160])
                res = ("blocked", [], [{"code": "repo_fetch_failed"}])
        if res is None and self.needs_fixer(task, repo) and tid not in self.cancelled:  # a fixer works on it, not the runner
            fix = await self.wait_fixer(tid)
            res = (fix["outcome"], [], []) if fix else ("error", [], [{"code": "no_fixer_result"}])
        if res is None and tid not in self.cancelled:
            rf = self.p("tasks", tid, "result.json")
            try:
                proc = self.procs[tid] = await asyncio.create_subprocess_exec(*(shlex.split(self.a.runner) + [self.p("tasks", tid)]), env=env)
                rc = await asyncio.wait_for(proc.wait(), self.a.task_timeout)
                refusal = runner_refusal(self.p("tasks", tid)) if rc == 0 else None   # (1.6) ended with no result
                r = read_json(rf) if rc == 0 and not refusal else None
                ran = rc == 0 and not refusal
                res = (r["outcome"], r.get("steps", []), r.get("findings", [])) if isinstance(r, dict) and "outcome" in r \
                    else ("error", [], [{"code": "runner_failed"}])
            except asyncio.TimeoutError:
                proc.kill()
                res = ("error", [], [{"code": "runner_timeout"}])
            except Exception:
                res = ("error", [], [{"code": "runner_failed"}])
        if server:
            server.close()
        if repo and ran and tid not in self.cancelled:                      # the runner's change, in this client's own repo
            try:
                patch = await self.publish_result(tid, bref, repo)
            except Refused as r:
                self.log("result repo not made", tid, r.code, r.detail[:600])
                res = ("error", [], [{"code": r.code}])
            except Exception as e:
                self.log("result repo not made", tid, type(e).__name__, str(e)[:160])
                res = ("error", [], [{"code": "result_repo_failed"}])
        if repo:
            shutil.rmtree(repo, ignore_errors=True)                         # the temp repo leaves with the task
        if tid in self.cancelled:                                           # withdrawn by the master: no result
            self.cancelled.discard(tid)
            self.st["done"][tid] = {"at": now(), "outcome": "withdrawn"}
            return
        if refusal:                                                         # (1.6) the runner refused it: no result,
            self.st["done"][tid] = {"at": now(), "outcome": "refused", "code": refusal}   # no failure, free again
            self.log("task refused by the runner", tid, refusal, "(no result is sent; the runner sent the status)")
            return
        try:
            result = fit_result(tid, task["task_hash"], *res, repo=patch,   # coded fields only, or refused here;
                                fix_repo=(fix or {}).get("fix_repo"), note=(fix or {}).get("note"))   # cut to MSG_MAX
        except Refused:
            result = make_result(tid, task["task_hash"], "error", [], [{"code": "result_not_coded"}])
        self.st["outbox"][tid] = result
        self.st["done"][tid] = {"at": now(), "outcome": result["outcome"], "task_expires_at": task["expires_at"]}
        if result.get("fix_repo"):
            self.st["done"][tid]["fix_repo"] = result["fix_repo"]
        self.save()
        self.log("task done", tid, "outcome", result["outcome"], "fix repo", result.get("fix_repo", "-"),
                 "(signed result goes to the broker)")

    # ---------- a fixer (a human or an agent) instead of the runner (apps 1.2.0) ----------
    def needs_fixer(self, task, repo=None):
        """auto (default): a task that carries a FIX.md (in its files, or at the top of its temp git repo) waits for
        a fixer; all: every task; off: none (the runner)."""
        mode = self.a.fixer
        names = [f.get("name") for f in task.get("files", []) + (task.get("files_repo") or {}).get("files", [])]
        return mode == "all" or (mode == "auto" and ("FIX.md" in names
                                                     or bool(repo and os.path.isfile(os.path.join(repo, "FIX.md")))))

    async def wait_fixer(self, tid):
        """The task stays in progress (this client answers busy to offers) until the fixer's result comes through
        ./app.sh result, or the master withdraws it. Kept on disk: a restart waits again."""
        w = self.st["waiting"].setdefault(tid, {"since": now()})
        self.save()
        self.log("task", tid, "waits for the fixer's result (./app.sh result %s --repo OWNER/NAME)" % tid)
        while tid not in self.cancelled and not w.get("result"):
            self.fix_ev.clear()
            try:
                await asyncio.wait_for(self.fix_ev.wait(), 1.0)
            except asyncio.TimeoutError:
                pass
            w = self.st["waiting"].get(tid) or w
        self.st["waiting"].pop(tid, None)
        self.save()
        return w.get("result")

    def task_data(self, tid):
        t = self.st["tasks"].get(tid)
        return t["env"]["data"] if t else read_json(self.p("tasks", tid, "task.json"))

    def phase_of(self, tid):
        """(phase code, the automatic line) of a task as this client holds it."""
        if tid in self.st["waiting"]:
            return "waiting_fixer", "working, no result yet"
        if tid in self.running():
            return "running", "the runner works on it, no result yet"
        if tid in self.st["queue"]:
            return "queued", "queued, place %d" % (self.st["queue"].index(tid) + 1)
        if tid in self.st["done"]:
            d = self.st["done"][tid]
            fr = self.kept_fix_repo(tid)
            return "done", "done, outcome %s%s" % (d.get("outcome"), ", fix repo %s" % fr if fr else "")
        return "unknown", "this client does not hold the task"

    def kept_fix_repo(self, tid):
        """(apps 1.2.1, GAP-1) The fix repo kept for a done task, in the form that travels, or None: a value kept
        before G6 (bare NAME, OWNER/NAME) is qualified with this client's QNX_FIX_OWNER / QNX_FIX_HOST; one that still
        does not pass is left out of the status (logged once per task), never sent to be refused."""
        fr = (self.st["done"].get(tid) or {}).get("fix_repo")
        out = travel_fix_repo(fr, self.a.fix_owner, self.a.fix_host)
        if fr and out != fr:
            if tid not in self.fr_logged:
                self.fr_logged.add(tid)
                self.log("kept fix repo of", tid, "is not in the travelling form (kept before apps 1.2.0 G6):",
                         ("sent as %s" % out) if out else "left out of the status (name the owner: QNX_FIX_OWNER)")
        return out

    async def send_progress(self, tid, q=""):
        """A signed status {state: progress, phase, note[, fix_repo][, re]}: the fixer's last line, or the automatic
        one. Sent when the master asks (re = its question) and when the fixer gives a line. True: the broker took it."""
        phase, auto = self.phase_of(tid)
        p = self.st["progress"].get(tid)
        note = p.get("note") if isinstance(p, dict) else None
        try:
            check_note(note)
        except Refused:                     # (1.2.1) a kept line that no longer passes: the automatic line instead
            note = auto
        d = {"task_id": tid, "state": "progress", "phase": phase, "note": note}
        if q:
            d["re"] = q
        fr = self.kept_fix_repo(tid)        # (1.2.1, GAP-1) the travelling form only, else left out
        if fr:
            d["fix_repo"] = fr
        exp = result_expiry((self.task_data(tid) or {}).get("expires_at", 0))
        try:
            res = loads((await self.request(tid, S.up(self.cid, "status"), self.sealed("status", d, task_id=tid, expires_at=exp),
                                            timeout=5)).data)
            ok = bool(res.get("ok"))
        except Exception as e:
            ok = False
            self.log("progress not sent", tid, type(e).__name__)
        self.log("progress of", tid, "sent:", phase, "(acknowledged)" if ok else "(NOT acknowledged)")
        return ok

    # ---------- (1.6.7) the handshake of a status: sent again until the master's receipt (got) ----------
    def master_seen(self):
        """Any accepted note of the master (alive, got, go ...) says it is up now."""
        write_json(self.p("master_seen.json"), {"last_alive": now()})

    def master_fresh(self, t=None):
        la = (read_json(self.p("master_seen.json")) or {}).get("last_alive")
        return isinstance(la, int) and (t or now()) - la < MASTER_FRESH_S

    def status_keep(self, tid, code, at_broker):
        """A status waits in status_out until the master's got for it: {task_id, code, first, last, tries, broker}."""
        so = self.st.setdefault("status_out", {})
        key = tid + "|" + code
        e = so.get(key) or {"task_id": tid, "code": code, "first": now(), "tries": 0}
        e.update(last=now(), tries=e["tries"] + 1, broker=bool(at_broker) or bool(e.get("broker")))
        so[key] = e
        if len(so) > STATUS_OUT_MAX:
            for k in sorted(so, key=lambda k: so[k]["first"])[:len(so) - STATUS_OUT_MAX]:
                so.pop(k, None)
        self.save()

    def status_got(self, tid, code):
        e = self.st.setdefault("status_out", {}).pop(tid + "|" + code, None)
        td = self.p("tasks", tid)
        if os.path.isdir(td) and not os.path.islink(td):                    # tasks/<tid>/got.json {code: time}
            g = read_json(os.path.join(td, "got.json")) or {}
            g[code] = now()
            write_json(os.path.join(td, "got.json"), g)
        self.log("status", code, "of", tid, "confirmed by the master (got)" + (" after %d tries" % e["tries"] if e else ""))

    def status_forget(self, tid):
        so = self.st.setdefault("status_out", {})
        for k in [k for k, e in so.items() if e["task_id"] == tid]:
            so.pop(k, None)

    def status_due_now(self):
        """The master is seen again: every status it has not confirmed goes at the next round."""
        for e in self.st.setdefault("status_out", {}).values():
            e["last"] = 0

    async def status_loop(self):
        """Every 10 s: a status not confirmed goes again, a NEW signed envelope each time: every STATUS_RETRY (2 min)
        while the broker did not take it or the master is seen; every STATUS_RETRY_AWAY (30 min) while the broker has
        it and the master is away (the broker keeps it for the master); at once when the master is seen again. A
        result the master has not confirmed goes again the same way. Never after a week, nor for a task withdrawn."""
        results_last = 0
        while True:
            await asyncio.sleep(10)
            if not any(s.up for s in self.sessions.values()):
                continue
            t, fresh = now(), self.master_fresh()
            for key, e in list(self.st.setdefault("status_out", {}).items()):
                if t - e["first"] > STATUS_LIFE:
                    self.st["status_out"].pop(key, None)
                    self.log("status", e["code"], "of", e["task_id"], "never confirmed by the master in a week: no more tries")
                    continue
                s = self.carrier(e["task_id"])                # (1.16.0) by turns; with none up the status
                if s is None or not s.up:                     # waits (it goes when that broker is back)
                    continue
                wait = STATUS_RETRY if (fresh or not e.get("broker")) else STATUS_RETRY_AWAY
                if t - e.get("last", 0) >= wait:
                    await self.send_status(e["task_id"], e["code"], again=True)
            if fresh and t - results_last >= RESEND_AFTER:
                results_last = t
                if self.resend_unreceived():
                    await self.flush_outbox()

    async def send_status(self, tid, code, again=False):
        """(coder 1.6) One signed status {task_id, state: CODE} of the client supervisor (claim, ack:reject, ask:N,
        drop:ambiguous, exhausted, appeal:REASON, claim_timeout, p:ROLE:mM:eE:STEP:aN, done:mM:eE:kN:sN). Sent once, now: the answer
        says whether the broker took it (rc 3: not sent, the supervisor sends it again)."""
        exp = result_expiry((self.task_data(tid) or {}).get("expires_at", 0))
        try:
            res = loads((await self.request(tid, S.up(self.cid, "status"), self.sealed(
                "status", {"task_id": tid, "state": code}, task_id=tid, expires_at=exp), timeout=5)).data)
        except Exception as e:
            self.status_keep(tid, code, False)                     # (1.6.7) kept: the client sends it again by itself
            self.log("status", code, "of", tid, "NOT sent:", type(e).__name__, "(sent again by itself every 2 minutes)")
            return {"ok": False, "rc": 3, "msg": "NOT sent: the broker did not answer (%s); the client sends it again "
                                                 "by itself every 2 minutes until the master confirms it" % type(e).__name__}
        if not res.get("ok"):
            self.st.setdefault("status_out", {}).pop(tid + "|" + code, None)
            self.save()
            self.log("status", code, "of", tid, "refused by the broker:", res.get("code"))
            return {"ok": False, "msg": "REFUSED: %s (by the broker)" % res.get("code", "")}
        if not again or tid + "|" + code in self.st.setdefault("status_out", {}):   # a got that came meanwhile ends it
            self.status_keep(tid, code, True)
        self.log("status", code, "of", tid, "sent%s (acknowledged by the broker; waits for the master's receipt)" %
                 (" again" if again else ""))
        return {"ok": True, "msg": "status %s of %s sent: acknowledged by the broker; the client sends it again every "
                                   "2 minutes until the master confirms it (got)" % (code, tid)}


    async def requests_loop(self):
        """The commands of the fixer (./app.sh result, ./app.sh progress) reach the running client as request files
        in <state dir>/requests (mode 700): one connection, one sequence of signed messages."""
        rd = self.p("requests")
        os.makedirs(rd, mode=0o700, exist_ok=True)
        while True:
            for f in sorted(os.listdir(rd)):
                if not f.endswith(".req.json"):
                    continue
                path = os.path.join(rd, f)
                req = read_json(path)
                try:
                    os.remove(path)
                except OSError:
                    continue
                try:
                    ans = await self.handle_request(req if isinstance(req, dict) else {})
                except Refused as r:
                    ans = {"ok": False, "msg": "REFUSED: %s%s" % (r.code, (": " + r.detail) if r.detail else "")}
                except Exception:
                    self.log("error", traceback.format_exc()[-400:])
                    ans = {"ok": False, "msg": "REFUSED: internal"}
                write_json(os.path.join(rd, f[:-len(".req.json")] + ".ans.json"), ans)
            await asyncio.sleep(0.3)

    async def acked(self, key, secs=10):
        end = time.time() + secs
        while key in self.st["outbox"] and time.time() < end:
            await self.flush_outbox()
            if key in self.st["outbox"]:
                await asyncio.sleep(0.5)
        return key not in self.st["outbox"]

    async def send_chat(self, req):
        """(1.8.0) ./app.sh chat send|answer: this client's message for the masters. A question names a slice this
        client holds (checked here and again by the broker); an answer names the master's message."""
        tid, re_id = str(req.get("task_id") or ""), str(req.get("re") or "")
        m = client_chat.new_out(self.dir, req.get("text"), tid, re_id)
        if tid and self.phase_of(tid)[0] == "unknown" and tid not in self.st["done"]:
            raise Refused("not_your_slice", "this client does not hold %s" % tid)
        s = self.chat_route(tid, re_id)
        if s is None or not s.up:
            return {"ok": False, "rc": 3, "msg": "NOT SENT: no connection to the broker%s now; send it again" % (
                " " + s.host if s is not None and self.multi() else "")}
        try:
            res = loads((await self.request(tid, S.up(self.cid, "chat"), self.sealed(
                "chat", {"type": "say", "id": m["id"], "text": m["text"], "re": re_id}, task_id=tid), timeout=6, s=s)).data)
        except Exception as e:
            return {"ok": False, "rc": 3, "msg": "NOT SENT: the broker did not answer (%s); send it again" % type(e).__name__}
        if not res.get("ok"):
            raise Refused(str(res.get("code") or "refused")[:40], "the broker refused it")
        client_chat.sent(self.dir, m)
        self.log("chat to the masters", m["id"], "on", tid or "-", "re", (re_id or "-") + self.at(s))
        return {"ok": True, "msg": "sent to the masters through the broker: %s" % m["id"]}

    def chat_route(self, tid, re_id):
        """(1.12.0, decision D) The broker of a chat message: an answer goes back through the broker the master's
        message came from; a question about a slice through the broker of that task; else the first broker up."""
        if re_id:
            b = (self.st.get("chat_from", {}).get(re_id) or {}).get("broker")
            if b:
                return self.sessions.get(b)
        return self.route(tid)

    async def handle_request(self, req):
        kind, tid = req.get("kind"), str(req.get("task_id", ""))
        if kind == "chat":                                               # (1.8.0) ./app.sh chat send|answer
            return await self.send_chat(req)
        if not ID_RE.fullmatch(tid):
            raise Refused("bad_task_id")
        if kind == "progress":
            check_note(req.get("note"))
            if self.phase_of(tid)[0] == "unknown":
                raise Refused("unknown_task", "this client does not hold %s" % tid)
            self.st["progress"][tid] = {"note": req["note"], "at": now()}
            self.save()
            ok = await self.send_progress(tid)
            return {"ok": True, "msg": "progress of %s kept (the answer to the master's next ask-progress) and sent: %s"
                    % (tid, "acknowledged by the broker" if ok else "NOT acknowledged (the master gets it when it asks)")}
        if kind == "status":                                            # (coder 1.6) ./app.sh status TASK CODE
            return await self.send_status(tid, check_status_code(req.get("code")))
        if kind != "result":
            raise Refused("bad_request")
        outcome, fix_repo, note = req.get("outcome"), req.get("fix_repo"), req.get("note")
        # (1.2.2, F2) a LATER result (the task is done already) without --outcome keeps the outcome the task has
        # (the last result this client sent for it): a note or a repo name alone never turns a result into a pass.
        # The FIRST result of a task without --outcome is a pass, as before (a pass names its fix repo, N2).
        later = tid in self.st["done"] and tid not in self.st["waiting"] and tid not in self.st["queue"]
        kept = later and not outcome
        if kept:
            outcome = self.st["done"][tid].get("outcome")
            if outcome not in OUTCOMES:
                raise Refused("no_outcome", "task %s has no outcome to keep (%s): give --outcome %s"
                              % (tid, outcome or "-", "|".join(OUTCOMES)))
        outcome = outcome or "pass"
        if outcome not in OUTCOMES:
            raise Refused("bad_outcome", "one of %s" % ", ".join(OUTCOMES))
        if fix_repo:                                    # (G6) the travelling form names the host and the owner
            fix_repo = qualify_fix_repo(fix_repo, req.get("owner") or self.a.fix_owner, self.a.fix_host)
        if note:
            check_note(note)
        if not fix_repo and (tid in self.st["waiting"] or tid in self.st["queue"]):
            # (1.2.1, N2) the FIRST result of a task by its fixer: the protocol's answer to a fix task is the NAME of
            # the fix repo. A pass names it; a fixer who could not fix (fail, blocked, error) may leave it out but
            # then says why in one line (--note), so the master never gets an empty answer.
            if outcome == "pass":
                raise Refused("no_fix_repo", "a fixer's pass names its fix repo: --repo OWNER/NAME")
            if not note:
                raise Refused("no_fix_repo", "without --repo give the reason: --outcome %s --note TEXT" % outcome)
        if later and not kept and outcome == "pass" and self.st["done"][tid].get("outcome") != "pass" and \
                not (fix_repo or self.st["done"][tid].get("fix_repo")):
            # (1.2.2, F2) a later result that TURNS the task into a pass is a fixer's pass: it names its fix repo
            raise Refused("no_fix_repo", "a later pass of a task that ended %s names its fix repo: --repo OWNER/NAME"
                          % self.st["done"][tid].get("outcome"))
        fix = {"outcome": outcome, "fix_repo": fix_repo or None, "note": note or None}
        what = "outcome %s%s, fix repo %s" % (outcome, " (kept)" if kept else "", fix_repo or "-")
        if tid in self.st["waiting"]:                                   # the task waits for this fixer: it ends now
            self.st["waiting"][tid]["result"] = fix
            self.save()
            self.fix_ev.set()
            end = time.time() + 10
            while tid not in self.st["done"] and time.time() < end:
                await asyncio.sleep(0.2)
            ok = tid in self.st["done"] and await self.acked(tid)
            return {"ok": True, "msg": "result of %s (%s) signed and sent: %s" % (
                tid, what, "acknowledged by the broker" if ok else "kept in the outbox, sent again by itself")}
        if tid in self.running():
            raise Refused("runner_busy", "the runner works on %s; its own result comes when it ends" % tid)
        task = self.task_data(tid)
        if not task:
            raise Refused("unknown_task", "this client does not hold %s" % tid)
        if tid in self.st["queue"]:                                     # not started yet: done with this result
            self.st["queue"].remove(tid)
            key, follow = tid, False
        elif tid in self.st["done"]:                                    # a later result (e.g. after an automatic pass)
            if not (fix_repo or note):
                raise Refused("nothing_new", "a later result names a fix repo (--repo) or a note (--note)")
            key, follow = "%s~%s" % (tid, secrets.token_hex(4)), True
        else:
            raise Refused("unknown_task", "this client does not hold %s" % tid)
        result = make_result(tid, task["task_hash"], outcome, [], [], fix_repo=fix_repo, note=note)
        self.st["outbox"][key] = result
        d = self.st["done"].setdefault(tid, {"at": now(), "outcome": outcome, "task_expires_at": task["expires_at"]})
        self.keep_broker(tid, d)                                        # (1.12.0) the result goes to the task's broker
        if follow:
            d["followups"] = d.get("followups", 0) + 1
            d["outcome"] = outcome                                      # (1.2.2) the last result counts, as at the master
        else:
            self.st["tasks"].pop(tid, None)
        if fix_repo:
            d["fix_repo"] = fix_repo
        self.save()
        self.log("fixer result", "(later result)" if follow else "", tid, what)
        ok = await self.acked(key)
        return {"ok": True, "msg": "%s of %s (%s) signed and sent: %s" % (
            "later result" if follow else "result", tid, what,
            "acknowledged by the broker" if ok else "kept in the outbox, sent again by itself")}

    # ---------- the temp git repo of a task with code ----------
    async def git(self, cwd, *args, binary=False):
        """git with no configuration of the node, no hooks, no prompt, plain transports only."""
        p = await asyncio.create_subprocess_exec("git", "-c", "core.hooksPath=" + os.devnull, "-c", "protocol.ext.allow=never",
                                                 "-c", "protocol.fd.allow=never", "-c", NO_REDIRECT, *args, cwd=cwd, env=git_env("qnx-client"),
                                                 stdin=asyncio.subprocess.DEVNULL,
                                                 stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
        out, err = await asyncio.wait_for(p.communicate(), 600)
        if p.returncode != 0:
            raise Refused("git_failed", "git %s: %s" % (args[0], err.decode(errors="replace").strip()[-160:]))
        return out if binary else out.decode(errors="replace")

    async def exclude_deps(self, repo, base):
        """(1.12.1) Installed dependencies (DEP_DIRS) are never part of a result: they are named in the task repo's own
        .git/info/exclude, so a slice without a .gitignore does not publish them (patch_too_big). A folder of such a
        name that the base commit already tracks is named again with `!`: what the slice tracks is never excluded.
        Returns those tracked folders."""
        tracked = set()
        for path in (await self.git(repo, "ls-tree", "-r", "-z", "--name-only", base)).split("\0"):
            parts = path.split("/")
            tracked.update("/".join(parts[:i + 1]) for i in range(len(parts) - 1) if parts[i] in DEP_DIRS)
        excl = os.path.join(repo, ".git", "info", "exclude")
        os.makedirs(os.path.dirname(excl), exist_ok=True)
        try:
            with open(excl, errors="surrogateescape") as f:
                old = f.read()
        except FileNotFoundError:
            old = ""
        if DEP_MARK not in old:
            add = [DEP_MARK] + [d + "/" for d in DEP_DIRS]
            add += ["!/" + re.sub(r"([\\*?\[])", r"\\\1", d) + "/" for d in sorted(tracked)]
            with open(excl, "a", errors="surrogateescape") as f:
                f.write(("\n" if old and not old.endswith("\n") else "") + "\n".join(add) + "\n")
        return tracked

    async def fetch_repo(self, tid, b):
        """Clone the temp repo the signed task names (a public repo of the master; no key, nothing to open) as
        tasks/<task>/repo, at exactly the commit the task names. The name must begin with one of this client's
        allowed prefixes (--repo-allow)."""
        if not url_allowed(b["url"], self.repo_allow):
            raise Refused("repo_url_not_allowed", "the task's repo is not under an allowed prefix (QNX_REPO_ALLOW)")
        td = self.p("tasks", tid)
        repo = os.path.join(td, "repo")
        shutil.rmtree(repo, ignore_errors=True)
        try:
            await self.git(td, "init", "-q", repo)
            try:
                await self.git(repo, "fetch", "-q", "--no-tags", b["url"], "+refs/heads/%s:refs/remotes/task/%s" % (b["ref"], b["ref"]))
            except Refused as r:
                raise Refused("repo_fetch_failed", r.detail)
            try:
                await self.git(repo, "checkout", "-q", "-b", "work", b["base"])
                head = (await self.git(repo, "rev-parse", "HEAD")).strip()
            except Refused as r:
                raise Refused("repo_base_mismatch", r.detail)
            if head != b["base"]:
                raise Refused("repo_base_mismatch")
            await self.exclude_deps(repo, b["base"])          # (1.12.1) also for the runner's own git add -A
        except BaseException:                                 # nothing of a repo that was not taken stays
            shutil.rmtree(repo, ignore_errors=True)
            raise
        self.log("repo", tid, "cloned at", b["base"][:12])
        return repo

    async def fetch_files(self, tid, fr):
        """(1.3.0) The task's files repo (files_repo {url, ref, files}, named in the signed task): fetched like a task's
        temp repo (the allow list --repo-allow, git without the node's configuration or any credential, plain
        transports only) into a throwaway bare repository; every named file is read from the top of the branch, its
        size and sha256 checked against the signed task and only then written to tasks/<id>/files/NAME, beside the
        inline task files. Any mismatch: Refused files_fetch_failed, nothing of the files repo stays. The throwaway
        repository is removed in every case."""
        if not url_allowed(fr["url"], self.repo_allow):
            raise Refused("files_fetch_failed", "the files repo is not under an allowed prefix (QNX_REPO_ALLOW)")
        td = self.p("tasks", tid)
        work, placed = os.path.join(td, "files-repo.git"), []
        shutil.rmtree(work, ignore_errors=True)
        try:
            await self.git(td, "init", "-q", "--bare", work)
            try:
                await self.git(work, "fetch", "-q", "--no-tags", fr["url"], "+refs/heads/%s:refs/qnx/files" % fr["ref"])
            except Refused as r:
                raise Refused("files_fetch_failed", r.detail)
            for f in fr["files"]:
                obj = "refs/qnx/files:" + f["name"]
                try:
                    kind = (await self.git(work, "cat-file", "-t", obj)).strip()
                    size = int((await self.git(work, "cat-file", "-s", obj)).strip())
                except (Refused, ValueError):
                    raise Refused("files_fetch_failed", "%s is not in the files repo" % f["name"])
                if kind != "blob" or size != f["bytes"]:
                    raise Refused("files_fetch_failed", "%s: not the size the signed task names" % f["name"])
                b = await self.git(work, "cat-file", "blob", obj, binary=True)
                if len(b) != f["bytes"] or sha256hex(b) != f["sha256"]:
                    raise Refused("files_fetch_failed", "%s: not the sha256 the signed task names" % f["name"])
                dst = os.path.join(td, "files", f["name"])
                if os.path.lexists(dst):                                   # a run again after a restart: the same file
                    with open(dst, "rb") as fh:
                        if os.path.islink(dst) or sha256hex(fh.read()) != f["sha256"]:
                            raise Refused("files_fetch_failed", "%s is there already with other content" % f["name"])
                    continue
                with open(os.open(dst, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as fh:
                    fh.write(b)
                placed.append(dst)
        except BaseException:
            for p in placed:
                try:
                    os.remove(p)
                except OSError:
                    pass
            raise
        finally:
            shutil.rmtree(work, ignore_errors=True)
        self.log("files repo of", tid, "taken:", len(fr["files"]), "file(s), every size and sha256 as the signed task names")

    async def files_received(self, tid, task, tries=3):
        """(1.3.0) The signed status files_received: the master may delete the files repo. Tried a few times; the
        master also deletes it when this client's result comes."""
        state = "files_received"
        assert state in STATUS_STATES
        for i in range(tries):
            try:
                res = loads((await self.request(tid, S.up(self.cid, "status"), self.sealed("status", {
                    "task_id": tid, "state": state}, task_id=tid, expires_at=result_expiry(task["expires_at"])),
                    timeout=5)).data)
                if res.get("ok"):
                    self.log("files_received of", tid, "sent")
                    return True
                self.log("files_received of", tid, "refused by the broker:", res.get("code"))
                return False
            except Exception as e:
                self.log("files_received of", tid, "not acknowledged", type(e).__name__)
            await asyncio.sleep(2)
        return False

    async def drop_result_repo(self, tid, rr):
        """(1.3.0) The master has this client's result repo of task tid (notice repo_received): the local bare repo
        goes, and the repo on the git host too when it was published there and --unpublish-cmd is set."""
        bare, local = rr.get("bare") or "", False
        if re.match(r"^r-[0-9a-f]{32}$", rr.get("name", "")) and bare == os.path.join(self.result_root, rr["name"] + ".git") \
                and os.path.isdir(bare):
            shutil.rmtree(bare, ignore_errors=True)
            local = True
        host = "not published there"
        if rr.get("host"):
            host = await asyncio.get_event_loop().run_in_executor(None, unpublish_repo, self.a.unpublish_cmd,
                                                                  rr.get("name", ""), rr.get("url", ""))
        self.save()
        self.log("result repo of", tid, rr.get("name"), "removed after the master confirmed (repo_received): local",
                 "removed" if local else "gone already", "/ git host:", host,
                 "" if not rr.get("host") or host == "removed" else "(NOTE: still PUBLIC there: remove it by hand)")

    async def publish_result(self, tid, b, repo):
        """Everything the runner changed against the task's commit (committed or not, new files too) becomes ONE
        commit on the task's commit, the branch `result` of this client's OWN new temp repo (public; made with
        this node's own git host credential, or a local bare repository in the lab). The runner's own commits
        and their messages do NOT travel (a file that was committed and deleted again would stay readable in the
        history of a public repo). BEFORE anything is published every changed path is scanned (scan_result: a
        link, the deny list by name (1.17.1: not a source file such as ChangePasswordModal.tsx), a text that looks like a key or a token; this node's own lines in
        <state dir>/result-deny.txt); one hit -> nothing is published and the result carries the coded finding
        `secret_in_result` (or `link_in_result`). Returns the repo's name {url, ref, head} for the signed
        result, or None when nothing was changed. Only the name travels through the broker."""
        tracked = await self.exclude_deps(repo, b["base"])
        await self.git(repo, "add", "-A")
        st = await self.git(repo, "status", "--porcelain", "--ignored", "-z", "--untracked-files=all")
        ignored = sorted(x[3:] for x in st.split("\0") if x.startswith("!! "))
        def installed(path):      # inside a dependency folder that the base does not track (a trailing / = a folder)
            parts = path.split("/")[:-1]
            return any(d in DEP_DIRS and "/".join(parts[:i + 1]) not in tracked for i, d in enumerate(parts))
        deps = [x for x in ignored if installed(x)]
        if deps:
            ignored = [x for x in ignored if not installed(x)]
            self.log("result", tid, "installed dependencies left out of the result (%s): %d path(s)" % (
                ", ".join(DEP_DIRS), len(deps)))
        if ignored:      # never silent: a file the slice's own .gitignore ignores is not part of the result
            self.log("result", tid, "WARNING: %d path(s) ignored by a .gitignore of the slice were NOT taken into the "
                     "result (a runner sends such a file on purpose with: git add -f FILE):" % len(ignored),
                     ", ".join(ignored[:20]) + (" ..." if len(ignored) > 20 else ""))
            with open(self.p("tasks", tid, "ignored-paths.txt"), "w") as f:
                f.write("\n".join(ignored) + "\n")
        tree = (await self.git(repo, "write-tree")).strip()                # the work as it is now: index = work tree
        if tree == (await self.git(repo, "rev-parse", b["base"] + "^{tree}")).strip():
            self.log("result", tid, "no repo (the runner changed nothing)")
            return None
        head = (await self.git(repo, "commit-tree", tree, "-p", b["base"], "-m", "qnx result " + tid)).strip()
        await self.git(repo, "reset", "-q", "--soft", head)                # HEAD = that one commit, whatever the runner left
        diff = await self.git(repo, "diff", "--binary", "--no-color", "--no-ext-diff", "--no-renames", b["base"], head, binary=True)
        if len(diff) > int(self.a.patch_max_mb * 1024 * 1024):
            raise Refused("patch_too_big", "%d bytes (limit %g MB)" % (len(diff), self.a.patch_max_mb))
        # the scan comes BEFORE the publication: the repo is PUBLIC the moment it is made
        rules = deny_rules_of(deny_file_lines(self.p("result-deny.txt")))
        hits = await asyncio.get_event_loop().run_in_executor(None, lambda: scan_result(repo, b["base"], head, rules, "qnx-client"))
        if hits:
            with open(self.p("tasks", tid, "refused-paths.txt"), "w") as f:
                f.write("".join("%s: %s\n" % (rel, why) for rel, why in hits))
            only_links = all(why.startswith("a link") or why.startswith("a git link") for _rel, why in hits)
            raise Refused("link_in_result" if only_links else "secret_in_result",
                          "NOTHING was published: %d path(s) of the runner's change may not go into a public repo: %s" % (
                              len(hits), "; ".join("%s (%s)" % h for h in hits[:10]) + (" ..." if len(hits) > 10 else "")))
        with open(self.p("tasks", tid, "patch.diff"), "wb") as f:
            f.write(diff)
        if self.a.reply == "pr":                                           # (coder 1.5) the reply is a pull request
            return await self.open_pr(tid, b, repo, head, len(diff))
        self.old_results()
        name = "r-" + secrets.token_hex(16)
        url, _bare = await asyncio.get_event_loop().run_in_executor(None, lambda: publish_repo(
            repo, name, "result", self.result_root, self.a.result_url_base, self.a.publish_cmd))
        # (1.3.0) kept until the master says it has it (notice repo_received): then this repo is deleted
        self.st.setdefault("result_repos", {})[tid] = {"name": name, "bare": _bare, "url": url,
                                                       "host": bool(self.a.publish_cmd), "at": now()}
        self.log("result repo", tid, name, "made after the scan (no path of the deny list, no text that looks like a key "
                 "or a token, no link):", len(diff), "bytes of change, commit", head[:12])
        return {"url": url, "ref": "result", "head": head}

    async def open_pr(self, tid, b, repo, head, nbytes):
        """(coder 1.5) The reply as a PULL REQUEST to the master's temp repo b {url, ref, base}: the one result
        commit `head` (built on b.base, scanned already) is offered to the master's repo.
        - With --pr-cmd (a real git host, examples/pr-github.sh): run as CMD TASK_ID BASE_URL BASE_REF REPO HEAD; the
          script forks the master's repo into this node's account, pushes HEAD as a branch of the fork and opens the
          pull request; it prints the fork's clone URL and, as its LAST line, the pull request's number.
        - Without it, a master repo that is a local path or file:// (the lab): HEAD is pushed into the master's repo
          as refs/pull/N/head (N: the next free number), as a git host keeps a pull request.
        Returns the result repo for the signed result: {url: the master's repo, ref: pull/N/head, head}."""
        url = b["url"]
        if self.a.pr_cmd:
            def run():
                import subprocess
                try:
                    r = subprocess.run(shlex.split(self.a.pr_cmd) + [tid, url, b["ref"], repo, head], stdout=subprocess.PIPE,
                                       stderr=subprocess.DEVNULL, stdin=subprocess.DEVNULL, timeout=900)
                except (OSError, ValueError, subprocess.TimeoutExpired) as e:
                    raise Refused("pr_failed", "the pull request command could not be run to its end (%s)" % type(e).__name__)
                if r.returncode != 0:
                    raise Refused("pr_failed", "the pull request command ended with exit code %d (see its own log)" % r.returncode)
                return [x.strip() for x in r.stdout.decode(errors="replace").splitlines() if x.strip()]
            lines = await asyncio.get_event_loop().run_in_executor(None, run)
            if len(lines) < 2 or not re.fullmatch(r"[1-9][0-9]{0,8}", lines[-1]):
                raise Refused("pr_failed", "the pull request command did not print the fork URL and the pull request number")
            num, fork = lines[-1], lines[-2]
            try:
                check_repo_url(fork)
            except Refused:
                raise Refused("pr_failed", "the pull request command printed no plain git URL for the fork")
            name = fork.rstrip("/").rsplit("/", 1)[-1][:-4] if fork.endswith(".git") else ""
            # the fork goes when the master says it has the change (notice repo_received), as a result repo did
            self.st.setdefault("result_repos", {})[tid] = {"name": name, "bare": "", "url": fork, "host": True,
                                                           "pr": int(num), "at": now()}
        elif url.startswith(("/", "file://", "git://")):              # the lab: a local master repo, or one that a
            path = url[len("file://"):] if url.startswith("file://") else url   # git daemon serves with receive-pack on
            if not url.startswith("git://") and not os.path.isdir(path):
                raise Refused("pr_failed", "the master's temp repo is not reachable as a local repository here")
            for attempt in range(5):                                  # two clients may take the same number at once
                refs = await self.git(repo, "ls-remote", url, "refs/pull/*")
                nums = [int(m.group(1)) for m in re.finditer(r"refs/pull/([0-9]+)/head", refs)]
                num = str(max(nums or [0]) + 1)
                try:
                    await self.git(repo, "push", "-q", url, "%s:refs/pull/%s/head" % (head, num))
                    break
                except Refused as r:
                    if attempt == 4:
                        raise Refused("pr_failed", "the change could not be offered to the master's repo: " + r.detail)
                    await asyncio.sleep(0.5)
        else:
            raise Refused("pr_failed", "the master's temp repo is on a git host and no pull request command is set "
                                       "(--pr-cmd, QNX_PR_CMD: examples/pr-github.sh)")
        self.save()
        self.log("pull request", num, "on", url, "for", tid, "after the scan (no path of the deny list, no text that "
                 "looks like a key or a token, no link):", nbytes, "bytes of change, commit", head[:12])
        return {"url": url, "ref": "pull/%s/head" % num, "head": head}

    def old_results(self):
        """The local result repos are temporary: one that is older than --result-keep-days leaves."""
        try:
            for n in os.listdir(self.result_root):
                p = os.path.join(self.result_root, n)
                if re.match(r"^r-[0-9a-f]{32}\.git$", n) and time.time() - os.stat(p).st_mtime > self.a.result_keep_days * 86400:
                    shutil.rmtree(p, ignore_errors=True)
        except OSError:
            pass

    async def flush_outbox(self):
        async with self.flush_lock:                                        # one flush at a time: a result is never sent twice
            await self._flush_outbox()

    async def _flush_outbox(self):
        for key, result in list(self.st["outbox"].items()):               # every try is a NEW signed envelope
            tid = result["task_id"]                                        # (key: the task id, or TASK~x for a later result)
            s = self.route(tid)                                            # (1.16.0) a result takes a turn (carrier) only
            if s is not None and s.up:                                     # while the task's broker is up to note it; while
                s = self.carrier(tid)
            if s is None or not s.up:                                      # it is down the result waits here (kept in
                if key not in self.outbox_said:                            # the outbox, sent when it is back)
                    self.outbox_said.add(key)
                    self.log("result of", tid, "waits: broker", s.host if s else self.broker_of(tid) or "-",
                             "is not connected" if s else "is not in the list")
                continue
            self.outbox_said.discard(key)
            try:                                                           # that lives as long as its task (18.6 step 7)
                exp = result_expiry((self.st["done"].get(tid) or {}).get("task_expires_at", 0))
                env = self.sealed("result", result, task_id=tid, expires_at=exp)
                res = loads((await self.request(tid, S.up(self.cid, "result"), env, timeout=5, s=s)).data)
                if res.get("ok"):
                    await self.close_at_owner(tid, env, s)
                if res.get("ok") and key in self.st["outbox"]:
                    del self.st["outbox"][key]
                    self.keep_sent(key, result)
                    self.save()
            except Exception as e:
                self.log("result not acknowledged yet", tid, type(e).__name__)

    async def close_at_owner(self, tid, env, sent_by):
        """(1.16.0) A result that went through another broker: the SAME envelope also goes to the task's broker, so it
        does not keep the task as open and hand it out again. Best effort; the masters count one envelope once."""
        owner = self.route(tid)
        if owner is None or owner is sent_by or not owner.up or owner.url == sent_by.url or not self.broker_of(tid):
            return
        try:
            await self.request(tid, S.up(self.cid, "result"), env, timeout=5, s=owner)
        except Exception as e:
            self.log("result of", tid, "not noted at its broker", type(e).__name__)

    def keep_sent(self, key, result):
        """(coder 1.6) The last result of a task the broker took, kept with the time: sent again on `alive` when the
        master never said `received` (resend_unreceived)."""
        td = self.p("tasks", result["task_id"])
        if ID_RE.fullmatch(result["task_id"]) and os.path.isdir(td) and not os.path.islink(td):
            write_json(os.path.join(td, "sent-result.json"), {"key": key, "result": result, "at": now()})

    # ---------- the bridge to the session instance (request and reply through the broker) ----------
    async def bridge(self, tid, reader, writer):
        try:
            head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 10)
            lines = head.decode("latin1").split("\r\n")
            method, path = lines[0].split(" ")[:2]
            if not path.startswith("/") or path.startswith("//"):     # the instance takes a path from '/' only:
                raise Refused("bad_request")                           # refused here, nothing is sent
            hdr = dict((k.strip().lower(), v.strip()) for k, v in (l.split(":", 1) for l in lines[1:] if ":" in l))
            n = int(hdr.get("content-length", "0"))
            if n > INLINE_MAX:                                        # (1.3.0) never a body above the size rule
                raise Refused("body_too_large")
            body = await reader.readexactly(n) if n else b""
            rid = sha256hex(os.urandom(16))[:16]
            req = {"request_id": rid, "data": {"method": method, "path": path,
                   "headers": {k: hdr[k] for k in ("content-type", "authorization", "cookie", "accept") if k in hdr},
                   "body_b64": b64e(body)}}
            m = await self.request(tid, S.sess(self.cid, tid), self.sealed("sess", req, task_id=tid), timeout=30)
            rep = loads(m.data)
            if rep.get("request_id") != rid or "data" not in rep:
                err = rep.get("error") if rep.get("request_id") == rid else None   # the instance's own refusal code
                code = err.get("code") if isinstance(err, dict) else None
                raise Refused(code if isinstance(code, str) and CODE_RE.fullmatch(code) else "bad_session_reply")
            d = rep["data"]
            out, status = b64d(d.get("body_b64", "")), int(d.get("status", 502))
            ah = answer_headers(d.get("headers"))                     # checked again here: no CR/LF reaches the answer
            extra = "".join("%s: %s\r\n" % (k, ah[k]) for k in ("content-type", "location") if k in ah)
            extra += "".join("set-cookie: %s\r\n" % v for v in ah.get("set-cookie", []))   # one line per cookie
        except Exception as e:
            code = getattr(e, "code", type(e).__name__)
            out, status, extra = canon({"error": code}), {"bad_request": 400, "body_too_large": 413}.get(code, 502), \
                "content-type: application/json\r\n"
        writer.write(("HTTP/1.1 %d X\r\ncontent-length: %d\r\nconnection: close\r\n%s\r\n" % (status, len(out), extra)).encode() + out)
        try:
            await writer.drain()
        finally:
            writer.close()


def fit_result(tid, th, outcome, steps, findings, repo=None, fix_repo=None, note=None):
    """(1.3.0) make_result, cut to fit the size rule: a result whose signed envelope would be larger than MSG_MAX
    loses findings, then steps, from the end, and gets the finding result_cut (the runner's whole result stays in
    tasks/<id>/result.json on this node). The simplest safe way: a result repo is published BEFORE the result is
    made, so nothing is added to it; the cut is the same for every client with the same result."""
    r = make_result(tid, th, outcome, steps, findings, repo=repo, fix_repo=fix_repo, note=note)
    room = MSG_MAX - 2048                                         # the envelope around the result (sig, hashes, ids)
    if len(canon(r)) <= room:
        return r
    steps, findings = list(steps or []), list(findings or [])
    cut = {"code": "result_cut"}
    size = len(canon(r)) + len(canon(cut)) + 1
    while size > room and (findings or steps):
        x = findings.pop() if findings else steps.pop()
        size -= len(canon(x)) + 1
    r = make_result(tid, th, outcome, steps, findings + [cut], repo=repo, fix_repo=fix_repo, note=note)
    while len(canon(r)) > room and (findings or steps):          # (the estimate above is close; this makes sure)
        findings.pop() if findings else steps.pop()
        r = make_result(tid, th, outcome, steps, findings + [cut], repo=repo, fix_repo=fix_repo, note=note)
    return r

async def check(a):
    kf, key = load_key_file(a.key_file, not a.no_release_check)
    try:
        nc = await connect(kf["broker_url"], key, S.inbox(key.cid), ca_pem=kf["ca_pem"], name="qnx-client-check",
                           allow_reconnect=False)
    except Exception as e:
        die("cannot connect: %s" % (str(e)[:160] or type(e).__name__), 4)
    await nc.close()
    print("connected and accepted: cid %s at %s (authority pinned, master key %s...)" % (key.cid, kf["broker_url"],
                                                                                        kf["master_public_key"][:8]))

def ask_client(a):
    """result / progress: a request file for the RUNNING client (it holds the connection and signs), then its answer."""
    sd = a.state_dir or die("--state-dir is required")
    if not a.task_id:
        die("usage: result TASK_ID --repo OWNER/NAME [--outcome pass|fail|blocked|error] [--note TEXT] | result TASK_ID "
            "--outcome fail|blocked|error --note TEXT (no fix repo: say why) | result TASK_ID --note TEXT (a later result: "
            "keeps the outcome the task has) | progress TASK_ID TEXT | status TASK_ID CODE")
    if a.cmd == "status":                                       # (coder 1.6) checked here too: nothing to send
        if not a.text:
            die("usage: status TASK_ID CODE")
        if not ID_RE.fullmatch(a.task_id):
            die("bad_task_id: %s is not a task id" % a.task_id[:64])
        try:
            check_status_code(a.text)
        except Refused as r:
            die(str(r))
        req = {"kind": "status", "task_id": a.task_id, "code": a.text}
    elif a.cmd == "progress":
        if not a.text:
            die("usage: progress TASK_ID TEXT (one short line)")
        req = {"kind": "progress", "task_id": a.task_id, "note": a.text}
    else:
        req = {"kind": "result", "task_id": a.task_id, "outcome": a.outcome, "fix_repo": a.fix_repo, "note": a.note,
               "owner": a.owner}
    if not pid_running(os.path.join(sd, "client.pid")):
        die("the client does not run (./app.sh start): nothing was sent", 3)
    answered, rc, msg = ask_running(sd, req)
    if not answered:
        die(msg, 3)
    print(msg)
    sys.exit(rc)


def ask_running(sd, req, wait=40):
    """A request file for the RUNNING client (<state dir>/requests), then its answer: (answered, rc, msg) with rc 0 done,
    2 refused, 3 not sent (send it again). (coder 1.6) The gate runner, a child of the running client, sends its
    statuses this same way."""
    rd = os.path.join(sd, "requests")
    os.makedirs(rd, mode=0o700, exist_ok=True)
    rid = "%d-%s" % (time.time(), secrets.token_hex(6))
    req_p, ans_p = os.path.join(rd, rid + ".req.json"), os.path.join(rd, rid + ".ans.json")
    write_json(req_p, req)
    end = time.time() + wait
    while time.time() < end and not os.path.exists(ans_p):
        time.sleep(0.2)
    try:
        ans = read_json(ans_p)
    except ValueError:
        ans = None
    if not ans:
        try:
            os.remove(req_p)
            return False, 3, "the running client did not take the request within %g s: nothing was sent" % wait
        except OSError:
            return False, 3, "the running client took the request but did not answer within %g s (see ./app.sh logs)" % wait
    os.remove(ans_p)
    rc = ans.get("rc")                                          # (1.6) status: 3 = not sent, send it again
    return True, (0 if ans.get("ok") else rc if rc in (2, 3) else 2), ans.get("msg", "")


def notice_line(env):
    """(coder 1.6) The decoded data of one recorded notice, for ./app.sh notices: who signed it and when, its type,
    task id, code and its other fields; a session's users are only counted (their passwords are not printed)."""
    d = dict(env.get("data") or {}) if isinstance(env, dict) else {}
    d.pop("to", None)
    if isinstance(d.get("users"), list):
        d["users"] = "%d session user(s), not shown" % len(d["users"])
    return dict(d, issued_at=env.get("issued_at"), signer=env.get("cid"))


def show_notices(sd, tid=None, last=None):
    nd = os.path.join(sd, "notices")
    if tid:
        if not ID_RE.fullmatch(tid):
            die("bad_task_id: %s is not a task id" % tid[:64])
        names = [tid + ".jsonl"]
    else:
        try:
            names = sorted(n for n in os.listdir(nd) if n.endswith(".jsonl"))
        except OSError:
            names = []
    out = []
    for n in names:
        try:
            with open(os.path.join(nd, n)) as f:
                for line in f:
                    try:
                        out.append(json.loads(line))
                    except ValueError:
                        continue
        except OSError:
            continue
    out.sort(key=lambda e: (e.get("issued_at") or 0, e.get("seq") or 0) if isinstance(e, dict) else (0, 0))
    if last:
        out = out[-last:]
    for e in out:
        print(json.dumps(notice_line(e), sort_keys=True))


def offer_cat(o):
    """(1.17.2) The category of an offer (1 is the highest), None when it carries none."""
    m = re.fullmatch(r"[1-9][0-9]{0,2}", str(o.get("cat", ""))) if isinstance(o, dict) else None
    return int(m.group()) if m else None


def capacity_arg(v):
    """(1.15.0) --capacity: a whole number from 1 to CAPACITY_MAX."""
    try:
        n = int(v)
    except ValueError:
        n = 0
    if not 1 <= n <= CAPACITY_MAX:
        raise argparse.ArgumentTypeError("QNX_CAPACITY must be a whole number from 1 to %d" % CAPACITY_MAX)
    return n


def health(sd, t=None):
    """(coder 1.6, plan 13.4) One JSON line: is the client connected and registered, how long since the master's last
    `alive`, and whether the master (no alive for 65 minutes) or the broker (not connected or not registered for 5
    minutes) counts as down. One clock: this node's. The client not running: connected and registered are false,
    broker_down is null (unknown), and master_down counts from the last alive alone."""
    t = t or now()
    st = read_json(os.path.join(sd, "status.json")) or {}
    running = bool(pid_running(os.path.join(sd, "client.pid")))
    connected = running and st.get("connected") is True
    registered = running and st.get("registered") is True
    la = (read_json(os.path.join(sd, "master_seen.json")) or {}).get("last_alive")
    la = la if isinstance(la, int) and not isinstance(la, bool) else None
    ref = la if la is not None else (st.get("started") if running and isinstance(st.get("started"), int) else None)
    if not running:
        broker_down = None
    elif connected and registered:
        broker_down = False
    else:
        since = st.get("down_since") if isinstance(st.get("down_since"), int) else st.get("started")
        broker_down = isinstance(since, int) and t - since >= BROKER_DOWN_S
    out = {"client_running": running, "connected": connected, "registered": registered,
           "last_alive_ago_s": (t - la) if la is not None else None,
           "master_down": ref is not None and t - ref >= MASTER_DOWN_S, "broker_down": broker_down}
    bs = st.get("brokers")
    if running and isinstance(bs, dict) and len(bs) > 1:     # (1.12.0) several brokers: each one too (one alone: as before)
        out["brokers"] = {}
        for u, b in bs.items():
            b = b if isinstance(b, dict) else {}
            ok = b.get("connected") is True and b.get("registered") is True
            ds = b.get("down_since") if isinstance(b.get("down_since"), int) else None
            out["brokers"][u] = {"connected": b.get("connected") is True, "registered": ok,
                                 "broker_down": False if ok else ds is not None and t - ds >= BROKER_DOWN_S}
    return out

def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("cmd", choices=["run", "check", "queue", "release-hash", "result", "progress", "status", "notices",
                                    "health"])
    ap.add_argument("task_id", nargs="?", help="result, progress, status: the task id; notices: only this task's")
    ap.add_argument("text", nargs="?", help="progress: one short line; status: the status code")
    ap.add_argument("--last", type=int, default=0, help="notices: only the last N")
    ap.add_argument("--repo", dest="fix_repo", help="result: the fixer's fix repo: OWNER/NAME or https://HOST/OWNER/NAME "
                    "(a bare NAME needs --owner or QNX_FIX_OWNER); it travels as https://HOST/OWNER/NAME. Required for a pass of a "
                    "task that waits for its fixer; a fail / blocked / error may leave it out with a --note (the reason)")
    ap.add_argument("--owner", help="result: the owner of a fix repo given as a bare NAME")
    ap.add_argument("--fix-owner", default=os.environ.get("QNX_FIX_OWNER", ""),
                    help="run: the owner a bare fix repo NAME takes (QNX_FIX_OWNER; empty: a bare NAME is refused)")
    ap.add_argument("--fix-host", default=os.environ.get("QNX_FIX_HOST", "") or "github.com",
                    help="run: the host of a fix repo given as OWNER/NAME (QNX_FIX_HOST, default github.com)")
    ap.add_argument("--outcome", default=None, help="result: pass | fail | blocked | error (default: pass for the first "
                    "result of a task; a later result keeps the outcome the task has)")
    ap.add_argument("--note", help="result: one short line (at most 300 characters)")
    ap.add_argument("--fixer", default="auto", choices=FIXER_MODES,
                    help="which tasks wait for a fixer's result (./app.sh result) instead of the runner: auto = a task "
                         "that carries FIX.md (default), all, off")
    ap.add_argument("--key-file", help="the key file from the user (mode 600)")
    ap.add_argument("--state-dir", help="the client's own directory (queue, task files, receipts)")
    ap.add_argument("--caps", default="", help="capability tags, comma separated (vocabulary: %s)" % ",".join(VOCAB))
    ap.add_argument("--runner", default="", help="the client's own program that works on a task: CMD <task_dir>")
    ap.add_argument("--runner-env", default="", help="NAMES of environment variables the runner gets besides the minimal set "
                                                     "(%s and the QNX_* values of its task), comma separated. The runner never "
                                                     "gets the client's whole environment" % ", ".join(RUNNER_ENV[:4]))
    ap.add_argument("--announce-interval", type=float, default=60.0, help="seconds between announces (plan default 60)")
    ap.add_argument("--session-wait", type=float, default=300.0, help="seconds to wait for the session note of a k1 task")
    ap.add_argument("--task-timeout", type=float, default=3600.0, help="seconds a runner may take")
    ap.add_argument("--offer-hold", type=float, default=10.0,
                    help="seconds after an offer's time in which a 'ready' answer still holds this client for its grant")
    ap.add_argument("--patch-max-mb", type=float, default=8.0, help="largest change (as a git diff) this client sends back for a task with code")
    ap.add_argument("--repo-allow", default="https://,ssh://,git://",
                    help="tasks with code: URL prefixes this client clones a task's temp repo from, comma separated "
                         "(a local path or file:// only when it is named here: the lab)")
    ap.add_argument("--result-root", default="", help="where this client makes its own temp repos with results "
                                                      "(default: <state dir>/result-repos)")
    ap.add_argument("--result-url-base", default="", help="the URL under which --result-root is read by the master "
                                                          "(default: the path itself; a git daemon: git://HOST/)")
    ap.add_argument("--publish-cmd", default="", help="the script that makes the PUBLIC repo on this node's git host (examples/publish-github.sh or your own): "
                                                      "CMD NAME BARE_REPO_PATH, prints the clone URL as its last line")
    ap.add_argument("--result-keep-days", type=float, default=7.0, help="days a local result repo is kept")
    ap.add_argument("--reply", default=os.environ.get("QNX_REPLY", "pr") or "pr", choices=["pr", "repo"],
                    help="(coder 1.5) pr: the change goes back as a pull request to the master's temp repo (default); "
                         "repo: as before, in this client's own result repo")
    ap.add_argument("--pr-cmd", default=os.environ.get("QNX_PR_CMD", ""),
                    help="(coder 1.5) the script that opens the pull request on the git host (examples/pr-github.sh): "
                         "CMD TASK_ID BASE_URL BASE_REF REPO HEAD; empty: the lab (a local master repo)")
    ap.add_argument("--capacity", type=capacity_arg, default=os.environ.get("QNX_CAPACITY", "1") or "1",
                    help="(1.15.0) how many tasks this client runs at the same time (1 to %d, default 1); set it no "
                         "higher than the masters allow this client" % CAPACITY_MAX)
    ap.add_argument("--ready-only", type=int, choices=[0, 1], default=int(os.environ.get("QNX_READY_ONLY", "1") or 1),
                    help="(coder 1.5) 1: answer an offer only when free, so a task is never queued on a busy client (default); "
                         "0: answer busy as before (the broker may then queue a task here)")
    ap.add_argument("--yield-s", type=float, default=float(os.environ.get("QNX_YIELD_S", "0") or 0),
                    help="(1.17.0) for a client on a host where a master runs: seconds a new offer is left to the other "
                         "clients before this one answers it (0: off, the default; 600 on such a host)")
    ap.add_argument("--yield-cat1-s", type=float, default=float(os.environ.get("QNX_YIELD_CAT1_S", "120") or 120),
                    help="(1.17.0) the same wait for an offer marked category 1 (default 120)")
    ap.add_argument("--unpublish-cmd", default=os.environ.get("QNX_UNPUBLISH_CMD", ""),
                    help="the script that removes a result repo from this node's git host once the master has it "
                         "(notice repo_received): CMD NAME URL (examples/unpublish-github.sh or your own; QNX_UNPUBLISH_CMD)")
    ap.add_argument("--terms-file", help="the terms text; its sha256 is announced (acceptance, 18.3)")
    ap.add_argument("--no-release-check", action="store_true", help="kept for older scripts: does nothing since 1.6.1")
    a = ap.parse_args()
    try:
        if a.cmd == "release-hash":
            print(release_hash())
        elif a.cmd == "queue":
            st = read_json(os.path.join(a.state_dir or die("--state-dir is required"), "state.json")) or {}
            run = ", ".join(t + (" (waits for the fixer's result: ./app.sh result %s --repo OWNER/NAME)" % t
                                 if t in st.get("waiting", {}) else "")
                            for t in ([st["running"]] if st.get("running") else []) + (st.get("more") or [])) or "-"
            print("in progress: %s\nqueued: %s\ndone: %d\nresults not yet acknowledged: %s" % (
                run, ",".join(st.get("queue", [])) or "-", len(st.get("done", {})),
                ",".join(st.get("outbox", {})) or "-"))
        elif a.cmd in ("result", "progress", "status"):
            ask_client(a)
        elif a.cmd == "notices":
            show_notices(a.state_dir or die("--state-dir is required"), a.task_id, a.last)
        elif a.cmd == "health":
            print(json.dumps(health(a.state_dir or die("--state-dir is required")), sort_keys=True))
        elif a.cmd == "check":
            asyncio.run(check(a if a.key_file else die("--key-file is required")))
        else:
            if not (a.key_file and a.state_dir and a.runner):
                die("run needs --key-file, --state-dir and --runner")
            asyncio.run(Client(a).run())
    except Refused as r:
        die(str(r))

if __name__ == "__main__":
    main()
