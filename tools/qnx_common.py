#!/usr/bin/env python3
"""qnx_common: shared code of the three NATS role skills (master, broker, client).

The same file is shipped in each skill (tools/qnx_common.py); COMMON.sha256 names its hash.
It holds: NKey handling (public keys, seeds read from mode-600 files only), the signed
envelope of plan 11.4 with replay protection, canonical JSON, the coded-field checks,
subject names of plan 18.7 and the TLS-pinned connection helper. No secret is ever
printed or logged by this module.
"""
import base64, errno, fcntl, fnmatch, hashlib, json, logging, os, re, secrets, ssl, stat, sys, threading, time

# (1.3.0) every QNX tool makes its files at most rw-r--r-- (dirs rwxr-xr-x), also when it is started with umask 0
# (docker exec): only the bits for others and the group to write are added, a stricter umask stays
os.umask(os.umask(0o022) | 0o022)

# Python 3.11+ logs a harmless asyncio warning on every TLS connection that ends ("returning true from
# eof_received() has no effect when using ssl"); it would land in the middle of the PASS/FAIL lines. (app)
logging.getLogger("asyncio").setLevel(logging.ERROR)

_LIB = os.environ.get("QNX_PYLIB")
if _LIB and _LIB not in sys.path:
    sys.path.insert(0, _LIB)

SCHEMA = "qnx/1"
MAX_SKEW = 300            # seconds a clock may be off (plan 11.4)
DEFAULT_TTL = 300         # life of a short message
try:                      # lab only: QNX_SHORT_TTL can only SHORTEN the life of a short message, never lengthen it
    DEFAULT_TTL = max(1, min(DEFAULT_TTL, int(os.environ.get("QNX_SHORT_TTL", DEFAULT_TTL))))
except ValueError:
    pass
RESULT_TTL = 7 * 86400    # a result or a status lives as long as its task and at least this long: the broker
                          # keeps it for a master that is away (18.6 step 7). A reuse is stopped by the master's
                          # replay guard (it keeps the nonce that long) and by its "task still open" check.
# ---------- the size rule (apps 1.3.0) ----------
# No message of a master or a client carries more than INLINE_MAX bytes of file content, and none is larger than
# MSG_MAX bytes as it is sent (the broker refuses a bigger one; the server's max_payload is 128 KiB). A task file
# larger than INLINE_MAX never travels through the broker: the master puts every such file of a task into ONE
# temp git repo (the "files repo", named in the signed task as files_repo) and the client fetches it from there.
INLINE_MAX = 50 * 1024    # the most file content any one message may carry (bytes)
MSG_MAX = 96 * 1024       # the largest encoded message a master or a client may send (bytes)
CHUNK = INLINE_MAX        # raw bytes per file chunk: an inline task file travels in exactly ONE chunk
CHUNK_B64_MAX = -(-CHUNK * 4 // 3)   # the longest b64 text of one chunk (b64e: no padding)
TASK_FILE_EXT = (".md", ".json", ".txt")   # the task text a master sends (inline or in a files repo)
TASK_FILES_MAX = 64       # files of one task, inline and in its files repo together
FILE_MAX = 32 * 1024 * 1024                # the largest task file (bytes)
# a client's status: its `state` is one of these short codes (the other fields are codes too, see check_status)
#   started         the task is being worked on (the master may start a session for a k1 task)
#   progress        the fixer's or the automatic progress line (apps 1.2.0)
#   files_received  (1.3.0) the client fetched the task's files repo and every file matched its size and sha256:
#                   the master may delete the files repo
STATUS_STATES = ("started", "progress", "files_received")
VOCAB = ["k1", "ui", "api", "lang.ar", "lang.en", "repo"]   # capability tags fixed by the master skill
                                                          # (repo: can take a task with a temp git repo; needs git)
TAG_RE = re.compile(r"^[a-z0-9][a-z0-9.]{0,31}$")
CODE_RE = re.compile(r"^[A-Za-z0-9_.:-]{1,64}$")
NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$")
ID_RE = re.compile(r"^[A-Za-z0-9_-]{6,64}$")
CID_RE = re.compile(r"^[A-Z2-7]{12}$")
HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
KINDS_CLIENT = ("announce", "leave", "status", "result", "busy", "offer_answer", "task_answer", "sess")
KINDS_MASTER = ("keys", "task", "file", "withdraw", "pause", "notice", "ack")


class Refused(Exception):
    """A message or an input is refused. .code is a short coded reason."""
    def __init__(self, code, detail=""):
        super().__init__(code + (": " + detail if detail else ""))
        self.code, self.detail = code, detail


# ---------- small helpers ----------
def canon(obj):
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()

def sha256hex(b):
    return hashlib.sha256(b).hexdigest()

def now():
    return int(time.time())

def b64e(b):
    return base64.urlsafe_b64encode(b).rstrip(b"=").decode()

def b64d(s):
    return base64.urlsafe_b64decode(s + "=" * (-len(s) % 4))

def write_special(path, text):
    """A path that is a device or a pipe (also through a link: /dev/null, /dev/stdout) is never renamed over:
    the rename would put a plain file in the device's place. The text is written INTO it instead; a block
    device is refused. False when the path is an ordinary file, a directory or not there."""
    try:
        m = os.stat(path).st_mode
    except OSError:
        return False
    if stat.S_ISREG(m) or stat.S_ISDIR(m):
        return False
    if stat.S_ISBLK(m):
        raise OSError("%s is a block device: nothing is written to it" % path)
    with open(path, "w") as f:
        f.write(text)
    return True

def write_json(path, obj, mode=0o600):
    if write_special(path, json.dumps(obj, indent=1, sort_keys=True)):
        return
    tmp = "%s.tmp.%d" % (path, os.getpid())
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, mode)
    with os.fdopen(fd, "w") as f:
        json.dump(obj, f, indent=1, sort_keys=True)
    os.replace(tmp, path)

def read_json(path, default=None):
    try:
        with open(path) as f:
            return json.load(f)
    except FileNotFoundError:
        return default

# ---------- pid files: "runs" means THIS process, not "some process with that number" ----------
# A pid file can outlive its process (a KILL, a crash, a host reboot) and its number is then given to
# another process. So every place that reads a pid file (entry scripts, start, stop, status, check, set-up,
# the lab namespace helper) uses this ONE test, and nothing is signalled or entered that fails it.
def proc_start(pid):
    """Start time of a process (field 22 of /proc/PID/stat); None when it is gone or a zombie."""
    try:
        with open("/proc/%d/stat" % pid) as f:
            rest = f.read().rsplit(")", 1)[1].split()
        return None if rest[0] == "Z" else rest[19]
    except (OSError, IndexError):
        return None

def write_pid(path):
    """Write the pid file of THIS process: 'NUMBER start=TICKS' (its number and its start time). The second
    word is no number on purpose: a habit like kill $(cat FILE) can then never signal a second process."""
    if write_special(path, ""):
        return
    tmp = "%s.tmp.%d" % (path, os.getpid())
    with open(tmp, "w") as f:
        f.write("%d start=%s\n" % (os.getpid(), proc_start(os.getpid())))
    os.replace(tmp, path)

def _own(words, home):
    """The process id that WORDS ('NUMBER', 'NUMBER start=TICKS ...') name if that process runs, has that start
    time (when one is named) and has an argument that is the directory HOME or a path inside it; else None."""
    try:
        pid = int(words[0])
    except (ValueError, IndexError):
        return None
    start = proc_start(pid) if pid > 0 else None
    if start is None or (len(words) > 1 and words[1] != "start=" + start):
        return None
    try:
        with open("/proc/%d/cmdline" % pid, "rb") as f:
            args = f.read().split(b"\0")[1:]
        cwd = os.readlink("/proc/%d/cwd" % pid)
    except OSError:
        return None
    for a in args:
        a = a.decode("utf-8", "replace")
        if a and not a.startswith("-"):
            full = os.path.realpath(os.path.join(cwd, a))
            if full == home or full.startswith(home + os.sep):
                return pid
    return None

def pid_running(path):
    """The process id a pid file names if THAT process runs, else None. It is that process when
    (1) a process with the number exists and is no zombie, (2) the file names no start time or the
    process has that start time ('NUMBER start=TICKS', written by write_pid; the server's own nats.pid and
    the files of older versions hold the number alone), and (3) one of the arguments of the process
    is the directory of the pid file or a path inside it (every program of the skills is started with
    its own directory: --dir, --state-dir, the server with -c DIR/nats-server.conf)."""
    try:
        with open(path) as f:
            words = f.read().split()
    except (OSError, ValueError):        # (ValueError: a file that holds bytes outside UTF-8 names nobody)
        return None
    return _own(words, os.path.realpath(os.path.dirname(os.path.abspath(path))))

# One install, one process. A pid file is written late (after the connection is up), so two starts at the same
# moment both find "not running". The guard is therefore held by the PROCESS itself and not by a script:
# dispatcher, master service, client and the lab namespace holder take an exclusive lock that is NOT waited for
# (flock on NAME.lock beside their NAME.pid, kept open for the life of the process) before they read their
# state or connect. A second one ends at once with "REFUSED: a ... of this install runs already", exit code 5.
# The lock dies with the process (also after kill -9 or a host reboot): there is never a lock file to remove,
# and no script ever removes one (a lock file that is there and not held means nothing).
RUNS_ALREADY = 5                     # exit code of a program that is refused because its install has one already
_HELD = {}                           # lock file -> the open file of the lock this process holds

def lock_path(pidfile):
    """service.pid -> service.lock (the lock file that belongs to a pid file)."""
    return os.path.splitext(pidfile)[0] + ".lock"

def lock_holder(pidfile):
    """Is the single-instance lock of this pid file held right now? Returns (held, pid, start_id): pid is the
    holder as the lock file names it, checked like a pid file (number, start time, directory argument), None
    when it cannot be told; start_id is the word the start script gave the holder ('-' when none). Asked
    without waiting and without taking the lock away from anybody (a shared lock, dropped at once)."""
    try:
        fd = os.open(lock_path(pidfile), os.O_RDONLY)
    except OSError:
        return False, None, "-"
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except OSError:
            words = os.read(fd, 200).decode("utf-8", "replace").split()
            pid = _own(words[:2], os.path.realpath(os.path.dirname(os.path.abspath(pidfile))))
            sid = words[2][3:] if pid and len(words) > 2 and words[2].startswith("id=") else "-"
            return True, pid, sid
        return False, None, "-"
    finally:
        os.close(fd)

def single_instance(pidfile, what, stale=()):
    """Call FIRST in a program that may run once per install (before it reads its state or connects). Takes the
    lock of PIDFILE without waiting and keeps it until the process ends. When another process holds it, or the
    pid file names a running process of this install that is not this one (a program of an older version, which
    takes no lock), the process ends: 'REFUSED: a WHAT of this install runs already ...', exit code 5, and
    nothing was touched. Otherwise this process is the one: it removes the pid file and the STALE files a run
    before it left behind (only the holder may, so a start script never removes the file of a running one) and
    writes 'NUMBER start=TICKS id=START_ID' into the lock file (QNX_START_ID: set by ./run.sh start, so the
    script can tell its own process from one that another start made at the same moment)."""
    lockf, f = lock_path(pidfile), None
    for _ in range(5):               # a status or check that asks for the lock holds it for an instant: ask again
        try:
            fd = os.open(lockf, os.O_RDWR | os.O_CREAT, 0o600)
        except OSError as e:
            die("the lock file %s cannot be opened (%s); nothing was started" % (lockf, type(e).__name__))
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            if os.fstat(fd).st_ino == os.stat(lockf).st_ino:      # still the file of that name (not removed meanwhile)
                f = fd
                break
        except OSError:
            pass
        os.close(fd)
        time.sleep(0.04)
    if f is None:
        pid = lock_holder(pidfile)[1]
        die("a %s of this install runs already (%sit holds the lock %s); nothing was started. One install, one %s: "
            "./run.sh status, ./run.sh stop" % (what, "pid %d, " % pid if pid else "", lockf, what), RUNS_ALREADY)
    other = pid_running(pidfile)
    if other and other != os.getpid():
        os.close(f)
        die("a %s of this install runs already (pid %d, named by %s; it holds no lock: started by an older version "
            "of the skill, or the lock file was removed under it); nothing was started. Stop it first: ./run.sh stop"
            % (what, other, pidfile), RUNS_ALREADY)
    for p in (pidfile,) + tuple(stale):
        try:
            os.remove(p)
        except FileNotFoundError:
            pass
    os.ftruncate(f, 0)
    os.write(f, ("%d start=%s id=%s\n" % (os.getpid(), proc_start(os.getpid()),
                                          os.environ.get("QNX_START_ID") or "-")).encode())
    _HELD[lockf] = f

def append_line(path, obj, mode=0o600):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, mode)
    with os.fdopen(fd, "a") as f:
        fcntl.flock(f, fcntl.LOCK_EX)
        f.write(json.dumps(obj, sort_keys=True) + "\n")

class Locked:
    """with Locked(path): exclusive lock on path + '.lock' (tools of one role share files)."""
    def __init__(self, path):
        self.p = path + ".lock"
    def __enter__(self):
        # (1.3.0) the lock file is the tool user's alone (0600), also one an older version left 0644 or 0666
        self.f = os.fdopen(os.open(self.p, os.O_WRONLY | os.O_CREAT, 0o600), "w")
        try:
            os.fchmod(self.f.fileno(), 0o600)
        except OSError:
            pass
        # (validator run 22) a wait for the lock is never silent: after LOCK_TELL seconds one line on stderr names the
        # lock file and the process that holds it (a tool stopped with Ctrl-Z holds its lock until it goes on)
        try:
            fcntl.flock(self.f, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            pass
        except BaseException:                            # (validator run 26) an interrupt or ENOLCK here: the file is
            self.f.close()                               # closed, so a lock just taken is let go with it
            raise
        else:
            return self
        # (validator run 23) the wait itself is the kernel's own (a blocking flock, its fair queue); a timer only says it
        # (validator run 24) the timer and the end of the wait share one gate: the line is said before the lock is
        # taken or not at all, and never names this process
        t0, gate, told, taken = time.time(), threading.Lock(), [], []
        def tell():
            with gate:
                if taken:
                    return
                told.append(True)
                who = flock_pid(self.p)
                who = "" if who == str(os.getpid()) else who
                sys.stderr.write("waiting for %s: another tool of this role holds it%s; a tool stopped with Ctrl-Z holds "
                                 "it until it goes on (fg) or ends\n" % (self.p, " (process %s)" % who if who else ""))
                sys.stderr.flush()
        timer = threading.Timer(LOCK_TELL, tell)
        timer.daemon = True
        timer.start()
        try:
            fcntl.flock(self.f, fcntl.LOCK_EX)
        except BaseException:
            self.f.close()
            timer.cancel()
            with gate:
                taken.append(True)
            raise
        try:                                             # (validator run 25) an interrupt from here on lets go of the
            timer.cancel()                               # lock just taken: it never stays held by a tool that gave up
            with gate:
                taken.append(True)
            if told:
                sys.stderr.write("%s taken after %.0f s\n" % (self.p, time.time() - t0))
                sys.stderr.flush()
        except BaseException:
            try:
                fcntl.flock(self.f, fcntl.LOCK_UN)
            finally:                                     # (validator run 26) closed even if a second interrupt lands
                self.f.close()
            raise
        return self
    def __exit__(self, *a):
        try:
            fcntl.flock(self.f, fcntl.LOCK_UN)
        finally:
            self.f.close()


LOCK_TELL = 5.0      # (validator run 22) seconds a tool waits for a lock before it says so


def flock_pid(path):
    """(validator run 22) The process id that holds the flock of path (from /proc/locks), or "" if none is seen."""
    try:
        st = os.stat(path)
        dev = "%02x:%02x:%d" % (os.major(st.st_dev), os.minor(st.st_dev), st.st_ino)
        for line in open("/proc/locks"):
            f = line.split()
            if len(f) > 5 and f[1] == "FLOCK" and f[5] == dev and "->" not in line:
                return f[4]
    except OSError:
        pass
    return ""


# ---------- keys (NATS NKeys, user type) ----------
def _nk():
    import nkeys
    return nkeys

def _b32d(s):
    return base64.b32decode(s + "=" * (-len(s) % 8))

def pub_raw(pub):
    """Raw 32 bytes of a user PUBLIC key; Refused if it is not one (a seed is refused)."""
    nk = _nk()
    if not isinstance(pub, str) or len(pub) != 56 or not pub.startswith("U"):
        raise Refused("bad_public_key", "not a user public key (56 chars, starts with U)")
    try:
        raw = _b32d(pub)
    except Exception:
        raise Refused("bad_public_key", "not base32")
    if len(raw) != 35 or raw[0] != nk.PREFIX_BYTE_USER or \
            nk.crc16(raw[:-2]) != int.from_bytes(raw[-2:], "little"):
        raise Refused("bad_public_key", "prefix or checksum")
    return raw[1:33]

def valid_pub(pub):
    try:
        pub_raw(pub)
        return True
    except Refused:
        return False

def cid_of(pub):
    """cid = first 12 characters of the base32 sha256 of the user public key (plan 11.4)."""
    pub_raw(pub)
    return base64.b32encode(hashlib.sha256(pub.encode()).digest()).decode()[:12]

def verify_sig(pub, msg, sig):
    from nacl.signing import VerifyKey
    try:
        VerifyKey(pub_raw(pub)).verify(msg, b64d(sig))
        return True
    except Exception:
        return False

def new_seed():
    """Make a new user key pair. Returns (seed_str, public_key). The caller stores the seed
    in a mode-600 file at once and never prints it."""
    from nacl.signing import SigningKey
    nk = _nk()
    seed = nk.encode_seed(bytes(SigningKey.generate()), nk.PREFIX_BYTE_USER).decode()
    return seed, Key(seed).pub

def read_secret_file(path):
    st = os.stat(path)
    if stat.S_IMODE(st.st_mode) & 0o077:
        raise Refused("key_file_mode", "%s must be mode 600" % path)
    with open(path) as f:
        return f.read().strip()

def write_secret_file(path, text):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w") as f:
        f.write(text + "\n")

class Key:
    """A signing key held in memory. repr() never shows the seed."""
    def __init__(self, seed):
        nk = _nk()
        if not seed.startswith("SU"):
            raise Refused("bad_seed", "not a user seed")
        self._seed = seed
        self._kp = nk.from_seed(bytearray(seed.encode()))
        self.pub = self._kp.public_key.decode()
        self.cid = cid_of(self.pub)
    @classmethod
    def from_file(cls, path):
        return cls(read_secret_file(path))
    def sign(self, msg):
        return b64e(self._kp.sign(msg))
    def seed_for_connect(self):
        return self._seed
    def __repr__(self):
        return "<Key %s>" % self.pub


# ---------- sequence numbers and replay guard ----------
class SeqStore:
    """Growing sequence numbers for one signer, kept in a file so that a restart keeps growing."""
    def __init__(self, path=None):
        self.path, self.last = path, 0
    def next(self):
        if not self.path:
            self.last = max(self.last + 1, int(time.time() * 1e6))
            return self.last
        with Locked(self.path):
            last = (read_json(self.path) or {}).get("last", 0)
            n = max(last + 1, int(time.time() * 1e6))
            write_json(self.path, {"last": n})
            return n

SEQ_ONLY = ("ack",)       # kinds sent very often (one per event): a reused envelope is refused by its sequence
                          # number (replay_seq); its nonce is not kept, so the store does not grow with them

class ReplayGuard:
    """Refuses a nonce seen before and a sequence number that does not grow.
    state = {signer: {"seq": {kind: last}, "nonces": {nonce: expires_at}}}; the owner saves it."""
    def __init__(self, state=None):
        self.state = state if state is not None else {}
    def check(self, signer, kind, seq, nonce, expires_at, check_seq=True, t=None):
        t = t or now()
        s = self.state.setdefault(signer, {"seq": {}, "nonces": {}})
        for n in [n for n, e in s["nonces"].items() if e < t - MAX_SKEW]:
            del s["nonces"][n]
        if nonce in s["nonces"]:
            raise Refused("replay_nonce", "this envelope was seen before")
        if check_seq and seq <= s["seq"].get(kind, 0):
            raise Refused("replay_seq", "sequence number does not grow")
        if check_seq and kind in SEQ_ONLY:
            s["seq"][kind] = seq                # the growing number alone stops a reuse; no note per message
            return
        s["nonces"][nonce] = expires_at
        if check_seq:
            s["seq"][kind] = seq


# ---------- the signed envelope (plan 11.4, 18.7) ----------
ENV_FIELDS = ("schema", "kind", "cid", "task_id", "seq", "nonce", "issued_at", "expires_at",
              "payload_sha256", "data")

def seal(key, kind, data, seq, cid=None, task_id="", ttl=DEFAULT_TTL, expires_at=None, t=None):
    """Build a NEW signed envelope. Every call makes a new nonce, sequence number and time,
    so a repeated message (the 60 s announce for example) is never a reused envelope."""
    t = t or now()
    env = {"schema": SCHEMA, "kind": kind, "cid": cid if cid is not None else key.cid,
           "task_id": task_id, "seq": seq.next(), "nonce": secrets.token_hex(12),
           "issued_at": t, "expires_at": expires_at or t + ttl,
           "payload_sha256": sha256hex(canon(data)), "data": data}
    env["sig"] = key.sign(canon(env))
    return env

def open_env(env, pub, kind=None, guard=None, signer=None, cid=None, check_seq=True, t=None):
    """Check an envelope against the signer's PUBLIC key; returns its data or raises Refused.
    Order: shape, signature, kind, cid, payload hash, clock, expiry, replay."""
    t = t or now()
    if not isinstance(env, dict) or set(env) != set(ENV_FIELDS) | {"sig"} or env.get("schema") != SCHEMA:
        raise Refused("bad_schema")
    for k in ("seq", "issued_at", "expires_at"):
        if not isinstance(env[k], int) or isinstance(env[k], bool):
            raise Refused("bad_schema", k)
    for k in ("kind", "cid", "task_id", "nonce", "payload_sha256", "sig"):
        if not isinstance(env[k], str) or len(env[k]) > 200:
            raise Refused("bad_schema", k)
    body = {k: env[k] for k in ENV_FIELDS}
    if not verify_sig(pub, canon(body), env["sig"]):
        raise Refused("bad_signature")
    if kind is not None and env["kind"] != kind:
        raise Refused("bad_kind", env["kind"])
    if cid is not None and env["cid"] != cid:
        raise Refused("bad_cid")
    if sha256hex(canon(env["data"])) != env["payload_sha256"]:
        raise Refused("bad_payload_hash")
    if env["issued_at"] > t + MAX_SKEW:
        raise Refused("clock_skew")
    if t > env["expires_at"]:
        raise Refused("expired")
    if guard is not None:
        guard.check(signer or env["cid"], env["kind"], env["seq"], env["nonce"], env["expires_at"],
                    check_seq=check_seq, t=t)
    return env["data"]

def result_expiry(task_expires_at=0, t=None):
    """expires_at of a client's result or status envelope: never before its task ends, and at least
    RESULT_TTL from now, so that a master that was away longer than a short message lives still takes it."""
    return max(int(task_expires_at or 0), (t or now()) + RESULT_TTL)

def loads(b):
    try:
        o = json.loads(b)
    except Exception:
        raise Refused("bad_json")
    return o


# ---------- coded fields (plan 14 U6: no free text from a client) ----------
def check_tags(tags, vocab=None, what="capabilities"):
    if not isinstance(tags, list) or len(tags) > 32 or len(set(tags)) != len(tags):
        raise Refused("bad_" + what)
    for x in tags:
        if not isinstance(x, str) or not TAG_RE.match(x) or (vocab is not None and x not in vocab):
            raise Refused("bad_" + what, str(x)[:40])
    return tags

def check_coded(o, depth=0):
    """Only dict/list/int/bool and short code strings; anything like prose is refused."""
    if depth > 4:
        raise Refused("not_coded", "too deep")
    if isinstance(o, bool) or isinstance(o, int):
        return
    if isinstance(o, str):
        if not CODE_RE.match(o):
            raise Refused("not_coded", "free text is not allowed")
        if denied_text(o.encode()):                         # a short code shaped like a key or a token
            raise Refused("not_coded", "looks like a secret")
        return
    if isinstance(o, list):
        if len(o) > 500:
            raise Refused("not_coded", "list too long")
        for x in o:
            check_coded(x, depth + 1)
        return
    if isinstance(o, dict):
        for k, v in o.items():
            if not isinstance(k, str) or not CODE_RE.match(k):
                raise Refused("not_coded", "key")
            if denied_text(k.encode()):                     # a key shaped like a key or a token
                raise Refused("not_coded", "looks like a secret")
            check_coded(v, depth + 1)
        return
    raise Refused("not_coded", type(o).__name__)

ANSWER_ONE = ("content-type", "location")    # headers of an application's answer passed back once each
SET_COOKIE_MAX, ANSWER_VALUE_MAX = 20, 4096

def answer_value_ok(v):
    """A header value of an answer that may be written into an HTTP answer: text of 1..ANSWER_VALUE_MAX printable
    ASCII characters, space and tab allowed, no CR, LF, NUL or other control character, nothing outside ASCII."""
    return isinstance(v, str) and 0 < len(v) <= ANSWER_VALUE_MAX and all(c == "\t" or 0x20 <= ord(c) <= 0x7e for c in v)

def answer_headers(h):
    """The headers of an application's answer that a session passes back to the client, from a mapping
    {name: value or list of values} (names in any case): content-type and location, one value each, and set-cookie,
    a LIST of every value in order, at most SET_COOKIE_MAX. A value that fails answer_value_ok is dropped (never
    an error); any other header name is dropped. Used by the session instance (master) and by the client's bridge."""
    low = {}
    for k, v in (h.items() if isinstance(h, dict) else ()):
        if isinstance(k, str):
            low.setdefault(k.lower(), []).extend(v if isinstance(v, list) else [v])
    out = {}
    for k in ANSWER_ONE:
        vals = [v for v in low.get(k, []) if answer_value_ok(v)]
        if vals:
            out[k] = vals[0]
    cookies = [v for v in low.get("set-cookie", []) if answer_value_ok(v)][:SET_COOKIE_MAX]
    if cookies:
        out["set-cookie"] = cookies
    return out

OUTCOMES =("pass", "fail", "blocked", "error")

def result_hash(outcome, steps, findings, fix_repo=None, note=None):
    """(apps 1.2.0) A fixer's fix repo name and note are covered too, when there: two later results that name a
    different repo or note have different hashes. A result without them keeps the hash of 1.1.0."""
    d = {"outcome": outcome, "steps": steps, "findings": findings}
    if fix_repo:
        d["fix_repo"] = fix_repo
    if note:
        d["note"] = note
    return sha256hex(canon(d))

def core_hash(r):
    """The hash of what is compared between two results of the same task (outcome, steps, findings): a gold
    answer or a quorum pair; the fixer's repo name and note are not compared."""
    return result_hash(r["outcome"], r["steps"], r["findings"])

# ---------- what a fixer (a human or an agent behind a client) adds: the NAME of its fix repo, one short line ----------
# (apps 1.2.0) Only a name and one line of text travel, never code. A fixer TYPES a fix repo as NAME, OWNER/NAME or
# https://HOST/OWNER/NAME (qualify_fix_repo); it TRAVELS only as https://HOST/OWNER/NAME (apps 1.2.1: every receiver
# requires that form, check_fix_repo): no user, password, token, port or query can be written in it. A note is ONE line
# of at most NOTE_MAX printable characters, with no URL that carries a user or a password and nothing shaped like a
# key or a token. Both ride in a result (fix_repo, note) and in a status of the state "progress" (note).
FIX_REPO_RE = re.compile(r"^https://[A-Za-z0-9][A-Za-z0-9.-]{0,99}/[A-Za-z0-9][A-Za-z0-9._-]{0,99}/"
                         r"[A-Za-z0-9][A-Za-z0-9._-]{0,99}$")   # the travelling form: HOST and OWNER always named (G6, N1)
FIX_HOST_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9.-]{0,99}$")

def qualify_fix_repo(s, owner=None, host=None):
    """(apps 1.2.0) What a fixer typed -> the form that travels: https://HOST/OWNER/NAME. A bare NAME takes the
    OWNER given (--owner, QNX_FIX_OWNER); OWNER/NAME takes HOST (QNX_FIX_HOST, default github.com)."""
    if not isinstance(s, str) or not s:
        raise Refused("bad_fix_repo")
    if "/" not in s:
        if not owner:
            raise Refused("bad_fix_repo", "name the owner: --repo OWNER/NAME, or --owner OWNER, or QNX_FIX_OWNER")
        s = "%s/%s" % (owner, s)
    if not s.startswith("https://"):
        host = host or "github.com"
        if not FIX_HOST_RE.fullmatch(host):
            raise Refused("bad_fix_repo", "host")
        s = "https://%s/%s" % (host, s)
    return check_fix_repo(s)
NOTE_MAX = 300
FIX_FIELDS = ("fix_repo", "note")

def check_fix_repo(s):
    """(apps 1.2.1) The travelling form only: https://HOST/OWNER/NAME. A bare NAME or OWNER/NAME is refused by every
    receiver (broker, master); the sender qualifies what its fixer typed first (qualify_fix_repo)."""
    if not isinstance(s, str) or not FIX_REPO_RE.fullmatch(s) or denied_text(s.encode()):
        raise Refused("bad_fix_repo")
    return s

def travel_fix_repo(s, owner=None, host=None):
    """(apps 1.2.1, GAP-1) A fix repo name KEPT by a client (state.json) -> the form that may travel, or None.
    A value kept before G6 (a bare NAME, or OWNER/NAME) is qualified as a fixer's input would be (the owner and host
    the client knows now); one that still does not pass is left out, so one bad kept field never makes the broker
    refuse a whole status. Never raises."""
    if not s:
        return None
    try:
        return qualify_fix_repo(s, owner or None, host or None)
    except Refused:
        return None

def check_note(s):
    if not isinstance(s, str) or not 1 <= len(s) <= NOTE_MAX or not s.isprintable() or \
            re.search(r"://[^/\s]*@", s) or denied_text(s.encode()):
        raise Refused("bad_note")
    return s

def check_fix_fields(d):
    """The fixer's fields of a result or a status, when there: fix_repo (check_fix_repo), note (check_note)."""
    if "fix_repo" in d:
        check_fix_repo(d["fix_repo"])
    if "note" in d:
        check_note(d["note"])
    return d

def check_status(d):
    """A client's status: short codes only (check_coded), and the fixer's note / fix_repo by their own rules."""
    if not isinstance(d, dict):
        raise Refused("bad_status")
    check_coded({k: v for k, v in d.items() if k not in FIX_FIELDS})
    return check_fix_fields(d)

def make_result(task_id, task_hash, outcome, steps=None, findings=None, repo=None, fix_repo=None, note=None):
    steps, findings = steps or [], findings or []
    r = {"task_id": task_id, "task_hash": task_hash, "outcome": outcome, "steps": steps,
         "findings": findings, "result_hash": result_hash(outcome, steps, findings, fix_repo, note)}
    if repo:                        # the NAME of the client's temp repo with its work (a task with code), never the work
        r["repo"] = repo
    if fix_repo:                    # the NAME of the fixer's own (public) fix repo, never the fix
        r["fix_repo"] = fix_repo
    if note:
        r["note"] = note
    check_result(r)
    return r

def check_result(r):
    """Result {task_id, task_hash, outcome, steps[{n,r}], findings[{code,step,sev}], result_hash}
    and, for a task with code only, repo {url, ref, head} (check_result_repo); a fixer's result may also name its
    fix repo (fix_repo) and carry one short line (note): check_fix_fields."""
    if not isinstance(r, dict) or set(r) - {"repo", "fix_repo", "note"} != {"task_id", "task_hash", "outcome", "steps",
                                                                            "findings", "result_hash"}:
        raise Refused("bad_result", "fields")
    check_coded({k: v for k, v in r.items() if k not in ("repo",) + FIX_FIELDS})
    if "repo" in r:
        check_result_repo(r["repo"])
    check_fix_fields(r)
    if r["outcome"] not in OUTCOMES or not ID_RE.match(str(r["task_id"])) or \
            not HEX64_RE.match(str(r["task_hash"])):
        raise Refused("bad_result", "outcome, task_id or task_hash")
    if not isinstance(r["steps"], list) or not isinstance(r["findings"], list):
        raise Refused("bad_result", "steps or findings")
    for s in r["steps"]:
        if not isinstance(s, dict) or set(s) != {"n", "r"} or not isinstance(s["n"], int):
            raise Refused("bad_result", "step")
    for f in r["findings"]:
        if not isinstance(f, dict) or not set(f) <= {"code", "step", "sev"} or "code" not in f:
            raise Refused("bad_result", "finding")
    if r["result_hash"] != result_hash(r["outcome"], r["steps"], r["findings"], r.get("fix_repo"), r.get("note")):
        raise Refused("bad_result", "result_hash")
    return r


# ---------- tasks ----------
def task_hash(name, description, needs, files, image_sha256="", repo=None, files_repo=None):
    d = {"name": name, "description": description, "needs": sorted(needs),
         "files": sorted([[f["name"], f["sha256"], f["bytes"]] for f in files]), "image": image_sha256}
    if repo:                        # a task with code: its temp repo (name, branch, commit) is part of what the task is
        d["repo"] = [repo["url"], repo["ref"], repo["base"]]
    if files_repo:                  # (1.3.0) the files repo (name, branch, and every file's name, sha256 and size)
        d["files_repo"] = [files_repo["url"], files_repo["ref"],
                           sorted([[f["name"], f["sha256"], f["bytes"]] for f in files_repo["files"]])]
    return sha256hex(canon(d))

def check_files_repo(fr):
    """(apps 1.3.0) Task: files_repo {url, ref, files[{name, sha256, bytes}]}: the temp git repo with the task files
    larger than INLINE_MAX (the files at the top of the branch `ref`). The URL by the rules of a repo name
    (check_repo_url: a plain git URL, no password, token or query); every name by NAME_RE with a task text extension
    (TASK_FILE_EXT); sizes 1..FILE_MAX; 1 to TASK_FILES_MAX files, no name twice."""
    if not isinstance(fr, dict) or set(fr) != {"url", "ref", "files"} or not _ref_ok(fr["ref"]) or \
            not isinstance(fr["files"], list) or not 1 <= len(fr["files"]) <= TASK_FILES_MAX:
        raise Refused("bad_files_repo")
    check_repo_url(fr["url"])
    if denied_text(fr["url"].encode()):
        raise Refused("bad_files_repo", "url")
    seen = set()
    for f in fr["files"]:
        if not isinstance(f, dict) or set(f) != {"name", "sha256", "bytes"} or not isinstance(f["name"], str) or \
                not NAME_RE.match(f["name"]) or not f["name"].endswith(TASK_FILE_EXT) or \
                not HEX64_RE.match(str(f["sha256"])) or not isinstance(f["bytes"], int) or isinstance(f["bytes"], bool) or \
                not 0 < f["bytes"] <= FILE_MAX or f["name"] in seen:
            raise Refused("bad_files_repo", "file entry")
        seen.add(f["name"])
    return fr

def check_task(d):
    """Task {task_id, task_hash, name, description, needs[], files[{name,sha256,bytes}], expires_at}
    and, for a task with code only, repo {url, ref, base, bytes} (check_repo_ref); (1.3.0) for a task with a file
    larger than INLINE_MAX, files_repo {url, ref, files[]} (check_files_repo). An inline file (files) is at most
    INLINE_MAX bytes; no name is both inline and in the files repo; at most TASK_FILES_MAX files in all."""
    if not isinstance(d, dict) or set(d) - {"repo", "files_repo"} != {"task_id", "task_hash", "name", "description",
                                                                      "needs", "files", "expires_at"}:
        raise Refused("bad_task", "fields")
    if "repo" in d:
        check_repo_ref(d["repo"])
        if "repo" not in (d["needs"] if isinstance(d["needs"], list) else []):
            raise Refused("bad_task", "a task with a temp repo needs the tag repo")
    if "files_repo" in d:
        check_files_repo(d["files_repo"])
        if "repo" not in (d["needs"] if isinstance(d["needs"], list) else []):
            raise Refused("bad_task", "a task with a files repo needs the tag repo")
    if not ID_RE.match(str(d["task_id"])) or not HEX64_RE.match(str(d["task_hash"])) or \
            not isinstance(d["name"], str) or not NAME_RE.match(d["name"]) or \
            not isinstance(d["description"], str) or len(d["description"]) > 2000 or \
            not isinstance(d["expires_at"], int):
        raise Refused("bad_task", "id, hash, name, description or expires_at")
    check_tags(d["needs"], what="needs")
    if not isinstance(d["files"], list) or len(d["files"]) > 64:
        raise Refused("bad_task", "files")
    seen = set()
    for f in d["files"]:
        if not isinstance(f, dict) or set(f) != {"name", "sha256", "bytes"} or \
                not isinstance(f["name"], str) or not NAME_RE.match(f["name"]) or \
                not HEX64_RE.match(str(f["sha256"])) or not isinstance(f["bytes"], int) or isinstance(f["bytes"], bool) or \
                f["bytes"] < 0 or f["name"] in seen:
            raise Refused("bad_task", "file entry")
        if f["bytes"] > INLINE_MAX:                         # (1.3.0) a larger file goes by the files repo
            raise Refused("bad_task", "inline file %s is larger than %d bytes: it goes by a files repo" % (f["name"], INLINE_MAX))
        seen.add(f["name"])
    if "files_repo" in d:
        names = [f["name"] for f in d["files_repo"]["files"]]
        if seen & set(names):
            raise Refused("bad_task", "a file is both inline and in the files repo")
        if len(seen) + len(names) > TASK_FILES_MAX:
            raise Refused("bad_task", "more than %d files" % TASK_FILES_MAX)
    return d

def chunks_of(path):
    """The one chunk of an inline task file: (0, 1, bytes). (1.3.0) A file larger than INLINE_MAX never travels
    inline: Refused too_large (it goes by a files repo)."""
    size = os.path.getsize(path)
    if size > INLINE_MAX:
        raise Refused("too_large", "%s: %d bytes; a file larger than %d bytes goes by a files repo"
                      % (os.path.basename(path), size, INLINE_MAX))
    with open(path, "rb") as f:
        b = f.read(INLINE_MAX + 1)
    if len(b) > INLINE_MAX:
        raise Refused("too_large", os.path.basename(path))
    yield 0, 1, b

def check_chunk(c):
    """A file chunk {task_id, name, i, n, b64}. (1.3.0) An inline file is exactly ONE chunk (i 0, n 1) of at most
    INLINE_MAX bytes (b64 text of at most CHUNK_B64_MAX characters)."""
    if not isinstance(c, dict) or set(c) != {"task_id", "name", "i", "n", "b64"} or \
            not ID_RE.match(str(c["task_id"])) or not isinstance(c["name"], str) or \
            not NAME_RE.match(c["name"]) or not isinstance(c["i"], int) or not isinstance(c["n"], int) \
            or isinstance(c["i"], bool) or isinstance(c["n"], bool) or c["i"] != 0 or c["n"] != 1 \
            or not isinstance(c["b64"], str) or len(c["b64"]) > CHUNK_B64_MAX:
        raise Refused("bad_chunk")
    return c

_CX = getattr(os, "O_CLOEXEC", 0)

def _task_dir(root, tid, make=False):
    """(validator run 26) The folder root/<task_id>, opened (fd) without following a link: Refused bad_spool when it
    is a link or not a folder; FileNotFoundError when it is not there (and make is not set)."""
    d = os.path.join(root, tid)
    if make:
        try:
            os.makedirs(d, mode=0o700, exist_ok=True)
        except FileExistsError:                          # a plain file there: refused just below
            pass
    try:
        return os.open(d, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | _CX)
    except FileNotFoundError:
        raise
    except OSError:
        raise Refused("bad_spool", tid)

def _plain(dfd, name, flags, mode=0o666, write=False):
    """(validator run 26) A file in the folder dfd, never through a link and never a pipe or a device: the open fd.
    (validator run 27) To write (write=True, opened without O_TRUNC): a file with another hard link is refused
    bad_spool before anything is changed, then it is emptied; the fd is closed on every refusal."""
    try:
        fd = os.open(name, flags | os.O_NOFOLLOW | os.O_NONBLOCK | _CX, mode, dir_fd=dfd)
    except FileNotFoundError:
        raise
    except OSError as e:
        if e.errno in (errno.ELOOP, errno.EISDIR, errno.ENXIO, errno.ENOTDIR):
            raise Refused("bad_spool", name)
        raise
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode) or (write and st.st_nlink != 1):
            raise Refused("bad_spool", name)
        if write:
            os.ftruncate(fd, 0)
    except BaseException:
        os.close(fd)
        raise
    return fd

def store_chunk(root, c):
    """Write one chunk under root/<task_id>/<name>.part<i>; join when the last one is there. (validator run 26) The
    folder and its files are never written through a link: Refused bad_spool."""
    dfd = _task_dir(root, c["task_id"], make=True)
    try:
        def put(name, b):
            with os.fdopen(_plain(dfd, name, os.O_WRONLY | os.O_CREAT, write=True), "wb") as f:
                f.write(b)
        def there(name):
            try:
                return stat.S_ISREG(os.stat(name, dir_fd=dfd, follow_symlinks=False).st_mode)
            except FileNotFoundError:
                return False
        put("%s.part%d" % (c["name"], c["i"]), b64d(c["b64"]))
        parts = ["%s.part%d" % (c["name"], i) for i in range(c["n"])]
        if all(there(p) for p in parts):
            b = b""
            for p in parts:
                with os.fdopen(_plain(dfd, p, os.O_RDONLY), "rb") as f:
                    b += f.read()
            put(c["name"], b)
            for p in parts:
                os.remove(p, dir_fd=dfd)
    finally:
        os.close(dfd)

def check_files(root, task):
    """Every file of the manifest is present under root/<task_id> with its sha256 and size. (validator run 26) Read
    without following a link: a linked folder is Refused bad_spool, a linked or not plain file missing_file."""
    if not task["files"]:
        return
    try:
        dfd = _task_dir(root, task["task_id"])
    except FileNotFoundError:
        raise Refused("missing_file", task["files"][0]["name"])
    try:
        for f in task["files"]:
            try:
                fd = _plain(dfd, f["name"], os.O_RDONLY)
            except (FileNotFoundError, Refused):
                raise Refused("missing_file", f["name"])
            with os.fdopen(fd, "rb") as fh:
                b = fh.read()
            if len(b) != f["bytes"] or sha256hex(b) != f["sha256"]:
                raise Refused("bad_file_hash", f["name"])
    finally:
        os.close(dfd)


# ---------- the temporary git repo of a task with code ----------
# Through the broker go SMALL messages only: the task text (manifest) and the NAME of a temporary git
# repository, never code, never a bundle, never a key. The master makes a temp git repo of a rough slice and
# puts its name into the signed task: repo {url, ref, base, bytes}. The granted client clones it, works, makes
# ITS OWN temp repo with the result and names it in the signed result: repo {url, ref, head}. The master
# fetches that and reviews the difference. Nothing is sealed or encrypted: both temp repos are PUBLIC (anyone
# who has the name can read them), so the master scans a slice for secrets (deny list by name and by content)
# BEFORE it publishes it, and the client scans the runner's change the same way BEFORE it publishes its result
# repo (DENY, scan_change below). Each side makes its repo with its OWN git host credential, which stays on
# its node (a mode-600 FILE whose path its publish command is told; never printed, never in a message, never
# given to a runner). In the lab a
# local bare repository stands in for the git host. A repo name is a git URL of a plain kind only: an
# absolute path, file://, git://, https:// or ssh://. Never a transport that runs a command (ext::, fd::),
# never a password or token in the URL, never an option (a leading '-').
REPO_MAX = 512 * 1024 * 1024        # sanity bound of the size a task may name for its slice (bytes)
HEX40_RE = re.compile(r"^[0-9a-f]{40}$")
REPO_URL_RE = re.compile(r"^(?:/|file:///|git://[A-Za-z0-9][A-Za-z0-9.-]*(?::[0-9]{1,5})?/|"
                         r"https://[A-Za-z0-9][A-Za-z0-9.-]*(?::[0-9]{1,5})?/|"
                         r"ssh://(?:[A-Za-z0-9._-]+@)?[A-Za-z0-9][A-Za-z0-9.-]*(?::[0-9]{1,5})?/)[A-Za-z0-9._~+/-]+$")
REPO_REF_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._/-]{0,99}$")
GIT_PROTOCOLS = "file:git:https:ssh"

def check_repo_url(u):
    """A git URL of a plain kind (see above), at most 300 characters, no '..' and no '//' in its path."""
    if not isinstance(u, str) or len(u) > 300 or not REPO_URL_RE.match(u) or ".." in u or \
            "//" in u.split("://", 1)[-1] or "/-" in u:
        raise Refused("bad_repo_url", "a repo name is an absolute path or a file://, git://, https:// or ssh:// URL")
    return u

def _ref_ok(r):
    return isinstance(r, str) and bool(REPO_REF_RE.match(r)) and ".." not in r and not r.endswith(("/", ".lock", "."))

def check_repo_ref(b):
    """Task: repo {url, ref, base, bytes}: where the temp repo of the slice is, its branch, the commit the work
    starts from (the client checks out exactly this commit) and the size of the slice (information)."""
    if not isinstance(b, dict) or set(b) != {"url", "ref", "base", "bytes"} or not _ref_ok(b["ref"]) or \
            not HEX40_RE.match(str(b["base"])) or not isinstance(b["bytes"], int) or isinstance(b["bytes"], bool) or \
            not 0 < b["bytes"] <= REPO_MAX:
        raise Refused("bad_repo_ref")
    check_repo_url(b["url"])
    return b

def check_result_repo(p):
    """Result: repo {url, ref, head}: the client's own temp repo with its work, the branch and its commit."""
    if not isinstance(p, dict) or set(p) != {"url", "ref", "head"} or not _ref_ok(p["ref"]) or \
            not HEX40_RE.match(str(p["head"])):
        raise Refused("bad_result_repo")
    check_repo_url(p["url"])
    return p

def url_host(u):
    """The host of a git://, https:// or ssh:// URL or prefix, lower case; '' for a path or a bare 'https://'."""
    m = re.match(r"^(?:git|https|ssh)://(?:[^@/]*@)?([^:/@]+)", u or "")
    return m.group(1).lower().rstrip(".") if m else ""

def inner_host(host):
    """True for a host that is WRITTEN as an address inside: `localhost` (and *.localhost), a loopback, private,
    link-local, shared, reserved, multicast or unspecified IPv4 address in any spelling git and curl take
    (127.0.0.1, 127.1, 2130706433, 0x7f.0.0.1, 0177.0.0.1), and a name that ends in a number (no DNS name does).
    A DNS name is NOT resolved here: a name that points inside is not seen (narrow the allow list to your git
    host for that)."""
    import ipaddress, socket
    h = (host or "").lower().rstrip(".")
    if not h:
        return False
    if h == "localhost" or h.endswith(".localhost") or h in ("localhost.localdomain", "ip6-localhost", "ip6-loopback"):
        return True
    try:
        ip = ipaddress.IPv4Address(socket.inet_aton(h))
    except (OSError, ValueError):
        return bool(re.match(r"^(?:0x[0-9a-f]*|[0-9]+)$", h.rsplit(".", 1)[-1]))
    return not ip.is_global or ip.is_multicast

def url_allowed(url, prefixes, inner_named=False):
    """True when the URL begins with one of the allowed prefixes (a prefix ends at a '/' of the URL).
    inner_named=True (the master's fetch of a client's result repo): a URL whose host is written as an address
    inside (see inner_host) passes only by a prefix that names exactly this host (`https://10.0.0.5/`), never
    by a bare scheme prefix (`https://`)."""
    inner = inner_named and inner_host(url_host(url))
    for pre in prefixes or ():
        pre = pre.strip()
        if pre and (url == pre or url.startswith(pre.rstrip("/") + "/")):
            if inner and not url_host(pre):
                continue
            return True
    return False

def allow_list(text):
    return [x.strip() for x in (text or "").split(",") if x.strip()]

REPO_NAME_RE = re.compile(r"^[a-z0-9][a-z0-9-]{7,99}$")

def git_run(cwd, *args, check=True, name="qnx", timeout=600):
    """One git command for a temp repo (see git_env). Returns the finished process; a failure is a refusal
    `git_failed` with the last words of git."""
    import subprocess
    try:
        r = subprocess.run(["git", "-c", "core.hooksPath=/dev/null", "-c", "protocol.ext.allow=never",
                            "-c", "protocol.fd.allow=never", "-c", NO_REDIRECT] + list(args), cwd=cwd, env=git_env(name),
                           stdout=subprocess.PIPE, stderr=subprocess.PIPE, stdin=subprocess.DEVNULL, timeout=timeout)
    except FileNotFoundError:
        raise Refused("git_failed", "git is not installed on this node")
    except subprocess.TimeoutExpired:
        raise Refused("git_failed", "git %s did not end within %d s" % (args[0], timeout))
    if check and r.returncode != 0:
        raise Refused("git_failed", "git %s: %s" % (args[0], r.stderr.decode(errors="replace").strip()[-200:]))
    return r

def publish_repo(work, name, branch, root, url_base="", cmd=""):
    """Put HEAD of the work repository `work` as the branch `branch` into a NEW temp repo `name` and return the
    URL it is cloned from. The repo is PUBLIC: the caller has decided that its content may be read by anyone.
    Without a publish command (the lab stand-in for a git host): a local bare repository ROOT/NAME.git, URL
    URL_BASE/NAME.git (URL_BASE: default ROOT; for a `git daemon` that serves ROOT: git://host/).
    With a publish command (the node's OWN script for its git host): it is run as `CMD NAME BARE_REPO_PATH`
    after the local bare repository was made; it creates the public repo on the host with the node's own
    credential (a mode-600 FILE whose path the script is told; never the secret itself in a variable), pushes the branch and prints
    the clone URL as its LAST line. Its output is never shown or logged here (it is not ours to print); a URL
    that holds a password or a token is refused."""
    import shlex, shutil, subprocess
    if not REPO_NAME_RE.match(name or "") or not _ref_ok(branch):
        raise Refused("bad_repo_name")
    bare = os.path.join(os.path.abspath(root), name + ".git")
    if os.path.exists(bare):
        raise Refused("publish_failed", "a temp repo of this name is there already")
    os.makedirs(os.path.dirname(bare), exist_ok=True)
    try:
        git_run(None, "init", "-q", "--bare", bare)
        git_run(work, "push", "-q", bare, "HEAD:refs/heads/" + branch)
        git_run(bare, "symbolic-ref", "HEAD", "refs/heads/" + branch)
        open(os.path.join(bare, "git-daemon-export-ok"), "w").close()
        if cmd:
            try:
                r = subprocess.run(shlex.split(cmd) + [name, bare], stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                                   stdin=subprocess.DEVNULL, timeout=900)
            except (OSError, ValueError, subprocess.TimeoutExpired) as e:
                raise Refused("publish_failed", "the publish command could not be run to its end (%s)" % type(e).__name__)
            if r.returncode != 0:
                raise Refused("publish_failed", "the publish command ended with exit code %d (see its own log)" % r.returncode)
            lines = [x.strip() for x in r.stdout.decode(errors="replace").splitlines() if x.strip()]
            url = lines[-1] if lines else ""
            try:
                check_repo_url(url)
            except Refused:
                raise Refused("publish_failed", "the publish command did not print a plain git URL as its last line "
                                                "(a URL with a password or a token in it is refused; the line is not shown)")
        else:
            url = check_repo_url((url_base or os.path.abspath(root)).rstrip("/") + "/" + name + ".git")
    except BaseException:
        shutil.rmtree(bare, ignore_errors=True)
        raise
    return url, bare

def unpublish_repo(cmd, name, url):
    """(apps 1.3.0) Run the node's own script that removes a temp repo from its git host: CMD NAME URL (the master's
    files repo, a client's result repo). Its output is never shown or logged (it is not ours to print). Returns a
    short text: "removed", "not asked" (no command), or why not."""
    import shlex, subprocess
    if not cmd:
        return "not asked"
    try:
        r = subprocess.run(shlex.split(cmd) + [name, url], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                           stdin=subprocess.DEVNULL, timeout=300)
        return "removed" if r.returncode == 0 else "the unpublish command ended with exit code %d" % r.returncode
    except (OSError, ValueError, subprocess.TimeoutExpired) as e:
        return "the unpublish command could not be run (%s)" % type(e).__name__

SSH_BATCH = "ssh -o BatchMode=yes"      # ssh for git never asks (no password, no passphrase, no host key question)
NO_REDIRECT = "http.followRedirects=false"   # git option: a git host's answer never sends a fetch on to another address

def git_env(name="qnx"):
    """git for a temp repo: without the node's git configuration (no hooks path, no helpers, no aliases), no
    prompt (git's own and ssh's: BatchMode), plain transports only, a fixed author."""
    return dict(os.environ, GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull, GIT_TERMINAL_PROMPT="0",
                GIT_SSH_COMMAND=SSH_BATCH, GIT_ASKPASS="", SSH_ASKPASS="",
                GIT_ALLOW_PROTOCOL=GIT_PROTOCOLS, GIT_AUTHOR_NAME=name, GIT_AUTHOR_EMAIL=name + "@qnx.invalid",
                GIT_COMMITTER_NAME=name, GIT_COMMITTER_EMAIL=name + "@qnx.invalid")


# ---------- what never goes into a PUBLIC temp repo (the same rules on the master and on the client) ----------
# The master applies them to a slice BEFORE it publishes it and to a returned change at its review; the client
# applies them to the runner's change BEFORE it publishes its result repo. A net, not a proof.
# by NAME (the file name or the path inside the tree, case does not matter):
DENY = (".env", ".env.*", "*.env", "*.key", "*.pem", "*.p12", "*.pfx", "*.jks", "*.keystore", "*.seed", "*.nk",
        "*.creds", "*.ppk", "*.kdbx", "*.gpg", "*.asc", "id_rsa*", "id_dsa*", "id_ecdsa*", "id_ed25519*",
        ".git-credentials", ".gitconfig", ".netrc", ".npmrc", ".pypirc", ".htpasswd", ".pgpass", ".my.cnf",
        ".dockercfg", "*credential*", "*secret*", "*token*", "*password*", "*passwd*", "pw.sh", "AI_*",
        "*.sqlite", "*.sqlite3", "*.db", ".gitmodules", ".ssh/*", ".aws/*", ".gnupg/*", ".docker/config.json",
        "*service-account*.json", "*serviceaccount*.json")
# and by CONTENT (a text that looks like a key or a token):
DENY_TEXT = [re.compile(x) for x in (
    rb"-----BEGIN [A-Z0-9 ]*PRIVATE KEY", rb"\bS[UAOCNX][A-Z2-7]{54,56}\b", rb"\bgh[pousr]_[A-Za-z0-9]{30,}",
    rb"\bgithub_pat_[A-Za-z0-9_]{30,}", rb"\bsk-[A-Za-z0-9_-]{24,}", rb"\bAKIA[0-9A-Z]{16}\b",
    rb"\bxox[baprs]-[A-Za-z0-9-]{10,}", rb"\beyJ[A-Za-z0-9_-]{16,}\.eyJ[A-Za-z0-9_-]{16,}\.",
    rb"\bAIza[0-9A-Za-z_-]{35}\b", rb"\bglpat-[A-Za-z0-9_-]{20,}")]

def deny_rules_of(lines=()):
    """The built-in names plus the node's own lines: one pattern a line, '#' comment; a line '!PATH' lets exactly
    that path of a tree through a NAME rule (never through a content rule). Returns (patterns, allowed paths)."""
    pats, allow = [p.lower() for p in DENY], set()
    for ln in lines or ():
        ln = str(ln).strip()
        if not ln or ln.startswith("#"):
            continue
        if ln.startswith("!"):
            allow.add(ln[1:].strip().strip("/"))
        else:
            pats.append(ln.lower())
    return pats, allow

def deny_file_lines(path):
    """The lines of a node's own deny file (slice-deny.txt of a master, result-deny.txt of a client); none when
    the file is not there."""
    try:
        with open(path) as f:
            return f.read().splitlines()
    except FileNotFoundError:
        return []

def denied_name(rel, rules):
    pats, allow = rules
    if rel in allow:
        return ""
    low = rel.lower()
    parts = low.split("/")
    for p in pats:
        if any(fnmatch.fnmatchcase(x, p) for x in parts) or fnmatch.fnmatchcase(low, p) or \
                ("/" in p and fnmatch.fnmatchcase(low, "*/" + p)):
            return p
    return ""

def denied_text(data):
    for i, rx in enumerate(DENY_TEXT):
        if rx.search(data):
            return "content rule %d" % (i + 1)
    return ""

def scan_change(repo, base, head, rules, name="qnx"):
    """Every path that differs between the commits `base` and `head` of the repository `repo`, as it is in
    `head` (the committed bytes, not the work tree): a link, a git link (submodule), a path of the deny list,
    a text that looks like a key or a token. Returns the hits as a list of (path, why); an empty list = nothing
    found. A deleted path is not looked at (nothing of it is published). No content is ever returned."""
    import subprocess
    raw = git_run(repo, "diff", "--raw", "-z", "--no-abbrev", "--no-renames", base, head, name=name).stdout.split(b"\0")
    hits, blobs = [], []
    for i in range(0, len(raw) - 1, 2):
        f = raw[i].lstrip(b":").split(b" ")
        rel = raw[i + 1].decode(errors="replace")
        if len(f) < 5 or f[1] == b"000000":
            continue
        why = "a link" if f[1] == b"120000" else "a git link (submodule)" if f[1] == b"160000" else denied_name(rel, rules)
        if why:
            hits.append((rel, why))
        else:
            blobs.append((rel, f[3]))
    if blobs:
        p = subprocess.Popen(["git", "cat-file", "--batch"], cwd=repo, env=git_env(name), stdin=subprocess.PIPE,
                             stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
        try:
            for rel, sha in blobs:
                p.stdin.write(sha + b"\n")
                p.stdin.flush()
                head_line = p.stdout.readline().split()
                if len(head_line) != 3 or head_line[1] != b"blob":
                    raise Refused("git_failed", "the content of a changed path could not be read for the scan")
                data = p.stdout.read(int(head_line[2]) + 1)[:-1]
                why = denied_text(data)
                if why:
                    hits.append((rel, why))
        finally:
            p.kill()
            p.wait()
    return sorted(hits)


# ---------- subjects (plan 18.7) ----------
class S:
    KEYS_SET = "qnx.m.keys.set"
    TASK_PUT = "qnx.m.task.put"
    TASK_FILE = "qnx.m.task.file"
    TASK_WITHDRAW = "qnx.m.task.withdraw"
    PAUSE = "qnx.m.pause"
    NOTICE = "qnx.m.notice"
    ACK = "qnx.m.ack"
    EVT = "qnx.b.evt."
    @staticmethod
    def up(cid, what):
        return "qnx.c.%s.up.%s" % (cid, what)
    @staticmethod
    def down(cid, what):
        return "qnx.c.%s.down.%s" % (cid, what)
    @staticmethod
    def sess(cid, task_id):
        return "qnx.c.%s.sess.%s" % (cid, task_id)
    @staticmethod
    def inbox(who):
        return "_INBOX.%s" % who


# ---------- connection: TLS first, certificate authority pinned, key proof by NKey ----------
def tls_context(ca_file=None, ca_pem=None):
    if not ca_file and not ca_pem:
        raise Refused("no_ca", "a certificate authority to pin is required")
    ctx = ssl.create_default_context(cafile=ca_file, cadata=ca_pem)   # ONLY this authority
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    ctx.check_hostname = True
    return ctx

async def _quiet(e):
    pass

async def connect(url, key, inbox, ca_file=None, ca_pem=None, name="qnx", **kw):
    """Connect to the broker. Only tls:// is accepted; the TLS handshake comes first (the server's
    INFO line is read inside TLS); the authority is pinned; the key is proven by signing the
    server's challenge (the seed never leaves this process)."""
    import nats
    if not url.startswith("tls://"):
        raise Refused("tls_only", "the broker address must start with tls://")
    kw.setdefault("error_cb", _quiet)          # callers log coded lines themselves; nothing is printed
    kw.setdefault("connect_timeout", 5)
    kw.setdefault("max_reconnect_attempts", -1)
    kw.setdefault("reconnect_time_wait", 1)
    kw.setdefault("tls_handshake_first", True)  # plan 11.4: nothing is sent or read before the TLS handshake
    co = nats.connect(url, tls=tls_context(ca_file, ca_pem), name=name, nkeys_seed_str=key.seed_for_connect(),
                      inbox_prefix=inbox.encode(), **kw)
    if kw.get("allow_reconnect") is False:               # a one-shot connection never waits for a broker that is away
        import asyncio
        return await asyncio.wait_for(co, kw["connect_timeout"] * 2)
    return await co

async def request_json(nc, subject, obj, timeout=5):
    m = await nc.request(subject, canon(obj), timeout=timeout)
    return loads(m.data)

def check_msg_size(raw):
    """(apps 1.3.0) An encoded message (bytes) that a master or a client is about to send, or that the broker took:
    at most MSG_MAX bytes, else Refused too_large. Returns the bytes."""
    if not isinstance(raw, (bytes, bytearray)) or len(raw) > MSG_MAX:
        raise Refused("too_large", "%s bytes; a message is at most %d bytes (the size rule: a file larger than %d bytes "
                                   "goes by a files repo)" % (len(raw) if isinstance(raw, (bytes, bytearray)) else "?",
                                                              MSG_MAX, INLINE_MAX))
    return raw

def die(msg, rc=2):
    sys.stderr.write("REFUSED: %s\n" % msg)
    sys.exit(rc)

if __name__ == "__main__":
    # qnx_common.py pid FILE  : print the process id when the pid file names a running process of its own
    #   directory (pid_running), exit code 0; print nothing and exit code 1 otherwise.
    # qnx_common.py lock FILE : FILE is a pid file. When the single-instance lock that belongs to it (NAME.lock) is
    #   held: print 'PID START_ID' of the holder ('?' for a holder that cannot be named), exit code 0; print
    #   nothing and exit code 1 when nobody holds it. Both are used by scripts/common.sh.
    if len(sys.argv) == 3 and sys.argv[1] == "pid":
        _pid = pid_running(sys.argv[2])
        if _pid:
            print(_pid)
        sys.exit(0 if _pid else 1)
    if len(sys.argv) == 3 and sys.argv[1] == "lock":
        _held, _pid, _sid = lock_holder(sys.argv[2])
        if _held:
            print("%s %s" % (_pid or "?", _sid))
        sys.exit(0 if _held else 1)
    sys.stderr.write("usage: qnx_common.py pid FILE | lock FILE\n")
    sys.exit(2)
