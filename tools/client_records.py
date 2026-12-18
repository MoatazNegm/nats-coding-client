#!/usr/bin/env python3
"""client_records (coder client 1.6): the client supervisor's own records, keyed by slice ID (plan sections 7, 8, 10).

One SQLite file, <state dir>/records.sqlite (mode 600, WAL), on this node only: nothing of it travels. Every command
prints ONE line of JSON ({"ok": false, "code": ...} and exit code 2 when it is refused).

  seen --slice ID                        what this client knows of a slice before it takes it:
                                         {"status": new|failed|exhausted|barred|working, "next_step": k,
                                          "last_model": M|null, "last_effort": E|null}
  attempt --slice ID --round N --model M --effort E --step K      a coder (or validator) attempt starts
  failure --slice ID --step K --model M --effort E --cause CODE   an attempt failed (append-only)
  exhausted --slice ID                   the top of the ladder was reached: the client is exhausted on the slice
  bar --slice ID                         the slice is barred here (dropped, or told to drop it): also written to
                                         <state dir>/barred.json, which the running client reads before it answers
                                         an offer or takes a task
  done --slice ID --outcome CODE         the work on the slice ended (for example pr_sent)
  event --kind KIND --slice ID [--code C] [--note TEXT]   any other supervisor step (note: at most 200 characters,
                                         one line, local only)
  query --sql "SELECT ..."               read-only (the file is opened mode=ro); one SELECT or WITH statement only

The slice ID is the opaque token of the master (s-7k2q9xw4); a broker task id (s-7k2q9xw4-r3) given by mistake is
taken as its slice (slice_of). The state directory: --state-dir, else $QNX_STATE_DIR.
The running client (client.py) imports slice_of and the barred.json helpers from here."""
import argparse, json, os, re, sqlite3, sys, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from qnx_common import CODE_RE, ID_RE, Locked, Refused, check_note, read_json, write_json  # noqa: E402

DB = "records.sqlite"
BARRED = "barred.json"
NOTE_MAX = 200                 # a local note (plan: short; never travels)
QUERY_ROWS = 500               # a query answers at most this many rows (the supervisor's context is small)
ROUND_RE = re.compile(r"-r([0-9]+)$")
SEEN = ("new", "failed", "exhausted", "barred", "working")

SCHEMA = """
CREATE TABLE IF NOT EXISTS slices (slice TEXT PRIMARY KEY, first_seen INTEGER NOT NULL, status TEXT NOT NULL,
    last_round INTEGER, outcome TEXT, updated INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS attempts (id INTEGER PRIMARY KEY, at INTEGER NOT NULL, slice TEXT NOT NULL,
    round INTEGER NOT NULL, step INTEGER NOT NULL, model TEXT NOT NULL, effort TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS failures (id INTEGER PRIMARY KEY, at INTEGER NOT NULL, slice TEXT NOT NULL,
    step INTEGER NOT NULL, model TEXT NOT NULL, effort TEXT NOT NULL, cause TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS bars (slice TEXT PRIMARY KEY, at INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS events (id INTEGER PRIMARY KEY, at INTEGER NOT NULL, kind TEXT NOT NULL,
    slice TEXT, code TEXT, note TEXT);
CREATE INDEX IF NOT EXISTS attempts_slice ON attempts(slice);
CREATE INDEX IF NOT EXISTS failures_slice ON failures(slice);
CREATE INDEX IF NOT EXISTS events_slice ON events(slice);
"""


# ---------- shared with client.py ----------
def slice_of(task_id):
    """The slice ID of a broker task id: the part before the last -r<digits> (s-7k2q9xw4-r3 -> s-7k2q9xw4). A task id
    with no round (an older task, t-...) is its own slice, so a drop still bars exactly that task."""
    t = str(task_id or "")
    m = ROUND_RE.search(t)
    return t[:m.start()] if m and m.start() > 0 else t


def barred_read(state_dir):
    """{slice: {at, task_id?, code?}} of <state dir>/barred.json (empty when there is none or it is damaged)."""
    b = read_json(os.path.join(state_dir, BARRED))
    return b if isinstance(b, dict) else {}


def is_barred(state_dir, task_or_slice):
    return slice_of(task_or_slice) in barred_read(state_dir)


def bar_add(state_dir, slc, task_id="", code="", t=None):
    """Add a slice to barred.json (mode 600) under a lock: the running client and this tool may both write it.
    True when it was not barred before. The first entry of a slice stays (when and why it was barred first)."""
    path = os.path.join(state_dir, BARRED)
    with Locked(path):
        b = barred_read(state_dir)
        if slc in b:
            return False
        e = {"at": int(t or time.time())}
        if task_id:
            e["task_id"] = task_id
        if code:
            e["code"] = code
        b[slc] = e
        write_json(path, b)
    return True


# ---------- the database ----------
def state_dir_of(a):
    d = a.state_dir or os.environ.get("QNX_STATE_DIR", "")
    if not d:
        raise Refused("no_state_dir", "--state-dir or QNX_STATE_DIR")
    return os.path.abspath(d)


def open_db(state_dir):
    """The records file, made mode 600 before SQLite opens it (its -wal and -shm files follow the umask set here)."""
    os.makedirs(state_dir, mode=0o700, exist_ok=True)
    os.umask(0o077)
    path = os.path.join(state_dir, DB)
    if not os.path.exists(path):
        os.close(os.open(path, os.O_WRONLY | os.O_CREAT, 0o600))
    os.chmod(path, 0o600)
    db = sqlite3.connect(path, timeout=10, isolation_level=None)
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA busy_timeout=10000")
    db.executescript(SCHEMA)
    db.execute("PRAGMA user_version=1")
    return db


def code(v, what):
    if not isinstance(v, str) or not CODE_RE.fullmatch(v):
        raise Refused("bad_" + what, "a short code ^[A-Za-z0-9_.:-]{1,64}$")
    return v


def slice_arg(v):
    s = slice_of(v)
    if not ID_RE.fullmatch(s):
        raise Refused("bad_slice", "a slice ID such as s-7k2q9xw4")
    return s


def number(v, what, low=1):
    if v is None or v < low or v > 10 ** 6:
        raise Refused("bad_" + what, "a whole number from %d" % low)
    return v


def touch(db, slc, status=None, **kw):
    """The slice's row: made on first use; its status and fields changed when given."""
    t = int(time.time())
    db.execute("INSERT OR IGNORE INTO slices(slice, first_seen, status, updated) VALUES (?, ?, 'new', ?)", (slc, t, t))
    sets, vals = ["updated=?"], [t]
    cur = db.execute("SELECT status FROM slices WHERE slice=?", (slc,)).fetchone()[0]
    if status and cur != "exhausted":                    # exhausted stays: the top of the ladder was reached
        sets.append("status=?"); vals.append(status)
    for k, v in kw.items():
        sets.append("%s=?" % k); vals.append(v)
    db.execute("UPDATE slices SET %s WHERE slice=?" % ", ".join(sets), vals + [slc])


def status_of(db, slc):
    return db.execute("SELECT status FROM slices WHERE slice=?", (slc,)).fetchone()[0]


def event(db, kind, slc, c=None, note=None):
    db.execute("INSERT INTO events(at, kind, slice, code, note) VALUES (?, ?, ?, ?, ?)",
               (int(time.time()), kind, slc, c, note))


def seen(db, state_dir, slc):
    """barred > exhausted > working > failed > new. next_step: one above the highest failed step (1 with none).
    last_model / last_effort: of the newest attempt (or failure, when no attempt was recorded)."""
    row = db.execute("SELECT status FROM slices WHERE slice=?", (slc,)).fetchone()
    nfail, top = db.execute("SELECT COUNT(*), MAX(step) FROM failures WHERE slice=?", (slc,)).fetchone()
    barred = bool(db.execute("SELECT 1 FROM bars WHERE slice=?", (slc,)).fetchone()) or slc in barred_read(state_dir)
    st = row[0] if row else "new"
    if barred:
        status = "barred"
    elif st in ("exhausted", "working"):
        status = st
    elif nfail:
        status = "failed"
    else:
        status = "new"                                   # never seen, or done with no failure
    last = db.execute("SELECT at, model, effort FROM attempts WHERE slice=? ORDER BY id DESC LIMIT 1", (slc,)).fetchone()
    lf = db.execute("SELECT at, model, effort FROM failures WHERE slice=? ORDER BY id DESC LIMIT 1", (slc,)).fetchone()
    pick = last or lf
    return {"ok": True, "slice": slc, "status": status, "next_step": (top or 0) + 1,
            "failures": nfail, "last_model": pick[1] if pick else None, "last_effort": pick[2] if pick else None}


def query(state_dir, sql):
    """One SELECT (or WITH ... SELECT) on the file opened read-only; an authorizer refuses anything but reading."""
    s = (sql or "").strip().rstrip(";").strip()
    if not re.match(r"(?is)^(select|with)\b", s) or ";" in s:
        raise Refused("not_select", "one SELECT or WITH statement only")
    path = os.path.join(state_dir, DB)
    if not os.path.exists(path):
        raise Refused("no_records", "no records.sqlite yet")
    db = sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=10)
    allowed = (sqlite3.SQLITE_SELECT, sqlite3.SQLITE_READ, sqlite3.SQLITE_FUNCTION, sqlite3.SQLITE_RECURSIVE)
    db.set_authorizer(lambda op, *_: sqlite3.SQLITE_OK if op in allowed else sqlite3.SQLITE_DENY)
    try:
        cur = db.execute(s)
        rows = cur.fetchmany(QUERY_ROWS + 1)
        cols = [c[0] for c in cur.description or []]
    except sqlite3.DatabaseError as e:
        raise Refused("bad_query", str(e)[:160])
    finally:
        db.close()
    return {"ok": True, "columns": cols, "rows": [list(r) for r in rows[:QUERY_ROWS]],
            "truncated": len(rows) > QUERY_ROWS}


def run(a):
    sd = state_dir_of(a)
    if a.cmd == "query":
        return query(sd, a.sql)
    slc = slice_arg(a.slice)
    db = open_db(sd)
    try:
        if a.cmd == "seen":
            return seen(db, sd, slc)
        db.execute("BEGIN IMMEDIATE")
        if a.cmd == "attempt":
            vals = (slc, number(a.round, "round"), number(a.step, "step"), code(a.model, "model"), code(a.effort, "effort"))
            db.execute("INSERT INTO attempts(at, slice, round, step, model, effort) VALUES (?, ?, ?, ?, ?, ?)",
                       (int(time.time()),) + vals)
            touch(db, slc, "working", last_round=a.round)
            out = {"ok": True, "slice": slc, "status": status_of(db, slc), "step": a.step}
        elif a.cmd == "failure":
            vals = (slc, number(a.step, "step"), code(a.model, "model"), code(a.effort, "effort"), code(a.cause, "cause"))
            db.execute("INSERT INTO failures(at, slice, step, model, effort, cause) VALUES (?, ?, ?, ?, ?, ?)",
                       (int(time.time()),) + vals)
            touch(db, slc, "failed")
            top = db.execute("SELECT MAX(step) FROM failures WHERE slice=?", (slc,)).fetchone()[0]
            out = {"ok": True, "slice": slc, "status": status_of(db, slc), "next_step": top + 1}
        elif a.cmd == "exhausted":
            touch(db, slc, "exhausted")
            event(db, "exhausted", slc)
            out = {"ok": True, "slice": slc, "status": "exhausted"}
        elif a.cmd == "bar":
            db.execute("INSERT OR IGNORE INTO bars(slice, at) VALUES (?, ?)", (slc, int(time.time())))
            touch(db, slc)
            event(db, "bar", slc)
            bar_add(sd, slc, code="records")                 # the running client refuses its offers from now on
            out = {"ok": True, "slice": slc, "status": "barred"}
        elif a.cmd == "done":
            touch(db, slc, "done", outcome=code(a.outcome, "outcome"))
            event(db, "done", slc, a.outcome)
            out = {"ok": True, "slice": slc, "outcome": a.outcome}
        elif a.cmd == "event":
            note = a.note
            if note is not None:
                if len(note) > NOTE_MAX:
                    raise Refused("bad_note", "at most %d characters" % NOTE_MAX)
                check_note(note)                             # one printable line, nothing that looks like a key
            touch(db, slc)
            event(db, code(a.kind, "kind"), slc, code(a.code, "code") if a.code is not None else None, note)
            out = {"ok": True, "slice": slc, "kind": a.kind}
        else:
            raise Refused("bad_command")
        db.execute("COMMIT")
        return out
    except BaseException:
        if db.in_transaction:
            db.execute("ROLLBACK")
        raise
    finally:
        db.close()


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("cmd", choices=["seen", "attempt", "failure", "exhausted", "bar", "done", "event", "query"])
    ap.add_argument("--state-dir", default="")
    ap.add_argument("--slice")
    ap.add_argument("--round", type=int)
    ap.add_argument("--step", type=int)
    ap.add_argument("--model")
    ap.add_argument("--effort")
    ap.add_argument("--cause")
    ap.add_argument("--outcome")
    ap.add_argument("--kind")
    ap.add_argument("--code")
    ap.add_argument("--note")
    ap.add_argument("--sql")
    a = ap.parse_args(argv)
    try:
        if a.cmd != "query" and not a.slice:
            raise Refused("bad_slice", "--slice ID is required")
        need = {"attempt": ("round", "model", "effort", "step"), "failure": ("step", "model", "effort", "cause"),
                "done": ("outcome",), "event": ("kind",), "query": ("sql",)}.get(a.cmd, ())
        for n in need:
            if getattr(a, n) is None:
                raise Refused("missing_" + n, "--%s is required" % n)
        out = run(a)
    except Refused as r:
        print(json.dumps({"ok": False, "code": r.code, "detail": r.detail}, sort_keys=True))
        return 2
    except sqlite3.DatabaseError as e:
        print(json.dumps({"ok": False, "code": "db_error", "detail": str(e)[:160]}, sort_keys=True))
        return 2
    print(json.dumps(out, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
