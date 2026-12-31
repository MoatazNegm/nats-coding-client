#!/usr/bin/env python3
"""client_records (coder client 1.6): the client supervisor's own records, keyed by slice ID (plan sections 7, 8, 10).

One SQLite file, <state dir>/records.sqlite (mode 600, WAL), on this node only: nothing of it travels. Every command
prints ONE line of JSON ({"ok": false, "code": ...} and exit code 2 when it is refused).

  seen --slice ID                        what this client knows of a slice before it takes it:
                                         {"status": new|failed|exhausted|given_up|working, "next_step": k,
                                          "last_model": M|null, "last_effort": E|null}
  attempt --slice ID --round N --model M --effort E --step K      a coder (or validator) attempt starts
  failure --slice ID --step K --model M --effort E --cause CODE   an attempt failed (append-only)
  lost --slice ID --step K --model M --effort E --cause CODE [--role coder|validator]
                                         (1.12.3) a helper died with no result: no failure, the same step again;
                                         (1.17.2) --cause silent (stopped after an unanswered poke): one step up, never
                                         past the top
  reopen --slice ID --step K             (1.12.3) give back step K, only if its failure was a dead helper or a coder
                                         that ran below the step; the old rows are kept in `voided`
                                         (1.17.2) a slice this client only gave up: taken again, --step not needed
  exhausted --slice ID                   the highest step of the ladder failed the fix: the client is barred from this slice
  bar --slice ID                         (1.17.2) this client gives the slice up: its offers are not answered any more, those
                                         of every other slice are. The gate records a giveup.json by itself
  done --slice ID --outcome CODE         the work on the slice ended (for example pr_sent)
  usage --slice ID --round N --role ROLE --model M --effort E --mn N --en N --tokens N --seconds N
                                         (1.6.0, done stats) one subagent run ENDED (coder, validator, a retry, a
                                         reused coder's fix pass): its model and effort (names, [A-Za-z0-9_.-]), their
                                         ladder numbers (--mn model 1..n, --en effort 1..n, as in the p: status), the
                                         tokens of its whole context and its working seconds (start to its report)
  totals --slice ID [--out FILE]         (1.6.0) the done stats of the slice over every run of every round of it on
                                         THIS client: tokens and seconds summed, the highest model and effort (by
                                         --mn, then --en: the ladder order), and the status code
                                         done:m<MODEL>:e<EFFORT>:k<KTOKENS>:s<SECONDS> (k = thousands of tokens,
                                         rounded up, >= 1; s >= 1; at most 64 characters). --out writes
                                         {"model", "effort", "ktokens", "seconds"} whole (the task's done.json)
  stage --slice ID --round N --role coder|validator --ev start|finish --model M --effort E --iter K [--outcome O]
                                         (1.7.0) one stage of the work starts or finishes: kept here and printed as
                                         the status code st:... that `./app.sh stage` sends to the master (its stage
                                         engine logs every start and finish with the model and effort)
  next --slice ID                        (1.7.0) the next step by the records and the ladder (QNX_LADDER, as on the
                                         master): {"do": coder|coder_fix|validator|hand_over|exhausted|wait, "step",
                                         "model", "effort", "iter"}; a failed validation: a new coder, one ladder step
                                         up; outcome minor (3 or fewer non-critical bugs): the same coder fixes them
  event --kind KIND --slice ID [--code C] [--note TEXT]   any other supervisor step (note: at most 200 characters,
                                         one line, local only)
  query --sql "SELECT ..."               read-only (the file is opened mode=ro); one SELECT or WITH statement only
  poke --helpers DIR                     (1.17.2) one round of client_poke: {"poke": [helpers to message now], "stop": [helpers
                                         that gave no sign of life: end their runs]}
  wake [--helpers DIR] [--begin]         (1.6.3) is the supervisor needed now? {"wake", "why": [codes], "in_work"};
                                         exit 0 when needed, 1 when not. --begin: the first step of a supervisor's
                                         pass (marks what is there now as seen, in <state dir>/wake.json). Never
                                         prints notice text.

The slice ID is the opaque token of the master (s-7k2q9xw4); a broker task id (s-7k2q9xw4-r3) given by mistake is
taken as its slice (slice_of). The state directory: --state-dir, else $QNX_STATE_DIR.
The running client (client.py) imports slice_of, exhausted_read and given_up_read from here."""
import argparse, json, os, re, sqlite3, sys, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from qnx_common import CODE_RE, ID_RE, Refused, check_note, read_json, write_json  # noqa: E402

import client_poke  # noqa: E402  (1.17.2)

DB = "records.sqlite"
NOTE_MAX = 200                 # a local note (plan: short; never travels)
QUERY_ROWS = 500               # a query answers at most this many rows (the supervisor's context is small)
ROUND_RE = re.compile(r"-r([0-9]+)$")
SEEN = ("new", "failed", "exhausted", "given_up", "working")
# (1.6.0) the done stats of a slice, sent as one status code when the work is handed over (and again on the master's
# done_ask): done:m<MODEL>:e<EFFORT>:k<KTOKENS>:s<SECONDS>. MODEL and EFFORT are names without ':' (TOKEN_RE); k is
# the total context in thousands of tokens and s the total working seconds, whole numbers from 1. client.py takes the
# same form as one of the agreed status codes (STATUS_CODE_RE); the whole code is a short code (CODE_RE, <= 64).
TOKEN_RE = re.compile(r"^[A-Za-z0-9_.-]{1,40}$")
EFFORTS = ("low", "medium", "high", "xhigh", "max")
# (1.12.3) failure causes that mean "the helper gave no result": never a failure of a step (records lost)
SILENT = ("silent", "stalled", "no_answer")      # (1.17.2) stopped after an unanswered poke: the retry is one step up
DEAD_CAUSES = ("helper_died", "context_overflow", "no_result", "lost") + SILENT
DONE_RE = re.compile(r"^done:m([A-Za-z0-9_.-]{1,40}):e([A-Za-z0-9_.-]{1,40}):k([1-9][0-9]{0,8}):s([1-9][0-9]{0,8})$")
DONE_FIELDS = ("model", "effort", "ktokens", "seconds")
STAGE_RE = re.compile(r"^st:(coder|validator):(start|finish):r([0-9]{1,4}):i([0-9]{1,3}):m([A-Za-z0-9_.-]{1,16})"
                      r":e([A-Za-z0-9_.-]{1,12})(?::o([a-z][a-z0-9_]{0,15}))?$")


def ladder():
    """(1.7.0) [(model, effort)] from QNX_LADDER="MODEL:EFFORT,EFFORT;MODEL:...", cheapest first."""
    out = []
    for part in [p for p in os.environ.get("QNX_LADDER", "").split(";") if p.strip()]:
        m, _, es = part.partition(":")
        for e in [x for x in es.split(",") if x.strip()] or ["medium"]:
            out.append((m.strip(), e.strip()))
    return out or [("default", "medium"), ("default", "high")]


def lower(model, effort, want_model, want_effort):
    """(1.12.3) True when model/effort rank below the wanted pair (the model first, then the effort). Models rank by
    the ladder when it names both, else haiku < sonnet < opus < fable. False when they cannot be compared."""
    order = list(dict.fromkeys(m for m, _ in ladder()))
    if model not in order or want_model not in order:
        order = ["haiku", "sonnet", "opus", "fable"]
    if model not in order or want_model not in order or effort not in EFFORTS or want_effort not in EFFORTS:
        return False
    return (order.index(model), EFFORTS.index(effort)) < (order.index(want_model), EFFORTS.index(want_effort))


def below(step, model, effort):
    """(1.12.3) True when model/effort rank below step `step` of QNX_LADDER (never past the top, or with no ladder)."""
    L = ladder()
    return step <= len(L) and lower(model, effort, *L[step - 1])


def ran_coder(db, slc, step, until=None):
    """(1.12.3) (attempt row (at, model, effort) or None, what really ran (model, effort) or None) of the newest attempt
    at `step`: the newest coder usage recorded since that attempt (up to `until`)."""
    att = db.execute("SELECT at, model, effort FROM attempts WHERE slice=? AND step=? ORDER BY id DESC LIMIT 1",
                     (slc, step)).fetchone()
    if not att:
        return None, None
    ran = db.execute("SELECT model, effort FROM usage WHERE slice=? AND role='coder' AND at>=? AND at<=? "
                     "ORDER BY id DESC LIMIT 1", (slc, att[0], until or 2 ** 62)).fetchone()
    return att, ran


def lost(db, slc, role, step, model, effort, cause):
    """(1.12.3) A coder or validator that died with no result: no failure, the ladder step stays. The stage row
    `<role>:lost` makes `next` ask for that role again at the same step; (1.17.2) one that was silent: one step up."""
    event(db, "lost", slc, cause, "%s step %d ran %s %s" % (role, step, model, effort))
    event(db, "stage", slc, "%s:lost" % role)
    touch(db, slc, "working")
    return {"ok": True, "slice": slc, "status": status_of(db, slc), "role": role, "step": step}


def reopen(db, state_dir, slc, step):
    """(1.12.3) Give back ladder step `step`, only when its failure was no real try: its cause says the helper gave no
    result, or the coder that ran was below the step. The rows are moved to `voided` (never lost), the slice is no
    longer exhausted, and `next` asks for the coder at that step."""
    if seen(db, state_dir, slc)["status"] == "given_up":     # (1.17.2) no step is given back: only its offers count again
        event(db, "reopen", slc, "given_up")
        return {"ok": True, "slice": slc, "status": status_of(db, slc), "why": "given_up"}
    if step is None:
        raise Refused("missing_step", "--step is required")
    top = db.execute("SELECT MAX(step) FROM failures WHERE slice=?", (slc,)).fetchone()[0]
    if top is None or step != top:
        raise Refused("not_top_step", "only the highest failed step can be reopened (%s)" % (top or "none"))
    fail = db.execute("SELECT at, cause FROM failures WHERE slice=? AND step=? ORDER BY id DESC LIMIT 1",
                      (slc, step)).fetchone()
    att, ran = ran_coder(db, slc, step, until=fail[0])
    low = bool(ran) and lower(ran[0], ran[1], att[1], att[2])
    if not (low or fail[1] in DEAD_CAUSES):
        raise Refused("step_was_run", "the records show no dead helper and no coder below this step: it stays used")
    since = att[0] if att else fail[0]
    for table, where, args in (("failures", "slice=? AND step=?", (slc, step)),
                               ("attempts", "slice=? AND step=?", (slc, step)),
                               ("events", "slice=? AND kind='stage' AND at>=?", (slc, since))):
        cur = db.execute("SELECT * FROM %s WHERE %s" % (table, where), args)
        cols = [c[0] for c in cur.description]
        for row in cur.fetchall():
            db.execute("INSERT INTO voided(at, slice, source, data) VALUES (?, ?, ?, ?)",
                       (int(time.time()), slc, table, json.dumps(dict(zip(cols, row)))))
        db.execute("DELETE FROM %s WHERE %s" % (table, where), args)
    why = "ran %s %s" % ran if low else fail[1]
    event(db, "reopen", slc, "step%d" % step, "step %d reopened: %s" % (step, why))
    event(db, "stage", slc, "coder:lost")
    left = db.execute("SELECT COUNT(*) FROM failures WHERE slice=?", (slc,)).fetchone()[0]
    db.execute("UPDATE slices SET status=?, outcome=NULL, updated=? WHERE slice=?",
               ("failed" if left else "working", int(time.time()), slc))
    return {"ok": True, "slice": slc, "status": status_of(db, slc), "next_step": step, "why": why}


GAVE_UP = ("SELECT code FROM events WHERE slice=? AND kind='giveup' AND id > "
           "(SELECT COALESCE(MAX(id), 0) FROM events WHERE slice=? AND kind='reopen') ORDER BY id DESC LIMIT 1")


def exhausted_read(state_dir, slc):
    """(1.12.3) True when the records name the slice exhausted here (read only; no records: False). The running client
    never answers an offer of such a slice, so the broker does not assign it to this client again."""
    return _read(state_dir, "SELECT status FROM slices WHERE slice=?", (slc,)) == "exhausted"


def given_up_read(state_dir, slc):
    """(1.17.2) The code with which this client gave the slice up ("" when it did not): it stays off that one slice, and no
    other. A master's `drop` or `withdraw` is no give-up: the slice may be taken again."""
    return _read(state_dir, GAVE_UP, (slc, slc)) or ""


def _read(state_dir, sql, args):
    path = os.path.join(state_dir, DB)
    if not os.path.exists(path):
        return None
    try:
        db = sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=5)
        try:
            row = db.execute(sql, args).fetchone()
        finally:
            db.close()
    except sqlite3.Error:
        return None
    return row[0] if row else None


def stage_code(role, ev, rnd, it, model, effort, outcome=None):
    c = "st:%s:%s:r%d:i%d:m%s:e%s" % (role, ev, rnd, it, model[:16], effort[:12])
    if outcome:                                      # every status code is at most 64 characters (CODE_RE)
        o = re.sub(r"[^a-z0-9_]", "_", outcome.lower())[:max(1, min(16, 64 - len(c) - 2))]
        c += ":o" + (o if o[0].isalpha() else "x" + o[1:])
    if len(c) > 64 or not STAGE_RE.match(c):
        raise Refused("bad_stage", "role coder|validator, ev start|finish, model and effort [A-Za-z0-9_.-], outcome [a-z0-9_]")
    return c


def silent_step(db, slc, role):
    """(1.17.2) The highest ladder step at which a helper of this role was stopped for silence (0: none)."""
    rows = db.execute("SELECT note FROM events WHERE slice=? AND kind='lost' AND code IN (%s)" % ",".join("?" * len(SILENT)),
                      (slc,) + SILENT).fetchall()
    return max([int(m.group(1)) for m in (re.match(role + r" step ([0-9]+) ran ", r[0] or "") for r in rows) if m] or [0])


def next_step(db, slc):
    """(1.7.0) the next step of the slice by its stage records: the coder first; a coder that finished: the validator;
    a validation that passed: hand over; one that failed: the coder again one ladder step up; past the top: exhausted.
    (1.13.0) QNX_SPLIT_AT (3) failed validations, or as many as the ladder has steps when it has fewer: split (ask the
    master for smaller slices), once per slice, before exhausted."""
    rows = db.execute("SELECT code, note FROM events WHERE slice=? AND kind='stage' ORDER BY id", (slc,)).fetchall()
    L = ladder()
    fails = db.execute("SELECT COUNT(*) FROM events WHERE slice=? AND kind='stage' AND code='validator:finish' AND "
                       "COALESCE(note,'') NOT IN ('', 'pass', 'minor')", (slc,)).fetchone()[0]
    minors = db.execute("SELECT COUNT(*) FROM events WHERE slice=? AND kind='stage' AND code='validator:finish' AND "
                        "note='minor'", (slc,)).fetchone()[0]
    fails += minors // max(1, int(os.environ.get("QNX_MINOR_AS_FAIL") or 3))   # (1.14.0) non-critical again and again
    top = db.execute("SELECT MAX(step) FROM failures WHERE slice=?", (slc,)).fetchone()[0] or 0
    step = max(fails, top) + 1                       # (1.12.3) a failure recorded without a stage row counts too
    if step <= len(L):                               # (1.17.2) a silent coder: one step up, never past the top
        step = max(step, min(silent_step(db, slc, "coder") + 1, len(L)))
    it = 1 + db.execute("SELECT COUNT(*) FROM events WHERE slice=? AND kind='stage' AND code='coder:start'", (slc,)).fetchone()[0]
    last = rows[-1] if rows else None
    if last and last[0] == "validator:finish" and (last[1] or "") == "pass":
        return {"ok": True, "slice": slc, "do": "hand_over"}
    split_at = int(os.environ.get("QNX_SPLIT_AT") or 3)
    split_due = bool(split_at) and fails >= min(split_at, max(len(L), 1)) and not db.execute(
        "SELECT 1 FROM events WHERE slice=? AND kind='giveup' AND code='split'", (slc,)).fetchone()
    if last and last[0] == "validator:finish" and (last[1] or "") == "minor" and split_due and minors and \
            minors % max(1, int(os.environ.get("QNX_MINOR_AS_FAIL") or 3)) == 0:
        return {"ok": True, "slice": slc, "do": "split", "failed": fails, "step": step}   # (1.14.0) minor faults loop
    if last and last[0] == "validator:finish" and (last[1] or "") == "minor" and step > len(L):
        return {"ok": True, "slice": slc, "do": "exhausted", "step": step}     # (1.14.0) no end of small faults
    if last and last[0] == "validator:finish" and (last[1] or "") == "minor":   # 3 or fewer non-critical bugs: the same
        m, e = L[min(step, len(L)) - 1]                                         # coder fixes them, at the same step
        return {"ok": True, "slice": slc, "do": "coder_fix", "step": step, "model": m, "effort": e, "iter": it - 1}
    if last and last[0] == "coder:finish":
        m, e = L[min(step, len(L)) - 1]
        return {"ok": True, "slice": slc, "do": "validator", "step": step, "model": m, "effort": e, "iter": it - 1}
    if last and last[0] == "validator:lost":         # (1.12.3) the validator died: a new one, the same step
        step = max(step, min(silent_step(db, slc, "validator") + 1, len(L)))     # (1.17.2) it was silent: one step up
        m, e = L[min(step, len(L)) - 1]
        return {"ok": True, "slice": slc, "do": "validator", "step": step, "model": m, "effort": e, "iter": it - 1}
    if last and last[0].endswith(":start"):
        return {"ok": True, "slice": slc, "do": "wait", "running": last[0].split(":")[0]}
    if split_due:
        # (1.13.0) a higher model did not help: ask the master to cut the slice smaller (once per slice); refused, the
        # slice may come back and the ladder goes on
        return {"ok": True, "slice": slc, "do": "split", "failed": fails, "step": step}
    if step > len(L):
        return {"ok": True, "slice": slc, "do": "exhausted", "step": step}
    m, e = L[step - 1]
    return {"ok": True, "slice": slc, "do": "coder", "step": step, "model": m, "effort": e, "iter": it}

SCHEMA = """
CREATE TABLE IF NOT EXISTS slices (slice TEXT PRIMARY KEY, first_seen INTEGER NOT NULL, status TEXT NOT NULL,
    last_round INTEGER, outcome TEXT, updated INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS attempts (id INTEGER PRIMARY KEY, at INTEGER NOT NULL, slice TEXT NOT NULL,
    round INTEGER NOT NULL, step INTEGER NOT NULL, model TEXT NOT NULL, effort TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS failures (id INTEGER PRIMARY KEY, at INTEGER NOT NULL, slice TEXT NOT NULL,
    step INTEGER NOT NULL, model TEXT NOT NULL, effort TEXT NOT NULL, cause TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS voided (id INTEGER PRIMARY KEY, at INTEGER NOT NULL, slice TEXT NOT NULL,
    source TEXT NOT NULL, data TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS events (id INTEGER PRIMARY KEY, at INTEGER NOT NULL, kind TEXT NOT NULL,
    slice TEXT, code TEXT, note TEXT);
CREATE TABLE IF NOT EXISTS usage (id INTEGER PRIMARY KEY, at INTEGER NOT NULL, slice TEXT NOT NULL,
    round INTEGER NOT NULL, role TEXT NOT NULL, model TEXT NOT NULL, effort TEXT NOT NULL, mn INTEGER NOT NULL,
    en INTEGER NOT NULL, tokens INTEGER NOT NULL, seconds INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS usage_slice ON usage(slice);
CREATE INDEX IF NOT EXISTS attempts_slice ON attempts(slice);
CREATE INDEX IF NOT EXISTS failures_slice ON failures(slice);
CREATE INDEX IF NOT EXISTS events_slice ON events(slice);
"""


# ---------- shared with client.py ----------
def slice_of(task_id):
    """The slice ID of a broker task id: the part before the last -r<digits> (s-7k2q9xw4-r3 -> s-7k2q9xw4). A task id
    with no round (an older task, t-...) is its own slice."""
    t = str(task_id or "")
    m = ROUND_RE.search(t)
    return t[:m.start()] if m and m.start() > 0 else t


# ---------- (1.6.0) the done stats ----------
def done_code(model, effort, ktokens, seconds):
    """The status code of the done stats, or Refused (bad_done: a field not of its form; code_too_long: over 64)."""
    if not (isinstance(model, str) and TOKEN_RE.fullmatch(model) and isinstance(effort, str) and TOKEN_RE.fullmatch(effort)
            and all(isinstance(v, int) and not isinstance(v, bool) and 1 <= v < 10 ** 9 for v in (ktokens, seconds))):
        raise Refused("bad_done", "model and effort [A-Za-z0-9_.-]{1,40}; ktokens and seconds whole numbers from 1")
    c = "done:m%s:e%s:k%d:s%d" % (model, effort, ktokens, seconds)
    if not CODE_RE.fullmatch(c):
        raise Refused("code_too_long", "the done code is %d characters, at most 64: use a shorter model name" % len(c))
    return c


def parse_done(c):
    """{"model", "effort", "ktokens", "seconds"} of a done code, or None when it is not of the form (or too long)."""
    m = DONE_RE.fullmatch(c) if isinstance(c, str) and CODE_RE.fullmatch(c) else None
    return dict(zip(DONE_FIELDS, (m.group(1), m.group(2), int(m.group(3)), int(m.group(4))))) if m else None


def done_of(d):
    """The done code of a done.json object {"model", "effort", "ktokens", "seconds"} (nothing else), or Refused."""
    if not isinstance(d, dict) or set(d) != set(DONE_FIELDS):
        raise Refused("bad_done", "done.json is {\"model\", \"effort\", \"ktokens\", \"seconds\"}")
    return done_code(d["model"], d["effort"], d["ktokens"], d["seconds"])


def totals(db, slc):
    """The done stats of a slice over all its usage rows on this node (every round, every subagent run)."""
    n, rounds, tok, sec = db.execute("SELECT COUNT(*), COUNT(DISTINCT round), COALESCE(SUM(tokens), 0), "
                                     "COALESCE(SUM(seconds), 0) FROM usage WHERE slice=?", (slc,)).fetchone()
    if not n:
        raise Refused("no_usage", "no subagent run of this slice is recorded (records usage)")
    model, effort, mn, en = db.execute("SELECT model, effort, mn, en FROM usage WHERE slice=? "
                                       "ORDER BY mn DESC, en DESC, id DESC LIMIT 1", (slc,)).fetchone()
    k, s = max(1, -(-tok // 1000)), max(1, sec)
    return {"ok": True, "slice": slc, "model": model, "effort": effort, "mn": mn, "en": en, "ktokens": k, "seconds": s,
            "tokens": tok, "runs": n, "rounds": rounds, "code": done_code(model, effort, k, s)}


def write_whole(path, obj):
    """A file written whole: a .tmp file next to it, then a rename (a reader never sees half of it)."""
    write_json(path, obj)   # tmp and rename there; a device path (--out /dev/null) is written into, never replaced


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


def number(v, what, low=1, high=10 ** 6):
    if v is None or v < low or v > high:
        raise Refused("bad_" + what, "a whole number from %d to %d" % (low, high))
    return v


def token(v, what):
    """(1.6.0) A model or effort name that may ride in the done code: [A-Za-z0-9_.-]{1,40} (no ':')."""
    if not isinstance(v, str) or not TOKEN_RE.fullmatch(v):
        raise Refused("bad_" + what, "a name [A-Za-z0-9_.-]{1,40} (no ':')")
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
    """exhausted > given_up > working > failed > new. next_step: one above the highest failed step (1 with none).
    last_model / last_effort: of the newest attempt (or failure, when no attempt was recorded)."""
    row = db.execute("SELECT status FROM slices WHERE slice=?", (slc,)).fetchone()
    nfail, top = db.execute("SELECT COUNT(*), MAX(step) FROM failures WHERE slice=?", (slc,)).fetchone()
    gave = db.execute(GAVE_UP, (slc, slc)).fetchone()
    st = row[0] if row else "new"
    if st != "exhausted" and gave:
        status = "given_up"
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
            "gave_up": gave[0] if gave else None, "failures": nfail, "last_model": pick[1] if pick else None, "last_effort": pick[2] if pick else None}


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


# ---------- (1.14.0) the brief of the timed chores (client.py chores_loop) ----------
BRIEF_FILE = "brief.json"
CHORES_FRESH = 600
BRIEF_DO = {"skill": "read the change (diff=FILE in the line) and the changed rules; follow them as they now stand",
            "skill_skipped": "tell your operator the code (needs_app: update the program first; local_changes: "
                             "someone edited the skill folder)",
            "app_skipped": "tell your operator the code and its detail once",
            "restart": "restart the client once no task is held: ./app.sh restart",
            "restart_failed": "run ./app.sh restart and read its output; if it fails, tell your operator the error"}


def brief_forget(sd, topics):
    """The once-said keys of these topics are forgotten (the situation changed: the same words are news again)."""
    p = os.path.join(sd, BRIEF_FILE)
    b = read_json(p)
    if b and b.get("said"):
        b["said"] = [k for k in b["said"] if k.split(":", 1)[0] not in topics]
        write_json(p, b, mode=0o600)


def brief_add(sd, topic, key, line, once=False):
    """One brief item; an open one of the same topic and key is not added again; once: never again (news that does
    not change by itself is said one time)."""
    p = os.path.join(sd, BRIEF_FILE)
    b = read_json(p) or {"items": [], "n": 0}
    key = str(key)
    if len(key) > 60:
        import hashlib
        key = key[:51] + "-" + hashlib.sha256(key.encode()).hexdigest()[:8]
    if any(i["topic"] == topic and i["key"] == key and not i.get("done") for i in b["items"]):
        return False
    said = b.setdefault("said", [])
    if once and "%s:%s" % (topic, key) in said:
        return False
    if once:
        b["said"] = (said + ["%s:%s" % (topic, key)])[-300:]
    b["n"] += 1
    b["items"] = [i for i in b["items"] if not i.get("done") or time.time() - i.get("done_at", 0) < 86400][-200:]
    b["items"].append({"id": b["n"], "at": int(time.time()), "topic": topic, "key": key,
                       "line": re.sub(r"[^A-Za-z0-9 _.:/,=()+#@-]", "", str(line))[:200]})
    write_json(p, b, mode=0o600)
    return True


def brief_rows(sd, all_=False):
    b = read_json(os.path.join(sd, BRIEF_FILE)) or {"items": []}
    return [dict(i, do=BRIEF_DO.get(i["topic"], "read the line")) for i in b["items"] if all_ or not i.get("done")]


def brief_done(sd, bid=None, all_=False):
    p = os.path.join(sd, BRIEF_FILE)
    b = read_json(p) or {"items": [], "n": 0}
    done = []
    for i in b["items"]:
        if not i.get("done") and (all_ or i["id"] == bid):
            i["done"], i["done_at"] = True, int(time.time())
            done.append(i["id"])
    if not done:
        raise Refused("no_item", "no open brief item %s" % bid)
    write_json(p, b, mode=0o600)
    return {"ok": True, "done": done}


def chores_run(sd, t=None):
    if os.environ.get("QNX_CHORES", "1") == "0":
        return False
    return (t or time.time()) - int((read_json(os.path.join(sd, "chores.json")) or {}).get("at") or 0) <= CHORES_FRESH


# ---------- (1.6.3) wake: is the client supervisor needed now? ----------

WAKE_FILE = "wake.json"      # what the last pass saw (this node only)
WAKE_REPORT = 1500           # while a task is in work: a pass every 25 to 30 minutes (the p: status every 30 minutes)
WAKE_DAILY = 86400           # the daily skill and app update
WAKE_UNSTARTED = 600         # a helper asked for and not started after 10 minutes: the manager is not watching
HELPER_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,79}$")


def helper_marks(hdir, t):
    """One mark per helper folder that needs the supervisor: silent (stopped after an unanswered poke), finished (done or
    ended), or never started."""
    out = []
    if not hdir or not os.path.isdir(hdir):
        return out
    for name in sorted(os.listdir(hdir)):
        f = os.path.join(hdir, name)
        if not os.path.isdir(f) or not HELPER_RE.match(name):
            continue
        has = lambda n: os.path.exists(os.path.join(f, n))
        if has("silent"):                                    # (1.17.2) client_poke
            out.append(name + ":silent")
        elif has("done") or has("ended"):
            out.append(name + ":end")
        elif not has("started"):
            if has("request.md") and t - os.path.getmtime(os.path.join(f, "request.md")) > WAKE_UNSTARTED:
                out.append(name + ":unstarted")
    return out


def notice_counts(sd):
    """Notices per file (notices/<task>.jsonl); in _master.jsonl the routine `alive` lines are not counted."""
    nd, out = os.path.join(sd, "notices"), {}
    try:
        names = [n for n in os.listdir(nd) if n.endswith(".jsonl")]
    except OSError:
        return out
    for n in names:
        k = 0
        try:
            with open(os.path.join(nd, n)) as f:
                for line in f:
                    if n == "_master.jsonl":
                        try:
                            d = (json.loads(line).get("data") or {})
                        except (ValueError, AttributeError):
                            continue
                        if not isinstance(d, dict) or d.get("type") == "alive":
                            continue
                    k += 1
        except OSError:
            continue
        out[n[:-6]] = k
    return out


def tasks_now(sd, t):
    """(hand-overs, ids of the tasks in work): each tasks/<T>/handoff.json as "T:run"; in work = a hand-over the running client
    still holds, with no result.json or giveup.json yet, before its deadline."""
    st = read_json(os.path.join(sd, "state.json")) or {}
    held = st.get("tasks") if isinstance(st.get("tasks"), dict) else {}
    hand, work = [], []
    try:
        names = sorted(os.listdir(os.path.join(sd, "tasks")))
    except OSError:
        names = []
    for tid in names:
        td = os.path.join(sd, "tasks", tid)
        h = read_json(os.path.join(td, "handoff.json")) if ID_RE.match(tid) else None
        if not isinstance(h, dict):
            continue
        hand.append("%s:%s" % (tid, h.get("run", "")))
        dl = h.get("deadline")
        if (tid in held and not os.path.exists(os.path.join(td, "result.json")) and
                not os.path.exists(os.path.join(td, "giveup.json")) and (not isinstance(dl, int) or t < dl)):
            work.append(tid)
    return hand, work


def wake(sd, hdir=None, begin=False, t=None):
    """Is the client supervisor needed now? Codes only, never notice text: `handoff:N` (a new hand-over), `notices:N`
    (new notices from the master, the routine alive left out), `chat:N` (1.8.0: a master's ask or do waits), `helpers:N` (a helper ended, was silent or was never
    started), `health` (the broker or the master went down), `report` (a task in work and no pass for 25 minutes:
    the 30-minute p: status), `daily`. --begin (the first step of a pass) marks what is there now as seen."""
    t = t or int(time.time())
    w = read_json(os.path.join(sd, WAKE_FILE)) or {}
    why = []
    hand, work = tasks_now(sd, t)
    nh = [x for x in hand if x not in set(w.get("handoffs") or [])]
    if nh:
        why.append("handoff:%d" % len(nh))
    nc, seen_n = notice_counts(sd), w.get("notices") or {}
    new_n = sum(max(0, k - int(seen_n.get(f, 0) or 0)) for f, k in nc.items())
    if new_n:
        why.append("notices:%d" % new_n)
    try:                                                        # (1.8.0) a master's ask or do waits on this client
        import client_chat
        co = client_chat.open_ids(sd)
    except Exception:
        co = []
    if co and co != (w.get("chat") or []):
        why.append("chat:%d" % len(co))
    pokes = client_poke.tick(sd, hdir)
    hm = helper_marks(hdir, time.time())
    nhm = [x for x in hm if x not in set(w.get("helpers") or [])]
    if nhm:
        why.append("helpers:%d" % len(nhm))
    try:
        from client import health
        hl = health(sd, t)
    except Exception:
        hl = {}
    down = sorted(k for k in ("broker_down", "master_down") if hl.get(k) is True)
    if [x for x in down if x not in set(w.get("down") or [])]:
        why.append("health")
    if work and t - int(w.get("pass", 0) or 0) >= WAKE_REPORT:
        why.append("report")
    if t - int(w.get("daily", 0) or 0) >= WAKE_DAILY and not chores_run(sd, t):   # (1.14.0) the chores do it
        why.append("daily")
    br = [i["id"] for i in brief_rows(sd)]                       # (1.14.0) what the chores leave for thinking
    if br and (br != (w.get("brief") or []) or t - int(w.get("brief_at", 0) or 0) >= 3600):
        why.append("brief:%d" % len(br))
        if begin:
            w["brief_at"] = t
    if begin:
        w.update(handoffs=hand, notices=nc, helpers=hm, down=down, chat=co, brief=br, **{"pass": t})
        if "daily" in why:
            w["daily"] = t
        write_json(os.path.join(sd, WAKE_FILE), w, mode=0o600)
    out = {"wake": bool(why), "why": why, "in_work": len(work)}
    out.update({k: v for k, v in pokes.items() if v})            # (1.17.2) for the manager: whom to message, whom to end
    if len(work) > 1:                                            # (1.15.0) QNX_CAPACITY above 1: each of them is due its
        out["tasks"] = work                                      # own look, status and answer in this pass
    return out


def run(a):
    sd = state_dir_of(a)
    if a.cmd == "query":
        return query(sd, a.sql)
    if a.cmd == "wake":
        return wake(sd, a.helpers, a.begin)
    if a.cmd == "poke":                                      # (1.17.2)
        return dict(ok=True, **client_poke.tick(sd, a.helpers))
    if a.cmd == "brief":                                     # (1.14.0)
        return {"ok": True, "items": brief_rows(sd, a.all)}
    if a.cmd == "brief-done":
        return brief_done(sd, a.id, a.all)
    slc = slice_arg(a.slice)
    db = open_db(sd)
    try:
        if a.cmd == "seen":
            return seen(db, sd, slc)
        if a.cmd == "totals":
            out = totals(db, slc)
            if a.out:
                write_whole(os.path.abspath(a.out), {k: out[k] for k in DONE_FIELDS})
                out["written"] = os.path.abspath(a.out)
            return out
        if a.cmd == "next":
            return next_step(db, slc)
        db.execute("BEGIN IMMEDIATE")
        if a.cmd == "stage":
            if a.role not in ("coder", "validator") or a.ev not in ("start", "finish"):
                raise Refused("bad_stage", "--role coder|validator --ev start|finish")
            if a.role == "validator" and a.ev == "finish" and not a.outcome:
                raise Refused("missing_outcome", "a validator's finish needs --outcome pass or the bug's cause")
            sc = stage_code(a.role, a.ev, number(a.round, "round"), number(a.iter, "iter"), token(a.model, "model"),
                            token(a.effort, "effort"), a.outcome if a.ev == "finish" else None)
            event(db, "stage", slc, "%s:%s" % (a.role, a.ev), a.outcome if a.ev == "finish" else None)
            touch(db, slc, "working", last_round=a.round)
            out = {"ok": True, "slice": slc, "status_code": sc}
        elif a.cmd == "attempt":
            vals = (slc, number(a.round, "round"), number(a.step, "step"), code(a.model, "model"), code(a.effort, "effort"))
            if below(a.step, a.model, a.effort):
                raise Refused("below_step", "ladder step %d is %s %s: run the coder there" % ((a.step,) + ladder()[a.step - 1]))
            db.execute("INSERT INTO attempts(at, slice, round, step, model, effort) VALUES (?, ?, ?, ?, ?, ?)",
                       (int(time.time()),) + vals)
            touch(db, slc, "working", last_round=a.round)
            out = {"ok": True, "slice": slc, "status": status_of(db, slc), "step": a.step}
        elif a.cmd == "usage":
            vals = (slc, number(a.round, "round"), code(a.role, "role"), token(a.model, "model"), token(a.effort, "effort"),
                    number(a.mn, "mn"), number(a.en, "en"), number(a.tokens, "tokens", 0, 10 ** 9),
                    number(a.seconds, "seconds", 0, 10 ** 8))
            db.execute("INSERT INTO usage(at, slice, round, role, model, effort, mn, en, tokens, seconds) "
                       "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", (int(time.time()),) + vals)
            touch(db, slc)
            out = {"ok": True, "slice": slc, "role": a.role, "tokens": a.tokens, "seconds": a.seconds}
        elif a.cmd == "failure":
            vals = (slc, number(a.step, "step"), code(a.model, "model"), code(a.effort, "effort"), code(a.cause, "cause"))
            if a.cause in DEAD_CAUSES:
                raise Refused("not_a_failure", "a helper with no result uses no step: records lost")
            att, ran = ran_coder(db, slc, a.step)
            if ran:                                   # (1.12.3) what really ran is what is recorded
                if lower(ran[0], ran[1], att[1], att[2]):
                    raise Refused("step_not_run", "the coder that ran was %s %s, below step %d: records lost, then run "
                                  "the step" % (ran[0], ran[1], a.step))
                vals = (slc, vals[1], ran[0], ran[1], vals[4])
            db.execute("INSERT INTO failures(at, slice, step, model, effort, cause) VALUES (?, ?, ?, ?, ?, ?)",
                       (int(time.time()),) + vals)
            touch(db, slc, "failed")
            top = db.execute("SELECT MAX(step) FROM failures WHERE slice=?", (slc,)).fetchone()[0]
            out = {"ok": True, "slice": slc, "status": status_of(db, slc), "next_step": top + 1}
        elif a.cmd == "lost":
            if (a.role or "coder") not in ("coder", "validator"):
                raise Refused("bad_role", "--role coder|validator")
            out = lost(db, slc, a.role or "coder", number(a.step, "step"), token(a.model, "model"),
                       token(a.effort, "effort"), code(a.cause, "cause"))
        elif a.cmd == "reopen":
            out = reopen(db, sd, slc, None if a.step is None else number(a.step, "step"))
        elif a.cmd == "exhausted":
            touch(db, slc, "exhausted")
            event(db, "exhausted", slc)
            out = {"ok": True, "slice": slc, "status": "exhausted"}
        elif a.cmd == "bar":
            touch(db, slc)
            event(db, "giveup", slc, "given_up")             # the running client answers none of its offers from now on
            out = {"ok": True, "slice": slc, "status": seen(db, sd, slc)["status"]}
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
    ap.add_argument("cmd", choices=["seen", "attempt", "failure", "exhausted", "bar", "done", "event", "query", "usage",
                                    "totals", "wake", "stage", "next", "lost", "reopen", "brief", "brief-done", "poke"])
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
    ap.add_argument("--role")
    ap.add_argument("--ev", help="stage: start or finish")
    ap.add_argument("--iter", type=int, help="stage: the coder's try number on this round (1, 2 ...)")
    ap.add_argument("--mn", type=int)
    ap.add_argument("--en", type=int)
    ap.add_argument("--tokens", type=int)
    ap.add_argument("--seconds", type=int)
    ap.add_argument("--out")
    ap.add_argument("--helpers", help="wake, poke: the helpers folder")
    ap.add_argument("--id", type=int, help="brief-done: the item")
    ap.add_argument("--all", action="store_true", help="brief: also done items; brief-done: every open item")
    ap.add_argument("--begin", action="store_true", help="wake: the first step of a pass (marks what is there as seen)")
    a = ap.parse_args(argv)
    try:
        if a.cmd not in ("query", "wake", "brief", "brief-done", "poke") and not a.slice:
            raise Refused("bad_slice", "--slice ID is required")
        need = {"attempt": ("round", "model", "effort", "step"), "failure": ("step", "model", "effort", "cause"),
                "done": ("outcome",), "event": ("kind",), "query": ("sql",),
                "lost": ("step", "model", "effort", "cause"), "poke": ("helpers",),
                "stage": ("round", "role", "ev", "model", "effort", "iter"),
                "usage": ("round", "role", "model", "effort", "mn", "en", "tokens", "seconds")}.get(a.cmd, ())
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
    print(json.dumps(dict(ok=True, **out) if a.cmd == "wake" else out, sort_keys=True))
    return 0 if a.cmd != "wake" or out.get("wake") else 1     # (1.6.3) wake: exit 0 only when needed


if __name__ == "__main__":
    sys.exit(main())
