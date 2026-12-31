"""client_poke: (coder client 1.17.2) the user's rule of 2026-12-31 for this client's own helpers (coder, validator), the same as
the master's (master_poke): one that works for 15 minutes is poked; one that gives no sign of life within 3 more minutes is
stopped, and its work goes to a new helper on the next step of the ladder. There is no other limit of silence.

Files in the helper's folder (their times count, not their text):
  poke        a poke is due since then (written here, with the same line in the helper's inbox.md)
  poked       written by the manager once its message to the helper is out: the 3 minutes run from here. The manager did not
              come: they run from the time by which the helper has read its inbox (it does so every 10 minutes).
  status.log  a line written after `poke` is the sign of life. The next poke is due 15 minutes after this one.
  silent      written here with `stop`: no sign of life came. The manager ends the helper's run.
tick() does one round; `records poke` and every `records wake` call it."""
import os, sys, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from qnx_common import read_json, write_json  # noqa: E402

AFTER = 900                       # a helper at work this long since its start, or since its last poke, is poked
ANSWER = 180                      # and has this long for a sign of life, from the manager's message on
INBOX = 600                       # a helper reads its inbox at least this often: no message came, so the line there counts
AWAY = 1200                       # no round for this long: the app or the manager was down, that time is no silence
TICK = "poke-tick.json"
LINE = "POKE %s: append one line to status.log NOW (what you do, how far you are), then go on. No line within 3 minutes: you are stopped."


def _time(folder, name):
    try:
        return os.stat(os.path.join(folder, name)).st_mtime
    except OSError:
        return 0


def state(folder, awake=0, t=None):
    """None: nothing to do (not at work, told to stop, or not 15 minutes yet); due: to be poked now; listed: the manager has to
    send it the message; waiting: it has the message, its 3 minutes run; silent: no sign of life. awake: since when these
    rounds run without a gap."""
    start = _time(folder, "started")
    if not start or any(os.path.exists(os.path.join(folder, n)) for n in ("done", "ended", "stop", "silent")):
        return None
    t = t or time.time()
    poke, poked, news = _time(folder, "poke"), _time(folder, "poked"), max(start, _time(folder, "status.log"))
    if not poke or news > poke:
        return "due" if t - max(start, poke, awake) > AFTER else None
    if poked < poke:
        return "silent" if t - max(poke, awake) > INBOX + ANSWER else "listed"
    return "silent" if t - max(poked, awake) > ANSWER else "waiting"


def _put(folder, name, text, mode="w"):
    with open(os.path.join(folder, name), mode) as fh:
        fh.write(text + "\n")


def tick(state_dir, hdir, t=None):
    """One round over the helpers folder: {"poke": [helpers the manager messages now], "stop": [helpers whose run it ends now]}."""
    out = {"poke": [], "stop": []}
    if not hdir or not os.path.isdir(hdir):
        return out
    t = t or time.time()
    w = read_json(os.path.join(state_dir, TICK)) or {}
    since = w.get("since", 0) if t - w.get("at", t) <= AWAY else t
    write_json(os.path.join(state_dir, TICK), {"at": t, "since": since})
    now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t))
    for n in sorted(os.listdir(hdir)):
        f = os.path.join(hdir, n)
        st = state(f, since, t)
        if st == "due":
            _put(f, "inbox.md", LINE % now, "a")
            _put(f, "poke", now)
            st = "listed"
        if st == "silent":
            _put(f, "silent", now)
            _put(f, "stop", now)
        if st == "listed":
            out["poke"].append(n)
        elif os.path.exists(os.path.join(f, "silent")) and not os.path.exists(os.path.join(f, "ended")):
            out["stop"].append(n)
    return out
