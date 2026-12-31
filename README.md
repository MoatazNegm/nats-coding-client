# coder-client: the coder client app (1.12.0, from the qnx-client app 1.4)

A client connects to the broker with the key file it got from the user, pins the broker's certificate authority
and the master's public key (both are inside the key file), announces its coded capabilities and repeats the
announce while connected (every announce is a new signed envelope), answers the broker's offers (`ready` when it holds fewer tasks than its capacity, by default when idle,
`busy` with the length of its queue), takes
tasks (only ones signed by the master), keeps its own first-in-first-out queue on disk, runs one task at a time (`QNX_CAPACITY`: more)
and sends signed results. A task with code (the client announces `repo`; git is in the image) names a PUBLIC temp git
repo: the client clones it at the signed commit, its runner works in it, the client scans the change and publishes it
as ONE commit in its OWN public result repo, and returns only that repo's name. This app is the `nats-role-client` skill (commit in `docs/SKILL-COMMIT`, full text in
`docs/SKILL.md`) made into a long-running service. The client makes NO key.


## Pokes, no bar for a drop, the lowest category first (1.17.2)

The user's rules of 2026-12-31, as the master has them since 1.17.59 and 1.17.60.
- **A client is barred from a slice only when the fix failed at the highest step of its ladder** (`records exhausted`). A
  master's `drop` ends the round like a `withdraw` and bars nothing; `barred.json` is no longer read or written, so bars
  of older versions are gone. A slice this client **gave up** (`giveup.json`, `records bar`) is not taken again, in any round;
  every other slice is. `records reopen --slice S` undoes it. `records seen` says `given_up` where it said `barred`; a task of
  such a slice is refused with `gave_it_up`.
- **Helpers are poked** after 15 minutes of work, and again 15 minutes after each poke they answered. No new line in
  `status.log` within 3 minutes: stopped; `records lost --cause silent` makes `next` ask for the new one one step up, never past
  the top. `records poke --helpers DIR` does one round (every `records wake` too) and names the helpers the manager has to
  message (`poke`) or end (`stop`). The manager never came: 13 minutes after the poke the line in the helper's inbox counts. A
  down time is no silence. The limit of 20 silent minutes is gone.
- **Of several open offers the lowest category is taken.** An offer that carries `"cat"` other than 1 waits up to 0.4 seconds
  for the others. Offers carry no category today: until the master and the broker send it, the first is taken, as before.
- **One client's `split` splits nothing**: texts only; the master cuts a slice when a second client failed it too.
Self-test: `tools/client_selftest_rules.py`.

## A source file with a word such as `password` in its name (1.17.1)

`ChangePasswordModal.tsx`, `resetToken.test.ts`: such a SOURCE file is no secret by its name, so its change is returned (before:
`secret_in_result`). The same rule as the master's 1.17.60. What is in it is looked at more closely instead: a password or
token written as a value (`password = '...'`) is refused, beside the content rules for every file. `passwords.txt`,
`secrets.json`, `.env`, key files and the lines of `result-deny.txt` are refused as before.

## A client on a master's host lets the other clients go first (1.17.0)

The user's rule. `QNX_YIELD_S` (seconds, default 0 = off; 600 on a host where a master also runs, never the cloud client):
an offer of a task is not answered until that long after this client first saw it offered. A free client elsewhere answers
at once and wins it; if nobody takes it, the broker offers the held task again at every announce and this client answers
when the wait is over. `QNX_YIELD_CAT1_S` (default 120) is the wait for an offer marked `"cat": 1`; offers carry no
category today, so such a task waits the full `QNX_YIELD_S` until the master and broker send it. Work already held is
not touched. The client cannot see the other clients' free places, so the wait is what enforces the rule.

## Customer data is never deleted (1.16.1)

The user's rule, in the skill and the coder and validator cards: customer data or files held in the database (Turso) or in
Dropbox are never deleted, whether by app code, a fix, a migration, a sync, a restore or an agent. Removal is a mark and the data
stays; a change that deletes such data is a critical fault. Repository files, temporary folders and temporary repos are not
meant. Texts only, the program works as in 1.16.0.

## After a down time the client asks what it still holds (1.15.1)

The user's rules of 2026-12-27 for the client's supervisor, its manager, the coder and the validator: after a usage limit, a
restart or a lost network nothing goes on from memory; the client asks the master for each task it held, drops what was
released and sends no result for it; a free client takes the next task at once; every step gives its start, finish and working
seconds. Texts only, the program works as in 1.15.0.

## Two tasks at once: the capacity (1.15.0)

`QNX_CAPACITY=N` in `config.env` (1 to 4, default 1; restart after a change) lets the client run N tasks at the same
time. It answers an offer while it holds fewer than N tasks (one offer in hand at a time, as before) and announces
itself again when a task starts and there is still room, so a waiting task is offered at once. Each task has its own
folder, repo, runner (gate), go-ahead, hand-over, deadline, records and result; the end, withdraw or failure of one leaves
the others running. Two rounds of one slice never run together. The masters' allowance still rules: set N no higher than
they allow. A `withdraw` with `over_capacity` puts the client back to one task at a time for 30 minutes. `records wake`
lists the tasks in work under `tasks` when there is more than one; `./app.sh queue`, `./app.sh check` and `status.json`
(`running`, `more`, `capacity`) show them. After a restart every task that ran comes first in the queue. With 1
everything is as before.

## Script first; the timed chores and the brief (1.14.0)

The client program does the supervisor's mechanical rules by the clock: the skill and program update every 2 hours
(`app-update`, `QNX_UPDATE_EVERY`; first 30 minutes after the start; `QNX_AUTO_UPDATE=0`: never), at once after the
master's `update` notice, no new task while an update waits, and the restart once no task is held
(`QNX_SELF_RESTART=0`: a brief item instead; a restart that did not happen within 10 minutes: a brief item). Small
faults found again and again count too: every 3 `minor` validations are one failure (`QNX_MINOR_AS_FAIL`), so
the ladder climbs and the client asks for smaller slices. What needs thinking goes
into the brief (`./app.sh brief`, `./app.sh brief done --id N`; the wake lists `brief:N`, again every hour while
open, and no longer `daily` while the chores run). The skill opens with the user's rule "script first": run the
script, never work the answer out, and write what you learn into the records through a script.

## Smaller slices when a higher model does not help (1.13.0)

`./app.sh next T` answers `split` once the coder failed validation `QNX_SPLIT_AT` times (3, or the ladder's number of
steps when it has fewer; `0` turns it off) on a slice, before it would answer `exhausted`: the supervisor gives up with `{"code": "split"}` and the gate sends the status `split`. The slice goes
back on offer to the other clients; the master cuts it into smaller slices when a second client failed it too.

## A dead helper uses no ladder step; an exhausted slice is left alone (1.12.3)

- `./app.sh records lost --slice S --step K --model M --effort E --cause CODE [--role coder|validator]`: a helper gave
  no result. No failure; `next` asks for the same step again.
- `records attempt` refuses a model or effort below the step (`below_step`); `records failure` refuses a coder that
  ran below it (`step_not_run`) and a no-result cause (`not_a_failure`); it records what `records usage` says ran.
- `./app.sh records reopen --slice S --step K`: gives back the highest failed step, only when its cause says no result
  or the coder that ran was below the step. The old rows move to the table `voided`.
- The offers of a slice the records name `exhausted` are never answered, so the broker does not assign it here. A
  master that already noted `exhausted` needs `./app.sh records reopen --slice S --cid CID` too (master 1.15.11).

## A device path is never renamed over (1.12.2)

A write to a path that is a device or a pipe (`records totals --out /dev/null`, a state or pid file that links to it) goes into the device; before, the temporary file was renamed over it and `/dev/null` became a plain mode 600 file (`git fetch`: "bad config line 1 in file /dev/null").

## The coder rules (coder client 1.5.0)

- **Only a free client competes.** The broker offers each task of the coder master to every capable client. This
  client answers an offer only when it is free (nothing runs, nothing waits, no other offer in hand; 1.15.0: fewer
  tasks held than `QNX_CAPACITY`); the first free
  client that answers wins the task. A busy client does not answer at all (`QNX_READY_ONLY=1`, the default), so the
  broker never queues a task on it; when no client is free the task waits at the broker, and this client announces
  itself at once when it has finished a task, so a waiting task is offered again straight away. `QNX_READY_ONLY=0`
  answers `busy` as the qnx-client app did.
- **The answer is a pull request** (`QNX_REPLY=pr`, the default) to the master's temp repo. On GitHub
  `QNX_PR_CMD=examples/pr-github.sh` forks the temp repo into this node's account (its own token file
  `QNX_GIT_TOKEN_FILE`, mode 600), pushes the one result commit as a branch of the fork and opens the pull request;
  the fork is removed by `QNX_UNPUBLISH_CMD` when the master says it has the change. In the lab (no `QNX_PR_CMD`, the
  master's temp repo a local path or a `git daemon` with receive-pack) the commit is pushed as `refs/pull/N/head`.
  The signed result names only `{url: the master's temp repo, ref: pull/N/head, head: COMMIT}`. `QNX_REPLY=repo`
  publishes this client's own result repo as before.
- **New release hash.** `tools/client.py` changed, so the release hash in a contributor's key file must be the coder
  client's: `./install.sh` prints it (or `python3 tools/client.py release-hash`).

## Coder client 1.6.0: keeping the channel open, the supervisor's tools

- **The master's new notices** (signed by the master or its delegated standby, as every notice): `alive` (the master is
  up; it names no task, `task_id` ""), `received` (a result reached the master), `go` (the go-ahead to code a claimed
  task), `reject`, `answered`, `drop`, `warn_loop`; a notice may carry one short `code`, nothing else. Every accepted
  notice (the old ones too) is kept as its signed envelope in `<state>/notices/<task_id>.jsonl` (`_master.jsonl` for
  `alive`), mode 600. `alive` writes `<state>/master_seen.json {"last_alive": T}` and sends again every result the
  broker took more than 10 minutes ago that the master never confirmed (no `received` and no receipt since; the master
  counts only the first copy). `received` writes `tasks/<id>/received.json {"received_at": T}`, `go` writes
  `tasks/<id>/go.json {"go_at": T}` (only for a task this client holds). `drop` stops the
  task like a withdraw. `reject`, `answered`, `warn_loop` are only recorded:
  the client supervisor acts on them.
- **`./app.sh status TASK_ID CODE`**: the client supervisor's status code, signed and sent by the running client
  (claim, ack:reject, ask:N, drop:ambiguous, exhausted, appeal:REASON, claim_timeout, p:ROLE:mN:eN:STEP:aN; nothing
  else). `./app.sh status` alone is still the service status. **`./app.sh notices [TASK_ID] [--last N]`**: the
  recorded notices, decoded. **`./app.sh health`**: one JSON line (client_running, connected, registered,
  last_alive_ago_s, master_down after 65 minutes with no alive, broker_down after 5 minutes not connected or not
  registered). **`./app.sh records ...`**: the supervisor's own records by slice ID (`tools/client_records.py`,
  `<state>/records.sqlite`).
- The client announces `coder-1.6`. **New release hash**: `tools/client.py` changed and `tools/client_records.py`
  and `tools/client_selftest16.py` are new, so the release hash is new: a key file that names the 1.5.0 hash
  (`client_release_sha256`) is refused (`release_mismatch`) until the user puts the 1.6.0 hash into it
  (`./install.sh` prints it, or `python3 tools/client.py release-hash`). The go-ahead gate below changed
  `tools/client.py` again and added `tools/supervisor_runner.py` and `tools/client_selftest_gate.py`: the 1.6.0 hash is
  the one `release-hash` prints for this release, not one taken before the gate.
- **The go-ahead gate** (`tools/supervisor_runner.py`): no coder starts before the master's `go`. Set
  `QNX_RUNNER="python3 tools/supervisor_runner.py"`, `QNX_FIXER=off`, `QNX_TASK_TIMEOUT=21600` (6 hours) and, if you
  like, `QNX_SUPERVISOR_CMD` (your command that wakes the supervisor: `CMD TASK_ID HANDOFF_PATH`; the client hands it
  to the runner; never required). For each task the gate checks the slice in the records (`exhausted`: the status
  `exhausted`, no claim), records `claim` and sends the status `claim` (the request files of `./app.sh status`), and
  waits for `tasks/<id>/go.json`: `claim` again every 10 minutes while the master is up; 30 minutes with no go:
  `claim_timeout` (recorded, sent) and the task ends with NO result, which counts as no failure; while the master is
  down (`health`: no `alive` for 65 minutes) it waits up to the hard limit, and when the master is back it claims again
  at once and the 30 minutes start again. A withdraw or drop makes the client stop it at once. On go it writes
  `tasks/<id>/handoff.json` `{task_id, slice, round, repo_dir, base, go_at, task_dir, run, deadline, seen}`, runs
  `QNX_SUPERVISOR_CMD` and waits for the supervisor's answer in the task directory: `result.json`
  `{"outcome": "pass", "steps": [], "findings": []}` (the client then scans the change and opens the pull request, as
  for any runner) or `giveup.json` `{"code": "exhausted" | "drop:ambiguous"}` (that status is sent; no result). Any
  other answer: `runner_failed`, nothing published. A run after a restart with `go.json` there claims no more and
  hands over afresh (stale `handoff.json`, `result.json`, `giveup.json` are removed: the repo is cloned anew).
  The client side: a runner may end a task with no result by `tasks/<id>/refused.json {"code": C}` and exit 0
  (C: `claim_timeout`, `exhausted`, `drop:ambiguous`, `given_up`, `not_reproducible`, `split`); the task is then done as `refused`, nothing is sent
  or published. The runner gets `QNX_TASK_TIMEOUT` and, when set, `QNX_SUPERVISOR_CMD`. Its log: `tasks/<id>/runner.log`.
- **Supervisor skill**: the AI agent behind this node follows `skills/client-supervisor/SKILL.md` (its subagents' rules cards in `references/cards/`; documents only, the release hash is unchanged).
- **Done stats** (the master keeps them for insight and reports): with every finished change the client tells the
  master the model, effort, total context and total coding time of the slice, as ONE status code
  `done:m<MODEL>:e<EFFORT>:k<KTOKENS>:s<SECONDS>` (model and effort names `[A-Za-z0-9_.-]`, no `:`; `k` = total
  context in thousands of tokens, rounded up, `s` = total working seconds, both whole numbers from 1; at most 64
  characters). The totals cover every subagent run (coder, validator, retries, a reused coder's fix pass) of every
  round of the slice on THIS client; model and effort are the highest used, by the ladder (model number, then effort
  number). The supervisor records each run when it ends, `./app.sh records usage --slice S --round N --role ROLE
  --model M --effort E --mn N --en N --tokens N --seconds N`, and never adds anything up itself:
  `./app.sh records totals --slice S [--out FILE]` gives the totals and the code (`--out` writes
  `{"model", "effort", "ktokens", "seconds"}` whole). Before `result.json` the supervisor writes
  `<task_dir>/done.json` with `records totals --slice S --out <task_dir>/done.json`; the gate checks it (else it takes
  the totals from the records itself) and sends the `done:` status right before it ends with the pass. No stats at all:
  the pass still goes, and the master asks. **`done_ask`** (a new notice, `code` = the ask number 1..5): the master has
  no valid done stats for a task; it is recorded (`./app.sh notices T`) and the supervisor sends the status again by
  hand: the `code` of `./app.sh records totals --slice S`, then `./app.sh status T CODE`. The master asks 5 times, 10 minutes
  apart, then records the defaults (10k tokens, 3 minutes, model and effort `unknown`). The release hash changed again
  (`tools/client.py`, `tools/client_records.py`, `tools/supervisor_runner.py`, the self-tests): use the hash
  `python3 tools/client.py release-hash` prints for this release.

## Quick start A: container (the lab does exactly this, see `../README.md`)

```
cd /home/qnx/nats-apps && ./lab-up.sh
docker exec nats-client1 ./app.sh status          # ... verdict: UP
docker exec nats-client1 ./app.sh whoami          # public key, cid, broker address (never the seed)
docker exec nats-client1 ./app.sh connect-test    # PASS: connected and accepted: cid ... (authority pinned, ...)
docker exec nats-client1 ./app.sh queue           # in progress / queued / done
```

The container runs `./app.sh run` (foreground): start, start again when the client ended, stop on `docker stop`
(the client then tells the broker that it leaves). A key that is not in the master's list is refused by the broker:
the app is DOWN and tries again (the wait doubles from `QNX_APP_RETRY` up to `QNX_APP_RETRY_MAX`), and gets UP by
itself once the master listed the key. Mounts: `/etc/qnx/config.env` (read-only), `/keys/key.json` (read-only,
mode 600), `/data` (state and logs, `/data/client`). Nothing is baked into the image.

Inside a container `./app.sh restart` restarts the services in place (the supervisor starts them again);
`./app.sh stop` ends the supervisor and with it the container: use `docker stop` and `docker start` for that.

## Quick start B: on a host (no container)

```
cd client
cp config.env.example config.env     # fill QNX_HOME, QNX_KEY_FILE (from the user, mode 600), QNX_CAPS; QNX_NS_PID_FILE= (empty) for a broker on a real address
./app.sh install
./app.sh setup                       # checks the key file and proves the connection
./app.sh start && ./app.sh check     # RESULT: PASS (start) / RESULT: PASS (check)
```

The key file comes from the user of the master node; the client makes none. The broker lets the client in only
after the master listed its public key (`./app.sh whoami` prints it): at the master `./app.sh keylist add U...`,
then `./app.sh keylist send`. For a lab client the master makes a throwaway key file with `./app.sh clientkey NAME`
(master README, quick start B). Until the key is listed `setup` and `start` say that the key is refused.

## Commands (`./app.sh ...`)

| Command | Does |
|---|---|
| `install`, `setup` | one-time steps |
| `start`, `stop`, `restart`, `status`, `check`, `run`, `logs [N]`, `selftest`, `version` | the service (as in the broker app) |
| `queue` | the client's own queue |
| `whoami [KEYFILE]` | PUBLIC key, cid, broker address of a key file |
| `connect-test [KEYFILE]` | one connection with the key file: PASS when the broker accepts the key |
| `result TASK_ID --repo OWNER/NAME [--outcome pass\|fail\|blocked\|error] [--note TEXT]` | (1.2.0, a fixer) the signed result of a task that waits for its fixer; for a task that is done already (e.g. passed by the runner) a LATER result that names the fix repo. Exit 0 = acknowledged by the broker (or kept in the outbox), 2 = refused (`bad_fix_repo`, `bad_note`, `unknown_task`, `nothing_new`, `runner_busy`, `no_fix_repo`). (1.2.1) The FIRST result of a task by its fixer names the fix repo when it is a pass (`no_fix_repo` otherwise); `--outcome fail|blocked|error` may leave `--repo` out, then `--note` says why. (1.2.2) Without `--outcome` the first result is a pass; a LATER result keeps the outcome the task has (the last one sent: `outcome blocked (kept)`), so a note alone never turns a result into a pass; a later `--outcome pass` of a task that ended fail/blocked/error names its fix repo (`no_fix_repo`); `no_outcome` when the task has no outcome to keep (a task the master withdrew; sheet X5-07). A later pass without `--repo` is taken when an earlier result of the task named a fix repo already (that repo counts; the master's follow-up then names no repo). A result with `--outcome` on a withdrawn task is sent and the master refuses it (`not_open`, a rejected receipt) |
| `progress TASK_ID TEXT` | (1.2.0, a fixer) one short line about the work: sent at once and kept as the answer to the master's `ask-progress` |
| `status TASK_ID CODE` | (1.6.0, the client supervisor) one signed status code of the agreed forms; exit 0 = acknowledged by the broker, 2 = refused (`bad_status_code`, or by the broker), 3 = not sent (the client does not run, or the broker did not answer: send it again) |
| `notices [TASK_ID] [--last N]` | (1.6.0) the master's notices this client accepted, decoded data only, one JSON line each (a session's passwords are not printed) |
| `health` | (1.6.0) one JSON line: `client_running`, `connected`, `registered`, `last_alive_ago_s`, `master_down`, `broker_down` (null when the client does not run); (1.12.0) with several brokers also `brokers` (each one), and `broker_down` only when NO broker is up and registered |
| `brokers list\|add tls://HOST:PORT\|remove tls://HOST:PORT\|refresh` | (1.12.0) the list of brokers this client connects to, all at once: see "Independent brokers (1.12.0)" |
| `records seen\|attempt\|failure\|exhausted\|lost\|reopen\|bar\|done\|event\|query\|usage\|totals ...` | (1.6.0) the client supervisor's records keyed by slice ID: one JSON line each (`tools/client_records.py --help`); `usage` one subagent run's tokens and seconds, `totals` the slice's done stats and its `done:` code |

### A fixer behind the client (apps 1.2.0)

A task that carries a file `FIX.md` (in its files, or at the top of its temp git repo) is NOT given to the runner (`QNX_FIXER=auto`, the default; `all` = every task,
`off` = the runner always). It stays in progress (`queue`: `in progress: t-... (waits for the fixer's result ...)`;
offers are answered busy) until the fixer sends `./app.sh result t-... --repo OWNER/NAME`, or the master withdraws it; a
restart keeps the wait. The fixer reads the task from `$QNX_STATE_DIR/tasks/<id>/files/` (what came over NATS).
Only a NAME travels, always with its host and owner: `https://HOST/OWNER/NAME` (the fixer types `OWNER/NAME`, the
host is `QNX_FIX_HOST`, default `github.com`; a bare `NAME` takes `--owner OWNER` or `QNX_FIX_OWNER`, else it is
refused `bad_fix_repo`; no user, password, port or query; 1.2.1: the broker and the master take ONLY the form `https://HOST/OWNER/NAME`, and a fix repo kept by an older client as a bare `NAME` or `OWNER/NAME` is qualified with `QNX_FIX_OWNER` / `QNX_FIX_HOST` or left out of the progress status, never sent to be refused), and one
line of text (`--note`, at most 300 printable characters, no key-like text): never code. The commands hand the
request to the RUNNING client (request files in `$QNX_STATE_DIR/requests`), which signs and sends it on its own
connection. The master asks `ask-progress`: the client answers with a signed status `progress` (phase
`waiting_fixer|running|queued|done`, the fixer's last line, or "working, no result yet"). The `result_hash` of a
result covers the fix repo name and the note too (two later results with another repo have another hash); the
master compares only outcome, steps and findings between two results of one task.

## State (all under `QNX_STATE_DIR`, restart-safe)

`state.json` (queue, task at work, done, results not yet acknowledged), `status.json` (connected, registered,
announces; 1.6: `started`, `down_since`), `seq.json` (sequence numbers never go back), `tasks/<id>/` (task.json,
files/, result.json; 1.6: `sent-result.json`, `received.json`, `go.json`, `done.json`), `receipts/`, (1.6) `notices/`,
`master_seen.json`, `poke-tick.json`, `records.sqlite`, `client.log` (connect, announce answer, task taken / started /
done, reconnect), `app.log`; (1.12.0) `brokers.json` (the working copy of the broker list), in `state.json` the broker
of every task (`tasks.<id>.broker`, `done.<id>.broker`) and of the masters' chat messages (`chat_from`), in
`status.json` `brokers` (each broker connected / registered).
A task cut off by a restart runs again first; a finished task is never run twice.

`status.json` is what the RUNNING client wrote last (`pid`, `written` = the clock of that write). Every run writes
`connected: false, registered: false` first, before it asks the broker. After a `kill -9` / `docker kill` nobody
corrects the file: `./app.sh status` and `./app.sh check` therefore test the pid first, and who is registered is
read from the BROKER's register (`docker exec nats-broker ./app.sh show register`; `../lab-status.sh` and
`../lab-up.sh` do that), never from this file alone.

## What the client refuses (sheets C6, B9, M7, S1)

- A task or a note that does not carry the MASTER's signature (the master's public key is in the key file): the
  answer is `refused` with a code, nothing is queued, `client.log` says `task refused <code>` / `refused notice <code>`.
  The broker cannot make up a task; a task changed on the way is refused too.
- A broker whose certificate is not from the authority in the key file (`ca_pem`): no connection.
- Terms: with `QNX_TERMS_FILE` the client announces the sha256 of that text; the broker registers it only when the
  master's key list carries the same hash (else `NOT registered, code terms_mismatch` in `client.log`).
- One connection per key: a second connection with the same key file closes the older one (the client connects
  again by itself; never run two clients with one key file).
- A black-box task (`needs` holds `k1`; the client announces `k1` in `QNX_CAPS`): the client waits up to
  `QNX_SESSION_WAIT` seconds for the master's session note, then its runner reaches the session instance through
  the broker at `$QNX_BRIDGE_URL`; without a session the result is `blocked` with the finding `no_session`.

## Tasks with code (the tag `repo` in `QNX_CAPS`)

- Clone only from `QNX_REPO_ALLOW` (URL prefixes; default `https://,ssh://,git://`; the lab names the master's host
  `git://172.31.250.20/`), at the commit the signed task names; `repo not taken T repo_url_not_allowed` and a
  `blocked` result otherwise (sheets G2).
- The runner's change is scanned BEFORE anything is published (the same deny list as the master's slice scan, by name
  and content, no links): `result repo not made T secret_in_result` / `link_in_result`, the result is `error` with
  that code, nothing is published. No change: `result T no repo (the runner changed nothing)`.
- The result repo: ONE commit on the task's commit, in `QNX_RESULT_ROOT` (default `<state>/result-repos`), read by the
  master under `QNX_RESULT_URL_BASE` (lab: this client's own git daemon, `git://<its address>/`); on a real node
  `QNX_PUBLISH_CMD` names the shipped `examples/publish-github.sh` with the client's OWN token file
  (`QNX_GIT_TOKEN_FILE`, mode 600, never printed, never given to the runner). Kept `QNX_RESULT_KEEP_DAYS` days.
- LAB ONLY: `QNX_LAB_GIT_DAEMON=DIR` makes `app.sh run` keep a read-only `git daemon` for DIR (the lab stand-in of
  a public git host; `./app.sh status` names it).

## Runner

`QNX_RUNNER` = your program, called as `CMD <task_dir>`; it writes `<task_dir>/result.json` with coded fields only.
Empty = the sample runner. The runner gets a MINIMAL environment: PATH, HOME, LANG and a few more (`RUNNER_ENV` in
`tools/client.py`), the QNX_* values of its task (`QNX_TASK_ID`, `QNX_TASK_DIR`, for a task with code `QNX_REPO_DIR`,
`QNX_REPO_BASE`) and the NAMES listed in `QNX_RUNNER_ENV`; a name that looks like a credential there is warned about
in `client.log` (sheets E1). LAB ONLY: `tools/lab_runner.py` reads its switch files at each task from
`QNX_STATE_DIR` (the lab names it in `QNX_RUNNER_ENV`): `lab-sleep` (seconds per task), `lab-outcome`, `lab-edit`,
`lab-no-edit`, `lab-big`, `lab-link`, so a lab can make a client busy or change its work without a restart.
(coder 1.6) The coder runner is `tools/supervisor_runner.py`, the go-ahead gate in front of the client supervisor (above).

## Size rule (1.3.0)

Version 1.3.0 of the master and the client follows the user's rule: the broker takes no large message from the
master or a client, and no message carries more than 50 KiB of file content; a larger file goes by a temp git repo
that the other side downloads, and the repo is deleted once the other side confirmed it got it.

- **Inline** (through the broker): a task file of at most `INLINE_MAX` = 50 KiB, in exactly ONE chunk.
- **Files repo**: a task with a larger file names a temp git repo of the master in its signed task:
  `files_repo {url, ref, files[{name, sha256, bytes}]}` (it carries the tag `repo`: the client needs git). The
  client fetches it like a task's temp repo (the allow list `QNX_REPO_ALLOW`, git without any credential), checks
  every file's size and sha256 against the signed task, puts the files beside the inline ones
  (`tasks/<id>/files/`, where the runner and the fixer read them) and sends the master the signed status
  `files_received`. Any mismatch: the task ends `blocked` with the finding `files_fetch_failed` and nothing of the
  files repo is used.
- **Who deletes which repo, when**: the master deletes its files repo once this client confirmed (`files_received`)
  or its result came, or the task was withdrawn, refused or expired. This client deletes its OWN result repo
  (local, and on its git host with `QNX_UNPUBLISH_CMD`, e.g. `examples/unpublish-github.sh`) as soon as the master
  sends the signed notice `repo_received {task_id}` (the master fetched it). The local result repos older than
  `QNX_RESULT_KEEP_DAYS` still go too.
- **Sessions**: the bridge never sends an HTTP body larger than 50 KiB: it answers status **413** with the short
  code `body_too_large` instead; an application's answer larger than 50 KiB comes back from the session instance
  as 413 `body_too_large` too.
- **MSG_MAX** = 96 KiB: the client never sends a message larger than that as it is encoded (`too_large`). A result
  whose steps and findings would make it larger is cut to fit, findings first, from the end, and carries the
  finding `result_cut`; the runner's whole result stays in `tasks/<id>/result.json` on this node. (The simplest
  safe way: the result repo is published before the result is made, so nothing is added to it.)

**What if my channel is on a shared (multi-tenant) broker?** Nothing changes for the master or the client: they need
only the broker URL and their own keys; the broker keeps each channel in its own account.

## Standby master (DR, 1.4.0)

Nothing to set up. The key file still names the primary master. When the primary signs a delegation note for its
standby, the client keeps it (`delegation.json` in the state directory, the highest serial wins, an empty key
revokes) and then takes tasks and notices the standby signs. Without a valid note it refuses them
(`not_delegated`). The client announces `qnxc-1.4`. Protocol: `references/protocol.md` section 12.

## Tests

Self-test: `./app.sh selftest` (1.6: `tools/client_selftest16.py`, and `tools/client_selftest_gate.py` for the go-ahead
gate: a real client with the gate as its runner, short times, about 20 s; 1.12.0: `tools/client_selftest_brokers.py`,
see "Independent brokers (1.12.0)"). Sheets (features C1-C6, G2, E1; S1 sessions, B9 one connection per key, M7 terms; Q1-04 runs quick start A of this file as written): `../sheets/INDEX.md`, results `../sheets/RESULTS.md`.

## The supervisor's skill update (1.6.1)

`./app.sh skill-update` (daily, by the client supervisor) takes ONLY `skills/client-supervisor/` from this checkout's
branch, never `tools/`. `--check` only looks; `--reset` puts the folder back. A skill whose `requires-app` names a
newer VERSION is skipped.

## The key no longer pins a release; the app update (1.6.2)

- **One key file for good.** The key file is the client's identity only. Its `client_release_sha256` is ignored (old
  key files still load) and `user_keytool.py` writes it empty. An app update never needs a new seed, cid or key-list
  entry.
- **The master checks the release instead.** The client announces `coder-1.6:<first 32 hex of its release hash>`
  (the broker passes the code on unchanged). The master accepts the last 5 releases of this repo's branch
  (QNX_CLIENT_REPO on the master). An older or unknown release gets no go-ahead and one `update` notice: the client
  writes `update_needed.json` for its supervisor.
- **`./app.sh app-update`** (daily, and on an `update` notice, by the supervisor): the skill update first, then this
  clone moves fast forward to its branch's newest commit (`APP_UP_TO_DATE`, `APP_UPDATED OLD..NEW`: restart the
  client, `APP_SKIPPED CODE`). In a container whose app folder is the host clone mounted read-only, the host runs
  `scripts/app-update.sh client-supervisor STATE_DIR` and restarts the container.
- **Helpers through files**: a supervisor that runs as a subagent asks its manager for helpers through
  `helpers/<ID>/` in its state folder; the manager follows `skills/client-supervisor/MANAGER.md`.

## The supervisor wakes only when needed (1.6.3)

- The client supervisor no longer runs all the time. Its manager starts it for one pass when
  `./app.sh records wake --helpers HELPERS` exits 0, and the pass ends when the work in front of it is done. So it
  costs nothing while nothing happens.
- The manager runs that check at once when something changes in the client's `notices/` or `tasks/` folders or in
  the helpers folder (a file watch; it never reads those files), every 10 minutes by a timer, and right after each
  run. One run at a time.
- The check wakes the supervisor for: a new hand-over (`handoff`); a new notice from the master, the routine `alive`
  left out (`notices`); a helper that ended, was silent or was never started (`helpers`); the broker or the master gone
  down (`health`); the 30-minute progress status while a task is in work (`report`); the daily update (`daily`).
  It prints codes only.
- The coder and the validator are always helpers through files now, so they keep working between passes. Rules:
  `skills/client-supervisor/SKILL.md` section 2 and `MANAGER.md` section 1.

## Updates in a container (1.6.4)

- The container runs the HOST clone, mounted read-only over the app folder. Updates run on the host, never inside:
  `<clone>/scripts/app-update.sh client-supervisor <skill state folder>`, then `docker restart` on `APP_UPDATED`. The
  manager does this once a day (`skills/client-supervisor/MANAGER.md` section 4); a supervisor with no manager does it
  on the host itself (SKILL.md section 0).
- Inside the container the scripts now say why they did nothing: `APP_SKIPPED read_only` (the mounted clone) or
  `not_a_checkout` (the image's own copy), each with the host step. They also read a clone owned by another user
  (git's safe.directory).

## A problem that does not happen (1.6.6)

When the coder finds that the problem in the task does not happen and no code is needed (`NOT_REPRODUCIBLE`), the
supervisor makes sure once: a new coder one step up the ladder tries again, told nothing of the first one's finding.
Still not reproducible: it gives up with `not_reproducible` (`giveup.json`); the gate sends that status and the task
ends with no result. The master then offers the slice to other clients, never to this one again, and closes it as
"no fix needed" when no other client is left.

## An active standby is followed like the primary (1.6.5)

- A client follows a standby master only with the primary's signed delegation note. When the primary never signed
  one (it may be down for good), an active standby was refused (`not_delegated`), so no task moved.
- Now, with no valid note, the client follows the standby key that the broker names in its answer to every announce
  (broker 1.4.2; kept in `standby-broker.json` in the state folder). The broker takes that key only from the primary
  master's signed request or from the broker's owner. A valid note still wins, and a note that revokes the standby
  too. Nothing to set up on the client.

## Independent brokers (1.12.0)

Replaces "Brokers in turn" (1.11.0) and "Several brokers" (1.10.0): no more one connection that goes round the
brokers, no list learned from a dispatcher, no network of brokers. Each broker is a standalone broker (broker 1.9.0
without `net`, its own tenant with the same master keys) with its OWN dispatcher; there is no link between brokers.

- **All brokers at once.** The client holds one live connection to EVERY broker of its list and listens on all of them.
  The list: the key file's `broker_url` first (alone when the list is empty or cannot be read), then the shared list,
  at most 9 brokers in all (the repo's list holds at most 8; entries over the bound in a list edited by hand are not
  used and are logged, and `brokers list` names them under `left_out`).
- **One broker, one entry.** An address is taken in one spelling: the host in lower case, without a trailing dot, the
  port without leading zeros (`tls://LOCALHOST.:04222` is `tls://localhost:4222`), so the same broker written two
  ways is one entry (also for `brokers add`: `duplicate`; `brokers remove` takes any spelling). An entry that is the
  same broker under another name (an IP address for its name, a DNS alias) is found after connecting: its NATS server
  id is the one of another entry's live connection. Then it is closed and parked, not connected twice. The broker keeps
  one connection per key and closes the older one, so two connections would close each other for ever. The log says
  once `... is the same broker as ... not connected twice`, and `status.json` gives that as its `error`. It stays
  parked while the other entry is in the list; a task taken through it goes through the other's connection. Which of
  the two stays depends on which connects first. Expect one or two `client.duplicate` events at the start, then none.
- **The shared list** is a file in a PRIVATE GitHub repo, read through the GitHub contents API at the start and every
  `QNX_BROKER_LIST_EVERY` seconds (default 300): `QNX_BROKER_LIST_REPO` (default `MoatazNegm/qnx-broker-list`),
  `QNX_BROKER_LIST_PATH` (default `brokers.json`), `QNX_BROKER_LIST_REF` (default `main`), `QNX_GIT_API` (default
  `https://api.github.com`; the token goes only to https or to this node's own loopback). The file is
  `{"brokers": ["tls://HOST:PORT", ...]}` (or a JSON list), or one `tls://HOST:PORT` per line (`#` comments); a bad
  entry is left out and logged. Its working copy is `$QNX_STATE_DIR/brokers.json`; when GitHub cannot be read the
  last good copy stays (logged once with the reason: `no_token`, `token_refused`, `not_found`, `unreachable` ...).
  A `brokers.json` without `source` (the list a 1.10/1.11 client learned from a dispatcher) is ignored.
  `QNX_BROKER_LIST_REPO=` (set and empty) turns the repo off; then a hand-made
  `{"source": "local", "brokers": [...]}` is used as it is.
- **The token** is the GitHub token the node has already (`QNX_GIT_TOKEN_FILE`, the file of `examples/pr-github.sh`;
  never printed, never in a URL or a log), or a separate read-only one (`QNX_BROKER_LIST_TOKEN_FILE`). To READ a
  private repo a classic token needs the scope `repo` (`public_repo`, enough for the pull requests, is NOT) and its
  user must be a collaborator of the repo; a fine-grained token must belong to the repo's owner with Contents read
  (write for `add` / `remove`). A token that may not read it is not an error of the client: it runs on the last good
  copy (or on the key file's broker alone) and logs `token_refused` / `not_found`.
- **A changed list** takes effect without a restart: within 5 seconds of a change of the working copy a new broker gets
  its connection, and a removed one is told `leave` and closed. Every change is logged ("broker list changed ...").
- **Safety.** Every broker must show a certificate of the authority the key file pins, with its own name; nothing is
  sent before the TLS handshake (a broker's key challenge is signed only inside it). A wrong or hostile entry is only a
  connection that fails ("not reached: CERTIFICATE_VERIFY_FAILED"), retried with a back-off, never in the way of the
  others. The list is bounded (9 in all, 8 in the repo).
- **Each connection** has its own reconnect (the NATS client's own tries, about one a second for a minute, then a
  back-off of 2 s doubling up to 60 s), its own error / disconnect / reconnect callbacks, its own subscription to
  `qnx.c.<cid>.down.*` (the client's one handler, told the broker), its own announce every `QNX_ANNOUNCE_INTERVAL` and
  its own registered flag. A broker that refuses this key (its tenant does not list it yet) is closed and tried again
  every minute; only when EVERY broker refuses it does the client stop (`key_refused`, exit 4), as it did with one.
  The same check runs on both paths: when a live connection is refused (`Authorization Violation` 3 times in a row)
  and when the session opens the connection again after the NATS client's own tries are used up (3 refusals in a row,
  2 s apart). So one broker alone that is away for longer than a minute and then refuses the key stops the client, as
  1.11 did. An entry parked as the same broker as another does not count. The start fails (exit 4) only when no broker
  of the list can be connected.
- **Busy as a whole** (decision B): one capacity (`QNX_CAPACITY`, default one running task), one queue and one offer in hand for ALL brokers. While a task of
  broker X is in hand (or X's offer is answered ready) no other broker's offer is answered, so that broker holds its
  task. When the offer in hand ends with no task, the brokers passed over meanwhile get an announce at once; when a task
  ends, every broker does. With several brokers, a `grant` that is not for the offer in hand (another `q`, or the same
  `q` from another broker) is refused (`{ok: false, code: not_ready}`; logged `grant ... refused: not for the offer in
  hand`) while a task runs or waits here, or another offer is in hand. A late grant of one broker would otherwise queue
  a second task beside another broker's. That dispatcher counts the grant as unanswered and offers the task again; the
  client is registered there again by its next announce. A `round_robin` grant with `QNX_READY_ONLY=0` (the old
  "queue it" rule) and a grant to a free client are taken. One broker alone takes every grant, as 1.11 did.
- **A task stays on its broker** (decision A): the broker a task came from is kept in its record in `state.json`
  (restart-safe) and every message about it (claim and every status, progress, `files_received`, the result and a
  later result, the session bridge) goes through THAT broker. While it is down the message waits (`./app.sh status`
  exit 3 and sent again by the client; a result stays in the outbox) and goes when that broker is back; never through
  another broker (its dispatcher never offered the task). The same task given again by another broker (the master
  dispatched it anew) lives there from then on. A task taken before 1.12.0 names no broker: the first broker up.
- **Chat** (decision D): an answer goes back through the broker the master's message came from (another dispatcher
  refuses it, `unknown_re`); a question about a slice through that task's broker.
- **Announce and leave** go to every broker, each its own new signed envelope. The standby key and the further masters
  named in the announce answers: the first broker of the list that names them counts.
- **status.json / health:** `brokers` names each broker (connected, registered, announces, code, error, down_since);
  `connected` = any broker, `registered` = any broker connected and registered. `./app.sh health` with several brokers
  adds `brokers` (each with its own `broker_down`); the overall `broker_down` is true only when NO broker was up and
  registered for 5 minutes. `./app.sh check` prints one INFO line per broker.
- **One broker alone** (an empty list): everything as before.
- **Signing and replay.** One key and one sequence store (`seq.json`) for every connection. The sequence grows over all
  envelopes of this client, so each dispatcher, which sees a part of them, sees it grow too; each dispatcher keeps its
  own replay notes; the same envelope never goes to two brokers (announce and leave are signed anew for each). The
  master's messages (notices, chat) are checked by their nonce, never by a sequence, so they may come through any
  broker. Nothing changes at the broker. The MASTER must not demand a growing sequence across brokers for the client
  envelopes the brokers pass on (statuses and results of one client come through several brokers, each in its own
  time): it checks them by nonce and expiry, or keeps the sequence per broker.

`./app.sh brokers ...` (tools/client_brokers.py, one line of JSON; exit 0 done, 2 refused, 3 not done):
- `list`: the working copy, the repo copy (or why it could not be read), the brokers in use, and each connection when
  the client runs.
- `add tls://HOST:PORT` / `remove tls://HOST:PORT`: change the repo's list through the contents API with the file's
  sha (a change made meanwhile gives a conflict: the file is read again and the change made again on it, so no other
  entry is lost; 5 tries), one commit `brokers: add URL` / `brokers: remove URL`, the file's own form kept (JSON with
  its other keys, or plain lines with their comments). Refused: `bad_url` (BROKER_URL_RE, port 1..65535),
  `duplicate` (in any spelling), `not_listed`, `list_full` (8 entries: with the key file's broker 9 in all). Then the working copy is renewed and the running client follows within
  seconds; every other app at its next read.
- `refresh`: read the repo now and renew the working copy.
A supervisor adds a broker after it was created with `./app.sh brokers add tls://HOST:PORT`
(skills/client-supervisor SKILL.md section 9).

Tests: `tools/client_selftest_brokers.py --dir DIR` (part of `./app.sh selftest`). Part A needs no broker: the list,
the settings and the token's rules, the GitHub contents API against a local fake (refresh, last good copy, add /
remove with a conflict, the bound, the spellings of one broker), the routing with a fake connection per broker (busy
rule, a task on its broker, a broker down, chat, announce to all, health), and the fixes after the review: a grant
that is not for the offer in hand, the one "every broker refuses" check driven through the real `session_loop`, and an
entry parked as the same broker. Part B runs with `--server-bin NATS_SERVER --broker-tools
BROKER_APP/tools` (or `QNX_TEST_SERVER_BIN` / `QNX_TEST_BROKER_TOOLS` for `./app.sh selftest`): THREE local standalone
brokers under one authority and a hostile TLS endpoint, the test as master on each, a real client: offers from two
brokers, the busy rule, a task on its broker, a broker down and back, the list re-read from the fake GitHub,
`./app.sh brokers add / remove`, a chat answer back through its broker, and leave to every broker. Then:
- one broker alone, as before;
- one broker written three ways (localhost, 127.0.0.1, LOCALHOST): no loop of `client.duplicate`;
- one broker alone with its key removed while connected, and again while it is out of reach for longer than the NATS
  client's tries (lowered with `QNX_TEST_RECONNECT_TRIES=2` and a TCP relay in front of the broker, the reviewer's
  run C3): exit 4 both times;
- one broker refusing the key while two accept, then all three refusing: exit 4.
The steps for one broker alone check only what 1.11 shows too, and they pass with the 1.11 `client.py`. In a throwaway
container (the client image has git and the python libraries; the nats-server binary from the broker image):
`docker run --rm -v <client clone>:/src:ro -v <broker clone>:/broker:ro -v <dir with nats-server>:/opt/testbin:ro
-e QNX_PYLIB=/opt/qnx/pylib --entrypoint bash coder-client-mc:1.11.0 -c 'cp -a /src /tmp/c && cd /tmp/c && python3
tools/client_selftest_brokers.py --dir /tmp/t --server-bin /opt/testbin/nats-server --broker-tools /broker/tools'`.

## Talking with the masters (1.8.0, broker 1.7.0, master 1.10.0)

`./app.sh chat ...` (tools/client_chat.py): any master may write to this client (talk, ask, do); the program checks
the master's signature, keeps each message once (`chat-in.jsonl`, mode 600) and confirms it at once. The supervisor
answers asks and does instructions (the operator has approved them; never a secret, never the host's services). A
question of this client names the slice it holds (`chat send --task T`) and is about that slice's output or the
behaviour of the fix only; the broker refuses one that names no slice held here, and the master refuses (and records
as suspicious) one that asks for more code, the app's other functions or how the slice was split.

## Stages by script (1.7.0, master 1.9.0)

- `./app.sh next T`: the next step of the work by the records and the ladder (`QNX_LADDER="MODEL:EFFORT,EFFORT;..."`,
  cheapest first): `coder`, `coder_fix` (3 or fewer non-critical bugs: the same coder fixes them), `validator`,
  `hand_over`, `exhausted`, `wait`, with the model, effort and step.
- `./app.sh stage T --role coder|validator --ev start|finish --model M --effort E --iter K [--outcome O]`: kept in
  the records and sent to the master as the status `st:<role>:<ev>:r<round>:i<iter>:m<model>:e<effort>[:o<outcome>]`
  (at most 64 characters); the master's stage engine logs every start and finish with its model and effort.

## A solver subagent before the user (1.9.0, master 1.11.0)

Rule (skill section 0): anything the user would have to check goes first to an opus high subagent, which re-reads the
fitting rules and fixes it; a tool fix is asked of the primary master; approvals stay the user's. A master's update
request is done as soon as no work is in hand and answered with the installed version (the master chases until then).

## Installed dependencies are never part of a result (1.12.1)

A slice without a `.gitignore` whose runner ran `npm install` published `node_modules` in its result, and the master
refused it (`patch_too_big`). The client now names `node_modules/`, `bower_components/`, `.pnpm-store/` and `.venv/`
in the task repo's own `.git/info/exclude` (at the clone, and again before the result's `git add -A`). A folder of
such a name that the slice's base commit already tracks stays fully part of the result. A runner that wants one file
of such a folder in the result adds it on purpose: `git add -f FILE`.

## A network of masters (1.6.8, broker 1.6.0, master 1.8.0)

- The client follows every master of the network: besides the primary (its key file) and the standby (a delegation
  note or the broker's word, 1.6.5), the further masters m3 .. m9 that the broker names in its answer to every
  announce (`masters`; kept in `<state>/masters-broker.json`). A task or notice signed by one of them is checked
  against that key; one the broker does not name is refused `not_delegated`. The primary's key always comes from the
  key file, never from the broker.
- The client announces the tag `net.masters` beside its capabilities, so the broker gives it tasks signed by m3 ..
  m9 (an older client never gets them).
- A claim beyond the client's capacity (one coding task at a time unless the masters' user allows more) is stopped
  by the master at once (`withdraw`, code `over_capacity`): no failure; the task goes to another client.

## Every message is acknowledged by the other app (1.6.7)

- Every status the client sends (claim, ask:N, done:..., every code) waits in `status_out` for the master's receipt,
  the notice `got` carrying that code; the broker's own answer only says the broker has it. Until the receipt comes
  the client sends the status again by itself, a new signed envelope each time: every 2 minutes, or every 30 minutes
  while the master is not seen (the broker keeps the message for it); at once when any notice of the master arrives.
  A status is never sent again after a week, nor once its task is withdrawn or dropped.
- A result the master has not confirmed (`received`) goes again after 2 minutes the same way (was 10 minutes, and only
  on `alive`).
- The go-ahead gate counts the 30 minutes of a claim only from the master's receipt of it (`tasks/<id>/got.json`), so a
  claim lost on the way can't end as `claim_timeout`; only the hard limit ends an unconfirmed wait.
- The master sends a notice again until this app answers it (every 2 minutes); a repeat of go, reject, answered,
  drop, warn_loop, done_ask or withdraw is answered and not taken as a new one.
