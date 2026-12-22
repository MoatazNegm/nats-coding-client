---
name: nats-role-client
description: >
  Run a CLIENT (contributor node) of the QNX three-role NATS architecture (master node, broker, clients): a node
  that connects to the broker with the key file it got from the user, announces what it can do, answers the
  broker's task offers, takes tasks, keeps its own queue and sends signed results; for a task with code it
  clones the temp git repo the signed task names, scans the runner's change for secrets and returns only the
  name of its own temp repo (no code goes through the broker). Use this skill when asked to: start, check or
  stop a client; find out why the broker refuses a client; announce capabilities; look at the client's queue;
  write or plug in the runner; reach a black-box session through the bridge; find out why a task was refused or
  a result with code was not published; follow a delegated standby; run the client sheets. Do NOT use it to make keys (the user does), to
  change the key list or send tasks (`nats-role-master`), to run the broker (`nats-role-broker`), or for the
  Smart Pole module mode.
---

# nats-role-client: the client (contributor node) role

Source of truth: `qnlean-contributors-nats-plan.md` section 18 (architecture set by the user on 2026-11-22),
18.10 row "Client". This skill covers exactly that row. The other roles are the skills `nats-role-master`
and `nats-role-broker`, each in its own repository.

## 1. What a client is, in plain words

- A node that **only dials out** to the broker. In the lab it is one of our own agents; later it is a
  contributor's machine.
- It connects with **its key**. The key comes in a **key file made and sent by the user**: the secret seed,
  the broker's address, the certificate authority to pin, the master's public key and the sha256 of the
  client program's release. The client never makes a key.
- A key that is not in the broker's key list is refused entirely. Whether a key is listed is decided by the
  master, not here.
- After connecting it **announces**: coded capability tags, its version, the task ids it still holds, the
  terms hash. It repeats the announce every 60 seconds while connected. Every announce is a NEW signed
  envelope.
- It **answers every offer** of the broker: `ready` when nothing runs, nothing waits in its own queue and no
  other offer is in hand, otherwise not ready (`{ready, busy, queued}`). The broker offers a task to all
  capable clients at once and grants it to the first that says ready; when nobody is ready within the window
  (3 s) it grants it round robin to one client, which queues it. The client **takes a task** only after the
  broker's `grant`, checks
  the **master's signature** on it, and puts it into **its own queue** (on its own disk, first in first out,
  one task in progress at a time).
- It **cannot choose a task** and cannot see or reach another client. An offer shows only what the task is
  (id, name, needs, and for a task with code the size of its slice); saying ready is not a choice of content.
- **A task with code** (capability `repo`, needs `git`): the signed task names a temporary git repo of the
  master (`repo {url, ref, base, bytes}`). The granted client clones it, checks out exactly the commit the
  task names and starts the runner there. What the runner changed becomes the branch `result` of this
  client's OWN new temp repo, and the signed result carries only that repo's NAME (`repo {url, ref, head}`).
  Both repos are PUBLIC: no key, nothing sealed, nothing to open. Messages stay small; no code goes through
  the broker. The client makes its repo with ITS OWN git host credential, which stays on this node (in the
  lab a local bare repository stands in for the git host).
- It sends **signed results with coded fields only** (no free text) and keeps the master's signed receipts.

## 2. When to use, when not

The full list of asks this skill is for (the front-matter description is its short form, kept within the 1024
characters of the skill format): Run a CLIENT (contributor node) of the QNX three-role NATS architecture (master
node, broker, clients): a node that connects to the broker with the key file it got from the user, announces
what it can do, answers the broker's task offers ("ready" when idle; the first ready client gets the task),
takes tasks, keeps its own queue and sends signed results; for a task with code it clones the temp git repo that
the signed task names, lets the runner work in it (with a minimal environment), scans the runner's change for
secrets (deny list by name and by content, links) BEFORE anything is published, puts the work into ITS OWN temp
repo (public; in the lab a local repository, on a real git host with the shipped `examples/publish-github.sh`
and a token read from a mode-600 file) and returns only that repo's name: no code ever goes through the broker.
Use this skill when asked to: start, check or stop a client; connect with a key file; find out why a client is
refused by the broker (key not in the key list, wrong certificate authority, key file mode, release hash);
announce capabilities (coded tags such as k1, ui, api, lang.ar, lang.en) and keep the announce repeating every
60 seconds; look at the client's own queue (in progress, queued, results not yet acknowledged); write or plug in
the runner program that works on a task; reach a black-box session instance through the bridge (HTTP on
loopback, carried as request and reply through the broker); understand why a task or a note was refused (master
signature, expiry, file hash, replay); find out why a result with code was not published (`secret_in_result`,
`link_in_result`, `publish_failed`) or why the runner misses a variable (`QNX_RUNNER_ENV`); or run the client
sheets in the lab. The client only dials out, pins the broker's certificate authority and the master's public
key, and acts on a task only when the master's signature on it is valid. It amends the user's existing NATS
skills (`nats-instant-module`, `nats-http-proxy`; same NATS software). Do NOT use it to make keys (the user
makes and sends the key file), to change the key list or send tasks (skill `nats-role-master`), to run the
broker (skill `nats-role-broker`), or for the Smart Pole module mode.

Use it to run or debug a client, to write a runner, or to run the client sheets. Do not use it to: make or
list keys; send tasks or key lists; execute a task file (task files are data for the runner to read); send
free text, patches or scripts as a result; open any listening port other than the bridge on loopback.

## Quick start (copy and paste)

An applier needs no knowledge of NATS for this. Every script prints `PASS:` / `FAIL:` lines and ends with
`RESULT: PASS (...)` (exit code 0) or `RESULT: FAIL (...)` (exit code 1; 2 = the config file is wrong).

```
cd nats-role-client
cp config.env.example config.env
# edit config.env, the four values under "values to fill":
#   QNX_HOME, QNX_KEY_FILE (the key file you got from the user, mode 600), QNX_CAPS,
#   tasks with code:  QNX_CAPS=api,lang.en,repo   (needs git on this node; without the tag repo this client is
#                     never given a task with code and the master's task stays held: no_capable_client)
#                     QNX_REPO_ALLOW=<where the master's temp repos are>   (LAB: the master's temp repo
#                     directory, <the master's QNX_MASTER_DIR>/temp-repos; with the example QNX_HOME that is
#                     /home/qnx/app/master/temp-repos. A real git host: its URL prefix, e.g.
#                     https://github.com/ ; the default lets https://, ssh:// and git:// through and NO
#                     local path)
#                     and tell the master's operator where YOUR result repos are, for the master's
#                     QNX_RESULT_ALLOW: <QNX_STATE_DIR>/result-repos (example: /home/qnx/app/client/result-repos)
#                     EVERY client that announces repo has its OWN result directory and the master's list must
#                     name them all, comma separated (the broker may give the task to any of them)
#   phase A2 only (a real git host, not the lab):  QNX_PUBLISH_CMD=$SKILL_DIR/examples/publish-github.sh
#                     QNX_GIT_TOKEN_FILE=<a file that holds your git host token, one line, chmod 600>
#                     (section 6a; in the lab leave both empty: local bare repositories stand in)
#   QNX_NS_PID_FILE = <the lab broker's directory>/nats.pid   (LAB, the only mode until phase A2: the lab broker
#                     listens only inside its own network namespace; EMPTY for a broker on a real address)
./install.sh        # python libraries; prints this program's release hash
./setup.sh          # checks the key file and proves the connection (authority pinned, key accepted)
./run.sh start      # connect, announce (repeated), offer answers, own queue, signed results
./check.sh          # health check
./run.sh queue      # what is in progress, queued, done
./selftest.sh       # proves the install
```

Expected output (last lines of each):

```
./install.sh    ->  INFO: release hash of this client program: <64 hex>
                    RESULT: PASS (install)
./setup.sh      ->  PASS: the key file is mode 600
                    PASS: connected and accepted: cid XXXXXXXXXXXX at tls://HOST:4222 (authority pinned, master key U.......)
                    RESULT: PASS (setup)
./run.sh start  ->  PASS: the client runs, is connected and registered (pid N)
./check.sh      ->  PASS: the key file is mode 600 / is a valid qnx-client-key/1 file / the client runs /
                    connected to the broker / registered by its announce (N announces so far)
                    RESULT: PASS (check)
./run.sh queue  ->  in progress: -   queued: -   done: 0   results not yet acknowledged: -
./selftest.sh   ->  RESULT: PASS (SKILL.md front matter, 8 of 8 rules)
                    RESULT: PASS (client self-test, 13 of 13 steps)
                    RESULT: PASS (end to end, 68 of 68 steps)        (only with the broker and master skills beside this one)
                    RESULT: PASS (selftest)
```

**A second client on the same machine** (the double check of the master's quick-start step 7 needs TWO clients
with two different keys). Nothing is copied; a second config file is used with `QNX_CONFIG`:

```
cp config.env client-b.env
# edit client-b.env: QNX_KEY_FILE=<the SECOND key file>, QNX_STATE_DIR=$QNX_HOME/client-b   (both must differ from the first)
# tasks with code: client-b.env is a copy, so the second client announces repo too, and ITS result repos are
#   under ITS state directory: $QNX_HOME/client-b/result-repos (example: /home/qnx/app/client-b/result-repos).
#   The master's QNX_RESULT_ALLOW must then name BOTH directories, comma separated (master quick-start):
#       QNX_RESULT_ALLOW=/home/qnx/app/client/result-repos,/home/qnx/app/client-b/result-repos
#   (or take ",repo" out of QNX_CAPS in client-b.env: the second client then never gets a task with code).
#   A directory that is missing in the master's list: the tasks with code that this client did end at the
#   master's `patch` with REFUSED: result_url_not_allowed (add the directory, run `patch` again; nothing is lost).
QNX_CONFIG=$PWD/client-b.env ./setup.sh
QNX_CONFIG=$PWD/client-b.env ./run.sh start
QNX_CONFIG=$PWD/client-b.env ./check.sh        # and ./run.sh status | queue | stop the same way
```

Expected: the same lines as for the first client, with the second key's cid; the broker's `./run.sh show register`
then lists two clients. Without `QNX_CONFIG` the scripts use `config.env` (the first client).

With `QNX_RUNNER` empty the shipped `tools/sample_runner.py` works on the tasks (it reports each task file as a
step with the code `ok`). Put your own program there when you have one (section 6).

| Entry script | Does | Uses |
|---|---|---|
| `config.env.example` | the few named values to fill, safe defaults for the rest | - |
| `install.sh` | libraries into `$QNX_PYLIB`; prints the release hash | `requirements.txt`, `tools/client.py release-hash` |
| `setup.sh` | key file checks, state directory, connection proof. Makes NO key | `tools/client.py check` |
| `run.sh start|stop|status|queue` | runs the client. One install (one `QNX_STATE_DIR`), one client: it holds the lock `client.lock` for its whole life, a second start starts nothing and says so | `tools/client.py run`, `queue` |
| `check.sh` | health check with the fix after `->` | `tools/client_check.py` |
| `selftest.sh [--alone]` | self-test in a throwaway directory; first the front matter of SKILL.md (description at most 1024 characters) | `scripts/skill_md_check.py`, `tools/client_selftest.py`, broker `lab/e2e.sh` |

Order across the three skills (each step is one command; the lab runs all of it in `nats-role-broker/lab/e2e.sh`):

| # | Where | Command | What it gives |
|---|---|---|---|
| 1 | master | `./install.sh`, `./setup.sh` | the master key; prints `master public key: U...` |
| 2 | broker | put that public key into `config.env`; `./install.sh`, `./setup.sh`, `./run.sh start`, `./check.sh` | a running broker with an empty key list; prints the authority file to pin |
| 3 | master | `./setup.sh` again (stores the authority), `./run.sh start`, `./check.sh` | the master service; the master is accepted with an empty list |
| 4 | the user | master skill, once per client (TWO clients for the double check of step 7): `./tool.sh user_keytool.py new --out FILE --broker-url tls://HOST:4222 --ca-cert CA --master-public-key U...` (lab: add `--lab`, FILE under `/home/qnx/lab-keys/`) | one key file per client (mode 600); prints `public key: U...` and `cid: ...`, never the seed |
| 5 | master | `./tool.sh master_keylist.py add U...`, `./tool.sh master_keylist.py send` | the key is acceptable |
| 6 | client | once per client (two clients: two config files, the second used with `QNX_CONFIG=FILE`): key file path into the config; `./install.sh`, `./setup.sh`, `./run.sh start`, `./check.sh` | two registered clients |
| 7 | master | `./tool.sh master_task.py send --task-dir examples/task-sample --copies 2`, `./tool.sh master_task.py list` | both copies done by two different keys; with the default config they wait: `state=judging ... verdict=needs_rerun` |
| 8 | master | `./tool.sh master_judge.py list`, `./tool.sh master_judge.py accept t-...` (or `reject`) for each | final verdict `accepted` / `rejected`, receipt at the client. (Lab line instead: `QNX_SAMPLE_PASS=0`, restart the service: a quorum is accepted at once) |

## What if my channel is on a shared broker (broker 1.3.0, tenants)

Nothing changes for you. A broker of 1.3.0 can hold several independent channels (tenants), one per master. Your
broker owner made a tenant for your master's key; your key file (broker address, CA file, master public key) is
the same as on a broker of its own, and this skill stays tenant-free.

- You see only your own tenant: your master's tasks and notes. Other tenants, their masters and their clients are
  invisible to you, and you to them.
- A client key can be in ONE tenant only: the first tenant that listed it keeps it, also after it drops it (only
  the broker owner can free it). A key that another tenant listed first never connects in your tenant
  (`./check.sh`: the broker refuses this key), although your master's list holds it.
- Ask the owner if a client never connects: your master asks the broker owner, who sees why
  (`./run.sh show refused`, `./run.sh tenant show ID`); a new key file from the user's key tool is the other way out.

## Size rule (1.3.0)

- No message of this client is larger than 96 KiB: `client.py` refuses to send it (`too_large`). A result whose
  steps and findings would be larger is cut to fit, from the end, and carries the finding `result_cut`; the
  runner's whole result stays in `tasks/<task_id>/result.json` on this node.
- An inline task file is at most 50 KiB and comes as ONE chunk (`bad_chunk` otherwise). A chunk is never written
  through a link or into a file with a second hard link: when `spool/<task>/` or a part file there is one, or is not
  a plain folder or file, the chunk is refused `bad_spool` (the broker then counts the delivery as not answered and
  offers the task to another client).
- When a task comes, `spool/<task>` itself is first moved into the task's own folder `tasks/<task>/` (only this
  client writes there) and checked there, so nothing can swap it meanwhile: a spool entry that is a link or a plain
  file is refused `bad_spool`, also for a task with no files, and is removed as itself (never what it points to); a
  file that is missing, a link or not a plain file is `missing_file`; a file with another size or sha256
  `bad_file_hash`. A refused task leaves no `tasks/<task>/`. When `spool/` is on another filesystem than `tasks/` (a
  link or a mount), the files the task names are copied instead (each read without following a link), checked in the
  task's folder the same way, and `spool/<task>` is removed.
- The bridge never sends a body over 50 KiB: a larger request is answered `413 {"error":"body_too_large"}` and
  nothing is sent.
- Files over 50 KiB: use the apps 1.3.0 or send the file through a task repo. A task that names a files repo
  (`files_repo`, made by the master APP 1.3.0) is not fetched by this skill: it ends `blocked` with the finding
  `files_fetch_failed` (`client.log`: `files repo not taken ... use the client app 1.3.0`).

## Standby master (DR, 1.4.0)

The tenant may have a standby master besides its primary. The client's key file still names ONE master key, the
primary's. The standby's key reaches the client only in a delegation note the primary signs; the broker hands it
out in the answer to every announce and on `qnx.c.<cid>.down.delegation`. The client keeps the note with the
highest serial in `delegation.json` (state directory) and then takes tasks and notices the standby signed
(`cid: "standby"`) like the primary's. An empty key revokes it; with no valid note anything the standby signs is
refused `not_delegated`. Nothing to set up on the client. The client announces `qnxc-1.4`; older clients get no
task the standby signed. Code: `tools/client_dr.py`. Sheets: `C17`. Protocol: `references/protocol.md` section 12.

## Troubleshooting (symptom -> command -> fix)

| Symptom | Look with | Fix |
|---|---|---|
| (1.3.0) a task ends `blocked` with `files_fetch_failed` | `grep 'files repo not taken' $QNX_STATE_DIR/client.log` | the task names a files repo (a task file over 50 KiB, sent by the master APP 1.3.0); this skill does not fetch files repos. Files over 50 KiB: use the apps 1.3.0 or send the file through a task repo |
| (1.3.0, shared broker) this client never connects (`./check.sh`: the broker refuses this key) though the master says the key is listed | `./check.sh` | its key is probably held by another tenant of the broker (a key is in one tenant only): ask the owner (via your master: the broker owner sees why), or get a new key file from the user's key tool |
| the runner gets `400 {"error":"bad_request"}` from `$QNX_BRIDGE_URL` | the request line the runner sends (`GET /path HTTP/1.1`) | the target must begin with `/` (send `GET /admin`, not `GET 80/admin` or `GET http://host/admin`), the method must be one of GET, HEAD, POST, PUT, PATCH, DELETE, OPTIONS, a header value must hold no line break; nothing was sent to the application |
| `REFUSED: the capability 'repo' ... needs git on this node` at `./run.sh start` | `command -v git` | install `git`, or take `repo` out of `QNX_CAPS` (the client then gets no task with code) |
| the client is idle and another client got the task | `grep offer $QNX_STATE_DIR/client.log` | meant so: the broker offers a task to all capable clients at once and the FIRST `ready` gets it (two that answer together take turns); `offer withdrawn` = another client got it |
| `offer ... answered not ready (another offer in hand)` | `$QNX_STATE_DIR/status.json` (`offer`) | the client said ready to an earlier offer and waits for its grant or withdraw; it frees itself after the offer's time plus `QNX_OFFER_HOLD` (10 s) |
| a task with code ends `blocked / repo_url_not_allowed` | `grep 'repo not taken' $QNX_STATE_DIR/client.log; grep QNX_REPO_ALLOW config.env` | the task's repo is not under a prefix this client clones from: add the prefix of the master's repos to `QNX_REPO_ALLOW` (lab: the path of the master's `temp-repos` directory; the default lets no local path through), then `./run.sh stop; ./run.sh start`; the master sends the task again |
| a task with code ends `blocked / repo_fetch_failed` or `repo_base_mismatch` | `grep 'repo not taken' $QNX_STATE_DIR/client.log` (git's own last words) | `repo_fetch_failed`: this node cannot read the master's repo (the repo was removed, the git host is not reachable from here, or in the lab the path is not on this node). `repo_base_mismatch`: the repo does not hold the commit the signed task names: nothing to fix on the client; the master publishes and sends again |
| a task with code ends `error / publish_failed` or `result_repo_failed` | `grep 'result repo not made' $QNX_STATE_DIR/client.log`; `./check.sh` (the line about `QNX_GIT_TOKEN_FILE`) | the client's own temp repo could not be made: `QNX_PUBLISH_CMD` ended with an error or did not print a plain git URL as its last line (a URL with a password or token in it is refused), or `QNX_RESULT_ROOT` is not writable. Run the command by hand to read its own words (they are never logged): `git init -q --bare /home/qnx/tmp-bare.git; set -a; . ./config.env; set +a; "$QNX_PUBLISH_CMD" r-00000000000000000000000000000000 /home/qnx/tmp-bare.git`. With the ready script: the token file must be a plain file of yours, mode 600, one line; the token must be allowed to create public repositories |
| a task with code ends `error / secret_in_result` or `link_in_result` | `grep 'result repo not made' $QNX_STATE_DIR/client.log; cat $QNX_STATE_DIR/tasks/<task>/refused-paths.txt` | the runner's change held a path of the deny list (`.env`, a key file, `*token*` ...), a text that looks like a key or a token, or a link: NOTHING was published (the result repo would be PUBLIC). Fix the runner so that it does not leave such a file in the repository. A harmless file whose NAME hits the list: add a line `!path/in/the/repo` to `$QNX_STATE_DIR/result-deny.txt` and start the client again (a content hit is never let through) |
| the runner fails because a variable it needs is not set | `./check.sh` (the INFO line names what the runner gets) | the runner gets a minimal environment, not the client's: name what it needs in `QNX_RUNNER_ENV` (names, comma separated), then `./run.sh stop; ./run.sh start`. Never name a variable that holds a credential |
| the master says a file of the runner is missing from the result | `grep 'WARNING' $QNX_STATE_DIR/client.log; cat $QNX_STATE_DIR/tasks/<task>/ignored-paths.txt` | a `.gitignore` of the slice ignored the file: it was NOT taken into the result (never silently: the log names it). A runner sends such a file on purpose with `git add -f FILE` (section 6) |
| a task with code ends `error / patch_too_big` | `grep patch $QNX_STATE_DIR/client.log` (the size) | the runner changed more than `QNX_PATCH_MAX_MB` (8): a generated or binary file in the repository? remove it in the runner, or raise the limit on purpose |
| `FAIL: no config file` or `config value X is empty` | `cat config.env` | `cp config.env.example config.env`, fill the named value |
| `the key file must be mode 600` / `key_file_mode` | `stat -c %a "$QNX_KEY_FILE"` | `chmod 600` the key file |
| `Authorization Violation` at `setup.sh` or `check.sh` (`the broker answered and refuses this key`) | `./check.sh` | the key's public key is not in the master's applied list: the master side runs `master_keylist.py add` + `send` |
| `REFUSED: cannot connect: TimeoutError`, `ConnectionRefusedError` or `Connect call failed` at `setup.sh` | broker: `./run.sh status`; `grep QNX_NS_PID_FILE config.env` | the broker was not reached at all (this is NOT about the key list). Lab: set `QNX_NS_PID_FILE` to the lab broker's `nats.pid` (`<broker QNX_HOME>/broker/nats.pid`); `setup.sh` says so for a lab key file. Else: start the broker, check the address in the key file |
| `ModuleNotFoundError: No module named 'nats'` (or `nkeys`, `nacl`) | - | `./install.sh` was not run, or a tool was started as `python3 tools/X.py`: use `./setup.sh`, `./run.sh`, `./check.sh`, or `export QNX_PYLIB=<the value in config.env>` first |
| a second client is needed (double check) | - | a second config file with its own `QNX_KEY_FILE` and `QNX_STATE_DIR`: `QNX_CONFIG=/path/client-b.env ./run.sh start` (quick start, "A second client") |
| a task has a file `receipts/<task>.later.jsonl`, or `client.log` says `receipt for t-... kept as it is` | `cat $QNX_STATE_DIR/receipts/<task>.json` | a later note of the master named another verdict or only said the task is closed (`not_open`): the FIRST receipt with a real verdict is the proof and stays; the later note is kept beside it, signed. Nothing to do |
| a receipt did not come | `ls $QNX_STATE_DIR/receipts/` | the result still waits for a second key or for the master's own re-run; a receipt sent while this client was away comes at its next announce |
| `certificate verify failed` | - | the key file's authority is not this broker's (for example after a fresh set-up of a lab broker, which makes a new lab authority): ask the user for the right key file, then `./run.sh stop` (a client that still runs keeps the OLD key file: `./run.sh start` on it says `FAIL: the client runs already but is NOT registered`), put the new file's path into `QNX_KEY_FILE`, `./setup.sh`, `./run.sh start`, `./check.sh`; never switch the check off |
| `bad_key_file` | - | the file is damaged or not a `qnx-client-key/1` file: ask the user for a new one |
| `release_mismatch` | `python3 tools/client.py release-hash` | install the release the user named, or the user makes a key file with this hash (lab only: `QNX_NO_RELEASE_CHECK=1`) |
| `bad_capabilities` | `grep QNX_CAPS config.env` | only tags from `k1, ui, api, lang.ar, lang.en, repo`, comma separated |
| connected but not registered, `announce refused: terms_mismatch` | `./check.sh` | set `QNX_TERMS_FILE` to the terms text of the master, `./run.sh stop`, `./run.sh start` |
| connected but not registered, no answer | broker: `./run.sh status` | the dispatcher is away; the client registers by itself at its next announce |
| connection lost (the broker was stopped and started, or the line broke): `./check.sh` says `FAIL: connected to the broker` for a while | `./check.sh` again after some seconds | nothing to do: the client reconnects by itself (every second) and is registered again by its next announce, in the lab too (the lab broker keeps its one network namespace over stop and start). If it stays, the hint after `->` tells the two cases apart: `a new connection with this key file gets through, the running client does not` = the running client is stale (other key file or authority than at its start, or a lab namespace that is gone): `./run.sh stop`, `./run.sh start`; `a new connection fails too (...)` = the broker is away or refuses the key: the rows for that error |
| `./run.sh start`: `FAIL: the client runs already but is NOT registered with the broker` | `./check.sh` | a client that runs keeps the key file, the authority and the capabilities it was started with; a changed config (a new key file after a fresh broker set-up) counts only after `./run.sh stop`, `./run.sh start`. If the broker is only away for the moment, wait: it registers by itself (the start prints a `NOTE` that says so: during the broker's hard stop leave the client running; a stop and start here would end with `FAIL: the lab broker is not running` / `cannot connect` until the broker is back) |
| `FAIL: the client runs in the network namespace of a lab broker that is gone` (`./run.sh start`), or `./check.sh`: `FAIL: the running client sits in the lab broker's present network namespace` | broker: `./run.sh status` | lab only: the lab broker's namespace was made anew after this client started (the broker's `./run.sh lab-down`, or a host reboot); the client is cut off for good: `./run.sh stop`, `./run.sh start`. A plain broker stop and start does NOT cause this |
| after a host reboot, a crash or a `kill -9`: `client.pid` is left behind | `./run.sh status` | nothing to clean by hand: "runs" means the pid file names THIS install's own client (same number, same start time, an argument that names `QNX_STATE_DIR`). A file left behind counts as stopped, also when its number belongs to another process by now; `./run.sh stop` signals nothing foreign and removes it. `./run.sh start` (after the broker runs), `./check.sh`; results that were not acknowledged are sent again. The lock `client.lock` needs nothing either: it ended with its process (never remove the file) |
| two `./run.sh start` at the same moment (two terminals, a script and a person, an agent that runs commands side by side): `NOTE: another start of this install came first: this command started nothing`; in `client.out`: `REFUSED: a client of this install runs already (pid N, it holds the lock .../client.lock); nothing was started`; or `./run.sh start`: `FAIL: a client of this install runs already WITHOUT a pid file`; `./run.sh status`: `running WITHOUT a pid file, pid N` | `./run.sh status`; `tail -2 $QNX_STATE_DIR/client.out` | nothing ran twice. One install (one `QNX_STATE_DIR`) has ONE client: the client itself takes an exclusive lock (`client.lock` beside `client.pid`) before it reads its queue or asks the broker and holds it until it ends. A second one ends at once with the `REFUSED` line (exit code 5) and changes nothing; the start that lost says the `NOTE` and gives its PASS or FAIL about the client that runs. `status` says `stopped` only when no pid file names a client AND nobody holds the lock; `./run.sh stop` ends the lock holder too, so after a stop no client of this install is left that could announce again or take a task with the old key file or runner. `WITHOUT a pid file`: a client holds the lock but `client.pid` does not name it (it is still connecting, or the pid file was removed by hand): ask `./run.sh status` again, or `./run.sh stop`, then `./run.sh start`. The lock ends with its process, also after `kill -9` and a host reboot: there is never a lock file to clean, a lock file that is there and not held means nothing, and no script removes one. Do NOT remove `client.lock` by hand while a client runs. A SECOND client on the same machine is a second install: its own config file (`QNX_CONFIG=FILE`) with its own `QNX_STATE_DIR` and its own key file; two installs run side by side |
| the client gets no task | `./run.sh queue`, `./check.sh` | tasks need tags the client did not announce, or none was sent; a client can never pick a task |
| result `error / runner_failed` | run it by hand: `<runner> $QNX_STATE_DIR/tasks/<task_id>` | the runner must exit 0 and write `result.json` (section 6) |
| result `error / result_not_coded` | `cat $QNX_STATE_DIR/tasks/<task_id>/result.json` | every string must be a short code, no sentences |
| result `blocked / no_session` | - | the master's session note did not come in time (a `k1` task): master side; or raise `QNX_SESSION_WAIT` |
| `results not yet acknowledged` stays | `./run.sh queue`, `./check.sh` | broker or dispatcher away; the client sends them again by itself once it is connected and registered again (`./check.sh` shows both; if `connected` stays FAIL, the row "connection lost") |
| the client ended with exit code 4 | `tail -2 $QNX_STATE_DIR/client.out` | its key was taken off the list; only the master side can list it again |
| `FAIL: the lab broker is not running (QNX_NS_PID_FILE=...)` | broker: `./run.sh status` | lab only: start the broker; `QNX_NS_PID_FILE` must name its `nats.pid`. For a broker on a real address the value is empty |
| a harness or an upload refuses the skill (`Description is too long ... Maximum is 1024 characters`), or the skill is never picked for a fitting request | `python3 scripts/skill_md_check.py` (needs no config file; also the first line of `./selftest.sh`) | cut the front-matter `description` of SKILL.md to at most 1024 characters, no `<` or `>` in it, `name` = the directory name; the long text belongs in section 2 of the body |
| `./selftest.sh` (or `lab/e2e.sh` of the broker skill) was stopped (Ctrl-C, a time limit, a closed terminal) and you want to be sure nothing of it still runs; or it was ended with `kill -9` (or the host went down) and a lab broker, a directory `<lab dir>/e2e-<pid>` or lab-only keys `/home/qnx/lab-keys/e2e-<pid>` are left | `../nats-role-broker/lab/e2e.sh --cleanup`; it prints `PASS: what the run e2e-<pid> left is removed (processes, directory, lab-only keys)` per run, or `PASS: nothing is left of an earlier end-to-end run`, then `RESULT: PASS (cleanup)` | nothing more to do. A self-test that is stopped by INT, TERM or HUP cleans up by itself before it ends (the end-to-end part prints `STOPPED (TERM): cleaning up what this run started` and stops both clients, the master service, the lab broker and its namespace holder; the throwaway directory `selftest-*` and the lab-only keys are removed; exit code 130 / 143 / 129). Only `kill -9` cannot clean up; `--cleanup` removes what such a run left and never touches a run whose script still lives. A self-test that was started as a background job (`nohup ./selftest.sh &`) ignores INT and HUP, as every background job does: stop it with TERM (`kill <pid>`), which cleans up the same way. A `selftest.sh` that gets TERM alone (not its process group) ends when the part it is in has ended (at most about a minute) |


## 3. Files

| Path | What |
|---|---|
| `tools/client.py` | the client: `run`, `check`, `queue`, `release-hash` |
| `tools/sample_runner.py` | a lab runner that shows the runner contract |
| `tools/supervisor_runner.py` | (coder 1.6) the go-ahead gate: as `QNX_RUNNER` it claims a task, waits for the master's `go` and only then hands the task to the client supervisor (`tasks/<id>/handoff.json`), whose `result.json` or `giveup.json` it returns (README "Coder client 1.6.0") |
| `examples/publish-github.sh` | ready publish command for a real git host (phase A2): makes the PUBLIC result repo on GitHub with the token from `QNX_GIT_TOKEN_FILE` (mode 600), pushes, prints the clone URL (section 6a). The same file as in the master skill |
| `examples/unpublish-github.sh` | removes a temp repo (`r-<32 hex>`) from the git host again: `examples/unpublish-github.sh NAME URL`, by hand |
| `tools/qnx_common.py` | shared library (same file in the three skills): NKeys, signed envelope, replay guard, coded-field checks, subjects, TLS-pinned connect |
| `scripts/skill_md_check.py` | checks the front matter of SKILL.md by the rules of the skill format (name, description at most 1024 characters, no angle brackets, known keys only); the same file in the three skills, hash in `COMMON.sha256`; run by `selftest.sh` first |
| `references/protocol.md` | subjects, message shapes, the key file, the state directory, the runner and bridge contracts, refusal codes |
| `sheets/` | test sheets (markdown), `run_sheets.py`, `INDEX.md`, `RESULTS.md` |

Requirements: Python 3.9+, `nats-py`, `nkeys`, `PyNaCl` (`requirements.txt`; tools add `$QNX_PYLIB` to the
import path).

## 4. `client.py`: commands, arguments, examples

```
python3 tools/client.py check --key-file KEYFILE [--no-release-check]
python3 tools/client.py run   --key-file KEYFILE --state-dir DIR --caps k1,api,lang.en --runner "CMD" \
        [--announce-interval 60] [--session-wait 300] [--task-timeout 3600] [--terms-file FILE] [--no-release-check]
        [--offer-hold 10] [--patch-max-mb 8]
python3 tools/client.py queue --state-dir DIR
python3 tools/client.py release-hash
```

| Argument | Meaning |
|---|---|
| `--key-file` | the key file from the user. Must be mode 600, format `qnx-client-key/1`; the seed must match the public key in it |
| `--state-dir` | the client's own directory (mode 700): `state.json` (queue, done, outbox, replay guard), `status.json`, `seq.json`, `spool/`, `tasks/<task_id>/`, `receipts/`, `client.log`, `client.pid` (`NUMBER start=TICKS`), `client.lock` (the lock the running client holds: one state directory, one client; never removed, means nothing when nobody holds it) |
| `--caps` | capability tags, comma separated, from the fixed vocabulary: `k1` (can run a test sheet against a session through the bridge), `ui` (drives a real browser), `api` (script-level steps), `lang.ar`, `lang.en`, `repo` (takes tasks with code in a temp git repo; `git` must be on the node, else the client does not start: `REFUSED: the capability 'repo' ... needs git on this node`). A tag outside the vocabulary is refused at start |
| `--runner` | the client's own program that works on one task: called as `CMD <task_dir>` (section 6) |
| `--runner-env` (`QNX_RUNNER_ENV`, empty) | NAMES of environment variables the runner gets besides the minimal set (`PATH`, `HOME`, `LANG`, `LC_ALL`, `LC_CTYPE`, `TZ`, `TMPDIR`, `USER`, `LOGNAME`, `SHELL`, `TERM` when set, and the `QNX_*` values of its task), comma separated. The runner never gets the rest of the client's environment. `NAME=VALUE` is refused at the start; a name that looks like a credential is warned about in `client.log` and by `check.sh` |
| `--announce-interval` | seconds between announces while connected (plan default 60; the lab uses 1) |
| `--session-wait` | seconds to wait for the master's session note of a `k1` task before the result `blocked / no_session` |
| `--task-timeout` | seconds a runner may take before the result `error / runner_timeout` |
| `--offer-hold` (`QNX_OFFER_HOLD`, 10) | after a `ready` the client holds itself for that offer (other offers get not ready) until the grant, the withdraw, or the offer's own time plus this many seconds |
| `--patch-max-mb` (`QNX_PATCH_MAX_MB`, 8) | largest change (as a git diff) sent back for a task with code; for a larger one no result repo is made: result `error / patch_too_big` |
| `--repo-allow` (`QNX_REPO_ALLOW`, `https://,ssh://,git://`) | URL prefixes this client clones a task's temp repo from, comma separated. A local path or `file://` is taken only when it is named here (the lab). A task whose repo is elsewhere ends `blocked / repo_url_not_allowed`; nothing is fetched |
| `--result-root` (`QNX_RESULT_ROOT`, `<state dir>/result-repos`) | where this client makes its own temp repos with results (local bare repositories `r-<32 hex>.git`) |
| `--result-url-base` (`QNX_RESULT_URL_BASE`, the path of the result root) | the URL under which the result root is read by the master, e.g. `git://HOST/` for a `git daemon` that serves it; the result names `<base>/<name>.git` |
| `--publish-cmd` (`QNX_PUBLISH_CMD`, empty) | phase A2 (a real git host): the script that makes the PUBLIC repo on your git host with YOUR credential: the ready `examples/publish-github.sh` (section 6a) or your own. It is run as `CMD NAME BARE_REPO_PATH` AFTER the scan of the change passed and the local bare repository was made, pushes it and prints the clone URL as its LAST line. The credential is a FILE (mode 600) whose path the script is told (`QNX_GIT_TOKEN_FILE`), never the secret itself in a variable; the client never reads, logs or sends it, the runner gets neither the file's name nor the token, and a URL with a password or token in it is refused (`publish_failed`). Empty: the local repository is the result repo (lab) |
| `--result-keep-days` (`QNX_RESULT_KEEP_DAYS`, 7) | days a local result repo is kept under the result root |
| `--terms-file` | the terms text; its sha256 is announced. Announcing it is the acceptance of the terms; a hash that differs from the master's list is refused by the broker (`terms_mismatch`) |
| `--no-release-check` | lab only: skip the comparison of this program's release hash with the key file |

- `check` only proves the connection: key file read, authority pinned, key accepted. It prints
  `connected and accepted: cid ...` (exit 0) or `REFUSED: cannot connect: ...` (exit 4). `... Authorization
  Violation` = the broker answered and refuses the key; `TimeoutError` / connection refused = the broker was
  not reached (in the lab: the namespace value `QNX_NS_PID_FILE`).
- These bare `python3 tools/client.py ...` lines need the libraries: `export QNX_PYLIB=<the value in config.env>`
  first (the entry scripts do that themselves), else `ModuleNotFoundError`.
- `run`: one install, one client. Before it reads its queue or connects, `run` takes an exclusive lock on
  `DIR/client.lock` without waiting and holds it until the process ends (the operating system drops it, also after
  `kill -9` or a reboot: nothing to clean). A second `run` on the same `--state-dir` ends at once: `REFUSED: a client
  of this install runs already (pid N, it holds the lock DIR/client.lock); nothing was started`, exit code 5; it
  reads and writes nothing, the first one goes on (two would both announce, both take tasks and write one queue).
  The same refusal comes when `client.pid` names a running client that holds no lock (one of an older version of
  the skill). `check`, `queue` and `release-hash` take no lock. Two state directories = two clients side by side.
- `run` works until SIGTERM or SIGINT. On a clean stop it tells the broker that it leaves. Exit code 4 when
  the broker refuses the key (not in the list, or taken off the list while running).
- `queue` prints what is in progress, what is queued, how many tasks are done and which results are not yet
  acknowledged by the broker.
- `release-hash` prints the sha256 of this client program's release (all `tools/*.py`). The user puts it into
  the key files he makes (`--client-release-sha256`); a client whose program differs refuses to start
  (`release_mismatch`).

Example (lab):

```
python3 tools/client.py check --key-file /home/qnx/lab-keys/x/clients/a.json --no-release-check
python3 tools/client.py run --key-file /home/qnx/lab-keys/x/clients/a.json --state-dir /home/qnx/lab/run/x/clients/a \
        --caps k1,api --runner "python3 tools/sample_runner.py" --announce-interval 60
```

## 5. 18.10 "Client" row, item by item

| 18.10 item | Where in `client.py` | Behaviour |
|---|---|---|
| connecting with the key file from the user | `load_key_file`, `Client.run`, `check` | mode-600 file only; seed and public key must match; the key is proven by signing the server's challenge, the seed never leaves the process and is never printed or logged; `tls://` only |
| pinning the certificate authority and the master's public key | `qnx_common.tls_context`, `take_task`, `take_notice` | the TLS context trusts ONLY the authority in the key file (a broker with any other certificate is not talked to); a task or a note is acted on only when the signature of the pinned master key is valid |
| announcing with coded capabilities, and repeating the announce while connected | `announce`, `announce_loop` | `Announce {capabilities[], client_version, holding[], terms_sha256}` in a signed envelope; repeated every 60 s; EVERY announce is a new envelope (new nonce, sequence number, time): a reused one would be refused by the broker as a replay |
| answering the offer (18.5) | `on_down` (`offer`, `grant`, `withdraw`), `take_offer`, `take_grant`, `offer_withdrawn` | signed answer `{re: <offer id>, task_id, ready, busy, queued}`: `ready` only when nothing runs, the own queue is empty and no other offer is in hand; `busy` is true while a task is in progress; `queued` is the length of the own queue. `grant` (`by: ready` or `round_robin`) is answered `{ok: true}`, then the task comes; a round robin grant to a busy client ends in the own queue. (1.12.0, several brokers) a grant that is not for the offer in hand (another `q`, or another broker's) is answered `{ok: false, code: not_ready}` while a task runs or waits or another offer is in hand; one broker alone takes every grant as before. `withdraw` frees the client for the next offer; files that came for a granted offer that is then withdrawn leave `spool/` at once, and a spool directory of a task that never came leaves once it is a day old (`old_spool`, at each announce; a link there is removed itself and never followed; the log names only what is gone, and an entry that can not be removed once; an entry that fails or vanishes meanwhile never stops the rest). The old busy question of a broker before the offers is still answered |
| a task with code (temp git repos; only names travel) | `fetch_repo`, `publish_result`, `git`, `qnx_common.publish_repo` | checks that the repo's URL begins with an allowed prefix (`--repo-allow`), fetches the branch the signed task names and checks out exactly its commit `base` as `tasks/<task_id>/repo` (git without the node's configuration, hooks or prompts; plain transports only), runs the runner with `QNX_REPO_DIR`; then everything changed against that commit (committed or not, new files too; files a `.gitignore` of the slice ignores are left out and named in the log) becomes ONE commit on the task's commit (the runner's own commits and their messages do not travel); every changed path is scanned BEFORE anything is published (`qnx_common.scan_change`: the deny list by name, a text that looks like a key or a token, links; one hit -> nothing is published, `secret_in_result` / `link_in_result`); then it is the branch `result` of a NEW temp repo of this client (`--result-root`, or the node's `--publish-cmd` for its git host), named in the result as `repo {url, ref, head}`. The clone is removed when the task ends. The runner is started with a minimal environment (`--runner-env`) |
| taking a task, checking its signature, its own queue | `take_task`, `worker` | checks the master's signature and the expiry, the manifest, the sha256 and size of every file; a known task id is answered with its state and never runs twice; answers `started` (idle) or `queued` with the place; the answer is the signed envelope `task_answer` with exactly `{re, task_id, state, place, reason}`: `place` a whole number (0, or the place in the queue), `reason` empty or, in a refusal, ONE refusal code (`bad_task`, `bad_signature`, `expired`, `missing_file`, `bad_file_hash`, ...); the dispatcher takes no other kind of answer (a text as `place`, a sentence or a URL as `reason`: `bad_reply`, the answer counts as not given and the client is taken off the register until its next announce), so a changed client program must keep to this; queue on disk, first in first out, one in progress |
| the bridge to the session instance | `bridge`, `run_task` | for a `k1` task: waits for the master's signed session note, then offers HTTP on 127.0.0.1 (random port, only while the task runs); each request travels as a signed envelope on `qnx.c.<cid>.sess.<task_id>` and the instance's reply comes back on the client's own reply prefix. A request target that does not begin with `/` (or begins with `//`), for example `GET 80/admin` or `GET http://host/x`, is answered `400 {"error":"bad_request"}` by the bridge itself and nothing is sent; a refusal code of the instance comes back as `{"error":"<code>"}` (413 `body_too_large` for a body over 50 KiB, by the bridge itself or by the instance; 400 for `bad_request`: the method is not one of GET, HEAD, POST, PUT, PATCH, DELETE, OPTIONS, or a header value holds a line break; 502 for any other). A 3xx of the application comes back as it came with its `location` (the instance never follows a redirect). Of the answer's headers only `content-type`, `location` and `set-cookie` are written, one `set-cookie:` line per cookie (at most 20, each value checked: no CR/LF or control character, ASCII, at most 4096 characters), so a cookie login works through the bridge |
| signed results | `run_task`, `flush_outbox` | `Result {task_id, task_hash, outcome, steps[], findings[], result_hash}`, coded fields only, in a signed envelope; kept in the outbox until the broker acknowledges it; every retry is a new envelope. The master's signed receipt is stored in `receipts/<task_id>.json`; the first receipt with a real verdict is never replaced by a later `not_open` note or by another verdict (`take_notice`, `judged`) |
| announcing again with `holding` after a reconnect | `reco` callback, `holding` | after every reconnect the client announces at once; `holding` lists the task in progress and the queued ones; after a restart a task that was cut off runs again first |

## 6. The runner contract

The runner is the client's own program. `client.py` calls `CMD <task_dir>` with:

- `<task_dir>/task.json`: the task (`task_id`, `task_hash`, `name`, `description`, `needs`, `files`);
- `<task_dir>/files/`: the task's files, already checked against the signed manifest. They are DATA. The
  client never executes them;
- environment: `QNX_TASK_ID`, `QNX_TASK_DIR`, and for a `k1` task `QNX_BRIDGE_URL` (for example
  `http://127.0.0.1:41234`) and `QNX_SESSION_FILE` (JSON with the session-only users from the master's note).
  **The runner does NOT get the client's environment.** Besides the task values it gets only `PATH`, `HOME`,
  `LANG`, `LC_ALL`, `LC_CTYPE`, `TZ`, `TMPDIR`, `USER`, `LOGNAME`, `SHELL`, `TERM` (when they are set) and the
  variables the operator names in `QNX_RUNNER_ENV`. Nothing of `config.env` reaches it (not the key file's
  path, not `QNX_GIT_TOKEN_FILE`), so a credential of this node cannot slip into a public result by way of
  the environment;
- for a task with code: `QNX_REPO_DIR` (a git work tree, branch `work`, at the commit `QNX_REPO_BASE`). The
  runner edits files there; it may commit or not, add files or delete them. It does NOT make or publish the
  result repo: the client does that after the runner ends with exit code 0. A runner that changes nothing
  gives a result without a repo. **Never put a secret into the repository: the result repo is PUBLIC.**
  The client checks this before it publishes (the same rules the master uses for a slice, `qnx_common.DENY`
  and `DENY_TEXT`): every path the runner changed is looked at as it would be published. A file whose name is
  on the deny list (`.env`, `*.key`, `*.pem`, `id_rsa*`, `*secret*`, `*token*`, `*password*`, `*.sqlite` ...), a
  text that looks like a key or a token (a private key block, an NKey seed, a GitHub / GitLab / AWS / Slack /
  OpenAI / Google token, a JWT), a link or a repository inside the repository -> NOTHING is published, the
  result is `error` with the finding `secret_in_result` (or `link_in_result`), `client.log` and
  `tasks/<task_id>/refused-paths.txt` name the paths and the rule (never the text). The node's own lines go
  into `<state dir>/result-deny.txt` (one pattern a line, `#` comment; `!PATH` lets exactly that path through
  a NAME rule, never through a content rule). The result is ONE commit on the task's commit: what the runner
  committed on the way (and its commit messages) does not travel, so a file that was committed and deleted
  again is not readable in the public repo. The scan is a net, not a proof: a secret in an odd shape passes.
  **Files that a `.gitignore` of the slice ignores are NOT taken into the result** (build output, logs): the
  client warns in `client.log` (`WARNING: N path(s) ignored by a .gitignore of the slice were NOT taken into the
  result ...`) and lists them in `tasks/<task_id>/ignored-paths.txt`. A runner that wants such a file in the
  result adds it on purpose: `git add -f FILE` (in `QNX_REPO_DIR`). A file that is part of the slice is never
  ignored, whatever its name.
- (1.12.1) Installed dependencies (`node_modules/`, `bower_components/`, `.pnpm-store/`, `.venv/`) that the base
  commit does not track are never part of a result: the client names them in the task repo's `.git/info/exclude`.

The runner writes `<task_dir>/result.json`: `{"outcome": "pass"|"fail"|"blocked"|"error", "steps": [{"n": 1,
"r": "ok"}], "findings": [{"code": "wrong_total", "step": 3, "sev": 2}]}`. Every string is a short code
(`[A-Za-z0-9_.:-]`, at most 64 characters). Free text is not sent: the client replaces such a result with
`error / result_not_coded`. A non-zero exit code or a missing file gives `error / runner_failed`.

`tools/sample_runner.py` is a working example (it also calls the bridge when one is offered, and for a
task with code it adds one line to `QNX_SAMPLE_CHANGE.md` in the repository so that the way back can be seen).

## 6a. A real git host (phase A2): the ready publish script

In the lab (phase A1) nothing is needed: `QNX_PUBLISH_CMD` stays empty and local bare repositories under
`<state dir>/result-repos` stand in for the git host. For a real git host the skill ships the script:

```
# 1. the token of YOUR git host account, in a file only you can read (never in config.env, never in a variable)
install -m 600 /dev/null /home/qnx/keys/git-host.token      # then put the token into it, one line, with an editor
# 2. config.env
QNX_PUBLISH_CMD=$SKILL_DIR/examples/publish-github.sh
QNX_GIT_TOKEN_FILE=/home/qnx/keys/git-host.token
QNX_REPO_ALLOW=https://github.com/                          # where the master's temp repos are
# 3. ./check.sh   -> PASS: the git host credential file (QNX_GIT_TOKEN_FILE) is a plain file of this user, mode 600
#    ./run.sh stop; ./run.sh start
```

| Value | Meaning |
|---|---|
| `QNX_GIT_TOKEN_FILE` | REQUIRED for the script. A plain file of this user, mode 600 (or 400), the token on one line. GitHub: a token that may create public repositories and push (classic: scope `public_repo`; fine-grained: Administration and Contents, read and write). Best: a token of an account used for these temp repos only |
| `QNX_GIT_ORG` | make the result repos in this organisation (empty: the token's own account) |
| `QNX_GIT_API` | empty = `https://api.github.com`. Must be `https://` (the token is never sent in the clear) |
| `QNX_GIT_BASE` | empty = `https://github.com` (where the repo is pushed to and cloned from) |

What the script does, as `CMD NAME BARE_REPO_PATH`: checks the token file (a file that is missing, a link, not
yours, not mode 600 or not one line is not read: exit code 1), creates the PUBLIC repository `NAME` (one API
call), pushes the branches of the local bare repository, prints `https://github.com/<owner>/<NAME>.git` as its
last line. The token reaches curl through standard input and git through a helper that reads the file: it is
never on a command line, never in a URL, never printed, also not when the shell is traced. A repository that
was made but could not be filled is removed again when the token may do that. Any failure is `publish_failed`
in the result; the script's own words are on its stderr when you run it by hand (troubleshooting table).
Removing a result repo that is not needed any more (the token needs the right to delete repositories:
classic `delete_repo`): `examples/unpublish-github.sh NAME URL` (NAME and URL: `grep 'result repo'
$QNX_STATE_DIR/client.log` and the result); it removes nothing but a temp repo (`r-` and 32 hex characters
under `QNX_GIT_BASE`).

Proven in the lab against a stand-in of the git host's API only (sheets C14, master sheets M16), never against
a real host and never with a real token. Another git host: write your own command with the same contract
(`CMD NAME BARE_REPO_PATH`, clone URL as the last line of stdout, exit code 0).

## 7. Refusals and errors

| What happens | What the client does |
|---|---|
| key file mode is not 600 | `REFUSED: key_file_mode`, exit 2, nothing connects |
| key file malformed, seed and public key differ, address not `tls://` | `REFUSED: bad_key_file`, exit 2 |
| program is not the release named in the key file | `REFUSED: release_mismatch`, exit 2 |
| capability tag outside the vocabulary | `REFUSED: bad_capabilities`, exit 2 |
| broker certificate not from the pinned authority, broker unreachable | `REFUSED: cannot connect`, exit 4 |
| `--caps` holds `repo` and `git` is not on the node | `REFUSED: the capability 'repo' ... needs git on this node`, exit 2, nothing connects |
| task with code: the repo is not under an allowed prefix, cannot be fetched, or does not hold the commit the signed task names | the runner is NOT started; nothing of the repo stays; result `blocked` with one coded finding: `repo_url_not_allowed`, `repo_fetch_failed`, `repo_base_mismatch` or `git_failed` |
| task with code: the change is larger than `--patch-max-mb`, or the client's own repo cannot be made | no result repo is named; result `error` with `patch_too_big`, `publish_failed` or `result_repo_failed` |
| task with code: the runner's change holds a path of the deny list, a text that looks like a key or a token, a link or a git link | NOTHING is published (no repo at the git host, no local result repo, no `patch.diff`); result `error` with `secret_in_result` (or `link_in_result` when links are the only hits); the paths and rules are in `client.log` and `tasks/<task_id>/refused-paths.txt`, never the text |
| `--runner-env` holds something that is not a variable name (`A=B`) | `REFUSED: --runner-env (QNX_RUNNER_ENV) takes NAMES of environment variables ...`, exit 2, nothing connects |
| key not in the broker's list (or removed while running) | `REFUSED: ... refuses this key`, exit 4; no endless reconnect |
| task without a valid master signature, expired, malformed, file hash wrong | signed answer `refused` with the code (`bad_signature`, `expired`, `bad_task`, `missing_file`, `bad_file_hash`, `bad_spool`: the task's spool folder is a link or not a folder); the task never runs |
| note without a valid master signature, for another cid, or replayed | answered `{"ok": false, "code": ...}` (`bad_signature`, `not_for_me`, `replay_nonce`); nothing is stored |
| no session note within `--session-wait` | result `blocked` with finding `no_session` |
| (1.3.0) a task that names a files repo (`files_repo`: task files over 50 KiB, from the master APP 1.3.0) | the runner is NOT started; result `blocked` with finding `files_fetch_failed`; use the client app 1.3.0 for such tasks, or have the master send the file through a task repo |
| (1.3.0) a message of this client would be larger than 96 KiB | not sent (`too_large`); a result is cut to fit instead (finding `result_cut`, the whole result stays in `tasks/<task_id>/result.json`) |
| result not acknowledged (broker or dispatcher away) | stays in the outbox, sent again as a new envelope after the next announce |
| the master's answer to a second try of a result | the master counts the FIRST result; it sends its stored receipt again (same verdict) and no `rejected` one. The client renews `receipts/<task>.json` when the verdict is the same |
| a later receipt with ANOTHER verdict, or one that only says `not_open` / `not_assigned` / `task_hash_mismatch`, for a task that has a receipt with a real verdict | the stored receipt stays (it is the contributor's proof, 11.8); the later note is appended, signed, to `receipts/<task>.later.jsonl`; `client.log` names both. The note is still answered `{ok: true}` |
| connection lost | reconnects by itself and announces again with `holding` |

`client.log` holds coded lines only (no payloads, no key material); `status.json` shows `connected`,
`registered`, `announces`, the queue and the outbox.

## 8. Security notes

- **The key file holds the secret seed.** Keep it mode 600; the client refuses any wider mode. Never print,
  copy, commit or send it. The client reads it once, signs with it in memory and writes it nowhere.
- **Honest limit:** the user who made the key file also knows the seed (plan R5-4).
- **Pinning.** The client talks only to a server whose certificate comes from the authority in the key file,
  and obeys only tasks and notes signed by the master key in the key file. A broker that was cloned or taken
  over can therefore delay or drop work but cannot make the client run a forged task.
- **Replay.** A master note is taken once (nonce guard, saved in `state.json`); a task id is taken once.
  Every message the client sends is a new signed envelope.
- **Life of a message.** Short messages (announce, offer answer, task answer, session request) live 300 s. A
  result and the `started` status live as long as their task and at least 7 days, because the broker keeps
  them for a master that is away; the master takes each once (its replay guard keeps the nonce that long, and
  a task takes one result only).
- **TLS first.** The client does the TLS handshake before anything else (`tls_handshake_first`) and reads the
  server's greeting only inside TLS; a server that greets in plain text is not talked to.
- **The bridge** listens on 127.0.0.1 only, on a random port, only while a `k1` task runs. It forwards only
  the method, the path (it must begin with `/`, else `400 bad_request` and nothing is sent), the headers
  `content-type`, `authorization`, `cookie`, `accept` and the body; requests are signed; the instance answers only into the
  client's own reply prefix. Of the answer it writes the status, the body and the headers `content-type`,
  `location` and `set-cookie` (one `set-cookie:` line per cookie, at most 20), each value checked again
  (`qnx_common.answer_headers`: printable ASCII, no CR/LF or other control character, at most 4096 characters,
  else dropped), so a runner or browser can log in to the application by cookie (sheets C6-08, C6-09).
- **Only coded fields leave the client.** Free text from a runner is not sent.
- **The result repo is PUBLIC, so the client scans before it publishes.** Every path the runner changed is
  checked against the deny list by name and by content and for links (the same rules as the master's slice
  scan, `qnx_common.py`), on the bytes that would be published; one hit and nothing is published
  (`secret_in_result`). Only the final change travels, as one commit: the runner's history does not. The
  master reviews the returned change again, but that comes AFTER publication, so this scan is the one that
  protects the node. It is a net, not a proof.
- **The runner gets a minimal environment**, never the client's (`QNX_RUNNER_ENV` names what else it needs).
  Honest limit: the runner is your own program and runs as the same user, so it can still READ files of this
  node (the key file, the token file) when it is written to do so; the minimal environment and the scan stop
  accidents, not a runner that means harm. Run only a runner you trust, or run the client as a user of its own.
- **The git host credential** is a mode-600 FILE whose path the publish command is told
  (`QNX_GIT_TOKEN_FILE`); never the secret itself in `config.env` or in a variable. The client never reads
  it; `check.sh` checks the file's mode.
- **No other client is visible.** The broker's permissions give a client its own subjects only.

## 9. What this skill does NOT do

- It does not make, change or distribute keys and does not decide whether its key is listed.
- It does not pick tasks, see other clients or talk to the master directly (everything goes through the broker).
- It does not execute task files, and it does not send scripts or prose. The one thing besides coded fields
  that goes back is the NAME of the client's own temp git repo (`repo {url, ref, head}`); the work itself is
  in that public repo, never in a message.
- It does not slice code, review or apply a result (skill `nats-role-master`). It does not create accounts or
  repos on a git host by itself and holds no git host credential: the publish command does that
  (`QNX_PUBLISH_CMD`: the shipped `examples/publish-github.sh` or your own), with a credential file only it
  reads. It does not keep a repo private: both temp repos are public by design, so a runner must never write
  a secret into the repository (the client's scan before publishing is a net for that, not a proof). It does
  not remove a result repo from a git host by itself (`examples/unpublish-github.sh`, by hand).
- It does not submit anything to the QualityCheck platform.
- It does not listen on any network address except the loopback bridge.
- It has no flood or rate handling (out of scope by the user's ruling).

## 10. Lab and sheets

```
cd nats-role-client
../nats-role-broker/lab/run_in_ns.sh python3 sheets/run_sheets.py          # all sheets
../nats-role-broker/lab/run_in_ns.sh python3 sheets/run_sheets.py C5       # one tool feature
../nats-role-broker/lab/run_in_ns.sh python3 sheets/run_sheets.py C5-03    # one sheet
../nats-role-broker/lab/run_in_ns.sh python3 sheets/run_sheets.py --again  # all; a failed sheet is run once more alone (loaded host); both results are recorded
```

The sheets use the lab harness of the broker skill and the master skill's tools (`QNX_SKILLS` names the
directory that holds the three skills side by side). At least 5 sheets per tool feature (C1 to C16: 135 sheets; C10 = the
offer answers, the grant and the own queue, C11 = a task with code: clone the task's temp repo, return the work
in the client's own temp repo, C12 = files of the runner that a `.gitignore` of the slice ignores, C13 = the
scan of the runner's change before the result repo is published, one commit only, the runner's minimal
environment, C14 = the ready publish / unpublish scripts against a stand-in of the git host, C15 = the front
matter of SKILL.md: the description within 1024 characters, `scripts/skill_md_check.py`);
`sheets/INDEX.md` lists them, `sheets/RESULTS.md` holds the last lab run.
