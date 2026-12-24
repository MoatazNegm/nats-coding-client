# QNX three-role NATS protocol (master, broker, clients)

This file is the same in the three role skills. Plan: `qnlean-contributors-nats-plan.md` section 18.

## 1. Relation to the existing NATS skills (same NATS, amended)

- `nats-instant-module` gives the model this work keeps: a user list in the server configuration, applied
  by a reload; default deny; per-identity subjects; a JSON envelope `{request_id, data}` /
  `{request_id, error{code, message}}` with schema checks at the boundary. Amended here: the users are NKey
  PUBLIC keys instead of user names with passwords; the list is written by the dispatcher from the master's
  signed key list instead of by `mint_module_credentials.sh`; there is no admin sniffer and no `>` user; TLS
  is done by the server itself, handshake first (`handshake_first: true` at the server, `tls_handshake_first`
  in every role's connection: nothing is sent or read in plain text); the server image is pinned; no
  WebSocket; no JetStream and no store of any kind (only small signed messages pass: section 9).
- `nats-http-proxy` gives the idea of the bridge: HTTP carried as request and reply over NATS. Amended
  here: every request is a signed envelope on the client's own session subject, the answer comes back only
  into the client's own reply prefix, and the bridge listens on loopback only while a task runs. The
  `{request_id, data}` shape is kept inside the envelope.
- The module mode of the Smart Pole use is NOT touched: no file of those skills is changed. The role skills
  are new files beside them, and the lab broker is never the Smart Pole broker.

## 2. Keys and identities

- Keys are NATS NKeys of the user type. Public key: 56 characters, starts with `U`. Seed: starts with `SU`.
- `cid` = first 12 characters of the base32 sha256 of the public key. It comes from the key, never from a
  payload.
- Master key: made by `master_key.py init`; its public key is fixed in the broker (`broker.json`).
- Broker's own keys: dispatcher and system-event reader, made by `broker_setup.py`.
- Client keys: made and sent by the user (`user_keytool.py new`); lab keys with `--lab`.
- Session instance keys: made by `master_service.py` per session, role `instance`, `serves: <cid>`.

## 3. Subjects and permissions (plan 18.7; default deny)

| Who | May publish | May subscribe |
|---|---|---|
| Master | `qnx.m.>` | `qnx.b.>`, `_INBOX.m.>` |
| Dispatcher | `qnx.b.>`, `qnx.c.*.down.>`, `_INBOX.>` (replies) | `qnx.m.>`, `qnx.c.*.up.>`, `_INBOX.d.>` |
| Client `<cid>` | `qnx.c.<cid>.up.>`, `qnx.c.<cid>.sess.>`, the reply to a request it received (`allow_responses`, 1 reply, 15 s) | `qnx.c.<cid>.down.>`, `_INBOX.<cid>.>` |
| Session instance serving `<cid>` | `_INBOX.<cid>.>` | `qnx.c.<cid>.sess.>` |
| System-event reader (account `SYS`) | `$SYS.REQ.SERVER.PING`, `$SYS.REQ.SERVER.*.KICK` | `$SYS.ACCOUNT.QNX.CONNECT`, `$SYS.ACCOUNT.QNX.DISCONNECT`, `$SYS.SERVER.*.CLIENT.AUTH.ERR`, `_INBOX.s.>` |

| Subject | From -> to | Payload |
|---|---|---|
| `qnx.m.keys.set` | master -> dispatcher (request) | envelope kind `keys`, data `KeyList` |
| `qnx.m.task.file` | master -> dispatcher (request) | envelope kind `file`, data `Chunk` |
| `qnx.m.task.put` | master -> dispatcher (request) | envelope kind `task`, data `Task` |
| `qnx.m.task.withdraw` | master -> dispatcher (request) | envelope kind `withdraw`, data `{task_id}` |
| `qnx.m.pause` | master -> dispatcher (request) | envelope kind `pause`, data `{paused: bool}` |
| `qnx.m.notice` | master -> dispatcher (request) | envelope kind `notice`, data `{to: cid, type: session|receipt|withdraw, task_id, ...}` (coder 1.6 adds the types alive, received, go, reject, answered, drop, warn_loop, done_ask: `{to, type, task_id[, code]}`, `alive` with task_id "", `done_ask` with the code 1..5); forwarded unchanged |
| `qnx.m.ack` | master -> dispatcher | envelope kind `ack`, data `{upto: n, epoch: e, resend: bool}`: `n` events of broker set-up `e` are taken. Answer (when asked as a request): `{ok, open, epoch, low, next}` |
| `qnx.b.evt.<type>` | dispatcher -> master | event record (section 6) |
| `qnx.c.<cid>.up.announce` | client -> dispatcher (request) | envelope kind `announce`, data `Announce` |
| `qnx.c.<cid>.up.leave` | client -> dispatcher (request) | envelope kind `leave`, data `{}` |
| `qnx.c.<cid>.up.status` | client -> dispatcher (request) | envelope kind `status`, data `{task_id, state}`: short codes only (else `not_coded`); passed to the master unchanged |
| `qnx.c.<cid>.up.result` | client -> dispatcher (request) | envelope kind `result`, data `Result`; passed to the master unchanged, or refused and NOT passed on when its `repo` is not a plain repo name: a password, token or query in the URL (`bad_repo_url`), a bad branch or commit id (`bad_result_repo`). Every client message: plain task id and nonce (`bad_task_id`, `bad_nonce`) |
| `qnx.c.<cid>.down.offer` | dispatcher -> every capable client at the same time (request) | `{q: <offer id>, task_id, name, needs[], repo: {bytes} or null, window}`: what the task is (for a task with code: the size of its slice), never its text, its files or the name of its temp repo; answer: envelope kind `offer_answer`, data `{re: q, task_id, ready, busy, queued}` |
| `qnx.c.<cid>.down.grant` | dispatcher -> the ONE client that gets the task (request) | `{q, task_id, by: ready or round_robin}`; answer `{ok}`; the files and the task follow |
| `qnx.c.<cid>.down.withdraw` | dispatcher -> the clients that did not get it (no answer) | `{q, task_id}`: this offer is over |
| `qnx.c.<cid>.down.busy` | (a dispatcher before the offers; a client still answers it) | `{q: <question id>}`; answer: envelope kind `busy`, data `{re, busy, queued}` |
| `qnx.c.<cid>.down.file` | dispatcher -> client (request) | `Chunk`; answer `{ok}` |
| `qnx.c.<cid>.down.task` | dispatcher -> client (request) | `{task: <the master's envelope, unchanged>}`; answer: envelope kind `task_answer`, data `{re, task_id, state: started|queued|done|refused, place, reason}` and no other field: `place` is a whole number from 0 to 100000 (the place in the client's own queue; 0 when it starts at once), `reason` is empty or ONE short code (`[A-Za-z0-9_.:-]`, at most 64 characters; with `refused` only), `task_id` is the task's id (empty only in a refusal of a task the client could not read). The dispatcher keeps `state`, `place` and `reason` (events `task.assigned`, `task.refused`), so an answer with anything else (a text or a list as `place`, a URL or a sentence as `reason`, a made-up field) is NOT taken (`bad_reply`): it counts as not given, the client is taken off the register (`unanswered_task`) and the task is dispatched again |
| `qnx.c.<cid>.down.notice` | dispatcher -> client (request) | the master's envelope, unchanged; answer `{ok}` |
| `qnx.c.<cid>.sess.<task_id>` | client -> its session instance (request) | envelope kind `sess`, data `{request_id, data: {method, path, headers, body_b64}}`; answer `{request_id, data: {status, headers, body_b64}}` or `{request_id, error: {code, message}}`. The instance sends a request only to its configured loopback upstream (`http://127.0.0.1:PORT`): `path` begins with `/` (never `//`, no space or control character), `method` is one of GET, HEAD, POST, PUT, PATCH, DELETE, OPTIONS, `headers` only `content-type`, `authorization`, `cookie`, `accept` (other names are dropped); anything else is answered `error {code: bad_request}` and nothing is sent upstream. A 3xx of the application is returned as it came (status and `location`), never followed. The answer's `headers` hold only `content-type` and `location` (one text each) and `set-cookie` (a LIST of every value in order, at most 20); a value that is not 1 to 4096 printable ASCII characters (space and tab allowed; no CR, LF or other control character) is dropped (`qnx_common.answer_headers`). The client's bridge refuses a request target that does not begin with `/` (`400 {error: bad_request}`, nothing sent) and gives an instance error code back in its answer (`{error: <code>}`); it checks the answer headers again with the same rule and writes one `set-cookie:` line per value |

## 4. The signed envelope (plan 11.4)

```
{schema: "qnx/1", kind, cid, task_id, seq, nonce, issued_at, expires_at, payload_sha256, data, sig}
```

`sig` = signature of the sender's key over the canonical JSON (sorted keys, no spaces) of all other fields,
base64url. `cid` is the sender's cid; the master writes `master`. `kind` binds the envelope to one message
type (an addition to the field list of 11.4, so that a signed answer cannot be replayed as another message).
A receiver refuses, in this order: wrong shape (`bad_schema`), `bad_signature`, `bad_kind`, `bad_cid`,
`bad_payload_hash`, an issue time more than 5 minutes in the future (`clock_skew`), `expired`, a nonce seen
before (`replay_nonce`), a sequence number that does not grow (`replay_seq`, per sender and kind).
Short messages live 5 minutes; a task lives until its `expires_at`. A client's `result` and `status` live as
long as their task and at least 7 days (`result_expiry`): the broker keeps them in an event until the master
acknowledges it, and a master that was away longer than 5 minutes must still be able to take them; the
receiver's replay guard keeps the nonce until the envelope's `expires_at`, so the long life opens no replay.
EVERY message is a new envelope; the 60 second announce is never a reused one. Lab only: `QNX_SHORT_TTL=N`
shortens (never lengthens) the life of a short message.

Who checks what: the dispatcher checks every master message (master key from `broker.json`) and every client
message (key from the applied list). The client checks tasks and notes against the master key in its key
file (a task is deduplicated by `task_id`, a note by its nonce). The master checks every client envelope the
broker passes on against the key in its OWN list.

## 5. Message data

- `KeyList {version, keys[{public_key, role: client|instance, serves}], terms_sha256}`: always the whole
  list; `version` must grow; an empty list is valid; the master's and the broker's own keys are never in it.
- `Task {task_id, task_hash, name, description, needs[], files[{name, sha256, bytes}], expires_at}` and, for a
  task with code only, `repo {url, ref, base, bytes}`: the NAME of the master's temp git repo, its branch, the
  commit the work starts from and the size of the slice (section 9; such a task must need the tag `repo`).
  `task_hash` = sha256 over name, description, needs, the files' hashes, the instance image hash and, when
  there is one, the repo's url, ref and base; (1.3.0) a task may also hold `files_repo {url, ref, files[]}`
  (section 11), whose ref and every file's name, sha256 and size are part of `task_hash` too (not its
  per-send url, so two sends of the same task keep one hash).
- `Chunk {task_id, name, i, n, b64}`: (1.3.0) exactly ONE chunk per file (`i: 0, n: 1`), at most 50 KiB raw;
  the file is checked against the signed manifest. A larger file goes by a files repo (section 11).
- `Announce {capabilities[], client_version, holding[], terms_sha256}`: tags only (`^[a-z0-9][a-z0-9.]{0,31}$`).
- `Result {task_id, task_hash, outcome: pass|fail|blocked|error, steps[{n, r}], findings[{code, step, sev}],
  result_hash}`: every string is a code (`^[A-Za-z0-9_.:-]{1,64}$`); `result_hash` = sha256 over outcome,
  steps and findings. The result of a task with code may also hold `repo {url, ref, head}`: the NAME of the
  client's OWN temp git repo with its work, the branch and its commit (never the work itself).
- (coder 1.6.0) Done stats: a client's status `done:m<MODEL>:e<EFFORT>:k<KTOKENS>:s<SECONDS>` for the task it hands
  over (sent right before its result; `MODEL`, `EFFORT` `[A-Za-z0-9_.-]{1,40}`; `k` thousands of tokens and `s`
  seconds, whole numbers from 1; at most 64 characters like every code): the totals of every subagent run of every
  round of the slice on that client, with the highest model and effort used. The master keeps them (`done_stats`);
  with none, or one not of this form, it sends the notice `done_ask` (`code` = the ask number 1..5) at most 5 times,
  10 minutes apart, then records defaults (10k tokens, 180 s, `unknown`, flagged `defaulted`).
- Capability vocabulary (fixed by the master skill): `k1`, `ui`, `api`, `lang.ar`, `lang.en`, `repo` (the client
  can take a task with a temp git repo; it needs `git`).

## 6. Events for the master

`{n, epoch, type, ts, body}` on `qnx.b.evt.<type>`; `n` is a running number, `epoch` names one broker
set-up. Kept by the dispatcher until acknowledged (`qnx.m.ack`). An acknowledgement drops events only when its
`epoch` is the dispatcher's own (another epoch, or none, counts as `upto` 0), so the numbers of an earlier set-up
never acknowledge the events of a fresh one. `resend: true` sends the open events again in order (at most once a
second for the same `upto`). The master asks with a request at its start, after a reconnect and when a number is
missing (once per awaited number, again after 5 s): from the answer it learns the epoch (a new one is recorded as
`broker.epoch` and the count restarts at 0) and the lowest open number `low` (`next` when nothing is open); numbers it
waits for below that do not exist any more and are recorded as `events.lost {epoch, from, to}` and skipped. Types: `keys.applied`, `register.announce`,
`register.remove` (`why`: `left`, `gone`, `key_removed`, `unanswered_task`; `held`: task ids),
`register.reset`, `task.held` (`reason`: `no_capable_client`, `no_answer`, `paused`), `task.assigned` (`cid`, `state`,
`place`, `by`: `ready` = the client answered the offer first, `round_robin` = nobody was ready, it queues the task), `task.refused` (`cid`, `reason`: the client's refusal code), `task.expired`, `task.withdrawn` (`was`, `cid`), `client.unanswered` (`cid`, `task_id`: no answer to the task, or an answer that was not taken), `client.duplicate`,
`client.refused_message`, `status` (client envelope), `result` (client envelope, unchanged), `refused`
(a refused connection), `paused`.
The master does not rely on the broker for what it keeps of a `task.*` event (two of them carry fields of a
client's answer): `task_id` must be a plain id, `cid` a client id, `place` a whole number from 0 to 100000, `state`
one of `started`, `queued`, `done`, and `by`, `reason`, `was` empty or one short code. A field that is anything
else, or a made-up field, is left out of the audit copy, of `assign.json` and of the task record; the audit record
then holds `fields_refused {code: bad_task_event, sha256}` (the SHA-256 of the body as it came). Without a plain
task id the record is `{refused: bad_event, sha256}` and the event is not handled (`master_service.py` `task_event`).

## 7. State on disk

- Broker directory: `broker.json` (fixed part), `nats-server.conf`, `accounts.conf` (written by the
  dispatcher), `state.json` (applied list, tasks, order, open events, pause flag, round robin pointer, replay
  guard, epoch), `register.json` (snapshot for reading), `refused.jsonl`, `spool/<task_id>/`, logs, pid files,
  no store directory (the broker keeps no code; a task in `state.json` holds at most the NAME of a temp repo).
- Master directory: `master.json`, `keylist.json`, `bans.json`, `seq.json`, `audit.jsonl` (+ `.head`),
  `tasks/<task_id>/{task.json, files/, assign.json, result.json, verdict.json}`, `receipts/`, `sessions/`,
  `service-state.json` (events taken, replay guard, open sessions, held statuses), `announced.json`,
  `judge-queue.jsonl`, `paused.json`, `slices/<slice_id>/{SLICE.json, tree/}`, `repos/<repo_id>/repo.json`
  (the name of a published temp repo; no key), `temp-repos/<repo_id>.git` (the local bare repository: the lab
  stand-in for the git host), `tasks/<task_id>/{patch.diff, patch-review.json, send.lock}`, the
  optional `slice-deny.txt`. `keylist.json` holds `keys` (the local list), `sent_keys` (the client keys
  the operator last applied: the only base the session code and `stop-key` send) and `all_out` (stop-all in
  force). `task.json` and `verdict.json` are changed under a lock file (`*.lock`); `receipts/<task>-<cid>.json`
  holds the receipt envelope and `delivered`.
- Client directory: `state.json` (queue, running, done, outbox, replay guard, sessions), `status.json`,
  `seq.json`, `spool/`, `tasks/<task_id>/{task.json, files/, result.json, session.json}`, `receipts/`; while a
  task with code runs also `tasks/<task_id>/repo/` (the clone of the task's temp repo, removed when the task
  ends) and after it `tasks/<task_id>/patch.diff` (the client's own copy of its change),
  `tasks/<task_id>/ignored-paths.txt` (only when a `.gitignore` of the slice ignored a file of the runner) and
  `result-repos/<name>.git` (the client's own temp repos with results: the lab stand-in for its git host).
- One install, one process: `dispatcher.lock` and `lab-ns.lock` (broker directory), `service.lock` (master
  directory) and `client.lock` (client directory) are held (an exclusive `flock` that is not waited for) by the
  dispatcher, the lab namespace holder, the master service and the client for their whole life. A second one
  ends at once with `REFUSED: a ... of this install runs already`, exit code 5, and changes nothing. The file
  holds `NUMBER start=TICKS id=START_ID` of its holder. `start.lock` (broker directory) is held only while
  `broker_ctl.py start` works (a second start waits for it). A lock ends with its process; the files are never
  removed and mean nothing when nobody holds them.
- Client key file `qnx-client-key/1` (mode 600): `seed, public_key, cid, broker_url, ca_pem,
  master_public_key, client_release_sha256, lab`.

## 8. Verdicts of the master (plan 11.5)

`accepted` (`gold_match`, `quorum_agreed`, `our_rerun_*`), `rejected` (`gold_mismatch`, `not_assigned`,
`not_open`, `task_hash_mismatch`, `our_rerun_*`), `pending_quorum` (`waiting_second_key`), `needs_rerun`
(`quorum_disagree`, `fail_claim`, `sampled`). A result that fails the signature, the list or the coded-field
check is refused and only recorded in the audit copy (`result.refused`).

`needs_rerun` ends by our own re-run only: the judge command of the master service, or `master_judge.py accept |
reject | run` (`by: command | hand` in `verdict.json` and in the audit record). A final verdict is written once
(`already_judged`). A result is paired for a quorum only with a result that is still `pending_quorum`.
Other audit records of the master service: `status.rejected` (`not_assigned`: a `started` from a client the task
was not given to), `session.refused` (the client's key is not in the applied list, or stop-all), `session.start`,
`session.end`, `keylist.not_sent` (a session or `stop-key` list was not sent because stop-all is in force).
A receipt that was not delivered is sent again as a new note when its client announces.

## 9. Offer / first-ready dispatch and the temp git repos of a task with code

**Offer (plan 18.5).** For every task the dispatcher sends ONE offer to all capable clients at the same time
(capable = every tag of `needs` is announced and the key is in the applied list). The offer says what the task
is (`task_id`, `name`, `needs`, the SIZE of a slice) and never holds the task's text, its files or the name of
its temp repo. A client answers with its own signed envelope bound to that offer: `ready` when nothing
runs, nothing waits in its own queue (1.15.0: it holds fewer tasks than its capacity) and no other offer is in hand; otherwise not ready (`busy` true when a
task runs or waits). The FIRST `ready` wins: the dispatcher sends `grant` (`by: ready`) to that client, then
the files and the task, and `withdraw` to the others. Answers that come within the tie time (`--offer-tie`,
`QNX_OFFER_TIE`, default 0.05 s) of the first `ready` count as coming together with it; of those the ring
order decides, so equally idle clients take turns. With the tie time 0 nothing is re-chosen: the client
whose `ready` the dispatcher read first gets the task. A `ready` holds its client for that offer until the grant, the withdraw or
the end of the offer's time plus `--offer-hold` (client, default 10 s).

**Fallback.** No `ready` within the offer window (`--offer-window`, `QNX_OFFER_WINDOW`, default 3 s; the wait
ends earlier when every client has answered): the old rule. Round robin among the capable clients that
ANSWERED the offer (ring = order of first announce, start after the pointer = the last receiver); that client
is granted the task `by: round_robin` and puts it into its own queue on its disk. A client that did not
answer the offer is passed over and never given a task unasked. Nobody answered: the task is held
(`no_answer`). The rules for held tasks, no capable client, withdrawn tasks, vanished clients, re-dispatch and
the pause (checked again after the offer; an open offer is then withdrawn) are unchanged.

**Temp git repos (user order 2026-11-24).** Messages through the broker are SMALL: a task is its text (the
manifest and `.md` / `.json` / `.txt` files: what is wanted, the steps, the needs) plus the NAME of a temporary
git repo that holds the code slice. No code, no bundle and no key ever travels through NATS, nothing is sealed
or encrypted, and the broker keeps no store (no JetStream).

1. The master cuts a rough slice of a source tree, SCANS it for secrets (deny list by name and by content, no
   links, no `.git` inside, size cap) and only then publishes it as a new temp git repo with one commit. The
   repo is PUBLIC: anyone who has its name can read it, so the scan is the protection, and it comes first.
2. The signed task holds `repo {url, ref, base, bytes}` and the tag `repo` in its needs. The offer shows only
   `repo: {bytes}`; the granted client receives the task and with it the name.
3. The client clones the repo (the URL must begin with one of its allowed prefixes, `QNX_REPO_ALLOW`), checks
   out exactly the commit `base` of the signed task (another commit: `repo_base_mismatch`) as
   `tasks/<task_id>/repo` and starts the runner there (`QNX_REPO_DIR`, `QNX_REPO_BASE`). The runner gets a
   minimal environment (`PATH`, `HOME`, `LANG`, `TMPDIR` ..., the `QNX_*` values of its task, and the names in
   the client's `QNX_RUNNER_ENV`), never the client's own.
4. Everything the runner changed against `base` (committed or not, new files too) becomes ONE commit on
   `base` (the runner's own commits do not travel). The client SCANS every changed path, as it would be
   published, with the same rules as the master (deny list by name and by content, no links;
   `qnx_common.scan_change`; its own lines in `<state dir>/result-deny.txt`). One hit: nothing is published,
   the result is `error` with `secret_in_result` (or `link_in_result`). Only then the commit becomes the
   branch `result` of the client's OWN new temp repo (public as well). The signed result names it:
   `repo {url, ref, head}`. Nothing changed: no `repo` in the result.
5. The master fetches that repo by its name (the URL must begin with one of the master's allowed prefixes,
   `QNX_RESULT_ALLOW`: `https://` only by default; a host that is written as a loopback, private or
   link-local address or `localhost` passes only by a prefix that names exactly that host), checks that the branch is the commit `head` of the signed result and that it is built
   on `base`, takes the difference `base..head` as `patch.diff`, tries it on its own copy of the slice, reviews
   it (deny list by name and by content, no links) and applies it to the source tree only when the whole patch
   fits (`git apply --check` first).

A repo name is a git URL of a plain kind only: an absolute path, `file:///`, `git://`, `https://` or `ssh://`.
A transport that runs a command (`ext::`, `fd::`), a password or token in the URL, an option (a leading `-`),
`..` and blanks are refused everywhere (`bad_repo_url`): by the master tool, by the dispatcher and by the
client. Git hosting is transport-agnostic. Each side creates its repo with ITS OWN git host credential, which
stays on its node: a publish command (`QNX_PUBLISH_CMD`: `CMD NAME BARE_REPO_PATH`, prints the clone URL as
its last line; the shipped `examples/publish-github.sh` of the master and client skills, or the operator's
own) reads it from a mode-600 FILE whose path it is told (`QNX_GIT_TOKEN_FILE`); the tools never read, print
or send it, and a runner gets neither the token nor the file's name. In the lab a local bare repository stands in for the git host (`<master dir>/temp-repos/`,
`<client state dir>/result-repos/`); `QNX_REPO_URL_BASE` / `QNX_RESULT_URL_BASE` name the URL under which such
a directory is served (default: its path). git always runs without the node's git configuration and without
hooks, and never asks: no terminal prompt, and ssh only as `ssh -o BatchMode=yes`.

| Who | Sees |
|---|---|
| broker node (server, dispatcher, `state.json`) | the task text and the two repo NAMES; never code, never a credential |
| the granted client | the task and the name of the master's repo; it clones the repo from the git host |
| every other listed client | the offer: id, name, needs, the size of the slice |
| anyone on the network who learns a repo name | the repo: it is public. This is by design; the master's scan before publishing is what keeps secrets out |

Limits: the master's cap for a slice and its repo is `--max-mb` (`QNX_SLICE_MAX_MB`, default 20), a client's cap
for the change it returns `--patch-max-mb` (`QNX_PATCH_MAX_MB`, default 8), the master takes at most
`--patch-max-mb` (default 8) from a client. Codes a client reports in a `blocked` or `error` result of a task
with code: `repo_url_not_allowed`, `repo_fetch_failed`, `repo_base_mismatch`, `git_failed`, `patch_too_big`,
`publish_failed`, `result_repo_failed`, `secret_in_result`, `link_in_result` (the client's own scan before it
publishes: nothing was published). Refusals of the master's `patch`: `result_url_not_allowed`,
`result_fetch_failed`, `result_head_mismatch`, `result_not_on_base`, `slice_changed`, `patch_too_big`.

## 10. Tenants and accounts (broker 1.3.0)

A broker may hold several tenants: independent channels, each with its own NATS account, its own master (public
key fixed when the broker owner made the tenant), its own key list and its own dispatcher. Masters and clients
are tenant-free: they see the subjects and permissions of section 3 inside their own account and nothing else.
There are NO imports and NO exports between accounts, so the same subject name in two accounts is two separate
subjects; a subscription never crosses an account (`>` is refused by the permissions anyway).

| Account | User | May publish | May subscribe |
|---|---|---|---|
| `QNX` (tenant #1 `default`, the install of 1.2.x) | its master (fixed at set-up) | `qnx.m.>` | `qnx.b.>`, `_INBOX.m.>` |
| `QNX` | its dispatcher | `qnx.b.>`, `qnx.c.*.down.>`, `_INBOX.>` | `qnx.m.>`, `qnx.c.*.up.>`, `_INBOX.d.>` |
| `QNX` | each client / session instance of ITS key list | as in section 3 | as in section 3 |
| `QNX-<id>` (every other tenant) | its master (fixed by `tenant add --master-pub`) | `qnx.m.>` | `qnx.b.>`, `_INBOX.m.>` |
| `QNX-<id>` | its dispatcher (seed `tenant-keys/<id>.seed` on the broker) | `qnx.b.>`, `qnx.c.*.down.>`, `_INBOX.>` | `qnx.m.>`, `qnx.c.*.up.>`, `_INBOX.d.>` |
| `QNX-<id>` | each client / session instance of ITS key list | as in section 3 | as in section 3 |
| `SYS` (system account) | the broker's event reader alone (one key for the whole broker) | `$SYS.REQ.SERVER.PING`, `$SYS.REQ.SERVER.PING.CONNZ`, `$SYS.REQ.SERVER.*.KICK` | `$SYS.ACCOUNT.<account>.CONNECT` and `.DISCONNECT` for every tenant's account, `$SYS.SERVER.*.CLIENT.AUTH.ERR`, `_INBOX.s.>` |

- A client key is in ONE account only: the tenant that listed it first keeps it, also after it drops the key (and a
  removed tenant's keys are kept for it). Another tenant's list that names the key is applied without it (no word
  to its master), whatever lists follow; only the broker owner frees a key (`tenant release`).
- Each dispatcher reads the connect and disconnect events of its own account only. A refused connection
  (`AUTH.ERR`) counts to ONE tenant: the tenant whose master key it is, or the tenant that holds or held the key; a
  key no tenant ever listed counts to tenant #1 (as in 1.2.x, whatever the number of tenants). That tenant's
  dispatcher writes it to its `refused` record and sends the event `refused` (at most 100 open at a time). A
  dispatcher's, the event reader's or a removed tenant's key counts to nobody: the broker owner's log
  `refused-owner.jsonl` alone.
- A key list that cannot get the broker's configuration lock within 6 s (under the master's 10 s request time) is answered `{ok: false, code: busy}`:
  not applied; the master sends it again.

## 11. The size rule (1.3.0)

| Limit | Where | Over it |
|---|---|---|
| 128 KiB a message | the server (`max_payload: 128KB`) | `Maximum Payload Violation`, the connection is closed |
| 96 KiB a message (`MSG_MAX`) | every master and client message the broker takes; a 1.3.0 master and client before they send | `{ok: false, code: too_large}` (a client's also as event `client.refused_message`); the sender of 1.3.0 refuses to send (`too_large`) |
| 50 KiB an inline task file (`INLINE_MAX`), ONE chunk `i: 0, n: 1` | `Task.files`, `Chunk` | `bad_task`, `bad_chunk`; the master refuses to send it (`too_large`) |
| larger task files | `Task.files_repo {url, ref, files[{name, sha256, bytes}]}`: the NAME of a temp git repo with those files (tag `repo` needed; names end `.md`, `.json` or `.txt`; at most 32 MiB a file, 64 files in all; no name both inline and in the repo); part of `task_hash` (branch and every file's name, sha256 and size; not its per-send URL) | `bad_files_repo`, `bad_repo_url`, `bad_task` |

The master app makes ONE files repo per send (`f-<hex32>`, branch `files`) and deletes it once the granted client
sent the status `files_received` (also on withdraw, refusal or expiry, and a sweep each 60 s). The client app
fetches it, checks every file's sha256 and size, then sends `files_received`; a fetch or check that fails ends the
task `blocked` with the finding `files_fetch_failed`. (The skills never make or fetch a files repo.)

## 12. A standby master: disaster recovery (1.4.0)

A tenant may have a second master, the STANDBY, somewhere else. It waits while the PRIMARY answers, takes over when
the primary is silent, and hands back when the primary returns. Both masters dial out only; the broker is the
referee. A tenant with no standby works exactly as before.

Seats and keys:
- The standby has its OWN key (never a copy of the primary's seed). Its envelopes carry `cid: "standby"`; the
  primary's carry `cid: "master"`.
- The broker owner registers the standby's public key: `./run.sh tenant standby ID --pub UKEY` (`dr.json` in the
  broker root, public keys only; `--remove` while the primary is active). The standby connects as a master user of
  the tenant (publish `qnx.m.>`, subscribe `qnx.b.>`, `_INBOX.m.>`). A key list never names it.
- Clients learn the standby's key only from a DELEGATION NOTE the primary signs: kind `delegation`,
  `{standby_public_key, serial}`, cid `master`, valid one year. The broker hands the newest note out in the answer
  to every announce and sends it at once on `qnx.c.<cid>.down.delegation`. A client keeps the note with the highest
  serial (`delegation.json`); an empty key revokes. With no valid note a client refuses anything the standby signs
  with `not_delegated`. Clients before 1.4 (`qnxc-1.0` to `qnxc-1.3`) are never given a task the standby signed.

Subjects (master to broker, each answered):
| subject | kind | data | who |
|---|---|---|---|
| `qnx.m.dr.lease` | `lease` | `{last_n, mirror_upto}` | both seats, every `QNX_DR_LEASE_EVERY` s (5) |
| `qnx.m.dr.takeover` | `takeover` | `{term, force}` | the follower |
| `qnx.m.dr.handover` | `handover` | `{to, term, why, force}` | the active master (`why`: `failback` or `handover`) |
| `qnx.m.dr.delegate` | `delegation` | `{standby_public_key, serial}` | the primary only |

The lease answer: `{ok, dr, seat, active, term, you_active, failover_ok, lag {events, mirror}, behind,
peer {seen_ago, steady, lag}, epoch, low, next, mirror_next, mirror_low, list_version, paused, delegation}`.

The term: the broker keeps `{active, term}` in its state and writes it BEFORE it answers. A takeover or handover
names the term it saw; a different term is refused `term_mismatch` (compare and set). Each switch adds one to the
term and emits the event `master.switched {from, to, term, why}` (`why`: `lease_lost`, `forced`, `failback`,
`handover`).

Failover: a takeover is refused `active_alive` while the active master was heard within `QNX_DR_FAILOVER_AFTER`
seconds (60), within that time after the broker started, or within `QNX_DR_MIN_SWITCH_GAP` seconds (300) of the last
switch; it is refused `not_caught_up` while the follower has not taken every event. `force` (the operator's `master_dr.py takeover --force`) skips the
checks. A master that gets no lease answer for `QNX_DR_SELF_FENCE` seconds (45) fences itself: it changes nothing
until the broker answers again. The same holds when its own lease went stale without the loop noticing (a process
that was held, a host that was cut off and comes back): every event that arrives before the next lease answer is
handled as a follower handles it (results wait), and a result the other master already judged is never judged again.

Failback: with `QNX_DR_FAILBACK=auto` (the default) the active standby hands back when the primary has been heard
without a break for `QNX_DR_FAILBACK_HOLD` seconds (600) and has taken every event. With `manual` the operator runs
`master_dr.py failback` on the standby. A handover is refused `peer_not_ready` unless `force`.

Fencing at the broker: from the FOLLOWER the broker takes only `lease`, `takeover`, `ack`, `delegation`, a key list
that only removes keys, and `pause: true`; anything else is refused `not_active`. The master's own tools refuse the
same locally while the master follows.

Events: every event goes to both masters. An event is dropped only when BOTH have acknowledged it. A follower away
longer than `QNX_DR_FOLLOWER_KEEP` seconds (3600) or more than `QNX_DR_FOLLOWER_CAP` events (5000) behind is left
behind: the broker emits `standby.behind` once and drops on the active master's word alone. The follower takes
register events and task events, defers results (they are judged by the active master; up to 2000 are kept and
handled at a takeover) and drops status events.

The mirror: when the active master's `keys`, `task`, `withdraw`, `pause` or `notice` is taken, the broker sends a
copy to the other seat on `qnx.b.dr.mirror.<seat>`: `{m, to, kind, env}`, numbered per receiving seat from 1. The
receiver checks the other master's signature as of its `issued_at`, applies it in order and acknowledges with
`mirror_upto` in its `ack` and `lease`. A gap is filled by an `ack` with `resend: true`. A record over the size rule
travels as `kind: too_large` with no envelope. Task files and the gold answer are NOT mirrored: a mirrored task has
`gold: false`, `expected: null`. Records the broker no longer holds are reported as `dr.mirror_lost`: copy a new
snapshot (`master_dr.py export FILE` on the primary, `import FILE` on the follower; never keys or seeds).

Out of scope: the broker itself is still one machine (decision 5); mirror records travel through the broker
unencrypted (decision 11), and both master users of a tenant can read `_INBOX.m.>` and `qnx.b.>`.
