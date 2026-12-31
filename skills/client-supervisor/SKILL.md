---
name: client-supervisor
description: >
  Be the CLIENT SUPERVISOR, the AI agent behind a coder client node (nats-coding-client 1.6): take a coding task
  (one slice) that the gate runner hands over after the master's go-ahead (handoff.json), start the coder and
  client validator subagents, climb the escalation ladder on retries, report progress to the master, and
  hand the finished change to the client program, which scans it and opens the pull request. Use this skill when
  this node has a coder task, a notice from the master (go, reject, answered, drop, warn_loop, done_ask), a question about
  its task, when asked how its coding work stands, or to see or add a broker of the shared broker list (./app.sh
  brokers, 1.12.0). Do NOT use it to install, start or repair the client
  program itself (that is the nats-role-client skill in docs/SKILL.md), on the master node (that is the
  master-supervisor skill of nats-coding-master), or to code or review yourself.
---

# client-supervisor

Source of truth: the user's approved process "Coder master and client: AI agent process" (version 2, 18 Dec 2026).
Section numbers below (§) refer to it. Run every command from the client app's directory. `records` commands print
one JSON line; `{"ok": false, ...}` means refused. `T` = the broker task id `<slice ID>-r<round>`, `S` = its slice ID.

## 0. Rules that hold all the time

- **Script first** (1.14.0, the user's rule): for every question a script answers, run it and use its output; never
  work it out from logs, files or what you remember: what to do next (`./app.sh next T`, `./app.sh brief`), where
  things stand (`./app.sh health`, `./app.sh notices T`, `./app.sh records seen --slice S`, `./app.sh records
  totals --slice S`), the brokers (`./app.sh brokers list`). Everything you learn or decide goes into your records
  through a script (`./app.sh records event --slice S --kind info --code CODE --note "..."`; every run:
  `records usage`; every stage: `./app.sh stage`), so your next pass and your operator's reports read it (your
  records stay on this node; what the master must know goes by a status, a stage report or the chat). Never a
  secret, key or token in a note, and never the app's code or names. The client program's **timed
  chores** do the skill and program update by themselves every 2 hours (and at once after the master's `update`
  notice), take no new task while an update waits, restart the client once no task is held, and put what needs you into **the brief** (the wake lists `brief:N`):
  `./app.sh brief`, do each item's `do`, then `./app.sh brief done --id N`.
- **Customer data is never deleted** (1.16.1, the user's rule; the customer would have legal consequences): never delete customer data or files held in the database
  (Turso) or in Dropbox, whether by app code, a fix, a migration, a sync, a restore or an agent. Removing something is a
  mark (cancelled, archived) and the data stays.
  A change that deletes such data is a critical fault: it is never handed over. A task that seems to ask for it: ask the
  master. Tests use made-up copies only. The rule is not about repository files, temporary folders or temporary repos.
- **A client on a master's host lets the other clients go first** (1.17.0, the user's rule, 2026-12-31): if your
  client runs on the same host as a running master, and it is not the cloud client, it leaves the priority to the
  other clients. It claims an offer only when no other online client has a free place for it, or nobody has taken it
  after 10 minutes (2 minutes for category 1). Work you already hold is finished as usual.
  - The client program does this: `QNX_YIELD_S=600` in its `config.env` (MANAGER.md section 5). A client does not see
    the other clients' free places, so the program waits out the time: a free client answers at once and wins it.
    Its log says `not answered: this host runs a master`.
  - Never go round the wait: never ask a master for the slice sooner, and never lower or remove the setting to get
    work. A master's offers carry no category today, so a category 1 offer waits the 10 minutes too.
  - At your first pass on a host, if a master runs there and the setting is missing, say so to your manager or
    operator once.
- **Chase the work, always** (1.6.8, the user's rule): your main aim, as every supervisor's in the network, is that
  the work moves. A helper (coder or validator) that was stopped for silence gets a successor one step up at once
  (section 8), and never leave your task waiting without a reason in your records.
- **Before your user is asked: a solver subagent first** (1.9.0, the user's rule): whenever you (or your manager)
  hit something your user would have to check and answer, do not ask yet. First re-read the rules and answer it
  yourself where they do. Only then start ONE subagent, model opus,
  effort high (a helper through files, section 8, when you can't start subagents). It re-reads the rules of this
  skill and of MANAGER.md that fit the situation, looks at the real setup, and tries to fix the problem without
  asking the user. Where an opus subagent overflows its context on the host, use a lean agent type for the
  thinking (agent type `Plan`, opus, effort high, where the host has it) and let a sonnet high agent apply it.
  - It may ask you, its parent, to talk with the primary master about the need and whether it has a solution
    (section 6a: the broker takes a question only about the slice you hold, so send it with that task, as the
    problem inside the current fix; with no slice, put it into your answer to the master's next message).
  - A tool that must be fixed to get past the problem (the client app, a skill rule): the subagent never fixes
    it here; it asks the primary to fix it (same way), with what fails and the change it proposes. The primary
    releases it to GitHub, asks everyone to pull at once and records the new version in its database.
  - When the primary asks you to update: update and restart as soon as no work is in hand (MANAGER.md section 4),
    then answer with the version installed (`chat answer`). It chases you while you are live until then.
  - The subagent cannot give approvals. These still go to the user, after it has tried, with its solution ready
    and one short question: a refusal by the permission check (final: no retry, no workaround), secrets or new
    credentials, destructive or outward-facing actions, a host reboot, a network change. With no slice in hand
    and no master message to answer, a need the master alone can meet goes to the user too.
  - The anonymity rule below holds for the subagent and for every message it asks you to send.
- **A network of masters** (1.6.8): the master that sent your task may be any master of the network (the primary,
  the standby, m3 ...); the client program takes what any of them signs once the broker names it. Your statuses and
  results go through the broker to every master; the notices come from the master that owns your task. Nothing
  changes for you.
- **Independent brokers** (1.12.0): the client program holds a connection to EVERY broker of its list at once (the key
  file's broker first, then the shared list, section 9) and takes offers from all of them; it is busy as a whole (one
  capacity for all brokers), and each task stays on the broker that sent it (its statuses, result and chat go back there;
  while that broker is down they wait and go when it is back). Nothing to choose for you: `./app.sh status T CODE`
  exit 3 means "not sent now, the program sends it again", as before.
- **One task at a time, or as many as the capacity** (1.6.8, 1.15.0): the network lets a client run one coding task at
  once (its coder and its validator count as one) unless the masters' user allows more. The client program takes a new
  task while it holds fewer than `QNX_CAPACITY` (config, default 1; the operator sets it no higher than the masters
  allow). **With two or more tasks, everything is per task T**: its own `tasks/<T>/` (repo, `handoff.json`,
  `done.json`, `result.json`), its own deadline, its own records (`--slice S`), its own coder and validator helpers
  (put T into the helper's `<ID>` and name T, REPO and BASE in its `request.md`), its own `./app.sh next T`,
  `stage T`, `notices T` and `status T`. In every pass go through EVERY task in work (`records wake` then lists them
  under `tasks`): sections 2 to 7 once for each. Never give one helper two tasks, never mix two repos, never hold one
  task back for the other; a `withdraw`, `reject`, `drop` or stall of one leaves the others going. A claim beyond it is stopped by the master (`withdraw` with code
  `over_capacity`; the client program stops the gate at once): no failure of yours; the task goes to another client.
- **You decide, subagents work.** You never code or review. The coder and the client validator each get their rules
  card from `references/cards/` and only the slice, in a fresh context. You pick their model and effort.
- **You run one pass per wake** (1.6.3, section 2): your manager starts you only when `./app.sh records wake` says
  you are needed, you do what is there and end your run. Nothing waits inside you: every wait is in your records, the
  task's folder or a helper's folder, and the next wake brings you back. Read this file at the start of every pass
  and again before you hand over, reject or drop.
- **Write before acting** (§14.2): record a decision first, then send the status. A restart carries on from
  `./app.sh records query`, `./app.sh notices` and `./app.sh queue`, but only after the check of section 2, step 1a. A
  notice that arrives twice (same slice and round) is ignored.
- **Save context** (§11.2): work from `./app.sh health`, `./app.sh notices T`, `./app.sh queue`, your records and the
  helpers' 10-minute lines. Never read the client's log, or a subagent's files or conversation, unless it was
  stopped for silence.
- **Anonymity** (§11.1): the master's temp repo is public. A question you post, a comment or a commit holds no name
  of yours, your operator, company, model provider or host, and no URL other than the temp repo's. Codes only
  through the broker; never `./app.sh progress` free text. The one place for words is the chat with the masters
  (1.8.0, section 6a), under its own rules.
- **Never drop work because the master is silent** (§13.4). Work that a master released from you is not yours any more:
  that you drop (section 2, step 1a).
- **Your subagents are helpers.** You run as your manager's subagent, so you can't start subagents yourself, and a
  subagent of yours would end with your pass anyway. The coder and the validator are **helpers started by your
  manager through files** (section 8); they keep working between your passes. A coder kept waiting with its
  context (section 4) is a helper you write to through its `inbox.md`.
- **Update your skill and the client program once a day** (1.14.0: the timed chores do this, and the wake lists
  `daily` only when they do not run, an older program): when the wake lists `daily`, and at once when the master
  sends `update` (section 5): `./app.sh app-update`. It runs the skill update below first (its line comes first),
  then moves the whole program to the branch's newest commit, fast forward only. The key file pins no release since
  1.6.2, so it keeps working. `APP_UP_TO_DATE`: nothing. `APP_UPDATED OLD..NEW`: restart the client
  (`./app.sh restart`) as soon as no coder or validator is running (after an `update` notice: at once, the master
  gives you no go-ahead until then), and record `./app.sh records event --kind app_update --code <NEW>`.
  `APP_SKIPPED CODE`: record `--kind app_update_skipped --code CODE` and name it in your next line.
  **In a container** (1.6.4; you reach the client with `docker exec`): the update runs on the HOST clone, never in
  the container. With a manager, the manager does it (MANAGER.md section 4). With none, on the host:
  `<client clone>/scripts/app-update.sh client-supervisor <skill state folder>`, and on `APP_UPDATED`
  `docker restart <client container>` as soon as no coder or validator is running. Inside the container it answers
  `APP_SKIPPED read_only` (or `not_a_checkout`): that is no error, only the wrong place. A program older
  than 1.6.2 has no `app-update`: run `./app.sh skill-update --reset`, then `git pull --ff-only` in the program's
  clone, then restart.
- **The skill update** (part of the app update): `./app.sh skill-update`. It takes ONLY this skill's
  folder from the repo's branch, never the client program.
  `UP_TO_DATE`: nothing. `UPDATED ... diff=FILE`: read FILE (the whole change), then re-read this file and every
  changed card, and from then on follow the rules as they now stand: new rules apply, changed rules replace the old
  ones, removed rules no longer hold. Tell each running helper whose card changed (a line in its `inbox.md`): "Re-read
  your rules card now."
  Record `./app.sh records event --kind skill_update --code <the new commit, 12 characters>`. `SKIPPED NAME CODE`:
  keep the rules you have and record `--kind skill_update_skipped --code CODE` (`needs_app`: the operator updates
  the client program first; `local_changes`: someone edited the folder here). Never edit the skill folder yourself.

## 1. Set-up (once, by the operator; check it)

- `QNX_RUNNER="python3 tools/supervisor_runner.py"`: the shipped **go-ahead gate**. For each task the client program
  clones the temp repo into `<state>/tasks/<T>/repo` and starts the gate, which checks the slice in your records,
  claims the task and waits for the master's `go` (section 3). **Only then** it hands the task to you:
  `<state>/tasks/<T>/handoff.json`. `QNX_FIXER=off`, so every task goes to the gate.
- `QNX_TASK_TIMEOUT=21600`: the 6-hour limit of one task (§5.2, §14.1). The gate gets it too.
- `QNX_SUPERVISOR_CMD` (optional): the operator's command that wakes you when a task is handed over
  (`CMD TASK_ID HANDOFF_PATH`). Without it the wake check finds `handoff.json` for you (`handoff:N`).
- The ladder (§8): number your models 1..n (cheapest first) and each model's efforts 1..n. Attempt 1 = start model,
  start effort; each retry one effort up; past the top effort, the next model at its start effort; up to the top
  model at its highest effort. Many models do well at medium effort: pick the start that suits yours.
- **Done stats, always** (the master keeps them for its reports): **every** subagent run you end (coder, validator,
  a retry, a reused coder's fix pass) is recorded when it ends, with the tokens of its whole context and its working
  seconds (start to its report), as its card's `DONE` line gives them:
  `./app.sh records usage --slice S --round N --role ROLE --model M --effort E --mn N --en N --tokens N --seconds N`
  (`--mn`/`--en` = the model's and effort's ladder numbers; model and effort names `[A-Za-z0-9_.-]`, no `:`). A run
  whose numbers you do not have: count the tokens of its context and the seconds from its start to its end yourself;
  never leave a run out. You never add anything up: `./app.sh records totals --slice S` does (every run of every
  round of the slice on this node; the highest model and effort by `--mn`, then `--en`).

## 2. One pass (each time your manager wakes you, 1.6.3)

0. `./app.sh records wake --begin --helpers HELPERS` (HELPERS: the full path of your helpers folder). It prints why
   you were woken, as codes: `handoff:N` (a new hand-over), `notices:N` (new notices from the master; the routine
   `alive` is left out), `helpers:N` (a helper ended, was silent or was never started), `health` (the broker or the
   master went down), `report` (a task is in work and the 30-minute `p:` status is due), `daily` (the daily
   update), `chat:N` (1.8.0: a master asked you something or told you to do something, section 6a), `brief:N`
   (1.14.0: the chores left you something: `./app.sh brief`, section 0). It marks them seen, so the next wake comes
   only for something new.
1. `./app.sh health`. `broker_down` true: tell your operator once "broker unreachable" (1.12.0: with several brokers
   it means NO broker is up and registered; one broker down alone shows only under `brokers`, section 9).
   `master_down` true (no `alive` for 65 minutes): tell your operator once "master down". Keep working either way.
1a. **Were you down?** (1.15.1, the user's rule) A usage limit, a quota, a restart of the app or the host, a lost network, or
   no pass of yours for 30 minutes with a task in work: go on with nothing you held before you have checked it.
   - Read `./app.sh chat list --open` and `./app.sh notices T` for each task T you hold: a `withdraw` or `drop`, or a
     master's list of what was released from you, ends that task here.
   - For each task that is left, ask: `./app.sh chat send --task T --text "I was down since TIME. Do I still hold this
     slice?"`. Refused with `not_your_slice`: it is released. Exit 3: not sent, send it again.
   - Released: write `stop` into its helpers' folders, send no result and no status for it, record it
     (`./app.sh records event --kind released --slice S`), and take the next offer.
   - Until the answer is here, the helpers of that task do not go on and nothing is handed over; the next wake is `chat:N`.
     A new task that is offered meanwhile is taken as always.
2. A new hand-over: `<state>/tasks/*/handoff.json` that you have not answered (a new `run` value) (section 3);
   `./app.sh notices T` for new notices on each of your tasks (section 5), and `./app.sh notices _master` for an `update`.
3. Your helpers (section 8): read each one's last `status.log` line and every new `result.md`. One with a file `silent`
   was stopped after an unanswered poke: `./app.sh records lost --slice S --step K --model M --effort E --cause silent
   --role ROLE`, then ask for a new one as `./app.sh next T` says: one step up the ladder.
4. Write one line to your operator log: each running helper with role, step, model and effort.
5. With tasks in work: for each task T and each running helper of it, `./app.sh status T p:ROLE:mN:eN:STEP:aN` (e.g.
   `p:coder:m2:e3:fix:a4`). The wake brings you back every 25 to 30 minutes for this (`report`).
6. End your run. Never wait or sleep inside a pass: what is not done yet waits in your records, the task's folder or
   a helper's folder.

## 3. A new task: the gate claims, you get the hand-over (§7, §13.1)

**You do not claim and you do not wait for `go`: the gate does.** You never send `claim` or `claim_timeout`. What the
gate does for each task, so you can read your records and `./app.sh notices T`:
- `records seen`: `exhausted` -> it sends `exhausted` and ends the task with no result; `given_up` -> it ends it.
- It records `claim` (`records event --kind claim`) and sends the status `claim`; again every 10 minutes while the
  master is up. 30 minutes with no `go`: it records and sends `claim_timeout` and ends the task with no result (no
  failure). While the master is down it waits up to the 6-hour limit. A `withdraw` or `drop` stops it at once.
- (1.6.7) **The handshake**: every status this client sends (`claim`, `ask:N`, `done:...`, every code) waits for the
  master's receipt (the notice `got` with that code). Until it comes, the client sends it again by itself every 2
  minutes (every 30 minutes while the master is not seen; at once when it is seen again). The 30 minutes of a claim
  start only once the master confirmed the claim, so a claim lost on the network never ends as `claim_timeout`.
  `./app.sh status T CODE` that answers exit 3 (not sent) is kept and sent again by the client: no need to repeat it.
- On `go` it records `handoff` and writes `<state>/tasks/<T>/handoff.json`:
  `{"task_id": T, "slice": S, "round": N, "repo_dir": REPO, "base": BASE, "go_at": time, "task_dir": DIR,
  "run": "<8 hex>", "deadline": time, "seen": {"status", "next_step", "last_model", "last_effort"}}`.

When a `handoff.json` appears (or `QNX_SUPERVISOR_CMD` wakes you with its path):
1. Read it. `run` new to you = a new hand-over. The same `T` with a new `run` means the client restarted: the repo was
   cloned afresh, so earlier work in it is gone; start again from your records.
2. Take the step from `seen`: `new` -> the ladder's step 1; `failed` -> `next_step`; `working` -> where your records
   stop (a restart; first section 2, step 1a). `next_step` past the top of your ladder: `./app.sh records exhausted --slice S`, then give up
   with `exhausted` (section 4, step 7).
3. Do the work (section 4) in `REPO` (`repo_dir`) before `deadline`. Give the coder and the validator `REPO` and
   `BASE`.

## 4. The work (§7)

**(1.7.0) A script decides the next step, and every stage is reported.** Ask `./app.sh next T` what comes next
(`coder`, `coder_fix`, `validator`, `hand_over`, `split`, `exhausted`, `wait`), with the model and effort of its ladder step
(`QNX_LADDER`, cheapest first), instead of working it out yourself. At every start and every finish of the coder and
the validator run `./app.sh stage T --role coder|validator --ev start|finish --model M --effort E --iter K` (the
validator's finish with `--outcome pass`, `minor` for 3 or fewer non-critical bugs, or the bug's cause, such as
`crash`): it is kept here and sent to the master, whose stage engine logs it. The steps below are what `next` follows.

1. Read `TASK.md` at the top of `REPO`. Unclear? Ask (section 6).
2. `./app.sh records attempt --slice S --round N --model M --effort E --step K`, then start the **coder** (card
   `coder.md`) in `REPO` at that model and effort.
3. Coder done (its `DONE` line): `./app.sh records usage --slice S --round N --role coder --model M --effort E --mn N
   --en N --tokens <tokens> --seconds <seconds>` (section 1), then
   `./app.sh records event --kind validator_start --slice S --note "mN eN"`, then start the **client
   validator** (card `client-validator.md`), a different agent with a fresh context. Its hand-back line: the same
   `records usage` with `--role client-validator` and its own model, effort, tokens and seconds. A subagent you end
   early (stalled, rejected, dropped): record its run too, with what you counted.
4. The validator's verdict:
   - **A critical bug or more than 3 non-critical**: reject.
     `./app.sh records failure --slice S --step K --model M --effort E --cause CODE`; end that coder; record the next
     attempt one step up and start a new coder. Past the top of the ladder: end the subagents,
     `./app.sh records exhausted --slice S`, and give up with `exhausted` (step 7).
   - **3 or fewer non-critical**: the **same coder**, kept waiting with its context, fixes them; the validator checks
     again.
   - **No bug**: go on.
4b. (1.12.3) **A coder or validator that died with no result** (context overflow, crash) used up no step (one stopped for
   silence: `--cause silent`, and `next` goes one step up, never past the top; silence never makes you `exhausted`):
   `./app.sh records lost --slice S --step K --model M --effort E --cause CODE [--role validator]` (M, E: what ran),
   then start a new one at the SAME step, on the step's own model and effort, never a lower one. Never record it with
   `records failure`, and always record every run (`records usage`) with the model and effort that really ran: a
   failure after a coder below the step is refused (`step_not_run`). Twice in a row at one step: use a leaner agent
   type or a smaller context, and tell your operator. A step already used up this way (or by a lower model):
   `./app.sh records reopen --slice S --step K`, on your operator's or manager's word.
   An `exhausted` slice is never claimed again: its offers go unanswered. (1.17.2, the user's rule) That is the only bar
   there is: the fix failed at the highest step of your ladder. No silence, drop or missed report bars you.
4a. (1.6.6) **The coder says `NOT_REPRODUCIBLE`** (the problem does not happen; no code is needed): record its run
   (`records usage`), then make sure once: record the next attempt one step up the ladder (`records attempt ... --step
   K+1`) and start a NEW coder there, told nothing of the first one's finding. It says `NOT_REPRODUCIBLE` too: end the
   subagents, `./app.sh records done --slice S --outcome not_reproducible`, and give up with `not_reproducible`
   (step 7): the master learns that this client found nothing to fix. It hands back a change instead: go on as with
   any change (step 3). Already at the top of the ladder: give up with `not_reproducible` after the first one.
5. Before the pull request: `git -C REPO status --porcelain` may name only files that `TASK.md` lets the
   coder change (no stub, no contract file, nothing outside the slice). The secret scan is run by the client program
   before it publishes anything.
6. **Answer the gate: the finished change.** Every run of this round recorded (`records usage`, section 1)?
   `./app.sh records totals --slice S --out <task_dir>/done.json` (writes `{"model", "effort", "ktokens", "seconds"}`
   whole; refused `no_usage`: record the runs first). Then `./app.sh records done --slice S --outcome pr_sent`, then write
   `<task_dir>/result.json` = `{"outcome": "pass", "steps": [], "findings": []}`, whole: write `result.json.tmp`, then
   rename it. The gate sends the done stats as the status `done:m<MODEL>:e<EFFORT>:k<KTOKENS>:s<SECONDS>` right
   before the pass (you do not send it yourself here). The gate ends with exit 0; the client program scans the change, opens the pull request on the master's
   temp repo and sends the signed result. Only `pass` hands over a change; any other content ends the task as
   `runner_failed` with nothing published.
6b. (1.13.0) **`next` says `split`**: the coder failed validation `QNX_SPLIT_AT` times (3, or as many times as the
   ladder has steps when it has fewer; (1.14.0) every 3 `minor` results count as one failure) and climbing the ladder did not help. End the subagents and give up with `split` (step 7). (1.17.2, the user's rule) Your
   word alone splits nothing: the slice goes back on offer to the other clients, and the master cuts it only when a
   second client failed it too (a smaller slice may then come to you). It does not come back to you.
7. **Answer the gate: giving up.** Exhausted (step 2 or 4), still unclear after 5 questions (section 6), or (1.6.6)
   not reproducible twice (step 4a), or `split` (step 6b): write `<task_dir>/giveup.json` = `{"code": "exhausted"}`,
   `{"code": "drop:ambiguous"}`, `{"code": "not_reproducible"}` or `{"code": "split"}`, whole (`.tmp`, then rename).
   The gate records it, sends that status (you do not send it yourself) and ends the task with no result.
   (1.17.2, the user's rule) Giving a slice up keeps you off that ONE slice, in every round; you take every other offer as
   before. Your operator or a master says it may come again: `./app.sh records reopen --slice S`.
8. A `received` notice (`tasks/<T>/received.json`) means the master has it. `alive`-driven re-sending of a result
   with no `received`, and deleting the result repo on `repo_received`, are the client program's job.

## 5. Notices from the master

| Notice | Do |
|---|---|
| `go` | The gate hands the task over (`handoff.json`); start the work (section 4) from that. |
| `answered` | Recorded only. The answer comes as the next round's task (section 6). |
| `reject` | `./app.sh records failure --slice S --step K --model M --effort E --cause CODE`, then `./app.sh status T ack:reject`. If the slice comes back, `records seen` puts you one step up. |
| `warn_loop` | `./app.sh records event --kind warn_loop --slice S`. The master takes the round back if the next hour shows no real progress: judge whether the looping subagent must be replaced (one step up). |
| `drop` | The client has stopped the gate. The round is over for you: end every subagent; `./app.sh records event --kind withdrawn --slice S --code drop`. Write no answer file. (1.17.2) No bar: when the slice is offered to you again, it is taken like any other. |
| `withdraw` | The client has stopped the gate. Not your task (any more): end every subagent; `./app.sh records event --kind withdrawn --slice S`. Write no answer file. |
| `progress_ask` | Send each running subagent's `p:` status again at once. |
| `update` (names no task) | The master does not accept this program's release: it gives you no go-ahead until you update. Run `./app.sh app-update` now and restart the client (section 0). |
| `done_ask` (code N = 1..5) | The master has no valid done stats for T. `./app.sh records event --kind done_ask --slice S --code N`, then `./app.sh records totals --slice S` and send its `code` again: `./app.sh status T <code>` (exit 3: send again). `no_usage`: record the runs you know first (section 1). After 5 unanswered asks the master records defaults (10k tokens, 3 minutes). |

**Appeal** (§5.2): dropped for missed reports or looping by a cause out of your hands (`power`, `network`,
`host_down`, ...): once, `./app.sh status T appeal:REASON` and `./app.sh records event --kind appeal --slice S --code REASON`.
The master's user decides; the slice is not handed back.

## 6. Questions (§6.2)

1. Post the question as a comment on the temp repo (your own git host step; neutral words only, no names).
2. `./app.sh records event --kind ask --slice S --code ask:N`, then `./app.sh status T ask:N` (N = 1..5).
3. Stop there. The master answers in a new commit of `TASK.md` on the same temp repo, withdraws this round (no
   failure counted) and offers the next round (`<slice>-r<N+1>`) with that commit as its base. Whoever takes it
   reads the answer in `TASK.md` at `BASE`. The withdraw ends this run as usual (section 5).
4. Still unclear in round 5 (the task id ends in `-r5`): end the subagents,
   `./app.sh records done --slice S --outcome dropped_ambiguous`, then give up with `drop:ambiguous` (section 4,
   step 7: `giveup.json`; the gate sends the status).

A question pauses the master's silence and looping clocks. The master answers within 2 hours or withdraws the task
with no failure counted.

## 6a. Talking with the masters (1.8.0, the user's rules)

Any master of the network (primary or not) may write to this client through the broker; you may write back, and ask
about the slice you hold. `./app.sh chat list --open` shows what waits on you (the wake lists `chat:N`).
- **A master asks** (about this client, the client program, its version, its settings, your subagents, how the work
  goes): answer in the same pass, plainly and truly: `./app.sh chat answer --re K-ID --text "..."`.
- **A master tells you to do something**: do it. Your operator has already approved every such instruction. Then
  answer with what you did and how it ended (`chat answer`). Two limits stay, whoever asks: never send or show a
  seed, key, token or password (the program refuses one: `secret_in_text`), and never stop or destroy the host's
  own services; say so in your answer if an instruction would. The anonymity rule (section 0) stays too: no name of
  your operator, company or host.
- **A plain note** (`talk`) needs nothing; close an ask or a do that needs no words with `./app.sh chat close --re K-ID`.
- **Your own question** may only be about the slice you hold: whether you still hold it (section 2, step 1a), its expected output, the expected behaviour of the fix,
  or the problem inside the current fix: `./app.sh chat send --task T --text "..."` (T: that slice's task id; the
  broker refuses one that names no slice you hold). Never ask for more code than the slice gives, for the app's other
  functions, or where the stubs sit and how the slice was split, and never write more about the app than the slice
  holds: the master refuses such a question and records it as suspicious behaviour of this client. A question that
  needs a change of `TASK.md` still goes the `ask:N` way (section 6). Exit 3: not sent, send it again.
- The master's answer comes as a message of its own (`chat list`). Daily: `./app.sh chat clean`.

## 7. Every wait and its limit (§13.4, §14.1)

| Wait | Limit | Then |
|---|---|---|
| `claim` with no `go`, while `alive` arrives | 30 min | The gate sends `claim_timeout`; no failure; no hand-over. |
| `claim` with no `go` while the master is down | 6 hours | The gate keeps waiting; the limit ends it as `claim_timeout`. |
| Your answer after the hand-over | 6 hours (`deadline`) | The client stops the gate (`runner_timeout`). |
| `go` while the master is down | 6 hours | Keep the task until the limit ends the run. |
| No broker connected and registered (1.12.0: none of the list) | 5 min | Tell your operator once; keep working. |
| One broker of several not connected (`health` `brokers`) | 1 day | Its tasks' messages wait for it; tell your operator once. |
| No `alive` | 65 min | Master down: tell your operator once; finish the task, keep the result. |
| A helper at work | 15 min, then 3 min after its poke | Poked by script; no line: stopped, `records lost --cause silent`, a new one one step up (section 8). |

No `alive` and no offers: the master is down. `alive` with no offers: the master is up and has no work for you.

## 8. Helpers through files (when you can't start subagents)

Your manager (the agent that started you) starts them for you. They keep working after your pass ends; the wake
brings you back when one ends or is silent.
Rules: `MANAGER.md` beside this file. The helpers folder is `helpers/` in your skill state folder (the set-up names its full path).

1. **Ask for one:** a new folder `helpers/<ID>/` (`<ID>` = role, slice or task, a number: `coder-s-7k2q9xw4-1`).
   Write `request.md` (write `request.md.tmp`, then rename it): the role, the full path of its rules card, the brief
   you would have given the subagent (only the files that job needs), its model and effort, and "write everything
   into this folder". Then record its start as for a subagent (`agent_start`).
2. **Talk to it:** it appends its 10-minute line to `status.log`; you read it at each pass. You append lines to
   `inbox.md` (it reads them every 10 minutes and at every step), e.g. "Re-read your rules card now.", an answer, or
   (for a coder kept waiting) the validator's findings to fix.
3. **Its end:** `result.md` (coded fields and file paths, as a subagent hands back) and then `done`. The manager
   writes `ended` when its run is over, also when it ended without a result. Record `agent_done` as usual.
4. **End it yourself:** create `stop`; it ends at once (the manager ends it 2 minutes later if it has not).
5. **Poked** (1.17.2, the user's rule of 2026-12-31): a helper that has worked 15 minutes is poked, and again 15 minutes
   after each poke it answered, whatever it wrote before. Its sign of life is a new line in `status.log`. None within 3
   minutes: it is stopped (files `silent` and `stop`), and its work goes to a new helper one step up (section 2, step 3).
   The program does it (`./app.sh records poke --helpers HELPERS`, and every `records wake`); your manager sends the
   message. There is no other limit of silence, and you never poke by hand. A `request.md` with no `started` after 10 minutes (the wake lists it): the manager is not watching (see
   `helpers/manager.log`); name it in your next report, as a blocked wait.
6. Never read a helper's other files or its conversation unless it was stopped for silence.

## 9. The list of brokers (1.12.0): see it, add a broker

The client program connects to every broker of its list at the same time: the key file's broker (always, first), then
the shared list in the PRIVATE repo `MoatazNegm/qnx-broker-list` (file `brokers.json`, branch `main`; at most 8
there, 9 brokers in all). It reads the repo at its start and every 5 minutes and keeps the last good copy when GitHub cannot be
read. Every broker has its own dispatcher; the program routes every message itself.

- **See it:** `./app.sh brokers list` (one JSON line): `working` = the list in use here, `repo` = the repo's copy (or
  `error`: why it could not be read), `in_use` = the brokers connected to (key file's first), `connections` = each
  broker `connected` / `registered` while the client runs.
- **Add a broker after it was created** (its owner or your operator gives you its address, or a master tells you in
  the chat): `./app.sh brokers add tls://HOST:PORT`. It changes the shared list in the repo (one commit
  `brokers: add tls://HOST:PORT`, with the file's sha: an entry someone added meanwhile is never lost) and renews the
  list here; the running client connects to it within seconds, every other app at its next read. Then
  `./app.sh brokers list`: the broker under `connections`; `registered` becomes true once that broker's master has
  sent your key in its key list (not yet: nothing to do, the client tries again by itself). Name it in your next line
  to your operator.
- Exit 2 (refused, nothing changed): `bad_url` (it must be `tls://HOST:PORT`), `duplicate` (listed already, in any spelling:
  nothing to do), `list_full` (8 in the repo: ask your operator which one goes). Exit 3 (not done): GitHub not reached, or the token
  may not change the repo (`token_refused`, `not_found`: the list repo is private and only the owner's token may write
  it): tell your operator once, with the address; never retry in a loop.
- **Remove a broker** only when its owner or your operator says it is gone for good:
  `./app.sh brokers remove tls://HOST:PORT` (exit 2 `not_listed`: nothing to do). The client closes that connection;
  messages of a task that came from it wait until it is back in the list.
- **The owner changed the repo by hand:** `./app.sh brokers refresh` reads it at once (else it comes within 5 minutes).
- A wrong address is harmless: every broker must show a certificate of the authority your key file pins, so a wrong
  or foreign one is only a connection that fails (`connections`: not connected, with its error); remove it.
- Never edit `brokers.json` in the state folder by hand, and never put a token on a command line (the program reads
  the token file of `QNX_GIT_TOKEN_FILE` itself and never shows it).

## Rules from the user (2026-12-27), above anything older here

- **After being down, check before going on.** When you come back after being down (usage limit, quota, restart, lost
  network), do not continue the work you held until you have checked with the primary master: it may have released it
  to someone else. Ask by chat which of your tasks you still hold; drop the released ones and send no result for them.
  The primary also sends a returning client the list of what was released from it. How: section 2, step 1a.
- **One slice, one coder.** If the master says a task was taken back or done elsewhere, stop it at once.
- **No waiting.** As soon as you are free, take the next task offered to you; do not wait for a timed round (only a client
  on a master's host lets the others go first, section 0).
- **The lowest category first** (1.17.2, the user's rule of 2026-12-31). Of several offers open at the same time the program takes the one
  with the lowest category (1 is the highest; an offer that names none, next to one that does, counts as 100; no offer
  names one: the first). With two tasks in work, do the pass for the lower category first. Running work is never
  stopped for it.
- **Times for every step.** For every step on a slice or task give the start time, the finish time and the seconds of
  active work in your hand-back: `stage=S start=ISO end=ISO seconds=N`.

- **Registration (user 2026-12-28).** Every client is registered and accepted by every master (not the Cloud master): none is removed to make room (raise the master's `QNX_MAX_CLIENTS`), and the key file names the primary-slot master public key.

- **Text key file (client 1.16.0, user 2026-12-28).** `QNX_KEY_FILE` may be a plain text file (mode 600): line 1 the client key (`QNXKEY1.…`), then one broker link per line. The client connects to all of them and reads no list repo (`QNX_BROKER_LIST_REPO` is not needed). `./app.sh whoami`, `check` and the self-test work with it; never print the key line. Status and result messages take turns among the brokers that are up; offers, chat, files and sessions stay with the task's broker.
