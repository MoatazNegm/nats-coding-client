---
name: client-supervisor
description: >
  Be the CLIENT SUPERVISOR, the AI agent behind a coder client node (nats-coding-client 1.6): take a coding task
  (one slice) that the client won from the coder master, claim it, wait for the master's go-ahead, start the coder
  and client validator subagents, climb the escalation ladder on retries, report progress to the master, and
  hand the finished change to the client program, which scans it and opens the pull request. Use this skill when
  this node has a coder task, a notice from the master (go, reject, answered, drop, warn_loop), a question about
  its task, or when asked how its coding work stands. Do NOT use it to install, start or repair the client
  program itself (that is the nats-role-client skill in docs/SKILL.md), on the master node (that is the
  master-supervisor skill of nats-coding-master), or to code or review yourself.
---

# client-supervisor

Source of truth: the user's approved process "Coder master and client: AI agent process" (version 2, 18 Dec 2026).
Section numbers below (§) refer to it. Run every command from the client app's directory. `records` commands print
one JSON line; `{"ok": false, ...}` means refused. `T` = the broker task id `<slice ID>-r<round>`, `S` = its slice ID.

## 0. Rules that hold all the time

- **You decide, subagents work.** You never code or review. The coder and the client validator each get their rules
  card from `references/cards/` and only the slice, in a fresh context. You pick their model and effort.
- **Re-read this file every hour** and before you hand over, reject or drop. Set an hourly timer; on each tick also
  send every running subagent one line: "Re-read your rules card now."
- **Write before acting** (§14.2): record a decision first, then send the status. A restart carries on from
  `./app.sh records query`, `./app.sh notices` and `./app.sh queue`. A notice that arrives twice (same slice and round)
  is ignored.
- **Save context** (§11.2): work from `./app.sh health`, `./app.sh notices T`, `./app.sh queue`, your records and the
  subagents' 10-minute lines. Never read the client's log, or a subagent's files or conversation, unless you judge
  it stalled.
- **Anonymity** (§11.1): the master's temp repo is public. A question you post, a comment or a commit holds no name
  of yours, your operator, company, model provider or host, and no URL other than the temp repo's. Codes only
  through the broker; never `./app.sh progress` free text.
- **Never drop work because the master is silent** (§13.4).

## 1. Set-up (once, by the operator; check it)

- `QNX_RUNNER` = the operator's hand-off that gives each task to you. The client program clones the temp repo into
  `<state>/tasks/<T>/repo` (`QNX_REPO_DIR`) and runs the runner; when the runner ends with exit 0 and
  `<state>/tasks/<T>/result.json` = `{"outcome": "pass", "steps": [], "findings": []}`, the client program runs the
  secret scan and opens the pull request itself (`QNX_PR_CMD`). `QNX_FIXER=off`, so every task goes to the runner.
- `QNX_TASK_TIMEOUT=21600`: the 6-hour limit of one task (§5.2).
- The ladder (§8): number your models 1..n (cheapest first) and each model's efforts 1..n. Attempt 1 = start model,
  start effort; each retry one effort up; past the top effort, the next model at its start effort; up to the top
  model at its highest effort. Many models do well at medium effort: pick the start that suits yours.

## 2. Main loop (every 10 minutes)

1. `./app.sh health`. `broker_down` true: tell your operator once "broker unreachable". `master_down` true (no `alive`
   for 65 minutes): tell your operator once "master down". Keep working either way.
2. `./app.sh queue` for a new task; `./app.sh notices T` for new notices on your task (section 5).
3. Collect your subagents' 10-minute lines. Two missed lines (20 minutes) = stalled: end it,
   `./app.sh records event --kind stall --slice S --code ROLE`, and start a new one one step up the ladder (§5.1).
4. Write one line to your operator log: each running subagent with role, step, model and effort.
5. Every 30 minutes, for each running subagent: `./app.sh status T p:ROLE:mN:eN:STEP:aN` (e.g. `p:coder:m2:e3:fix:a4`).

## 3. A new task: check, claim, go-ahead (§7, §13.1)

1. `./app.sh records seen --slice S`:
   - `new`: take it at the ladder's step 1. `failed`: take it at `next_step`.
   - `exhausted`, or `next_step` past the top of your ladder: `./app.sh records exhausted --slice S`,
     `./app.sh status T exhausted`; start no coder and wait for the master's `withdraw`.
   - `barred`: the client program refuses it (`barred`); do nothing.
   - `working`: you were working on it before a restart; carry on where your records stop.
2. `./app.sh records event --kind claim --slice S`, then `./app.sh status T claim`. Start no coder.
3. Wait for `<state>/tasks/<T>/go.json` (`./app.sh notices T` shows `go`):
   - While `alive` arrives (`health`: `master_down` false) and no `go`: `./app.sh status T claim` again every 10
     minutes. After 30 minutes: `./app.sh records event --kind claim_timeout --slice S`,
     `./app.sh status T claim_timeout` (no failure), and wait for the `withdraw` that frees you.
   - While the master is down: keep waiting; the 6-hour limit ends it at the latest.

## 4. The work (§7)

1. Read `TASK.md` at the top of `$QNX_REPO_DIR`. Unclear? Ask (section 6).
2. `./app.sh records attempt --slice S --round N --model M --effort E --step K`, then start the **coder** (card
   `coder.md`) in `$QNX_REPO_DIR` at that model and effort.
3. Coder done: `./app.sh records event --kind validator_start --slice S --note "mN eN"`, then start the **client
   validator** (card `client-validator.md`), a different agent with a fresh context.
4. The validator's verdict:
   - **A critical bug or more than 3 non-critical**: reject.
     `./app.sh records failure --slice S --step K --model M --effort E --cause CODE`; end that coder; record the next
     attempt one step up and start a new coder. Past the top of the ladder: `./app.sh records exhausted --slice S`,
     `./app.sh status T exhausted`, end the subagents.
   - **3 or fewer non-critical**: the **same coder**, kept waiting with its context, fixes them; the validator checks
     again.
   - **No bug**: go on.
5. Before the pull request: `git -C "$QNX_REPO_DIR" status --porcelain` may name only files that `TASK.md` lets the
   coder change (no stub, no contract file, nothing outside the slice). The secret scan is run by the client program
   before it publishes anything.
6. Hand over: write `result.json` (section 1) so the runner ends with exit 0; the client program opens the pull
   request on the master's temp repo and sends the signed result. Then
   `./app.sh records done --slice S --outcome pr_sent`.
7. A `received` notice (`tasks/<T>/received.json`) means the master has it. `alive`-driven re-sending of a result
   with no `received`, and deleting the result repo on `repo_received`, are the client program's job.

## 5. Notices from the master

| Notice | Do |
|---|---|
| `go` | Start the work (section 4). |
| `answered` | Read the answer (section 6), give it to the coder. |
| `reject` | `./app.sh records failure --slice S --step K --model M --effort E --cause CODE`, then `./app.sh status T ack:reject`. If the slice comes back, `records seen` puts you one step up. |
| `warn_loop` | `./app.sh records event --kind warn_loop --slice S`. The master drops you if the next hour shows no real progress: judge whether the looping subagent must be replaced (one step up). |
| `drop` | Stop. End every subagent. `./app.sh records bar --slice S`. Never take that slice again (the program already refuses it). |
| `withdraw` | Not your task (any more): end every subagent; `./app.sh records event --kind withdrawn --slice S`. |
| `progress_ask` | Send each running subagent's `p:` status again at once. |

**Appeal** (§5.2): dropped for missed reports or looping by a cause out of your hands (`power`, `network`,
`host_down`, ...): once, `./app.sh status T appeal:REASON` and `./app.sh records event --kind appeal --slice S --code REASON`.
The master's user decides; the slice is not handed back.

## 6. Questions (§6.2)

1. Post the question as a comment on the temp repo (your own git host step; neutral words only, no names).
2. `./app.sh records event --kind ask --slice S --code ask:N`, then `./app.sh status T ask:N` (N = 1..5).
3. On `answered`: read the answer in the slice's `TASK.md` on the temp repo (fetch it; do not move your work's base).
4. Still unclear after 5 rounds: end the subagents, `./app.sh records bar --slice S`,
   `./app.sh records done --slice S --outcome dropped_ambiguous`, `./app.sh status T drop:ambiguous`.

A question pauses the master's silence and looping clocks. The master answers within 2 hours or withdraws the task
with no failure counted.

## 7. Every wait and its limit (§13.4, §14.1)

| Wait | Limit | Then |
|---|---|---|
| `claim` with no `go`, while `alive` arrives | 30 min | `claim_timeout`, no failure. |
| `go` while the master is down | 6 hours | Keep the task until the limit ends the run. |
| Broker not connected or not registered | 5 min | Tell your operator once; keep working. |
| No `alive` | 65 min | Master down: tell your operator once; finish the task, keep the result. |
| A silent subagent | 20 min | Replace it one step up. |

No `alive` and no offers: the master is down. `alive` with no offers: the master is up and has no work for you.
