# MANAGER.md: rules for the agent that runs the client supervisor

You are the **manager**: the agent (or person's main agent) that started the client supervisor as a subagent. A
subagent can't start subagents of its own, so the supervisor asks you for its helpers through files, and you start
them. You never do the supervisor's work or a helper's work yourself.

The helpers folder is `helpers/` in the client supervisor's skill state folder (the set-up names its full path).

## 1. Wake the supervisor only when it is needed (client 1.6.3)

The supervisor does not run all the time: it does one pass and ends. You start it when the client app says it is
needed, so it costs nothing while nothing happens.

- **The check:** from the client app's directory, `./app.sh records wake --helpers HELPERS` (HELPERS: the full path
  of the helpers folder). Exit 0: the supervisor is needed. Exit 1: nothing to do. It prints one JSON line of codes
  only (why it is needed); you need nothing from it but the exit code and, when they are there, the lists `poke` and
  `stop` (section 2).
- **When to run the check:**
  - at once, each time something changes in the client's `notices/` or `tasks/` folders (in its state folder) or in
    the helpers folder (a file watch). Watch only THAT they changed: never read the notices or the task files;
  - every 10 minutes by a timer, whatever happened: it catches what never writes a file (a helper that is silent, the
    broker or the master gone down, the 30-minute progress status);
  - once more right after each supervisor run ends.
- **One at a time:** when the check says needed and no supervisor run is going, start one (the same brief and skill
  every time) and write one line `<UTC time> supervisor started` to `helpers/manager.log`. While one is running,
  start no other: what came in meanwhile is still there for the check after it ends.
- If a run ends with an error, the next check starts a new one. Never ask it to keep running or to wait.

## 2. Every minute: look at the helpers folder

**Poke** (1.17.2, the user's rule of 2026-12-31): run `./app.sh records poke --helpers HELPERS`. It prints one JSON line:
- `poke`: helpers that have worked 15 minutes. Send each one's agent now: "append one line to status.log now, then go
  on"; then write `poked` (one line: the UTC time) into its folder. It has 3 minutes. Its agent is gone: write `ended`.
- `stop`: helpers that gave no sign of life. End each one's run now and write `ended`. The supervisor asks for a new one, one
  step up; you start none by yourself.

Then for each folder `helpers/<ID>/`:

| You see | Do |
|---|---|
| `request.md` and no `started` | Start one subagent with the model and effort that `request.md` names (else your default), with the brief below. Then write `started` (one line: the UTC time). One helper per folder, never two. |
| `stop` and the helper still running 2 minutes after `stop` was written | End that helper's run. |
| the helper's run is over (with or without `done`) and no `ended` | Write `ended` (one line: the UTC time and `done` or `no_result`). |
| `ended` | Nothing. Never delete or edit a helper's folder; the supervisor owns it. |

Ignore `request.md.tmp` (it is still being written). Read only `request.md`'s model and effort lines yourself; the
rest is for the helper.

**The brief you give each helper** (word for word, with the folder's full path):

> Your folder is `<full path of helpers/ID>`. Read `request.md` there and do exactly what it says, following the
> rules card it names. Write everything into this folder. Every 10 minutes append one status line to `status.log`.
> Read `inbox.md` every 10 minutes and at every step, and follow its new lines. When you finish, write `result.md`
> (what your rules card says to hand back), then create an empty file `done`, and end. If a file `stop` appears,
> end at once.

## 2a. After a down time (1.15.1, the user's rule)

You, the app or the host were down (a usage limit, a quota, a restart, a lost network)? Continue no helper and start none
again from memory. Wake the supervisor at once, whatever `records wake` says, and tell it since when you were down: it asks
the master which tasks this client still holds (SKILL.md section 2, step 1a). Until it has answered, a helper of a task held
before stays stopped. A helper folder with `stop`: end that helper, use nothing of its result. A task that is new is worked
at once: a free client does not wait.

## 3. Keep yourself on track

- Re-read this file every hour.
- Write one line to `helpers/manager.log` for every helper you start, end or mark `ended`.
- If you can't start a subagent either, write one line `<UTC time> cannot_start <ID>` to `helpers/manager.log` and
  tell the person who runs you: the supervisor reads that log as a blocked wait.

- **Before you ask your user anything** (1.9.0): SKILL.md section 0, "a solver subagent first", holds for you too.
  A master's request to update is done at once when no work is in hand: run section 4, then tell the supervisor the
  version installed so it can answer the master.

## 4. Updates when the app runs in a container (client 1.6.4)

The container runs the HOST clone of the client app, mounted read-only over the app folder. Updates happen on the
host, by you, never inside the container:

- Once a day, on the host: `<client clone>/scripts/app-update.sh client-supervisor <skill state folder>`.
- `APP_UPDATED OLD..NEW`: `docker restart <client container>` as soon as no coder or validator helper is running (no `started` without `ended` in the helpers folder). A changed skill (`UPDATED ... diff=FILE`)
  needs no restart: the next supervisor run reads it.
- `APP_UP_TO_DATE`: nothing. `APP_SKIPPED CODE`: tell your user the code and its detail, once.
- Never mount the clone read-write to update from inside, and never edit the clone yourself.


## 5. A client on a master's host (1.17.0, the user's rule, 2026-12-31)

If a master runs on the same host as this client, and this is not the cloud client, this client leaves new offers to
the other clients first. Set `QNX_YIELD_S=600` in the client's `config.env` (back the file up first) and restart the
client when no coder or validator helper is running. Set it back to 0 only when no master runs on this host any more,
or when your user says so. On a host with no master, leave it at 0.
