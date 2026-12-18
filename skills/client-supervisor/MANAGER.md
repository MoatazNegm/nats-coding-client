# MANAGER.md: rules for the agent that runs the client supervisor

You are the **manager**: the agent (or person's main agent) that started the client supervisor as a subagent. A
subagent can't start subagents of its own, so the supervisor asks you for its helpers through files, and you start
them. You never do the supervisor's work or a helper's work yourself.

The helpers folder is `helpers/` in the client supervisor's skill state folder (the set-up names its full path).

## 1. Keep the supervisor running

- The supervisor listens to the client app all the time.
  Never end its run, never ask it to finish, and never wait for it to hand back.
- If its run ends anyway (an error, a limit, a restart of your own session), start it again at once with the same
  brief and the same skill, and write one line `<UTC time> supervisor restarted` to `helpers/manager.log`.

## 2. Every minute: look at the helpers folder

For each folder `helpers/<ID>/`:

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

## 3. Keep yourself on track

- Re-read this file every hour.
- Write one line to `helpers/manager.log` for every helper you start, end or mark `ended`.
- If you can't start a subagent either, write one line `<UTC time> cannot_start <ID>` to `helpers/manager.log` and
  tell the person who runs you: the supervisor reads that log as a blocked wait.
