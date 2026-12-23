#!/bin/bash
# app.sh (client app): one entry for the whole life of a client (a contributor's worker).
#   install | setup | start | stop | restart | status | check | logs [N] | selftest | run | version
#   queue                          the client's own queue (first in, first out, kept on its own disk)
#   whoami [KEYFILE]               the PUBLIC key and cid of the key file (never the seed)
#   connect-test [KEYFILE]         one connection with the key file: does the broker accept this key? (PASS / FAIL)
#   result TASK_ID --repo OWNER/NAME [--outcome pass|fail|blocked|error] [--note TEXT]
#                                  (a fixer) the signed result of a task that waits for a fixer (a task with FIX.md), or a
#                                  later result of a task that is done; only the repo NAME and one short line travel.
#                                  --repo is required for a pass; a fail|blocked|error may leave it out with --note (why).
#                                  No --outcome: the first result is a pass; a later result keeps the task's outcome (1.2.2)
#   progress TASK_ID TEXT          (a fixer) one short line about the work; sent now and the answer to the master's ask-progress
#   stage TASK_ID --role R --ev E --model M --effort E --iter K [--outcome O]   (1.7.0) a stage start or finish, sent to
#                                  the master's stage engine as the status st:...;  next TASK_ID: the next step by script
#   status TASK_ID CODE            (1.6, the client supervisor) one signed status code (claim, ack:reject, ask:N, drop:ambiguous,
#                                  exhausted, appeal:REASON, claim_timeout, p:ROLE:mN:eN:STEP:aN,
#                                  done:mMODEL:eEFFORT:kKTOKENS:sSECONDS); exit 0 acked, 2 refused, 3 not sent.
#                                  `status` alone is still the service status
#   notices [TASK_ID] [--last N]   (1.6) the master's notices this client accepted, decoded, one JSON line each
#   chat send --task T --text X | answer --re K-ID --text X | close --re K-ID | list [--open] | clean
#                                  (1.8.0) talk with the masters through the broker; a question names the slice it holds
#   health                         (1.6) one JSON line: connected, registered, last_alive_ago_s, master_down, broker_down
#   brokers list | add tls://HOST:PORT | remove tls://HOST:PORT | refresh
#                                  (1.12.0) the list of brokers this client connects to, ALL at once (the key file's first):
#                                  list = the working copy, the repo copy, the brokers in use; add / remove change the
#                                  shared list in the private repo (QNX_BROKER_LIST_REPO); refresh re-reads it now
#   skill-update [--check|--reset] (1.6.1) take the newest client-supervisor skill folder from this repo's branch, ONLY that
#                                  folder (never tools/; the app moves with app-update); --reset before
#                                  the operator's own app update (then git pull)
#   app-update                     (1.6.2) the newest app of this repo's branch (skill update first, then the whole clone,
#                                  fast forward only); APP_UPDATED: restart the client when no work is in hand. The key
#                                  file pins no release since 1.6.2, so it keeps working
#   records ARGS...                (1.6) the client supervisor's records (tools/client_records.py; <state>/records.sqlite)
# The client makes NO key: the key file comes from the user (QNX_KEY_FILE, mode 600, may be read-only).
# run = foreground (container, service manager): start, keep running (a key that is not listed yet is tried
# again every QNX_APP_RETRY seconds), stop on TERM.
cd "$(dirname "$0")" && . scripts/common.sh
need QNX_KEY_FILE QNX_STATE_DIR QNX_CAPS
APP_ROLE=client
APP_NAME=coder-client        # the coder client app (1.6.2); the role stays client for the broker
APP_STATE="$QNX_STATE_DIR"
APP_LOGS=("$QNX_STATE_DIR/client.log" "$QNX_STATE_DIR/client.out")
APP_EXTRA_USAGE="client: queue | whoami [KEYFILE] | connect-test [KEYFILE] | result TASK_ID --repo OWNER/NAME [--outcome O] [--note TEXT] (no --repo: --outcome fail|blocked|error --note TEXT; a later result without --outcome keeps the task's outcome) | progress TASK_ID TEXT | status TASK_ID CODE | stage TASK_ID ... | next TASK_ID | notices [TASK_ID] [--last N] | chat send|answer|close|list|clean | health | brokers list|add URL|remove URL|refresh | skill-update [--check|--reset] | app-update | records seen|attempt|failure|exhausted|bar|done|event|query|usage|totals ..."
role_running() { alive "$QNX_STATE_DIR/client.pid"; }
role_set_up() { [ -d "$QNX_STATE_DIR" ] && [ -f "$QNX_KEY_FILE" ]; }     # the proof of the connection is the start itself
. scripts/app-lib.sh
case "$1" in
  queue)     exec "$SKILL_DIR/run.sh" queue ;;
  whoami)    "$PY" tools/client_whoami.py "${2:-$QNX_KEY_FILE}" ;;
  result|progress)   # a fixer's result / progress line, handed to the RUNNING client (it signs and sends)
    exec "$PY" tools/client.py "$@" --state-dir "$QNX_STATE_DIR" ;;
  status)    # (1.6) with TASK_ID CODE: a status code of the client supervisor; alone: the service status (as before)
    if [ $# -ge 2 ]; then exec "$PY" tools/client.py "$@" --state-dir "$QNX_STATE_DIR"; fi
    app_main "$@" ;;
  notices|health)    # (1.6) read only: the recorded notices / one JSON line about the master and the broker
    exec "$PY" tools/client.py "$@" --state-dir "$QNX_STATE_DIR" ;;
  skill-update) shift; exec scripts/skill-update.sh client-supervisor "$QNX_STATE_DIR" "$@" ;;   # (1.6.1) daily, by the supervisor
  app-update) exec scripts/app-update.sh client-supervisor "$QNX_STATE_DIR" ;;                    # (1.6.2) daily, and on an update notice
  stage)     # (1.7.0) TASK_ID --role coder|validator --ev start|finish --model M --effort E --iter K [--outcome O]:
             # kept in the records and sent to the master as the status st:... (its stage engine logs it)
    [ -n "$2" ] || { echo "FAIL: stage needs a task id"; exit 2; }
    tid="$2"; shift 2
    out="$("$PY" tools/client_records.py stage --slice "$tid" --round "${tid##*-r}" "$@" --state-dir "$QNX_STATE_DIR")" || { echo "$out"; exit 2; }
    sc="$(printf '%s' "$out" | "$PY" -c 'import json,sys; print(json.load(sys.stdin)["status_code"])')"
    exec "$PY" tools/client.py status "$tid" "$sc" --state-dir "$QNX_STATE_DIR" ;;
  next)      # (1.7.0) TASK_ID: the next step of the work by the records and the ladder (coder, validator, hand_over, exhausted)
    [ -n "$2" ] || { echo "FAIL: next needs a task id"; exit 2; }
    exec "$PY" tools/client_records.py next --slice "$2" --state-dir "$QNX_STATE_DIR" ;;
  chat)      # (1.8.0) talk with the masters through the broker: send --task T --text X | answer --re K-ID --text X |
             # close --re K-ID | list [--open] | clean
    shift; exec "$PY" tools/client_chat.py "$@" --state-dir "$QNX_STATE_DIR" ;;
  brokers)   # (1.12.0) the broker list: list | add tls://HOST:PORT | remove tls://HOST:PORT | refresh (one line of JSON)
    shift; exec "$PY" tools/client_brokers.py "$@" --state-dir "$QNX_STATE_DIR" --key-file "$QNX_KEY_FILE" ;;
  records)   # (1.6) the client supervisor's records, keyed by slice ID
    shift; exec "$PY" tools/client_records.py "$@" --state-dir "$QNX_STATE_DIR" ;;
  brief)     # (1.14.0) what the timed chores leave for the supervisor: brief [--all] | brief done --id N|--all
    shift; if [ "${1:-}" = done ]; then shift; exec "$PY" tools/client_records.py brief-done "$@" --state-dir "$QNX_STATE_DIR"; fi
    exec "$PY" tools/client_records.py brief "$@" --state-dir "$QNX_STATE_DIR" ;;
  connect-test)   # one connection with the key file (default: this client's), then closed: says whether the broker accepts the key
    rel=(); [ "$QNX_NO_RELEASE_CHECK" = "1" ] && rel=(--no-release-check)
    if out="$("$PY" tools/client.py check --key-file "${2:-$QNX_KEY_FILE}" "${rel[@]}" 2>&1)"; then ok "$out"; else bad "$out"; fi
    finish connect-test ;;
  *)         app_main "$@" ;;
esac
