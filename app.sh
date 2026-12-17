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
# The client makes NO key: the key file comes from the user (QNX_KEY_FILE, mode 600, may be read-only).
# run = foreground (container, service manager): start, keep running (a key that is not listed yet is tried
# again every QNX_APP_RETRY seconds), stop on TERM.
cd "$(dirname "$0")" && . scripts/common.sh
need QNX_KEY_FILE QNX_STATE_DIR QNX_CAPS
APP_ROLE=client
APP_NAME=coder-client        # the coder client app (1.5.0); the role stays client for the broker
APP_STATE="$QNX_STATE_DIR"
APP_LOGS=("$QNX_STATE_DIR/client.log" "$QNX_STATE_DIR/client.out")
APP_EXTRA_USAGE="client: queue | whoami [KEYFILE] | connect-test [KEYFILE] | result TASK_ID --repo OWNER/NAME [--outcome O] [--note TEXT] (no --repo: --outcome fail|blocked|error --note TEXT; a later result without --outcome keeps the task's outcome) | progress TASK_ID TEXT"
role_running() { alive "$QNX_STATE_DIR/client.pid"; }
role_set_up() { [ -d "$QNX_STATE_DIR" ] && [ -f "$QNX_KEY_FILE" ]; }     # the proof of the connection is the start itself
. scripts/app-lib.sh
case "$1" in
  queue)     exec "$SKILL_DIR/run.sh" queue ;;
  whoami)    "$PY" tools/client_whoami.py "${2:-$QNX_KEY_FILE}" ;;
  result|progress)   # a fixer's result / progress line, handed to the RUNNING client (it signs and sends)
    exec "$PY" tools/client.py "$@" --state-dir "$QNX_STATE_DIR" ;;
  connect-test)   # one connection with the key file (default: this client's), then closed: says whether the broker accepts the key
    rel=(); [ "$QNX_NO_RELEASE_CHECK" = "1" ] && rel=(--no-release-check)
    if out="$("$PY" tools/client.py check --key-file "${2:-$QNX_KEY_FILE}" "${rel[@]}" 2>&1)"; then ok "$out"; else bad "$out"; fi
    finish connect-test ;;
  *)         app_main "$@" ;;
esac
