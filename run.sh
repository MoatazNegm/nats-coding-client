#!/bin/bash
# run.sh (client): start | stop | status | queue
# start = connect, announce (repeated), answer the busy question, take tasks, own queue, signed results.
cd "$(dirname "$0")" && . scripts/common.sh
need QNX_KEY_FILE QNX_STATE_DIR QNX_CAPS
pidf="$QNX_STATE_DIR/client.pid"
registered() { grep -q '"registered": true' "$QNX_STATE_DIR/status.json" 2>/dev/null; }
# The verdict on a client that runs and that this command did not start.
# A client that runs keeps the key file, the authority and (lab) the network namespace of its start.
runs_already() {
  if ! same_ns "$pidf"; then bad "the client $NS_GONE"
  elif ! registered; then
    bad "the client runs already but is NOT registered with the broker (it keeps the key file and the authority it was started with): ./app.sh restart; ./app.sh check says more"
    echo "NOTE: if the broker is only stopped for now (its ./app.sh stop, the hard stop): leave this client running, it connects and registers again by itself after the broker's ./app.sh start; a stop and start here would end with FAIL (broker not running / cannot connect) until then"
  else ok "the client runs already$1"; fi
}
case "$1" in
  start)
    if alive "$pidf"; then runs_already ""; finish start; fi
    mkdir -p "$QNX_STATE_DIR" && chmod 700 "$QNX_STATE_DIR"
    args=(run --key-file "$QNX_KEY_FILE" --state-dir "$QNX_STATE_DIR" --caps "$QNX_CAPS" --runner "${QNX_RUNNER:-$PY $SKILL_DIR/tools/sample_runner.py}"
          --announce-interval "${QNX_ANNOUNCE_INTERVAL:-60}" --session-wait "${QNX_SESSION_WAIT:-300}" --task-timeout "${QNX_TASK_TIMEOUT:-21600}"
          --offer-hold "${QNX_OFFER_HOLD:-10}" --patch-max-mb "${QNX_PATCH_MAX_MB:-8}" --fixer "${QNX_FIXER:-auto}" --fix-owner "${QNX_FIX_OWNER:-}" --fix-host "${QNX_FIX_HOST:-github.com}"
          --repo-allow "${QNX_REPO_ALLOW:-https://,ssh://,git://}" --result-root "${QNX_RESULT_ROOT:-}" --result-url-base "${QNX_RESULT_URL_BASE:-}"
          --publish-cmd "${QNX_PUBLISH_CMD:-}" --unpublish-cmd "${QNX_UNPUBLISH_CMD:-}" --result-keep-days "${QNX_RESULT_KEEP_DAYS:-7}" --runner-env "${QNX_RUNNER_ENV:-}"
          --reply "${QNX_REPLY:-pr}" --pr-cmd "${QNX_PR_CMD:-}" --ready-only "${QNX_READY_ONLY:-1}" --capacity "${QNX_CAPACITY:-1}"
          --yield-s "${QNX_YIELD_S:-0}" --yield-cat1-s "${QNX_YIELD_CAT1_S:-120}")
    [ -n "$QNX_TERMS_FILE" ] && args+=(--terms-file "$QNX_TERMS_FILE")
    [ "$QNX_NO_RELEASE_CHECK" = "1" ] && args+=(--no-release-check)
    ns true || { FAILED=1; finish start; }
    # One install, one client: the client itself holds the lock client.lock for its whole life and a second one
    # ends at once (REFUSED ... runs already), also when two starts come at the same moment. The client that got
    # the lock removes the pid file and status.json a run before it left behind; this script removes nothing (it
    # could be the file of the client another start has just made). The start id tells afterwards whether the
    # client that runs is the one THIS command started.
    sid="$$-$RANDOM$RANDOM"
    ( export QNX_START_ID="$sid"; ns nohup "$PY" tools/client.py "${args[@]}" >> "$QNX_STATE_DIR/client.out" 2>&1 & )
    for i in $(seq 1 100); do registered && alive "$pidf" && break; sleep 0.1; done
    mine=""; [ "$(holder_of "$pidf")" = "$(pid_of "$pidf") $sid" ] && mine=1
    if [ -z "$mine" ] && alive "$pidf"; then
      echo "NOTE: another start of this install came first: this command started nothing (one install, one client); the verdict is about the client that runs"
      runs_already " (pid $(pid_of "$pidf"))"
    elif [ -z "$mine" ] && h="$(holder_of "$pidf")"; then
      bad "a client of this install runs already WITHOUT a pid file (pid ${h%% *} holds the lock $QNX_STATE_DIR/client.lock): it is still starting or its pid file was removed; nothing was started twice. ./run.sh status; to start afresh: ./app.sh restart"
    elif alive "$pidf" && registered; then ok "the client runs, is connected and registered (pid $(pid_of "$pidf"))"
    else bad "the client did not get registered: $(tail -1 "$QNX_STATE_DIR/client.out" 2>/dev/null) (run ./app.sh check)"; fi
    finish start ;;
  stop)
    stop_pid "$pidf" 80        # TERM only to the client of THIS install (a pid file left behind is just removed);
                               # also to one that holds the lock but is named by no pid file (still starting)
    if runs "$pidf"; then bad "the client still runs"; else rm -f "$pidf"; ok "the client is stopped (it told the broker that it leaves)"; fi
    finish stop ;;
  status)
    # "stopped" only when no pid file names a client of this install AND nobody holds its lock.
    h="$(holder_of "$pidf")"; h="${h%% *}"
    if alive "$pidf"; then
      echo "client: running, pid $(pid_of "$pidf")"
      if [ -n "$h" ] && [ "$h" != "?" ] && [ "$h" != "$(pid_of "$pidf")" ]; then echo "NOTE: ANOTHER process of this install holds the lock $QNX_STATE_DIR/client.lock (pid $h): two run. ./app.sh stop ends both, then ./app.sh start"; fi
    elif [ -n "$h" ]; then echo "client: running WITHOUT a pid file, pid $h (it holds the lock $QNX_STATE_DIR/client.lock: still starting, or its pid file was removed); ./app.sh stop ends it"
    else echo "client: stopped"; fi ;;
  queue) "$PY" tools/client.py queue --state-dir "$QNX_STATE_DIR" ;;
  *) echo "usage: ./run.sh start|stop|status|queue"; exit 2 ;;
esac
