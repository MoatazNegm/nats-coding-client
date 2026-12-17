# app-lib.sh: the app layer shared by the three QNX apps (master, broker, client). Same file in the three apps.
# Sourced by app.sh AFTER scripts/common.sh. The role's app.sh defines:
#   APP_ROLE        master | broker | client
#   APP_STATE       the state directory of this install (logs, pid files, restart-safe state)
#   APP_LOGS        the log files of this role (paths)
#   role_running    true when every service of this role runs
#   role_set_up     true when the one-time set-up is in place
# Everything the services do stays in the skill scripts (setup.sh, run.sh, check.sh): the app layer only drives them.
APP_VERSION="$(cat "$SKILL_DIR/VERSION" 2>/dev/null || echo unknown)"
APP_LOG="$APP_STATE/app.log"
APP_PID="$APP_STATE/app.pid"          # pid of a foreground "app.sh run" (the supervisor), removed when it ends

app_log() { mkdir -p "$APP_STATE"; echo "$(date '+%Y-%m-%d %H:%M:%S') app[$APP_ROLE]: $*" | tee -a "$APP_LOG"; }

# supervisor_pid: prints the pid of a live "app.sh run" of THIS install (same pid, and its command line names app.sh).
supervisor_pid() {
  local p
  p="$(cat "$APP_PID" 2>/dev/null)" || return 1
  [ -n "$p" ] && [ -r "/proc/$p/cmdline" ] && tr '\0' ' ' < "/proc/$p/cmdline" | grep -q 'app\.sh run' && echo "$p"
}

# nap SECONDS: a sleep that ends at once when a signal comes (the trap then runs without delay).
nap() { sleep "$1" & wait $! 2>/dev/null; }

# ---- (lab) the stand-in of a PUBLIC git host ----
# QNX_LAB_GIT_DAEMON=DIR: "app.sh run" keeps a git daemon that serves the temp repos under DIR READ-ONLY on
# git://<this node>:${QNX_LAB_GIT_PORT:-9418}/<name>.git (only repos with git-daemon-export-ok, which publish writes;
# no push, no other path). Lab only: a real node publishes through QNX_PUBLISH_CMD to a real git host instead.
GITD_PID="$APP_STATE/git-daemon.pid"
githost_pid() { local p; p="$(cat "$GITD_PID" 2>/dev/null)" && [ -n "$p" ] && [ -r "/proc/$p/cmdline" ] && \
                tr '\0' ' ' < "/proc/$p/cmdline" | grep -q 'daemon' && echo "$p"; }
githost_keep() {
  [ -n "$QNX_LAB_GIT_DAEMON" ] || return 0
  githost_pid > /dev/null && return 0
  command -v git > /dev/null || { app_log "lab git host stand-in: no git on this node"; return 1; }
  mkdir -p "$QNX_LAB_GIT_DAEMON"
  git daemon --reuseaddr --listen=0.0.0.0 --port="${QNX_LAB_GIT_PORT:-9418}" --base-path="$QNX_LAB_GIT_DAEMON" \
      --log-destination=stderr --verbose "$QNX_LAB_GIT_DAEMON" >> "$APP_STATE/git-daemon.log" 2>&1 < /dev/null &
  echo "$!" > "$GITD_PID"
  app_log "lab git host stand-in: git daemon (pid $!) serves $QNX_LAB_GIT_DAEMON read-only on port ${QNX_LAB_GIT_PORT:-9418}"
}
githost_stop() { local p; p="$(githost_pid)" && kill "$p" 2>/dev/null; rm -f "$GITD_PID"; }

# app_run: FOREGROUND mode for a container (PID 1) or a service manager. Makes the set-up when it is missing,
# starts the services, starts them again when one of them ended, stops them on TERM or INT. Restart-safe: all
# state is in $APP_STATE and the keys directory; a pid file left by an earlier life is never trusted (common.sh).
app_run() {
  local retry="${QNX_APP_RETRY:-5}" rmax="${QNX_APP_RETRY_MAX:-60}" fails=0 was="" p d
  # the wait after a failure doubles (retry, 2x, 4x ...) up to QNX_APP_RETRY_MAX: a key that is not listed is not tried every few seconds for ever
  wait_s() { d=$(( retry * (1 << (fails > 6 ? 6 : fails - 1)) )); [ "$d" -gt "$rmax" ] && d="$rmax"; echo "$d"; }
  mkdir -p "$APP_STATE"
  if p="$(supervisor_pid)" && [ "$p" != "$$" ]; then echo "FAIL: an app.sh run of this install runs already (pid $p)"; exit 1; fi
  echo "$$" > "$APP_PID"
  STOPPING=""
  trap 'STOPPING=1' TERM INT
  app_log "run begins: version $APP_VERSION, config $CONF, state $APP_STATE, retry ${retry}s up to ${rmax}s"
  while [ -z "$STOPPING" ]; do
    githost_keep
    if ! role_set_up; then
      if "$SKILL_DIR/setup.sh" >> "$APP_LOG" 2>&1 && role_set_up; then app_log "set-up made"; else
        fails=$((fails+1)); d="$(wait_s)"; app_log "set-up not possible yet (try $fails; see the lines above in $APP_LOG); again in ${d}s"; nap "$d"; continue
      fi
    fi
    if role_running; then
      [ "$was" != "up" ] && app_log "services run"
      was="up"; fails=0
      nap "${QNX_APP_WATCH:-2}"
      continue
    fi
    [ "$was" = "up" ] && app_log "a service ended: starting again ($("$SKILL_DIR/run.sh" status 2>&1 | grep -E '^(server|dispatcher|master service|client):' | tr '\n' ';' | cut -c1-200))"
    was="down"
    if "$SKILL_DIR/run.sh" start >> "$APP_LOG" 2>&1; then
      app_log "start: PASS"
    else
      fails=$((fails+1)); d="$(wait_s)"
      app_log "start: FAIL (try $fails): $(grep -E '^FAIL' "$APP_LOG" | tail -1 | cut -c1-220); again in ${d}s"
      nap "$d"
    fi
  done
  app_log "stop asked: stopping the services"
  "$SKILL_DIR/run.sh" stop >> "$APP_LOG" 2>&1
  githost_stop
  rm -f "$APP_PID"
  app_log "run ended"
  exit 0
}

# app_logs [N]: the last N lines (default 20) of every log of this role, each under its file name.
app_logs() {
  local n="${1:-20}" f
  for f in "$APP_LOG" "${APP_LOGS[@]}"; do
    echo "==> $f"
    if [ -f "$f" ]; then tail -n "$n" "$f"; else echo "(no such file yet)"; fi
  done
}

# app_status: one block: version, supervisor, the services (run.sh status), set-up.
app_status() {
  local p
  echo "app: ${APP_NAME:-qnx-$APP_ROLE} version $APP_VERSION"
  echo "config: $CONF"
  echo "state: $APP_STATE"
  if role_set_up; then echo "set-up: made"; else echo "set-up: NOT made (./app.sh setup)"; fi
  if p="$(supervisor_pid)"; then echo "supervisor (app.sh run): running, pid $p"; else echo "supervisor (app.sh run): not running (services are started by hand: ./app.sh start)"; fi
  "$SKILL_DIR/run.sh" status
  if [ -n "$QNX_LAB_GIT_DAEMON" ]; then
    if p="$(githost_pid)"; then echo "lab git host stand-in: running, pid $p, serves $QNX_LAB_GIT_DAEMON on port ${QNX_LAB_GIT_PORT:-9418}"
    else echo "lab git host stand-in: NOT running (app.sh run starts it)"; fi
  fi
  if role_running; then echo "verdict: UP"; return 0; else echo "verdict: DOWN"; return 1; fi
}

app_usage() {
  echo "usage: ./app.sh install|keys|setup|start|stop|restart|status|check|logs [N]|selftest|run|version"
  echo "       (run = foreground: set-up if missing, start, keep running, stop on TERM; for a container or a service manager)"
  [ -n "$APP_EXTRA_USAGE" ] && echo "       $APP_EXTRA_USAGE"
  exit 2
}

# app_main "$@": the commands every role has. Role-specific commands are handled in app.sh before this.
app_main() {
  local c="$1"; [ $# -gt 0 ] && shift
  case "$c" in
    install)  exec "$SKILL_DIR/install.sh" "$@" ;;
    setup)    exec "$SKILL_DIR/setup.sh" "$@" ;;
    start)    exec "$SKILL_DIR/run.sh" start ;;
    stop)
      if p="$(supervisor_pid)"; then
        kill "$p" 2>/dev/null; for i in $(seq 1 300); do supervisor_pid >/dev/null || break; sleep 0.1; done
        if supervisor_pid >/dev/null; then bad "the supervisor (app.sh run, pid $p) still runs"; else ok "the supervisor (app.sh run) ended and stopped the services"; fi
        role_running && bad "a service still runs"
        finish stop
      fi
      exec "$SKILL_DIR/run.sh" stop ;;
    restart)
      if supervisor_pid >/dev/null; then
        # under a supervisor: stop the services only; the supervisor starts them again by itself
        "$SKILL_DIR/run.sh" stop | grep -E '^(PASS|FAIL|NOTE)'
        for i in $(seq 1 200); do role_running && break; sleep 0.2; done
        if role_running; then ok "the services run again (started by the supervisor)"; else bad "the services did not come back (./app.sh logs)"; fi
        finish restart
      fi
      "$SKILL_DIR/run.sh" stop | grep -E '^(PASS|FAIL|NOTE)'
      exec "$SKILL_DIR/run.sh" start ;;
    status)   app_status ;;
    check)    exec "$SKILL_DIR/check.sh" "$@" ;;
    selftest) exec "$SKILL_DIR/selftest.sh" "$@" ;;
    logs)     app_logs "$@" ;;
    run)      app_run ;;
    version)  echo "${APP_NAME:-qnx-$APP_ROLE} $APP_VERSION" ;;
    *)        app_usage ;;
  esac
}
