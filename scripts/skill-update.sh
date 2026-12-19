#!/bin/bash
# skill-update.sh NAME STATE_DIR [--check|--reset]   (coder 1.6.1; the same file in nats-coding-master and -client)
#
# The supervisor's daily skill update. It fetches this checkout's branch (QNX_SKILL_BRANCH, empty: the branch the
# checkout is on) from origin and compares skills/NAME/ there with the skill folder this node runs on (the commit in
# STATE_DIR/skill-commit.NAME; at the first run the checkout's own HEAD). Only that folder is ever taken: no app code,
# no tool, no script. The app itself moves with scripts/app-update.sh (1.6.2), which runs this script first.
#
# One line on stdout:
#   UP_TO_DATE NAME COMMIT
#   UPDATED NAME OLD..NEW files=N diff=FILE    (FILE: the whole change, kept under STATE_DIR/skill-updates/)
#   WOULD_UPDATE NAME OLD..NEW files=N         (--check: nothing taken)
#   RESET NAME COMMIT                          (--reset: the folder back to the checkout's HEAD, before an app
#                                              update by the operator: ./app.sh skill-update --reset, then git pull)
#   SKIPPED NAME CODE [DETAIL]                 CODE: not_a_checkout, git_refused, read_only, no_branch, fetch_failed, not_fast_forward (the
#                                              branch was rewritten on the host), local_changes (the skill folder was
#                                              edited here), needs_app (skills/NAME/requires-app names a newer app
#                                              VERSION than this one), bad_name
# Exit code 0 for UP_TO_DATE, UPDATED and WOULD_UPDATE; 3 for SKIPPED. The fetch takes no credential: the repo is read
# as the checkout was cloned (git's own settings of this user, never a token on a command line).
set +x
set -u
umask 077
out() { echo "$*"; }
skip() { out "SKIPPED $NAME $*"; exit 3; }
NAME="${1:-}"; STATE="${2:-}"; CHECK="${3:-}"
cd "$(dirname "$0")/.." || exit 3
[[ "$NAME" =~ ^[a-z][a-z0-9-]{1,40}$ ]] || { NAME="?"; skip bad_name; }
[ -n "$STATE" ] && mkdir -p "$STATE" || skip no_state_dir
DIR="skills/$NAME"
# (1.6.8) safe.directory: a clone owned by another user (the host's clone mounted into a container) is still read
G() { GIT_TERMINAL_PROMPT=0 GIT_ASKPASS= SSH_ASKPASS= git -c core.hooksPath=/dev/null -c safe.directory="$PWD" "$@"; }
HOSTSTEP="run scripts/app-update.sh on the host clone, then restart the container (README: updates in a container)"
[ -e .git ] || skip not_a_checkout "this app folder is a copy, not a git clone: $HOSTSTEP"
G rev-parse --git-dir >/dev/null 2>&1 || skip git_refused "git does not read this clone here: $HOSTSTEP"
[ -w .git ] || skip read_only "the clone is mounted read-only here: $HOSTSTEP"
MARK="$STATE/skill-commit.$NAME"
if [ "$CHECK" = "--reset" ]; then
  G restore --source=HEAD --staged --worktree -- "$DIR" || skip restore_failed
  rm -f "$MARK"; out "RESET $NAME $(G rev-parse --short=12 HEAD)"; exit 0
fi
BR="${QNX_SKILL_BRANCH:-$(G symbolic-ref --short -q HEAD)}"
[ -n "$BR" ] || skip no_branch
[[ "$BR" =~ ^[A-Za-z0-9._/-]{1,100}$ ]] || skip no_branch "bad branch name"
G fetch -q origin "+refs/heads/$BR:refs/remotes/origin/$BR" 2>/dev/null || skip fetch_failed "$BR"
NEW="$(G rev-parse -q --verify "refs/remotes/origin/$BR^{commit}")" || skip fetch_failed "$BR"
BASE="$(cat "$MARK" 2>/dev/null)"
[[ "$BASE" =~ ^[0-9a-f]{40}$ ]] && G cat-file -e "$BASE^{commit}" 2>/dev/null || BASE="$(G rev-parse HEAD)"
if G diff --quiet "$BASE" "$NEW" -- "$DIR"; then
  [ -n "$CHECK" ] || echo "$NEW" > "$MARK"
  out "UP_TO_DATE $NAME ${NEW:0:12}"; exit 0
fi
G merge-base --is-ancestor "$BASE" "$NEW" || skip not_fast_forward "${BASE:0:12} is not in the history of ${NEW:0:12}"
G diff --quiet "$BASE" -- "$DIR" || skip local_changes "the skill folder here differs from ${BASE:0:12}"
REQ="$(G show "$NEW:$DIR/requires-app" 2>/dev/null | head -1 | tr -d '[:space:]')"
HAVE="$(tr -d '[:space:]' < VERSION 2>/dev/null)"
if [ -n "$REQ" ]; then
  [[ "$REQ" =~ ^[0-9]+(\.[0-9]+){0,3}$ ]] || skip needs_app "requires-app is not a version"
  [ "$(printf '%s\n%s\n' "$REQ" "$HAVE" | sort -V | tail -1)" = "$HAVE" ] || skip needs_app "the skill needs app $REQ; this app is $HAVE"
fi
N="$(G diff --name-only "$BASE" "$NEW" -- "$DIR" | wc -l)"
if [ -n "$CHECK" ]; then out "WOULD_UPDATE $NAME ${BASE:0:12}..${NEW:0:12} files=$N"; exit 0; fi
mkdir -p "$STATE/skill-updates"
F="$STATE/skill-updates/$(date -u +%Y%m%dT%H%M%SZ)-${NEW:0:12}.diff"
G diff "$BASE" "$NEW" -- "$DIR" > "$F"
G restore --source="$NEW" --staged --worktree -- "$DIR" || skip restore_failed
echo "$NEW" > "$MARK"
out "UPDATED $NAME ${BASE:0:12}..${NEW:0:12} files=$N diff=$F"
