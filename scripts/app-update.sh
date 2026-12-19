#!/bin/bash
# app-update.sh NAME STATE_DIR [CLONE...]   (coder 1.6.2; the same file in nats-coding-master and -client)
#
# The supervisor's daily app update, on the HOST clone the container runs from (the setup mounts that clone as the
# app, read only). It fetches this clone's branch (QNX_SKILL_BRANCH, empty: the branch the clone is on) and moves the
# clone to it, fast forward only. The skill folder is brought along: the daily skill update runs first (its own line is
# printed too, so a changed skill is still read), then the folder goes back to HEAD and the whole clone moves.
# Since 1.6.2 a client's key pins no release, so a new app never needs a new key. Each CLONE named after STATE_DIR
# (the client repo's clone, on a master machine) is only fetched, never moved: the master works out the client
# releases it accepts from it.
#
# Lines on stdout (the last one is the result):
#   FETCHED CLONE BRANCH / FETCH_FAILED CLONE WHY   (1.6.10) one line for each CLONE
#   (the skill update's own line: UP_TO_DATE / UPDATED ... / SKIPPED ...)
#   APP_UP_TO_DATE COMMIT
#   APP_UPDATED OLD..NEW         the app changed: restart the app (the container) when no work is in hand
#   APP_SKIPPED CODE [DETAIL]    CODE: not_a_checkout, git_refused, read_only (1.6.8: in a container), no_branch, fetch_failed, not_fast_forward, local_changes,
#                                merge_failed
# Exit 0 for APP_UP_TO_DATE and APP_UPDATED, 3 for APP_SKIPPED. The fetch takes no credential of ours: the clone is
# read as it was cloned (git's own settings of this user, never a token on a command line).
set +x
set -u
umask 077
NAME="${1:-}"; STATE="${2:-}"
shift 2 2>/dev/null || true
ALSO=()
for c in "$@"; do                      # (1.6.10) a relative path names a folder of the caller's, not of this clone
  case "$c" in /*) ALSO+=("$c") ;; *) ALSO+=("$PWD/$c") ;; esac
done
skip() { echo "APP_SKIPPED $*"; exit 3; }
cd "$(dirname "$0")/.." || exit 3
# (1.6.8) safe.directory: a clone owned by another user (the host's clone mounted into a container) is still read
G() { GIT_TERMINAL_PROMPT=0 GIT_ASKPASS= SSH_ASKPASS= git -c core.hooksPath=/dev/null -c safe.directory="$PWD" "$@"; }
HOSTSTEP="run scripts/app-update.sh on the host clone, then restart the container (README: updates in a container)"
[ -e .git ] || skip not_a_checkout "this app folder is a copy, not a git clone: $HOSTSTEP"
G rev-parse --git-dir >/dev/null 2>&1 || skip git_refused "git does not read this clone here: $HOSTSTEP"
[ -w .git ] || skip read_only "the clone is mounted read-only here: $HOSTSTEP"
for c in "${ALSO[@]}"; do               # another clone (the client repo on a master machine): fetched only
  [ -d "$c" ] || { echo "FETCH_FAILED $c no_such_folder"; continue; }
  b="$(GIT_TERMINAL_PROMPT=0 git -C "$c" -c safe.directory="$(cd "$c" && pwd)" symbolic-ref --short -q HEAD)"
  if [[ "$b" =~ ^[A-Za-z0-9._/-]{1,100}$ ]] && GIT_TERMINAL_PROMPT=0 GIT_ASKPASS= git -C "$c" -c core.hooksPath=/dev/null \
    -c safe.directory="$(cd "$c" && pwd)" \
    fetch -q origin "+refs/heads/$b:refs/remotes/origin/$b" 2>/dev/null; then echo "FETCHED $c $b"
  else echo "FETCH_FAILED $c ${b:-no_branch}"; fi
done
scripts/skill-update.sh "$NAME" "$STATE"            # the skill first: its diff is what the supervisor reads
BR="${QNX_SKILL_BRANCH:-$(G symbolic-ref --short -q HEAD)}"
[[ "$BR" =~ ^[A-Za-z0-9._/-]{1,100}$ ]] || skip no_branch
NEW="$(G rev-parse -q --verify "refs/remotes/origin/$BR^{commit}")" || skip fetch_failed "$BR"
OLD="$(G rev-parse HEAD)"
[ "$OLD" = "$NEW" ] && { echo "APP_UP_TO_DATE ${NEW:0:12}"; exit 0; }
G merge-base --is-ancestor "$OLD" "$NEW" || skip not_fast_forward "${OLD:0:12} is not in the history of ${NEW:0:12}"
G restore --source=HEAD --staged --worktree -- "skills/$NAME" 2>/dev/null || true   # the skill update's own files
[ -z "$(G status --porcelain --untracked-files=no)" ] || skip local_changes "the clone has edits of its own"
G merge -q --ff-only "$NEW" || skip merge_failed
echo "$NEW" > "$STATE/skill-commit.$NAME"
echo "APP_UPDATED ${OLD:0:12}..${NEW:0:12}"
