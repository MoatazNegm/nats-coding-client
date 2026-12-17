#!/bin/bash
# pr-github.sh TASK_ID BASE_URL BASE_REF REPO HEAD
#
# The coder client's ready pull request command for QNX_PR_CMD (coder client 1.5). The reply of a coder
# client is a PULL REQUEST to the master's temp repo:
#   1. fork the master's temp repo BASE_URL (<QNX_GIT_BASE>/<owner>/r-<32 hex>.git) into this node's account
#      (or into QNX_GIT_ORG),
#   2. push the commit HEAD of the local repository REPO to the fork as the branch qnx-TASK_ID,
#   3. open the pull request qnx-TASK_ID -> BASE_REF on the master's repo.
# It prints the fork's clone URL and, as its LAST line, the pull request's number. The client then names
# {url: BASE_URL, ref: pull/<number>/head, head: HEAD} in its signed result: only that name travels through
# the broker. When the master has fetched the change (notice repo_received) the client removes the fork with
# QNX_UNPUBLISH_CMD (examples/unpublish-github.sh); the pull request stays on the master's repo until the
# master removes that repo.
#
# Settings (config.env): QNX_GIT_TOKEN_FILE (REQUIRED: plain file of this user, mode 600, one line; GitHub:
# a token that may fork public repositories, push to its own repositories and open pull requests: classic
# scope public_repo; fine-grained: Administration and Contents read and write on its own repositories and
# Pull requests read and write on public ones), QNX_GIT_ORG (fork into this organisation), QNX_GIT_API
# (default https://api.github.com), QNX_GIT_BASE (default https://github.com).
# The token is never printed, never part of a URL, never on a command line, never in a log.
# Exit code 0 and the two lines, or an exit code that is not 0 and words on stderr.
set +x
set -u
umask 077
say() { echo "pr-github: $*" >&2; }
die() { say "$*"; exit 1; }

[ $# -eq 5 ] || die "usage: pr-github.sh TASK_ID BASE_URL BASE_REF REPO HEAD"
TID="$1"; BURL="$2"; BREF="$3"; REPO="$4"; HEAD="$5"
API="${QNX_GIT_API:-https://api.github.com}"; API="${API%/}"
BASE="${QNX_GIT_BASE:-https://github.com}"; BASE="${BASE%/}"
ORG="${QNX_GIT_ORG:-}"
PY="${QNX_PYTHON:-python3}"
TF="${QNX_GIT_TOKEN_FILE:-}"
[[ "$TID" =~ ^[A-Za-z0-9_-]{6,64}$ ]] || die "TASK_ID is not a task id"
[[ "$HEAD" =~ ^[0-9a-f]{40}$ ]] || die "HEAD is not a commit"
[[ "$BREF" =~ ^[A-Za-z0-9][A-Za-z0-9._/-]{0,99}$ ]] || die "BASE_REF is not a branch name"
[ -d "$REPO/.git" ] || [ -d "$REPO/objects" ] || die "REPO is not a git repository"
case "$BURL" in
  "$BASE"/*/r-*.git) OWNER="${BURL#"$BASE"/}"; NAME="${OWNER#*/}"; NAME="${NAME%.git}"; OWNER="${OWNER%%/*}" ;;
  *) die "BASE_URL is not $BASE/<owner>/r-<32 hex>.git: no pull request is opened" ;;
esac
[[ "$NAME" =~ ^r-[0-9a-f]{32}$ ]] || die "BASE_URL does not name a temp repo (r- and 32 hex characters)"
[[ "$OWNER" =~ ^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$ ]] || die "the owner in BASE_URL is not a name"
[[ -z "$ORG" || "$ORG" =~ ^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$ ]] || die "QNX_GIT_ORG is not a name"

# ---- the token file: a plain file of this user, mode 600 or 400, one line ----
[ -n "$TF" ] || die "QNX_GIT_TOKEN_FILE is not set: name the file that holds the token of your git host (mode 600)"
[ -f "$TF" ] && [ ! -L "$TF" ] || die "the token file named by QNX_GIT_TOKEN_FILE is not there (or is a link): put the token into a plain file, mode 600"
[ "$(stat -c %u "$TF")" = "$(id -u)" ] || die "the token file must belong to the user that runs this script"
case "$(stat -c %a "$TF")" in
  600|400) ;;
  *) die "the token file must be mode 600 (chmod 600 on it); it is not read as it is" ;;
esac
[ "$(grep -c . "$TF")" = "1" ] && ! grep -q '[[:space:]"\\]' "$TF" || die "the token file must hold the token on one line and nothing else"

# ---- the token goes only to https, or to a stand-in on this node's own loopback (the lab) ----
case "$API" in
  https://*) PROTO="=https" ;;
  http://127.0.0.1:*|http://localhost:*) PROTO="=http" ;;
  *) die "QNX_GIT_API must begin with https:// (the token is never sent in the clear)" ;;
esac
case "$BASE" in
  https://*|/*) ;;
  *) die "QNX_GIT_BASE must begin with https://" ;;
esac
[[ -z "$ORG" || "$ORG" =~ ^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$ ]] || die "QNX_GIT_ORG is not a name"

TMP="$(mktemp -d "${TMPDIR:-/tmp}/qnx-publish.XXXXXX")" || die "no temporary directory"
trap 'rm -rf "$TMP"' EXIT

# api METHOD PATH [JSON_BODY]: prints the HTTP status; the answer is in $TMP/answer. The token reaches curl
# through its standard input (a config line), never through an argument or the environment.
api() {
  local method="$1" path="$2" body="${3:-}" args
  args=(-sS -o "$TMP/answer" -w '%{http_code}' --max-time 60 --proto "$PROTO" --max-redirs 0 -X "$method"
        -H 'Accept: application/vnd.github+json' -H 'X-GitHub-Api-Version: 2022-11-28' -H 'User-Agent: qnx-temp-repo'
        --config -)
  [ -n "$body" ] && args+=(-H 'Content-Type: application/json' --data "$body")
  : > "$TMP/answer"
  printf 'header = "Authorization: Bearer %s"\n' "$(<"$TF")" | curl "${args[@]}" "$API$path" 2>"$TMP/curl.err" || echo 000
}

field() {       # field NAME: one text field of the JSON answer ('' when it is not there)
  "$PY" -c 'import json,sys
try:
    v = json.load(open(sys.argv[1])).get(sys.argv[2], "")
    print(v if isinstance(v, str) else "")
except Exception:
    print("")' "$TMP/answer" "$1" 2>/dev/null
}

# ---- 1. fork the master's temp repo ----
if [ -n "$ORG" ]; then body="{\"organization\": \"$ORG\", \"default_branch_only\": true}"; else body='{"default_branch_only": true}'; fi
code="$(api POST "/repos/$OWNER/$NAME/forks" "$body")"; code="${code: -3}"
case "$code" in
  202|200) ;;
  000) die "the git host could not be reached ($(head -c 160 "$TMP/curl.err" | tr '\n' ' '))" ;;
  401|403) die "the git host refused the token (HTTP $code): may it fork public repositories?" ;;
  404) die "the master's temp repo is not on the git host (HTTP 404): removed already?" ;;
  *) die "the git host answered HTTP $code to the fork: $(field message | head -c 160)" ;;
esac
FULL="$(field full_name)"
[[ "$FULL" =~ ^[A-Za-z0-9][A-Za-z0-9._-]{0,99}/r-[0-9a-f]{32}$ ]] || die "the git host's answer does not name the fork"
FORK_OWNER="${FULL%%/*}"
FURL="$BASE/$FULL.git"

# ---- 2. push HEAD to the fork (a fork is made in the background: a few tries) ----
helper='!f() { test "$1" = get && printf "username=x-access-token\npassword=%s\n" "$(cat "$QNX_GIT_TOKEN_FILE")"; }; f'
ok=""
for i in 1 2 3 4 5 6 7 8 9 10; do
  if GIT_CONFIG_NOSYSTEM=1 GIT_CONFIG_GLOBAL=/dev/null GIT_TERMINAL_PROMPT=0 GIT_ASKPASS= SSH_ASKPASS= QNX_GIT_TOKEN_FILE="$TF" \
     git -C "$REPO" -c credential.helper= -c "credential.helper=$helper" -c core.hooksPath=/dev/null \
         push -q "$FURL" "$HEAD:refs/heads/qnx-$TID" >/dev/null 2>"$TMP/push.err"; then ok=1; break; fi
  sleep 3
done
[ -n "$ok" ] || die "the push to the fork $FULL failed ($(tail -c 200 "$TMP/push.err" | tr '\n' ' '))"

# ---- 3. open the pull request on the master's repo ----
body="$("$PY" -c 'import json,sys; print(json.dumps({"title": "qnx result " + sys.argv[1], "head": sys.argv[2] + ":qnx-" + sys.argv[1],
  "base": sys.argv[3], "body": "The reply of a coder client to task %s (commit %s)." % (sys.argv[1], sys.argv[4]),
  "maintainer_can_modify": False}))' "$TID" "$FORK_OWNER" "$BREF" "$HEAD")"
code="$(api POST "/repos/$OWNER/$NAME/pulls" "$body")"; code="${code: -3}"
[ "$code" = "201" ] || die "the git host answered HTTP $code to the pull request: $(field message | head -c 160)"
NUM="$("$PY" -c 'import json,sys
try:
    v = json.load(open(sys.argv[1])).get("number")
    print(v if isinstance(v, int) and not isinstance(v, bool) else "")
except Exception:
    print("")' "$TMP/answer")"
[[ "$NUM" =~ ^[1-9][0-9]{0,8}$ ]] || die "the git host's answer does not give the pull request's number"

say "opened pull request #$NUM on $OWNER/$NAME from $FULL"
echo "$FURL"
echo "$NUM"
