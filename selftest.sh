#!/bin/bash
# selftest.sh (client app): proves that this install works. It needs no broker (throwaway directory and key).
# The whole chain end to end (master, broker, two clients) is proven by the container lab: ../lab-up.sh, ../sheets/run_sheets.py.
cd "$(dirname "$0")" && . scripts/common.sh
need QNX_HOME
st="$QNX_HOME/selftest-client-$$"
st16="$QNX_HOME/selftest-client16-$$"
stg="$QNX_HOME/selftest-clientgate-$$"
# However this self-test ends (its last line, Ctrl-C, a TERM from a time limit, a closed terminal): its throwaway directory
# is removed here. A stopped self-test ends with exit code 130 (INT), 143 (TERM) or 129 (HUP).
cleanup() { trap '' INT TERM HUP; rm -rf "$QNX_HOME/selftest-skillmd-$$"; rm -rf "$st" "$st16" "$stg"; }
trap cleanup EXIT; trap 'exit 130' INT; trap 'exit 143' TERM; trap 'exit 129' HUP
# Part 0: docs/SKILL.md (the skill this app is built on) still fits the skill format. Needs nothing.
sk="$QNX_HOME/selftest-skillmd-$$/nats-role-client"; mkdir -p "$sk" && cp docs/SKILL.md "$sk/"   # the check wants the skill's own directory name
if "$PY" scripts/skill_md_check.py "$sk"; then ok "docs/SKILL.md front matter fits the skill format"; else bad "docs/SKILL.md front matter (lines above)"; fi
if "$PY" tools/client_selftest.py --dir "$st"; then ok "client self-test (no broker needed)"; else bad "client self-test (lines above)"; fi
rm -rf "$st"
# Part 2 (coder 1.6): the master's new notices, barred slices, the status command, health, client_records. No broker.
if "$PY" tools/client_selftest16.py --dir "$st16"; then ok "client 1.6 self-test (no broker needed)"; else bad "client 1.6 self-test (lines above)"; fi
rm -rf "$st16"
# Part 3 (coder 1.6): the go-ahead gate (tools/supervisor_runner.py as the runner of a real client; short times). No broker.
if "$PY" tools/client_selftest_gate.py --dir "$stg"; then ok "client gate self-test (no broker needed)"; else bad "client gate self-test (lines above)"; fi
rm -rf "$stg"
finish selftest
