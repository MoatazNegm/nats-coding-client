#!/bin/bash
# selftest.sh (client app): proves that this install works. It needs no broker (throwaway directory and key).
# The whole chain end to end (master, broker, two clients) is proven by the container lab: ../lab-up.sh, ../sheets/run_sheets.py.
cd "$(dirname "$0")" && . scripts/common.sh
need QNX_HOME
export QNX_AUTO_UPDATE=0 QNX_SELF_RESTART=0   # (the timed chores) a self-test never updates or restarts the app it tests
st="$QNX_HOME/selftest-client-$$"
st16="$QNX_HOME/selftest-client16-$$"
stg="$QNX_HOME/selftest-clientgate-$$"
stdp="$QNX_HOME/selftest-clientdeps-$$"
stb="$QNX_HOME/selftest-clientbrokers-$$"
stc="$QNX_HOME/selftest-clientcapacity-$$"
stn="$QNX_HOME/selftest-clientnames-$$"
str="$QNX_HOME/selftest-clientrules-$$"
# However this self-test ends (its last line, Ctrl-C, a TERM from a time limit, a closed terminal): its throwaway directory
# is removed here. A stopped self-test ends with exit code 130 (INT), 143 (TERM) or 129 (HUP).
cleanup() { trap '' INT TERM HUP; rm -rf "$QNX_HOME/selftest-skillmd-$$"; rm -rf "$st" "$st16" "$stg" "$stb" "$stdp" "$stc" "$stn" "$str"; }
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
# Part 4 (1.12.0): independent brokers. Part A needs no broker; part B (three local brokers) runs when QNX_TEST_SERVER_BIN
# (a nats-server binary) and QNX_TEST_BROKER_TOOLS (the broker app's tools directory) are set.
if "$PY" tools/client_selftest_brokers.py --dir "$stb"; then ok "client brokers self-test (1.12.0)"; else bad "client brokers self-test (lines above)"; fi
rm -rf "$stb"
# Part 5 (1.12.1): installed dependencies never enter a result. No broker.
if "$PY" tools/client_selftest_deps.py --dir "$stdp"; then ok "client result dependencies self-test (no broker needed)"; else bad "client result dependencies self-test (lines above)"; fi
rm -rf "$stdp"
# Part 6 (1.15.0): two tasks at once (QNX_CAPACITY); capacity 1 as before. No broker.
if "$PY" tools/client_selftest_capacity.py --dir "$stc"; then ok "client capacity self-test (no broker needed)"; else bad "client capacity self-test (lines above)"; fi
rm -rf "$stc"
# Part 7 (1.17.1): a source file with `password` in its name is returned, a secrets file and a secret in such a file are not.
if "$PY" tools/client_selftest_names.py --dir "$stn"; then ok "client file name self-test (no broker needed)"; else bad "client file name self-test (lines above)"; fi
rm -rf "$stn"
# Part 8 (1.17.2): a drop is no bar, helpers are poked, the lowest category is taken. No broker.
if "$PY" tools/client_selftest_rules.py --dir "$str"; then ok "client rules self-test (no broker needed)"; else bad "client rules self-test (lines above)"; fi
rm -rf "$str"
finish selftest
