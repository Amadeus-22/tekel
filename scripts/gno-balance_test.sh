#!/usr/bin/env bash
# Tests gno-balance.sh against RPC answers recorded from onyx-1 (testdata/gno-balance):
# g1funded holds 48.0435 GNOT, g1empty was never funded.
set -uo pipefail
cd "$(dirname "$0")"
export GNO_BALANCE_URL="file://$PWD/testdata/gno-balance/{addr}.json"
fail=0
check() { # name, want exit code, want output substring, args...
  local name=$1 code=$2 want=$3; shift 3
  out=$(./gno-balance.sh "$@" 2>&1); got=$?
  if [[ $got != "$code" || $out != *"$want"* ]]; then
    echo "FAIL $name: exit $got, output:"; echo "$out"; fail=1
  else
    echo "ok   $name"
  fi
}
check "funded above the minimum" 0 "g1funded 48.0435 GNOT ok" 40 g1funded
check "funded below the minimum" 1 "g1funded 48.0435 GNOT LOW (minimum 50)" 50 g1funded
check "never funded" 1 "g1empty 0 GNOT LOW (minimum 1)" 1 g1empty
check "one low address fails the run" 1 "g1empty 0 GNOT LOW" 10 g1funded g1empty
check "usage" 2 "usage:" 10
check "unreadable answer is an error, not a zero balance" 3 "g1missing: no balance in the RPC answer" 1 g1missing
# The scheduled run must warn while there is still time to reach the faucet:
# each reporter spends about 26 GNOT a day, so 48 GNOT is under two days.
min=$(grep -oE 'MIN_GNOT: "[0-9]+"' ../.github/workflows/gno-balance.yml | grep -oE '[0-9]+')
check "workflow minimum flags a reporter with under two days of gas" 1 "g1funded 48.0435 GNOT LOW" "$min" g1funded
exit $fail
