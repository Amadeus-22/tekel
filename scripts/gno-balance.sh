#!/usr/bin/env bash
# Checks that Gno reporter addresses can keep paying for Submit.
# Usage: scripts/gno-balance.sh MIN_GNOT ADDRESS...
# Prints one line per address and exits 1 when any holds less than MIN_GNOT,
# so a scheduled CI run fails and GitHub tells the owner to use the faucet;
# exits 3 when the RPC gives no answer, never reading that as a zero balance.
# GNO_BALANCE_URL is the query, {addr} replaced by each address (tests point
# it at recorded answers); the default is the onyx-1 testnet RPC.
set -euo pipefail
onyx='https://rpc.onyx.testnets.gno.land:443/abci_query?path=%22bank/balances/{addr}%22'
url="${GNO_BALANCE_URL:-$onyx}"
if (($# < 2)); then
  echo "usage: $0 MIN_GNOT ADDRESS..." >&2
  exit 2
fi
min=$1
shift
low=0
for addr in "$@"; do
  # The answer's Data is base64 of a quoted coin list, e.g. "48043500ugnot" or "".
  data=$(curl -fsS "${url//\{addr\}/$addr}" 2>/dev/null | jq -r '.result.response.ResponseBase.Data // empty' 2>/dev/null || true)
  if [[ -z $data ]]; then
    echo "$addr: no balance in the RPC answer" >&2
    exit 3
  fi
  coins=$(base64 -d <<<"$data" | tr -d '"')
  ugnot=$(grep -oE '[0-9]+ugnot' <<<"$coins" | tr -d 'a-z' || true)
  ugnot=${ugnot:-0}
  frac=$(printf '%06d' $((ugnot % 1000000)) | sed 's/0*$//')
  gnot=$((ugnot / 1000000))${frac:+.$frac}
  if ((ugnot < min * 1000000)); then
    echo "$addr $gnot GNOT LOW (minimum $min)"
    low=1
  else
    echo "$addr $gnot GNOT ok"
  fi
done
exit $low
