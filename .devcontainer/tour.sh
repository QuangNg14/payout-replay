#!/usr/bin/env bash
# Sends signed events to the running receiver and reconciles them with a bank file. Safe to run again.
set -euo pipefail
cd "$(dirname "$0")/.."
. ./.env
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
chmod 755 "$work" # the receiver runs as another user and reads the bank file

deliver() {
  local t signature
  t=$(date +%s)
  signature=$(printf '%s.%s' "$t" "$1" | openssl dgst -sha256 -hmac "$WEBHOOK_SECRETS" -r | cut -d' ' -f1)
  printf '  %s\n' "$1"
  curl -sS -w '  answer: %{http_code}\n\n' -H "Payout-Signature: t=$t,v1=$signature" --data-binary "$1" http://127.0.0.1:8080/events
}
operator() { docker compose run --rm -T --no-deps -v "$work:/work:ro" receiver "$@" 2>/dev/null; }

charge='{"id":"tour-1","payout":"po-tour","kind":"charge","state":"posted","cents":10000}'
echo "1. A \$100 charge arrives:"
deliver "$charge"
echo "2. The sender never saw the answer and sends it again. Nothing is posted twice:"
deliver "$charge"
echo "3. The same ID arrives with another amount. It is refused and kept for a person:"
deliver "${charge/10000/9000}"
echo "4. A \$3 fee arrives:"
deliver '{"id":"tour-2","payout":"po-tour","kind":"fee","state":"posted","cents":-300}'
echo "5. The bank says it paid \$95, not \$97:"
printf 'payout,cents\npo-tour,9500\n' >"$work/bank.csv"
operator bank /work/bank.csv
operator reconcile || [ $? = 1 ] # 1 means that a person should look
echo
echo "6. What was refused, and how it differs:"
operator deadletters
