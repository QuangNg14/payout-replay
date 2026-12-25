#!/usr/bin/env bash
# Runs the compose stack and checks signed delivery, refusals, the operator commands, a killed
# database, metrics in Prometheus and a clean stop. Build the image first: docker compose build
set -euo pipefail
cd "$(dirname "$0")/.."
# A project of its own, so cleaning up never touches a stack you started.
export COMPOSE_PROJECT_NAME=payout-replay-smoke POSTGRES_PASSWORD=smoke-test-only
export WEBHOOK_SECRETS=smoke-secret-0123456789-0123456789
export EVENTS_PORT=${EVENTS_PORT:-8080} PROMETHEUS_PORT=${PROMETHEUS_PORT:-9090}
work=$(mktemp -d)
trap 'rm -rf "$work"; docker compose down -v --timeout 5 >/dev/null 2>&1' EXIT

fail() {
  echo "FAIL: $*" >&2
  docker compose logs --tail 15 receiver postgres >&2
  exit 1
}
# deliver BODY [SECRET] prints the status code and leaves the reply in $work/reply.
deliver() {
  local t signature
  t=$(date +%s)
  signature=$(printf '%s.%s' "$t" "$1" | openssl dgst -sha256 -hmac "${2:-$WEBHOOK_SECRETS}" -r | cut -d' ' -f1)
  curl -sS -m 15 -o "$work/reply" -w '%{http_code}' -H "Payout-Signature: t=$t,v1=$signature" \
    --data-binary "$1" "http://127.0.0.1:$EVENTS_PORT/events" 2>/dev/null || true
}
accepted() { [ "$(deliver "$1")" = 200 ]; }
operator() { docker compose run --rm -T --no-deps -v "$work:/work:ro" receiver "$@"; }
# eventually SECONDS COMMAND... retries until the command succeeds.
eventually() {
  local deadline=$((SECONDS + $1))
  shift
  until "$@"; do
    [ $SECONDS -lt $deadline ] || return 1
    sleep 0.5
  done
}

docker compose up -d --quiet-pull --no-build
charge='{"id":"evt-1","payout":"po-1","kind":"charge","state":"posted","cents":10000}'
eventually 60 accepted "$charge" || fail "no event was accepted: $(cat "$work/reply")"
accepted "$charge" && grep -q duplicate "$work/reply" || fail "a repeat was not a duplicate: $(cat "$work/reply")"
[ "$(deliver "${charge/10000/9000}")" = 409 ] || fail "changed content was accepted: $(cat "$work/reply")"
[ "$(deliver "$charge" some-other-secret)" = 401 ] || fail "a wrong signature was accepted"
echo "one event posted once; changed content and a wrong signature refused"

docker compose kill postgres 2>/dev/null
fee='{"id":"evt-2","payout":"po-1","kind":"fee","state":"posted","cents":-300}'
[ "$(deliver "$fee")" = 503 ] || fail "expected 503 without a database: $(cat "$work/reply")"
docker compose start postgres 2>/dev/null
eventually 60 accepted "$fee" || fail "no event was accepted after the database came back: $(cat "$work/reply")"
echo "503 while the database is down, accepted once it is back"

chmod 755 "$work"
printf 'payout,cents\npo-1,9700\n' >"$work/bank.csv"
operator bank /work/bank.csv 2>/dev/null
operator reconcile 2>/dev/null || fail "the ledger and the bank differ"
operator deadletters 2>/dev/null | grep -q 'cents is 9000, the ledger has 10000' || fail "no dead letter for the changed event"

prometheus_has() {
  curl -fsS -G "http://127.0.0.1:$PROMETHEUS_PORT/api/v1/query" --data-urlencode "query=$1" 2>/dev/null | grep -q "\"$2\"\]"
}
eventually 60 prometheus_has 'payout_dead_letters_open' 1 || fail "Prometheus does not see the dead letter"
prometheus_has 'payout_deliveries_total{outcome="conflict"}' 1 || fail "Prometheus does not see the refused delivery"
echo "Prometheus sees the receiver and its open dead letter"

container=$(docker compose ps -q receiver)
user=$(docker inspect -f '{{.Config.User}}' "$container")
case "$user" in "" | 0 | 0:* | root*) fail "the receiver runs as '$user'" ;; esac
docker compose stop receiver 2>/dev/null
code=$(docker inspect -f '{{.State.ExitCode}}' "$container")
[ "$code" = 0 ] || fail "the receiver exited with $code after SIGTERM"
echo "the receiver runs as user $user and exits cleanly on SIGTERM"
