#!/usr/bin/env bash
# Installs the chart into a throwaway kind cluster, sends traces and checks that every node answers for
# all of them, also after the cluster has grown. Needs kubectl, helm, kind, and:
#   kind create cluster --name stratum-e2e
#   docker build -t stratum-otel:e2e .
set -euo pipefail

cluster=${KIND_CLUSTER:-stratum-e2e}
context=kind-$cluster
cd "$(dirname "$0")/.."

k() { kubectl --context "$context" "$@"; }

on_exit() {
  code=$?
  if [ "$code" -ne 0 ]; then
    echo "=== FAILED, state of the cluster:"
    k get pods,pvc -o wide || true
    k describe pods | tail -n 30 || true
    k logs -l app.kubernetes.io/name=stratum-otel --prefix --tail=20 || true
  fi
  exit "$code"
}
trap on_exit EXIT

install() {
  helm upgrade --install stratum-otel charts/stratum-otel --kube-context "$context" \
    --set image.repository=stratum-otel --set image.tag=e2e --set auth.existingSecret=stratum-token \
    --set 'extraArgs={--probabilistic-rate=1}' --set persistence.size=1Gi --set replicaCount="$1" >/dev/null
  k rollout status statefulset/stratum-otel --timeout=120s
}

# get POD PATH: asks one node, with the token
get() {
  k exec "$1" -- sh -c "wget -qO- --header \"Authorization: Bearer \$STRATUM_AUTH_TOKEN\" 'http://127.0.0.1:8080$2'"
}

count() { grep -o "$1" | wc -l | tr -d ' '; }

# eventually WHAT WANT COMMAND...: repeats the command until it prints WANT
eventually() {
  what=$1 want=$2 got=
  shift 2
  for _ in $(seq 30); do
    got=$("$@" || true)
    [ "$got" = "$want" ] && { echo "$what: $got"; return; }
    sleep 1
  done
  echo "$what: want $want, got $got" >&2
  return 1
}

healthy_nodes() { get "$1" /api/v1/cluster/status | grep -o '"healthy_count":[0-9]*' | cut -d: -f2; }
traces() { get "$1" "/api/v1/traces?limit=10000$2" | count '"trace_id":'; }

send() {
  k exec stratum-otel-0 -- loadgen --otlp-grpc=stratum-otel:4317 --rate=20 --duration=5s 2>&1 | tee /dev/stderr |
    sed -n 's/.*sent \([0-9]*\) traces.*/\1/p'
}

# arrived LEAST: waits for that many traces, or one more, which loadgen does not count if its time ran out
# during the request. Sets total to what is there.
arrived() {
  for _ in $(seq 30); do
    total=$(traces stratum-otel-0 "" || echo 0)
    if [ "$total" -eq "$1" ] || [ "$total" -eq $(($1 + 1)) ]; then return; fi
    sleep 1
  done
  echo "traces: want $1, got $total" >&2
  return 1
}

echo "=== install two nodes"
kind load docker-image stratum-otel:e2e --name "$cluster"
k create secret generic stratum-token --from-literal=token="e2e-$RANDOM$RANDOM$RANDOM"
install 2
for i in 0 1; do eventually "nodes healthy, says $i" 2 healthy_nodes "stratum-otel-$i"; done

echo "=== the token is required"
if k exec stratum-otel-0 -- wget -qO- http://stratum-otel:8080/api/v1/traces 2>/dev/null; then
  echo "the API answered without a token" >&2
  exit 1
fi

echo "=== traces sent to the Service"
sent=$(send)
[ "$sent" -gt 0 ]
arrived "$sent"
for i in 0 1; do eventually "traces, says $i" "$total" traces "stratum-otel-$i" ""; done
for i in 0 1; do
  own=$(traces "stratum-otel-$i" "&local_only=true")
  echo "of these on $i itself: $own"
  if [ "$own" -eq 0 ] || [ "$own" -ge "$total" ]; then
    echo "the traces are not spread over the nodes" >&2
    exit 1
  fi
done

echo "=== grow to three, which replaces the first two: nothing is lost"
install 3
for i in 0 1 2; do
  eventually "nodes healthy, says $i" 3 healthy_nodes "stratum-otel-$i"
  eventually "traces, says $i" "$total" traces "stratum-otel-$i" ""
done
more=$(send)
arrived $((total + more))
eventually "traces after sending more, says 2" "$total" traces stratum-otel-2 ""
[ "$(traces stratum-otel-2 "&local_only=true")" -gt 0 ] || { echo "the new node got no traces" >&2; exit 1; }
echo "=== passed"
