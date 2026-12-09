#!/bin/bash
# Local Kubernetes for forge-controller: a kind cluster with the `grey-mother` namespace and the
# controller's RBAC (deploy/rbac.yaml). Same script locally and in CI.
#
#   ./scripts/kind.sh up     # create the cluster (no-op if it exists), namespace and RBAC
#   ./scripts/kind.sh down   # delete the cluster
#
# The cluster's kubeconfig is written to local/kind.kubeconfig, not ~/.kube/config, so creating
# it never switches your kubectl context. `./loadEnv.sh local` points KUBECONFIG at that file,
# so the service always talks to kind. For kubectl: `export KUBECONFIG=$PWD/local/kind.kubeconfig`.
#
# Overrides: KIND_CLUSTER_NAME (default forge), KIND_NODE_IMAGE (default: kind's own),
# KIND_KUBECONFIG (default local/kind.kubeconfig), K8S_NAMESPACE (default grey-mother).
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
CLUSTER="${KIND_CLUSTER_NAME:-forge}"
KUBECONFIG_PATH="${KIND_KUBECONFIG:-$ROOT_DIR/local/kind.kubeconfig}"
NAMESPACE="${K8S_NAMESPACE:-grey-mother}"

require() {
  for cmd in "$@"; do
    if ! command -v "$cmd" >/dev/null 2>&1; then
      echo "❌ '$cmd' not found. Install it first (macOS: brew install colima docker kind kubectl)." >&2
      exit 1
    fi
  done
  if ! docker info >/dev/null 2>&1; then
    echo "❌ Docker is not running (macOS with Colima: colima start)." >&2
    exit 1
  fi
}

up() {
  require docker kind kubectl

  if kind get clusters 2>/dev/null | grep -qx "$CLUSTER"; then
    echo "ℹ️  kind cluster '$CLUSTER' already exists"
    kind export kubeconfig --name "$CLUSTER" --kubeconfig "$KUBECONFIG_PATH" >/dev/null
  else
    echo "🔧 Creating kind cluster '$CLUSTER'..."
    kind create cluster --name "$CLUSTER" --kubeconfig "$KUBECONFIG_PATH" --wait 120s \
      ${KIND_NODE_IMAGE:+--image "$KIND_NODE_IMAGE"}
  fi

  export KUBECONFIG="$KUBECONFIG_PATH"
  kubectl create namespace "$NAMESPACE" --dry-run=client -o yaml | kubectl apply -f -
  sed "s/namespace: grey-mother$/namespace: $NAMESPACE/" "$ROOT_DIR/deploy/rbac.yaml" | kubectl apply -f -

  echo
  echo "✅ kind cluster '$CLUSTER' is ready; namespace '$NAMESPACE'"
  echo "   kubeconfig: $KUBECONFIG_PATH"
  echo "   kubectl:    export KUBECONFIG=\"$KUBECONFIG_PATH\""
}

down() {
  require docker kind
  kind delete cluster --name "$CLUSTER" --kubeconfig "$KUBECONFIG_PATH"
  rm -f "$KUBECONFIG_PATH"
}

case "${1:-up}" in
  up) up ;;
  down) down ;;
  *)
    echo "Usage: $0 [up|down]" >&2
    exit 1
    ;;
esac
