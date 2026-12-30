#!/usr/bin/env bash
# Creates a local kind cluster running podmap. Uses its own kubeconfig (bin/kubeconfig),
# so it can never touch the cluster your kubectl currently points at.
#   hack/dev-cluster.sh up|down
set -euo pipefail
cd "$(dirname "$0")/.."
cluster=podmap-dev
export KUBECONFIG="$PWD/bin/kubeconfig"

case "${1:-}" in
up)
  mkdir -p bin
  if kind get clusters 2>/dev/null | grep -qx "$cluster"; then
    kind export kubeconfig --name "$cluster"
    make docker-build kustomize
  else
    make docker-build kustomize &
    build=$!
    kind create cluster --name "$cluster" --wait 90s
    wait "$build"
  fi
  # Not `kind load docker-image`: it fails on images pulled from multi-platform manifests.
  docker save podmap:dev | docker exec -i "$cluster-control-plane" ctr --namespace=k8s.io images import -
  # Server-side, because the CRD is too large for kubectl's client-side annotation.
  bin/kustomize build config/default | kubectl apply --server-side -f -
  kubectl -n podmap-system rollout restart deployment/podmap-controller-manager
  kubectl -n podmap-system rollout status deployment/podmap-controller-manager --timeout=90s
  echo "Ready. Run: export KUBECONFIG=$KUBECONFIG"
  ;;
down)
  kind delete cluster --name "$cluster"
  ;;
*)
  echo "usage: $0 up|down" >&2
  exit 2
  ;;
esac
