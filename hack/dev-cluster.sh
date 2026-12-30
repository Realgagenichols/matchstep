#!/usr/bin/env bash
# Creates a local kind cluster running Istio and matchstep. Uses its own kubeconfig (bin/kubeconfig),
# so it can never touch the cluster your kubectl currently points at.
#   hack/dev-cluster.sh up|down
set -euo pipefail
cd "$(dirname "$0")/.."
cluster=matchstep-dev
istio=1.32.2
export KUBECONFIG="$PWD/bin/kubeconfig"

# Downloads the pinned istioctl once and checks it against the published checksum.
fetch_istioctl() {
  [ -x "bin/istioctl-$istio" ] && return
  local os arch file url
  os=$(uname -s); [ "$os" = Darwin ] && os=osx || os=linux
  arch=$(uname -m); [ "$arch" = x86_64 ] && arch=amd64; [ "$arch" = aarch64 ] && arch=arm64
  file="istioctl-$istio-$os-$arch.tar.gz"
  url="https://github.com/istio/istio/releases/download/$istio/$file"
  curl -sfL "$url" -o "bin/$file"
  [ "$(shasum -a 256 "bin/$file" | cut -d' ' -f1)" = "$(curl -sfL "$url.sha256" | cut -d' ' -f1)" ] ||
    { echo "checksum mismatch for $file" >&2; exit 1; }
  tar xzf "bin/$file" -C bin istioctl
  mv bin/istioctl "bin/istioctl-$istio"
}

# Loads an image. Not `kind load docker-image`: it fails on images pulled from multi-platform manifests.
load() { docker save "$1" | docker exec -i "$cluster-control-plane" ctr --namespace=k8s.io images import - >/dev/null; }

case "${1:-}" in
up)
  mkdir -p bin
  if kind get clusters 2>/dev/null | grep -qx "$cluster"; then
    kind export kubeconfig --name "$cluster"
    make docker-build demo-build kustomize
  else
    { fetch_istioctl && make docker-build demo-build kustomize; } &
    build=$!
    kind create cluster --name "$cluster" --wait 90s
    wait "$build"
  fi
  # Each Istio proxy watches files, and the default of 128 watchers runs out at a few dozen pods.
  # This changes the Docker VM until it restarts, not your computer.
  docker exec "$cluster-control-plane" sysctl -qw fs.inotify.max_user_instances=2048
  fetch_istioctl
  load matchstep:dev & load matchstep-demo:dev &
  # Small requests, because this shares a laptop with everything else.
  "bin/istioctl-$istio" install -y --set profile=default \
    --set values.pilot.resources.requests.cpu=50m --set values.pilot.resources.requests.memory=256Mi \
    --set values.global.proxy.resources.requests.cpu=10m --set values.global.proxy.resources.requests.memory=40Mi \
    --set values.gateways.istio-ingressgateway.type=ClusterIP
  wait
  # Server-side, because the CRD is too large for kubectl's client-side annotation.
  bin/kustomize build config/default | kubectl apply --server-side -f -
  kubectl -n matchstep-system rollout restart deployment/matchstep-controller-manager
  kubectl -n matchstep-system rollout status deployment/matchstep-controller-manager --timeout=90s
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
