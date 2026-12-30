# podmap

Release dependent Kubernetes services together, in any order.

When services depend on each other, a normal rolling update briefly lets new pods call old ones and old pods call new ones. The usual fix is to deploy them one at a time, in the right order. podmap treats the services as one unit instead: new pods call only new pods, old pods call only old pods, and customers move across once the whole new set is ready.

> **Status: milestone 1 of 3.** Grouped releases, readiness, draining and failure handling work. Version-matched routing does **not** exist yet, so during a release traffic still mixes versions. It arrives in milestone 2, using Istio.

## How it works

You declare the services in one `ReleaseGroup`:

```yaml
apiVersion: release.podmap.dev/v1alpha1
kind: ReleaseGroup
metadata:
  name: shop
spec:
  entry: web            # where customer traffic comes in
  members:
    - name: web
      port: 8080
      template: { ... } # an ordinary pod template
    - name: orders
      port: 8080
      template: { ... }
```

podmap hashes all the pod templates into one **revision**. Change any of them and it starts a complete new set beside the old one, waits for all of it to be available, promotes it, then removes the old set after a drain period. If the new set misses its deadline it is removed and the old set stays.

| Phase | Meaning |
|---|---|
| `Preparing` | The new set is starting |
| `Draining` | The new set is stable; the old one is kept briefly |
| `Stable` | Only the wanted revision is running |
| `Failed` | The new set was removed; it is not retried until a pod template or rollout setting changes |

## Try it

Needs Docker, Go, `kind` and `kubectl`. The script uses its own kubeconfig, so it cannot touch your other clusters.

```sh
hack/dev-cluster.sh up
export KUBECONFIG=$PWD/bin/kubeconfig
kubectl apply -f config/samples/release_v1alpha1_releasegroup.yaml
kubectl get releasegroup shop --watch
hack/dev-cluster.sh down
```

## Develop

```sh
make test   # unit tests, plus controller tests against a real API server
make lint
```

Decisions live in pure packages (`internal/revision`, `internal/rollout`); `internal/controller` observes the cluster and applies them. See [SPEC.md](SPEC.md) and the [design notes](docs/design/podmap-design.md).

## Limits

- A release temporarily runs two full sets of pods.
- Both versions share the same databases and queues. podmap does not help with schema migrations.
- A member's port cannot change while its pods are running. To move ports, add a member with a new name.
- Resource quantities may use exponents of at most two digits, such as `1e3`.
- podmap creates the Deployments itself; it does not adopt existing ones.

## Alternatives

- [OpenKruise Rollouts](https://openkruise.io/rollouts/introduction) supports end-to-end canaries across services and is the closest existing tool.
- [Argo Rollouts](https://argoproj.github.io/rollouts/) and [Flagger](https://flagger.app/) do progressive delivery one service at a time.
