# matchstep

Release dependent Kubernetes services together, in any order.

When services depend on each other, a normal rolling update briefly lets new pods call old ones and old pods call new ones. The usual fix is to deploy them one at a time, in the right order. matchstep treats the services as one unit instead: new pods call only new pods, old pods call only old pods, and customers move across once the whole new set is ready.

## See it

```sh
make demo
```

This needs Docker, Go, `kind` and `kubectl`, and takes a few minutes the first time. It creates a local cluster and upgrades the same three services twice, side by side and under the same load: once as ordinary rolling updates, once through matchstep. Version 2 cannot talk to version 1. One run on a laptop:

```
                          Requests   Broken by version mismatch   Failed otherwise   Time
   Plain rolling update       2244                          226                  0    13s
              matchstep       3886                            0                  0    29s
```

Both sides have the same mesh, readiness probes and graceful shutdown. The command fails unless the plain update breaks requests and matchstep breaks none. matchstep is slower because it starts the whole new set first and then moves customers in steps.

The end-to-end tests go further. Two releases served about 48,000 requests with none failed and none answered by a mix of versions, although the controller was killed halfway through one and the other was replaced midway. With one service's routing rules removed, the same load does report mixed answers.

## How it works

You declare the services in one `ReleaseGroup`:

```yaml
apiVersion: release.matchstep.dev/v1alpha1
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

matchstep hashes all the pod templates into one **revision**. Change any of them and it:

1. starts a complete new set beside the old one, with rules that send each pod's calls to its own revision;
2. waits until every member of the new set is available;
3. moves customer traffic over at the entry only, step by step (10%, 50%, 100% by default);
4. lets the old set finish its requests, then removes it.

If the new set never becomes ready, or loses pods while it is serving, all traffic goes back to the old set and the new one is removed as a unit. Your services need no code changes: Istio matches on the caller's pod labels, not on headers.

While customers are moving, matchstep sets a session cookie at the entry. Someone who has reached the new version stays on it, unless it is rolled back. Everyone else is drawn once per step, so 10% means 10% of customers and not 10% of clicks. Clients that ignore cookies are drawn on every request.

| Phase | Meaning |
|---|---|
| `Preparing` | The new set is starting and gets no traffic |
| `Shifting` | Customer traffic is moving over in steps |
| `Draining` | The new set is stable; the old one is finishing its requests |
| `RollingBack` | All traffic is back on the old set; the new one is finishing its requests |
| `Removing` | The set on its way out is shutting down |
| `Stable` | Only the wanted revision is running |
| `Failed` | The new set was removed; it is not retried until a pod template or rollout setting changes |

## Try your own

The script uses its own kubeconfig, so it cannot touch your other clusters.

```sh
hack/dev-cluster.sh up      # kind, Istio and matchstep
export KUBECONFIG=$PWD/bin/kubeconfig
kubectl apply -f config/samples/release_v1alpha1_releasegroup.yaml
kubectl get releasegroup shop --watch
hack/dev-cluster.sh down
```

## Develop

```sh
make test   # unit tests, plus controller tests against a real API server
make lint
make test-e2e   # releases under load on the cluster from hack/dev-cluster.sh, about 90 seconds
```

Decisions live in pure packages (`internal/revision`, `internal/rollout`); `internal/controller` observes the cluster and applies them. See [SPEC.md](SPEC.md) and the [design notes](docs/design/matchstep-design.md).

## Limits

- Istio in sidecar mode is required. matchstep asks for the sidecar itself and refuses to send traffic to pods without one.
- Matching ends at a service outside the group: if it calls back in, it gets the stable revision.
- If a new version breaks after it gets traffic, its share of requests can fail until matchstep rolls back (10 seconds by default).
- If a node dies without warning, requests to its pods fail until Kubernetes notices, about 45 seconds later. matchstep adds nothing to that, but cannot shorten it. If the new set lost pods, matchstep then rolls back, even if the old set lost more. If the last step ended before Kubernetes noticed, the release completes instead. The old set refills once Kubernetes evicts the lost pods, by default 5 minutes later. The next release can start 30 seconds after the lost pods' own shutdown time.
- Draining a node avoids those failures, but can still cause a rollback if moved pods take longer than the failure tolerance to be ready. Drain between releases if you can.
- If matchstep itself crashes, nothing rolls back until its replacement takes over, which can take 15 to 20 seconds. Traffic keeps flowing as it was. A planned restart hands over in under a second.
- Callers outside the mesh can keep connections open to old pods after the switch, and matchstep cannot close those. Give your containers a short `preStop` delay, as in the [sample](config/samples/release_v1alpha1_releasegroup.yaml).
- Each step adjusts for the customers already moved. Clients that ignore cookies do not have that history, so they simply see the current weight on every request.
- During a release, answers from the entry carry a `Set-Cookie` header, so a shared cache in front of it may not store them.
- A release temporarily runs two full sets of pods. Lowering a replica count in the same edit affects only the new set. If that release fails, the old set keeps its count until the spec asks for it again or a release succeeds.
- If a Deployment of the old set is deleted by hand after a failed release that lowered its count, it can come back with fewer pods than it had.
- Raising a replica count during a release pauses it until the new pods are up, however long that takes.
- Changes made by hand to a Deployment that matchstep created are not detected or undone. Change the `ReleaseGroup` instead.
- The API is not released yet. There is no upgrade path between milestones; delete and recreate your groups.
- Both versions share the same databases and queues. matchstep does not help with schema migrations.
- A member's port cannot change while its pods are running. To move ports, add a member with a new name.
- Resource quantities may use exponents of at most two digits, such as `1e3`.
- matchstep creates the Deployments itself; it does not adopt existing ones.

## Alternatives

- [OpenKruise Rollouts](https://openkruise.io/rollouts/introduction) supports end-to-end canaries across services and is the closest existing tool.
- [Argo Rollouts](https://argoproj.github.io/rollouts/) and [Flagger](https://flagger.app/) do progressive delivery one service at a time.

## License

Apache 2.0. See [LICENSE](LICENSE).
