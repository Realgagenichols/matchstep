<p align="center">
  <img src="assets/header.svg" alt="matchstep: customers are split between two complete sets of services. New pods call only new pods, old pods call only old pods." width="860">
</p>

<p align="center">
  <a href="https://github.com/Realgagenichols/matchstep/actions/workflows/test.yml"><img alt="Tests" src="https://github.com/Realgagenichols/matchstep/actions/workflows/test.yml/badge.svg?branch=main"></a>
  <a href="https://github.com/Realgagenichols/matchstep/actions/workflows/lint.yml"><img alt="Lint" src="https://github.com/Realgagenichols/matchstep/actions/workflows/lint.yml/badge.svg?branch=main"></a>
  <a href="go.mod"><img alt="Go 1.26+" src="https://img.shields.io/badge/go-1.26%2B-00ADD8?logo=go&logoColor=white"></a>
  <a href="#install"><img alt="Kubernetes controller" src="https://img.shields.io/badge/kubernetes-controller-326CE5?logo=kubernetes&logoColor=white"></a>
  <a href="#install"><img alt="Istio sidecar mode" src="https://img.shields.io/badge/istio-sidecar%20mode-466BB0?logo=istio&logoColor=white"></a>
  <a href="LICENSE"><img alt="Apache 2.0 license" src="https://img.shields.io/badge/license-Apache%202.0-8957E5"></a>
</p>

<p align="center">
  <b>matchstep</b> is a Kubernetes controller that releases services which depend on each other
  as one unit. During the rollout, <i>new pods call only new pods and old pods call only old pods</i>,
  so there is no deploy order to work out.
</p>

<p align="center">
  <a href="#see-the-difference"><b>Demo</b></a> ·
  <a href="#how-it-works"><b>How it works</b></a> ·
  <a href="#install"><b>Install</b></a> ·
  <a href="#rollout-settings"><b>Settings</b></a> ·
  <a href="#how-it-was-tested"><b>Tests</b></a> ·
  <a href="#limitations"><b>Limitations</b></a> ·
  <a href="docs/design/matchstep-design.md"><b>Design notes</b></a>
</p>

---

You change the API, the website that calls it, and the service that calls the website. For a few seconds of every rolling update, both versions of each are running and **any pod can call any other**. A new website asks an old API for a field it does not have yet, and a customer gets an error.

The usual fix is to deploy in dependency order and keep every change backward compatible. matchstep starts the whole new set first, keeps the two sets apart, and then moves customers across. Your services need no code changes.

## See the difference

The same three services are upgraded twice, side by side and under the same load. Version 2 cannot talk to version 1. This is **a real run**, played at 2.5 times its speed:

<p align="center">
  <img src="assets/demo.gif" alt="A terminal running the comparison. The plain rolling update breaks requests while old and new pods overlap. matchstep moves customers over in steps and breaks none." width="860">
</p>

Run it yourself. It creates a local cluster, so the first run takes a few minutes:

```sh
make demo      # needs Docker, Go, kind and kubectl
```

Both sides get the same mesh, readiness probes and graceful shutdown, so the only thing that breaks requests is versions meeting. The command **fails** unless the plain update breaks requests and matchstep breaks none. matchstep takes longer because it starts the whole new set before moving anyone.

<details>
<summary>Prefer text? The result of that run.</summary>

```
                          Requests   Broken by version mismatch   Failed otherwise   Time
   Plain rolling update       2141                          260                  0    12s
              matchstep       5394                            0                  0    30s
```
</details>

## How it works

Declare the services in one `ReleaseGroup`. Each template is an ordinary pod template:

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
      template: { ... }
    - name: orders
      port: 8080
      template: { ... }
```

All the templates together are hashed into one **revision**. Change any of them and a release starts:

1. **Start.** A complete new set starts beside the old one, with no traffic. Routing rules send each pod's calls to its own revision.
2. **Wait.** Nothing moves until every member of the new set is available and the rules are in place.
3. **Shift.** Customers move over at the entry only, step by step. Everything behind it follows, because each caller stays in its own set.
4. **Drain.** The old set finishes its requests and is removed.

If the new set never becomes ready, or loses pods while it is serving, all traffic goes back and the new set is removed **as a unit**. Changing the spec back does the same.

```mermaid
stateDiagram-v2
    direction LR
    [*] --> Preparing: spec changed
    Preparing --> Shifting: new set ready
    Shifting --> Draining: 100% reached
    Draining --> Removing: requests finished
    Removing --> Stable
    Preparing --> Removing: never ready
    Shifting --> RollingBack: lost pods, or spec changed
    RollingBack --> Removing: requests finished
    Removing --> Failed: the new set failed
```

A failed set is not retried until a template or rollout setting changes.

`kubectl get releasegroup` shows the phase, the revisions and the weight. The full story is in the events:

```console
$ kubectl get events --field-selector involvedObject.name=shop \
    -o custom-columns=REASON:.reason,MESSAGE:.message
REASON           MESSAGE
NewRevision      waiting for every member of revision 0b84678012
CandidateReady   every member of revision 0b84678012 is ready
WeightChanged    sending 10% of entry traffic to revision 0b84678012
WeightChanged    sending 50% of entry traffic to revision 0b84678012
WeightChanged    sending 100% of entry traffic to revision 0b84678012
Promoted         revision 0b84678012 is stable; revision 1893165706 is finishing its requests
Complete         revision 0b84678012 is the only one running
```

### Details that matter

| Detail | Why |
|---|---|
| **No headers to forward** | Istio matches on the caller's pod labels, so your code does not need to pass anything along. |
| **10% means 10% of customers** | A session cookie at the entry keeps each customer on one version. Drawing on every request would move almost everyone who makes a few of them at the first step. |
| **Nothing counts until it is live** | Every wait checks the rules in the cluster, not the ones that were asked for. A refused change cannot pass for a finished one. |
| **Restarts are safe** | All state lives in the cluster, so a new controller continues where the last one stopped. |
| **Leftover pods are refused** | If a node is cut off with old pods still running, their calls to the group get an error, not an answer from the wrong version. |

## Install

You need a cluster with [Istio](https://istio.io) in sidecar mode.

**To try it locally**, one script sets up everything. It has its own kubeconfig, so it cannot touch your other clusters:

```sh
hack/dev-cluster.sh up      # kind, Istio and matchstep
export KUBECONFIG=$PWD/bin/kubeconfig
kubectl apply -f config/samples/release_v1alpha1_releasegroup.yaml
kubectl get releasegroup shop --watch
hack/dev-cluster.sh down
```

**On your own cluster**, build the image and push it to a registry the cluster can read. There is no published image yet. These use your current `kubectl` context:

```sh
make docker-build docker-push deploy IMG=<registry>/matchstep:dev
```

`docker-build` builds for your machine's own processor type, which must match the cluster's.

## Rollout settings

All optional, under `spec.rollout`:

| Setting | Default | What it does |
|---|---|---|
| `steps` | 10% for 30s, 50% for 30s, 100% | Share of customers on the new set, and how long to stay there |
| `readyDeadline` | `5m` | How long the new set has to become ready before it is given up |
| `unhealthyTolerance` | `10s` | How long a serving set may be short of pods before rolling back |
| `drainPeriod` | `30s` | How long the old set keeps running to finish its requests |
| `propagationDelay` | `5s` | How long to let new rules reach every proxy before relying on them |

If customers arrive through an Istio gateway, name it under `spec.ingress` with `gateways` and `hosts`.

## How it was tested

| Test | Result |
|---|---|
| Two releases under load, with the controller killed midway through one and the other replaced midway | About 48,000 requests: 0 failed, 0 mixed |
| A new version that breaks after it gets traffic | Its share fails until matchstep rolls back, then 0 |
| The same load with one service's routing rules removed | Mixed answers are reported, so the zeros above mean something |
| Rehearsal on four nodes: three services deployed one at a time in dependency order, then through matchstep | 1,222 broken requests in order, 0 with matchstep |
| The same rehearsal, draining a node mid-release | 0 failed |
| The same rehearsal, killing a node mid-release | 39 failed in each of two runs, until Kubernetes noticed; 0 mixed |

The first three run with `make test-e2e`. The rehearsal was done by hand. All of it ran on local clusters: matchstep **has not run in production**.

## Limitations

- **Istio in sidecar mode is required.** matchstep asks for the sidecar itself and refuses to send traffic to pods without one.
- **Databases are not versioned.** Both versions share the same databases and queues, so schema changes must suit both. This may come in a second version.
- **A release needs double the capacity** while both sets are running.
- **It does not adopt existing Deployments.** matchstep creates and owns its own.
- **Matching ends at a service outside the group.** If it calls back in, it gets the stable revision.
- **A version that breaks after it gets traffic still costs some requests**: its share can fail until matchstep rolls back, 10 seconds by default.
- **The API may still change**, with no upgrade path yet. Delete and recreate your groups.

<details>
<summary>Finer points: node failures, long-lived connections, and editing a group</summary>

**When something breaks**

- If a node dies without warning, requests to its pods fail until Kubernetes notices, about 45 seconds later. matchstep adds nothing to that, but cannot shorten it. If the new set lost pods, matchstep then rolls back, even if the old set lost more. If the last step ended before Kubernetes noticed, the release completes instead. The old set refills once Kubernetes evicts the lost pods, by default 5 minutes later. The next release can start 30 seconds after the lost pods' own shutdown time.
- Draining a node avoids those failures, but can still cause a rollback if moved pods take longer than the failure tolerance to be ready. Drain between releases if you can.
- If matchstep itself crashes, nothing rolls back until its replacement takes over, which can take 15 to 20 seconds. Traffic keeps flowing as it was. A planned restart hands over in under a second.

**Traffic**

- Callers outside the mesh can keep connections open to old pods after the switch, and matchstep cannot close those. Give your containers a short `preStop` delay, as in the [sample](config/samples/release_v1alpha1_releasegroup.yaml).
- Each step adjusts for the customers already moved. Clients that ignore cookies do not have that history, so they simply see the current weight on every request.
- During a release, answers from the entry carry a `Set-Cookie` header, so a shared cache in front of it may not store them.

**Editing a group**

- Raising a replica count during a release pauses it until the new pods are up, however long that takes.
- Lowering a replica count in the same edit as a release affects only the new set. If that release fails, the old set keeps its count until the spec asks for it again or a release succeeds.
- If a Deployment of the old set is deleted by hand after a failed release that lowered its count, it can come back with fewer pods than it had.
- Changes made by hand to a Deployment that matchstep created are not detected or undone. Change the `ReleaseGroup` instead.
- A member's port cannot change while its pods are running. To move ports, add a member with a new name.
- Resource quantities may use exponents of at most two digits, such as `1e3`.

</details>

## Alternatives

| Tool | What it does |
|---|---|
| [OpenKruise Rollouts](https://openkruise.io/rollouts/introduction) | Supports end-to-end canaries across services. The closest existing tool. |
| [Argo Rollouts](https://argoproj.github.io/rollouts/) and [Flagger](https://flagger.app/) | Progressive delivery, one service at a time. |

## Development

```sh
make test       # unit tests, plus controller tests against a real API server
make lint
make test-e2e   # releases under load on the local cluster, about 90 seconds
```

Decisions live in pure packages with no cluster calls (`internal/revision`, `internal/rollout`, `internal/routing`). `internal/controller` observes the cluster and applies them. [SPEC.md](SPEC.md) lists every requirement with its scenarios, and the [design notes](docs/design/matchstep-design.md) explain why it works this way.

## License

[Apache 2.0](LICENSE)
