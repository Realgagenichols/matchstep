# matchstep — Specification

## Purpose

**What:** A Kubernetes controller that releases a group of dependent services as one unit, so that during the rollout new pods only call new pods and old pods only call old pods.

**Why:** Teams with dependent services must deploy them in order, because a rolling update briefly mixes versions that may not understand each other. matchstep removes the ordering. This is a portfolio project: the bar is a correct, explainable controller with a demo that proves the claim with numbers.

## Terms

- **Group:** the services declared in one `ReleaseGroup` resource.
- **Revision:** one immutable version of the *whole group*, identified by a hash of the entry and every member's pod template.
- **Stable / candidate:** the revision currently trusted / the revision being released.
- **Entry member:** the one member where traffic enters the group and is split between revisions.

## Requirements

### Must Have

#### R1: Declare a group
The system SHALL provide a namespaced `ReleaseGroup` resource listing members (name, port, replicas, pod template), exactly one entry member, and rollout settings. Invalid resources SHALL be rejected on admission. A member's port SHALL NOT change while any running revision uses it, because both revisions share one Service.

##### Scenario: Valid group
- WHEN a group with three members and one entry member is applied
- THEN it is accepted and its status reports the computed revision

##### Scenario: Invalid group
- WHEN a group has duplicate member names, an entry naming no member, or steps that are not strictly increasing and ending at 100
- THEN the API server rejects it with a message naming the bad field

##### Scenario: Malformed duration
- WHEN a duration such as `1d` or `-5m` is applied
- THEN it is rejected

##### Scenario: Unreadable pod template
- GIVEN the API server accepted a value the controller cannot decode, such as an oversized probe port
- WHEN the controller runs or restarts
- THEN only that group is blocked, with the reason in its status, and every other group carries on

#### R2: Group revisions
The system SHALL derive one revision from the entry and all member pod templates, and create one Deployment per member per revision, labelled with group, member and revision.

##### Scenario: One member changes
- GIVEN a stable group
- WHEN only one member's image changes
- THEN a single new revision is created containing every member

##### Scenario: Scaling is not a release
- WHEN only a replica count changes
- THEN the revision is unchanged and the existing Deployments are scaled

##### Scenario: Scaling together with a release
- WHEN one edit changes an image and lowers a replica count
- THEN the lower count applies to the new revision, and the old one keeps its pods until it is removed

#### R3: First install
The system SHALL deploy a group with no stable revision directly, sending it all traffic once every member is ready.

##### Scenario: First install
- GIVEN no stable revision
- WHEN a group is applied and all members become ready
- THEN that revision becomes stable without stepping through weights

#### R4: Version-matched routing
While two revisions exist, a group pod's call to another member SHALL reach only pods of the caller's own revision. Applications SHALL NOT need code changes or header propagation.

##### Scenario: Matched calls
- GIVEN stable and candidate revisions both receiving traffic
- WHEN a pod of either revision calls another member
- THEN only a pod of the same revision answers

##### Scenario: Caller outside the group
- WHEN a workload outside the group calls a non-entry member during a rollout
- THEN a stable pod answers, even if the caller has no Istio proxy

##### Scenario: Member missing from the caller's revision
- GIVEN a member that only the other revision has
- WHEN a group pod calls it
- THEN the call gets a 503 rather than an answer from the other revision

#### R5: Hold traffic until the whole candidate is ready
The candidate SHALL receive no entry traffic until every member has its full replica count available and its routing rules are in place.

##### Scenario: One slow member
- GIVEN two of three candidate members are ready
- WHEN requests arrive
- THEN all of them are served by stable

##### Scenario: Pods outside the mesh
- WHEN candidate pods have no Istio proxy
- THEN the rollout does not shift traffic, and status explains why

#### R6: Stepped traffic shift at the entry
The system SHALL shift traffic by changing weights at the entry member only, following the configured steps and pause durations.

##### Scenario: Steps
- GIVEN steps 10, 50, 100
- WHEN the candidate stays healthy
- THEN the entry weight takes exactly those values in order

#### R7: Safe route changes
The system SHALL add routing targets before referencing them, and stop referencing them before removing them, waiting a propagation delay between the two. A new pod's routing rules SHALL exist before the pod does.

##### Scenario: Cleanup order
- WHEN a rollout completes
- THEN no entry traffic is routed to the old revision when its Deployments are deleted, that happens only after a drain period, and its Services outlive its pods, except pods given up as lost (R9)

##### Scenario: Refused change
- WHEN the API server refuses a change to a routing rule or Service that leads to a revision in use
- THEN the rollout holds, no pod that may still get traffic is deleted, the other changes still go through, and status names the refusal

#### R8: Roll back as a unit
The system SHALL return all traffic to stable and remove every candidate Deployment if the candidate misses its ready deadline or loses availability during the shift. It SHALL NOT retry the failed revision until a pod template or rollout setting changes; scaling SHALL NOT trigger a retry.

##### Scenario: Failure mid-shift
- GIVEN the candidate has 50% of traffic
- WHEN any candidate member stays below its desired availability past the tolerance
- THEN entry weight returns to 100% stable before any candidate pod is deleted

##### Scenario: Never ready
- WHEN a candidate member never becomes ready
- THEN the group rolls back and no request was ever served by the candidate

##### Scenario: Scaling up mid-shift
- WHEN a replica count is raised while the candidate has traffic
- THEN the current step holds until the new pods are available, and this is not a failure

##### Scenario: Lost records
- GIVEN a revision's stored snapshot was deleted
- WHEN the candidate fails or the spec is reverted
- THEN all traffic still returns to stable

#### R9: Change during a rollout
If the spec changes mid-rollout, the system SHALL abandon the current candidate before starting the next. At most two revisions SHALL serve traffic at any time. Reverting to the stable spec SHALL act as a manual rollback.

##### Scenario: Superseded candidate
- GIVEN candidate B is at 50%
- WHEN revision C is applied
- THEN traffic returns to stable A, B is removed, and only then C starts

##### Scenario: Lost node
- GIVEN a node died with pods of the outgoing revision on it, so nothing can confirm they stopped
- WHEN those pods are 30 seconds past their shutdown deadline
- THEN they count as removed, and the next release can start
- AND if they are in fact still running, their calls to members are refused rather than answered by another revision

#### R10: Restart safety
All rollout state SHALL live in the cluster, so that a controller restart at any phase resumes the rollout without a traffic jump.

##### Scenario: Restart mid-shift
- GIVEN the candidate is at 50%
- WHEN the controller restarts
- THEN the weight stays 50% and the rollout continues

#### R11: Visible progress
The system SHALL report phase, revisions, weight, per-member readiness and the reason for any rollback in status, and emit an Event on each phase change. Logs SHALL be structured and SHALL NOT include pod templates or environment values.

##### Scenario: Reading status
- WHEN a user runs `kubectl get releasegroup`
- THEN phase, stable revision, candidate revision and weight are shown as columns

#### R12: Proof demo
The project SHALL include a one-command local demo with three services whose v1 and v2 contracts are incompatible. It SHALL run the same upgrade under load as plain rolling updates and through matchstep, and print mismatched and failed request counts for each.

##### Scenario: Comparison
- WHEN the demo runs
- THEN the plain rollout reports more than zero mismatches, and matchstep reports zero mismatches and zero failed requests

### Should Have

#### S1: Sticky customers
A client that has reached the candidate SHOULD keep reaching it for the rest of that rollout, using a cookie set at the entry member. Other clients SHOULD be drawn once per step, so that the weight is a share of clients. A cookie SHALL NOT take a group pod to another revision, and SHALL NOT have any effect after the release that set it, including on a retry.

##### Scenario: No flapping
- GIVEN a client that keeps cookies and has been served by the candidate
- WHEN it sends more requests during the rollout
- THEN the candidate serves all of them, unless a rollback occurs

##### Scenario: Weight means customers
- GIVEN clients that keep cookies and make many requests each
- WHEN the candidate is at 50%
- THEN about half of the clients are on it, not nearly all of them

### Nice to Have

#### N1: Lower surge
The system MAY scale revisions in proportion to traffic instead of running two full sets.

#### N2: Metric gates
The system MAY check Prometheus metrics before advancing a step.

### Later
Candidates for a second version. Nothing here is designed yet.
- Database changes: tie schema migrations to a release, so a new revision starts only once the schema suits both revisions, and old columns go only after the old revision is gone

### Out of Scope (first version)
- Building a proxy or mesh; Istio sidecar mode is required
- Istio ambient mode, Linkerd, multi-cluster
- Database migrations, queues, and any shared state: both revisions use the same data stores
- Affinity through a service that is not in the group
- Adopting existing Deployments; StatefulSets, DaemonSets, autoscalers
- Web UI

## Milestones

- [x] M1: Group lifecycle without traffic control — R1, R2, R3, R10, R11
- [x] M2: Matched routing and safe rollout — R4, R5, R6, R7, R8, R9
- [x] M3: Proof demo and polish — R12, S1

## Architecture

### Components

| Module | Responsibility |
|--------|---------------|
| `api/v1alpha1` | `ReleaseGroup` types and validation rules |
| `internal/revision` | Pure: pod templates → revision hash |
| `internal/rollout` | Pure state machine: observed state + clock → next phase and weight |
| `internal/routing` | Pure: live revisions + weight → Istio VirtualServices |
| `internal/controller` | Observes the cluster, calls the pure packages, applies the result |
| `demo/` | Three small services, load generator, comparison script |

### Data Flow
1. Input: a `ReleaseGroup` is applied or an owned object changes
2. Processing: observe → decide next phase → build desired objects → apply
3. Output: Deployments, one Service per member per revision, VirtualServices, a stored snapshot of each live revision, status and Events

Phases: `Preparing → Shifting → Draining → Removing → Stable`. A failed, replaced or reverted candidate goes `Shifting → RollingBack → Removing`, or straight to `Removing` if it never had traffic, then to `Failed` or `Stable`.

### Key Decisions
See `docs/design/matchstep-design.md`.

## Test Strategy

### Scenario Coverage
- [x] R1, R2, R3, R10 (M1 phases), R11 → unit tests and envtest (real API server, no cluster)
- [x] R5–R9 → table tests on the state machine with a fake clock, plus envtest
- [x] R4, R5, R6, R8 → end-to-end on kind with real Istio; generated YAML alone does not prove routing
- [x] S1 → rule evaluation tests, and end-to-end on kind
- [x] R12 → the demo itself; the plain rollout is the control that proves the detector works

### Acceptance Criteria
- [x] All scenario tests pass
- [x] `go vet` and `golangci-lint` report 0 errors
- [x] All **R** requirements delivered by a completed milestone
- [x] Demo runs from a clean checkout with one command
