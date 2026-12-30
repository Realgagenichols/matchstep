# matchstep — Design Rationale

## Prior art
- **Istio** can match on caller labels, but rules are hand-written per service and nothing coordinates the rollout.
- **OpenKruise Rollouts** has end-to-end canary across services. It is the closest alternative.
- **Argo Rollouts** handles one service at a time; grouped promotion is an open request (argo-rollouts #2088).
- **Google Service Weaver** (archived) had atomic rollouts, but only for apps written in its framework.

matchstep's angle: no app changes, one resource, and a measured demonstration.

## Decisions

**Build on Istio; do not write a proxy.** Routing is solved. Coordination is the gap.

**Match on the caller's revision label (`sourceLabels`), not a request header.** Headers need every app to forward them. The cost is that affinity breaks through a service outside the group. For `sourceLabels` to apply where a VirtualService lists gateways, `mesh` must be among them.

**One Service per member per revision, not Istio subsets.** The usual approach puts all versions behind one Service and splits them with DestinationRule subsets. Callers without a proxy ignore subsets and would reach unready candidates. Here the main Service selects only the stable revision, so that caller gets stable too, and there is one kind of Istio object instead of two. The cost is more Services.

**Every live revision is stored in a ControllerRevision.** Rollback depends on the old revision, but the spec only describes the new one. The snapshot lets matchstep rebuild and route to a revision the spec no longer mentions. It also outranks the spec for running pods, for example on ports. If a snapshot is lost, it is rebuilt from the revision's Deployments, which carry the port and entry as annotations.

**Holds check the cluster, not the plan.** Every wait counts time only while the live VirtualServices and Services match what status calls for, so a refused change cannot pass for a finished one. Only objects that lead to the stable revision or the candidate count, because waiting for the retiring one could block a rollback forever.

**Every hold restarts while the rules in the cluster are not the intended ones.** Waiting five seconds for propagation means nothing if the update was refused.

**matchstep owns the Deployments.** Alternatives were adopting existing Deployments (as Flagger does) or driving several Argo Rollouts. Owning them gives immutable revisions and the smallest state machine. The cost is migration effort for real users, acceptable for a portfolio project.

**Run two full sets during a rollout.** Scaling both sides gradually risks a few new pods receiving more traffic than they can take. The cost is double capacity during a release. N1 can relax this.

**A revision covers the whole group.** Changing one service redeploys all members. Wasteful, but it makes "same revision" a single label comparison.

**Split traffic only at the entry.** A split at any later hop would mix versions.

**Pure decision core.** Hashing, phase transitions and route generation take values and return values, so the hard logic is tested without a cluster.

**Go with controller-runtime.** The standard stack for controllers, and what a reviewer in this field expects.

**A cookie records where each customer is.** The first design pinned only those who had reached the candidate and drew everyone else on every request. A customer making 20 requests at a 10% step then has an 88% chance of being moved, so the steps meant little. Now each customer is drawn once per step. Someone held on stable since step *p* is drawn at step *w* with odds (w−p) to (100−w), which brings all customers together to exactly *w*, whatever the steps. The weights already held are recorded in status, because the steps in the spec can be edited meanwhile. The cost is one more rule per earlier step.

**The cookie names the release, not just the revision.** A retry of a failed revision has the same hash, and old cookies would send returning customers straight back to it. `status.release` counts every start, and part of the group's UID covers a group that is deleted and made again. A browser that opens the site with several requests at once can receive two cookies; the last one wins.

**The demo's plain side is a good one.** It shares the mesh and has readiness probes and graceful shutdown, so its failures come only from versions meeting. The run fails if nothing breaks there.

## Main risks
1. **Istio updates are not instant.** Each proxy receives rules at a different time. R7's ordering and delay reduce the risk; the end-to-end test under load is what checks it.
2. **Generated rules can look right and route wrong.** Only the kind + Istio test counts as proof of R4.
3. **A demo that always prints zero proves nothing.** The plain rollout must show mismatches in the same run.
