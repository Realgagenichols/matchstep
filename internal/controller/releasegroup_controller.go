/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	releasev1alpha1 "github.com/Realgagenichols/matchstep/api/v1alpha1"
	"github.com/Realgagenichols/matchstep/internal/revision"
	"github.com/Realgagenichols/matchstep/internal/rollout"
	"github.com/Realgagenichols/matchstep/internal/routing"
)

const (
	defaultBlockedRetry = 15 * time.Second
	conflictRetry       = 100 * time.Millisecond
)

// ReleaseGroupReconciler moves ReleaseGroups through their releases.
type ReleaseGroupReconciler struct {
	client.Client
	// Live reads straight from the API server, for decisions a stale cache could get wrong.
	Live     client.Reader
	Scheme   *runtime.Scheme
	Recorder events.EventRecorder
	// BlockedRetry is how often to retry when something outside the group is in the way.
	BlockedRetry time.Duration
}

// +kubebuilder:rbac:groups=release.matchstep.dev,resources=releasegroups,verbs=get;list;watch
// +kubebuilder:rbac:groups=release.matchstep.dev,resources=releasegroups/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=release.matchstep.dev,resources=releasegroups/finalizers,verbs=update
// +kubebuilder:rbac:groups=apps,resources=deployments,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=services,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=pods,verbs=list
// +kubebuilder:rbac:groups=apps,resources=controllerrevisions,verbs=get;list;watch;create;delete
// +kubebuilder:rbac:groups=networking.istio.io,resources=virtualservices,verbs=get;list;watch;create;update;delete
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

// Reconcile observes the group, decides the next state, saves it, then makes the cluster match it.
//
// Saving comes first on purpose. A decision based on a stale ReleaseGroup fails the save with a
// conflict before it can touch anything, and a crash after the save resumes from the new state.
func (r *ReleaseGroupReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	result, err := r.reconcile(ctx, req)
	if apierrors.IsConflict(err) {
		// Expected when the cache is behind. Every step is safe to repeat, so look again shortly.
		return ctrl.Result{RequeueAfter: conflictRetry}, nil
	}
	return result, err
}

func (r *ReleaseGroupReconciler) reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	raw := newRawGroup()
	if err := r.Get(ctx, req.NamespacedName, raw); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if raw.GetDeletionTimestamp() != nil {
		return ctrl.Result{}, nil // owner references clean up the rest
	}
	group, problem, err := decode(raw)
	if err != nil {
		return ctrl.Result{}, err
	}
	if problem != "" {
		return ctrl.Result{}, r.reportUnreadable(ctx, raw, problem) // an edit will wake us
	}

	desired, err := revision.Of(group.Spec.Entry, group.Spec.Members)
	if err != nil {
		return ctrl.Result{}, err
	}
	attempt, err := revision.Attempt(desired, group.Spec.Rollout)
	if err != nil {
		return ctrl.Result{}, err
	}

	before := stateOf(group.Status)
	saw, err := r.observe(ctx, &group, desired)
	if err != nil {
		return ctrl.Result{}, err
	}
	after, wait := rollout.Next(before, rollout.Observed{
		Desired:         desired,
		Attempt:         attempt,
		Blocked:         group.Status.Blocked,
		CandidateReady:  saw.candidateReady,
		CandidateShrunk: saw.candidateShrunk,
		RoutesCurrent:   saw.routesCurrent,
		RetiringGone:    saw.retiringGone,

		Steps:              stepsOf(group.Spec.Rollout.Steps),
		ReadyDeadline:      durationOf(group.Spec.Rollout.ReadyDeadline),
		DrainPeriod:        durationOf(group.Spec.Rollout.DrainPeriod),
		PropagationDelay:   durationOf(group.Spec.Rollout.PropagationDelay),
		UnhealthyTolerance: durationOf(group.Spec.Rollout.UnhealthyTolerance),
	}, time.Now())

	status := group.Status.DeepCopy()
	status.ObservedGeneration = group.Generation
	status.Revision = desired
	status.Members = memberStatuses(saw.deployments)
	switch {
	case after.Candidate == "" || after.Candidate != before.Candidate:
		status.PastWeights = nil
	case after.Weight != before.Weight && before.Weight > 0:
		status.PastWeights = append(status.PastWeights, before.Weight)
	}
	switch {
	case after.Candidate == "" || after.Candidate != before.Candidate:
		status.HealthyReplicas = nil
	case saw.candidateReady:
		status.HealthyReplicas = map[string]int32{}
		for _, m := range group.Spec.Members {
			status.HealthyReplicas[m.Name] = replicas(m)
		}
	}
	record(status, after)
	if err := r.saveStatus(ctx, &group, status); err != nil {
		return ctrl.Result{}, err
	}
	if after.Phase != before.Phase || after.Weight != before.Weight || after.Candidate != before.Candidate {
		r.announce(ctx, &group, before, after)
	}

	blocked := saw.problem
	if err := r.apply(ctx, &group, saw.deployments, desired); err != nil {
		var b *blockedError
		if !errors.As(err, &b) {
			return ctrl.Result{}, err
		}
		blocked = b.Error()
	}
	if blocked != "" && (wait == 0 || wait > r.BlockedRetry) {
		wait = r.BlockedRetry
	}
	if blocked != group.Status.Blocked {
		status = group.Status.DeepCopy()
		status.Blocked = blocked
		if err := r.saveStatus(ctx, &group, status); err != nil {
			return ctrl.Result{}, err
		}
		if blocked != "" {
			logf.FromContext(ctx).Info("Blocked", "why", blocked)
			r.Recorder.Eventf(&group, nil, corev1.EventTypeWarning, "Blocked", "Apply", "%s", blocked)
		}
	}
	return ctrl.Result{RequeueAfter: wait}, nil
}

// newRawGroup returns an untyped ReleaseGroup. The controller watches and reads groups untyped because
// the API server accepts values Go cannot decode, such as a malformed quantity in a pod template.
// With a typed watch, one such object would stop the controller for every group in the cluster.
func newRawGroup() *unstructured.Unstructured {
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(releasev1alpha1.GroupVersion.WithKind("ReleaseGroup"))
	return u
}

// decode returns the typed group, or a description of why its content cannot be read.
// The description never includes the offending value.
func decode(raw *unstructured.Unstructured) (group releasev1alpha1.ReleaseGroup, problem string, err error) {
	data, err := raw.MarshalJSON()
	if err != nil {
		return group, "", err
	}
	// Not runtime.DefaultUnstructuredConverter, which can silently wrap a number that is too large.
	if err := json.Unmarshal(data, &group); err != nil {
		problem = "a value in the spec has an invalid format; check quantities, durations and ports"
		var wrongType *json.UnmarshalTypeError
		if errors.As(err, &wrongType) && wrongType.Field != "" {
			problem = "invalid value at " + wrongType.Field
		}
	}
	return group, problem, nil
}

func (r *ReleaseGroupReconciler) reportUnreadable(ctx context.Context, raw *unstructured.Unstructured, problem string) error {
	if was, _, _ := unstructured.NestedString(raw.Object, "status", "blocked"); was == problem {
		return nil
	}
	patch := client.MergeFrom(raw.DeepCopy())
	if _, found, _ := unstructured.NestedFieldNoCopy(raw.Object, "status", "weight"); !found {
		if err := unstructured.SetNestedField(raw.Object, int64(0), "status", "weight"); err != nil {
			return err
		}
	}
	if err := unstructured.SetNestedField(raw.Object, problem, "status", "blocked"); err != nil {
		return err
	}
	if err := r.Status().Patch(ctx, raw, patch); err != nil {
		return err
	}
	logf.FromContext(ctx).Info("Blocked", "why", problem)
	r.Recorder.Eventf(raw, nil, corev1.EventTypeWarning, "Blocked", "Read", "%s", problem)
	return nil
}

func (r *ReleaseGroupReconciler) saveStatus(
	ctx context.Context, group *releasev1alpha1.ReleaseGroup, status *releasev1alpha1.ReleaseGroupStatus,
) error {
	if equality.Semantic.DeepEqual(&group.Status, status) {
		return nil
	}
	group.Status = *status
	return r.Status().Update(ctx, group)
}

func (r *ReleaseGroupReconciler) announce(
	ctx context.Context, group *releasev1alpha1.ReleaseGroup, before, after rollout.State,
) {
	logf.FromContext(ctx).Info("Phase changed", "from", before.Phase, "to", after.Phase, "reason", after.Reason,
		"stable", after.Stable, "candidate", after.Candidate, "weight", after.Weight, "failed", after.Failed)
	kind := corev1.EventTypeNormal
	if after.Phase == releasev1alpha1.PhaseFailed {
		kind = corev1.EventTypeWarning
	}
	r.Recorder.Eventf(group, nil, kind, after.Reason, string(after.Phase), "%s", after.Message)
}

func stateOf(s releasev1alpha1.ReleaseGroupStatus) rollout.State {
	state := rollout.State{Phase: s.Phase, Stable: s.StableRevision, Candidate: s.CandidateRevision,
		Retiring: s.RetiringRevision, Release: s.Release, Weight: s.Weight,
		Failed: s.FailedRevision, FailedAttempt: s.FailedAttempt, Reason: s.Reason, Message: s.Message}
	if s.PhaseStartedAt != nil {
		state.Since = s.PhaseStartedAt.Time
	}
	if s.UnhealthySince != nil {
		state.UnhealthySince = s.UnhealthySince.Time
	}
	return state
}

func record(s *releasev1alpha1.ReleaseGroupStatus, state rollout.State) {
	s.Phase, s.Reason, s.Message = state.Phase, state.Reason, state.Message
	s.StableRevision, s.CandidateRevision, s.FailedRevision = state.Stable, state.Candidate, state.Failed
	s.FailedAttempt, s.RetiringRevision = state.FailedAttempt, state.Retiring
	s.Release, s.Weight = state.Release, state.Weight
	s.PhaseStartedAt, s.UnhealthySince = microTime(state.Since), microTime(state.UnhealthySince)
}

func microTime(t time.Time) *metav1.MicroTime {
	if t.IsZero() {
		return nil
	}
	m := metav1.NewMicroTime(t.Truncate(time.Microsecond)) // what the API server keeps
	return &m
}

func stepsOf(in []releasev1alpha1.Step) []rollout.Step {
	out := make([]rollout.Step, 0, len(in))
	for _, s := range in {
		out = append(out, rollout.Step{Weight: s.Weight, Pause: durationOf(s.Pause)})
	}
	return out
}

func memberStatuses(deployments []appsv1.Deployment) []releasev1alpha1.MemberStatus {
	var out []releasev1alpha1.MemberStatus
	for _, d := range deployments {
		if !d.DeletionTimestamp.IsZero() {
			continue
		}
		out = append(out, releasev1alpha1.MemberStatus{Name: d.Labels[routing.LabelMember], Revision: d.Labels[routing.LabelRevision],
			Desired: *d.Spec.Replicas, Available: d.Status.AvailableReplicas})
	}
	slices.SortFunc(out, func(a, b releasev1alpha1.MemberStatus) int {
		return cmp.Or(cmp.Compare(a.Revision, b.Revision), cmp.Compare(a.Name, b.Name))
	})
	return out
}

// durationOf reads a setting the API server has already defaulted.
func durationOf(d *metav1.Duration) time.Duration {
	if d == nil {
		return 0
	}
	return d.Duration
}

// SetupWithManager registers the controller.
func (r *ReleaseGroupReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.BlockedRetry == 0 {
		r.BlockedRetry = defaultBlockedRetry
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(newRawGroup()).
		Owns(&appsv1.Deployment{}).
		Owns(&corev1.Service{}).
		Owns(&appsv1.ControllerRevision{}).
		Owns(newVirtualService()).
		Named("releasegroup").
		Complete(r)
}
