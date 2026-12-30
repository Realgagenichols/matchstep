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
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"

	releasev1alpha1 "github.com/Realgagenichols/matchstep/api/v1alpha1"
	"github.com/Realgagenichols/matchstep/internal/routing"
)

const (
	// injectLabel asks Istio to add its proxy to a pod.
	injectLabel = "sidecar.istio.io/inject"
	// noRevision is a label value no pod has, for a Service that must not lead anywhere yet.
	noRevision = "none"

	// These let a revision's snapshot be rebuilt from its Deployments.
	annotationPort    = "matchstep.dev/port"
	annotationEntry   = "matchstep.dev/entry"
	annotationMembers = "matchstep.dev/members"
)

// blockedError is a problem retrying alone cannot fix. Its text is safe to log and show in status.
type blockedError struct{ msg string }

func (e *blockedError) Error() string { return e.msg }

// apply makes the cluster match group.Status, which has already been saved.
//
// The order matters. Services come first, so no rule names one that does not exist. Rules come before
// pods, so a new pod's very first call is already routed to its own revision.
func (r *ReleaseGroupReconciler) apply(
	ctx context.Context, group *releasev1alpha1.ReleaseGroup, deployments []appsv1.Deployment, desired string,
) error {
	status := group.Status
	revisions, unsaved, err := r.loadLive(ctx, group, desired, deployments)
	if err != nil {
		return err
	}

	// A blocked release must not stop matchstep from looking after what is already running,
	// so remember the block, carry on, and report it at the end.
	var blocked *blockedError
	keepGoing := func(err error) bool { return err == nil || errors.As(err, &blocked) }

	for _, rev := range unsaved {
		if err := r.saveSnapshot(ctx, group, rev, revisions[rev]); !keepGoing(err) {
			return err
		}
	}
	if err := r.ensureServices(ctx, group, revisions); !keepGoing(err) {
		return err
	}
	if err := r.applyRoutes(ctx, group, revisions); !keepGoing(err) {
		return err
	}
	newWorkBlocked := blocked != nil
	for rev, s := range revisions {
		if (status.Phase == releasev1alpha1.PhaseRemoving && rev == status.RetiringRevision) ||
			(rev == status.CandidateRevision && newWorkBlocked) {
			continue
		}
		for _, m := range s.Members {
			if err := r.ensureDeployment(ctx, group, m, rev, s, deployments); !keepGoing(err) {
				return err
			}
		}
	}
	if err := r.scale(ctx, group, deployments); !keepGoing(err) {
		return err
	}
	if err := r.cleanUp(ctx, group, revisions, deployments); err != nil {
		return err
	}
	if s, ok := revisions[status.StableRevision]; ok && blocked == nil && !s.complete() {
		blocked = &blockedError{fmt.Sprintf("the record of revision %s and some of its Deployments were deleted, "+
			"so it cannot be fully restored; missing members: %s", status.StableRevision, strings.Join(s.missing, ", "))}
	}
	if blocked != nil {
		return blocked
	}
	return nil
}

func ownedDeployments(
	ctx context.Context, from client.Reader, group *releasev1alpha1.ReleaseGroup,
) ([]appsv1.Deployment, error) {
	var list appsv1.DeploymentList
	if err := from.List(ctx, &list, client.InNamespace(group.Namespace)); err != nil {
		return nil, err
	}
	var owned []appsv1.Deployment
	for _, d := range list.Items {
		if metav1.IsControlledBy(&d, group) {
			// The selector cannot be edited, so trust it over the labels.
			d.Labels = withLabels(d.Labels, d.Spec.Selector.MatchLabels)
			owned = append(owned, d)
		}
	}
	return owned, nil
}

// wantedService is what matchstep controls on a Service.
type wantedService struct {
	labels, selector map[string]string
	ports            []corev1.ServicePort
}

func (w wantedService) matches(s *corev1.Service) bool {
	return equality.Semantic.DeepEqual(s.Spec.Selector, w.selector) && w.portsMatch(s)
}

// portsMatch ignores node ports, which the API server fills in. It does not ignore appProtocol: that
// overrides the port name, and Istio applies none of our rules to a port that is not HTTP.
func (w wantedService) portsMatch(s *corev1.Service) bool {
	return slices.EqualFunc(s.Spec.Ports, w.ports, func(a, b corev1.ServicePort) bool {
		return a.Name == b.Name && a.Protocol == b.Protocol && a.Port == b.Port && a.TargetPort == b.TargetPort &&
			equality.Semantic.DeepEqual(a.AppProtocol, b.AppProtocol)
	})
}

// wantedServices returns one Service per member per live revision, plus the main one members call. The
// error, if any, says which member cannot have the port the spec asks for; the Services are still right.
//
// The main Service selects only stable pods. Callers in the mesh are routed by rules and ignore that,
// but callers outside the mesh rely on it to never reach a candidate.
func wantedServices(group *releasev1alpha1.ReleaseGroup, revisions live) (map[string]wantedService, *blockedError) {
	service := func(member, selected string, port int32) wantedService {
		return wantedService{
			labels:   map[string]string{routing.LabelGroup: group.Name, routing.LabelMember: member},
			selector: map[string]string{routing.LabelGroup: group.Name, routing.LabelMember: member, routing.LabelRevision: selected},
			// The port name tells Istio this is HTTP.
			ports: []corev1.ServicePort{{Name: "http", Protocol: corev1.ProtocolTCP, Port: port, TargetPort: intstr.FromInt32(port)}},
		}
	}
	var blocked *blockedError
	ports := map[string]int32{}
	claim := func(member string, port int32) {
		if used, ok := ports[member]; !ok {
			ports[member] = port
		} else if used != port {
			// Admission refuses a direct port edit, but not removing a member and adding it back.
			blocked = &blockedError{fmt.Sprintf(
				"member %s still has pods running on port %d; its port cannot change while they are in use", member, used)}
		}
	}
	out := map[string]wantedService{}
	for _, rev := range inOrder(&group.Status) { // running pods claim their ports before a candidate can
		for _, m := range revisions[rev].Members {
			claim(m.Name, m.Port)
			s := service(m.Name, rev, m.Port)
			s.labels[routing.LabelRevision] = rev
			out[routing.ServiceName(m.Name, rev)] = s
		}
	}
	for _, m := range group.Spec.Members {
		claim(m.Name, m.Port)
	}
	selected := group.Status.StableRevision
	if selected == "" {
		selected = noRevision
	}
	for member, port := range ports {
		out[member] = service(member, selected, port)
	}
	return out, blocked
}

func (r *ReleaseGroupReconciler) ensureServices(
	ctx context.Context, group *releasev1alpha1.ReleaseGroup, revisions live,
) error {
	want, blocked := wantedServices(group, revisions)
	for name, w := range want {
		if err := r.ensureService(ctx, group, name, w); err != nil && !errors.As(err, &blocked) {
			return err
		}
	}
	if blocked != nil {
		return blocked
	}
	return nil
}

func (r *ReleaseGroupReconciler) ensureService(
	ctx context.Context, group *releasev1alpha1.ReleaseGroup, name string, want wantedService,
) error {
	var svc corev1.Service
	err := r.Get(ctx, client.ObjectKey{Namespace: group.Namespace, Name: name}, &svc)
	if apierrors.IsNotFound(err) {
		return r.create(ctx, group, &corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: group.Namespace, Labels: want.labels},
			Spec:       corev1.ServiceSpec{Selector: want.selector, Ports: want.ports},
		})
	}
	if err != nil {
		return err
	}
	if !metav1.IsControlledBy(&svc, group) {
		return notOurs("Service", name)
	}
	labels := withLabels(svc.Labels, want.labels)
	if want.matches(&svc) && maps.Equal(svc.Labels, labels) {
		return nil
	}
	patch := client.MergeFrom(svc.DeepCopy())
	svc.Labels, svc.Spec.Selector = labels, want.selector
	if !want.portsMatch(&svc) {
		svc.Spec.Ports = want.ports
	}
	return safe(r.Patch(ctx, &svc, patch), "Service", name)
}

func (r *ReleaseGroupReconciler) ensureDeployment(
	ctx context.Context, group *releasev1alpha1.ReleaseGroup, m releasev1alpha1.Member, rev string, s *snapshot, existing []appsv1.Deployment,
) error {
	name := deploymentName(group, m.Name, rev)
	for i := range existing {
		if existing[i].Name == name {
			return nil // revisions are immutable; scale handles replicas
		}
	}
	labels := revisionLabels(group, rev)
	labels[routing.LabelMember] = m.Name
	template := *m.Template.DeepCopy()
	if template.Labels == nil {
		template.Labels = map[string]string{}
	}
	if _, set := template.Labels[injectLabel]; !set {
		template.Labels[injectLabel] = "true"
	}
	maps.Copy(template.Labels, labels)
	n := replicas(m)
	for _, current := range group.Spec.Members {
		if current.Name != m.Name {
			continue
		}
		if wanted := replicas(current); wanted > n || !beingReplaced(group, rev) {
			n = wanted
		}
	}
	return r.create(ctx, group, &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: group.Namespace, Labels: labels,
			Annotations: map[string]string{
				annotationPort: fmt.Sprint(m.Port), annotationEntry: s.Entry, annotationMembers: strings.Join(s.names(), ",")}},
		Spec: appsv1.DeploymentSpec{Replicas: &n, Selector: &metav1.LabelSelector{MatchLabels: labels}, Template: template},
	})
}

// beingReplaced reports whether rev is on its way out, or would be if the release the spec asks for had
// not failed. Such a stable revision may be carrying all the traffic.
func beingReplaced(group *releasev1alpha1.ReleaseGroup, rev string) bool {
	return rev == group.Status.RetiringRevision || rev != group.Status.Revision
}

// scale applies replica counts from the spec to every live revision. A revision being replaced is only
// scaled up: a lower count in the same edit as a new image is meant for the new pods, and the old ones
// still carry the traffic.
func (r *ReleaseGroupReconciler) scale(
	ctx context.Context, group *releasev1alpha1.ReleaseGroup, deployments []appsv1.Deployment,
) error {
	var blocked *blockedError
	want := map[string]int32{}
	for _, m := range group.Spec.Members {
		want[m.Name] = replicas(m)
	}
	for i := range deployments {
		d := deployments[i].DeepCopy()
		n, ok := want[d.Labels[routing.LabelMember]]
		if !ok || *d.Spec.Replicas == n || !d.DeletionTimestamp.IsZero() ||
			(n < *d.Spec.Replicas && beingReplaced(group, d.Labels[routing.LabelRevision])) {
			continue
		}
		patch := client.MergeFrom(d.DeepCopy())
		d.Spec.Replicas = &n
		if err := safe(client.IgnoreNotFound(r.Patch(ctx, d, patch)), "Deployment", d.Name); err != nil && !errors.As(err, &blocked) {
			return err
		}
	}
	if blocked != nil {
		return blocked
	}
	return nil
}

// cleanUp deletes everything that belongs to a revision no longer in use. A retiring revision keeps its
// Services until its pods are gone, so its last requests can still finish.
func (r *ReleaseGroupReconciler) cleanUp(
	ctx context.Context, group *releasev1alpha1.ReleaseGroup, revisions live, deployments []appsv1.Deployment,
) error {
	members := (&snapshot{Members: group.Spec.Members}).ports()
	for _, s := range revisions {
		maps.Copy(members, s.ports())
	}
	for i := range deployments {
		rev := deployments[i].Labels[routing.LabelRevision]
		_, used := revisions[rev]
		if used && (group.Status.Phase != releasev1alpha1.PhaseRemoving || rev != group.Status.RetiringRevision) {
			continue
		}
		if err := r.remove(ctx, &deployments[i]); err != nil {
			return err
		}
	}
	mine := []client.ListOption{client.InNamespace(group.Namespace), client.MatchingLabels{routing.LabelGroup: group.Name}}
	var services corev1.ServiceList
	if err := r.List(ctx, &services, mine...); err != nil {
		return err
	}
	for i := range services.Items {
		s := &services.Items[i]
		_, used := members[s.Labels[routing.LabelMember]]
		if rev, ok := s.Labels[routing.LabelRevision]; ok {
			_, used = revisions[rev]
		}
		if used || !metav1.IsControlledBy(s, group) {
			continue
		}
		if err := r.remove(ctx, s); err != nil {
			return err
		}
	}
	var snapshots appsv1.ControllerRevisionList
	if err := r.List(ctx, &snapshots, mine...); err != nil {
		return err
	}
	for i := range snapshots.Items {
		s := &snapshots.Items[i]
		if _, used := revisions[s.Labels[routing.LabelRevision]]; used || !metav1.IsControlledBy(s, group) {
			continue
		}
		if err := r.remove(ctx, s); err != nil {
			return err
		}
	}
	return nil
}

func (r *ReleaseGroupReconciler) remove(ctx context.Context, obj client.Object) error {
	if !obj.GetDeletionTimestamp().IsZero() {
		return nil
	}
	uid := obj.GetUID()
	return client.IgnoreNotFound(r.Delete(ctx, obj,
		client.PropagationPolicy(metav1.DeletePropagationBackground), client.Preconditions{UID: &uid}))
}

func (r *ReleaseGroupReconciler) create(ctx context.Context, group *releasev1alpha1.ReleaseGroup, obj client.Object) error {
	if err := ctrl.SetControllerReference(group, obj, r.Scheme); err != nil {
		return err
	}
	gvk, err := apiutil.GVKForObject(obj, r.Scheme)
	if err != nil {
		return err
	}
	err = r.Create(ctx, obj)
	if !apierrors.IsAlreadyExists(err) {
		return safe(err, gvk.Kind, obj.GetName())
	}
	// Either our cache is behind, or someone else has the name.
	if err := r.Live.Get(ctx, client.ObjectKeyFromObject(obj), obj); err != nil {
		return client.IgnoreNotFound(err)
	}
	if !metav1.IsControlledBy(obj, group) {
		return notOurs(gvk.Kind, obj.GetName())
	}
	return nil
}

func notOurs(kind, name string) error {
	return &blockedError{fmt.Sprintf("%s %s already exists and does not belong to this group", kind, name)}
}

// safe turns a refusal by the API server into an error that names the reason and the bad fields.
// It drops the server's message, which can quote secrets from environment variables.
// Conflicts, throttling and server errors pass through, because retrying fixes those.
func safe(err error, kind, name string) error {
	var api apierrors.APIStatus
	if !errors.As(err, &api) {
		return err
	}
	status := api.Status()
	refused := status.Code >= 400 && status.Code < 500
	if !refused || apierrors.IsConflict(err) || apierrors.IsTooManyRequests(err) || apierrors.IsNotFound(err) || apierrors.IsTimeout(err) {
		return err
	}
	parts := []string{fmt.Sprintf("%s %s was refused by the API server: %s", kind, name, status.Reason)}
	if status.Details != nil {
		for _, c := range status.Details.Causes {
			if c.Field != "" {
				parts = append(parts, fmt.Sprintf("%s (%s)", c.Field, c.Type))
			}
		}
	}
	return &blockedError{strings.Join(parts, "; ")}
}

func deploymentName(group *releasev1alpha1.ReleaseGroup, member, rev string) string {
	return fmt.Sprintf("%s-%s-%s", group.Name, member, rev)
}

func replicas(m releasev1alpha1.Member) int32 {
	if m.Replicas == nil {
		return 1
	}
	return *m.Replicas
}

func withLabels(labels, extra map[string]string) map[string]string {
	out := map[string]string{}
	maps.Copy(out, labels)
	maps.Copy(out, extra)
	return out
}

func revisionLabels(group *releasev1alpha1.ReleaseGroup, rev string) map[string]string {
	return map[string]string{routing.LabelGroup: group.Name, routing.LabelRevision: rev}
}
