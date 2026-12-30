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
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	releasev1alpha1 "github.com/Realgagenichols/podmap/api/v1alpha1"
)

// Labels on everything podmap creates. Routing matches on LabelRevision.
const (
	LabelGroup    = "podmap.dev/group"
	LabelMember   = "podmap.dev/member"
	LabelRevision = "podmap.dev/revision"
)

// annotationPort records on each Deployment which port its pods were released with.
const annotationPort = "podmap.dev/port"

// blockedError is a problem retrying alone cannot fix. Its text is safe to log and show in status.
type blockedError struct{ msg string }

func (e *blockedError) Error() string { return e.msg }

// apply makes the cluster match group.Status, which has already been saved.
func (r *ReleaseGroupReconciler) apply(
	ctx context.Context, group *releasev1alpha1.ReleaseGroup, deployments []appsv1.Deployment, desired string,
) error {
	status := group.Status
	// A blocked release must not stop podmap from looking after what is already running,
	// so remember the block, carry on, and report it at the end.
	var blocked *blockedError
	for _, m := range group.Spec.Members {
		if err := r.ensureService(ctx, group, m, deployments); err != nil && !errors.As(err, &blocked) {
			return err
		}
	}
	// Pod templates come from the spec, so only the desired revision can be created.
	// Any other live revision already has its Deployments.
	if blocked == nil && (desired == status.StableRevision || desired == status.CandidateRevision) {
		for _, m := range group.Spec.Members {
			if err := r.ensureDeployment(ctx, group, m, desired, deployments); err != nil && !errors.As(err, &blocked) {
				return err
			}
		}
	}
	if err := r.scale(ctx, group, deployments); err != nil && !errors.As(err, &blocked) {
		return err
	}
	if status.Phase != releasev1alpha1.PhaseDraining {
		if err := r.cleanUp(ctx, group, deployments); err != nil {
			return err
		}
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
	if err := from.List(ctx, &list, client.InNamespace(group.Namespace), client.MatchingLabels{LabelGroup: group.Name}); err != nil {
		return nil, err
	}
	var owned []appsv1.Deployment
	for _, d := range list.Items {
		if metav1.IsControlledBy(&d, group) {
			owned = append(owned, d)
		}
	}
	return owned, nil
}

func (r *ReleaseGroupReconciler) ensureService(
	ctx context.Context, group *releasev1alpha1.ReleaseGroup, m releasev1alpha1.Member, deployments []appsv1.Deployment,
) error {
	want := corev1.ServiceSpec{
		Selector: map[string]string{LabelGroup: group.Name, LabelMember: m.Name},
		// The port name tells Istio this is HTTP.
		Ports: []corev1.ServicePort{{Name: "http", Protocol: corev1.ProtocolTCP, Port: m.Port, TargetPort: intstr.FromInt32(m.Port)}},
	}
	var svc corev1.Service
	err := r.Get(ctx, client.ObjectKey{Namespace: group.Namespace, Name: m.Name}, &svc)
	if apierrors.IsNotFound(err) {
		svc = corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: m.Name, Namespace: group.Namespace, Labels: want.Selector},
			Spec:       want,
		}
		return r.create(ctx, group, &svc)
	}
	if err != nil {
		return err
	}
	if !metav1.IsControlledBy(&svc, group) {
		return notOurs("Service", m.Name)
	}
	if port := portInUse(m, deployments); port != "" {
		// Admission refuses a direct port edit, but not removing a member and adding it back.
		return &blockedError{fmt.Sprintf(
			"member %s still has pods running on port %s; its port cannot change while they are in use", m.Name, port)}
	}
	if equality.Semantic.DeepEqual(svc.Spec.Selector, want.Selector) && equality.Semantic.DeepEqual(svc.Spec.Ports, want.Ports) {
		return nil
	}
	patch := client.MergeFrom(svc.DeepCopy())
	svc.Spec.Selector, svc.Spec.Ports = want.Selector, want.Ports
	return safe(r.Patch(ctx, &svc, patch), "Service", m.Name)
}

// portInUse returns the port of an existing Deployment of the member that differs from the spec, if any.
// Old revisions are cleaned up even while a group is blocked, so this clears by itself once they are gone.
func portInUse(m releasev1alpha1.Member, deployments []appsv1.Deployment) string {
	for _, d := range deployments {
		if port := d.Annotations[annotationPort]; d.Labels[LabelMember] == m.Name && port != fmt.Sprint(m.Port) {
			return port
		}
	}
	return ""
}

func servesPort(svc *corev1.Service, port int32) bool {
	return len(svc.Spec.Ports) == 1 && svc.Spec.Ports[0].Port == port
}

// servicesInPlace reports whether every member's Service exists, is ours and serves the right port.
func (r *ReleaseGroupReconciler) servicesInPlace(ctx context.Context, group *releasev1alpha1.ReleaseGroup) (bool, error) {
	for _, m := range group.Spec.Members {
		var svc corev1.Service
		err := r.Live.Get(ctx, client.ObjectKey{Namespace: group.Namespace, Name: m.Name}, &svc)
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		if !metav1.IsControlledBy(&svc, group) || !servesPort(&svc, m.Port) {
			return false, nil
		}
	}
	return true, nil
}

func (r *ReleaseGroupReconciler) ensureDeployment(
	ctx context.Context, group *releasev1alpha1.ReleaseGroup, m releasev1alpha1.Member, rev string, existing []appsv1.Deployment,
) error {
	name := deploymentName(group, m.Name, rev)
	for i := range existing {
		if existing[i].Name == name {
			return nil // revisions are immutable; scale handles replicas
		}
	}
	labels := map[string]string{LabelGroup: group.Name, LabelMember: m.Name, LabelRevision: rev}
	template := *m.Template.DeepCopy()
	if template.Labels == nil {
		template.Labels = map[string]string{}
	}
	maps.Copy(template.Labels, labels)
	n := replicas(m)
	return r.create(ctx, group, &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: group.Namespace, Labels: labels,
			Annotations: map[string]string{annotationPort: fmt.Sprint(m.Port)}},
		Spec: appsv1.DeploymentSpec{Replicas: &n, Selector: &metav1.LabelSelector{MatchLabels: labels}, Template: template},
	})
}

// scale applies replica counts from the spec to every live revision.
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
		n, ok := want[d.Labels[LabelMember]]
		if !ok || *d.Spec.Replicas == n || !d.DeletionTimestamp.IsZero() {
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

// cleanUp deletes revisions that are neither stable nor candidate, and Services no live member needs.
func (r *ReleaseGroupReconciler) cleanUp(
	ctx context.Context, group *releasev1alpha1.ReleaseGroup, deployments []appsv1.Deployment,
) error {
	needed := map[string]bool{}
	for _, m := range group.Spec.Members {
		needed[m.Name] = true
	}
	for i := range deployments {
		d := &deployments[i]
		rev := d.Labels[LabelRevision]
		if rev == group.Status.StableRevision || rev == group.Status.CandidateRevision {
			needed[d.Labels[LabelMember]] = true
			continue
		}
		if err := r.remove(ctx, d); err != nil {
			return err
		}
	}
	var services corev1.ServiceList
	if err := r.List(ctx, &services, client.InNamespace(group.Namespace), client.MatchingLabels{LabelGroup: group.Name}); err != nil {
		return err
	}
	for i := range services.Items {
		s := &services.Items[i]
		if metav1.IsControlledBy(s, group) && !needed[s.Labels[LabelMember]] {
			if err := r.remove(ctx, s); err != nil {
				return err
			}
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
	kind := strings.TrimPrefix(fmt.Sprintf("%T", obj), "*v1.")
	err := r.Create(ctx, obj)
	if !apierrors.IsAlreadyExists(err) {
		return safe(err, kind, obj.GetName())
	}
	// Either our cache is behind, or someone else has the name.
	if err := r.Live.Get(ctx, client.ObjectKeyFromObject(obj), obj); err != nil {
		return client.IgnoreNotFound(err)
	}
	if !metav1.IsControlledBy(obj, group) {
		return notOurs(kind, obj.GetName())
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
