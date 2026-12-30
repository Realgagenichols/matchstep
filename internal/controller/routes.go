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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	istio "istio.io/api/networking/v1alpha3"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	releasev1alpha1 "github.com/Realgagenichols/matchstep/api/v1alpha1"
	"github.com/Realgagenichols/matchstep/internal/routing"
)

// snapshot is the part of a spec that makes up a revision. It is stored in a ControllerRevision, so a
// revision can still be routed to and rebuilt after the spec has moved on.
type snapshot struct {
	Entry   string                   `json:"entry"`
	Members []releasev1alpha1.Member `json:"members"`

	// missing names members that a rebuild could not find.
	missing []string
}

func (s *snapshot) ports() map[string]int32 {
	out := map[string]int32{}
	for _, m := range s.Members {
		out[m.Name] = m.Port
	}
	return out
}

// live holds the snapshots of the revisions in use, by revision name.
type live map[string]*snapshot

// inOrder returns the revisions in use, those with running pods first.
func inOrder(status *releasev1alpha1.ReleaseGroupStatus) []string {
	all := []string{status.StableRevision, status.RetiringRevision, status.CandidateRevision}
	return slices.DeleteFunc(all, func(rev string) bool { return rev == "" })
}

// loadLive returns the revisions named in status, and which of them have no stored snapshot yet.
//
// What was stored when a revision started always wins over the spec, which may have changed in ways that
// do not alter the revision, such as a member's port. If the stored snapshot is lost, the running
// Deployments describe the revision just as well. A revision with nothing left at all comes back empty
// rather than as an error: returning traffic to stable must never depend on what became of the others.
func (r *ReleaseGroupReconciler) loadLive(
	ctx context.Context, group *releasev1alpha1.ReleaseGroup, desired string, deployments []appsv1.Deployment,
) (revisions live, unsaved []string, err error) {
	revisions = live{}
	for _, rev := range inOrder(&group.Status) {
		var stored appsv1.ControllerRevision
		err := r.Live.Get(ctx, client.ObjectKey{Namespace: group.Namespace, Name: snapshotName(group, rev)}, &stored)
		if client.IgnoreNotFound(err) != nil {
			return nil, nil, err
		}
		var s snapshot
		if err == nil && metav1.IsControlledBy(&stored, group) && json.Unmarshal(stored.Data.Raw, &s) == nil {
			revisions[rev] = &s
			continue
		}
		rebuilt := fromDeployments(rev, deployments)
		if rev == desired {
			// The spec still has every member, even one whose Deployment is lost too. Only ports can differ.
			ports := rebuilt.ports()
			rebuilt = &snapshot{Entry: group.Spec.Entry, Members: slices.Clone(group.Spec.Members)}
			for i := range rebuilt.Members {
				if port, ok := ports[rebuilt.Members[i].Name]; ok {
					rebuilt.Members[i].Port = port
				}
			}
		}
		revisions[rev] = rebuilt
		if rebuilt.complete() { // a partial record must never be stored as the truth
			unsaved = append(unsaved, rev)
		}
	}
	return revisions, unsaved, nil
}

// fromDeployments rebuilds a snapshot from the Deployments made from it.
func fromDeployments(rev string, deployments []appsv1.Deployment) *snapshot {
	s := &snapshot{}
	var all []string
	for _, d := range deployments {
		port, err := strconv.ParseInt(d.Annotations[annotationPort], 10, 32)
		if d.Labels[routing.LabelRevision] != rev || err != nil {
			continue
		}
		s.Entry, all = d.Annotations[annotationEntry], strings.Split(d.Annotations[annotationMembers], ",")
		s.Members = append(s.Members, releasev1alpha1.Member{
			Name: d.Labels[routing.LabelMember], Port: int32(port), Replicas: d.Spec.Replicas, Template: d.Spec.Template})
	}
	found := s.ports()
	for _, name := range all {
		if _, ok := found[name]; !ok {
			s.missing = append(s.missing, name)
		}
	}
	return s
}

// complete reports whether every member of the revision is known.
func (s *snapshot) complete() bool { return len(s.Members) > 0 && len(s.missing) == 0 }

func (s *snapshot) names() []string {
	return slices.Sorted(maps.Keys(s.ports()))
}

func (r *ReleaseGroupReconciler) saveSnapshot(
	ctx context.Context, group *releasev1alpha1.ReleaseGroup, rev string, s *snapshot,
) error {
	raw, err := json.Marshal(s)
	if err != nil {
		return err
	}
	return r.create(ctx, group, &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{Name: snapshotName(group, rev), Namespace: group.Namespace, Labels: revisionLabels(group, rev)},
		Data:       runtime.RawExtension{Raw: raw},
		Revision:   group.Generation,
	})
}

func snapshotName(group *releasev1alpha1.ReleaseGroup, rev string) string {
	return group.Name + "-" + rev
}

func newVirtualService() *unstructured.Unstructured {
	u := &unstructured.Unstructured{}
	u.SetAPIVersion("networking.istio.io/v1")
	u.SetKind("VirtualService")
	return u
}

// wantedRoutes returns the VirtualServices that group.Status calls for, by name.
func wantedRoutes(group *releasev1alpha1.ReleaseGroup, revisions live) (map[string]*unstructured.Unstructured, error) {
	pick := func(rev string) *routing.Revision {
		s, ok := revisions[rev]
		if !ok {
			return nil
		}
		return &routing.Revision{Name: rev, Entry: s.Entry, Ports: s.ports()}
	}
	in := routing.Input{Group: group.Name, Namespace: group.Namespace, Weight: group.Status.Weight,
		Stable: pick(group.Status.StableRevision), Candidate: pick(group.Status.CandidateRevision), Retiring: pick(group.Status.RetiringRevision)}
	// The count starts over if the group is deleted and made again; the UID does not.
	in.Release = fmt.Sprintf("%.8s-%d", group.UID, group.Status.Release)
	in.PastWeights = group.Status.PastWeights // not the spec's steps, which may have been edited since
	if group.Spec.Ingress != nil {
		in.Gateways, in.Hosts = group.Spec.Ingress.Gateways, group.Spec.Ingress.Hosts
	}
	rules := map[string]*istio.VirtualService{}
	for member, vs := range routing.Members(in) {
		rules["matchstep-"+member] = vs
	}
	// The dot keeps this apart from every member name, which cannot contain one.
	if vs := routing.Ingress(in); vs != nil {
		rules["matchstep-ingress."+group.Name] = vs
	}
	out := map[string]*unstructured.Unstructured{}
	for name, vs := range rules {
		raw, err := json.Marshal(vs)
		if err != nil {
			return nil, err
		}
		var spec map[string]any
		if err := json.Unmarshal(raw, &spec); err != nil {
			return nil, err
		}
		u := newVirtualService()
		u.SetName(name)
		u.SetNamespace(group.Namespace)
		u.SetLabels(map[string]string{routing.LabelGroup: group.Name})
		u.Object["spec"] = spec
		out[name] = u
	}
	return out, nil
}

// routes lists the group's VirtualServices straight from the API server, by name. It goes by owner, not by
// label: labels can be edited away, and a rule we cannot see is a rule we cannot correct.
func (r *ReleaseGroupReconciler) routes(
	ctx context.Context, group *releasev1alpha1.ReleaseGroup,
) (map[string]*unstructured.Unstructured, error) {
	list := &unstructured.UnstructuredList{}
	list.SetGroupVersionKind(newVirtualService().GroupVersionKind())
	if err := r.Live.List(ctx, list, client.InNamespace(group.Namespace)); err != nil {
		return nil, err
	}
	out := map[string]*unstructured.Unstructured{}
	for i := range list.Items {
		if metav1.IsControlledBy(&list.Items[i], group) {
			out[list.Items[i].GetName()] = &list.Items[i]
		}
	}
	return out, nil
}

// routesCurrent reports whether everything that steers traffic is what the saved status calls for: the
// VirtualServices for callers in the mesh, and the Services for callers outside it. Every hold in the
// rollout relies on this, so nothing is promoted or deleted on the strength of a change that was refused.
//
// Only what leads to the stable revision or the candidate counts. Waiting for something that only the
// retiring revision or a future one uses could keep a rollback from ever finishing.
func (r *ReleaseGroupReconciler) routesCurrent(
	ctx context.Context, group *releasev1alpha1.ReleaseGroup, desired string, deployments []appsv1.Deployment,
) (bool, error) {
	if group.Status.Phase == "" {
		return false, nil
	}
	revisions, _, err := r.loadLive(ctx, group, desired, deployments)
	if err != nil {
		return false, err
	}
	staying, leaving := map[string]bool{}, map[string]bool{}
	for rev, s := range revisions {
		for _, m := range s.Members {
			if rev == group.Status.RetiringRevision {
				leaving["matchstep-"+m.Name] = true
			} else {
				staying[m.Name] = true
			}
		}
	}
	for m := range staying {
		delete(leaving, "matchstep-"+m)
	}
	wantRoutes, err := wantedRoutes(group, revisions)
	if err != nil {
		return false, err
	}
	haveRoutes, err := r.routes(ctx, group)
	if err != nil {
		return false, err
	}
	for name, w := range wantRoutes {
		if leaving[name] {
			continue
		}
		if h, ok := haveRoutes[name]; !ok || !sameSpec(w, h) {
			return false, nil
		}
	}
	var services corev1.ServiceList
	if err := r.Live.List(ctx, &services, client.InNamespace(group.Namespace)); err != nil {
		return false, err
	}
	haveServices := map[string]*corev1.Service{}
	for i := range services.Items {
		haveServices[services.Items[i].Name] = &services.Items[i]
	}
	wantServices, _ := wantedServices(group, revisions)
	for name, w := range wantServices {
		rev, versioned := w.labels[routing.LabelRevision]
		if !staying[w.labels[routing.LabelMember]] || (versioned && rev == group.Status.RetiringRevision) {
			continue
		}
		if h, ok := haveServices[name]; !ok || !metav1.IsControlledBy(h, group) || !w.matches(h) {
			return false, nil
		}
	}
	return true, nil
}

// updateRoute makes have match want. If that is refused, it still moves the traffic: a host or gateway
// the user got wrong must not keep customers on a revision that is being rolled back.
func (r *ReleaseGroupReconciler) updateRoute(ctx context.Context, have, want *unstructured.Unstructured) error {
	update := have.DeepCopy()
	update.Object["spec"] = want.DeepCopy().Object["spec"]
	update.SetLabels(withLabels(have.GetLabels(), want.GetLabels()))
	refused := safe(r.Update(ctx, update), "VirtualService", have.GetName())
	if _, ok := errors.AsType[*blockedError](refused); !ok {
		return refused
	}
	only := have.DeepCopy()
	rules, _, _ := unstructured.NestedFieldCopy(want.Object, "spec", "http")
	if err := unstructured.SetNestedField(only.Object, rules, "spec", "http"); err != nil || sameSpec(only, have) {
		return refused
	}
	if err := safe(r.Update(ctx, only), "VirtualService", have.GetName()); err != nil {
		return err
	}
	return refused
}

// applyRoutes updates every rule it can. One refusal must not keep the others from being corrected.
func (r *ReleaseGroupReconciler) applyRoutes(
	ctx context.Context, group *releasev1alpha1.ReleaseGroup, revisions live,
) error {
	want, err := wantedRoutes(group, revisions)
	if err != nil {
		return err
	}
	have, err := r.routes(ctx, group)
	if err != nil {
		return err
	}
	var blocked *blockedError
	for name, w := range want {
		h, ok := have[name]
		switch {
		case !ok:
			err = r.create(ctx, group, w)
		case sameSpec(w, h) && h.GetLabels()[routing.LabelGroup] == group.Name:
			continue
		default:
			err = r.updateRoute(ctx, h, w)
		}
		if err != nil && !errors.As(err, &blocked) {
			return err
		}
	}
	for name, h := range have {
		if _, ok := want[name]; !ok {
			if err := r.remove(ctx, h); err != nil {
				return err
			}
		}
	}
	if blocked != nil {
		return blocked
	}
	return nil
}

// sameSpec compares as JSON, because the same number can decode to different Go types.
func sameSpec(a, b *unstructured.Unstructured) bool {
	x, errX := json.Marshal(a.Object["spec"])
	y, errY := json.Marshal(b.Object["spec"])
	return errX == nil && errY == nil && bytes.Equal(x, y)
}
