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
	"fmt"

	istio "istio.io/api/networking/v1alpha3"
	appsv1 "k8s.io/api/apps/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	releasev1alpha1 "github.com/Realgagenichols/podmap/api/v1alpha1"
	"github.com/Realgagenichols/podmap/internal/routing"
)

// snapshot is the part of a spec that makes up a revision. It is stored in a ControllerRevision, so a
// revision can still be routed to and rebuilt after the spec has moved on.
type snapshot struct {
	Entry   string                   `json:"entry"`
	Members []releasev1alpha1.Member `json:"members"`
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

// loadLive returns the revisions named in status. What was stored when a revision started always wins over
// the spec, which may have changed in ways that do not alter the revision, such as a member's port.
func (r *ReleaseGroupReconciler) loadLive(
	ctx context.Context, group *releasev1alpha1.ReleaseGroup, desired string,
) (live, error) {
	out := live{}
	for _, rev := range []string{group.Status.StableRevision, group.Status.CandidateRevision, group.Status.RetiringRevision} {
		if rev == "" {
			continue
		}
		var stored appsv1.ControllerRevision
		name := snapshotName(group, rev)
		err := r.Live.Get(ctx, client.ObjectKey{Namespace: group.Namespace, Name: name}, &stored)
		if apierrors.IsNotFound(err) && rev == desired {
			out[rev] = &snapshot{Entry: group.Spec.Entry, Members: group.Spec.Members}
			continue
		}
		if apierrors.IsNotFound(err) {
			return nil, &blockedError{fmt.Sprintf("ControllerRevision %s, the record of a running revision, is missing", name)}
		}
		if err != nil {
			return nil, err
		}
		if !metav1.IsControlledBy(&stored, group) {
			return nil, notOurs("ControllerRevision", name)
		}
		var s snapshot
		if err := json.Unmarshal(stored.Data.Raw, &s); err != nil {
			return nil, &blockedError{fmt.Sprintf("ControllerRevision %s cannot be read", name)}
		}
		out[rev] = &s
	}
	return out, nil
}

func (r *ReleaseGroupReconciler) saveSnapshot(ctx context.Context, group *releasev1alpha1.ReleaseGroup, rev string) error {
	var stored appsv1.ControllerRevision
	name := snapshotName(group, rev)
	err := r.Get(ctx, client.ObjectKey{Namespace: group.Namespace, Name: name}, &stored)
	if !apierrors.IsNotFound(err) {
		return err
	}
	raw, err := json.Marshal(snapshot{Entry: group.Spec.Entry, Members: group.Spec.Members})
	if err != nil {
		return err
	}
	return r.create(ctx, group, &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: group.Namespace, Labels: revisionLabels(group, rev)},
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
	if group.Spec.Ingress != nil {
		in.Gateways, in.Hosts = group.Spec.Ingress.Gateways, group.Spec.Ingress.Hosts
	}
	rules := map[string]*istio.VirtualService{}
	for member, vs := range routing.Members(in) {
		rules["podmap-"+member] = vs
	}
	// The dot keeps this apart from every member name, which cannot contain one.
	if vs := routing.Ingress(in); vs != nil {
		rules["podmap-ingress."+group.Name] = vs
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

// routes lists the group's VirtualServices straight from the API server, by name.
func (r *ReleaseGroupReconciler) routes(
	ctx context.Context, group *releasev1alpha1.ReleaseGroup,
) (map[string]*unstructured.Unstructured, error) {
	list := &unstructured.UnstructuredList{}
	list.SetGroupVersionKind(newVirtualService().GroupVersionKind())
	if err := r.Live.List(ctx, list, client.InNamespace(group.Namespace), client.MatchingLabels{routing.LabelGroup: group.Name}); err != nil {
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

// routesCurrent reports whether the rules in the cluster are the ones the saved status calls for.
func (r *ReleaseGroupReconciler) routesCurrent(
	ctx context.Context, group *releasev1alpha1.ReleaseGroup, desired string,
) (bool, error) {
	if group.Status.Phase == "" {
		return false, nil
	}
	revisions, err := r.loadLive(ctx, group, desired)
	if _, blocked := err.(*blockedError); blocked { //nolint:errorlint // returned unwrapped
		return false, nil // apply reports it
	}
	if err != nil {
		return false, err
	}
	want, err := wantedRoutes(group, revisions)
	if err != nil {
		return false, err
	}
	have, err := r.routes(ctx, group)
	if err != nil {
		return false, err
	}
	for name, w := range want {
		if h, ok := have[name]; !ok || !sameSpec(w, h) {
			return false, nil
		}
	}
	return true, nil
}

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
	for name, w := range want {
		h, ok := have[name]
		if !ok {
			if err := r.create(ctx, group, w); err != nil {
				return err
			}
			continue
		}
		if sameSpec(w, h) {
			continue
		}
		h.Object["spec"] = w.Object["spec"]
		if err := safe(r.Update(ctx, h), "VirtualService", name); err != nil {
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
	return nil
}

// sameSpec compares as JSON, because the same number can decode to different Go types.
func sameSpec(a, b *unstructured.Unstructured) bool {
	x, errX := json.Marshal(a.Object["spec"])
	y, errY := json.Marshal(b.Object["spec"])
	return errX == nil && errY == nil && bytes.Equal(x, y)
}
