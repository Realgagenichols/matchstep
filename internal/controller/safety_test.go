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
	"reflect"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	releasev1alpha1 "github.com/Realgagenichols/podmap/api/v1alpha1"
)

// R1: one undecodable duration would stop the controller for every group.
func TestBadDurationsAreRejected(t *testing.T) {
	w := newWorld(t)
	apply := func(field, value string) error {
		g := w.group("shop", "web")
		g.Name = ""
		g.GenerateName = "shop-"
		u, err := runtime.DefaultUnstructuredConverter.ToUnstructured(g)
		if err != nil {
			t.Fatal(err)
		}
		rollout := u["spec"].(map[string]any)["rollout"].(map[string]any)
		if field == "pause" {
			rollout["steps"] = []any{map[string]any{"weight": int64(100), "pause": value}}
		} else {
			rollout[field] = value
		}
		obj := &unstructured.Unstructured{Object: u}
		obj.SetGroupVersionKind(releasev1alpha1.GroupVersion.WithKind("ReleaseGroup"))
		return w.Create(t.Context(), obj)
	}
	for _, field := range []string{"readyDeadline", "drainPeriod", "pause"} {
		for _, bad := range []string{"1d", "soon", "", "-5m"} {
			if err := apply(field, bad); !apierrors.IsInvalid(err) || !strings.Contains(err.Error(), field) {
				t.Errorf("%s=%q: want Invalid naming the field, got %v", field, bad, err)
			}
		}
		if err := apply(field, "1h30m"); err != nil {
			t.Errorf("%s=1h30m: %v", field, err)
		}
	}
	if err := apply("readyDeadline", "0s"); !apierrors.IsInvalid(err) {
		t.Errorf("a zero deadline would fail every release: got %v", err)
	}
	if err := apply("drainPeriod", "0s"); err != nil {
		t.Errorf("a zero drain is allowed: %v", err)
	}
}

// R1: old and new pods share a Service, so a port change would cut one of them off.
func TestPortCannotChange(t *testing.T) {
	w := newWorld(t)
	w.create(w.group("shop", "web", "orders"))
	g := w.get("shop")
	g.Spec.Members[1].Port = 9090
	if err := w.Update(t.Context(), g); !apierrors.IsInvalid(err) || !strings.Contains(err.Error(), "port cannot be changed") {
		t.Errorf("want a refusal, got %v", err)
	}
	g = w.get("shop")
	extra := member("extra")
	extra.Port = 9090
	g.Spec.Members = append(g.Spec.Members, extra)
	if err := w.Update(t.Context(), g); err != nil {
		t.Errorf("adding a member with another port: %v", err)
	}
}

// R3: all traffic for a member reaches that member's pods and nobody else's.
func TestServicesSelectOneMember(t *testing.T) {
	w := newWorld(t)
	w.startController()
	w.install(w.group("shop", "web", "orders"))
	for _, name := range []string{"web", "orders"} {
		var s corev1.Service
		if err := w.Get(t.Context(), client.ObjectKey{Namespace: w.ns, Name: name}, &s); err != nil {
			t.Fatal(err)
		}
		if want := map[string]string{LabelGroup: "shop", LabelMember: name}; !reflect.DeepEqual(s.Spec.Selector, want) {
			t.Errorf("%s selects %v, want %v", name, s.Spec.Selector, want)
		}
		if p := s.Spec.Ports; len(p) != 1 || p[0].Name != "http" || p[0].Port != 8080 || p[0].TargetPort != intstr.FromInt32(8080) {
			t.Errorf("%s ports = %+v", name, p)
		}
	}
	// Someone edits the Service by hand; podmap puts it back.
	var s corev1.Service
	key := client.ObjectKey{Namespace: w.ns, Name: "web"}
	if err := w.Get(t.Context(), key, &s); err != nil {
		t.Fatal(err)
	}
	s.Spec.Ports[0].TargetPort = intstr.FromInt32(1)
	if err := w.Update(t.Context(), &s); err != nil {
		t.Fatal(err)
	}
	w.eventually("port restored", func() bool {
		return w.Get(t.Context(), key, &s) == nil && s.Spec.Ports[0].TargetPort == intstr.FromInt32(8080)
	})
}

// Objects that carry the group's label but belong to nobody are left alone.
func TestLabelledStrangersAreLeftAlone(t *testing.T) {
	w := newWorld(t)
	labels := map[string]string{LabelGroup: "shop", LabelMember: "stranger", LabelRevision: "0000000000"}
	d := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "stranger", Namespace: w.ns, Labels: labels},
		Spec: appsv1.DeploymentSpec{Selector: &metav1.LabelSelector{MatchLabels: labels}, Template: member("stranger").Template}}
	d.Spec.Template.Labels = labels
	s := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: "stranger", Namespace: w.ns, Labels: labels},
		Spec: corev1.ServiceSpec{Ports: []corev1.ServicePort{{Port: 80}}}}
	w.create(d)
	w.create(s)
	w.startController()
	w.install(w.group("shop", "web"))
	w.always("strangers still exist", func() bool {
		return w.Get(t.Context(), client.ObjectKeyFromObject(d), &appsv1.Deployment{}) == nil &&
			w.Get(t.Context(), client.ObjectKeyFromObject(s), &corev1.Service{}) == nil
	})
	if m := w.get("shop").Status.Members; len(m) != 1 {
		t.Errorf("status counts a stranger: %+v", m)
	}
}

// A blocked release still lets podmap scale the stable revision and remove an abandoned one.
func TestBlockedReleaseStillTendsWhatIsRunning(t *testing.T) {
	w := newWorld(t)
	w.create(&corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: "cache", Namespace: w.ns},
		Spec: corev1.ServiceSpec{Ports: []corev1.ServicePort{{Port: 80}}}})
	w.startController()
	a := w.install(w.group("shop", "web"))
	w.edit("shop", func(g *group) { g.Spec.Members[0].Template.Spec.Containers[0].Image = "web:v2" })
	b := w.waitPhase("shop", preparing).Status.CandidateRevision
	w.waitDeployed("shop", b, 1)

	n := int32(5)
	w.edit("shop", func(g *group) {
		g.Spec.Members[0].Replicas = &n
		g.Spec.Members = append(g.Spec.Members, member("cache"))
		g.Spec.Rollout.ReadyDeadline = &metav1.Duration{Duration: 2 * time.Second}
	})
	w.eventually("only stable is left, scaled to 5", func() bool {
		d := w.deployments("shop")
		return len(d) == 1 && d[0].Labels[LabelRevision] == a && *d[0].Spec.Replicas == 5
	})
	if got := w.waitPhase("shop", failed).Status; !strings.Contains(got.Message, "Service cache already exists") {
		t.Errorf("failure hides its cause: %q", got.Message)
	}
}

// R8: scaling a failed group does not retry it; changing a rollout setting does.
func TestRetryNeedsNewSettings(t *testing.T) {
	w := newWorld(t)
	w.startController()
	g := w.group("shop", "web")
	g.Spec.Rollout.ReadyDeadline = &metav1.Duration{Duration: time.Second}
	w.create(g)
	first := w.waitPhase("shop", failed).Status.PhaseStartedAt

	n := int32(3)
	w.edit("shop", func(g *group) { g.Spec.Members[0].Replicas = &n })
	// A retry would fail again within a second, so check that the original failure still stands.
	if again := w.waitPhase("shop", failed).Status.PhaseStartedAt; !again.Equal(first) {
		t.Errorf("scaling retried the release: failed at %s, then again at %s", first, again)
	}

	w.edit("shop", func(g *group) { g.Spec.Rollout.ReadyDeadline = &metav1.Duration{Duration: time.Minute} })
	if s := w.waitPhase("shop", preparing).Status; s.CandidateRevision != s.Revision || s.FailedRevision != "" {
		t.Errorf("status = %+v", s)
	}
}

// A Deployment name taken by someone else is reported, not mistaken for cache lag.
func TestForeignDeploymentIsReported(t *testing.T) {
	w := newWorld(t)
	stop := w.startController()
	w.create(w.group("shop", "web"))
	rev := w.waitPhase("shop", preparing).Status.CandidateRevision
	w.waitDeployed("shop", rev, 1)
	stop()
	d := w.deployments("shop")[0]
	d.OwnerReferences = nil
	if err := w.Update(t.Context(), &d); err != nil {
		t.Fatal(err)
	}
	w.startController()
	w.eventually("blocked", func() bool {
		return strings.Contains(w.get("shop").Status.Blocked, "Deployment "+d.Name+" already exists")
	})
}

func TestSafeKeepsServerTextOutOfRefusals(t *testing.T) {
	res := schema.GroupResource{Group: "apps", Resource: "deployments"}
	refused := map[string]error{
		"forbidden":   apierrors.NewForbidden(res, "x", errors.New("s3ntinel")),
		"bad request": apierrors.NewBadRequest("s3ntinel"),
	}
	for name, err := range refused {
		got := safe(err, "Deployment", "x")
		var b *blockedError
		if !errors.As(got, &b) || strings.Contains(got.Error(), "s3ntinel") {
			t.Errorf("%s: %v", name, got)
		}
	}
	retry := map[string]error{
		"none":      nil,
		"conflict":  apierrors.NewConflict(res, "x", errors.New("old")),
		"throttled": apierrors.NewTooManyRequests("slow down", 1),
		"server":    apierrors.NewInternalError(errors.New("boom")),
		"network":   errors.New("connection refused"),
	}
	for name, err := range retry {
		if got := safe(err, "Deployment", "x"); got != err {
			t.Errorf("%s should pass through, got %v", name, got)
		}
	}
}

// reconciler builds one that can be called directly, with chosen reads intercepted.
func (w *world) reconciler(funcs interceptor.Funcs) *ReleaseGroupReconciler {
	w.t.Helper()
	c, err := client.NewWithWatch(restConfig, client.Options{Scheme: scheme.Scheme})
	if err != nil {
		w.t.Fatal(err)
	}
	return &ReleaseGroupReconciler{Client: interceptor.NewClient(c, funcs), Live: c, Scheme: scheme.Scheme,
		Recorder: events.NewFakeRecorder(100), BlockedRetry: time.Second}
}

func (w *world) reconcile(r *ReleaseGroupReconciler) ctrl.Result {
	w.t.Helper()
	res, err := r.Reconcile(w.t.Context(), ctrl.Request{NamespacedName: client.ObjectKey{Namespace: w.ns, Name: "shop"}})
	if err != nil {
		w.t.Fatal(err)
	}
	return res
}

// R10: a decision made from a stale ReleaseGroup must not touch the cluster.
func TestStaleGroupChangesNothing(t *testing.T) {
	w := newWorld(t)
	w.create(w.group("shop", "web"))
	stale := w.get("shop")
	w.edit("shop", func(g *group) { g.Spec.Members[0].Template.Spec.Containers[0].Image = "web:v2" })

	r := w.reconciler(interceptor.Funcs{Get: func(
		ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption,
	) error {
		if g, ok := obj.(*group); ok {
			stale.DeepCopyInto(g)
			return nil
		}
		return c.Get(ctx, key, obj, opts...)
	}})
	if res := w.reconcile(r); res.RequeueAfter != conflictRetry {
		t.Errorf("result = %+v, want a quick retry", res)
	}
	if n := len(w.deployments("shop")); n != 0 {
		t.Errorf("a stale read created %d deployments", n)
	}
}

// A stale list of Deployments must not promote a candidate that no longer exists.
func TestStaleDeploymentsDoNotPromote(t *testing.T) {
	w := newWorld(t)
	w.create(w.group("shop", "web"))
	r := w.reconciler(interceptor.Funcs{})
	w.reconcile(r)
	w.makeAvailable("shop", w.get("shop").Status.CandidateRevision)
	stale := w.deployments("shop")
	if err := w.Delete(t.Context(), &w.deployments("shop")[0]); err != nil {
		t.Fatal(err)
	}
	lagging := w.reconciler(interceptor.Funcs{List: func(
		ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption,
	) error {
		if l, ok := list.(*appsv1.DeploymentList); ok {
			l.Items = stale
			return nil
		}
		return c.List(ctx, list, opts...)
	}})
	w.reconcile(lagging)
	if s := w.get("shop").Status; s.Phase != preparing {
		t.Fatalf("promoted a deleted revision: %+v", s)
	}
}

// Availability numbers from before the latest change to a Deployment do not count.
func TestOutdatedAvailabilityDoesNotCount(t *testing.T) {
	w := newWorld(t)
	w.create(w.group("shop", "web"))
	r := w.reconciler(interceptor.Funcs{})
	w.reconcile(r)
	d := w.deployments("shop")[0]
	d.Status = appsv1.DeploymentStatus{ObservedGeneration: d.Generation - 1, Replicas: 1, UpdatedReplicas: 1, ReadyReplicas: 1, AvailableReplicas: 1}
	if err := w.Status().Update(t.Context(), &d); err != nil {
		t.Fatal(err)
	}
	w.reconcile(r)
	if s := w.get("shop").Status; s.Phase != preparing {
		t.Fatalf("promoted on outdated numbers: %+v", s)
	}
	w.makeAvailable("shop", d.Labels[LabelRevision])
	w.reconcile(r)
	if s := w.get("shop").Status; s.Phase != stable {
		t.Fatalf("not promoted once current: %+v", s)
	}
}
