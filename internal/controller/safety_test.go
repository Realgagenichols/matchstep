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
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	releasev1alpha1 "github.com/Realgagenichols/matchstep/api/v1alpha1"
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
	for _, field := range []string{"readyDeadline", "drainPeriod", "propagationDelay", "unhealthyTolerance", "pause"} {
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
	rev := w.get("shop").Status.StableRevision
	for _, name := range []string{"web", "orders"} {
		w.eventually(name+" follows the status", func() bool { return w.service(name).Spec.Selector[LabelRevision] == rev })
		var s corev1.Service
		if err := w.Get(t.Context(), client.ObjectKey{Namespace: w.ns, Name: name}, &s); err != nil {
			t.Fatal(err)
		}
		if want := map[string]string{LabelGroup: "shop", LabelMember: name, LabelRevision: rev}; !reflect.DeepEqual(s.Spec.Selector, want) {
			t.Errorf("%s selects %v, want %v", name, s.Spec.Selector, want)
		}
		if p := s.Spec.Ports; len(p) != 1 || p[0].Name != "http" || p[0].Port != 8080 || p[0].TargetPort != intstr.FromInt32(8080) {
			t.Errorf("%s ports = %+v", name, p)
		}
	}
	// Someone edits the Service by hand; matchstep puts it back.
	var s corev1.Service
	key := client.ObjectKey{Namespace: w.ns, Name: "web"}
	if err := w.Get(t.Context(), key, &s); err != nil {
		t.Fatal(err)
	}
	s.Spec.Ports[0].Port = 81
	s.Spec.Ports[0].TargetPort = intstr.FromInt32(1)
	s.Spec.Ports = append(s.Spec.Ports, corev1.ServicePort{Name: "extra", Port: 82})
	if err := w.Update(t.Context(), &s); err != nil {
		t.Fatal(err)
	}
	w.eventually("ports restored", func() bool {
		return w.Get(t.Context(), key, &s) == nil && len(s.Spec.Ports) == 1 && s.Spec.Ports[0].Port == 8080 && s.Spec.Ports[0].TargetPort == intstr.FromInt32(8080)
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

// A blocked release still lets matchstep scale the stable revision and remove an abandoned one.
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
		if g, ok := obj.(*unstructured.Unstructured); ok {
			raw, err := runtime.DefaultUnstructuredConverter.ToUnstructured(stale)
			g.Object = raw
			g.SetGroupVersionKind(releasev1alpha1.GroupVersion.WithKind("ReleaseGroup"))
			return err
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

// R1: a group Go cannot decode affects only itself, even across a controller restart.
func TestUnreadableGroupAffectsOnlyItself(t *testing.T) {
	const secret = "80801234567"
	w := newWorld(t)
	stop := w.startController()
	healthy := w.install(w.group("healthy", "web"))

	bad := map[string]func(container map[string]any){
		"probe": func(c map[string]any) {
			c["readinessProbe"] = map[string]any{"httpGet": map[string]any{"port": int64(80801234567)}}
		},
	}
	for name, spoil := range bad {
		u, err := runtime.DefaultUnstructuredConverter.ToUnstructured(w.group(name, name))
		if err != nil {
			t.Fatal(err)
		}
		template := u["spec"].(map[string]any)["members"].([]any)[0].(map[string]any)["template"].(map[string]any)
		spoil(template["spec"].(map[string]any)["containers"].([]any)[0].(map[string]any))
		obj := newRawGroup()
		gvk := obj.GroupVersionKind()
		obj.Object = u
		obj.SetGroupVersionKind(gvk)
		w.create(obj)
	}
	blocked := func(name string) string {
		u := newRawGroup()
		if err := w.Get(t.Context(), client.ObjectKey{Namespace: w.ns, Name: name}, u); err != nil {
			t.Fatal(err)
		}
		s, _, _ := unstructured.NestedString(u.Object, "status", "blocked")
		return s
	}
	for name := range bad {
		w.eventually(name+" explained", func() bool { return strings.Contains(blocked(name), "invalid") })
		if strings.Contains(blocked(name), secret) {
			t.Errorf("status quotes the value: %s", blocked(name))
		}
	}
	stop()
	w.startController()
	w.edit("healthy", func(g *group) { g.Spec.Members[0].Template.Spec.Containers[0].Image = "web:v2" })
	if s := w.waitPhase("healthy", preparing).Status; s.StableRevision != healthy {
		t.Errorf("status = %+v", s)
	}

	fixed := newRawGroup()
	fixed.SetNamespace(w.ns)
	fixed.SetName("probe")
	fix := client.RawPatch(types.JSONPatchType, []byte(`[{"op":"remove","path":"/spec/members/0/template/spec/containers/0/readinessProbe"}]`))
	if err := w.Patch(t.Context(), fixed, fix); err != nil {
		t.Fatal(err)
	}
	if s := w.waitPhase("probe", preparing).Status; s.CandidateRevision == "" {
		t.Errorf("status = %+v", s)
	}
	w.eventually("block cleared", func() bool { return blocked("probe") == "" })
}

// R1: removing a member and adding it back is not a way to change its port.
func TestPortCannotChangeByReAdding(t *testing.T) {
	w := newWorld(t)
	w.startController()
	a := w.install(w.group("shop", "web", "orders"))
	w.edit("shop", func(g *group) { g.Spec.Members = g.Spec.Members[:1] })
	w.waitPhase("shop", preparing)
	w.edit("shop", func(g *group) {
		again := member("orders")
		again.Port = 9090
		g.Spec.Members = append(g.Spec.Members, again)
	})
	w.eventually("blocked", func() bool {
		return strings.Contains(w.get("shop").Status.Blocked, "orders still has pods running on port 8080")
	})
	var s corev1.Service
	if err := w.Get(t.Context(), client.ObjectKey{Namespace: w.ns, Name: "orders"}, &s); err != nil {
		t.Fatal(err)
	}
	if s.Spec.Ports[0].Port != 8080 || s.Spec.Ports[0].TargetPort != intstr.FromInt32(8080) {
		t.Errorf("the Service moved away from the running pods: %+v", s.Spec.Ports)
	}
	if got := w.get("shop").Status.StableRevision; got != a {
		t.Errorf("stable = %s, want %s", got, a)
	}
}

// Available pods are not enough: every member's Service must be ours before promotion.
func TestNoPromotionWithoutOurServices(t *testing.T) {
	w := newWorld(t)
	w.create(w.group("shop", "web"))
	r := w.reconciler(interceptor.Funcs{})
	w.reconcile(r)
	service := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: w.ns}}
	if err := w.Delete(t.Context(), service); err != nil {
		t.Fatal(err)
	}
	w.create(&corev1.Service{ObjectMeta: service.ObjectMeta, Spec: corev1.ServiceSpec{Ports: []corev1.ServicePort{{Port: 8080}}}})
	w.makeAvailable("shop", w.get("shop").Status.CandidateRevision)
	w.reconcile(r)
	if s := w.get("shop").Status; s.Phase != preparing {
		t.Fatalf("promoted behind a foreign Service: %+v", s)
	}
}

// A refusal to scale the old revision must not hold back a healthy new one, or other members.
func TestRefusedScalingDoesNotStopPromotion(t *testing.T) {
	w := newWorld(t)
	w.create(w.group("shop", "orders", "web"))
	r := w.reconciler(interceptor.Funcs{})
	w.reconcile(r)
	old := w.get("shop").Status.CandidateRevision
	w.makeAvailable("shop", old)
	w.reconcile(r)

	n := int32(3)
	w.edit("shop", func(g *group) {
		for i := range g.Spec.Members {
			g.Spec.Members[i].Replicas = &n
		}
		g.Spec.Members[0].Template.Spec.Containers[0].Image = "orders:v2"
	})
	refusing := w.reconciler(interceptor.Funcs{Patch: func(
		ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption,
	) error {
		if obj.GetName() == "shop-orders-"+old { // the first in the list
			return forbidden(obj)
		}
		return c.Patch(ctx, obj, patch, opts...)
	}})
	w.reconcile(refusing)
	w.reconcile(refusing)
	got := map[string]int32{}
	for _, d := range w.deployments("shop") {
		if d.Labels[LabelRevision] == old {
			got[d.Labels[LabelMember]] = *d.Spec.Replicas
		}
	}
	if want := map[string]int32{"orders": 1, "web": 3}; !reflect.DeepEqual(got, want) {
		t.Errorf("old replicas = %v, want %v", got, want)
	}
	s := w.get("shop").Status
	if !strings.Contains(s.Blocked, "refused") {
		t.Errorf("refusal not reported: %+v", s)
	}
	w.makeAvailable("shop", s.CandidateRevision)
	w.reconcile(refusing)
	if s := w.get("shop").Status; s.Phase != shifting {
		t.Errorf("a healthy candidate was held back: %+v", s)
	}
}

// A Deployment that is being deleted does not count, however available it looks.
func TestDeploymentBeingDeletedDoesNotCount(t *testing.T) {
	w := newWorld(t)
	w.create(w.group("shop", "web"))
	r := w.reconciler(interceptor.Funcs{})
	w.reconcile(r)
	w.makeAvailable("shop", w.get("shop").Status.CandidateRevision)
	d := w.deployments("shop")[0]
	d.Finalizers = []string{"matchstep.dev/test"}
	if err := w.Update(t.Context(), &d); err != nil {
		t.Fatal(err)
	}
	w.makeAvailable("shop", w.get("shop").Status.CandidateRevision)
	if err := w.Delete(t.Context(), &d); err != nil {
		t.Fatal(err)
	}
	// Deleting bumps the generation; report it as observed so only the deletion mark can stop promotion.
	w.makeAvailable("shop", w.get("shop").Status.CandidateRevision)
	w.reconcile(r)
	if s := w.get("shop").Status; s.Phase != preparing {
		t.Errorf("promoted a revision that is being deleted: %+v", s)
	}
}

// A member that is gone from every running revision can come back on another port.
func TestPortIsFreeOnceTheOldPodsAreGone(t *testing.T) {
	w := newWorld(t)
	w.startController()
	w.install(w.group("shop", "web", "orders"))
	w.edit("shop", func(g *group) { g.Spec.Members = g.Spec.Members[:1] })
	b := w.waitPhase("shop", preparing).Status.CandidateRevision
	w.waitDeployed("shop", b, 1)
	w.makeAvailable("shop", b)
	w.waitPhase("shop", draining)
	w.edit("shop", func(g *group) { // while the old orders pods still run
		again := member("orders")
		again.Port = 9090
		g.Spec.Members = append(g.Spec.Members, again)
	})
	c := w.waitPhase("shop", preparing).Status.CandidateRevision
	w.waitDeployed("shop", c, 2)
	w.makeAvailable("shop", c)
	w.eventually("released on the new port", func() bool {
		var s corev1.Service
		if err := w.Get(t.Context(), client.ObjectKey{Namespace: w.ns, Name: "orders"}, &s); err != nil {
			t.Fatal(err)
		}
		status := w.get("shop").Status
		return status.StableRevision == c && status.Blocked == "" && s.Spec.Ports[0].Port == 9090
	})
}

// R1: a quantity with a huge exponent takes hours to parse, which would freeze every group.
func TestSlowQuantitiesAreRejected(t *testing.T) {
	w := newWorld(t)
	try := func(cpu string) error {
		u, err := runtime.DefaultUnstructuredConverter.ToUnstructured(w.group("shop", "web"))
		if err != nil {
			t.Fatal(err)
		}
		obj := newRawGroup()
		obj.Object["spec"] = u["spec"]
		obj.SetNamespace(w.ns)
		obj.SetGenerateName("shop-")
		template := u["spec"].(map[string]any)["members"].([]any)[0].(map[string]any)["template"].(map[string]any)
		container := template["spec"].(map[string]any)["containers"].([]any)[0].(map[string]any)
		container["resources"] = map[string]any{"limits": map[string]any{"cpu": cpu}}
		return w.Create(t.Context(), obj)
	}
	for _, bad := range []string{"1e-2147483647", "1E+999", "1e1.5"} {
		if err := try(bad); !apierrors.IsInvalid(err) {
			t.Errorf("%s: want Invalid, got %v", bad, err)
		}
	}
	for _, good := range []string{"1", "100m", "1.5", "1e3", "1e+3", "2E", "128Mi"} {
		if err := try(good); err != nil {
			t.Errorf("%s: %v", good, err)
		}
	}
}

func forbidden(obj client.Object) error {
	return apierrors.NewForbidden(schema.GroupResource{Resource: "objects"}, obj.GetName(), errors.New("policy"))
}
