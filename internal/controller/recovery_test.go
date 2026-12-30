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
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	releasev1alpha1 "github.com/Realgagenichols/matchstep/api/v1alpha1"
)

// These tests damage something mid-release, or have the API server refuse a change, and check that
// traffic still ends up where status says it is.

// shiftTo50 installs web and orders, then takes a new web halfway and stays there.
func (w *world) shiftTo50() (a, b string) {
	w.t.Helper()
	g := w.group("shop", "web", "orders")
	g.Spec.Rollout.Steps = steps(time.Minute, 50, 100)
	a = w.install(g)
	b = w.release(image(0, "web:v2"))
	w.makeAvailable("shop", b)
	w.eventually("rules at 50", func() bool { return w.split("web") == "web-"+a+":50 web-"+b+":50" })
	return a, b
}

func (w *world) service(name string) *corev1.Service {
	w.t.Helper()
	var s corev1.Service
	if err := w.Get(w.t.Context(), client.ObjectKey{Namespace: w.ns, Name: name}, &s); err != nil {
		w.t.Fatal(err)
	}
	return &s
}

func (w *world) route(name string) (*unstructured.Unstructured, error) {
	vs := newVirtualService()
	return vs, w.Get(w.t.Context(), client.ObjectKey{Namespace: w.ns, Name: name}, vs)
}

func (w *world) replicas(member, rev string) int32 {
	for _, d := range w.deployments("shop") {
		if d.Labels[LabelMember] == member && d.Labels[LabelRevision] == rev {
			return *d.Spec.Replicas
		}
	}
	return -1
}

func (w *world) deleteSnapshot(rev string) {
	w.t.Helper()
	if err := w.Delete(w.t.Context(), &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: "shop-" + rev, Namespace: w.ns}}); err != nil {
		w.t.Fatal(err)
	}
}

func (w *world) hasSnapshot(rev string) bool {
	return w.Get(w.t.Context(), client.ObjectKey{Namespace: w.ns, Name: "shop-" + rev}, &appsv1.ControllerRevision{}) == nil
}

// R8: rollback works even when the record of the stable revision is lost.
func TestRollbackSurvivesLosingStablesSnapshot(t *testing.T) {
	w := newWorld(t)
	w.startController()
	a, b := w.shiftTo50()
	w.deleteSnapshot(a)
	w.eventually("snapshot rebuilt", func() bool { return w.hasSnapshot(a) })
	w.loseAPod("orders", b)
	w.waitPhase("shop", failed)
	if got := w.split("web"); got != "web-"+a+":100" {
		t.Errorf("split = %s", got)
	}
	// The rebuilt record is good enough to rebuild from.
	name := "shop-web-" + a
	if err := w.Delete(t.Context(), &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: w.ns}}); err != nil {
		t.Fatal(err)
	}
	w.eventually("Deployment rebuilt", func() bool {
		var d appsv1.Deployment
		return w.Get(t.Context(), client.ObjectKey{Namespace: w.ns, Name: name}, &d) == nil &&
			d.Spec.Template.Spec.Containers[0].Image == "web:v1"
	})
}

// R8: nor does losing the record of the revision being rolled back, with none of its pods left.
func TestRollbackSurvivesLosingTheCandidate(t *testing.T) {
	w := newWorld(t)
	stop := w.startController()
	a, b := w.shiftTo50()
	stop()
	w.deleteSnapshot(b)
	for _, m := range []string{"web", "orders"} {
		if err := w.Delete(t.Context(), &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "shop-" + m + "-" + b, Namespace: w.ns}}); err != nil {
			t.Fatal(err)
		}
	}
	w.edit("shop", image(0, "web:v1"))
	w.startController()
	w.waitPhase("shop", stable)
	if got := w.split("web"); got != "web-"+a+":100" {
		t.Errorf("split = %s", got)
	}
}

// R10: a record rebuilt while a Deployment is also missing must not forget that member.
func TestLostSnapshotAndDeploymentAreBothRestored(t *testing.T) {
	w := newWorld(t)
	stop := w.startController()
	a := w.install(w.group("shop", "web", "orders"))
	w.eventually("rules", func() bool { return w.split("web") == "web-"+a+":100" })
	stop()
	w.deleteSnapshot(a)
	if err := w.Delete(t.Context(), &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "shop-orders-" + a, Namespace: w.ns}}); err != nil {
		t.Fatal(err)
	}
	w.startController()
	w.eventually("orders is back", func() bool { return w.replicas("orders", a) == 1 && w.hasSnapshot(a) })
}

// R7: rules whose labels were removed are still ours to correct.
func TestRulesWithoutLabelsAreStillManaged(t *testing.T) {
	w := newWorld(t)
	w.startController()
	a, b := w.shiftTo50()
	vs, err := w.route("matchstep-web")
	if err != nil {
		t.Fatal(err)
	}
	patch := client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"labels":null}}`))
	if err := w.Patch(t.Context(), vs, patch); err != nil {
		t.Fatal(err)
	}
	w.eventually("labels restored", func() bool {
		vs, err := w.route("matchstep-web")
		return err == nil && vs.GetLabels()[LabelGroup] == "shop"
	})
	w.loseAPod("orders", b)
	w.waitPhase("shop", failed)
	if got := w.split("web"); got != "web-"+a+":100" {
		t.Errorf("split = %s", got)
	}
}

// R4: a hand edit to the rules is undone without waiting for anything else to happen.
func TestEditedRulesAreRestored(t *testing.T) {
	w := newWorld(t)
	w.startController()
	a := w.install(w.group("shop", "web"))
	want := "web-" + a + ":100"
	w.eventually("rules", func() bool { return w.split("web") == want })
	w.always("settled", func() bool { return w.split("web") == want })
	vs, err := w.route("matchstep-web")
	if err != nil {
		t.Fatal(err)
	}
	if err := unstructured.SetNestedSlice(vs.Object, []any{}, "spec", "http"); err != nil {
		t.Fatal(err)
	}
	if err := w.Update(t.Context(), vs); err != nil {
		t.Fatal(err)
	}
	w.eventually("restored", func() bool { return w.split("web") == want })
}

// R7: callers outside the mesh follow the main Service. If it cannot be moved, the old pods must stay.
func TestRefusedServiceKeepsTheOldPods(t *testing.T) {
	w := newWorld(t)
	stop := w.startController()
	g := w.group("shop", "web")
	g.Spec.Rollout.DrainPeriod = &metav1.Duration{}
	a := w.install(g)
	b := w.release(image(0, "web:v2"))
	stop()
	w.makeAvailable("shop", b)
	refuse := true
	r := w.reconciler(interceptor.Funcs{Patch: func(
		ctx context.Context, c client.WithWatch, obj client.Object, p client.Patch, opts ...client.PatchOption,
	) error {
		if _, ok := obj.(*corev1.Service); ok && refuse {
			return forbidden(obj)
		}
		return c.Patch(ctx, obj, p, opts...)
	}})
	pass := func(until func() bool) {
		for end := time.Now().Add(10 * time.Second); !until() && time.Now().Before(end); time.Sleep(100 * time.Millisecond) {
			w.reconcile(r)
		}
	}
	pass(func() bool { return w.get("shop").Status.Phase == draining })
	after := time.Now().Add(1500 * time.Millisecond)
	pass(func() bool { return time.Now().After(after) })
	s := w.get("shop").Status
	if s.Phase != draining || !strings.Contains(s.Blocked, "Service web") || len(w.revisions("shop")[a]) != 1 {
		t.Fatalf("status = %+v, revisions %v", s, w.revisions("shop"))
	}
	refuse = false
	pass(func() bool { return w.get("shop").Status.Phase == stable })
	if got := w.service("web").Spec.Selector[LabelRevision]; w.get("shop").Status.Phase != stable || got != b {
		t.Errorf("status = %+v, web selects %s", w.get("shop").Status, got)
	}
}

// R4: the main Service follows promotion at once, so those callers get the whole drain period to move.
func TestMainServiceMovesBeforeTheDrain(t *testing.T) {
	w := newWorld(t)
	w.startController()
	g := w.group("shop", "web")
	g.Spec.Rollout.DrainPeriod = &metav1.Duration{Duration: time.Minute}
	w.install(g)
	b := w.release(image(0, "web:v2"))
	w.makeAvailable("shop", b)
	w.waitPhase("shop", draining)
	w.eventually("web selects the new revision", func() bool { return w.service("web").Spec.Selector[LabelRevision] == b })
	if got := w.get("shop").Status.Phase; got != draining {
		t.Errorf("phase = %s", got)
	}
}

// R8: one member's rules being refused must not keep another member's traffic on a broken revision.
func TestOneRefusalDoesNotStopTheRest(t *testing.T) {
	w := newWorld(t)
	stop := w.startController()
	others := []string{"m1", "m2", "m3", "m4", "m5"}
	a := w.install(w.group("shop", append([]string{"web"}, others...)...))
	w.eventually("rules", func() bool { return w.split("web") == "web-"+a+":100" })
	stop()
	r := w.reconciler(interceptor.Funcs{
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if obj.GetName() != "matchstep-web" {
				return forbidden(obj)
			}
			return c.Update(ctx, obj, opts...)
		},
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, p client.Patch, opts ...client.PatchOption) error {
			if _, ok := obj.(*corev1.Service); ok && obj.GetName() != "web" {
				return forbidden(obj)
			}
			return c.Patch(ctx, obj, p, opts...)
		},
	})
	for range 3 { // the order is random, so once could be luck
		for _, m := range append([]string{"web"}, others...) {
			vs, err := w.route("matchstep-" + m)
			if err != nil {
				t.Fatal(err)
			}
			if err := unstructured.SetNestedSlice(vs.Object, []any{}, "spec", "http"); err != nil {
				t.Fatal(err)
			}
			if err := w.Update(t.Context(), vs); err != nil {
				t.Fatal(err)
			}
			s := w.service(m)
			s.Spec.Selector[LabelRevision] = "elsewhere"
			if err := w.Update(t.Context(), s); err != nil {
				t.Fatal(err)
			}
		}
		w.reconcile(r)
		if got := w.split("web"); got != "web-"+a+":100" {
			t.Errorf("rules for web were not corrected: %q", got)
		}
		if got := w.service("web").Spec.Selector[LabelRevision]; got != a {
			t.Errorf("Service web was not corrected: %q", got)
		}
	}
}

// R8: editing the group while the candidate is failing does not buy it more time.
func TestEditingDuringAnOutageDoesNotDelayRollback(t *testing.T) {
	w := newWorld(t)
	w.startController()
	a, b := w.shiftTo50()
	n := int32(3)
	w.loseAPod("orders", b)
	w.edit("shop", func(g *group) {
		g.Spec.Members[1].Replicas = &n
		g.Spec.Rollout.Steps[0].Pause = &metav1.Duration{Duration: 2 * time.Minute}
	})
	w.waitPhase("shop", failed)
	if got := w.split("web"); got != "web-"+a+":100" {
		t.Errorf("split = %s", got)
	}
}

// R2, R8: scaling up mid-shift holds the step until the new pods are there; it is not a failure.
func TestScalingUpMidShiftHolds(t *testing.T) {
	w := newWorld(t)
	w.startController()
	g := w.group("shop", "web")
	g.Spec.Rollout.Steps = steps(1500*time.Millisecond, 50, 100)
	a := w.install(g)
	b := w.release(image(0, "web:v2"))
	w.makeAvailable("shop", b)
	w.waitWeight(50)
	n := int32(3)
	w.edit("shop", func(g *group) { g.Spec.Members[0].Replicas = &n })
	w.eventually("both revisions scaled", func() bool { return w.replicas("web", a) == 3 && w.replicas("web", b) == 3 })
	for range 3 { // longer than both the pause and the unhealthy tolerance
		w.always("held at 50", func() bool { return w.get("shop").Status.Weight == 50 })
	}
	if got := w.get("shop").Status.Message; !strings.Contains(got, "holding at 50%") {
		t.Errorf("the hold is not explained: %q", got)
	}
	w.makeAvailable("shop", b)
	w.waitPhase("shop", stable)
	if got := w.get("shop").Status.StableRevision; got != b {
		t.Errorf("stable = %s, want %s", got, b)
	}
}

// R2: a lower count released with a new image is for the new pods; the old ones still carry the traffic.
func TestScalingDownWithAReleaseSparesStable(t *testing.T) {
	w := newWorld(t)
	w.startController()
	three, one := int32(3), int32(1)
	g := w.group("shop", "web")
	g.Spec.Members[0].Replicas = &three
	a := w.install(g)
	b := w.release(func(g *group) {
		image(0, "web:v2")(g)
		g.Spec.Members[0].Replicas = &one
	})
	w.always("stable keeps its pods", func() bool { return w.replicas("web", a) == 3 && w.replicas("web", b) == 1 })
	if err := w.Delete(t.Context(), &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "shop-web-" + a, Namespace: w.ns}}); err != nil {
		t.Fatal(err)
	}
	w.eventually("rebuilt", func() bool { return w.replicas("web", a) >= 0 })
	if got := w.replicas("web", a); got != 3 {
		t.Errorf("stable was rebuilt with %d replicas, want 3", got)
	}
}

// R2: a Deployment rebuilt later gets the current count, not the one it was first released with.
func TestRebuiltDeploymentHasCurrentReplicas(t *testing.T) {
	w := newWorld(t)
	w.create(w.group("shop", "web"))
	r := w.reconciler(interceptor.Funcs{Patch: func(
		ctx context.Context, c client.WithWatch, obj client.Object, p client.Patch, opts ...client.PatchOption,
	) error {
		if _, ok := obj.(*appsv1.Deployment); ok {
			t.Error("rebuilt with the wrong count and corrected afterwards")
		}
		return c.Patch(ctx, obj, p, opts...)
	}})
	w.reconcile(r)
	rev := w.get("shop").Status.CandidateRevision
	w.makeAvailable("shop", rev)
	w.reconcile(r)
	w.reconcile(r)
	if err := w.Delete(t.Context(), &w.deployments("shop")[0]); err != nil {
		t.Fatal(err)
	}
	n := int32(3)
	w.edit("shop", func(g *group) { g.Spec.Members[0].Replicas = &n })
	w.reconcile(r)
	if got := w.replicas("web", rev); got != 3 {
		t.Errorf("replicas = %d, want 3", got)
	}
}

// R1, R4: with a new image too, a re-added member still cannot move the Service off the running pods.
func TestPortConflictNeverMovesTheService(t *testing.T) {
	w := newWorld(t)
	w.startController()
	w.install(w.group("shop", "web", "orders"))
	w.edit("shop", func(g *group) { g.Spec.Members = g.Spec.Members[:1] })
	w.waitPhase("shop", preparing)
	w.edit("shop", func(g *group) {
		again := member("orders")
		again.Port = 9090
		again.Template.Spec.Containers[0].Image = "orders:v2"
		g.Spec.Members = append(g.Spec.Members, again)
	})
	steady := func() bool { return w.service("orders").Spec.Ports[0].Port == 8080 }
	w.eventually("blocked", func() bool {
		return strings.Contains(w.get("shop").Status.Blocked, "orders still has pods running on port 8080")
	})
	for range 3 {
		w.always("the Service stays on the port in use", steady)
	}
}

// R5, R8: healthy pods behind a Service someone else owns cannot answer, so they do not keep their traffic.
func TestCandidateWithoutItsServiceIsRolledBack(t *testing.T) {
	w := newWorld(t)
	stop := w.startController()
	a, b := w.shiftTo50()
	stop()
	theirs := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: "orders-" + b, Namespace: w.ns}}
	if err := w.Delete(t.Context(), theirs); err != nil {
		t.Fatal(err)
	}
	theirs = &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: theirs.Name, Namespace: w.ns},
		Spec: corev1.ServiceSpec{Ports: []corev1.ServicePort{{Port: 8080}}}}
	w.create(theirs)
	w.startController()
	w.waitPhase("shop", failed)
	if got := w.split("web"); got != "web-"+a+":100" {
		t.Errorf("split = %s", got)
	}
}

// R9: a rollback does not wait for names that only the next revision needs.
func TestRollbackDoesNotWaitForTheNextRevision(t *testing.T) {
	w := newWorld(t)
	w.startController()
	a, b := w.shiftTo50()
	w.create(&corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: "cache", Namespace: w.ns},
		Spec: corev1.ServiceSpec{Ports: []corev1.ServicePort{{Port: 8080}}}})
	w.edit("shop", func(g *group) { g.Spec.Members = append(g.Spec.Members, member("cache")) })
	s := w.waitPhase("shop", preparing).Status
	if s.StableRevision != a || s.CandidateRevision == b || w.split("web") != "web-"+a+":100" {
		t.Errorf("status = %+v, split %s", s, w.split("web"))
	}
	w.eventually("the new block is explained", func() bool {
		return strings.Contains(w.get("shop").Status.Blocked, "Service cache already exists")
	})
}

// R5: a candidate whose Services were refused gets no pods, because they could not be reached.
func TestNoPodsBehindARefusedService(t *testing.T) {
	w := newWorld(t)
	w.create(w.group("shop", "web"))
	r := w.reconciler(interceptor.Funcs{Create: func(
		ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption,
	) error {
		if _, ok := obj.(*corev1.Service); ok {
			return forbidden(obj)
		}
		return c.Create(ctx, obj, opts...)
	}})
	w.reconcile(r)
	if d := w.deployments("shop"); len(d) != 0 {
		t.Errorf("created %s", d[0].Name)
	}
	if s := w.get("shop").Status; !strings.Contains(s.Blocked, "Service web") {
		t.Errorf("blocked = %q", s.Blocked)
	}
}

// R7: a revision is not gone until its last pod is, and its Services stay until then.
func TestRemovalWaitsForTheLastPod(t *testing.T) {
	w := newWorld(t)
	w.startController()
	a := w.install(w.group("shop", "web"))
	b := w.release(image(0, "web:v2"))
	// The harness removes pods along with their Deployment. Tie this one to the new Deployment, so it stays.
	slow := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "slow", Namespace: w.ns, Annotations: map[string]string{"deployment": "shop-web-" + b},
			Labels: map[string]string{LabelGroup: "shop", LabelMember: "web", LabelRevision: a}},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: istioProxy, Image: "proxy"}}},
	}
	w.create(slow)
	w.makeAvailable("shop", b)
	w.waitPhase("shop", releasev1alpha1.PhaseRemoving)
	w.eventually("old Deployment deleted", func() bool { return len(w.revisions("shop")[a]) == 0 })
	for range 2 {
		w.always("still removing", func() bool {
			w.service("web-" + a)
			return w.get("shop").Status.Phase == releasev1alpha1.PhaseRemoving
		})
	}
	if err := w.Delete(t.Context(), slow, client.GracePeriodSeconds(0)); err != nil {
		t.Fatal(err)
	}
	w.waitPhase("shop", stable)
}

// R7: a member that is gone leaves nothing behind.
func TestRemovedMemberLeavesNothing(t *testing.T) {
	w := newWorld(t)
	w.startController()
	w.install(w.group("shop", "web", "orders"))
	if _, err := w.route("matchstep-orders"); err != nil {
		t.Fatal(err)
	}
	b := w.release(func(g *group) { g.Spec.Members = g.Spec.Members[:1] })
	w.makeAvailable("shop", b)
	w.waitPhase("shop", stable)
	w.eventually("rules and Service removed", func() bool {
		_, err := w.route("matchstep-orders")
		gone := w.Get(t.Context(), client.ObjectKey{Namespace: w.ns, Name: "orders"}, &corev1.Service{})
		return apierrors.IsNotFound(err) && apierrors.IsNotFound(gone)
	})
}

// R6: customers arriving through a gateway are split by the same weights.
func TestGatewayTrafficIsSplitToo(t *testing.T) {
	w := newWorld(t)
	w.startController()
	g := w.group("shop", "web")
	g.Spec.Ingress = &releasev1alpha1.Ingress{Gateways: []string{"edge/public"}, Hosts: []string{"shop.example"}}
	g.Spec.Rollout.Steps = steps(time.Minute, 50, 100)
	a := w.install(g)
	b := w.release(image(0, "web:v2"))
	w.makeAvailable("shop", b)
	w.eventually("gateway rules at 50", func() bool {
		vs, err := w.route("matchstep-ingress.shop")
		if err != nil {
			return false
		}
		hosts, _, _ := unstructured.NestedStringSlice(vs.Object, "spec", "hosts")
		return len(hosts) == 1 && hosts[0] == "shop.example" && split(vs) == "web-"+a+":50 web-"+b+":50"
	})
}

// R7, R8: exposing a member differently makes the API server fill in fields that are not matchstep's business.
func TestNodePortServiceDoesNotStopReleases(t *testing.T) {
	w := newWorld(t)
	w.startController()
	w.shiftTo50()
	s := w.service("web")
	s.Spec.Type = corev1.ServiceTypeNodePort
	if err := w.Update(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	port := w.service("web").Spec.Ports[0].NodePort
	if port == 0 {
		t.Fatal("no node port, so this proves nothing")
	}
	w.edit("shop", image(0, "web:v1"))
	w.waitPhase("shop", stable)
	c := w.release(image(0, "web:v3"))
	w.edit("shop", func(g *group) { g.Spec.Rollout.Steps = steps(0, 100) })
	w.makeAvailable("shop", c)
	w.waitPhase("shop", stable)
	if got := w.service("web").Spec; got.Selector[LabelRevision] != c || got.Ports[0].NodePort != port {
		t.Errorf("web = %+v, want revision %s on node port %d", got, c, port)
	}
}

// R4: Istio skips our rules on a port it does not take for HTTP, so nobody may change that.
func TestPortProtocolIsRestored(t *testing.T) {
	w := newWorld(t)
	w.startController()
	w.shiftTo50()
	s := w.service("orders")
	s.Spec.Type = corev1.ServiceTypeNodePort
	if err := w.Update(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	port, tcp := s.Spec.Ports[0].NodePort, "tcp"
	w.eventually("changed", func() bool {
		s := w.service("orders")
		s.Spec.Ports[0].AppProtocol = &tcp
		return w.Update(t.Context(), s) == nil
	})
	w.eventually("restored", func() bool { return w.service("orders").Spec.Ports[0].AppProtocol == nil })
	if got := w.service("orders").Spec.Ports[0].NodePort; got != port || port == 0 {
		t.Errorf("node port = %d, want %d", got, port)
	}
}

// R2, R8: stable takes all traffic back when the release that lowered the count fails or is replaced.
func TestStableKeepsItsPodsWhenTheReleaseEnds(t *testing.T) {
	for _, ending := range []string{"failed", "superseded"} {
		t.Run(ending, func(t *testing.T) {
			w := newWorld(t)
			w.startController()
			three, one := int32(3), int32(1)
			g := w.group("shop", "web")
			g.Spec.Members[0].Replicas = &three
			g.Spec.Rollout.Steps = steps(time.Minute, 50, 100)
			a := w.install(g)
			b := w.release(func(g *group) {
				image(0, "web:v2")(g)
				g.Spec.Members[0].Replicas = &one
			})
			if ending == "superseded" {
				w.edit("shop", image(0, "web:v3"))
				w.eventually("the next revision", func() bool {
					c := w.get("shop").Status.CandidateRevision
					return c != "" && c != b
				})
			} else {
				w.makeAvailable("shop", b)
				w.waitWeight(50)
				w.loseAPod("web", b)
				w.waitPhase("shop", failed)
			}
			w.always("stable keeps its pods", func() bool { return w.replicas("web", a) == 3 })
			w.edit("shop", image(0, "web:v1"))
			w.eventually("the lower count applies once stable is what the spec asks for", func() bool { return w.replicas("web", a) == 1 })
		})
	}
}

// R8, R10: a record with a member missing is reported, and never stored as if it were the whole revision.
func TestPartialRecordIsNotTrusted(t *testing.T) {
	w := newWorld(t)
	stop := w.startController()
	a, _ := w.shiftTo50()
	stop()
	w.deleteSnapshot(a)
	if err := w.Delete(t.Context(), &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "shop-orders-" + a, Namespace: w.ns}}); err != nil {
		t.Fatal(err)
	}
	w.startController()
	w.eventually("reported", func() bool { return strings.Contains(w.get("shop").Status.Blocked, "missing members: orders") })
	w.edit("shop", image(0, "web:v1"))
	w.waitPhase("shop", stable)
	w.eventually("orders is back", func() bool {
		return w.replicas("orders", a) == 1 && w.hasSnapshot(a) && w.get("shop").Status.Blocked == ""
	})
}

// R8: a gateway setting Istio refuses must not keep customers on a revision that failed.
func TestRefusedIngressEditDoesNotStopRollback(t *testing.T) {
	w := newWorld(t)
	stop := w.startController()
	g := w.group("shop", "web")
	g.Spec.Ingress = &releasev1alpha1.Ingress{Gateways: []string{"edge"}, Hosts: []string{"shop.example"}}
	g.Spec.Rollout.Steps = steps(time.Minute, 50, 100)
	a := w.install(g)
	b := w.release(image(0, "web:v2"))
	w.makeAvailable("shop", b)
	gateway := func() string {
		vs, err := w.route("matchstep-ingress.shop")
		if err != nil {
			return ""
		}
		return split(vs)
	}
	w.eventually("rules at 50", func() bool { return gateway() == "web-"+a+":50 web-"+b+":50" })
	stop()
	w.edit("shop", func(g *group) { g.Spec.Ingress.Hosts = []string{"refused.example"} })
	r := w.reconciler(interceptor.Funcs{Update: func(
		ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption,
	) error {
		if u, ok := obj.(*unstructured.Unstructured); ok {
			if hosts, _, _ := unstructured.NestedStringSlice(u.Object, "spec", "hosts"); len(hosts) > 0 && hosts[0] == "refused.example" {
				return forbidden(obj)
			}
		}
		return c.Update(ctx, obj, opts...)
	}})
	w.loseAPod("web", b)
	w.eventually("customers back on stable", func() bool {
		w.reconcile(r)
		return gateway() == "web-"+a+":100"
	})
	if s := w.get("shop").Status; !strings.Contains(s.Blocked, "matchstep-ingress.shop") {
		t.Errorf("the refusal is not reported: %+v", s)
	}
}

// R8: waiting for extra pods must not hide that the candidate cannot be reached.
func TestScalingUpDoesNotHideALostService(t *testing.T) {
	w := newWorld(t)
	stop := w.startController()
	a, b := w.shiftTo50()
	stop()
	n := int32(3)
	w.edit("shop", func(g *group) { g.Spec.Members[0].Replicas = &n })
	old := w.service("orders-" + b)
	if err := w.Delete(t.Context(), old); err != nil {
		t.Fatal(err)
	}
	w.create(&corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: old.Name, Namespace: w.ns},
		Spec: corev1.ServiceSpec{Ports: []corev1.ServicePort{{Port: 8080}}}})
	w.startController()
	w.waitPhase("shop", failed)
	if got := w.split("web"); got != "web-"+a+":100" {
		t.Errorf("split = %s", got)
	}
}

// R9: pods on a node that died are never confirmed gone, and must not block every later release.
// A real API server will not backdate a deletion, so this one uses a fake.
func TestPodsOnADeadNodeAreGivenUp(t *testing.T) {
	shop := &group{ObjectMeta: metav1.ObjectMeta{Name: "shop", Namespace: "default"}}
	shop.Status.RetiringRevision = "old"
	pod := func(name string, deadline time.Duration) *corev1.Pod {
		d := metav1.NewTime(time.Now().Add(deadline))
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default", DeletionTimestamp: &d,
			Finalizers: []string{"test/hold"}, Labels: map[string]string{LabelGroup: "shop", LabelRevision: "old"}}}
	}
	lost := pod("lost", -lostPodGrace-time.Second)
	running := pod("running", 0)
	running.DeletionTimestamp, running.Finalizers = nil, nil
	for _, tt := range []struct {
		name string
		pods []client.Object
		want bool
	}{
		{"none left", nil, true},
		{"long overdue", []client.Object{lost}, true},
		{"not told to stop", []client.Object{lost, running}, false},
		{"shutting down", []client.Object{lost, pod("closing", 20*time.Second)}, false},
		{"a little late", []client.Object{lost, pod("late", -lostPodGrace/2)}, false},
	} {
		r := &ReleaseGroupReconciler{Live: fake.NewClientBuilder().WithObjects(tt.pods...).Build()}
		if got, err := r.retiringGone(t.Context(), shop); err != nil || got != tt.want {
			t.Errorf("%s: gone = %v, %v; want %v", tt.name, got, err, tt.want)
		}
	}
}
