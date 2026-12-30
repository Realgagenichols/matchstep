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
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	releasev1alpha1 "github.com/Realgagenichols/matchstep/api/v1alpha1"
)

const rollingBack = releasev1alpha1.PhaseRollingBack

func steps(pause time.Duration, weights ...int32) []releasev1alpha1.Step {
	out := make([]releasev1alpha1.Step, 0, len(weights))
	for _, n := range weights {
		out = append(out, releasev1alpha1.Step{Weight: n, Pause: &metav1.Duration{Duration: pause}})
	}
	return out
}

// split describes where a member's rules send callers from outside the group, such as "a:90 b:10".
func split(vs *unstructured.Unstructured) string {
	rules, _, _ := unstructured.NestedSlice(vs.Object, "spec", "http")
	if len(rules) == 0 {
		return ""
	}
	last := rules[len(rules)-1].(map[string]any)
	var out []string
	for _, r := range last["route"].([]any) {
		host, _, _ := unstructured.NestedString(r.(map[string]any), "destination", "host")
		weight, found, _ := unstructured.NestedInt64(r.(map[string]any), "weight")
		if !found {
			weight = 100
		}
		out = append(out, fmt.Sprintf("%s:%d", host, weight))
	}
	return strings.Join(out, " ")
}

func (w *world) split(member string) string {
	w.t.Helper()
	vs := newVirtualService()
	if err := w.Get(w.t.Context(), client.ObjectKey{Namespace: w.ns, Name: "matchstep-" + member}, vs); err != nil {
		w.t.Fatal(err)
	}
	return split(vs)
}

// journal records, in order, each change of the entry's split and each deletion of a Deployment or Service.
type journal struct {
	mu    sync.Mutex
	lines []string
}

func (j *journal) add(line string) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if len(j.lines) == 0 || j.lines[len(j.lines)-1] != line {
		j.lines = append(j.lines, line)
	}
}

func (j *journal) read() []string {
	j.mu.Lock()
	defer j.mu.Unlock()
	return slices.Clone(j.lines)
}

// record starts a journal. Splits come from a watch, so none is missed. At each deletion it also notes
// what the entry's rules were at that moment.
func (w *world) record(entry string) *journal {
	w.t.Helper()
	c, err := client.NewWithWatch(restConfig, client.Options{Scheme: scheme.Scheme})
	if err != nil {
		w.t.Fatal(err)
	}
	j := &journal{}
	routes := &unstructured.UnstructuredList{}
	routes.SetGroupVersionKind(newVirtualService().GroupVersionKind())
	for _, list := range []client.ObjectList{routes, &appsv1.DeploymentList{}, &corev1.ServiceList{}} {
		events, err := c.Watch(w.t.Context(), list, client.InNamespace(w.ns))
		if err != nil {
			w.t.Fatal(err)
		}
		go func() {
			for e := range events.ResultChan() {
				switch o := e.Object.(type) {
				case *unstructured.Unstructured:
					if o.GetName() == "matchstep-"+entry && e.Type != watch.Deleted {
						j.add("split " + split(o))
					}
				case *appsv1.Deployment:
					if e.Type == watch.Deleted {
						j.add("deleted deployment " + o.Name)
					}
				case *corev1.Service:
					if e.Type == watch.Deleted {
						j.add("deleted service " + o.Name)
					}
				}
			}
		}()
	}
	return j
}

func (w *world) release(change func(*group)) (next string) {
	w.t.Helper()
	w.edit("shop", change)
	next = w.waitPhase("shop", preparing).Status.CandidateRevision
	w.waitDeployed("shop", next, len(w.get("shop").Spec.Members))
	return next
}

func image(i int, name string) func(*group) {
	return func(g *group) { g.Spec.Members[i].Template.Spec.Containers[0].Image = name }
}

func (w *world) waitWeight(n int32) {
	w.t.Helper()
	w.eventually(fmt.Sprintf("weight %d", n), func() bool { return w.get("shop").Status.Weight == n })
}

// loseAPod makes one member of a revision unavailable.
func (w *world) loseAPod(member, rev string) {
	w.t.Helper()
	for _, d := range w.deployments("shop") {
		if d.Labels[LabelMember] == member && d.Labels[LabelRevision] == rev {
			d.Status.AvailableReplicas, d.Status.ReadyReplicas = 0, 0
			if err := w.Status().Update(w.t.Context(), &d); err != nil {
				w.t.Fatal(err)
			}
		}
	}
}

func before(t *testing.T, lines []string, first, second string) {
	t.Helper()
	i, j := slices.Index(lines, first), slices.Index(lines, second)
	if i < 0 || j < 0 || i > j {
		t.Errorf("want %q before %q in:\n%s", first, second, strings.Join(lines, "\n"))
	}
}

// R5, R6, R7: a whole release, as seen in the cluster's own objects.
func TestReleaseShiftsInStepsAndCleansUpInOrder(t *testing.T) {
	w := newWorld(t)
	w.startController()
	g := w.group("shop", "web", "orders")
	g.Spec.Rollout.Steps = steps(300*time.Millisecond, 10, 50, 100)
	a := w.install(g)
	w.eventually("rules for the installed revision", func() bool { return w.split("web") == "web-"+a+":100" })
	j := w.record("web")

	b := w.release(image(1, "orders:v2"))
	w.makeAvailable("shop", b, "web")
	w.always("no traffic while orders is not ready", func() bool { return w.split("web") == "web-"+a+":100" })
	w.makeAvailable("shop", b)
	w.waitPhase("shop", stable)
	w.eventually("old Services removed", func() bool {
		return slices.Contains(j.read(), "deleted service orders-"+a) && slices.Contains(j.read(), "deleted service web-"+a) && !w.hasSnapshot(a)
	})

	lines := j.read()
	var splits []string
	for _, l := range lines {
		if s, ok := strings.CutPrefix(l, "split "); ok {
			splits = append(splits, s)
		}
	}
	splits = slices.Compact(splits) // a deletion in between can repeat one
	old, next := "web-"+a, "web-"+b
	want := []string{old + ":100", old + ":90 " + next + ":10", old + ":50 " + next + ":50", next + ":100"}
	if !slices.Equal(splits, want) {
		t.Errorf("splits =\n%s\nwant\n%s", strings.Join(splits, "\n"), strings.Join(want, "\n"))
	}
	for _, m := range []string{"web", "orders"} {
		before(t, lines, "split "+next+":100", "deleted deployment shop-"+m+"-"+a)
		before(t, lines, "deleted deployment shop-"+m+"-"+a, "deleted service "+m+"-"+a)
	}
	w.eventually("orders follows", func() bool { return w.split("orders") == "orders-"+b+":100" })
	var snapshots appsv1.ControllerRevisionList
	if err := w.List(t.Context(), &snapshots, client.InNamespace(w.ns)); err != nil || len(snapshots.Items) != 1 {
		t.Errorf("%d snapshots left, want 1 (%v)", len(snapshots.Items), err)
	}
}

// R4: callers outside the mesh use the main Service, which must lead to stable only until promotion.
func TestMainServiceNeverLeadsToACandidate(t *testing.T) {
	w := newWorld(t)
	w.startController()
	selected := func() string {
		var s corev1.Service
		if err := w.Get(t.Context(), client.ObjectKey{Namespace: w.ns, Name: "web"}, &s); err != nil {
			return ""
		}
		return s.Spec.Selector[LabelRevision]
	}
	g := w.group("shop", "web")
	g.Spec.Rollout.Steps = steps(time.Second, 50, 100)
	w.create(g)
	a := w.waitPhase("shop", preparing).Status.CandidateRevision
	w.waitDeployed("shop", a, 1)
	if got := selected(); got != noRevision {
		t.Errorf("before the first revision is ready, web selects %q", got)
	}
	w.makeAvailable("shop", a)
	w.waitPhase("shop", stable)
	w.eventually("web selects the first revision", func() bool { return selected() == a })

	b := w.release(image(0, "web:v2"))
	w.makeAvailable("shop", b)
	w.waitWeight(100)
	if got := selected(); got != a {
		t.Errorf("at 100%% but not promoted, web selects %s, want %s", got, a)
	}
	w.eventually("web follows promotion", func() bool { return selected() == b })
}

// R8: losing a member mid-shift returns all traffic before anything is deleted.
func TestUnhealthyCandidateRollsBackAsAUnit(t *testing.T) {
	w := newWorld(t)
	w.startController()
	g := w.group("shop", "web", "orders")
	g.Spec.Rollout.Steps = steps(time.Minute, 50, 100)
	a := w.install(g)
	j := w.record("web")
	b := w.release(image(0, "web:v2"))
	w.makeAvailable("shop", b)
	w.waitWeight(50)

	w.loseAPod("orders", b)
	w.waitPhase("shop", rollingBack)
	s := w.waitPhase("shop", failed).Status
	if s.StableRevision != a || s.FailedRevision != b || s.Reason != "CandidateUnhealthy" || s.Weight != 0 {
		t.Errorf("status = %+v", s)
	}
	lines := j.read()
	back := slices.Index(lines, "split web-"+a+":50 web-"+b+":50") + 1
	if back == 0 || back >= len(lines) || lines[back] != "split web-"+a+":100" {
		t.Errorf("traffic did not go straight back:\n%s", strings.Join(lines, "\n"))
	}
	for _, m := range []string{"web", "orders"} {
		if i := slices.Index(lines, "deleted deployment shop-"+m+"-"+b); i < back {
			t.Errorf("%s deleted at %d, traffic returned at %d", m, i, back)
		}
	}
	w.always("only stable is left and nothing retries", func() bool {
		return reflect.DeepEqual(w.revisions("shop"), map[string][]string{a: {"orders", "web"}}) && w.get("shop").Status.Phase == failed
	})
}

// A short dip does not end a release.
func TestShortDipIsTolerated(t *testing.T) {
	w := newWorld(t)
	w.startController()
	g := w.group("shop", "web")
	g.Spec.Rollout.Steps = steps(3*time.Second, 50, 100)
	g.Spec.Rollout.UnhealthyTolerance = &metav1.Duration{Duration: 20 * time.Second}
	w.install(g)
	b := w.release(image(0, "web:v2"))
	w.makeAvailable("shop", b)
	w.waitWeight(50)
	w.loseAPod("web", b)
	w.eventually("the dip is noticed", func() bool { return w.get("shop").Status.UnhealthySince != nil })
	w.makeAvailable("shop", b)
	w.eventually("released", func() bool {
		s := w.get("shop").Status
		return s.StableRevision == b && s.UnhealthySince == nil
	})
}

// R9: a third revision waits until the second is completely gone; reverting is a rollback.
func TestSpecChangesMidShift(t *testing.T) {
	for _, tt := range []struct{ name, image, reason string }{
		{"superseded", "web:v3", "Superseded"}, {"reverted", "web:v1", "Reverted"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			w := newWorld(t)
			w.startController()
			g := w.group("shop", "web", "orders")
			g.Spec.Rollout.Steps = steps(time.Minute, 50, 100)
			a := w.install(g)
			b := w.release(image(0, "web:v2"))
			w.makeAvailable("shop", b)
			w.waitWeight(50)

			w.edit("shop", image(0, tt.image))
			if s := w.waitPhase("shop", rollingBack).Status; s.Reason != tt.reason || s.RetiringRevision != b || s.Weight != 0 {
				t.Errorf("status = %+v", s)
			}
			w.eventually("traffic back on stable", func() bool { return w.split("web") == "web-"+a+":100" })
			w.eventually("the next phase, with never more than two revisions", func() bool {
				revs := w.revisions("shop")
				if len(revs) > 2 {
					t.Fatalf("three revisions at once: %v", revs)
				}
				return w.get("shop").Status.Phase == map[string]releasev1alpha1.Phase{"Superseded": preparing, "Reverted": stable}[tt.reason]
			})
			s := w.get("shop").Status
			if s.StableRevision != a || len(w.revisions("shop")[b]) != 0 {
				t.Errorf("status = %+v, revisions %v", s, w.revisions("shop"))
			}
		})
	}
}

// R10: a restart mid-shift neither moves traffic nor starts the step over.
func TestRestartMidShiftKeepsTheWeight(t *testing.T) {
	w := newWorld(t)
	stop := w.startController()
	g := w.group("shop", "web")
	g.Spec.Rollout.Steps = steps(3*time.Second, 50, 100)
	a := w.install(g)
	b := w.release(image(0, "web:v2"))
	w.makeAvailable("shop", b)
	w.waitWeight(50)
	half := "web-" + a + ":50 web-" + b + ":50"
	w.eventually("rules at 50", func() bool { return w.split("web") == half })
	at := w.get("shop").Status.PhaseStartedAt
	stop()

	j := w.record("web")
	w.startController()
	w.waitPhase("shop", stable)
	if lines := j.read(); lines[0] != "split "+half && lines[0] != "split web-"+b+":100" {
		t.Errorf("after the restart the split went to %s", lines[0])
	}
	for _, l := range j.read() {
		if l == "split web-"+a+":100" {
			t.Error("the restart moved traffic back")
		}
	}
	if s := w.get("shop").Status; s.StableRevision != b || !at.Time.Before(s.PhaseStartedAt.Time) {
		t.Errorf("status = %+v", s)
	}
}

// R5: without a proxy, a pod's calls cannot be matched to its revision, so it must not get traffic.
func TestPodsWithoutProxyGetNoTraffic(t *testing.T) {
	w := newWorld(t)
	w.startController()
	a := w.install(w.group("shop", "web"))
	w.noProxy = true
	b := w.release(image(0, "web:v2"))
	w.makeAvailable("shop", b)
	w.eventually("explained", func() bool { return strings.Contains(w.get("shop").Status.Blocked, "no Istio proxy") })
	w.always("no traffic", func() bool {
		return w.get("shop").Status.Phase == preparing && w.split("web") == "web-"+a+":100"
	})
}

func TestInjectionIsRequestedUnlessChosen(t *testing.T) {
	w := newWorld(t)
	g := w.group("shop", "web", "orders")
	g.Spec.Members[1].Template.Labels = map[string]string{injectLabel: "false"}
	w.create(g)
	w.reconcile(w.reconciler(interceptor.Funcs{}))
	got := map[string]string{}
	for _, d := range w.deployments("shop") {
		got[d.Labels[LabelMember]] = d.Spec.Template.Labels[injectLabel]
	}
	if want := map[string]string{"web": "true", "orders": "false"}; !reflect.DeepEqual(got, want) {
		t.Errorf("inject labels = %v, want %v", got, want)
	}
}

// R8: rollback needs the old revision, so matchstep can rebuild it even though the spec has moved on.
func TestStableIsRebuiltDuringARelease(t *testing.T) {
	w := newWorld(t)
	w.startController()
	a := w.install(w.group("shop", "web", "orders"))
	w.release(image(0, "web:v2"))
	name := "shop-web-" + a
	if err := w.Delete(t.Context(), &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: w.ns}}); err != nil {
		t.Fatal(err)
	}
	w.eventually("rebuilt from its snapshot", func() bool {
		for _, d := range w.deployments("shop") {
			if d.Name == name {
				return d.Spec.Template.Spec.Containers[0].Image == "web:v1"
			}
		}
		return false
	})
}

// R4: a new pod's first call can come as soon as it exists, so its rules must exist before it does.
func TestRulesExistBeforePods(t *testing.T) {
	w := newWorld(t)
	w.create(w.group("shop", "web", "orders"))
	created := 0
	r := w.reconciler(interceptor.Funcs{Create: func(
		ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption,
	) error {
		if _, ok := obj.(*appsv1.Deployment); ok {
			created++
			rev := obj.GetLabels()[LabelRevision]
			for _, m := range []string{"web", "orders"} {
				vs := newVirtualService()
				if err := c.Get(ctx, client.ObjectKey{Namespace: w.ns, Name: "matchstep-" + m}, vs); err != nil {
					t.Errorf("creating %s before the rules for %s: %v", obj.GetName(), m, err)
				} else if !strings.Contains(fmt.Sprint(vs.Object["spec"]), m+"-"+rev) {
					t.Errorf("creating %s but the rules for %s do not mention it", obj.GetName(), m)
				}
				if err := c.Get(ctx, client.ObjectKey{Namespace: w.ns, Name: m + "-" + rev}, &corev1.Service{}); err != nil {
					t.Errorf("creating %s before Service %s-%s: %v", obj.GetName(), m, rev, err)
				}
			}
		}
		return c.Create(ctx, obj, opts...)
	}})
	w.reconcile(r)
	if created != 2 {
		t.Errorf("created %d Deployments, want 2", created)
	}
}

// R7: if the rules cannot be changed, traffic has not moved, so nothing after that may happen.
func TestRefusedRulesHoldTheRelease(t *testing.T) {
	w := newWorld(t)
	stop := w.startController()
	g := w.group("shop", "web")
	g.Spec.Rollout.DrainPeriod = &metav1.Duration{}
	a := w.install(g)
	b := w.release(image(0, "web:v2"))
	stop()
	w.makeAvailable("shop", b)
	r := w.reconciler(interceptor.Funcs{Update: func(
		ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption,
	) error {
		if obj.GetName() == "matchstep-web" {
			return forbidden(obj)
		}
		return c.Update(ctx, obj, opts...)
	}})
	for range 8 {
		w.reconcile(r)
		time.Sleep(250 * time.Millisecond)
	}
	s := w.get("shop").Status
	if s.Weight != 100 || s.Phase != shifting || s.StableRevision != a || !strings.Contains(s.Blocked, "matchstep-web") {
		t.Errorf("status = %+v", s)
	}
	if len(w.revisions("shop")[a]) != 1 {
		t.Error("stable was removed although traffic still goes to it")
	}
}

// S1: the rules know the earlier steps, and a retry gets cookies of its own even though the revision is the same.
func TestRetryDoesNotHonourOldCookies(t *testing.T) {
	w := newWorld(t)
	w.startController()
	g := w.group("shop", "web")
	g.Spec.Rollout.Steps = steps(500*time.Millisecond, 10)
	g.Spec.Rollout.Steps = append(g.Spec.Rollout.Steps, steps(time.Minute, 50, 100)...)
	w.install(g)
	rules := func() string {
		vs, err := w.route("matchstep-web")
		if err != nil {
			t.Fatal(err)
		}
		return fmt.Sprint(vs.Object["spec"])
	}
	b := w.release(image(0, "web:v2"))
	w.makeAvailable("shop", b)
	cookie := func(release int) string {
		return fmt.Sprintf("matchstep-shop=%.8s-%d.%s.", w.get("shop").UID, release, b)
	}
	first := cookie(2)
	w.eventually("cookies for the first try", func() bool {
		return strings.Contains(rules(), first+"candidate; Path") && strings.Contains(rules(), first+"stable-50; Path")
	})
	if !strings.Contains(rules(), "stable-10(") {
		t.Errorf("customers held at the 10%% step are not drawn again: %s", rules())
	}
	w.loseAPod("web", b)
	w.waitPhase("shop", failed)

	if again := w.release(func(g *group) { g.Spec.Rollout.UnhealthyTolerance.Duration = 2 * time.Second }); again != b {
		t.Fatalf("not a retry: %s, then %s", b, again)
	}
	w.makeAvailable("shop", b)
	w.eventually("cookies for the retry", func() bool { return strings.Contains(rules(), cookie(3)+"candidate; Path") })
	if strings.Contains(rules(), first) {
		t.Error("cookies from the failed try still count")
	}
	if got := w.get("shop").Status.PastWeights; len(got) != 0 {
		t.Errorf("the retry starts with weights %v from the failed try", got)
	}
}

// S1: customers held at a step that is then edited out of the spec are still drawn with the right odds.
func TestEditedStepsKeepTheirCustomers(t *testing.T) {
	w := newWorld(t)
	w.startController()
	g := w.group("shop", "web")
	g.Spec.Rollout.Steps = steps(time.Second, 10, 100)
	w.install(g)
	b := w.release(image(0, "web:v2"))
	w.makeAvailable("shop", b)
	w.waitWeight(10)
	w.edit("shop", func(g *group) { g.Spec.Rollout.Steps = steps(time.Minute, 20, 50, 100) })
	w.edit("shop", func(g *group) { g.Spec.Rollout.Steps[0].Pause = &metav1.Duration{Duration: time.Second} })
	w.waitWeight(50)
	if got := w.get("shop").Status.PastWeights; !slices.Equal(got, []int32{10, 20}) {
		t.Errorf("past weights = %v, want 10 and 20", got)
	}
	w.eventually("rules for both", func() bool {
		vs, err := w.route("matchstep-web")
		spec := fmt.Sprint(vs.Object["spec"])
		return err == nil && strings.Contains(spec, "stable-10(") && strings.Contains(spec, "stable-20(")
	})
}
