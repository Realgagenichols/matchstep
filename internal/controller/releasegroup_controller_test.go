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
	"encoding/json"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/controller-runtime/pkg/client"

	releasev1alpha1 "github.com/Realgagenichols/matchstep/api/v1alpha1"
)

const (
	preparing = releasev1alpha1.PhasePreparing
	shifting  = releasev1alpha1.PhaseShifting
	draining  = releasev1alpha1.PhaseDraining
	stable    = releasev1alpha1.PhaseStable
	failed    = releasev1alpha1.PhaseFailed
)

type group = releasev1alpha1.ReleaseGroup

// R1: valid group.
func TestValidGroupGetsDefaultsAndARevision(t *testing.T) {
	w := newWorld(t)
	w.startController()
	plain := w.group("shop", "web", "orders", "pricing")
	plain.Spec.Rollout = releasev1alpha1.RolloutSettings{}
	w.create(plain)
	g := w.waitPhase("shop", preparing)
	if len(g.Status.Revision) != 10 || g.Status.Revision != g.Status.CandidateRevision {
		t.Errorf("revision %q, candidate %q", g.Status.Revision, g.Status.CandidateRevision)
	}
	var weights []int32
	for _, s := range g.Spec.Rollout.Steps {
		weights = append(weights, s.Weight)
	}
	if !slices.Equal(weights, []int32{10, 50, 100}) {
		t.Errorf("default steps = %v", weights)
	}
}

// R1: invalid groups are rejected, each by its own rule.
func TestInvalidGroupIsRejected(t *testing.T) {
	w := newWorld(t)
	steps := func(weights ...int32) func(*group) {
		return func(g *group) {
			g.Spec.Rollout.Steps = nil
			for _, n := range weights {
				g.Spec.Rollout.Steps = append(g.Spec.Rollout.Steps, releasev1alpha1.Step{Weight: n})
			}
		}
	}
	tests := map[string]struct {
		change func(*group)
		want   []string
	}{
		"duplicate member": {func(g *group) { g.Spec.Members[1].Name = "web" }, []string{"spec.members[1]", "Duplicate"}},
		"unknown entry":    {func(g *group) { g.Spec.Entry = "nope" }, []string{"spec.entry", "must name one of the members"}},
		"steps decrease":   {steps(50, 10, 100), []string{"spec.rollout.steps", "strictly increasing"}},
		"steps repeat":     {steps(10, 10, 100), []string{"spec.rollout.steps", "strictly increasing"}},
		"steps stop early": {steps(10, 99), []string{"spec.rollout.steps", "last step must have weight 100"}},
		"no replicas":      {func(g *group) { g.Spec.Members[0].Replicas = new(int32) }, []string{"spec.members[0].replicas"}},
		"bad member name":  {func(g *group) { g.Spec.Members[1].Name = "Orders" }, []string{"spec.members[1].name"}},
		"name too long":    {func(g *group) { g.Name = strings.Repeat("a", 41) }, []string{"metadata.name", "at most 40"}},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			g := w.group("shop", "web", "orders")
			tt.change(g)
			err := w.Create(t.Context(), g)
			if !apierrors.IsInvalid(err) {
				t.Fatalf("want Invalid, got %v", err)
			}
			for _, s := range tt.want {
				if !strings.Contains(err.Error(), s) {
					t.Errorf("message does not mention %q: %v", s, err)
				}
			}
		})
	}
	t.Run("one step of 100 and a 40 character name are fine", func(t *testing.T) {
		g := w.group(strings.Repeat("a", 40), "web")
		steps(100)(g)
		w.create(g)
	})
}

// R2: one member changes. R3: later releases drain the old revision.
func TestChangingOneMemberReleasesTheWholeGroup(t *testing.T) {
	w := newWorld(t)
	w.startController()
	old := w.install(w.group("shop", "web", "orders", "pricing"))
	all := []string{"orders", "pricing", "web"}

	w.edit("shop", func(g *group) { g.Spec.Members[1].Template.Spec.Containers[0].Image = "orders:v2" })
	next := w.waitPhase("shop", preparing).Status.CandidateRevision
	w.waitDeployed("shop", next, 3)
	if got, want := w.revisions("shop"), map[string][]string{old: all, next: all}; !reflect.DeepEqual(got, want) {
		t.Fatalf("revisions = %v, want %v", got, want)
	}
	for _, d := range w.deployments("shop") {
		want := d.Labels[LabelMember] + ":v1"
		if d.Labels[LabelMember] == "orders" && d.Labels[LabelRevision] == next {
			want = "orders:v2"
		}
		if got := d.Spec.Template.Spec.Containers[0].Image; got != want {
			t.Errorf("%s runs %s, want %s", d.Name, got, want)
		}
		if d.Spec.Template.Labels[LabelRevision] != d.Labels[LabelRevision] {
			t.Errorf("%s pods lack their revision label", d.Name)
		}
	}

	w.makeAvailable("shop", next)
	g := w.waitPhase("shop", draining)
	if g.Status.StableRevision != next || g.Status.CandidateRevision != "" {
		t.Errorf("after promotion: %+v", g.Status)
	}
	if got := len(w.revisions("shop")[old]); got != 3 {
		t.Errorf("old revision has %d deployments while draining, want 3", got)
	}
	w.waitPhase("shop", stable)
	w.eventually("old revision removed", func() bool {
		return reflect.DeepEqual(w.revisions("shop"), map[string][]string{next: all})
	})
}

// R2: scaling is not a release.
func TestScalingIsNotARelease(t *testing.T) {
	w := newWorld(t)
	w.startController()
	rev := w.install(w.group("shop", "web", "orders"))
	n := int32(4)
	w.edit("shop", func(g *group) { g.Spec.Members[0].Replicas = &n })
	w.eventually("web scaled to 4, orders untouched", func() bool {
		got := map[string]int32{}
		for _, d := range w.deployments("shop") {
			got[d.Labels[LabelMember]] = *d.Spec.Replicas
		}
		return reflect.DeepEqual(got, map[string]int32{"web": 4, "orders": 1})
	})
	g := w.waitPhase("shop", stable)
	if g.Status.Revision != rev || len(w.revisions("shop")) != 1 {
		t.Errorf("scaling started a release: %+v", g.Status)
	}
}

// R3: first install waits for every member, at its full replica count.
func TestFirstInstallNeedsEveryMember(t *testing.T) {
	w := newWorld(t)
	w.startController()
	g := w.group("shop", "web", "orders", "pricing")
	n := int32(2)
	g.Spec.Members[2].Replicas = &n
	w.create(g)
	rev := w.waitPhase("shop", preparing).Status.CandidateRevision
	w.waitDeployed("shop", rev, 3)

	w.makeAvailable("shop", rev, "web", "orders")
	for _, d := range w.deployments("shop") {
		if d.Labels[LabelMember] == "pricing" { // one of two replicas
			d.Status.ObservedGeneration, d.Status.Replicas, d.Status.ReadyReplicas, d.Status.AvailableReplicas = d.Generation, 2, 1, 1
			if err := w.Status().Update(t.Context(), &d); err != nil {
				t.Fatal(err)
			}
		}
	}
	w.eventually("partial readiness reported", func() bool {
		return slices.Contains(w.get("shop").Status.Members,
			releasev1alpha1.MemberStatus{Name: "pricing", Revision: rev, Desired: 2, Available: 1})
	})
	w.always("still preparing", func() bool { return w.get("shop").Status.Phase == preparing })

	w.makeAvailable("shop", rev, "pricing")
	if got := w.waitPhase("shop", stable).Status; got.StableRevision != rev || got.Reason != "Complete" {
		t.Errorf("status = %+v", got)
	}
}

func TestMissedDeadlineRemovesOnlyTheCandidate(t *testing.T) {
	w := newWorld(t)
	w.startController()
	old := w.install(w.group("shop", "web", "orders"))
	w.edit("shop", func(g *group) {
		g.Spec.Rollout.ReadyDeadline = &metav1.Duration{Duration: 2 * time.Second}
		g.Spec.Members[0].Template.Spec.Containers[0].Image = "web:broken"
	})
	g := w.waitPhase("shop", failed)
	if g.Status.StableRevision != old || g.Status.FailedRevision != g.Status.Revision || g.Status.Reason != "ReadyDeadlineExceeded" {
		t.Errorf("status = %+v", g.Status)
	}
	onlyOld := func() bool {
		return reflect.DeepEqual(w.revisions("shop"), map[string][]string{old: {"orders", "web"}})
	}
	w.eventually("candidate removed", onlyOld)
	w.always("the failed revision is not retried", onlyOld)

	w.edit("shop", func(g *group) { g.Spec.Members[0].Template.Spec.Containers[0].Image = "web:v1" })
	if got := w.waitPhase("shop", stable).Status; got.StableRevision != old || got.FailedRevision != "" {
		t.Errorf("after reverting: %+v", got)
	}
}

// R10: a restart resumes the same candidate.
func TestRestartResumes(t *testing.T) {
	w := newWorld(t)
	stop := w.startController()
	old := w.install(w.group("shop", "web", "orders"))
	w.edit("shop", func(g *group) { g.Spec.Members[0].Template.Spec.Containers[0].Image = "web:v2" })
	next := w.waitPhase("shop", preparing).Status.CandidateRevision
	w.waitDeployed("shop", next, 2)
	w.makeAvailable("shop", next, "web")
	stop()

	uids := func() map[types.UID]string {
		out := map[types.UID]string{}
		for _, d := range w.deployments("shop") {
			out[d.UID] = d.Name
		}
		return out
	}
	objects, before := uids(), w.get("shop").Status

	w.startController()
	w.eventually("the new controller sees web ready", func() bool {
		return slices.Contains(w.get("shop").Status.Members,
			releasev1alpha1.MemberStatus{Name: "web", Revision: next, Desired: 1, Available: 1})
	})
	w.always("nothing recreated and the deadline not reset", func() bool {
		s := w.get("shop").Status
		return reflect.DeepEqual(uids(), objects) && s.Phase == preparing && s.PhaseStartedAt.Equal(before.PhaseStartedAt)
	})
	w.makeAvailable("shop", next)
	w.eventually("release finished", func() bool {
		s := w.get("shop").Status
		return s.Phase == stable && s.StableRevision == next && len(w.revisions("shop")[old]) == 0
	})
}

func TestGroupsDoNotTouchEachOther(t *testing.T) {
	w := newWorld(t)
	w.startController()
	w.install(w.group("shop", "web", "orders"))
	other := w.install(w.group("shop-two", "web-two", "orders-two"))
	// Compare UIDs: a wrongly deleted Service would be recreated under the same name by its own group.
	services := func() map[string]types.UID {
		var l corev1.ServiceList
		if err := w.List(t.Context(), &l, client.InNamespace(w.ns)); err != nil {
			t.Fatal(err)
		}
		out := map[string]types.UID{}
		for _, s := range l.Items {
			if s.Labels[LabelRevision] == "" { // only the ones members call
				out[s.Name] = s.UID
			}
		}
		return out
	}
	before := w.deployments("shop-two")
	wantServices := services()
	delete(wantServices, "orders")

	w.edit("shop", func(g *group) {
		g.Spec.Members = g.Spec.Members[:1] // also drops the orders Service
		g.Spec.Members[0].Template.Spec.Containers[0].Image = "web:v2"
	})
	next := w.waitPhase("shop", preparing).Status.CandidateRevision
	w.waitDeployed("shop", next, 1)
	w.makeAvailable("shop", next)
	w.waitPhase("shop", stable)
	w.eventually("only the dropped member's Service is gone", func() bool {
		return reflect.DeepEqual(services(), wantServices) && len(w.deployments("shop")) == 1
	})
	if after := w.deployments("shop-two"); !reflect.DeepEqual(before, after) || w.get("shop-two").Status.StableRevision != other {
		t.Error("releasing shop changed shop-two")
	}
}

func TestForeignServiceIsNotTakenOver(t *testing.T) {
	w := newWorld(t)
	foreign := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: "orders", Namespace: w.ns},
		Spec: corev1.ServiceSpec{Selector: map[string]string{"app": "theirs"}, Ports: []corev1.ServicePort{{Port: 1234}}}}
	w.create(foreign)
	w.startController()
	w.create(w.group("shop", "web", "orders"))
	w.eventually("blocked", func() bool { return strings.Contains(w.get("shop").Status.Blocked, "Service orders already exists") })

	var now corev1.Service
	if err := w.Get(t.Context(), client.ObjectKeyFromObject(foreign), &now); err != nil {
		t.Fatal(err)
	}
	if now.ResourceVersion != foreign.ResourceVersion {
		t.Error("the foreign Service was modified")
	}
	if err := w.Delete(t.Context(), foreign); err != nil {
		t.Fatal(err)
	}
	w.eventually("unblocked", func() bool { return w.get("shop").Status.Blocked == "" && len(w.deployments("shop")) == 2 })
}

// R11: columns and Events.
func TestProgressIsVisible(t *testing.T) {
	w := newWorld(t)
	w.startController()
	rev := w.install(w.group("shop", "web"))

	raw, err := kubernetes.NewForConfigOrDie(restConfig).RESTClient().Get().
		AbsPath("/apis/release.matchstep.dev/v1alpha1/namespaces", w.ns, "releasegroups").
		SetHeader("Accept", "application/json;as=Table;v=v1;g=meta.k8s.io").DoRaw(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	var table metav1.Table
	if err := json.Unmarshal(raw, &table); err != nil {
		t.Fatal(err)
	}
	row := map[string]any{}
	for i, c := range table.ColumnDefinitions {
		row[c.Name] = table.Rows[0].Cells[i]
	}
	// The API server prints a missing string as "" and JSON numbers decode as float64.
	for column, want := range map[string]any{"Phase": "Stable", "Stable": rev, "Weight": float64(0), "Reason": "Complete"} {
		if row[column] != want {
			t.Errorf("column %s = %v, want %v", column, row[column], want)
		}
	}
	for _, column := range []string{"Candidate", "Blocked"} {
		if _, ok := row[column]; !ok {
			t.Errorf("no %s column", column)
		}
	}

	w.eventually("an Event per phase change", func() bool {
		var l eventsv1.EventList
		if err := w.List(t.Context(), &l, client.InNamespace(w.ns)); err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, e := range l.Items {
			got = append(got, e.Reason+"/"+e.Action)
		}
		slices.Sort(got)
		return slices.Equal(got, []string{"Complete/Stable", "NewRevision/Preparing"})
	})
}

// R11: a rejected Deployment is explained without leaking values from its template.
func TestSecretsStayOutOfLogsStatusAndEvents(t *testing.T) {
	const secret = "s3ntinel-value"
	w := newWorld(t)
	w.startController()
	g := w.group("shop", "web")
	c := &g.Spec.Members[0].Template.Spec.Containers[0]
	c.Env = []corev1.EnvVar{{Name: "TOKEN", Value: secret}}
	c.WorkingDir = "/" + secret
	c.ImagePullPolicy = corev1.PullPolicy(secret) // the API server echoes this value when rejecting it
	w.create(g)
	w.eventually("rejection explained", func() bool {
		return strings.Contains(w.get("shop").Status.Blocked, "spec.template.spec.containers[0].imagePullPolicy")
	})
	status, err := json.Marshal(w.get("shop").Status)
	if err != nil {
		t.Fatal(err)
	}
	w.eventually("an Event and a log line about it", func() bool {
		var l eventsv1.EventList
		if err := w.List(t.Context(), &l, client.InNamespace(w.ns)); err != nil {
			t.Fatal(err)
		}
		found := false
		for _, e := range l.Items {
			found = found || e.Reason == "Blocked"
			if strings.Contains(e.Note, secret) {
				t.Errorf("event leaks the value: %s", e.Note)
			}
		}
		return found && strings.Contains(w.logs.String(), "Blocked")
	})
	if strings.Contains(string(status), secret) {
		t.Errorf("status leaks the value: %s", status)
	}
	if strings.Contains(w.logs.String(), secret) {
		t.Errorf("logs leak the value: %s", w.logs)
	}
}
