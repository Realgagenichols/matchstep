//go:build e2e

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

// Package e2e runs releases under load on a real cluster with real Istio, and judges them only by the
// answers clients get.
package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"

	releasev1alpha1 "github.com/Realgagenichols/matchstep/api/v1alpha1"
)

func TestMain(m *testing.M) {
	if err := releasev1alpha1.AddToScheme(scheme.Scheme); err != nil {
		panic(err)
	}
	os.Exit(m.Run())
}

const demoImage = "matchstep-demo:dev"

type stats struct {
	Total     int            `json:"total"`
	Failed    int            `json:"failed"`
	Mixed     int            `json:"mixed"`
	Versions  map[string]int `json:"versions"`
	Customers int            `json:"customers"`
	Returned  int            `json:"returned"`
	Example   string         `json:"example"`
}

type site struct {
	client.Client
	t    *testing.T
	ns   string
	core kubernetes.Interface
}

// newSite makes a namespace with a three-member group at v1 and load running against it.
// web calls orders and pricing; orders calls pricing.
func newSite(t *testing.T, rollout releasev1alpha1.RolloutSettings) *site {
	t.Helper()
	t.Parallel()
	cfg, err := clientcmd.BuildConfigFromFlags("", os.Getenv("KUBECONFIG"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(cfg.Host, "https://127.0.0.1:") {
		t.Fatalf("refusing to run against %s: not a local cluster", cfg.Host)
	}
	c, err := client.New(cfg, client.Options{Scheme: scheme.Scheme})
	if err != nil {
		t.Fatal(err)
	}
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "e2e-"}}
	if err := c.Create(t.Context(), ns); err != nil {
		t.Fatal(err)
	}
	s := &site{Client: c, t: t, ns: ns.Name, core: kubernetes.NewForConfigOrDie(cfg)}
	t.Cleanup(func() {
		if !t.Failed() { // otherwise keep it for a look
			_ = c.Delete(context.Background(), ns) // the test context is already done
		}
	})
	host := ns.Name + ".example.com"
	s.create(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "networking.istio.io/v1", "kind": "Gateway",
		"metadata": map[string]any{"name": "public", "namespace": ns.Name},
		"spec": map[string]any{
			"selector": map[string]any{"istio": "ingressgateway"},
			"servers": []any{map[string]any{"hosts": []any{host},
				"port": map[string]any{"number": int64(80), "name": "http", "protocol": "HTTP"}}},
		},
	}})
	s.create(&releasev1alpha1.ReleaseGroup{
		ObjectMeta: metav1.ObjectMeta{Name: "shop", Namespace: ns.Name},
		Spec: releasev1alpha1.ReleaseGroupSpec{
			Entry:   "web",
			Rollout: rollout,
			Ingress: &releasev1alpha1.Ingress{Gateways: []string{"public"}, Hosts: []string{host}},
			Members: []releasev1alpha1.Member{
				member("web", "http://orders:8080,http://pricing:8080"),
				member("orders", "http://pricing:8080"),
				member("pricing", ""),
			},
		},
	})
	s.waitStable("v1")

	outside := "customers=http://web:8080,orders=http://orders:8080"
	s.load("mesh", "true", outside+",gateway=http://istio-ingressgateway.istio-system|"+host)
	s.load("plain", "false", outside)
	s.eventually("load to flow", func() bool {
		return s.stats("mesh")["gateway"].Versions["v1"] > 20 && s.stats("plain")["orders"].Versions["v1"] > 20
	})
	return s
}

func member(name, calls string) releasev1alpha1.Member {
	n := int32(2)
	return releasev1alpha1.Member{Name: name, Port: 8080, Replicas: &n, Template: corev1.PodTemplateSpec{
		Spec: corev1.PodSpec{Containers: []corev1.Container{{
			Name: "app", Image: demoImage, ImagePullPolicy: corev1.PullNever, Args: []string{"serve"},
			Env: []corev1.EnvVar{{Name: "NAME", Value: name}, {Name: "CALLS", Value: calls}, {Name: "VERSION", Value: "v1"}},
			// Callers outside the mesh keep connections open, so a pod must not vanish the moment it is told to stop.
			Lifecycle: &corev1.Lifecycle{PreStop: &corev1.LifecycleHandler{Sleep: &corev1.SleepAction{Seconds: 5}}},
			ReadinessProbe: &corev1.Probe{PeriodSeconds: 1, FailureThreshold: 1,
				ProbeHandler: corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{Path: "/ready", Port: intstr.FromInt32(8080)}}},
		}}},
	}}
}

func (s *site) create(obj client.Object) {
	s.t.Helper()
	if err := s.Create(s.t.Context(), obj); err != nil {
		s.t.Fatal(err)
	}
}

func (s *site) load(name, inject, targets string, env ...corev1.EnvVar) {
	s.t.Helper()
	labels := map[string]string{"app": "load-" + name, "sidecar.istio.io/inject": inject}
	s.create(&corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "load-" + name, Namespace: s.ns, Labels: labels,
			Annotations: map[string]string{"traffic.sidecar.istio.io/excludeInboundPorts": "9090"}},
		// Never restarted, because a restart would forget what went wrong.
		Spec: corev1.PodSpec{RestartPolicy: corev1.RestartPolicyNever, Containers: []corev1.Container{{
			Name: "app", Image: demoImage, ImagePullPolicy: corev1.PullNever, Args: []string{"load"},
			Env: append(env, corev1.EnvVar{Name: "TARGETS", Value: targets}),
		}}},
	})
}

// stats returns nothing while the load pod is starting.
func (s *site) stats(load string) map[string]stats {
	raw, err := s.core.CoreV1().RESTClient().Get().Namespace(s.ns).Resource("pods").
		Name("load-" + load + ":9090").SubResource("proxy").Suffix("stats").DoRaw(s.t.Context())
	out := map[string]stats{}
	if err != nil || json.Unmarshal(raw, &out) != nil {
		return nil
	}
	return out
}

// must is stats for judging by: having none is a failure, not a clean result.
func (s *site) must(load string) map[string]stats {
	s.t.Helper()
	got := s.stats(load)
	if len(got) == 0 {
		s.t.Fatalf("no counts from load-%s", load)
	}
	return got
}

func (s *site) group() *releasev1alpha1.ReleaseGroup {
	s.t.Helper()
	var g releasev1alpha1.ReleaseGroup
	if err := s.Get(s.t.Context(), client.ObjectKey{Namespace: s.ns, Name: "shop"}, &g); err != nil {
		s.t.Fatal(err)
	}
	return &g
}

// release sets every member's version, plus extra environment for orders.
func (s *site) release(version string, orders ...corev1.EnvVar) {
	s.t.Helper()
	g := s.group()
	patch := client.MergeFrom(g.DeepCopy())
	for i := range g.Spec.Members {
		c := &g.Spec.Members[i].Template.Spec.Containers[0]
		c.Env = append(c.Env[:2:2], corev1.EnvVar{Name: "VERSION", Value: version})
		if g.Spec.Members[i].Name == "orders" {
			c.Env = append(c.Env, orders...)
		}
	}
	if err := s.Patch(s.t.Context(), g, patch); err != nil {
		s.t.Fatal(err)
	}
}

func (s *site) eventually(what string, ok func() bool) {
	s.t.Helper()
	for end := time.Now().Add(150 * time.Second); time.Now().Before(end); time.Sleep(200 * time.Millisecond) {
		if ok() {
			return
		}
	}
	st, _ := json.Marshal(s.group().Status)
	s.t.Fatalf("timed out waiting for %s in %s: %s", what, s.ns, st)
}

// waitStable waits until this version is the only one running.
func (s *site) waitStable(version string) {
	s.t.Helper()
	s.eventually(version+" to be stable", func() bool {
		g := s.group()
		return g.Status.Phase == releasev1alpha1.PhaseStable && g.Status.ObservedGeneration == g.Generation &&
			g.Status.StableRevision == g.Status.Revision
	})
}

func (s *site) waitWeight(n int32) {
	s.t.Helper()
	s.eventually(fmt.Sprintf("weight %d", n), func() bool { return s.group().Status.Weight == n })
}

// clean checks that no client ever saw a mixed answer, and none failed.
func (s *site) clean() {
	s.t.Helper()
	loads := []string{"mesh", "plain"}
	if s.stats("browser") != nil {
		loads = append(loads, "browser")
	}
	for _, load := range loads {
		for target, got := range s.must(load) {
			s.t.Logf("%s/%s: %d requests, %d failed, %d mixed, versions %v", load, target, got.Total, got.Failed, got.Mixed, got.Versions)
			if got.Total < 100 || got.Failed != 0 || got.Mixed != 0 {
				s.t.Errorf("%s/%s is not clean: %s", load, target, got.Example)
			}
		}
	}
}

func seconds(n int) *metav1.Duration {
	return &metav1.Duration{Duration: time.Duration(n) * time.Second}
}

func settings(pause int, weights ...int32) releasev1alpha1.RolloutSettings {
	r := releasev1alpha1.RolloutSettings{PropagationDelay: seconds(3), DrainPeriod: seconds(5), UnhealthyTolerance: seconds(2)}
	for _, w := range weights {
		r.Steps = append(r.Steps, releasev1alpha1.Step{Weight: w, Pause: seconds(pause)})
	}
	return r
}

// R4, R5, R6, R7, R10: a full release, with the controller killed halfway.
func TestReleaseUnderLoad(t *testing.T) {
	s := newSite(t, settings(10, 10, 50, 100))
	// Browsers: the same doors, but these customers keep their cookies.
	s.load("browser", "true", "customers=http://web:8080,gateway=http://istio-ingressgateway.istio-system|"+s.ns+".example.com",
		corev1.EnvVar{Name: "COOKIES", Value: "true"}, corev1.EnvVar{Name: "CUSTOMERS", Value: "40"},
		// Visits of 20 seconds, so that most customers live through a change of step.
		corev1.EnvVar{Name: "VISIT", Value: "40"}, corev1.EnvVar{Name: "PAUSE", Value: "500ms"})
	s.eventually("browsers", func() bool { return s.stats("browser")["gateway"].Versions["v1"] > 20 })
	s.release("v2")
	s.eventually("candidate pods", func() bool {
		var pods corev1.PodList
		_ = s.List(t.Context(), &pods, client.InNamespace(s.ns), client.MatchingLabels{"matchstep.dev/revision": s.group().Status.CandidateRevision})
		return len(pods.Items) == 6
	})
	s.waitWeight(10)
	at := s.must("mesh")
	time.Sleep(6 * time.Second)
	for _, target := range []string{"customers", "gateway"} {
		was, now := at[target].Versions, s.must("mesh")[target].Versions
		v1, v2 := now["v1"]-was["v1"], now["v2"]-was["v2"]
		if share := 100 * float64(v2) / float64(max(v1+v2, 1)); share < 4 || share > 18 {
			t.Errorf("%s: %.1f%% of traffic on v2 at weight 10 (%d of %d)", target, share, v2, v1+v2)
		}
	}
	s.waitWeight(50)
	time.Sleep(2 * time.Second) // let the rules spread
	was := s.must("browser")
	time.Sleep(7 * time.Second)
	now, v1, v2 := s.must("browser"), 0, 0
	for target := range now {
		v1 += now[target].Versions["v1"] - was[target].Versions["v1"]
		v2 += now[target].Versions["v2"] - was[target].Versions["v2"]
	}
	t.Logf("cookie-keeping customers at 50%%: %d requests on v1, %d on v2", v1, v2)
	// Drawing on every request would put nearly all of a forty-request visit on v2.
	if share := 100 * float64(v2) / float64(max(v1+v2, 1)); share < 25 || share > 75 {
		t.Errorf("%.0f%% of cookie-keeping customers' requests on v2 at weight 50", share)
	}
	if err := s.DeleteAllOf(t.Context(), &corev1.Pod{}, client.InNamespace("matchstep-system"),
		client.MatchingLabels{"control-plane": "controller-manager"}); err != nil {
		t.Fatal(err)
	}
	s.waitWeight(100)
	for load, target := range map[string]string{"mesh": "orders", "plain": "customers"} {
		if n := s.must(load)[target].Versions["v2"]; n != 0 {
			t.Errorf("%s/%s reached the candidate %d times before promotion", load, target, n)
		}
	}
	s.waitStable("v2")
	time.Sleep(3 * time.Second)
	s.clean()
	for target, got := range s.must("browser") {
		if got.Customers < 40 || got.Returned != 0 { // at least one whole visit each
			t.Errorf("browser/%s: %d of %d customers went back to v1 after reaching v2", target, got.Returned, got.Customers)
		}
	}
	// The control: without cookies the same visits do go back and forth.
	if got := s.must("mesh")["customers"]; got.Returned == 0 {
		t.Error("no customer without cookies ever went back, so the count above proves nothing")
	}
	for _, target := range []string{"customers", "gateway", "orders"} {
		if s.must("mesh")[target].Versions["v2"] == 0 {
			t.Errorf("%s never reached v2", target)
		}
	}
}

// R9: replacing a release mid-shift is as clean as finishing it, and v2 is gone before v3 starts.
func TestSupersededUnderLoad(t *testing.T) {
	s := newSite(t, settings(4, 50, 100))
	s.release("v2")
	s.waitWeight(50)
	s.eventually("v2 to serve", func() bool { return s.stats("mesh")["customers"].Versions["v2"] > 20 })
	s.release("v3")
	s.eventually("v3 to start", func() bool {
		g := s.group()
		return g.Status.Phase == releasev1alpha1.PhasePreparing && g.Status.CandidateRevision == g.Status.Revision
	})
	was := s.must("mesh")["customers"].Versions["v2"]
	s.waitStable("v3")
	time.Sleep(3 * time.Second)
	s.clean()
	if now := s.must("mesh")["customers"].Versions["v2"]; now != was {
		t.Errorf("v2 served %d requests after it was removed", now-was)
	}
}

// R8: a member that breaks under traffic takes the whole candidate out, and errors stop.
func TestBrokenReleaseUnderLoad(t *testing.T) {
	s := newSite(t, settings(60, 50, 100))
	s.release("v2", corev1.EnvVar{Name: "UNREADY_AFTER", Value: "3s"})
	s.waitWeight(50)
	s.eventually("rollback", func() bool { return s.group().Status.Phase == releasev1alpha1.PhaseRollingBack })
	time.Sleep(3 * time.Second) // the propagation delay
	was := s.must("mesh")["customers"]
	s.eventually("failed", func() bool { return s.group().Status.Phase == releasev1alpha1.PhaseFailed })
	time.Sleep(3 * time.Second)
	now := s.must("mesh")["customers"]
	t.Logf("customers: %d requests, %d failed while orders v2 was down, %d after rollback", now.Total, was.Failed, now.Failed-was.Failed)
	if now.Failed != was.Failed || now.Versions["v2"] != was.Versions["v2"] {
		t.Errorf("after rollback: %d more failures, %d more on v2: %s", now.Failed-was.Failed, now.Versions["v2"]-was.Versions["v2"], now.Example)
	}
	for _, load := range []string{"mesh", "plain"} {
		for target, got := range s.must(load) {
			if got.Mixed != 0 {
				t.Errorf("%s/%s: %d mixed: %s", load, target, got.Mixed, got.Example)
			}
		}
	}
	if was.Versions["v2"] == 0 {
		t.Error("v2 never served, so this proved nothing")
	}
}

// The control: take one member's rules away mid-shift and the same load must report mixing.
// Without this, zero mixed answers above could mean the detector is broken.
func TestLoadDetectsMixing(t *testing.T) {
	s := newSite(t, settings(60, 50, 100))
	s.release("v2")
	s.waitWeight(50)
	// Take the rules out of matchstep's hands first, or it would put them right back.
	rules := &unstructured.Unstructured{}
	rules.SetAPIVersion("networking.istio.io/v1")
	rules.SetKind("VirtualService")
	if err := s.Get(t.Context(), client.ObjectKey{Namespace: s.ns, Name: "matchstep-orders"}, rules); err != nil {
		t.Fatal(err)
	}
	patch := client.MergeFrom(rules.DeepCopy())
	rules.SetOwnerReferences(nil)
	rules.Object["spec"].(map[string]any)["http"] = []any{map[string]any{"route": []any{map[string]any{"destination": map[string]any{"host": "orders"}}}}}
	if err := s.Patch(t.Context(), rules, patch); err != nil {
		t.Fatal(err)
	}
	s.eventually("mixing to be noticed", func() bool { return s.stats("mesh")["customers"].Mixed > 5 })
	t.Logf("as intended: %s", s.must("mesh")["customers"].Example)
}
