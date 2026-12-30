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
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	releasev1alpha1 "github.com/Realgagenichols/matchstep/api/v1alpha1"
	"github.com/Realgagenichols/matchstep/internal/routing"
)

const (
	LabelGroup    = routing.LabelGroup
	LabelMember   = routing.LabelMember
	LabelRevision = routing.LabelRevision
)

var restConfig *rest.Config

// TestMain runs a real API server and etcd with Istio's resource types. There is no kubelet and no
// garbage collector, so tests say when pods become available and world removes pods that lost their Deployment.
func TestMain(m *testing.M) {
	os.Exit(run(m))
}

func run(m *testing.M) int {
	ctrl.SetLogger(logr.Discard()) // each world captures its own controller's logs
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		out, err := exec.Command("make", "-s", "-C", "../..", "envtest-path").Output()
		if err != nil {
			fmt.Fprintln(os.Stderr, "KUBEBUILDER_ASSETS is not set and make envtest-path failed:", err)
			return 1
		}
		if err := os.Setenv("KUBEBUILDER_ASSETS", strings.TrimSpace(string(out))); err != nil {
			return 1
		}
	}
	if err := releasev1alpha1.AddToScheme(scheme.Scheme); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	env := &envtest.Environment{
		CRDDirectoryPaths:     []string{filepath.Join("..", "..", "config", "crd", "bases"), istioCRDs()},
		ErrorIfCRDPathMissing: true,
	}
	// The default range has 254 addresses, which this many tests can use up.
	env.ControlPlane.GetAPIServer().Configure().Set("service-cluster-ip-range", "10.0.0.0/16")
	cfg, err := env.Start()
	if err != nil {
		fmt.Fprintln(os.Stderr, "starting envtest:", err)
		_ = env.Stop() // the servers may be up even if installing the CRD failed
		return 1
	}
	defer func() { _ = env.Stop() }()
	restConfig = cfg
	restConfig.QPS, restConfig.Burst = 500, 1000
	return m.Run()
}

func istioCRDs() string {
	dir, err := exec.Command("go", "list", "-m", "-f", "{{.Dir}}", "istio.io/api").Output()
	if err != nil {
		panic(err)
	}
	return filepath.Join(strings.TrimSpace(string(dir)), "kubernetes", "customresourcedefinitions.gen.yaml")
}

// world is one test's namespace, uncached client and captured controller logs.
type world struct {
	client.Client
	t    *testing.T
	ns   string
	logs *syncBuffer
	// noProxy makes new pods lack the Istio proxy.
	noProxy bool
}

func newWorld(t *testing.T) *world {
	t.Helper()
	t.Parallel()
	c, err := client.New(restConfig, client.Options{Scheme: scheme.Scheme})
	if err != nil {
		t.Fatal(err)
	}
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "t-"}}
	if err := c.Create(t.Context(), ns); err != nil {
		t.Fatal(err)
	}
	w := &world{Client: c, t: t, ns: ns.Name, logs: &syncBuffer{}}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		w.removeOrphanedPods(ctx)
	}()
	t.Cleanup(func() { cancel(); <-done })
	return w
}

// removeOrphanedPods plays the garbage collector and kubelet for pods whose Deployment is gone.
func (w *world) removeOrphanedPods(ctx context.Context) {
	for ; ctx.Err() == nil; time.Sleep(50 * time.Millisecond) {
		var pods corev1.PodList
		if w.List(ctx, &pods, client.InNamespace(w.ns)) != nil {
			continue
		}
		for _, p := range pods.Items {
			var d appsv1.Deployment
			err := w.Get(ctx, client.ObjectKey{Namespace: w.ns, Name: p.Annotations["deployment"]}, &d)
			if apierrors.IsNotFound(err) {
				_ = w.Delete(ctx, &p, client.GracePeriodSeconds(0))
			}
		}
	}
}

// addPod creates the pod a Deployment would have made.
func (w *world) addPod(d *appsv1.Deployment) {
	w.t.Helper()
	p := &corev1.Pod{ObjectMeta: *d.Spec.Template.ObjectMeta.DeepCopy(), Spec: *d.Spec.Template.Spec.DeepCopy()}
	p.Name, p.Namespace, p.Annotations = d.Name, w.ns, map[string]string{"deployment": d.Name}
	if !w.noProxy {
		p.Spec.InitContainers = append(p.Spec.InitContainers, corev1.Container{Name: istioProxy, Image: "proxy"})
	}
	if err := w.Create(w.t.Context(), p); err != nil && !apierrors.IsAlreadyExists(err) {
		w.t.Fatal(err)
	}
}

// startController runs a controller for this namespace only and returns a function that stops it.
func (w *world) startController() func() {
	w.t.Helper()
	skip := true
	mgr, err := ctrl.NewManager(restConfig, ctrl.Options{
		Scheme:     scheme.Scheme,
		Metrics:    metricsserver.Options{BindAddress: "0"},
		Cache:      cache.Options{DefaultNamespaces: map[string]cache.Config{w.ns: {}}},
		Controller: config.Controller{SkipNameValidation: &skip},
		Logger:     zap.New(zap.WriteTo(w.logs)),
	})
	if err != nil {
		w.t.Fatal(err)
	}
	r := &ReleaseGroupReconciler{Client: mgr.GetClient(), Live: mgr.GetAPIReader(), Scheme: mgr.GetScheme(),
		Recorder: mgr.GetEventRecorder("matchstep"), BlockedRetry: 200 * time.Millisecond}
	if err := r.SetupWithManager(mgr); err != nil {
		w.t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- mgr.Start(ctx) }()
	stop := sync.OnceFunc(func() {
		cancel()
		if err := <-done; err != nil {
			w.t.Errorf("manager: %v", err)
		}
		if strings.Contains(w.logs.String(), "the object has been modified") {
			w.t.Error("an expected write conflict was logged as an error")
		}
	})
	w.t.Cleanup(stop)
	return stop
}

func member(name string) releasev1alpha1.Member {
	return releasev1alpha1.Member{Name: name, Port: 8080, Template: corev1.PodTemplateSpec{
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: name + ":v1"}}},
	}}
}

// group builds a valid group whose first member is the entry.
func (w *world) group(name string, members ...string) *releasev1alpha1.ReleaseGroup {
	g := &releasev1alpha1.ReleaseGroup{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: w.ns}}
	for _, m := range members {
		g.Spec.Members = append(g.Spec.Members, member(m))
	}
	g.Spec.Entry = members[0]
	g.Spec.Rollout.ReadyDeadline = &metav1.Duration{Duration: time.Minute}
	g.Spec.Rollout.DrainPeriod = &metav1.Duration{Duration: 2 * time.Second}
	g.Spec.Rollout.PropagationDelay = &metav1.Duration{Duration: 200 * time.Millisecond}
	g.Spec.Rollout.UnhealthyTolerance = &metav1.Duration{Duration: time.Second}
	g.Spec.Rollout.Steps = []releasev1alpha1.Step{{Weight: 100}}
	return g
}

func (w *world) create(obj client.Object) {
	w.t.Helper()
	if err := w.Create(w.t.Context(), obj); err != nil {
		w.t.Fatal(err)
	}
}

func (w *world) get(name string) *releasev1alpha1.ReleaseGroup {
	w.t.Helper()
	var g releasev1alpha1.ReleaseGroup
	if err := w.Get(w.t.Context(), client.ObjectKey{Namespace: w.ns, Name: name}, &g); err != nil {
		w.t.Fatal(err)
	}
	return &g
}

// edit patches the spec, so it cannot lose a race with the controller's status writes.
func (w *world) edit(name string, change func(*releasev1alpha1.ReleaseGroup)) {
	w.t.Helper()
	g := w.get(name)
	patch := client.MergeFrom(g.DeepCopy())
	change(g)
	if err := w.Patch(w.t.Context(), g, patch); err != nil {
		w.t.Fatal(err)
	}
}

func (w *world) deployments(group string) []appsv1.Deployment {
	w.t.Helper()
	var l appsv1.DeploymentList
	if err := w.List(w.t.Context(), &l, client.InNamespace(w.ns), client.MatchingLabels{LabelGroup: group}); err != nil {
		w.t.Fatal(err)
	}
	return l.Items
}

// revisions maps each revision to the members that have a Deployment in it.
func (w *world) revisions(group string) map[string][]string {
	out := map[string][]string{}
	for _, d := range w.deployments(group) { // the API returns them sorted by name
		out[d.Labels[LabelRevision]] = append(out[d.Labels[LabelRevision]], d.Labels[LabelMember])
	}
	return out
}

// makeAvailable plays the kubelet for the named members of a revision, or all of them if none are named.
func (w *world) makeAvailable(group, rev string, members ...string) {
	w.t.Helper()
	for _, d := range w.deployments(group) {
		wanted := len(members) == 0
		for _, m := range members {
			wanted = wanted || m == d.Labels[LabelMember]
		}
		if d.Labels[LabelRevision] != rev || !wanted {
			continue
		}
		w.addPod(&d)
		n := *d.Spec.Replicas
		d.Status = appsv1.DeploymentStatus{ObservedGeneration: d.Generation, Replicas: n, UpdatedReplicas: n, ReadyReplicas: n, AvailableReplicas: n}
		if err := w.Status().Update(w.t.Context(), &d); err != nil {
			w.t.Fatal(err)
		}
	}
}

func (w *world) waitPhase(name string, phase releasev1alpha1.Phase) *releasev1alpha1.ReleaseGroup {
	w.t.Helper()
	var g *releasev1alpha1.ReleaseGroup
	w.eventually("phase "+string(phase), func() bool {
		g = w.get(name)
		return g.Status.Phase == phase && g.Status.ObservedGeneration == g.Generation
	})
	return g
}

// waitDeployed waits until every member of the revision has a Deployment.
func (w *world) waitDeployed(group, rev string, members int) {
	w.t.Helper()
	w.eventually("deployments of "+rev, func() bool { return len(w.revisions(group)[rev]) == members })
}

// install brings a new group to Stable and returns its revision.
func (w *world) install(g *releasev1alpha1.ReleaseGroup) string {
	w.t.Helper()
	w.create(g)
	rev := w.waitPhase(g.Name, releasev1alpha1.PhasePreparing).Status.CandidateRevision
	w.waitDeployed(g.Name, rev, len(g.Spec.Members))
	w.makeAvailable(g.Name, rev)
	w.waitPhase(g.Name, releasev1alpha1.PhaseStable)
	return rev
}

func (w *world) eventually(what string, ok func() bool) {
	w.t.Helper()
	for end := time.Now().Add(20 * time.Second); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
		if ok() {
			return
		}
	}
	w.t.Fatalf("timed out waiting for %s\ncontroller logs:\n%s", what, w.logs)
}

// always checks a condition repeatedly for a second.
func (w *world) always(what string, ok func() bool) {
	w.t.Helper()
	for end := time.Now().Add(time.Second); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
		if !ok() {
			w.t.Fatalf("stopped being true: %s\ncontroller logs:\n%s", what, w.logs)
		}
	}
}

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}
