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

// Command compare upgrades the same three services twice, side by side and under the same load: once as
// plain rolling updates and once through matchstep. The two versions cannot talk to each other.
//
// It exits with an error unless the plain upgrade broke requests and matchstep broke none: a comparison in
// which nothing goes wrong on either side would prove nothing.
package main

import (
	"bytes"
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"sync"
	"text/tabwriter"
	"time"
)

//go:embed *.yaml
var manifests embed.FS

const (
	kubeconfig = "bin/kubeconfig" // from hack/dev-cluster.sh; never the user's own
	deadline   = 3 * time.Minute
)

type stats struct {
	Total    int            `json:"total"`
	Failed   int            `json:"failed"`
	Mixed    int            `json:"mixed"`
	Versions map[string]int `json:"versions"`
	Returned int            `json:"returned"`
	Example  string         `json:"example"`
}

// side is one of the two ways to upgrade.
type side struct {
	title, namespace, manifest string
	// upgraded reports whether only this version is left, and what is going on.
	upgraded func(ctx context.Context, s *side, version string) (bool, string, error)

	took  time.Duration
	stats stats
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	sides := []*side{
		{title: "Plain rolling update", namespace: "demo-plain", manifest: "plain.yaml", upgraded: deploymentsUpgraded},
		{title: "matchstep", namespace: "demo-matchstep", manifest: "matchstep.yaml", upgraded: groupUpgraded},
	}
	if err := run(ctx, sides); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, sides []*side) error {
	fmt.Println("Installing v1 of web, orders and pricing on both sides...")
	if err := both(sides, func(s *side) error { return s.install(ctx) }); err != nil {
		return err
	}
	fmt.Println("Upgrading all three to v2, which cannot talk to v1. Customers keep sending requests.")
	fmt.Println()
	var printing sync.Mutex
	if err := both(sides, func(s *side) error { return s.upgrade(ctx, &printing) }); err != nil {
		return err
	}
	fmt.Println()
	fmt.Print(table(sides))
	return verdict(sides[0].stats, sides[1].stats)
}

func both(sides []*side, do func(*side) error) error {
	errs := make([]error, len(sides))
	var wg sync.WaitGroup
	for i, s := range sides {
		wg.Go(func() {
			if err := do(s); err != nil {
				errs[i] = fmt.Errorf("%s: %w", s.title, err)
			}
		})
	}
	wg.Wait()
	return errors.Join(errs...)
}

func (s *side) install(ctx context.Context) error {
	if _, err := kubectl(ctx, nil, "delete", "namespace", s.namespace, "--ignore-not-found"); err != nil {
		return err
	}
	if _, err := kubectl(ctx, nil, "create", "namespace", s.namespace); err != nil {
		return err
	}
	if err := s.apply(ctx, s.manifest, "v1"); err != nil {
		return err
	}
	if err := s.wait(ctx, "v1", nil); err != nil {
		return err
	}
	if err := s.apply(ctx, "load.yaml", ""); err != nil {
		return err
	}
	return poll(ctx, func() (bool, error) { return s.read(ctx) == nil && s.stats.Total > 200, nil })
}

func (s *side) upgrade(ctx context.Context, printing *sync.Mutex) error {
	if err := s.read(ctx); err != nil {
		return err
	}
	if s.stats.Mixed+s.stats.Failed > 0 {
		return fmt.Errorf("requests were failing before the upgrade: %s", s.stats.Example)
	}
	start := time.Now()
	if err := s.apply(ctx, s.manifest, "v2"); err != nil {
		return err
	}
	var last time.Time
	err := s.wait(ctx, "v2", func(doing string) {
		if time.Since(last) < 3*time.Second || s.read(ctx) != nil {
			return
		}
		last = time.Now()
		printing.Lock()
		defer printing.Unlock()
		fmt.Printf("%4.0fs  %-21s %5d requests %5d broken  %s\n",
			time.Since(start).Seconds(), s.title, s.stats.Total, s.stats.Mixed+s.stats.Failed, doing)
	})
	if err != nil {
		return err
	}
	s.took = time.Since(start)
	before := s.stats.Total
	time.Sleep(7 * time.Second) // longer than customers wait for an answer, so that no hanging request goes uncounted
	if err := s.read(ctx); err != nil {
		return err
	}
	if s.stats.Total == before {
		return errors.New("customers stopped sending requests, so this run proves nothing")
	}
	return nil
}

func (s *side) wait(ctx context.Context, version string, progress func(string)) error {
	return poll(ctx, func() (bool, error) {
		done, doing, err := s.upgraded(ctx, s, version)
		if err == nil && progress != nil {
			progress(doing)
		}
		return done, err
	})
}

func poll(ctx context.Context, done func() (bool, error)) error {
	ctx, cancel := context.WithTimeout(ctx, deadline)
	defer cancel()
	for {
		if ok, err := done(); ok || err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("gave up waiting: %w", ctx.Err())
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func (s *side) apply(ctx context.Context, name, version string) error {
	raw, err := manifests.ReadFile(name)
	if err != nil {
		return err
	}
	raw = bytes.ReplaceAll(raw, []byte("$VERSION"), []byte(version))
	_, err = kubectl(ctx, raw, "-n", s.namespace, "apply", "-f", "-")
	return err
}

func (s *side) read(ctx context.Context) error {
	raw, err := kubectl(ctx, nil, "get", "--raw", "/api/v1/namespaces/"+s.namespace+"/pods/load:9090/proxy/stats")
	if err != nil {
		return err
	}
	var all map[string]stats
	if err := json.Unmarshal(raw, &all); err != nil {
		return err
	}
	return s.record(all["customers"])
}

func (s *side) record(now stats) error {
	if now.Total < s.stats.Total {
		return errors.New("the load generator lost its counts, so this run proves nothing")
	}
	s.stats = now
	return nil
}

// deploymentsUpgraded looks at pods, because a Deployment calls itself done while old pods still answer.
func deploymentsUpgraded(ctx context.Context, s *side, version string) (bool, string, error) {
	raw, err := kubectl(ctx, nil, "-n", s.namespace, "get", "pods", "-l", "app!=load", "-o", "json")
	if err != nil {
		return false, "", err
	}
	var pods struct {
		Items []struct {
			Spec struct {
				Containers []struct {
					Env []struct{ Name, Value string }
				}
			}
			Status struct {
				Conditions []struct{ Type, Status string }
			}
		}
	}
	if err := json.Unmarshal(raw, &pods); err != nil {
		return false, "", err
	}
	ready, other := 0, 0
	for _, p := range pods.Items {
		current := false
		for _, c := range p.Spec.Containers {
			for _, e := range c.Env {
				current = current || (e.Name == "VERSION" && e.Value == version)
			}
		}
		if !current {
			other++
			continue
		}
		for _, c := range p.Status.Conditions {
			if c.Type == "Ready" && c.Status == "True" {
				ready++
			}
		}
	}
	return ready == 6 && other == 0, fmt.Sprintf("%d new pods ready, %d old pods left", ready, other), nil
}

func groupUpgraded(ctx context.Context, s *side, version string) (bool, string, error) {
	raw, err := kubectl(ctx, nil, "-n", s.namespace, "get", "releasegroup", "shop", "-o", "json")
	if err != nil {
		return false, "", err
	}
	var g struct {
		Metadata struct{ Generation int64 }
		Status   struct {
			Phase, Revision, StableRevision, Message string
			ObservedGeneration                       int64
			Weight                                   int
		}
	}
	if err := json.Unmarshal(raw, &g); err != nil {
		return false, "", err
	}
	if g.Status.ObservedGeneration != g.Metadata.Generation {
		return false, "starting", nil
	}
	if g.Status.Phase == "Failed" {
		return false, "", errors.New(g.Status.Message)
	}
	doing := g.Status.Phase
	if doing == "Shifting" {
		doing = fmt.Sprintf("%s, %d%% of new customers on %s", doing, g.Status.Weight, version)
	}
	return g.Status.Phase == "Stable" && g.Status.StableRevision == g.Status.Revision, doing, nil
}

func table(sides []*side) string {
	var b strings.Builder
	w := tabwriter.NewWriter(&b, 0, 0, 3, ' ', tabwriter.AlignRight)
	_, _ = fmt.Fprintln(w, "\tRequests\tBroken by version mismatch\tFailed otherwise\tTime\t")
	for _, s := range sides {
		_, _ = fmt.Fprintf(w, "%s\t%d\t%d\t%d\t%.0fs\t\n",
			s.title, s.stats.Total, s.stats.Mixed, s.stats.Failed, s.took.Seconds())
	}
	_ = w.Flush()
	return b.String()
}

// verdict returns an error unless the run proves the claim.
func verdict(plain, matchstep stats) error {
	var errs []error
	for name, s := range map[string]stats{"plain rolling update": plain, "matchstep": matchstep} {
		if s.Versions["v1"] == 0 || s.Versions["v2"] == 0 {
			errs = append(errs, fmt.Errorf("the %s was not measured on both versions: %v", name, s.Versions))
		}
	}
	if plain.Mixed == 0 {
		errs = append(errs, errors.New("the plain rolling update had no version mismatches, so this run proves nothing"))
	}
	if matchstep.Mixed+matchstep.Failed > 0 {
		errs = append(errs, fmt.Errorf("matchstep broke requests: %s", matchstep.Example))
	}
	return errors.Join(errs...)
}

func kubectl(ctx context.Context, stdin []byte, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, "kubectl", append([]string{"--kubeconfig", kubeconfig}, args...)...)
	cmd.Stdin = bytes.NewReader(stdin)
	var out, problem bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &problem
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("kubectl %s: %w: %s", args[0], err, strings.TrimSpace(problem.String()))
	}
	return out.Bytes(), nil
}
