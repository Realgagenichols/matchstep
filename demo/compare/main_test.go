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

package main

import (
	"strings"
	"testing"
	"time"
)

// R12: the run fails unless it shows both that plain updates break and that matchstep does not.
func TestVerdict(t *testing.T) {
	both := map[string]int{"v1": 10, "v2": 10}
	broken, clean := stats{Mixed: 5, Versions: both}, stats{Versions: both}
	for _, tt := range []struct {
		name             string
		plain, matchstep stats
		problem          string
	}{
		{"as claimed", broken, clean, ""},
		{"nothing broke anywhere", clean, clean, "proves nothing"},
		{"plain only failed for other reasons", stats{Failed: 5, Versions: both}, clean, "proves nothing"},
		{"matchstep mixed", broken, broken, "matchstep broke requests"},
		{"matchstep failed", broken, stats{Failed: 1, Versions: both}, "matchstep broke requests"},
		{"matchstep never upgraded", broken, stats{Versions: map[string]int{"v1": 10}}, "matchstep was not measured"},
		{"no requests at all", stats{}, stats{}, "matchstep was not measured"},
	} {
		err := verdict(tt.plain, tt.matchstep)
		if (err == nil) != (tt.problem == "") || (err != nil && !strings.Contains(err.Error(), tt.problem)) {
			t.Errorf("%s: %v, want %q", tt.name, err, tt.problem)
		}
	}
}

func TestLostCountsAreNotAGoodResult(t *testing.T) {
	s := &side{}
	if err := s.record(stats{Total: 500, Failed: 40}); err != nil {
		t.Fatal(err)
	}
	if err := s.record(stats{Total: 20}); err == nil || s.stats.Failed != 40 {
		t.Errorf("a restarted load generator hid its failures: %v, %+v", err, s.stats)
	}
}

func TestTable(t *testing.T) {
	got := table([]*side{
		{title: "Plain", took: 31 * time.Second, stats: stats{Total: 1234, Mixed: 56, Failed: 7}},
		{title: "matchstep", took: 42 * time.Second, stats: stats{Total: 8901}},
	})
	var lines []string
	for l := range strings.Lines(got) {
		lines = append(lines, strings.Join(strings.Fields(l), " "))
	}
	want := []string{
		"Requests Broken by version mismatch Failed otherwise Time",
		"Plain 1234 56 7 31s", "matchstep 8901 0 0 42s",
	}
	if strings.Join(lines, "\n") != strings.Join(want, "\n") {
		t.Errorf("got\n%s", got)
	}
}

// R12: the comparison is only fair if both sides run the same thing.
func TestBothSidesRunTheSameServices(t *testing.T) {
	settings := func(name string) string {
		raw, err := manifests.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for l := range strings.Lines(string(raw)) {
			l = strings.TrimSpace(l)
			for _, p := range []string{"image", "args", "- {name:", "readinessProbe", "lifecycle", "replicas"} {
				if strings.HasPrefix(l, p) {
					out = append(out, l)
				}
			}
		}
		return strings.Join(out, "\n")
	}
	if a, b := settings("plain.yaml"), settings("matchstep.yaml"); a != b || strings.Count(a, "lifecycle") != 3 {
		t.Errorf("plain:\n%s\n\nmatchstep:\n%s", a, b)
	}
}
