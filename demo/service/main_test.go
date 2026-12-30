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
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// R12: with incompatible contracts, a customer's request breaks exactly when two versions meet, and the
// load generator can tell that apart from any other failure, even two hops away.
func TestVersionsThatMeetBreakTheRequest(t *testing.T) {
	start := func(name, version string, strict bool, calls ...string) string {
		s := httptest.NewServer(server{self: Hop{name, version}, strict: strict, calls: calls}.handler())
		t.Cleanup(s.Close)
		return s.URL
	}
	dead := httptest.NewServer(http.NotFoundHandler())
	dead.Close()
	for _, tt := range []struct {
		name          string
		web           string
		mixed, failed int
	}{
		{"same version", start("web", "v1", true, start("orders", "v1", true, start("pricing", "v1", true))), 0, 0},
		{"next hop differs", start("web", "v1", true, start("orders", "v2", true)), 1, 0},
		{"last hop differs", start("web", "v1", true, start("orders", "v1", true, start("pricing", "v2", true))), 1, 0},
		{"compatible versions still count as mixed", start("web", "v1", false, start("orders", "v2", false)), 1, 0},
		{"unreachable is not a mismatch", start("web", "v1", true, dead.URL), 0, 1},
	} {
		s := &Stats{Versions: map[string]int{}}
		s.add([]Hop{{"web", "v1"}}, nil)
		s.add(ask(t.Context(), plain, tt.web, "", ""))
		if s.Total != 2 || s.Mixed != tt.mixed || s.Failed != tt.failed {
			t.Errorf("%s: %+v, want %d mixed and %d failed", tt.name, s, tt.mixed, tt.failed)
		}
		if refused := strings.Contains(s.Example, "cannot answer"); refused != strings.Contains(tt.name, "differs") {
			t.Errorf("%s: refused = %v: %s", tt.name, refused, s.Example)
		}
	}
}

func TestFailuresBeforeTheFirstAnswerDoNotCount(t *testing.T) {
	s := &Stats{Versions: map[string]int{}}
	s.add(nil, errors.New("refused"))
	s.add([]Hop{{"web", "v1"}}, nil)
	s.add(nil, errors.New("refused"))
	if s.Total != 2 || s.Failed != 1 {
		t.Errorf("%+v", s)
	}
}

// S1: moving forward once is fine; coming back is not.
func TestReturningCustomersAreCounted(t *testing.T) {
	for visit, want := range map[string]int{
		"": 0, "v1 v1": 0, "v1 v2 v2": 0, "v1 v2 v3": 0, "v2 v1 v2": 1, "v1 v1 v2 v1": 1,
	} {
		s := &Stats{}
		s.leave(strings.Fields(visit))
		if s.Customers != 1 || s.Returned != want {
			t.Errorf("%q: %+v, want %d returned", visit, s, want)
		}
	}
}
