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

package routing

import (
	"fmt"
	"math"
	"math/rand/v2"
	"reflect"
	"regexp"
	"strings"
	"testing"

	istio "istio.io/api/networking/v1alpha3"
)

func rev(name, entry string, members ...string) *Revision {
	r := &Revision{Name: name, Entry: entry, Ports: map[string]int32{}}
	for i, m := range members {
		r.Ports[m] = int32(8080 + i)
	}
	return r
}

type caller struct {
	namespace, group, revision string
	cookies                    string
}

// pick follows Istio's documented evaluation: the first rule whose conditions all hold wins.
func pick(t *testing.T, vs *istio.VirtualService, c caller) *istio.HTTPRoute {
	t.Helper()
	labels := map[string]string{LabelGroup: c.group, LabelRevision: c.revision}
	for _, rule := range vs.Http {
		matched := len(rule.Match) == 0
		for _, m := range rule.Match {
			ok := m.SourceNamespace == "" || m.SourceNamespace == c.namespace
			for k, v := range m.SourceLabels {
				ok = ok && labels[k] == v
			}
			for k, v := range m.Headers {
				if k != "cookie" {
					t.Fatalf("unexpected header rule for %s", k)
				}
				// Istio matches the whole value.
				ok = ok && regexp.MustCompile("^(?:"+v.GetRegex()+")$").MatchString(c.cookies)
			}
			matched = matched || ok
		}
		if matched {
			return rule
		}
	}
	t.Fatal("no rule matched")
	return nil
}

// answers returns the weight each host has for this caller.
func answers(t *testing.T, vs *istio.VirtualService, c caller) map[string]int32 {
	t.Helper()
	rule, out := pick(t, vs, c), map[string]int32{}
	if r := rule.DirectResponse; r != nil {
		out[fmt.Sprint(r.Status)] = 100
	}
	for _, d := range rule.Route {
		w := d.Weight
		if len(rule.Route) == 1 {
			w = 100
		}
		out[d.Destination.Host] += w
	}
	return out
}

func TestEachRevisionTalksToItself(t *testing.T) {
	a, b := rev("a", "web", "web", "orders"), rev("b", "web", "web", "orders")
	situations := map[string]Input{
		"only stable": {Stable: a},
		"preparing":   {Stable: a, Candidate: b},
		"shifting":    {Stable: a, Candidate: b, Weight: 50},
		"all shifted": {Stable: a, Candidate: b, Weight: 100},
		"draining":    {Stable: b, Retiring: a},
		"rolled back": {Stable: a, Retiring: b},
		"first":       {Candidate: a},
	}
	for name, in := range situations {
		in.Group, in.Namespace = "shop", "default"
		rules := Members(in)
		for _, r := range []*Revision{in.Stable, in.Candidate, in.Retiring} {
			if r == nil {
				continue
			}
			for _, target := range []string{"web", "orders"} {
				want := map[string]int32{target + "-" + r.Name: 100}
				if got := answers(t, rules[target], caller{namespace: "default", group: "shop", revision: r.Name}); !reflect.DeepEqual(got, want) {
					t.Errorf("%s: %s calling %s gets %v, want %v", name, r.Name, target, got, want)
				}
			}
		}
	}
}

func TestOutsiders(t *testing.T) {
	a, b := rev("a", "web", "web", "orders"), rev("b", "web", "web", "orders")
	outsiders := map[string]caller{
		"plain pod":                      {namespace: "default"},
		"another group's candidate":      {namespace: "default", group: "other", revision: "b"},
		"same labels, another namespace": {namespace: "elsewhere", group: "shop", revision: "b"},
	}
	for who, c := range outsiders {
		for _, w := range []int32{0, 1, 10, 50, 99, 100} {
			in := Input{Group: "shop", Namespace: "default", Stable: a, Candidate: b, Weight: w}
			want := map[string]int32{"web-a": 100 - w, "web-b": w}
			for host, share := range want {
				if share == 0 {
					delete(want, host)
				}
			}
			if got := answers(t, Members(in)["web"], c); !reflect.DeepEqual(got, want) {
				t.Errorf("%s to web at %d%%: %v, want %v", who, w, got, want)
			}
			if got := answers(t, Members(in)["orders"], c); !reflect.DeepEqual(got, map[string]int32{"orders-a": 100}) {
				t.Errorf("%s to orders at %d%%: %v, want stable only", who, w, got)
			}
		}
	}
	first := Input{Group: "shop", Namespace: "default", Candidate: a}
	if got := answers(t, Members(first)["web"], caller{}); !reflect.DeepEqual(got, map[string]int32{"web": 100}) {
		t.Errorf("before the first revision is ready: %v, want the empty main Service", got)
	}
}

// R4, R9: a pod on a node that was cut off can outlive its revision, and must not reach another one.
func TestLeftoverPodsAreRefused(t *testing.T) {
	b, c := rev("b", "web", "web", "orders"), rev("c", "web", "web", "orders")
	for name, in := range map[string]Input{
		"between releases": {Stable: b},
		"next release":     {Stable: b, Candidate: c, Weight: 50},
	} {
		in.Group, in.Namespace, in.Release = "shop", "default", "1"
		for m, vs := range Members(in) {
			// Even with a customer's cookie passed along.
			leftover := caller{namespace: "default", group: "shop", revision: "a", cookies: "matchstep-shop=1.c.candidate"}
			if got := answers(t, vs, leftover); !reflect.DeepEqual(got, map[string]int32{"503": 100}) {
				t.Errorf("%s: leftover pod calling %s gets %v, want 503", name, m, got)
			}
		}
	}
}

func TestMembersThatComeAndGo(t *testing.T) {
	in := Input{Group: "shop", Namespace: "default", Weight: 50,
		Stable: rev("a", "web", "web", "legacy"), Candidate: rev("b", "web", "web", "cache")}
	rules := Members(in)
	if len(rules) != 3 {
		t.Fatalf("rules for %d members, want 3", len(rules))
	}
	for _, tt := range []struct {
		target, from, want string
	}{
		{"cache", "b", "cache-b"}, {"cache", "a", "503"}, {"cache", "", "cache"},
		{"legacy", "a", "legacy-a"}, {"legacy", "b", "503"}, {"legacy", "", "legacy-a"},
	} {
		from := caller{namespace: "default"}
		if tt.from != "" {
			from.group, from.revision = "shop", tt.from
		}
		if got := answers(t, rules[tt.target], from); !reflect.DeepEqual(got, map[string]int32{tt.want: 100}) {
			t.Errorf("%q calling %s gets %v, want %s", tt.from, tt.target, got, tt.want)
		}
	}
	if p := rules["cache"].Http[0].Route[0].Destination.Port.Number; p != 8081 {
		t.Errorf("port = %d, want 8081", p)
	}
}

func TestIngress(t *testing.T) {
	a := rev("a", "web", "web", "orders")
	renamed := rev("b", "front", "front", "orders")
	at := func(stable, candidate *Revision, w int32) string {
		vs := Ingress(Input{Group: "shop", Namespace: "default", Stable: stable, Candidate: candidate, Weight: w,
			Gateways: []string{"istio-system/public"}, Hosts: []string{"shop.example.com"}})
		if !reflect.DeepEqual(vs.Hosts, []string{"shop.example.com"}) || !reflect.DeepEqual(vs.Gateways, []string{"istio-system/public"}) {
			t.Errorf("hosts %v, gateways %v", vs.Hosts, vs.Gateways)
		}
		return fmt.Sprint(answers(t, vs, caller{}))
	}
	for _, tt := range []struct{ got, want string }{
		{at(a, nil, 0), "map[web-a:100]"},
		{at(a, renamed, 0), "map[web-a:100]"},
		{at(a, renamed, 30), "map[front-b:30 web-a:70]"},
		{at(a, renamed, 100), "map[front-b:100]"},
		{at(nil, a, 0), "map[web:100]"},
	} {
		if tt.got != tt.want {
			t.Errorf("got %s, want %s", tt.got, tt.want)
		}
	}
	if Ingress(Input{Stable: a}) != nil {
		t.Error("rules without a gateway")
	}
}

// A renamed entry has no single host both revisions serve, so in-mesh callers of either name stay on stable.
func TestRenamedEntryIsNotSplitByName(t *testing.T) {
	in := Input{Group: "shop", Namespace: "default", Weight: 50, Stable: rev("a", "web", "web", "api"), Candidate: rev("b", "api", "web", "api")}
	for _, m := range []string{"web", "api"} {
		if got := answers(t, Members(in)[m], caller{}); !reflect.DeepEqual(got, map[string]int32{m + "-a": 100}) {
			t.Errorf("%s: %v", m, got)
		}
	}
}

// visit follows one request like a browser: it draws among the destinations and keeps the cookie it is given.
func visit(t *testing.T, vs *istio.VirtualService, rng *rand.Rand, cookies string) (host, kept string) {
	t.Helper()
	rule := pick(t, vs, caller{cookies: cookies})
	var sum int32
	for _, d := range rule.Route {
		sum += d.Weight
	}
	chosen := rule.Route[0]
	if len(rule.Route) > 1 {
		n := rng.Int32N(sum)
		for _, d := range rule.Route {
			if chosen = d; n < d.Weight {
				break
			}
			n -= d.Weight
		}
	}
	if set := chosen.Headers.GetResponse().GetAdd()["set-cookie"]; set != "" {
		pair, attributes, _ := strings.Cut(set, ";")
		if attributes != " Path=/; HttpOnly; SameSite=Lax" {
			t.Fatalf("cookie attributes = %q", attributes)
		}
		cookies = pair
	}
	return chosen.Destination.Host, cookies
}

func shiftingTo(stable, candidate string, release int, weight int32, past ...int32) Input {
	return Input{Group: "shop", Namespace: "default", Weight: weight, PastWeights: past, Release: fmt.Sprintf("uid-%d", release),
		Stable: rev(stable, "web", "web", "orders"), Candidate: rev(candidate, "web", "web", "orders"),
		Gateways: []string{"public"}, Hosts: []string{"shop.example"}}
}

var doors = map[string]func(Input) *istio.VirtualService{
	"mesh": func(in Input) *istio.VirtualService { return Members(in)["web"] }, "gateway": Ingress,
}

// S1: whatever the steps, the weight is the share of customers on the candidate, nobody moves within a
// step, and nobody goes back.
func TestWeightIsAShareOfCustomers(t *testing.T) {
	const customers = 2000
	for door, rules := range doors {
		for _, steps := range [][]int32{{10, 50, 100}, {5, 10, 15, 20, 25, 30, 35, 40, 45, 50, 100}, {1, 99, 100}} {
			rng := rand.New(rand.NewPCG(1, 2))
			cookies, was := make([]string, customers), make([]string, customers)
			for step, w := range steps {
				vs := rules(shiftingTo("a", "b", 7, w, steps[:step]...))
				moved := 0
				for i := range customers {
					// Every third customer stays away for every other step.
					if i%3 == 0 && w%10 == 5 {
						continue
					}
					var first string
					for n := range 5 {
						var host string
						if host, cookies[i] = visit(t, vs, rng, cookies[i]); n == 0 {
							first = host
						}
						if host != first || (was[i] == "web-b" && host != "web-b") {
							t.Fatalf("%s, steps %v at %d%%: a customer went from %s to %s", door, steps, w, first, host)
						}
					}
					was[i] = first
					if first == "web-b" {
						moved++
					}
				}
				seen := customers
				if w%10 == 5 {
					seen = customers - (customers+2)/3
				}
				if share := 100 * float64(moved) / float64(seen); math.Abs(share-float64(w)) > 3 {
					t.Errorf("%s, steps %v: %.1f%% of customers on the candidate at %d%%", door, steps, share, w)
				}
			}
		}
	}
}

// S1: cookies mean nothing outside the release that set them, and only an exact one counts.
func TestCookiesAreForOneRelease(t *testing.T) {
	moved, stayed := shiftingTo("a", "b", 7, 10).cookie(100), shiftingTo("a", "b", 7, 10).cookie(10)
	fresh := map[string]int32{"web-a": 90, "web-b": 10}
	for door, rules := range doors {
		for _, tt := range []struct {
			name    string
			in      Input
			cookies string
			want    map[string]int32
		}{
			{"moved", shiftingTo("a", "b", 7, 10), moved, map[string]int32{"web-b": 100}},
			{"stayed", shiftingTo("a", "b", 7, 10), stayed, map[string]int32{"web-a": 100}},
			{"moved, then a retry", shiftingTo("a", "b", 8, 10), moved, fresh},
			{"stayed, then a retry", shiftingTo("a", "b", 8, 10), stayed, fresh},
			{"moved, then another candidate", shiftingTo("a", "d", 8, 10), moved, map[string]int32{"web-a": 90, "web-d": 10}},
			{"stayed, then another candidate", shiftingTo("a", "d", 8, 10), stayed, map[string]int32{"web-a": 90, "web-d": 10}},
			{"moved, group made anew", shiftingTo("a", "d", 7, 10), moved, map[string]int32{"web-a": 90, "web-d": 10}},
			{"moved, weight at zero", shiftingTo("a", "b", 7, 0), moved, map[string]int32{"web-a": 100}},
			{"stayed, everyone moves", shiftingTo("a", "b", 7, 100, 10), stayed, map[string]int32{"web-b": 100}},
			{"stayed, next step draws the rest", shiftingTo("a", "b", 7, 50, 10), stayed, map[string]int32{"web-a": 50, "web-b": 40}},
			{"among other cookies", shiftingTo("a", "b", 7, 10), "x=1; " + moved + "; y=2", map[string]int32{"web-b": 100}},
			{"longer value", shiftingTo("a", "b", 7, 10), moved + "2", fresh},
			{"longer name", shiftingTo("a", "b", 7, 10), "x" + moved, fresh},
			{"dot is a dot", shiftingTo("a", "b", 7, 10), strings.Replace(moved, ".", "x", 1), fresh},
			{"no cookie", shiftingTo("a", "b", 7, 10), "", fresh},
		} {
			if got := answers(t, rules(tt.in), caller{cookies: tt.cookies}); !reflect.DeepEqual(got, tt.want) {
				t.Errorf("%s, %s: %v, want %v", door, tt.name, got, tt.want)
			}
		}
		back := shiftingTo("a", "b", 7, 0)
		back.Candidate, back.Retiring = nil, back.Candidate
		if got := answers(t, rules(back), caller{cookies: moved}); !reflect.DeepEqual(got, map[string]int32{"web-a": 100}) {
			t.Errorf("%s: after a rollback %v", door, got)
		}
	}
	// A group pod may pass a customer's cookie on. Its own revision still decides.
	in := shiftingTo("a", "b", 7, 50)
	pod := caller{namespace: "default", group: "shop", revision: "a", cookies: moved}
	if got := answers(t, Members(in)["web"], pod); !reflect.DeepEqual(got, map[string]int32{"web-a": 100}) {
		t.Errorf("a cookie pulled a pod across revisions: %v", got)
	}
	// Only the entry may be split, by weight or by cookie.
	if got := answers(t, Members(in)["orders"], caller{cookies: moved}); !reflect.DeepEqual(got, map[string]int32{"orders-a": 100}) {
		t.Errorf("a cookie opened a way past the entry: %v", got)
	}
}
