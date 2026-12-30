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

// answers follows Istio's documented evaluation: the first rule whose conditions all hold wins.
// It returns the share of requests each host receives.
func answers(t *testing.T, vs *istio.VirtualService, c caller) map[string]int32 {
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
				ok = ok && regexp.MustCompile("^(?:"+v.GetRegex()+")$").MatchString(c.cookies) // Istio matches the whole value
			}
			matched = matched || ok
		}
		if !matched {
			continue
		}
		out := map[string]int32{}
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
	t.Fatal("no rule matched")
	return nil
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
		if got := answers(t, rules[tt.target], caller{namespace: "default", group: "shop", revision: tt.from}); !reflect.DeepEqual(got, map[string]int32{tt.want: 100}) {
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

// cookieFrom returns the cookie the rules hand out with an answer from host, as a browser would send it back.
func cookieFrom(t *testing.T, vs *istio.VirtualService, host string) string {
	t.Helper()
	for _, d := range vs.Http[len(vs.Http)-1].Route {
		if d.Destination.Host == host {
			pair, _, _ := strings.Cut(d.Headers.GetResponse().GetAdd()["set-cookie"], ";")
			return pair
		}
	}
	t.Fatalf("no route to %s", host)
	return ""
}

// S1: a customer is drawn once per step, stays with the candidate once there, and is never trapped.
func TestCustomersStayWhereTheyAre(t *testing.T) {
	a, b, c := rev("a", "web", "web", "orders"), rev("b", "web", "web", "orders"), rev("c", "web", "web", "orders")
	at := func(stable, candidate *Revision, w int32) Input {
		return Input{Group: "shop", Namespace: "default", Stable: stable, Candidate: candidate, Weight: w,
			Gateways: []string{"public"}, Hosts: []string{"shop.example"}}
	}
	for door, rules := range map[string]func(Input) *istio.VirtualService{
		"mesh": func(in Input) *istio.VirtualService { return Members(in)["web"] }, "gateway": Ingress,
	} {
		ten := rules(at(a, b, 10))
		moved, stayed := cookieFrom(t, ten, "web-b"), cookieFrom(t, ten, "web-a")
		if moved == "" || stayed == "" || moved == stayed {
			t.Fatalf("%s: cookies %q and %q", door, moved, stayed)
		}
		for _, tt := range []struct {
			name    string
			in      Input
			cookies string
			want    map[string]int32
		}{
			{"moved", at(a, b, 10), moved, map[string]int32{"web-b": 100}},
			{"moved, next step", at(a, b, 50), moved, map[string]int32{"web-b": 100}},
			{"moved, rolled back", Input{Group: "shop", Stable: a, Retiring: b, Gateways: []string{"public"}}, moved, map[string]int32{"web-a": 100}},
			{"moved, weight back at zero", at(a, b, 0), moved, map[string]int32{"web-a": 100}},
			{"moved, one release later", at(b, c, 10), moved, map[string]int32{"web-b": 90, "web-c": 10}},
			{"stayed", at(a, b, 10), stayed, map[string]int32{"web-a": 100}},
			{"stayed, next step draws again", at(a, b, 50), stayed, map[string]int32{"web-a": 50, "web-b": 50}},
			{"stayed, everyone moves", at(a, b, 100), stayed, map[string]int32{"web-b": 100}},
			{"among other cookies", at(a, b, 10), "x=1; " + moved + "; y=2", map[string]int32{"web-b": 100}},
			{"longer value", at(a, b, 10), moved + "2", map[string]int32{"web-a": 90, "web-b": 10}},
			{"longer name", at(a, b, 10), "x" + moved, map[string]int32{"web-a": 90, "web-b": 10}},
			{"no cookie", at(a, b, 10), "", map[string]int32{"web-a": 90, "web-b": 10}},
		} {
			if got := answers(t, rules(tt.in), caller{cookies: tt.cookies}); !reflect.DeepEqual(got, tt.want) {
				t.Errorf("%s, %s: %v, want %v", door, tt.name, got, tt.want)
			}
		}
	}
	// A group pod may pass a customer's cookie on. Its own revision still decides.
	in := at(a, b, 50)
	if got := answers(t, Members(in)["web"], caller{namespace: "default", group: "shop", revision: "a", cookies: "podmap-shop=b"}); !reflect.DeepEqual(got, map[string]int32{"web-a": 100}) {
		t.Errorf("a cookie pulled a pod across revisions: %v", got)
	}
	// Only the entry may be split, by weight or by cookie.
	if got := answers(t, Members(in)["orders"], caller{cookies: "podmap-shop=b"}); !reflect.DeepEqual(got, map[string]int32{"orders-a": 100}) {
		t.Errorf("a cookie opened a way past the entry: %v", got)
	}
}
