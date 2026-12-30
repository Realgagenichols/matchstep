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

// Package routing writes the Istio rules that keep each revision talking to itself.
//
// Every member has one Service per revision, named by ServiceName. A VirtualService on the member's
// normal host looks at the caller's pod labels and picks one of them. The caller changes nothing.
package routing

import (
	"fmt"
	"maps"
	"net/http"
	"regexp"
	"slices"
	"strconv"

	istio "istio.io/api/networking/v1alpha3"
)

// Labels on every pod matchstep creates.
const (
	LabelGroup    = "matchstep.dev/group"
	LabelMember   = "matchstep.dev/member"
	LabelRevision = "matchstep.dev/revision"
)

// Revision is a live version of the group.
type Revision struct {
	Name  string
	Entry string
	// Ports maps each member to its port.
	Ports map[string]int32
}

// Input is everything the rules depend on. Unused revisions are nil.
type Input struct {
	Group     string
	Namespace string
	Stable    *Revision
	Candidate *Revision
	Retiring  *Revision
	// Weight is the percentage of entry traffic for Candidate.
	Weight int32
	// PastWeights are the weights this release held before.
	PastWeights []int32
	// Release is different for every release, retries included.
	Release string
	// Gateways and Hosts are where customers arrive, if not from inside the mesh.
	Gateways []string
	Hosts    []string
}

// ServiceName is the Service that reaches one member in one revision.
func ServiceName(member, revision string) string { return member + "-" + revision }

// Members returns the rules for each member's own host.
func Members(in Input) map[string]*istio.VirtualService {
	out := map[string]*istio.VirtualService{}
	for _, r := range []*Revision{in.Stable, in.Candidate, in.Retiring} {
		if r == nil {
			continue
		}
		for m := range maps.Keys(r.Ports) {
			out[m] = nil
		}
	}
	for m := range out {
		vs := &istio.VirtualService{Hosts: []string{m}}
		for _, r := range []*Revision{in.Candidate, in.Retiring, in.Stable} {
			if r == nil {
				continue
			}
			rule := &istio.HTTPRoute{Match: []*istio.HTTPMatchRequest{{
				SourceNamespace: in.Namespace,
				SourceLabels:    map[string]string{LabelGroup: in.Group, LabelRevision: r.Name},
			}}}
			if r.has(m) {
				rule.Route = []*istio.HTTPRouteDestination{r.to(m)}
			} else {
				// Letting this through would mix revisions now and break anyway once the other one is gone.
				rule.DirectResponse = refuse(m + " is not part of revision " + r.Name)
			}
			vs.Http = append(vs.Http, rule)
		}
		// A pod of any other revision should be gone, but one on a node that was cut off can still be running.
		vs.Http = append(vs.Http, &istio.HTTPRoute{
			Match: []*istio.HTTPMatchRequest{{
				SourceNamespace: in.Namespace, SourceLabels: map[string]string{LabelGroup: in.Group}}},
			DirectResponse: refuse("the caller's revision is no longer in use"),
		})
		// Everyone else counts as entry traffic if this is the entry in both revisions, and gets stable otherwise.
		route := []*istio.HTTPRouteDestination{in.stable(m)}
		if in.Stable != nil && in.Candidate != nil && in.Stable.Entry == m && in.Candidate.Entry == m {
			route = in.split(m, m)
			vs.Http = append(vs.Http, in.returning(m, m)...)
		}
		vs.Http = append(vs.Http, &istio.HTTPRoute{Route: route})
		out[m] = vs
	}
	return out
}

func refuse(why string) *istio.HTTPDirectResponse {
	return &istio.HTTPDirectResponse{Status: http.StatusServiceUnavailable,
		Body: &istio.HTTPBody{Specifier: &istio.HTTPBody_String_{String_: "matchstep: " + why + "\n"}}}
}

// Ingress returns the rules for traffic from gateways, or nil if there is none.
func Ingress(in Input) *istio.VirtualService {
	first := in.Stable
	if first == nil {
		first = in.Candidate
	}
	if len(in.Gateways) == 0 || first == nil {
		return nil
	}
	route := []*istio.HTTPRouteDestination{in.stable(first.Entry)}
	var rules []*istio.HTTPRoute
	if in.Stable != nil && in.Candidate != nil {
		route = in.split(in.Stable.Entry, in.Candidate.Entry)
		rules = in.returning(in.Stable.Entry, in.Candidate.Entry)
	}
	return &istio.VirtualService{
		Hosts:    slices.Clone(in.Hosts),
		Gateways: slices.Clone(in.Gateways),
		Http:     append(rules, &istio.HTTPRoute{Route: route}),
	}
}

func (in Input) split(stableEntry, candidateEntry string) []*istio.HTTPRouteDestination {
	switch in.Weight {
	case 0:
		return []*istio.HTTPRouteDestination{in.stable(stableEntry)}
	case 100:
		return []*istio.HTTPRouteDestination{in.Candidate.to(candidateEntry)}
	}
	return in.draw(stableEntry, candidateEntry, 0)
}

// draw divides customers who were on stable when the weight was from. Istio's weights are relative, so
// (100-Weight) to (Weight-from) moves exactly enough of them to bring all customers together to Weight.
func (in Input) draw(stableEntry, candidateEntry string, from int32) []*istio.HTTPRouteDestination {
	old, next := in.stable(stableEntry), in.Candidate.to(candidateEntry)
	old.Weight, next.Weight = 100-in.Weight, in.Weight-from
	old.Headers, next.Headers = remember(in.cookie(in.Weight)), remember(in.cookie(100))
	return []*istio.HTTPRouteDestination{old, next}
}

// returning handles customers who carry our cookie. Each is drawn once per step, so the weight is a share
// of customers and not of requests: drawing on every request would take almost everyone who makes a few
// of them to the candidate at the first step.
//
// Someone who reached the candidate stays. Someone who stayed on stable is settled for the current step,
// and drawn again at a later one.
func (in Input) returning(stableEntry, candidateEntry string) []*istio.HTTPRoute {
	if in.Weight <= 0 || in.Weight >= 100 {
		return nil // everyone goes to the same place
	}
	rules := []*istio.HTTPRoute{
		{Match: recall(in.cookie(100)), Route: []*istio.HTTPRouteDestination{in.Candidate.to(candidateEntry)}},
		{Match: recall(in.cookie(in.Weight)), Route: []*istio.HTTPRouteDestination{in.stable(stableEntry)}},
	}
	for _, w := range in.PastWeights {
		rules = append(rules, &istio.HTTPRoute{
			Match: recall(in.cookie(w)), Route: in.draw(stableEntry, candidateEntry, w)})
	}
	return rules
}

// cookie records where its holder is: on the candidate (100), or on stable as of that weight. It names the
// release, so it means nothing in the next one or in a retry of this one.
func (in Input) cookie(weight int32) string {
	place := "stable-" + strconv.Itoa(int(weight))
	if weight == 100 {
		place = "candidate"
	}
	return fmt.Sprintf("matchstep-%s=%s.%s.%s", in.Group, in.Release, in.Candidate.Name, place)
}

// remember adds the cookie next to any the application sets. It ends with the browser session.
func remember(cookie string) *istio.Headers {
	return &istio.Headers{Response: &istio.Headers_HeaderOperations{
		Add: map[string]string{"set-cookie": cookie + "; Path=/; HttpOnly; SameSite=Lax"}}}
}

func recall(cookie string) []*istio.HTTPMatchRequest {
	return []*istio.HTTPMatchRequest{{Headers: map[string]*istio.StringMatch{"cookie": {
		MatchType: &istio.StringMatch_Regex{Regex: "(.*; ?)?" + regexp.QuoteMeta(cookie) + "(;.*)?"}}}}}
}

// stable routes to the member's stable pods. Without any, it names the member's main Service, which then
// selects nothing, so callers get a clean 503 instead of an unready candidate.
func (in Input) stable(m string) *istio.HTTPRouteDestination {
	if in.Stable.has(m) {
		return in.Stable.to(m)
	}
	return &istio.HTTPRouteDestination{Destination: &istio.Destination{Host: m}}
}

func (r *Revision) has(m string) bool {
	if r == nil {
		return false
	}
	_, ok := r.Ports[m]
	return ok
}

func (r *Revision) to(m string) *istio.HTTPRouteDestination {
	return &istio.HTTPRouteDestination{Destination: &istio.Destination{
		Host: ServiceName(m, r.Name),
		Port: &istio.PortSelector{Number: uint32(r.Ports[m])},
	}}
}
