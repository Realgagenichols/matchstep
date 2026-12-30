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
	"maps"
	"net/http"
	"slices"

	istio "istio.io/api/networking/v1alpha3"
)

// Labels on every pod podmap creates.
const (
	LabelGroup    = "podmap.dev/group"
	LabelMember   = "podmap.dev/member"
	LabelRevision = "podmap.dev/revision"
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
				rule.DirectResponse = &istio.HTTPDirectResponse{Status: http.StatusServiceUnavailable,
					Body: &istio.HTTPBody{Specifier: &istio.HTTPBody_String_{
						String_: "podmap: " + m + " is not part of revision " + r.Name + "\n"}}}
			}
			vs.Http = append(vs.Http, rule)
		}
		// Everyone else counts as entry traffic if this is the entry in both revisions, and gets stable otherwise.
		route := []*istio.HTTPRouteDestination{in.stable(m)}
		if in.Stable != nil && in.Candidate != nil && in.Stable.Entry == m && in.Candidate.Entry == m {
			route = in.split(m, m)
		}
		vs.Http = append(vs.Http, &istio.HTTPRoute{Route: route})
		out[m] = vs
	}
	return out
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
	if in.Stable != nil && in.Candidate != nil {
		route = in.split(in.Stable.Entry, in.Candidate.Entry)
	}
	return &istio.VirtualService{
		Hosts:    slices.Clone(in.Hosts),
		Gateways: slices.Clone(in.Gateways),
		Http:     []*istio.HTTPRoute{{Route: route}},
	}
}

func (in Input) split(stableEntry, candidateEntry string) []*istio.HTTPRouteDestination {
	switch in.Weight {
	case 0:
		return []*istio.HTTPRouteDestination{in.stable(stableEntry)}
	case 100:
		return []*istio.HTTPRouteDestination{in.Candidate.to(candidateEntry)}
	}
	old, next := in.stable(stableEntry), in.Candidate.to(candidateEntry)
	old.Weight, next.Weight = 100-in.Weight, in.Weight
	return []*istio.HTTPRouteDestination{old, next}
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
