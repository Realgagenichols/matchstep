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

package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// Member is one service in the group.
// +kubebuilder:validation:XValidation:rule="self.port == oldSelf.port",message="port cannot be changed; add a member with a new name instead",fieldPath=".port"
type Member struct {
	// Name is also the name of the Service other members call.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=40
	// +kubebuilder:validation:Pattern=`^[a-z]([-a-z0-9]*[a-z0-9])?$`
	Name string `json:"name"`

	// Port is the port the Service exposes and the pods listen on. It cannot change: old and new pods
	// share one Service, so changing it would cut off whichever revision still uses the other port.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	Port int32 `json:"port"`

	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=1
	// +optional
	Replicas *int32 `json:"replicas,omitempty"`

	// Template describes the member's pods. Changing it starts a new release of the whole group.
	Template corev1.PodTemplateSpec `json:"template"`
}

// Step is one stage of the traffic shift.
type Step struct {
	// Weight is the percentage of entry traffic sent to the candidate.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=100
	Weight int32 `json:"weight"`

	// Pause is how long to hold this weight before the next step.
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('0s')",message="must be a duration such as 30s or 5m"
	// +optional
	Pause *metav1.Duration `json:"pause,omitempty"`
}

// RolloutSettings controls how a new revision replaces the old one.
type RolloutSettings struct {
	// Steps are the entry weights to move through, in order.
	// +kubebuilder:default={{weight:10,pause:"30s"},{weight:50,pause:"30s"},{weight:100}}
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=20
	// +kubebuilder:validation:XValidation:rule="self.map(s, s.weight).isSorted() && self.all(a, self.exists_one(b, b.weight == a.weight))",message="step weights must be strictly increasing"
	// +kubebuilder:validation:XValidation:rule="self[size(self) - 1].weight == 100",message="the last step must have weight 100"
	// +listType=atomic
	// +optional
	Steps []Step `json:"steps,omitempty"`

	// ReadyDeadline is how long a candidate has to become fully available.
	// +kubebuilder:default="5m"
	// +kubebuilder:validation:XValidation:rule="duration(self) > duration('0s')",message="must be a positive duration such as 30s or 5m"
	// +optional
	ReadyDeadline *metav1.Duration `json:"readyDeadline,omitempty"`

	// DrainPeriod is how long the old revision is kept after it stops being used.
	// +kubebuilder:default="30s"
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('0s')",message="must be a duration such as 30s or 5m"
	// +optional
	DrainPeriod *metav1.Duration `json:"drainPeriod,omitempty"`

	// PropagationDelay is how long to let new routing rules reach every proxy before relying on them.
	// +kubebuilder:default="5s"
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('0s')",message="must be a duration such as 30s or 5m"
	// +optional
	PropagationDelay *metav1.Duration `json:"propagationDelay,omitempty"`

	// UnhealthyTolerance is how long a candidate that is serving traffic may be short of pods before
	// the group rolls back.
	// +kubebuilder:default="10s"
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('0s')",message="must be a duration such as 30s or 5m"
	// +optional
	UnhealthyTolerance *metav1.Duration `json:"unhealthyTolerance,omitempty"`
}

// Ingress sends traffic from Istio gateways to the entry member.
type Ingress struct {
	// Gateways are Istio Gateway resources, as name or namespace/name.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=16
	// +listType=set
	Gateways []string `json:"gateways"`
	// Hosts are the host names customers use.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=16
	// +listType=set
	Hosts []string `json:"hosts"`
}

// ReleaseGroupSpec declares services that are released together.
// +kubebuilder:validation:XValidation:rule="self.members.exists(m, m.name == self.entry)",message="entry must name one of the members",fieldPath=".entry"
type ReleaseGroupSpec struct {
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=16
	// +listType=map
	// +listMapKey=name
	Members []Member `json:"members"`

	// Entry is the member where traffic enters the group. Changing it starts a new release.
	// +kubebuilder:validation:MaxLength=40
	Entry string `json:"entry"`

	// Ingress is needed only when customers arrive through an Istio gateway.
	// +optional
	Ingress *Ingress `json:"ingress,omitempty"`

	// +kubebuilder:default={}
	// +optional
	Rollout RolloutSettings `json:"rollout,omitempty"`
}

// Phase is where the group is in its release.
// +kubebuilder:validation:Enum=Preparing;Shifting;Draining;RollingBack;Removing;Stable;Failed
type Phase string

const (
	// PhasePreparing means the candidate is starting and gets no traffic.
	PhasePreparing Phase = "Preparing"
	// PhaseShifting means entry traffic is moving to the candidate step by step.
	PhaseShifting Phase = "Shifting"
	// PhaseDraining means the new revision is stable and the old one is finishing its requests.
	PhaseDraining Phase = "Draining"
	// PhaseRollingBack means all entry traffic is back on stable and the candidate is finishing its requests.
	PhaseRollingBack Phase = "RollingBack"
	// PhaseRemoving means the retiring revision's pods are shutting down.
	PhaseRemoving Phase = "Removing"
	// PhaseStable means exactly one revision exists and it is the wanted one.
	PhaseStable Phase = "Stable"
	// PhaseFailed means the wanted revision failed and is not retried until a pod template or rollout setting changes.
	PhaseFailed Phase = "Failed"
)

// MemberStatus is the readiness of one member in one revision.
type MemberStatus struct {
	Name      string `json:"name"`
	Revision  string `json:"revision"`
	Desired   int32  `json:"desired"`
	Available int32  `json:"available"`
}

// ReleaseGroupStatus is everything needed to resume a release after a controller restart.
type ReleaseGroupStatus struct {
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// Revision is the one computed from the current spec.
	// +optional
	Revision string `json:"revision,omitempty"`
	// +optional
	Phase Phase `json:"phase,omitempty"`
	// +optional
	PhaseStartedAt *metav1.MicroTime `json:"phaseStartedAt,omitempty"`
	// +optional
	StableRevision string `json:"stableRevision,omitempty"`
	// +optional
	CandidateRevision string `json:"candidateRevision,omitempty"`
	// RetiringRevision gets no new traffic and is about to be removed.
	// +optional
	RetiringRevision string `json:"retiringRevision,omitempty"`
	// UnhealthySince is when a candidate that is serving traffic became short of pods.
	// +optional
	UnhealthySince *metav1.MicroTime `json:"unhealthySince,omitempty"`
	// HealthyReplicas is how many pods of each member the candidate had when it was last fully available.
	// +optional
	HealthyReplicas map[string]int32 `json:"healthyReplicas,omitempty"`
	// +optional
	FailedRevision string `json:"failedRevision,omitempty"`
	// FailedAttempt identifies the templates and rollout settings that failed.
	// +optional
	FailedAttempt string `json:"failedAttempt,omitempty"`
	// Release counts the releases started, including retries. Customers' cookies carry it.
	// +optional
	Release int64 `json:"release,omitempty"`
	// PastWeights are the weights this release held before the current one.
	// +optional
	// +listType=atomic
	PastWeights []int32 `json:"pastWeights,omitempty"`
	// Weight is the percentage of entry traffic assigned to the candidate.
	// +optional
	Weight int32 `json:"weight"`
	// Reason is a short code for why the group is in this state.
	// +optional
	Reason string `json:"reason,omitempty"`
	// +optional
	Message string `json:"message,omitempty"`
	// Blocked explains what is stopping the controller from creating the group's objects, if anything.
	// +optional
	Blocked string `json:"blocked,omitempty"`
	// +listType=atomic
	// +optional
	Members []MemberStatus `json:"members,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=rg
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Stable",type=string,JSONPath=`.status.stableRevision`
// +kubebuilder:printcolumn:name="Candidate",type=string,JSONPath=`.status.candidateRevision`
// +kubebuilder:printcolumn:name="Weight",type=integer,JSONPath=`.status.weight`
// +kubebuilder:printcolumn:name="Reason",type=string,JSONPath=`.status.reason`
// +kubebuilder:printcolumn:name="Blocked",type=string,JSONPath=`.status.blocked`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:validation:XValidation:rule="size(self.metadata.name) <= 40",message="metadata.name must be at most 40 characters"

// ReleaseGroup releases a set of dependent services as one unit.
type ReleaseGroup struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec ReleaseGroupSpec `json:"spec"`
	// +optional
	Status ReleaseGroupStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// ReleaseGroupList is a list of ReleaseGroups.
type ReleaseGroupList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []ReleaseGroup `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &ReleaseGroup{}, &ReleaseGroupList{})
		return nil
	})
}
