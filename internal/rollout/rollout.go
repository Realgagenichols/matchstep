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

// Package rollout decides what a group should do next. It reads no clock and no cluster.
package rollout

import (
	"fmt"
	"time"

	releasev1alpha1 "github.com/Realgagenichols/podmap/api/v1alpha1"
)

// Reasons, one per distinct outcome.
const (
	ReasonNewRevision      = "NewRevision"
	ReasonSuperseded       = "Superseded"
	ReasonReverted         = "Reverted"
	ReasonPromoted         = "Promoted"
	ReasonComplete         = "Complete"
	ReasonDeadlineExceeded = "ReadyDeadlineExceeded"
)

// State is the persisted part of a rollout.
type State struct {
	Phase     releasev1alpha1.Phase
	Since     time.Time
	Stable    string
	Candidate string
	Failed    string
	// FailedAttempt is the Observed.Attempt that failed.
	FailedAttempt string
	Reason        string
	Message       string
}

// Observed is what the controller sees right now.
type Observed struct {
	// Desired is the revision computed from the spec.
	Desired string
	// Attempt changes when a failed revision may be tried again.
	Attempt string
	// Blocked says what the controller could not do on its last pass. It only explains a failure.
	Blocked string
	// CandidateReady is true when every member of State.Candidate is fully available and reachable.
	CandidateReady bool
	ReadyDeadline  time.Duration
	DrainPeriod    time.Duration
}

// Next returns the state to move to and how long to wait before asking again.
// A zero wait means only a cluster change can move the rollout on.
func Next(s State, o Observed, now time.Time) (State, time.Duration) {
	switch s.Phase {
	case releasev1alpha1.PhasePreparing:
		return preparing(s, o, now)
	case releasev1alpha1.PhaseDraining:
		// A newer spec waits for the drain, so a third revision never starts early.
		if left := s.Since.Add(o.DrainPeriod).Sub(now); left > 0 {
			return s, left
		}
		return s.to(releasev1alpha1.PhaseStable, now, ReasonComplete,
			fmt.Sprintf("revision %s is the only one running", s.Stable)), 0
	default: // new, Stable or Failed
		switch o.Desired {
		case s.Stable:
			if s.Phase == releasev1alpha1.PhaseFailed {
				s.Failed, s.FailedAttempt = "", ""
				return s.to(releasev1alpha1.PhaseStable, now, ReasonReverted, "spec matches the stable revision again"), 0
			}
			return s, 0
		case s.Failed:
			if o.Attempt == s.FailedAttempt {
				return s, 0
			}
		}
		return s.prepare(o, now, ReasonNewRevision), o.ReadyDeadline
	}
}

func preparing(s State, o Observed, now time.Time) (State, time.Duration) {
	if o.Desired != s.Candidate {
		if o.Desired == s.Stable {
			s.Candidate = ""
			return s.to(releasev1alpha1.PhaseStable, now, ReasonReverted, "spec matches the stable revision again"), 0
		}
		return s.prepare(o, now, ReasonSuperseded), o.ReadyDeadline
	}
	if o.CandidateReady {
		first := s.Stable == ""
		s.Stable, s.Candidate = s.Candidate, ""
		if first {
			return s.to(releasev1alpha1.PhaseStable, now, ReasonComplete, "first revision is ready"), 0
		}
		return s.to(releasev1alpha1.PhaseDraining, now, ReasonPromoted,
			fmt.Sprintf("revision %s is stable; keeping the old one briefly", s.Stable)), o.DrainPeriod
	}
	if left := s.Since.Add(o.ReadyDeadline).Sub(now); left > 0 {
		return s, left
	}
	s.Failed, s.FailedAttempt, s.Candidate = s.Candidate, o.Attempt, ""
	why := fmt.Sprintf("revision %s was not fully available within %s", s.Failed, o.ReadyDeadline)
	if o.Blocked != "" {
		why += " (" + o.Blocked + ")"
	}
	return s.to(releasev1alpha1.PhaseFailed, now, ReasonDeadlineExceeded,
		why+"; change a pod template or rollout setting to try again"), 0
}

func (s State) prepare(o Observed, now time.Time, reason string) State {
	s.Candidate, s.Failed, s.FailedAttempt = o.Desired, "", ""
	return s.to(releasev1alpha1.PhasePreparing, now, reason, "waiting for every member of revision "+o.Desired)
}

func (s State) to(p releasev1alpha1.Phase, now time.Time, reason, message string) State {
	s.Phase, s.Since, s.Reason, s.Message = p, now, reason, message
	return s
}
