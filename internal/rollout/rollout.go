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

	releasev1alpha1 "github.com/Realgagenichols/matchstep/api/v1alpha1"
)

// Reasons, one per distinct outcome.
const (
	ReasonNewRevision      = "NewRevision"
	ReasonReady            = "CandidateReady"
	ReasonStep             = "WeightChanged"
	ReasonSuperseded       = "Superseded"
	ReasonReverted         = "Reverted"
	ReasonPromoted         = "Promoted"
	ReasonComplete         = "Complete"
	ReasonDeadlineExceeded = "ReadyDeadlineExceeded"
	ReasonUnhealthy        = "CandidateUnhealthy"
)

// podsPoll is how often to check whether a removed revision's pods are gone; nothing wakes us for that.
const podsPoll = time.Second

// State is the persisted part of a rollout. At most two of Stable, Candidate and Retiring are set.
type State struct {
	Phase     releasev1alpha1.Phase
	Since     time.Time
	Stable    string
	Candidate string
	// Retiring gets no new traffic and is on its way out.
	Retiring string
	// Release counts the times a candidate was started, so a retry differs from the first try.
	Release int64
	// Weight is the percentage of entry traffic on Candidate. It is zero outside Shifting.
	Weight         int32
	UnhealthySince time.Time
	Failed         string
	// FailedAttempt is the Observed.Attempt that failed.
	FailedAttempt string
	Reason        string
	Message       string
}

// Step is an entry weight and how long to hold it.
type Step struct {
	Weight int32
	Pause  time.Duration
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
	// CandidateShrunk is true when a member of State.Candidate has fewer pods than when it was last ready.
	// Not ready without having shrunk means it was scaled up and the new pods are still starting.
	CandidateShrunk bool
	// RoutesCurrent is true when everything that steers traffic in the cluster is what State calls for.
	RoutesCurrent bool
	// RetiringGone is true when no pod of State.Retiring is left, other than ones lost with their node.
	RetiringGone bool

	Steps              []Step
	ReadyDeadline      time.Duration
	DrainPeriod        time.Duration
	PropagationDelay   time.Duration
	UnhealthyTolerance time.Duration
}

// Next returns the state to move to and how long to wait before asking again.
// A zero wait means only a cluster change can move the rollout on.
func Next(s State, o Observed, now time.Time) (State, time.Duration) {
	switch s.Phase {
	case releasev1alpha1.PhasePreparing:
		return preparing(s, o, now)
	case releasev1alpha1.PhaseShifting:
		return shifting(s, o, now)
	case releasev1alpha1.PhaseDraining, releasev1alpha1.PhaseRollingBack:
		// A newer spec waits for this, so a third revision never starts early.
		if s, left := s.hold(o, now, max(o.DrainPeriod, o.PropagationDelay)); left > 0 {
			return s, left
		}
		s.Phase, s.Since = releasev1alpha1.PhaseRemoving, now
		return s, podsPoll
	case releasev1alpha1.PhaseRemoving:
		return removing(s, o, now)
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
		return s.prepare(o, now)
	}
}

func preparing(s State, o Observed, now time.Time) (State, time.Duration) {
	if o.Desired != s.Candidate {
		return s.abandon(o, now, releasev1alpha1.PhaseRemoving)
	}
	if o.CandidateReady && o.RoutesCurrent {
		if s.Stable == "" {
			s.Stable, s.Candidate = s.Candidate, ""
			return s.to(releasev1alpha1.PhaseStable, now, ReasonComplete, "first revision is ready"), 0
		}
		return s.to(releasev1alpha1.PhaseShifting, now, ReasonReady,
			fmt.Sprintf("every member of revision %s is ready", s.Candidate)), o.PropagationDelay
	}
	if left := s.Since.Add(o.ReadyDeadline).Sub(now); left > 0 {
		return s, left
	}
	return s.fail(o, now, releasev1alpha1.PhaseRemoving, ReasonDeadlineExceeded,
		fmt.Sprintf("revision %s was not ready within %s", s.Candidate, o.ReadyDeadline))
}

func shifting(s State, o Observed, now time.Time) (State, time.Duration) {
	if o.Desired != s.Candidate {
		return s.abandon(o, now, releasev1alpha1.PhaseRollingBack)
	}
	s = s.restartHold(o, now) // before anything returns, so a hold never counts time under the wrong rules
	switch {
	case o.CandidateReady:
		s.UnhealthySince = time.Time{}
		if s.Message == s.scalingMessage() {
			s.Message = s.weightMessage()
		}
	case !o.CandidateShrunk:
		// Scaled up: the pods that passed before still serve, so hold here rather than roll back.
		s.UnhealthySince, s.Message = time.Time{}, s.scalingMessage()
		return s, 0
	default:
		if s.UnhealthySince.IsZero() {
			s.UnhealthySince = now
		}
		if left := s.UnhealthySince.Add(o.UnhealthyTolerance).Sub(now); left > 0 {
			return s, left
		}
		return s.fail(o, now, releasev1alpha1.PhaseRollingBack, ReasonUnhealthy,
			fmt.Sprintf("revision %s was short of pods for %s at weight %d", s.Candidate, o.UnhealthyTolerance, s.Weight))
	}

	pause := o.PropagationDelay // at weight zero, let the rules reach every proxy first
	if s.Weight > 0 {
		pause = 0
		for _, step := range o.Steps {
			if step.Weight == s.Weight {
				pause = step.Pause
			}
		}
	}
	s, left := s.hold(o, now, pause)
	if left > 0 {
		return s, left
	}
	for _, step := range o.Steps {
		if step.Weight > s.Weight {
			s.Weight = step.Weight
			return s.to(releasev1alpha1.PhaseShifting, now, ReasonStep, s.weightMessage()), max(step.Pause, podsPoll)
		}
	}
	s.Stable, s.Retiring, s.Candidate, s.Weight = s.Candidate, s.Stable, "", 0
	return s.to(releasev1alpha1.PhaseDraining, now, ReasonPromoted,
		fmt.Sprintf("revision %s is stable; revision %s is finishing its requests", s.Stable, s.Retiring)), o.DrainPeriod
}

func (s State) weightMessage() string {
	return fmt.Sprintf("sending %d%% of entry traffic to revision %s", s.Weight, s.Candidate)
}

func (s State) scalingMessage() string {
	return fmt.Sprintf("holding at %d%% until the added pods of revision %s are available", s.Weight, s.Candidate)
}

func removing(s State, o Observed, now time.Time) (State, time.Duration) {
	if !o.RetiringGone {
		return s, podsPoll
	}
	s.Retiring = ""
	switch {
	case s.Failed != "":
		s.Phase, s.Since = releasev1alpha1.PhaseFailed, now // keep the reason it failed
		return s, 0
	case s.Stable != "":
		return s.to(releasev1alpha1.PhaseStable, now, ReasonComplete,
			fmt.Sprintf("revision %s is the only one running", s.Stable)), 0
	default: // the first install was replaced before it finished
		return s.prepare(o, now)
	}
}

// hold returns how much of d is left in this state. Time counts only while the routing rules are in
// place, because the point of every hold is that proxies have been following those rules throughout.
func (s State) hold(o Observed, now time.Time, d time.Duration) (State, time.Duration) {
	if !o.RoutesCurrent {
		return s.restartHold(o, now), max(d, time.Second)
	}
	return s, s.Since.Add(d).Sub(now)
}

func (s State) restartHold(o Observed, now time.Time) State {
	if !o.RoutesCurrent && now.Sub(s.Since) >= time.Second { // not on every pass: each change is a write that wakes us
		s.Since = now
	}
	return s
}

func (s State) prepare(o Observed, now time.Time) (State, time.Duration) {
	s.Candidate, s.Failed, s.FailedAttempt = o.Desired, "", ""
	s.Release++
	return s.to(releasev1alpha1.PhasePreparing, now, ReasonNewRevision,
		"waiting for every member of revision "+o.Desired), o.ReadyDeadline
}

// abandon retires a candidate that is no longer wanted.
func (s State) abandon(o Observed, now time.Time, next releasev1alpha1.Phase) (State, time.Duration) {
	reason, message := ReasonSuperseded, fmt.Sprintf("the spec now wants revision %s instead of %s", o.Desired, s.Candidate)
	if o.Desired == s.Stable {
		reason, message = ReasonReverted, "spec matches the stable revision again"
	}
	return s.retireCandidate(now, next, reason, message), podsPoll
}

func (s State) fail(o Observed, now time.Time, next releasev1alpha1.Phase, reason, message string) (State, time.Duration) {
	s.Failed, s.FailedAttempt = s.Candidate, o.Attempt
	if o.Blocked != "" {
		message += " (" + o.Blocked + ")"
	}
	return s.retireCandidate(now, next, reason, message+"; change a pod template or rollout setting to try again"), podsPoll
}

func (s State) retireCandidate(now time.Time, next releasev1alpha1.Phase, reason, message string) State {
	s.Retiring, s.Candidate, s.Weight, s.UnhealthySince = s.Candidate, "", 0, time.Time{}
	return s.to(next, now, reason, message)
}

func (s State) to(p releasev1alpha1.Phase, now time.Time, reason, message string) State {
	s.Phase, s.Since, s.Reason, s.Message = p, now, reason, message
	return s
}
