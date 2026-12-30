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

package rollout

import (
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	releasev1alpha1 "github.com/Realgagenichols/matchstep/api/v1alpha1"
)

const (
	preparingP  = releasev1alpha1.PhasePreparing
	shiftingP   = releasev1alpha1.PhaseShifting
	draining    = releasev1alpha1.PhaseDraining
	rollingBack = releasev1alpha1.PhaseRollingBack
	removingP   = releasev1alpha1.PhaseRemoving
	stable      = releasev1alpha1.PhaseStable
	failed      = releasev1alpha1.PhaseFailed

	deadline    = 5 * time.Minute
	drain       = 30 * time.Second
	propagation = 5 * time.Second
	tolerance   = 10 * time.Second
	pause       = time.Minute
)

var start = time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)

func observed(desired string) Observed {
	return Observed{Desired: desired, Attempt: "now", CandidateShrunk: true, RoutesCurrent: true,
		Steps:         []Step{{10, pause}, {50, 2 * pause}, {100, 3 * pause}},
		ReadyDeadline: deadline, DrainPeriod: drain, PropagationDelay: propagation, UnhealthyTolerance: tolerance}
}

func TestNext(t *testing.T) {
	ready := func(o *Observed) { o.CandidateReady = true }
	stale := func(o *Observed) { o.RoutesCurrent = false }
	gone := func(o *Observed) { o.RetiringGone = true }
	blocked := func(o *Observed) { o.Blocked = "the cause" }
	scaled := func(o *Observed) { o.CandidateShrunk = false }
	noDrain := func(o *Observed) { o.DrainPeriod = 0 }

	shift := func(weight int32) State {
		return State{Phase: shiftingP, Stable: "A", Candidate: "B", Weight: weight}
	}
	sick := func(weight int32, ago time.Duration) State {
		s := shift(weight)
		s.UnhealthySince = start.Add(-ago)
		return s
	}
	prep := State{Phase: preparingP, Stable: "A", Candidate: "B"}
	drains := State{Phase: draining, Stable: "B", Retiring: "A"}
	backs := State{Phase: rollingBack, Stable: "A", Retiring: "B", Failed: "B", FailedAttempt: "now", Reason: ReasonUnhealthy, Message: "m"}

	tests := []struct {
		name    string
		in      State
		desired string
		with    []func(*Observed)
		after   time.Duration
		want    State // Since and Message are checked separately
		wait    time.Duration
	}{
		// Preparing
		{"first install starts", State{}, "A", nil, 0,
			State{Phase: preparingP, Candidate: "A", Reason: ReasonNewRevision}, deadline},
		{"first install skips shifting", State{Phase: preparingP, Candidate: "A"}, "A", []func(*Observed){ready}, 0,
			State{Phase: stable, Stable: "A", Reason: ReasonComplete}, 0},
		{"first install needs its rules too", State{Phase: preparingP, Candidate: "A"}, "A", []func(*Observed){ready, stale}, time.Minute,
			State{Phase: preparingP, Candidate: "A"}, 4 * time.Minute},
		{"not ready keeps waiting", prep, "B", nil, deadline - 1, prep, 1},
		{"ready without rules keeps waiting", prep, "B", []func(*Observed){ready, stale}, time.Minute, prep, 4 * time.Minute},
		{"ready starts shifting at zero", prep, "B", []func(*Observed){ready}, 0,
			State{Phase: shiftingP, Stable: "A", Candidate: "B", Reason: ReasonReady}, propagation},
		{"ready beats a passed deadline", prep, "B", []func(*Observed){ready}, time.Hour,
			State{Phase: shiftingP, Stable: "A", Candidate: "B", Reason: ReasonReady}, propagation},
		{"deadline", prep, "B", []func(*Observed){blocked}, deadline,
			State{Phase: removingP, Stable: "A", Retiring: "B", Failed: "B", FailedAttempt: "now", Reason: ReasonDeadlineExceeded}, podsPoll},
		{"superseded while preparing", prep, "C", []func(*Observed){ready}, 0,
			State{Phase: removingP, Stable: "A", Retiring: "B", Reason: ReasonSuperseded}, podsPoll},
		{"reverted while preparing", prep, "A", []func(*Observed){ready}, 0,
			State{Phase: removingP, Stable: "A", Retiring: "B", Reason: ReasonReverted}, podsPoll},

		// Shifting
		{"zero holds for propagation", shift(0), "B", []func(*Observed){ready}, propagation - 1, shift(0), 1},
		{"first step", shift(0), "B", []func(*Observed){ready}, propagation,
			State{Phase: shiftingP, Stable: "A", Candidate: "B", Weight: 10, Reason: ReasonStep}, pause},
		{"first step holds", shift(10), "B", []func(*Observed){ready}, pause - 1, shift(10), 1},
		{"second step", shift(10), "B", []func(*Observed){ready}, pause,
			State{Phase: shiftingP, Stable: "A", Candidate: "B", Weight: 50, Reason: ReasonStep}, 2 * pause},
		{"second step holds for its own pause", shift(50), "B", []func(*Observed){ready}, 2*pause - 1, shift(50), 1},
		{"last step", shift(50), "B", []func(*Observed){ready}, 2 * pause,
			State{Phase: shiftingP, Stable: "A", Candidate: "B", Weight: 100, Reason: ReasonStep}, 3 * pause},
		{"last step holds", shift(100), "B", []func(*Observed){ready}, 3*pause - 1, shift(100), 1},
		{"promotion", shift(100), "B", []func(*Observed){ready}, 3 * pause,
			State{Phase: draining, Stable: "B", Retiring: "A", Reason: ReasonPromoted}, drain},
		{"a weight no longer in the steps moves on", shift(20), "B", []func(*Observed){ready}, 0,
			State{Phase: shiftingP, Stable: "A", Candidate: "B", Weight: 50, Reason: ReasonStep}, 2 * pause},
		{"losing pods starts a timer", shift(50), "B", nil, 2 * pause,
			State{Phase: shiftingP, Stable: "A", Candidate: "B", Weight: 50, UnhealthySince: start.Add(2 * pause)}, tolerance},
		{"within tolerance", sick(50, tolerance-1), "B", nil, 0, sick(50, tolerance-1), 1},
		{"recovery stops the timer", sick(50, tolerance), "B", []func(*Observed){ready}, 0, shift(50), 2 * pause},
		{"past tolerance", sick(50, tolerance), "B", []func(*Observed){blocked}, 0,
			State{Phase: rollingBack, Stable: "A", Retiring: "B", Failed: "B", FailedAttempt: "now", Reason: ReasonUnhealthy}, podsPoll},
		{"scaling up holds the step without failing", shift(50), "B", []func(*Observed){scaled}, time.Hour, shift(50), 0},
		{"scaling up stops the unhealthy timer", sick(50, tolerance), "B", []func(*Observed){scaled}, 0, shift(50), 0},
		{"superseded mid-shift", shift(50), "C", []func(*Observed){ready}, 0,
			State{Phase: rollingBack, Stable: "A", Retiring: "B", Reason: ReasonSuperseded}, podsPoll},
		{"reverted mid-shift", shift(50), "A", []func(*Observed){ready}, 0,
			State{Phase: rollingBack, Stable: "A", Retiring: "B", Reason: ReasonReverted}, podsPoll},

		// Winding down
		{"still draining", drains, "B", nil, drain - 1, drains, 1},
		{"a new spec waits for the drain", drains, "C", nil, drain - 1, drains, 1},
		{"zero drain still waits for propagation", drains, "B", []func(*Observed){noDrain}, propagation - 1, drains, 1},
		{"drained", drains, "B", nil, drain, State{Phase: removingP, Stable: "B", Retiring: "A"}, podsPoll},
		{"still rolling back", backs, "B", nil, drain - 1, backs, 1},
		{"rolled back", backs, "B", nil, drain,
			State{Phase: removingP, Stable: "A", Retiring: "B", Failed: "B", FailedAttempt: "now", Reason: ReasonUnhealthy}, podsPoll},
		{"pods still there", State{Phase: removingP, Stable: "B", Retiring: "A"}, "B", nil, time.Hour,
			State{Phase: removingP, Stable: "B", Retiring: "A"}, podsPoll},
		{"removed after promotion", State{Phase: removingP, Stable: "B", Retiring: "A"}, "B", []func(*Observed){gone}, 0,
			State{Phase: stable, Stable: "B", Reason: ReasonComplete}, 0},
		{"removed after failure", State{Phase: removingP, Stable: "A", Retiring: "B", Failed: "B", FailedAttempt: "x", Reason: ReasonUnhealthy}, "B",
			[]func(*Observed){gone}, 0, State{Phase: failed, Stable: "A", Failed: "B", FailedAttempt: "x", Reason: ReasonUnhealthy}, 0},
		{"removed superseded first install", State{Phase: removingP, Retiring: "A"}, "B", []func(*Observed){gone}, 0,
			State{Phase: preparingP, Candidate: "B", Reason: ReasonNewRevision}, deadline},

		// At rest
		{"stable is idle", State{Phase: stable, Stable: "A"}, "A", nil, time.Hour, State{Phase: stable, Stable: "A"}, 0},
		{"stable sees a new revision", State{Phase: stable, Stable: "A"}, "B", nil, 0,
			State{Phase: preparingP, Stable: "A", Candidate: "B", Reason: ReasonNewRevision}, deadline},
		{"failed revision is not retried", State{Phase: failed, Stable: "A", Failed: "B", FailedAttempt: "now"}, "B", nil, time.Hour,
			State{Phase: failed, Stable: "A", Failed: "B", FailedAttempt: "now"}, 0},
		{"failed revision is retried with new settings", State{Phase: failed, Stable: "A", Failed: "B", FailedAttempt: "before"}, "B", nil, 0,
			State{Phase: preparingP, Stable: "A", Candidate: "B", Reason: ReasonNewRevision}, deadline},
		{"failed then fixed", State{Phase: failed, Stable: "A", Failed: "B", FailedAttempt: "now"}, "C", nil, 0,
			State{Phase: preparingP, Stable: "A", Candidate: "C", Reason: ReasonNewRevision}, deadline},
		{"failed then reverted", State{Phase: failed, Stable: "A", Failed: "B", FailedAttempt: "now"}, "A", nil, 0,
			State{Phase: stable, Stable: "A", Reason: ReasonReverted}, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.in.Since = start
			now := start.Add(tt.after)
			o := observed(tt.desired)
			for _, f := range tt.with {
				f(&o)
			}
			got, wait := Next(tt.in, o, now)
			if wait != tt.wait {
				t.Errorf("wait = %s, want %s", wait, tt.wait)
			}
			moved := got.Phase != tt.in.Phase || got.Weight != tt.in.Weight
			if wantSince := map[bool]time.Time{true: now, false: start}[moved]; !got.Since.Equal(wantSince) {
				t.Errorf("since = %s, want %s", got.Since, wantSince)
			}
			if moved && got.Message == "" && got.Phase != removingP && got.Phase != failed {
				t.Error("a phase change must explain itself")
			}
			if got.Failed != "" && tt.in.Failed == "" && !strings.Contains(got.Message, o.Blocked) {
				t.Errorf("message %q hides the cause", got.Message)
			}
			tt.want.Since, tt.want.Message, tt.want.Release = got.Since, got.Message, got.Release // checked separately
			if got != tt.want {
				t.Errorf("got  %+v\nwant %+v", got, tt.want)
			}
		})
	}
}

// Time spent with the wrong routing rules in place does not count towards any hold.
func TestHoldsRestartWhileRoutesAreStale(t *testing.T) {
	for _, s := range []State{
		{Phase: shiftingP, Stable: "A", Candidate: "B", Weight: 0},
		{Phase: shiftingP, Stable: "A", Candidate: "B", Weight: 10},
		{Phase: draining, Stable: "B", Retiring: "A"},
		{Phase: rollingBack, Stable: "A", Retiring: "B"},
	} {
		s.Since = start
		o := observed("B")
		o.CandidateReady, o.RoutesCurrent = true, false
		later := start.Add(time.Hour)
		got, wait := Next(s, o, later)
		if got.Phase != s.Phase || got.Weight != s.Weight || !got.Since.Equal(later) || wait <= 0 {
			t.Errorf("%s at %d: got %+v, wait %s", s.Phase, s.Weight, got, wait)
		}
		o.RoutesCurrent = true
		if again, _ := Next(got, o, later.Add(time.Second)); again.Phase != s.Phase || again.Weight != s.Weight {
			t.Errorf("%s at %d moved on a second after its rules appeared", s.Phase, s.Weight)
		}
	}
}

// The same goes when the candidate is also short of pods and both recover together.
func TestHoldRestartsEvenWhileUnhealthy(t *testing.T) {
	s := State{Phase: shiftingP, Stable: "A", Candidate: "B", Weight: 10, Since: start}
	o := observed("B")
	o.UnhealthyTolerance, o.RoutesCurrent = time.Hour, false
	later := start.Add(pause)
	s, _ = Next(s, o, later)
	o.CandidateReady, o.RoutesCurrent = true, true
	if got, _ := Next(s, o, later.Add(time.Second)); got.Weight != 10 {
		t.Errorf("weight = %d a second after the rules appeared, want 10", got.Weight)
	}
}

// R11: status says why a step is held, and stops saying so.
func TestScaleUpHoldIsExplained(t *testing.T) {
	s := State{Phase: shiftingP, Stable: "A", Candidate: "B", Weight: 50, Since: start, Message: "sending 50% of entry traffic to revision B"}
	o := observed("B")
	o.CandidateShrunk = false
	held, _ := Next(s, o, start)
	if !strings.Contains(held.Message, "holding at 50%") {
		t.Errorf("message = %q", held.Message)
	}
	o.CandidateReady = true
	if got, _ := Next(held, o, start); got.Message != s.Message {
		t.Errorf("message after the hold = %q", got.Message)
	}
}

// Whatever happens in whatever order, the promises in SPEC.md hold on every transition.
func TestPromisesHoldUnderRandomEvents(t *testing.T) {
	reached := map[string]int{}
	for seed := range uint64(300) {
		rng := rand.New(rand.NewPCG(seed, 0))
		pick := func(p float64) bool { return rng.Float64() < p }
		s, now := State{}, start
		o := observed("A")
		var trail []string
		var lastStale time.Time
		broken := false // for a while, not just for one look
		for range 400 {
			if pick(0.03) {
				o.Desired = string(rune('A' + rng.IntN(4)))
			}
			if pick(0.05) {
				broken = !broken
			}
			o.CandidateReady, o.CandidateShrunk = !broken && pick(0.9), pick(0.7)
			o.RoutesCurrent, o.RetiringGone = pick(0.9), pick(0.5)
			now = now.Add(time.Duration(rng.Int64N(int64(90 * time.Second))))
			if !o.RoutesCurrent {
				lastStale = now
			}
			before := s
			s, _ = Next(before, o, now)
			trail = append(trail, string(s.Phase))
			fail := func(why string) {
				t.Fatalf("seed %d: %s\nbefore %+v\nafter  %+v\nsaw    %+v\n%v", seed, why, before, s, o, trail)
			}

			live := slices.DeleteFunc([]string{s.Stable, s.Candidate, s.Retiring}, func(r string) bool { return r == "" })
			if len(live) > 2 || (len(live) == 2 && live[0] == live[1]) {
				fail("more than two revisions, or one in two roles")
			}
			if s.Weight != 0 && (s.Phase != shiftingP || s.Candidate == "") {
				fail("weight without a candidate being shifted to")
			}
			if s.Weight > before.Weight && (!o.CandidateReady || !o.RoutesCurrent || before.Phase != shiftingP) {
				fail("weight raised for a candidate that was not ready or not routed")
			}
			if s.Weight > before.Weight && before.Weight == 0 && now.Sub(lastStale) < propagation-time.Second {
				fail("traffic sent before the rules had time to spread")
			}
			if s.Stable != before.Stable && before.Stable != "" && before.Weight != 100 {
				fail("promoted before 100%")
			}
			if s.Phase == removingP && before.Phase != removingP && before.Phase != preparingP {
				if (before.Phase != draining && before.Phase != rollingBack) || !o.RoutesCurrent || now.Sub(before.Since) < drain {
					fail("a revision that had traffic was removed without a full drain")
				}
			}
			if before.Retiring != "" && s.Retiring == "" && !o.RetiringGone {
				fail("forgot a revision whose pods still run")
			}
			started := s.Phase == preparingP && (before.Phase != preparingP || s.Candidate != before.Candidate)
			if got := s.Release - before.Release; (got == 1) != started || got < 0 || got > 1 {
				fail("the release number must go up by one for every start, and only then")
			}
			if s.Candidate != "" && s.Candidate == before.Failed && o.Attempt == before.FailedAttempt && before.Phase == failed {
				fail("retried a failed attempt")
			}
			reached[string(s.Phase)+"/"+s.Reason]++
		}
	}
	// The run proves nothing about outcomes it never produced.
	for _, want := range []string{"Preparing/NewRevision", "Shifting/WeightChanged", "Draining/Promoted", "Stable/Complete", "Stable/Reverted",
		"RollingBack/CandidateUnhealthy", "RollingBack/Superseded", "RollingBack/Reverted", "Failed/ReadyDeadlineExceeded", "Failed/CandidateUnhealthy"} {
		if reached[want] < 10 {
			t.Errorf("only reached %s %d times", want, reached[want])
		}
	}
}
