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
	"strings"
	"testing"
	"time"

	releasev1alpha1 "github.com/Realgagenichols/podmap/api/v1alpha1"
)

const (
	preparingP = releasev1alpha1.PhasePreparing
	draining   = releasev1alpha1.PhaseDraining
	stable     = releasev1alpha1.PhaseStable
	failed     = releasev1alpha1.PhaseFailed
)

var start = time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)

func TestNext(t *testing.T) {
	const deadline, drain = 5 * time.Minute, 30 * time.Second
	tests := []struct {
		name    string
		blocked string
		in      State
		desired string
		ready   bool
		after   time.Duration
		// expectations; reason "" means the state must be returned unchanged
		phase                     releasev1alpha1.Phase
		stable, candidate, failed string
		reason                    string
		wait                      time.Duration
	}{
		{name: "first install starts", desired: "A",
			phase: preparingP, candidate: "A", reason: ReasonNewRevision, wait: deadline},
		{name: "first install ready skips draining", in: State{Phase: preparingP, Candidate: "A"}, desired: "A", ready: true,
			phase: stable, stable: "A", reason: ReasonComplete},
		{name: "first install fails with nothing stable", in: State{Phase: preparingP, Candidate: "A"}, desired: "A", after: deadline,
			phase: failed, failed: "A", reason: ReasonDeadlineExceeded},
		{name: "not ready keeps waiting", in: State{Phase: preparingP, Stable: "A", Candidate: "B"}, desired: "B", after: time.Minute,
			phase: preparingP, stable: "A", candidate: "B", wait: 4 * time.Minute},
		{name: "just before deadline", in: State{Phase: preparingP, Stable: "A", Candidate: "B"}, desired: "B", after: deadline - 1,
			phase: preparingP, stable: "A", candidate: "B", wait: 1},
		{name: "exactly at deadline", in: State{Phase: preparingP, Stable: "A", Candidate: "B"}, desired: "B", after: deadline,
			phase: failed, stable: "A", failed: "B", reason: ReasonDeadlineExceeded},
		{name: "ready beats a passed deadline", in: State{Phase: preparingP, Stable: "A", Candidate: "B"}, desired: "B", ready: true, after: time.Hour,
			phase: draining, stable: "B", reason: ReasonPromoted, wait: drain},
		{name: "superseded even if old candidate is ready", in: State{Phase: preparingP, Stable: "A", Candidate: "B"}, desired: "C", ready: true,
			phase: preparingP, stable: "A", candidate: "C", reason: ReasonSuperseded, wait: deadline},
		{name: "reverted while preparing", in: State{Phase: preparingP, Stable: "A", Candidate: "B"}, desired: "A", ready: true,
			phase: stable, stable: "A", reason: ReasonReverted},
		{name: "still draining", in: State{Phase: draining, Stable: "B"}, desired: "B", after: drain - 1,
			phase: draining, stable: "B", wait: 1},
		{name: "new spec waits for drain", in: State{Phase: draining, Stable: "B"}, desired: "C", after: drain - 1,
			phase: draining, stable: "B", wait: 1},
		{name: "drained", in: State{Phase: draining, Stable: "B"}, desired: "B", after: drain,
			phase: stable, stable: "B", reason: ReasonComplete},
		{name: "stable is idle", in: State{Phase: stable, Stable: "A"}, desired: "A", after: time.Hour,
			phase: stable, stable: "A"},
		{name: "stable sees a new revision", in: State{Phase: stable, Stable: "A"}, desired: "B",
			phase: preparingP, stable: "A", candidate: "B", reason: ReasonNewRevision, wait: deadline},
		{name: "failed revision is not retried", in: State{Phase: failed, Stable: "A", Failed: "B", FailedAttempt: "now"}, desired: "B", after: time.Hour,
			phase: failed, stable: "A", failed: "B"},
		{name: "failed revision is retried with new settings", in: State{Phase: failed, Stable: "A", Failed: "B", FailedAttempt: "before"}, desired: "B",
			phase: preparingP, stable: "A", candidate: "B", reason: ReasonNewRevision, wait: deadline},
		{name: "blocked is never promoted", blocked: "why", in: State{Phase: preparingP, Stable: "A", Candidate: "B"}, desired: "B", ready: true, after: time.Minute,
			phase: preparingP, stable: "A", candidate: "B", wait: 4 * time.Minute},
		{name: "blocked past the deadline fails", blocked: "why", in: State{Phase: preparingP, Stable: "A", Candidate: "B"}, desired: "B", ready: true, after: deadline,
			phase: failed, stable: "A", failed: "B", reason: ReasonDeadlineExceeded},
		{name: "failed then fixed", in: State{Phase: failed, Stable: "A", Failed: "B"}, desired: "C",
			phase: preparingP, stable: "A", candidate: "C", reason: ReasonNewRevision, wait: deadline},
		{name: "failed then reverted", in: State{Phase: failed, Stable: "A", Failed: "B"}, desired: "A",
			phase: stable, stable: "A", reason: ReasonReverted},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.in.Since = start
			now := start.Add(tt.after)
			o := Observed{Desired: tt.desired, Attempt: "now", Blocked: tt.blocked, CandidateReady: tt.ready, ReadyDeadline: deadline, DrainPeriod: drain}
			got, wait := Next(tt.in, o, now)

			if wait != tt.wait {
				t.Errorf("wait = %s, want %s", wait, tt.wait)
			}
			if tt.reason == "" {
				if got != tt.in {
					t.Errorf("state changed: %+v", got)
				}
				return
			}
			want := State{Phase: tt.phase, Since: now, Stable: tt.stable, Candidate: tt.candidate,
				Failed: tt.failed, FailedAttempt: got.FailedAttempt, Reason: tt.reason, Message: got.Message}
			if got != want {
				t.Errorf("got  %+v\nwant %+v", got, want)
			}
			if (got.Failed != "") != (got.FailedAttempt == "now") {
				t.Errorf("failed %q but attempt %q", got.Failed, got.FailedAttempt)
			}
			if !strings.Contains(got.Message, tt.blocked) {
				t.Errorf("message %q hides the cause %q", got.Message, tt.blocked)
			}
			if got.Message == "" {
				t.Error("a phase change must explain itself")
			}
		})
	}
}
