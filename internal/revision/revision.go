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

// Package revision names a version of a whole group.
package revision

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"

	corev1 "k8s.io/api/core/v1"

	releasev1alpha1 "github.com/Realgagenichols/matchstep/api/v1alpha1"
)

const length = 10

// Of returns the revision for a group. It depends only on the entry, member names and pod
// templates, so scaling or reordering is not a new release.
//
// The hash covers the JSON form of the Kubernetes types, so upgrading k8s.io/api can change it
// if a new field is always serialized. TestOfIsPinned catches that before users see a surprise release.
func Of(entry string, members []releasev1alpha1.Member) (string, error) {
	type versioned struct {
		Name     string                 `json:"name"`
		Template corev1.PodTemplateSpec `json:"template"`
	}
	in := make([]versioned, 0, len(members))
	for _, m := range members {
		in = append(in, versioned{Name: m.Name, Template: m.Template})
	}
	slices.SortFunc(in, func(a, b versioned) int { return cmp.Compare(a.Name, b.Name) })

	return hash([]any{entry, in})
}

// Attempt identifies one try at releasing a revision. A failed release is retried only when this
// changes. Scaling does not change it, so scaling a failed group never brings back a bad revision.
func Attempt(rev string, settings releasev1alpha1.RolloutSettings) (string, error) {
	return hash([]any{rev, settings})
}

func hash(v any) (string, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return "", fmt.Errorf("encoding for hash: %w", err)
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])[:length], nil
}
