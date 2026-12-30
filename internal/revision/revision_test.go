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

package revision

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	releasev1alpha1 "github.com/Realgagenichols/matchstep/api/v1alpha1"
)

func members() []releasev1alpha1.Member {
	m := func(name string) releasev1alpha1.Member {
		return releasev1alpha1.Member{Name: name, Port: 8080, Template: corev1.PodTemplateSpec{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"a": "1", "b": "2", "c": "3"}},
			Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: name + ":v1"}}},
		}}
	}
	return []releasev1alpha1.Member{m("web"), m("orders"), m("pricing")}
}

func of(t *testing.T, m []releasev1alpha1.Member) string {
	t.Helper()
	r, err := Of("web", m)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestOfChangesWithAnyMember(t *testing.T) {
	seen := map[string]string{of(t, members()): "original"}
	for i := range members() {
		m := members()
		m[i].Template.Spec.Containers[0].Image = "changed:v2"
		r := of(t, m)
		if prev, dup := seen[r]; dup {
			t.Errorf("changing %s gave the same revision as %s", m[i].Name, prev)
		}
		seen[r] = m[i].Name
	}
	if r := of(t, members()[:2]); seen[r] != "" {
		t.Error("removing a member did not change the revision")
	}
	if r, err := Of("orders", members()); err != nil || seen[r] != "" {
		t.Errorf("changing the entry did not change the revision: %s, %v", r, err)
	}
}

func TestOfIgnoresWhatIsNotARelease(t *testing.T) {
	want := of(t, members())

	scaled := members()
	n := int32(7)
	scaled[0].Replicas = &n

	reordered := members()
	reordered[0], reordered[2] = reordered[2], reordered[0]

	port := members()
	port[1].Port = 9090

	for name, m := range map[string][]releasev1alpha1.Member{"replicas": scaled, "order": reordered, "port": port} {
		if got := of(t, m); got != want {
			t.Errorf("%s changed the revision: %s != %s", name, got, want)
		}
	}
	for range 50 { // map iteration order is random
		if got := of(t, members()); got != want {
			t.Fatalf("revision is not deterministic: %s != %s", got, want)
		}
	}
}

// If this fails after a dependency upgrade, every existing group would be re-released on upgrade.
func TestOfIsPinned(t *testing.T) {
	const want = "7601960124"
	if got := of(t, members()); got != want {
		t.Errorf("got %s, want %s", got, want)
	}
}
