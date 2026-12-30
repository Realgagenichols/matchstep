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

package controller

import (
	"context"
	"fmt"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	releasev1alpha1 "github.com/Realgagenichols/podmap/api/v1alpha1"
	"github.com/Realgagenichols/podmap/internal/routing"
)

// istioProxy is the container Istio injects, as a sidecar or as a restartable init container.
const istioProxy = "istio-proxy"

// observation is what the cluster looks like, judged against the saved status.
type observation struct {
	deployments    []appsv1.Deployment
	candidateReady bool
	// candidateShrunk means a member has fewer pods than when the candidate was last ready.
	candidateShrunk bool
	routesCurrent   bool
	retiringGone    bool
	// problem explains why ready pods still cannot take traffic.
	problem string
}

func (r *ReleaseGroupReconciler) observe(
	ctx context.Context, group *releasev1alpha1.ReleaseGroup, desired string,
) (saw observation, err error) {
	status := group.Status
	if saw.deployments, err = ownedDeployments(ctx, r.Client, group); err != nil {
		return saw, err
	}
	if status.CandidateRevision != "" && status.CandidateRevision == desired {
		if saw.candidateReady, saw.problem, err = r.candidateReady(ctx, group, saw.deployments); err != nil {
			return saw, err
		}
		if !saw.candidateReady {
			// Pods that cannot be reached, or are up but cannot take traffic, are as bad as missing ones.
			reachable, err := r.servicesInPlace(ctx, group)
			if err != nil {
				return saw, err
			}
			saw.candidateShrunk = !reachable || shrunk(group, saw.deployments) || allAvailable(group, saw.deployments)
		}
	}
	if saw.routesCurrent, err = r.routesCurrent(ctx, group, desired, saw.deployments); err != nil {
		return saw, err
	}
	if status.Phase == releasev1alpha1.PhaseRemoving {
		if saw.retiringGone, err = r.retiringGone(ctx, group); err != nil {
			return saw, err
		}
	}
	return saw, nil
}

func (r *ReleaseGroupReconciler) candidateReady(
	ctx context.Context, group *releasev1alpha1.ReleaseGroup, cached []appsv1.Deployment,
) (ready bool, problem string, err error) {
	if !allAvailable(group, cached) {
		return false, "", nil
	}
	// The cache can still list Deployments that are already deleted, and sending traffic to a
	// revision that is not there loses requests. Check the real objects.
	live, err := ownedDeployments(ctx, r.Live, group)
	if err != nil || !allAvailable(group, live) {
		return false, "", err
	}
	if ready, err := r.servicesInPlace(ctx, group); err != nil || !ready {
		return false, "", err
	}
	pods, err := r.podsOf(ctx, group, group.Status.CandidateRevision)
	if err != nil {
		return false, "", err
	}
	for _, p := range pods {
		if p.DeletionTimestamp.IsZero() && !inMesh(&p) {
			return false, fmt.Sprintf("pods of member %s have no Istio proxy, so their calls cannot be routed; is injection enabled?",
				p.Labels[routing.LabelMember]), nil
		}
	}
	return true, "", nil
}

// allAvailable reports whether every member in the spec has its full replica count available in the candidate.
func allAvailable(group *releasev1alpha1.ReleaseGroup, deployments []appsv1.Deployment) bool {
	byName := map[string]*appsv1.Deployment{}
	for i := range deployments {
		byName[deployments[i].Name] = &deployments[i]
	}
	for _, m := range group.Spec.Members {
		d, ok := byName[deploymentName(group, m.Name, group.Status.CandidateRevision)]
		if !ok || !d.DeletionTimestamp.IsZero() || d.Status.ObservedGeneration < d.Generation || d.Status.AvailableReplicas < replicas(m) {
			return false
		}
	}
	return true
}

// servicesInPlace reports whether the Services that lead to the candidate exist and are ours. Without
// them the candidate cannot answer, however healthy its pods are.
func (r *ReleaseGroupReconciler) servicesInPlace(ctx context.Context, group *releasev1alpha1.ReleaseGroup) (bool, error) {
	for _, m := range group.Spec.Members {
		var svc corev1.Service
		name := routing.ServiceName(m.Name, group.Status.CandidateRevision)
		err := r.Live.Get(ctx, client.ObjectKey{Namespace: group.Namespace, Name: name}, &svc)
		if err != nil || !metav1.IsControlledBy(&svc, group) {
			return false, client.IgnoreNotFound(err)
		}
	}
	return true, nil
}

// shrunk reports whether any member of the candidate has fewer pods than when it was last fully available.
func shrunk(group *releasev1alpha1.ReleaseGroup, deployments []appsv1.Deployment) bool {
	available := map[string]int32{}
	for _, d := range deployments {
		if d.Labels[routing.LabelRevision] == group.Status.CandidateRevision && d.DeletionTimestamp.IsZero() {
			available[d.Labels[routing.LabelMember]] = d.Status.AvailableReplicas
		}
	}
	for _, m := range group.Spec.Members {
		// Scaling down on purpose is not shrinking.
		if available[m.Name] < min(group.Status.HealthyReplicas[m.Name], replicas(m)) {
			return true
		}
	}
	return false
}

// podsOf lists pods straight from the API server; caching every pod in the cluster would cost too much memory.
func (r *ReleaseGroupReconciler) podsOf(
	ctx context.Context, group *releasev1alpha1.ReleaseGroup, rev string,
) ([]corev1.Pod, error) {
	var pods corev1.PodList
	err := r.Live.List(ctx, &pods, client.InNamespace(group.Namespace),
		client.MatchingLabels{routing.LabelGroup: group.Name, routing.LabelRevision: rev})
	return pods.Items, err
}

func (r *ReleaseGroupReconciler) retiringGone(ctx context.Context, group *releasev1alpha1.ReleaseGroup) (bool, error) {
	live, err := ownedDeployments(ctx, r.Live, group)
	if err != nil {
		return false, err
	}
	for _, d := range live {
		if d.Labels[routing.LabelRevision] == group.Status.RetiringRevision {
			return false, nil
		}
	}
	pods, err := r.podsOf(ctx, group, group.Status.RetiringRevision)
	return len(pods) == 0, err
}

func inMesh(p *corev1.Pod) bool {
	for _, list := range [][]corev1.Container{p.Spec.Containers, p.Spec.InitContainers} {
		for _, c := range list {
			if c.Name == istioProxy {
				return true
			}
		}
	}
	return false
}
