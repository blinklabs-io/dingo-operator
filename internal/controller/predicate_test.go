// Copyright 2026 Blink Labs Software
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package controller

import (
	"testing"
	"time"

	dingov1alpha1 "github.com/blinklabs-io/dingo-operator/api/v1alpha1"
	"github.com/stretchr/testify/assert"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/event"
)

func predicateNode() *dingov1alpha1.DingoNode {
	return &dingov1alpha1.DingoNode{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "relay",
			Namespace:  "ns",
			Generation: 3,
		},
		Spec: dingov1alpha1.DingoNodeSpec{
			Role:    dingov1alpha1.RoleRelay,
			Network: "preview",
		},
	}
}

// TestDingoNodePredicateIgnoresStatusOnlyUpdates pins the For watch filter:
// the reconciler writes status on most passes, so a status-only update must
// not enqueue the node again (issue #175). Spec, annotation, label, create and
// delete events still do.
func TestDingoNodePredicateIgnoresStatusOnlyUpdates(t *testing.T) {
	p := dingoNodePredicate()

	statusOnly := predicateNode()
	statusOnly.Status.Tip.Slot = 1000
	assert.False(t, p.Update(event.UpdateEvent{
		ObjectOld: predicateNode(),
		ObjectNew: statusOnly,
	}), "status-only update must not enqueue")

	specChange := predicateNode()
	specChange.Generation = 4
	assert.True(t, p.Update(event.UpdateEvent{
		ObjectOld: predicateNode(),
		ObjectNew: specChange,
	}), "spec change must enqueue")

	annotated := predicateNode()
	annotated.Annotations = map[string]string{"example.com/poke": "1"}
	assert.True(t, p.Update(event.UpdateEvent{
		ObjectOld: predicateNode(),
		ObjectNew: annotated,
	}), "annotation change must enqueue")

	labelled := predicateNode()
	labelled.Labels = map[string]string{"tier": "archive"}
	assert.True(t, p.Update(event.UpdateEvent{
		ObjectOld: predicateNode(),
		ObjectNew: labelled,
	}), "label change can change the DingoClients that select the node")

	assert.True(t, p.Create(event.CreateEvent{Object: predicateNode()}))
	assert.True(t, p.Delete(event.DeleteEvent{Object: predicateNode()}))
}

func predicateService() *corev1.Service {
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "relay",
			Namespace:       "ns",
			ResourceVersion: "1",
		},
		Spec: corev1.ServiceSpec{Type: corev1.ServiceTypeLoadBalancer},
	}
}

// TestServicePredicate pins the owned Service watch filter: a status-only
// update must not enqueue the owning DingoNode (issue #300). Generation is
// left unchanged throughout, so no case can pass by relying on it.
func TestServicePredicate(t *testing.T) {
	p := servicePredicate()

	tests := []struct {
		name   string
		mutate func(*corev1.Service)
		want   bool
	}{
		{
			name: "status only",
			mutate: func(s *corev1.Service) {
				s.Status.LoadBalancer.Ingress = []corev1.LoadBalancerIngress{
					{IP: "192.0.2.1"},
				}
				s.ManagedFields = []metav1.ManagedFieldsEntry{
					{Manager: "cloud-lb", Subresource: "status"},
				}
			},
			want: false,
		},
		{
			name: "spec",
			mutate: func(s *corev1.Service) {
				s.Spec.Type = corev1.ServiceTypeClusterIP
			},
			want: true,
		},
		{
			name: "labels",
			mutate: func(s *corev1.Service) {
				s.Labels = map[string]string{"tier": "archive"}
			},
			want: true,
		},
		{
			name: "annotations",
			mutate: func(s *corev1.Service) {
				s.Annotations = map[string]string{"example.com/poke": "1"}
			},
			want: true,
		},
		{
			name: "owner references",
			mutate: func(s *corev1.Service) {
				s.OwnerReferences = []metav1.OwnerReference{{Name: "other"}}
			},
			want: true,
		},
		{
			name: "finalizers",
			mutate: func(s *corev1.Service) {
				s.Finalizers = []string{"example.com/hold"}
			},
			want: true,
		},
		{
			name: "deletion timestamp",
			mutate: func(s *corev1.Service) {
				s.DeletionTimestamp = &metav1.Time{Time: time.Unix(1, 0)}
			},
			want: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			changed := predicateService()
			changed.ResourceVersion = "2"
			tt.mutate(changed)
			assert.Equal(t, tt.want, p.Update(event.UpdateEvent{
				ObjectOld: predicateService(),
				ObjectNew: changed,
			}))
		})
	}

	assert.True(t, p.Create(event.CreateEvent{Object: predicateService()}))
	assert.True(t, p.Delete(event.DeleteEvent{Object: predicateService()}))
}
