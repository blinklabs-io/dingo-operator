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

	dingov1alpha1 "github.com/blinklabs-io/dingo-operator/api/v1alpha1"
	"github.com/blinklabs-io/dingo-operator/internal/resources"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// TestReconcileSpecVolumesAndServiceAccountAnnotations runs spec.volumes,
// spec.volumeMounts and spec.serviceAccountAnnotations through the API
// server: the CRD keeps them, the StatefulSet carrying the user volumes is
// admitted, and the ServiceAccount carries exactly the annotations in the
// spec as they are added, changed and removed, with its token never
// automounted.
func TestReconcileSpecVolumesAndServiceAccountAnnotations(t *testing.T) {
	c, ctx := startEnv(t)
	const ns = "extra-volumes-ns"
	createNamespace(t, ctx, c, ns)
	key := types.NamespacedName{Name: "relay", Namespace: ns}

	volumes := []corev1.Volume{
		{
			Name: "blockfrost-tls",
			VolumeSource: corev1.VolumeSource{
				Secret: &corev1.SecretVolumeSource{
					SecretName: "blockfrost-tls",
				},
			},
		},
		{
			Name: "gcp-token",
			VolumeSource: corev1.VolumeSource{
				Projected: &corev1.ProjectedVolumeSource{
					Sources: []corev1.VolumeProjection{{
						ServiceAccountToken: &corev1.ServiceAccountTokenProjection{
							Audience: "sts.googleapis.com",
							Path:     "token",
						},
					}},
				},
			},
		},
	}
	mounts := []corev1.VolumeMount{
		{
			Name:      "blockfrost-tls",
			MountPath: "/var/run/blockfrost-tls",
			ReadOnly:  true,
		},
		{
			Name:      "gcp-token",
			MountPath: "/var/run/secrets/tokens",
			ReadOnly:  true,
		},
	}
	dn := &dingov1alpha1.DingoNode{
		ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: ns},
		Spec: dingov1alpha1.DingoNodeSpec{
			Role:         dingov1alpha1.RoleRelay,
			Network:      "preview",
			Volumes:      volumes,
			VolumeMounts: mounts,
			ServiceAccountAnnotations: map[string]string{
				"iam.gke.io/gcp-service-account": "a@p.iam.gserviceaccount.com",
			},
		},
	}
	require.NoError(t, c.Create(ctx, dn))
	r := reconcilerFor(c)
	reconcile(t, ctx, r, key.Name, ns)

	stored := &dingov1alpha1.DingoNode{}
	require.NoError(t, c.Get(ctx, key, stored))
	assert.Len(t, stored.Spec.Volumes, 2)
	assert.Len(t, stored.Spec.VolumeMounts, 2)

	sts := &appsv1.StatefulSet{}
	require.NoError(t, c.Get(ctx, key, sts))
	pod := sts.Spec.Template.Spec
	byName := map[string]corev1.Volume{}
	for _, v := range pod.Volumes {
		byName[v.Name] = v
	}
	require.Contains(t, byName, "blockfrost-tls")
	require.Contains(t, byName, "gcp-token")
	assert.Equal(t, "blockfrost-tls",
		byName["blockfrost-tls"].Secret.SecretName)
	node, ok := resources.DingoContainer(pod)
	require.True(t, ok)
	for _, want := range mounts {
		assert.Contains(t, node.VolumeMounts, want)
	}

	assertServiceAccount := func(want map[string]string) {
		t.Helper()
		sa := &corev1.ServiceAccount{}
		require.NoError(t, c.Get(ctx, key, sa))
		if len(want) == 0 {
			assert.Empty(t, sa.Annotations)
		} else {
			assert.Equal(t, want, sa.Annotations)
		}
		require.NotNil(t, sa.AutomountServiceAccountToken)
		assert.False(t, *sa.AutomountServiceAccountToken)
	}
	assertServiceAccount(map[string]string{
		"iam.gke.io/gcp-service-account": "a@p.iam.gserviceaccount.com",
	})

	// Changed and added.
	require.NoError(t, c.Get(ctx, key, stored))
	stored.Spec.ServiceAccountAnnotations = map[string]string{
		"iam.gke.io/gcp-service-account": "b@p.iam.gserviceaccount.com",
		"eks.amazonaws.com/role-arn":     "arn:aws:iam::1:role/dingo",
	}
	require.NoError(t, c.Update(ctx, stored))
	reconcile(t, ctx, r, key.Name, ns)
	assertServiceAccount(map[string]string{
		"iam.gke.io/gcp-service-account": "b@p.iam.gserviceaccount.com",
		"eks.amazonaws.com/role-arn":     "arn:aws:iam::1:role/dingo",
	})

	// One removed, and one set on the ServiceAccount by hand, which the
	// spec does not list.
	sa := &corev1.ServiceAccount{}
	require.NoError(t, c.Get(ctx, key, sa))
	sa.Annotations["by-hand"] = "x"
	require.NoError(t, c.Update(ctx, sa))
	require.NoError(t, c.Get(ctx, key, stored))
	delete(stored.Spec.ServiceAccountAnnotations, "eks.amazonaws.com/role-arn")
	require.NoError(t, c.Update(ctx, stored))
	reconcile(t, ctx, r, key.Name, ns)
	assertServiceAccount(map[string]string{
		"iam.gke.io/gcp-service-account": "b@p.iam.gserviceaccount.com",
	})

	// All removed.
	require.NoError(t, c.Get(ctx, key, stored))
	stored.Spec.ServiceAccountAnnotations = nil
	require.NoError(t, c.Update(ctx, stored))
	reconcile(t, ctx, r, key.Name, ns)
	assertServiceAccount(nil)
}
