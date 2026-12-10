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
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// The API server prunes fields its CRD schema does not declare, so the mark
// and the override persist only if the generated CRD carries them. A restarted
// reconciler then refuses the downgrade from what the server stored.
func TestCRDKeepsImageDowngradeState(t *testing.T) {
	t.Parallel()
	c, ctx := startEnv(t)
	const ns = "image-guard"
	createNamespace(t, ctx, c, ns)

	dn := relayNode("guard", ns, "preview")
	dn.Spec.Image = digestImage("0.90.0", digestB)
	require.NoError(t, c.Create(ctx, dn))
	reconcile(t, ctx, reconcilerFor(c), dn.Name, ns)

	sts := getStatefulSet(t, ctx, c, dn.Name, ns)
	rolled := sts.Spec.Template.Spec.Containers[0].Image
	sts.Status = appsv1.StatefulSetStatus{
		ObservedGeneration: sts.Generation, Replicas: 1, ReadyReplicas: 1,
		CurrentRevision: "rev", UpdateRevision: "rev",
	}
	require.NoError(t, c.Status().Update(ctx, sts))
	reconcile(t, ctx, reconcilerFor(c), dn.Name, ns)

	got := &dingov1alpha1.DingoNode{}
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(dn), got))
	require.Equal(t, "0.90.0", got.Status.Image.HighestCapabilityVersion)

	got.Spec.Image = digestImage("0.85.0", digestA)
	got.Spec.Image.AllowDowngradeFrom = "0.89.0"
	require.NoError(t, c.Update(ctx, got))
	reconcile(t, ctx, reconcilerFor(c), dn.Name, ns)

	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(dn), got))
	assert.Equal(t, "0.89.0", got.Spec.Image.AllowDowngradeFrom)
	assert.Equal(t, "0.90.0", got.Status.Image.HighestCapabilityVersion)
	cond := meta.FindStatusCondition(got.Status.Conditions, condDegraded)
	require.NotNil(t, cond)
	assert.Equal(t, reasonImageDowngradeRefused, cond.Reason)
	live := getStatefulSet(t, ctx, c, dn.Name, ns)
	assert.Equal(t, rolled, live.Spec.Template.Spec.Containers[0].Image)
}

// validateSpec refuses allowDowngradeFrom without capabilityVersion, and an
// invalid producer stops holding its pool against a duplicate. The API server
// rejects the spec first, so a stored node never reaches that state.
func TestCRDRejectsAllowDowngradeFromWithoutCapabilityVersion(t *testing.T) {
	t.Parallel()
	c, ctx := startEnv(t)
	const ns = "image-guard-cel"
	createNamespace(t, ctx, c, ns)

	dn := relayNode("tag-only", ns, "preview")
	dn.Spec.Image = dingov1alpha1.ImageSpec{
		Tag: "0.90.0", AllowDowngradeFrom: "0.91.0",
	}
	err := c.Create(ctx, dn)
	require.Error(t, err)
	assert.True(t, apierrors.IsInvalid(err), err.Error())
	assert.Contains(t, err.Error(), "allowDowngradeFrom")
}
