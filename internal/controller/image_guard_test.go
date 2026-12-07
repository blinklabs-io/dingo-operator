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
	"strings"
	"testing"

	dingov1alpha1 "github.com/blinklabs-io/dingo-operator/api/v1alpha1"
	"github.com/blinklabs-io/dingo-operator/internal/resources"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

var (
	digestA = "sha256:" + strings.Repeat("a", 64)
	digestB = "sha256:" + strings.Repeat("b", 64)
	digestC = "sha256:" + strings.Repeat("c", 64)
)

// imageFixture drives whole reconciles of one relay against a fake API
// server. The fake runs no StatefulSet controller, so ready and notReady
// stand in for it.
type imageFixture struct {
	t   *testing.T
	c   client.Client
	r   *DingoNodeReconciler
	key client.ObjectKey
}

func newImageFixture(t *testing.T, capability, digest string) *imageFixture {
	t.Helper()
	dn := relayNodeForStatus("n", "ns")
	dn.Spec.Image = dingov1alpha1.ImageSpec{
		Digest: digest, CapabilityVersion: capability,
	}
	c := conflictClient(t, dn)
	return &imageFixture{
		t: t, c: c, r: reconcilerFor(c), key: client.ObjectKeyFromObject(dn),
	}
}

func (f *imageFixture) reconcile() {
	f.t.Helper()
	reconcileNode(f.t, f.r, &dingov1alpha1.DingoNode{
		ObjectMeta: metav1.ObjectMeta{
			Name:      f.key.Name,
			Namespace: f.key.Namespace,
		},
	})
}

func (f *imageFixture) node() *dingov1alpha1.DingoNode {
	f.t.Helper()
	dn := &dingov1alpha1.DingoNode{}
	require.NoError(f.t, f.c.Get(f.t.Context(), f.key, dn))
	return dn
}

// setImage edits spec.image. The real StatefulSet controller reports a new
// revision as soon as the template changes, which the fake never does, so the
// edit also puts the StatefulSet mid-rollout.
func (f *imageFixture) setImage(image dingov1alpha1.ImageSpec) {
	f.t.Helper()
	f.setStatus("rev", "next")
	dn := f.node()
	dn.Spec.Image = image
	require.NoError(f.t, f.c.Update(f.t.Context(), dn))
}

func (f *imageFixture) setStatus(current, update string) {
	f.t.Helper()
	sts := &appsv1.StatefulSet{}
	require.NoError(f.t, f.c.Get(f.t.Context(), f.key, sts))
	sts.Status = appsv1.StatefulSetStatus{
		ObservedGeneration: sts.Generation, Replicas: 1, ReadyReplicas: 1,
		CurrentRevision: current, UpdateRevision: update,
	}
	require.NoError(f.t, f.c.Status().Update(f.t.Context(), sts))
}

// ready reports the StatefulSet rolled out, then reconciles.
func (f *imageFixture) ready() {
	f.t.Helper()
	f.setStatus("rev", "rev")
	f.reconcile()
}

// rolling reports the StatefulSet still moving to a new revision, then
// reconciles.
func (f *imageFixture) rolling() {
	f.t.Helper()
	f.setStatus("rev", "next")
	f.reconcile()
}

func (f *imageFixture) stsImage() string {
	f.t.Helper()
	sts := &appsv1.StatefulSet{}
	require.NoError(f.t, f.c.Get(f.t.Context(), f.key, sts))
	for _, c := range sts.Spec.Template.Spec.Containers {
		if c.Name == resources.AppName {
			return c.Image
		}
	}
	f.t.Fatal("StatefulSet has no dingo container")
	return ""
}

func (f *imageFixture) mark() string {
	return f.node().Status.Image.HighestCapabilityVersion
}

func (f *imageFixture) requireRefused(highest, declared string) {
	f.t.Helper()
	dn := f.node()
	cond := meta.FindStatusCondition(dn.Status.Conditions, condDegraded)
	require.NotNil(f.t, cond)
	assert.Equal(f.t, reasonImageDowngradeRefused, cond.Reason)
	assert.Contains(f.t, cond.Message, highest)
	assert.Contains(f.t, cond.Message, declared)
	assert.True(
		f.t, meta.IsStatusConditionFalse(dn.Status.Conditions, condReady),
	)
}

func (f *imageFixture) requireNotRefused() {
	f.t.Helper()
	cond := meta.FindStatusCondition(f.node().Status.Conditions, condDegraded)
	if cond != nil {
		assert.NotEqual(f.t, reasonImageDowngradeRefused, cond.Reason)
	}
}

func digestImage(capability, digest string) dingov1alpha1.ImageSpec {
	return dingov1alpha1.ImageSpec{
		Digest:            digest,
		CapabilityVersion: capability,
	}
}

func TestImageDowngradeRefusedAfterRollout(t *testing.T) {
	t.Parallel()
	f := newImageFixture(t, "0.90.0", digestB)
	f.reconcile()
	f.ready()
	require.Equal(t, "0.90.0", f.mark())
	rolled := f.stsImage()

	f.setImage(digestImage("0.85.0", digestA))
	f.reconcile()

	assert.Equal(t, rolled, f.stsImage(), "the pod template must not move")
	f.requireRefused("0.90.0", "0.85.0")
	assert.Equal(t, "0.90.0", f.mark())
}

func TestImageChangeAtOrAboveHighWaterIsRolledOut(t *testing.T) {
	t.Parallel()
	for name, next := range map[string]dingov1alpha1.ImageSpec{
		"same version, new digest": digestImage("0.90.0", digestC),
		"v-prefixed same version":  digestImage("v0.90.0", digestC),
		"higher version":           digestImage("0.91.0", digestC),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := newImageFixture(t, "0.90.0", digestB)
			f.reconcile()
			f.ready()

			f.setImage(next)
			f.reconcile()

			assert.Equal(t, "ghcr.io/blinklabs-io/dingo@"+digestC, f.stsImage())
			f.requireNotRefused()
		})
	}
}

// A pod that never became Ready has not shown the volume opens under its
// image, so the way back to the previous release must stay open.
func TestFailedRolloutDoesNotRaiseHighWaterMark(t *testing.T) {
	t.Parallel()
	f := newImageFixture(t, "0.85.0", digestA)
	f.reconcile()
	f.ready()
	require.Equal(t, "0.85.0", f.mark())

	f.setImage(digestImage("0.90.0", digestB))
	f.reconcile()
	f.rolling()
	require.Equal(t, "ghcr.io/blinklabs-io/dingo@"+digestB, f.stsImage())
	assert.Equal(t, "0.85.0", f.mark())

	f.setImage(digestImage("0.85.0", digestA))
	f.reconcile()

	assert.Equal(t, "ghcr.io/blinklabs-io/dingo@"+digestA, f.stsImage())
	f.requireNotRefused()
	f.ready()
	assert.Equal(t, "0.85.0", f.mark())
}

func TestAllowDowngradeFromPermitsOneDowngrade(t *testing.T) {
	t.Parallel()
	f := newImageFixture(t, "0.90.0", digestB)
	f.reconcile()
	f.ready()

	// An allowance for another version does not match.
	wrong := digestImage("0.85.0", digestA)
	wrong.AllowDowngradeFrom = "0.89.0"
	f.setImage(wrong)
	f.reconcile()
	f.requireRefused("0.90.0", "0.85.0")
	assert.Equal(t, "ghcr.io/blinklabs-io/dingo@"+digestB, f.stsImage())

	allowed := digestImage("0.85.0", digestA)
	allowed.AllowDowngradeFrom = "v0.90.0"
	f.setImage(allowed)
	f.reconcile()
	assert.Equal(t, "ghcr.io/blinklabs-io/dingo@"+digestA, f.stsImage())
	f.requireNotRefused()
	f.rolling()
	assert.Equal(t, "0.90.0", f.mark(), "not Ready yet")

	f.ready()
	assert.Equal(t, "0.85.0", f.mark())

	// The allowance is spent: leaving it set permits nothing further, and
	// removing it does not refuse the image the node runs.
	f.setImage(digestImage("0.85.0", digestA))
	f.reconcile()
	f.requireNotRefused()
	assert.Equal(t, "ghcr.io/blinklabs-io/dingo@"+digestA, f.stsImage())
	f.setImage(digestImage("0.80.0", digestC))
	f.reconcile()
	f.requireRefused("0.85.0", "0.80.0")
}

func TestLegacyImageIsNotGuarded(t *testing.T) {
	t.Parallel()
	f := newImageFixture(t, "0.90.0", digestB)
	f.reconcile()
	f.ready()

	f.setImage(dingov1alpha1.ImageSpec{Tag: "0.69.0"})
	f.reconcile()

	assert.Equal(t, "ghcr.io/blinklabs-io/dingo:0.69.0", f.stsImage())
	f.requireNotRefused()
	f.ready()
	assert.Equal(t, "0.90.0", f.mark(), "a tag has no version to record")

	fresh := newImageFixture(t, "", "")
	fresh.reconcile()
	fresh.ready()
	assert.Empty(t, fresh.mark())
}

func TestHighWaterMarkSurvivesOperatorRestart(t *testing.T) {
	t.Parallel()
	f := newImageFixture(t, "0.90.0", digestB)
	f.reconcile()
	f.ready()

	f.r = reconcilerFor(f.c)
	f.setImage(digestImage("0.85.0", digestA))
	f.reconcile()

	f.requireRefused("0.90.0", "0.85.0")
	assert.Equal(t, "ghcr.io/blinklabs-io/dingo@"+digestB, f.stsImage())
}

// A held pod template keeps the previous image while the spec names a newer
// one, so a Ready StatefulSet there says nothing about the new version.
func TestHeldTemplateDoesNotRaiseHighWaterMark(t *testing.T) {
	t.Parallel()
	old := relayNodeForStatus("n", "ns")
	old.Spec.Image = digestImage("0.85.0", digestA)
	sts := resources.BuildStatefulSet(
		old, resources.RenderOptions{Replicas: 1, DataVolumeName: "data"},
	)
	dn := relayNodeForStatus("n", "ns")
	dn.Spec.Image = digestImage("0.90.0", digestB)
	dn.Status.Image.HighestCapabilityVersion = "0.85.0"

	recordImageHighWater(dn, sts, true)
	assert.Equal(t, "0.85.0", dn.Status.Image.HighestCapabilityVersion)

	dn.Spec.Image = digestImage("0.85.0", digestA)
	dn.Spec.Image.CapabilityVersion = "0.86.0"
	recordImageHighWater(dn, sts, true)
	assert.Equal(t, "0.86.0", dn.Status.Image.HighestCapabilityVersion)
}

func TestCompareCapabilityVersions(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, a, b string
		want       int
		ok         bool
	}{
		{"below", "0.85.0", "0.90.0", -1, true},
		{"above", "0.90.1", "0.90.0", 1, true},
		{"equal", "0.90.0", "0.90.0", 0, true},
		{"v prefix", "v0.90.0", "0.90.0", 0, true},
		{"numeric not lexical", "0.9.0", "0.10.0", -1, true},
		{"pre-release below release", "0.91.0-rc.1", "0.91.0", -1, true},
		{"zero-padded pre-release", "0.91.0-01", "0.91.0", 0, false},
		{"empty", "", "0.91.0", 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, ok := compareCapabilityVersions(tc.a, tc.b)
			assert.Equal(t, tc.ok, ok)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestValidateSpecAllowDowngradeFromNeedsCapabilityVersion(t *testing.T) {
	t.Parallel()
	dn := relayNodeForStatus("n", "ns")
	dn.Spec.Image.AllowDowngradeFrom = "0.90.0"
	require.ErrorContains(t, validateSpec(dn), "allowDowngradeFrom")

	dn.Spec.Image = digestImage("0.85.0", digestA)
	dn.Spec.Image.AllowDowngradeFrom = "0.90.0"
	require.NoError(t, validateSpec(dn))
}

// A version the comparison cannot parse must not become the mark: every later
// comparison against it would fail, and the guard would never refuse again.
func TestUnparseableCapabilityVersionIsNotRecorded(t *testing.T) {
	t.Parallel()
	f := newImageFixture(t, "0.91.0-01", digestB)
	f.reconcile()
	f.ready()
	assert.Empty(t, f.mark())

	f.setImage(digestImage("0.90.0", digestC))
	f.reconcile()
	f.ready()
	require.Equal(t, "0.90.0", f.mark())

	f.setImage(digestImage("0.85.0", digestA))
	f.reconcile()
	f.requireRefused("0.90.0", "0.85.0")
}
