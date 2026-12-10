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

package resources

import (
	"testing"

	dingov1alpha1 "github.com/blinklabs-io/dingo-operator/api/v1alpha1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestDataClaimTemplateRecordsNetworkAndFormat(t *testing.T) {
	t.Parallel()
	dn := relayNode()
	dn.Spec.StorageMode = dingov1alpha1.StorageModeAPI

	sts := BuildStatefulSet(dn, RenderOptions{Replicas: 1})

	require.Len(t, sts.Spec.VolumeClaimTemplates, 1)
	labels := sts.Spec.VolumeClaimTemplates[0].Labels
	assert.Equal(t, dn.Spec.Network, labels["cardano_network"])
	assert.Equal(t, "api", labels[StorageModeLabel])
	assert.Nil(t, sts.Spec.VolumeClaimTemplates[0].Spec.DataSource)
}

// A block producer's keys live in a Secret and a memory-backed volume. Only
// the data claim is cloned, and the clone is a plain data claim: it names no
// key volume and does not make the node a block producer.
func TestCloneDataClaimCarriesNoSigningMaterial(t *testing.T) {
	t.Parallel()
	dn := bpNode()
	dn.Spec.Persistence.CloneFrom = &dingov1alpha1.VolumeCloneSource{
		ClaimName: "synced",
	}
	class := "fast"
	source := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "synced"},
		Spec:       corev1.PersistentVolumeClaimSpec{StorageClassName: &class},
	}
	opts := RenderOptions{Replicas: 1, MountKeys: true}

	claim := CloneDataClaim(dn, opts, 0, source)
	sts := BuildStatefulSet(dn, opts)

	assert.Equal(t, "dingo-data-bp-0", claim.Name)
	assert.Equal(t, "cardano", claim.Namespace)
	assert.Equal(t, "synced", claim.Spec.DataSource.Name)
	assert.Equal(t, "fast", *claim.Spec.StorageClassName)
	assert.Empty(t, claim.OwnerReferences)
	assert.Equal(
		t,
		map[string]string{ClonedFromAnnotation: "synced"},
		claim.Annotations,
	)
	assert.Empty(t, claim.Spec.VolumeName)
	assert.Nil(t, claim.Spec.Selector)
	for _, tpl := range sts.Spec.VolumeClaimTemplates {
		assert.Nil(t, tpl.Spec.DataSource)
	}
	keyVolumes := 0
	for _, v := range sts.Spec.Template.Spec.Volumes {
		assert.Nil(t, v.PersistentVolumeClaim, "volume %s", v.Name)
		if v.Name == keysVolumeName || v.Name == keysSourceName {
			keyVolumes++
		}
	}
	assert.Equal(t, 2, keyVolumes)
	for _, m := range sts.Spec.Template.Spec.Containers[0].VolumeMounts {
		if m.Name == opts.dataVolume() {
			assert.NotEqual(t, keysMountPath, m.MountPath)
		}
	}
}
