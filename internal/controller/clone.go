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
	"context"
	"fmt"

	dingov1alpha1 "github.com/blinklabs-io/dingo-operator/api/v1alpha1"
	"github.com/blinklabs-io/dingo-operator/internal/resources"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const condDataClone = "DataCloneReady"

// cloneRefusal is why a clone source cannot be used.
type cloneRefusal struct{ reason, message string }

// reconcileDataClone creates the data claim of every ordinal that has none,
// cloned from persistence.cloneFrom, before the StatefulSet can create an empty
// one. It returns the replica count the StatefulSet may run: the ordinals that
// have a claim, so a refused source never starts a full resync in its place.
//
// The source is checked only while a claim is missing. A claim that exists is
// never changed, whether it is a clone still provisioning or not, and a source
// that disappears afterwards does not undo it. The source is never written, and
// a source mounted by a running pod is refused rather than stopped: a CSI clone
// of a mounted volume is only crash-consistent, and scaling down another
// DingoNode, possibly a block producer, is not this node's call.
func (r *DingoNodeReconciler) reconcileDataClone(
	ctx context.Context,
	dn *dingov1alpha1.DingoNode,
	opts resources.RenderOptions,
) (int32, error) {
	from := dn.Spec.Persistence.CloneFrom
	if from == nil {
		meta.RemoveStatusCondition(&dn.Status.Conditions, condDataClone)
		return opts.Replicas, nil
	}
	var (
		source  *corev1.PersistentVolumeClaim
		refusal *cloneRefusal
		pending int
		cloned  int
		kept    int
		allowed int32
	)
	for ordinal := range opts.Replicas {
		key := client.ObjectKey{
			Name:      resources.DataClaimName(dn, opts, ordinal),
			Namespace: dn.Namespace,
		}
		existing := &corev1.PersistentVolumeClaim{}
		err := r.Get(ctx, key, existing)
		if err == nil {
			allowed++
			switch {
			case existing.Annotations[resources.ClonedFromAnnotation] == "":
				kept++
			case existing.Status.Phase == corev1.ClaimBound:
				cloned++
			default:
				pending++
			}
			continue
		}
		if !apierrors.IsNotFound(err) {
			return 0, fmt.Errorf("read data claim %s: %w", key.Name, err)
		}
		if source == nil {
			var ferr error
			source, refusal, ferr = r.checkCloneSource(ctx, dn, opts, from.ClaimName)
			if ferr != nil {
				return 0, ferr
			}
		}
		if refusal != nil || source == nil {
			break
		}
		claim := resources.CloneDataClaim(dn, opts, ordinal, source)
		if err := r.Create(ctx, claim); err != nil &&
			!apierrors.IsAlreadyExists(err) {
			return 0, fmt.Errorf("create cloned data claim %s: %w", key.Name, err)
		}
		allowed++
		pending++
	}
	condition := metav1.Condition{
		Type: condDataClone, ObservedGeneration: dn.Generation,
		Status: metav1.ConditionTrue, Reason: "Cloned",
		Message: fmt.Sprintf("%d data claim(s) cloned from %s", cloned, from.ClaimName),
	}
	switch {
	case refusal != nil:
		condition.Status = metav1.ConditionFalse
		condition.Reason = refusal.reason
		condition.Message = refusal.message
	case pending > 0:
		condition.Status = metav1.ConditionFalse
		condition.Reason = "ClonePending"
		condition.Message = fmt.Sprintf(
			"waiting for %d cloned data claim(s) to bind", pending,
		)
	case cloned == 0 && kept > 0:
		condition.Reason = "ClaimsExist"
		condition.Message = "data claims already exist; none cloned"
	}
	meta.SetStatusCondition(&dn.Status.Conditions, condition)
	return allowed, nil
}

// checkCloneSource reads the named claim and the pods that could mount it. The
// read goes to the API server: a stale cache must not show a source as unused.
func (r *DingoNodeReconciler) checkCloneSource(
	ctx context.Context,
	dn *dingov1alpha1.DingoNode,
	opts resources.RenderOptions,
	name string,
) (*corev1.PersistentVolumeClaim, *cloneRefusal, error) {
	reader := r.uncachedReader()
	source := &corev1.PersistentVolumeClaim{}
	err := reader.Get(ctx, client.ObjectKey{Name: name, Namespace: dn.Namespace}, source)
	if apierrors.IsNotFound(err) {
		return nil, &cloneRefusal{"SourceNotFound", fmt.Sprintf(
			"clone source claim %s not found in namespace %s", name, dn.Namespace,
		)}, nil
	}
	if err != nil {
		return nil, nil, fmt.Errorf("read clone source %s: %w", name, err)
	}
	target := resources.CloneDataClaim(dn, opts, 0, source)
	if refusal := compareCloneSource(dn, source, target); refusal != nil {
		return nil, refusal, nil
	}
	pods := &corev1.PodList{}
	if err := reader.List(ctx, pods, client.InNamespace(dn.Namespace)); err != nil {
		return nil, nil, fmt.Errorf("list pods using clone source %s: %w", name, err)
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		if !podRunning(pod) {
			continue
		}
		for _, volume := range pod.Spec.Volumes {
			if c := volume.PersistentVolumeClaim; c != nil && c.ClaimName == name {
				return nil, &cloneRefusal{"SourceInUse", fmt.Sprintf(
					"clone source claim %s is mounted by pod %s; stop it so the "+
						"copy is consistent", name, pod.Name,
				)}, nil
			}
		}
	}
	return source, nil, nil
}

// compareCloneSource checks the source against the claim that would be created
// from it. The clone takes the source's storage class when persistence leaves
// it unset, and is refused when persistence names another.
func compareCloneSource(
	dn *dingov1alpha1.DingoNode,
	source, target *corev1.PersistentVolumeClaim,
) *cloneRefusal {
	name := source.Name
	if source.Status.Phase != corev1.ClaimBound || !source.DeletionTimestamp.IsZero() {
		return &cloneRefusal{"SourceNotBound", fmt.Sprintf(
			"clone source claim %s is not Bound or is being deleted", name,
		)}
	}
	for _, label := range []string{"cardano_network", resources.StorageModeLabel} {
		if got := source.Labels[label]; got != target.Labels[label] {
			return &cloneRefusal{"SourceIncompatible", fmt.Sprintf(
				"clone source claim %s has %s=%q, this node needs %q; label a "+
					"claim created before this label existed by hand",
				name, label, got, target.Labels[label],
			)}
		}
	}
	if source.Spec.VolumeMode != nil &&
		*source.Spec.VolumeMode != corev1.PersistentVolumeFilesystem {
		return &cloneRefusal{"SourceIncompatible", fmt.Sprintf(
			"clone source claim %s is not a Filesystem volume", name,
		)}
	}
	class := source.Spec.StorageClassName
	if class == nil || *class == "" {
		return &cloneRefusal{"StorageClassMismatch", fmt.Sprintf(
			"clone source claim %s has no storage class; CSI cloning needs one", name,
		)}
	}
	if want := dn.Spec.Persistence.StorageClass; want != nil && *want != *class {
		return &cloneRefusal{"StorageClassMismatch", fmt.Sprintf(
			"clone source claim %s uses storage class %q; a clone must use the "+
				"same class", name, *class,
		)}
	}
	size := source.Status.Capacity.Storage()
	if size.IsZero() {
		size = source.Spec.Resources.Requests.Storage()
	}
	if requested := target.Spec.Resources.Requests.Storage(); requested.Cmp(*size) < 0 {
		return &cloneRefusal{"TargetTooSmall", fmt.Sprintf(
			"clone source claim %s holds %s, more than persistence.size %s",
			name, size.String(), requested.String(),
		)}
	}
	return nil
}
