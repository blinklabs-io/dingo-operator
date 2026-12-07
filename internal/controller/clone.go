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
	"slices"

	dingov1alpha1 "github.com/blinklabs-io/dingo-operator/api/v1alpha1"
	"github.com/blinklabs-io/dingo-operator/internal/resources"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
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
		waiting []*corev1.PersistentVolumeClaim
		lost    string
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
			case existing.Status.Phase == corev1.ClaimLost:
				if lost == "" {
					lost = existing.Name
				}
			default:
				pending++
				waiting = append(waiting, existing)
			}
			continue
		}
		if !apierrors.IsNotFound(err) {
			return 0, fmt.Errorf("read data claim %s: %w", key.Name, err)
		}
		if source == nil {
			var ferr error
			source, refusal, ferr = r.checkCloneSource(
				ctx,
				dn,
				opts,
				from.ClaimName,
			)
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
			return 0, fmt.Errorf(
				"create cloned data claim %s: %w",
				key.Name,
				err,
			)
		}
		allowed++
		pending++
	}
	failure := ""
	if refusal == nil && lost == "" {
		failure = r.cloneProvisioningFailure(ctx, dn.Namespace, waiting)
	}
	condition := metav1.Condition{
		Type: condDataClone, ObservedGeneration: dn.Generation,
		Status: metav1.ConditionTrue, Reason: "Cloned",
		Message: fmt.Sprintf(
			"%d data claim(s) cloned from %s",
			cloned,
			from.ClaimName,
		),
	}
	switch {
	case refusal != nil:
		condition.Status = metav1.ConditionFalse
		condition.Reason = refusal.reason
		condition.Message = refusal.message
	case lost != "":
		condition.Status = metav1.ConditionFalse
		condition.Reason = "CloneLost"
		condition.Message = fmt.Sprintf(
			"cloned data claim %s is Lost: the volume it was bound to no "+
				"longer exists; the operator never replaces a claim",
			lost,
		)
	case failure != "":
		condition.Status = metav1.ConditionFalse
		condition.Reason = "CloneProvisioningFailed"
		condition.Message = failure
	case pending > 0:
		condition.Status = metav1.ConditionFalse
		condition.Reason = "ClonePending"
		condition.Message = fmt.Sprintf(
			"waiting for %d cloned data claim(s) to bind", pending,
		)
	case opts.Replicas == 0:
		condition.Status = metav1.ConditionUnknown
		condition.Reason = "NoReplicas"
		condition.Message = "no replicas run, so no data claim is missing " +
			"and the clone source is not checked"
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
	// The StatefulSet starts its lower ordinals first, so a source that is one
	// of this node's own claims would be mounted again before the driver,
	// under WaitForFirstConsumer only once the new ordinal is scheduled, takes
	// the clone.
	template := opts.DataVolumeName
	if template == "" {
		template = resources.DefaultDataVolumeName
	}
	if _, own := claimOrdinal(name, template, dn.Name); own {
		return nil, &cloneRefusal{"SourceIsOwnClaim", fmt.Sprintf(
			"clone source claim %s is a data claim of this node, which would "+
				"run on it while the clone is taken; clone from a claim of "+
				"another, stopped node", name,
		)}, nil
	}
	reader := r.uncachedReader()
	source := &corev1.PersistentVolumeClaim{}
	err := reader.Get(
		ctx,
		client.ObjectKey{Name: name, Namespace: dn.Namespace},
		source,
	)
	if apierrors.IsNotFound(err) {
		return nil, &cloneRefusal{"SourceNotFound", fmt.Sprintf(
			"clone source claim %s not found in namespace %s",
			name,
			dn.Namespace,
		)}, nil
	}
	if err != nil {
		return nil, nil, fmt.Errorf("read clone source %s: %w", name, err)
	}
	target := resources.CloneDataClaim(dn, opts, 0, source)
	if refusal := compareCloneSource(dn, source, target); refusal != nil {
		return nil, refusal, nil
	}
	if refusal, err := checkCloneStorage(ctx, reader, dn, source); refusal != nil ||
		err != nil {
		return nil, refusal, err
	}
	pods := &corev1.PodList{}
	if err := reader.List(ctx, pods, client.InNamespace(dn.Namespace)); err != nil {
		return nil, nil, fmt.Errorf(
			"list pods using clone source %s: %w",
			name,
			err,
		)
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		if !podRunning(pod) {
			continue
		}
		for _, volume := range pod.Spec.Volumes {
			if c := volume.PersistentVolumeClaim; c != nil &&
				c.ClaimName == name {
				return nil, &cloneRefusal{"SourceInUse", fmt.Sprintf(
					"clone source claim %s is mounted by pod %s; stop it so the "+
						"copy is consistent",
					name,
					pod.Name,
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
	if source.Status.Phase != corev1.ClaimBound ||
		!source.DeletionTimestamp.IsZero() {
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
			"clone source claim %s has no storage class; CSI cloning needs one",
			name,
		)}
	}
	if want := dn.Spec.Persistence.StorageClass; want != nil &&
		*want != *class {
		return &cloneRefusal{"StorageClassMismatch", fmt.Sprintf(
			"clone source claim %s uses storage class %q; a clone must use the "+
				"same class",
			name,
			*class,
		)}
	}
	size := source.Status.Capacity.Storage()
	if size.IsZero() {
		size = source.Spec.Resources.Requests.Storage()
	}
	if requested := target.Spec.Resources.Requests.Storage(); requested.Cmp(
		*size,
	) < 0 {
		return &cloneRefusal{"TargetTooSmall", fmt.Sprintf(
			"clone source claim %s holds %s, more than persistence.size %s",
			name, size.String(), requested.String(),
		)}
	}
	return nil
}

// checkCloneStorage refuses a source whose volume cannot be cloned or cannot be
// cloned where this node runs. PVC cloning is a CSI feature: a provisioner
// that is not a CSI driver, such as rancher local-path, ignores the dataSource
// and binds an empty volume, which the node would then fill by a full resync.
// A source volume that a CSI driver made, through the driver its storage class
// names, is the evidence the operator can read; whether that driver implements
// cloning is only visible as a provisioning failure on the new claim, which
// cloneProvisioningFailure reports.
func checkCloneStorage(
	ctx context.Context,
	reader client.Reader,
	dn *dingov1alpha1.DingoNode,
	source *corev1.PersistentVolumeClaim,
) (*cloneRefusal, error) {
	name := source.Name
	class := &storagev1.StorageClass{}
	err := reader.Get(
		ctx,
		client.ObjectKey{Name: *source.Spec.StorageClassName},
		class,
	)
	if apierrors.IsNotFound(err) {
		return &cloneRefusal{"StorageClassNotFound", fmt.Sprintf(
			"storage class %q of clone source claim %s not found",
			*source.Spec.StorageClassName, name,
		)}, nil
	}
	if err != nil {
		return nil, fmt.Errorf(
			"read storage class %s: %w",
			*source.Spec.StorageClassName,
			err,
		)
	}
	volume := &corev1.PersistentVolume{}
	err = reader.Get(
		ctx,
		client.ObjectKey{Name: source.Spec.VolumeName},
		volume,
	)
	if apierrors.IsNotFound(err) {
		return &cloneRefusal{"SourceVolumeNotFound", fmt.Sprintf(
			"volume %q of clone source claim %s not found",
			source.Spec.VolumeName, name,
		)}, nil
	}
	if err != nil {
		return nil, fmt.Errorf(
			"read source volume %s: %w",
			source.Spec.VolumeName,
			err,
		)
	}
	if volume.Spec.CSI == nil || volume.Spec.CSI.Driver != class.Provisioner {
		return &cloneRefusal{"CloningUnsupported", fmt.Sprintf(
			"storage class %q provisions with %q and clone source claim %s is "+
				"not a volume of that CSI driver; volume cloning needs a CSI "+
				"driver that supports it, and any other provisioner would bind "+
				"an empty volume", class.Name, class.Provisioner, name,
		)}, nil
	}
	if !nodeSelectorReachesVolume(dn.Spec.NodeSelector, volume) {
		return &cloneRefusal{"ZoneMismatch", fmt.Sprintf(
			"persistence.cloneFrom volume %s of claim %s is only reachable from "+
				"nodes its node affinity selects, and spec.nodeSelector excludes "+
				"them; a clone must be created in the source's zone",
			volume.Name,
			name,
		)}, nil
	}
	return nil, nil
}

// nodeSelectorReachesVolume reports whether a node matching selector can also
// match one of the volume's required node affinity terms. A requirement on a
// label the selector fixes is judged by the fixed value: In needs it among the
// values, NotIn needs it absent from them, Exists holds and DoesNotExist does
// not. Requirements on other labels, Gt and Lt, and matchFields are left to the
// scheduler and the driver.
func nodeSelectorReachesVolume(
	selector map[string]string, volume *corev1.PersistentVolume,
) bool {
	affinity := volume.Spec.NodeAffinity
	if len(selector) == 0 || affinity == nil || affinity.Required == nil ||
		len(affinity.Required.NodeSelectorTerms) == 0 {
		return true
	}
	for _, term := range affinity.Required.NodeSelectorTerms {
		if !selectorExcludesTerm(selector, term) {
			return true
		}
	}
	return false
}

// selectorExcludesTerm reports whether a requirement of term fails for every
// node that carries the labels selector fixes.
func selectorExcludesTerm(
	selector map[string]string, term corev1.NodeSelectorTerm,
) bool {
	for _, req := range term.MatchExpressions {
		want, fixed := selector[req.Key]
		if !fixed {
			continue
		}
		switch req.Operator {
		case corev1.NodeSelectorOpIn:
			if !slices.Contains(req.Values, want) {
				return true
			}
		case corev1.NodeSelectorOpNotIn:
			if slices.Contains(req.Values, want) {
				return true
			}
		case corev1.NodeSelectorOpDoesNotExist:
			return true
		case corev1.NodeSelectorOpExists:
			// A fixed label exists on every selected node.
		case corev1.NodeSelectorOpGt, corev1.NodeSelectorOpLt:
			// Numeric bounds are left to the scheduler.
		}
	}
	return false
}

// cloneProvisioningFailure returns the message of the newest ProvisioningFailed
// event of the first cloned claim, among claims that have not bound, that has
// one, or "". A driver that cannot clone the source, or cannot place the clone
// in the source's zone, fails here and the claim stays Pending until the cause
// is fixed; the operator never replaces the claim. Events are listed once, and
// the API server returns only the ProvisioningFailed events of claims. The
// event read is best effort: an error leaves the condition at ClonePending.
func (r *DingoNodeReconciler) cloneProvisioningFailure(
	ctx context.Context,
	namespace string,
	claims []*corev1.PersistentVolumeClaim,
) string {
	if len(claims) == 0 {
		return ""
	}
	events := &corev1.EventList{}
	if err := r.uncachedReader().List(ctx, events,
		client.InNamespace(namespace),
		client.MatchingFields{
			"involvedObject.kind": "PersistentVolumeClaim",
			"reason":              "ProvisioningFailed",
		},
	); err != nil {
		return ""
	}
	for _, claim := range claims {
		if newest := newestProvisioningFailure(events.Items, claim); newest != nil {
			return fmt.Sprintf("cloned data claim %s cannot be provisioned: %s",
				claim.Name, newest.Message)
		}
	}
	return ""
}

// newestProvisioningFailure returns the newest ProvisioningFailed event of
// claim among events, or nil.
func newestProvisioningFailure(
	events []corev1.Event, claim *corev1.PersistentVolumeClaim,
) *corev1.Event {
	var (
		newest *corev1.Event
		at     metav1.Time
	)
	for i := range events {
		e := &events[i]
		ref := e.InvolvedObject
		if e.Reason != "ProvisioningFailed" ||
			ref.Kind != "PersistentVolumeClaim" ||
			ref.Name != claim.Name ||
			(ref.UID != "" && claim.UID != "" && ref.UID != claim.UID) {
			continue
		}
		when := e.LastTimestamp
		if when.IsZero() {
			when = metav1.NewTime(e.EventTime.Time)
		}
		if when.IsZero() {
			when = e.CreationTimestamp
		}
		if newest == nil || at.Before(&when) {
			newest, at = e, when
		}
	}
	return newest
}
