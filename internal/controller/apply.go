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
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

// createOrUpdateWithRetry runs controllerutil.CreateOrUpdate, retrying on
// conflict.
//
// A conflict here is ordinary and self-inflicted: CreateOrUpdate reads through
// the manager's cache, and a reconcile that has just written an object can read
// its own pre-write revision on the next pass and submit a stale
// resourceVersion. Without a retry the whole reconcile fails, and because
// Reconcile returns before reconcileStatus runs, every condition that pass had
// computed — KeysValid and Degraded among them — is discarded until the next
// requeue. The work is idempotent, so retrying costs nothing and keeps a
// cache-timing artifact from suppressing real status.
//
// RetryOnConflict only retries genuine conflicts; every other error is returned
// unchanged. Each attempt re-enters CreateOrUpdate, which issues a fresh Get, so
// a retry operates on current state rather than resubmitting stale bytes.
func createOrUpdateWithRetry(
	ctx context.Context,
	c client.Client,
	obj client.Object,
	mutate controllerutil.MutateFn,
) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		_, err := controllerutil.CreateOrUpdate(ctx, c, obj, mutate)
		return err
	})
}

// objectMeta returns a minimal ObjectMeta for a CreateOrUpdate target.
func objectMeta(name, namespace string) metav1.ObjectMeta {
	return metav1.ObjectMeta{Name: name, Namespace: namespace}
}

func (r *DingoNodeReconciler) upsertServiceAccount(
	ctx context.Context,
	dn *dingov1alpha1.DingoNode,
) error {
	desired := resources.BuildServiceAccount(dn)
	sa := &corev1.ServiceAccount{
		ObjectMeta: objectMeta(desired.Name, desired.Namespace),
	}
	err := createOrUpdateWithRetry(ctx, r.Client, sa, func() error {
		sa.Labels = desired.Labels
		// spec.serviceAccountAnnotations is the whole set, as
		// relayService.annotations is for the Service, so one removed there
		// is removed here.
		sa.Annotations = desired.Annotations
		sa.AutomountServiceAccountToken = desired.AutomountServiceAccountToken
		return ctrl.SetControllerReference(dn, sa, r.Scheme)
	})
	return err
}

func (r *DingoNodeReconciler) upsertService(
	ctx context.Context,
	dn *dingov1alpha1.DingoNode,
	desired *corev1.Service,
) error {
	svc := &corev1.Service{
		ObjectMeta: objectMeta(desired.Name, desired.Namespace),
	}
	err := createOrUpdateWithRetry(ctx, r.Client, svc, func() error {
		svc.Labels = desired.Labels
		svc.Annotations = desired.Annotations
		allocatedPorts := map[string]int32{}
		for _, p := range svc.Spec.Ports {
			allocatedPorts[p.Name] = p.NodePort
		}
		// Preserve the API-assigned cluster IP on update (immutable).
		clusterIP := svc.Spec.ClusterIP
		clusterIPs := svc.Spec.ClusterIPs
		ipFamilies := svc.Spec.IPFamilies
		ipFamilyPolicy := svc.Spec.IPFamilyPolicy
		svc.Spec = desired.Spec
		if svc.Spec.Type == corev1.ServiceTypeNodePort || svc.Spec.Type == corev1.ServiceTypeLoadBalancer {
			for i := range svc.Spec.Ports {
				if svc.Spec.Ports[i].NodePort == 0 {
					svc.Spec.Ports[i].NodePort = allocatedPorts[svc.Spec.Ports[i].Name]
				}
			}
		}
		if clusterIP != "" {
			svc.Spec.ClusterIP = clusterIP
			svc.Spec.ClusterIPs = clusterIPs
		}
		if len(ipFamilies) > 0 {
			svc.Spec.IPFamilies = ipFamilies
		}
		if ipFamilyPolicy != nil {
			svc.Spec.IPFamilyPolicy = ipFamilyPolicy
		}
		return ctrl.SetControllerReference(dn, svc, r.Scheme)
	})
	return err
}

func (r *DingoNodeReconciler) upsertConfigMap(
	ctx context.Context,
	dn *dingov1alpha1.DingoNode,
	topologyJSON string,
	peerSnapshot []byte,
) error {
	desired := resources.BuildTopologyConfigMap(dn, topologyJSON, peerSnapshot)
	cm := &corev1.ConfigMap{
		ObjectMeta: objectMeta(desired.Name, desired.Namespace),
	}
	err := createOrUpdateWithRetry(ctx, r.Client, cm, func() error {
		cm.Labels = desired.Labels
		cm.Data = desired.Data
		cm.BinaryData = desired.BinaryData
		return ctrl.SetControllerReference(dn, cm, r.Scheme)
	})
	return err
}

// upsertStatefulSet applies the node's StatefulSet. keepTemplate leaves the pod
// template of an existing StatefulSet as it is live: set while the keys Secret
// is rejected or missing, so no template change, including one from an operator
// upgrade, rolls the pod onto the rejected Secret or onto one that cannot start.
// A stopped StatefulSet whose held template would sign with a local KES key
// stays stopped; see holdsStoppedLocalSigner. It reports whether a template
// change was withheld.
func (r *DingoNodeReconciler) upsertStatefulSet(
	ctx context.Context,
	dn *dingov1alpha1.DingoNode,
	opts resources.RenderOptions,
	keepTemplate bool,
) (bool, error) {
	sts := &appsv1.StatefulSet{
		ObjectMeta: objectMeta(dn.Name, dn.Namespace),
	}
	var withheld *corev1.PodTemplateSpec
	err := createOrUpdateWithRetry(ctx, r.Client, sts, func() error {
		withheld = nil
		renderOpts := opts
		// Claim templates are immutable. Mount the data volume under the
		// template name of the StatefulSet this update is based on, so an
		// earlier stale read cannot render a mount for a claim it lacks.
		if !sts.CreationTimestamp.IsZero() &&
			len(sts.Spec.VolumeClaimTemplates) > 0 {
			renderOpts.DataVolumeName = sts.Spec.VolumeClaimTemplates[0].Name
		}
		// A held template is compared with the render, not applied. Carry the
		// live vote key state, as the keys checksum is, so the refused or
		// missing Secret alone does not count as a template change.
		if keepTemplate && !sts.CreationTimestamp.IsZero() {
			renderOpts.MountVoteKey = setsVoteKey(sts.Spec.Template)
		}
		// The agent client certificate checksum likewise: the held render
		// records the pair the live pod loaded. An image that reloads the
		// pair keeps the live value, or its absence, on every update.
		if !sts.CreationTimestamp.IsZero() &&
			(keepTemplate || resources.ReloadsSigningAgentCert(dn)) {
			renderOpts.SigningAgentCertChecksum = sts.Spec.Template.
				Annotations[resources.SigningAgentCertChecksumAnnotation]
		}
		// The keys pool and counter change only with the keys checksum, which
		// rolls the pod anyway. While the checksum stands, or the template is
		// held, the live values are kept, including their absence on a
		// template rendered before the annotation existed, so adding it
		// restarts no producer. An in-place reload carries the checksum, so it
		// keeps the counter of the bundle the pod started with.
		if live := sts.Spec.Template.Annotations; !sts.CreationTimestamp.IsZero() &&
			(keepTemplate ||
				live[resources.KeysChecksumAnnotation] == renderOpts.KeysChecksum) {
			renderOpts.KeysPool = live[resources.KeysPoolAnnotation]
			renderOpts.KeysCounter = live[resources.KeysCounterAnnotation]
		}
		desired := resources.BuildStatefulSet(dn, renderOpts)
		sts.Labels = desired.Labels
		if sts.CreationTimestamp.IsZero() {
			// Create: set the full spec, including immutable fields.
			sts.Spec = desired.Spec
			setRenderedCapability(sts, dn)
		} else {
			// Update: only mutable fields (selector, serviceName,
			// volumeClaimTemplates and podManagementPolicy are immutable).
			link, linked := desiredAgentLink(dn, renderOpts, desired)
			moves, unsure, err := r.movesToAnotherAgent(
				ctx, dn, sts, link, linked,
				desired.Spec.Template.
					Annotations[resources.PoolsConfigChecksumAnnotation],
			)
			if err != nil {
				return err
			}
			// Pods on two agents could each sign a different header for
			// one slot, so while several pods run the old agent they shrink
			// to one with the old template, and only then does the template
			// move; see movesToAnotherAgent.
			fenced := moves && !keepTemplate && runsSeveralPods(sts)
			if fenced {
				sts.Spec.Replicas = new(int32(1))
			} else if !holdsStoppedLocalSigner(dn, sts, keepTemplate) {
				if scaleUpBehindLocalSigner(dn, sts, desired) ||
					(moves || unsure) && desired.Spec.Replicas != nil &&
						*desired.Spec.Replicas > liveReplicas(sts) {
					sts.Spec.Replicas = new(liveReplicas(sts))
				} else {
					sts.Spec.Replicas = desired.Spec.Replicas
				}
			}
			switch {
			case fenced:
			case keepTemplate:
				withheld = &desired.Spec.Template
			default:
				sts.Spec.Template = desired.Spec.Template
				setRenderedCapability(sts, dn)
			}
			sts.Spec.UpdateStrategy = desired.Spec.UpdateStrategy
			sts.Spec.MinReadySeconds = desired.Spec.MinReadySeconds
			retention := desired.Spec.PersistentVolumeClaimRetentionPolicy
			sts.Spec.PersistentVolumeClaimRetentionPolicy = retention
		}
		return ctrl.SetControllerReference(dn, sts, r.Scheme)
	})
	if err != nil || withheld == nil {
		return false, err
	}
	// The live template carries server-side defaults the render lacks, so
	// compare against the render as the API server would store it.
	probe := sts.DeepCopy()
	probe.Spec.Template = *withheld
	if err := r.Update(ctx, probe, client.DryRunAll); err != nil {
		// A failed comparison cannot show that nothing is held, so report the
		// update as held.
		log.FromContext(ctx).Info(
			"unable to compare withheld pod template",
			"error", err.Error(),
		)
		return true, nil
	}
	return !equality.Semantic.DeepEqual(
		probe.Spec.Template,
		sts.Spec.Template,
	), nil
}

// replaceStaleUnreadyPod advances an OrderedReady rollout past a pod that
// cannot become Ready on its old template. It replaces at most one pod per
// reconcile and leaves ready pods to the StatefulSet controller's ordering.
func (r *DingoNodeReconciler) replaceStaleUnreadyPod(
	ctx context.Context,
	dn *dingov1alpha1.DingoNode,
) error {
	sts := &appsv1.StatefulSet{}
	if err := r.uncachedReader().Get(
		ctx,
		client.ObjectKeyFromObject(dn),
		sts,
	); err != nil {
		return fmt.Errorf("read statefulset: %w", err)
	}
	// Until the StatefulSet controller observes the applied generation,
	// UpdateRevision can predate a template change that is already creating
	// pods, so a pod from the new template would read as stale.
	if sts.Status.UpdateRevision == "" ||
		sts.Status.ObservedGeneration < sts.Generation {
		return nil
	}

	var pods corev1.PodList
	if err := r.uncachedReader().List(
		ctx,
		&pods,
		client.InNamespace(dn.Namespace),
		client.MatchingLabels{resources.NodeLabel: dn.Name},
	); err != nil {
		return fmt.Errorf("list statefulset pods: %w", err)
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		revision := pod.Labels[appsv1.StatefulSetRevisionLabel]
		if !pod.DeletionTimestamp.IsZero() ||
			!metav1.IsControlledBy(pod, sts) ||
			revision == "" || revision == sts.Status.UpdateRevision ||
			podReady(pod) {
			continue
		}
		uid := pod.UID
		// The resourceVersion precondition rejects the delete when the pod
		// changed since the list, such as becoming Ready.
		resourceVersion := pod.ResourceVersion
		if err := r.Delete(
			ctx,
			pod,
			client.Preconditions{UID: &uid, ResourceVersion: &resourceVersion},
		); err != nil {
			// The pod was already replaced, recreated, or changed since the
			// list (a precondition mismatch is a Conflict). Either way the
			// nudge is done.
			if apierrors.IsNotFound(err) || apierrors.IsConflict(err) {
				return nil
			}
			return fmt.Errorf("replace stale unready pod %s: %w", pod.Name, err)
		}
		log.FromContext(ctx).Info(
			"replacing stale unready pod",
			"pod", client.ObjectKeyFromObject(pod),
		)
		return nil
	}
	return nil
}

func podReady(pod *corev1.Pod) bool {
	for _, condition := range pod.Status.Conditions {
		if condition.Type == corev1.PodReady {
			return condition.Status == corev1.ConditionTrue
		}
	}
	return false
}

// holdsStoppedLocalSigner reports whether a stopped StatefulSet must stay at
// zero replicas: dn now signs through an agent, possibly for another pool, but
// its template is held at a render that signs with a local KES key. The fence
// judged dn by its spec, not by the pool that template runs, so restoring
// replicas could start a second forger of that pool. They return with the
// agent template.
func holdsStoppedLocalSigner(
	dn *dingov1alpha1.DingoNode,
	sts *appsv1.StatefulSet,
	keepTemplate bool,
) bool {
	return keepTemplate && resources.UsesSigningAgent(dn) &&
		sts.Spec.Replicas != nil && *sts.Spec.Replicas == 0 &&
		forgesWithLocalKES(sts.Spec.Template.Spec)
}

// scaleUpBehindLocalSigner reports whether a block producer's StatefulSet
// must stay at its live replica count rather than scale up to desired. Only
// the agent's one-header-per-slot guard makes several producer pods safe, and
// it never sees a pod that signs with a local KES key. A StatefulSet scaled up
// while it runs a local-KES template, or while a roll is unfinished, starts
// the new ordinal beside such a pod: on the agent beside the old revision, or
// on the same kes.skey when the template is held. A relay holds no key, so it
// scales at once. live is the StatefulSet as read, before desired is applied.
func scaleUpBehindLocalSigner(
	dn *dingov1alpha1.DingoNode,
	live, desired *appsv1.StatefulSet,
) bool {
	if !resources.IsBlockProducer(dn) || desired.Spec.Replicas == nil ||
		*desired.Spec.Replicas <= liveReplicas(live) {
		return false
	}
	st := live.Status
	return forgesWithLocalKES(live.Spec.Template.Spec) ||
		st.ObservedGeneration < live.Generation ||
		st.CurrentRevision != st.UpdateRevision
}

// agentLink is the agent a pod signs through: its address and server key pin,
// either of which can reach another slot guard.
type agentLink struct {
	address, pin string
}

// desiredAgentLink returns the agent a rendered pod template signs through,
// from its environment or, for a pool list, from the pool list it is rendered
// with.
func desiredAgentLink(
	dn *dingov1alpha1.DingoNode,
	opts resources.RenderOptions,
	desired *appsv1.StatefulSet,
) (agentLink, bool) {
	spec := desired.Spec.Template.Spec
	if address, pin, ok := resources.SigningAgentLink(spec); ok {
		return agentLink{address, pin}, true
	}
	if !resources.PodMountsPoolList(spec) {
		return agentLink{}, false
	}
	return poolsAgentLink(resources.PoolsConfig(dn, opts.Pools))
}

func poolsAgentLink(config string) (agentLink, bool) {
	address, pin, ok := resources.PoolsConfigAgentLink(config)
	return agentLink{address, pin}, ok
}

// movesToAnotherAgent reports whether the desired agent differs from the one
// the live pods sign through. Pods of one StatefulSet must never sign through
// two agents at once, since each could sign a different header for a slot.
// Moving takes one pod, so the template is held while several pods run, and
// scaling up waits for the roll like any other.
//
// A pool-list pod reads its agent from the pool list ConfigMap at startup, so
// that ConfigMap shows what the pods run only while its checksum is the live
// template's; reconcilePoolKeys holds it with the template. When it is ahead,
// unsure is set and no pod is added beside the roll. A ConfigMap ahead because
// a StatefulSet update failed after writing it says nothing of the live
// agent, so unless it is the pool list being rendered (rendered is its
// checksum), moves is set too: the pool list and the template stay held while
// several pods run. The ConfigMap a reconcile has just written is the
// rendered one, which keeps an ordinary pool-list change from shrinking pods.
func (r *DingoNodeReconciler) movesToAnotherAgent(
	ctx context.Context,
	dn *dingov1alpha1.DingoNode,
	live *appsv1.StatefulSet,
	desired agentLink,
	linked bool,
	rendered string,
) (moves, unsure bool, err error) {
	if !linked {
		return false, false, nil
	}
	spec := live.Spec.Template.Spec
	if address, pin, ok := resources.SigningAgentLink(spec); ok {
		return agentLink{address, pin} != desired, false, nil
	}
	if !resources.PodMountsPoolList(spec) {
		return false, false, nil
	}
	cm := &corev1.ConfigMap{}
	key := client.ObjectKey{
		Name: resources.PoolsConfigMapName(dn), Namespace: dn.Namespace,
	}
	if err := r.Get(ctx, key, cm); err != nil {
		if apierrors.IsNotFound(err) {
			return true, true, nil
		}
		return false, false, fmt.Errorf("read pools configmap: %w", err)
	}
	config := cm.Data[resources.PoolsConfigKey]
	unknown := checksum(config) != rendered
	if checksum(config) != live.Spec.Template.
		Annotations[resources.PoolsConfigChecksumAnnotation] {
		return unknown, true, nil
	}
	link, ok := poolsAgentLink(config)
	if !ok {
		return unknown, true, nil
	}
	return link != desired, false, nil
}

// runsSeveralPods reports whether a StatefulSet asks for or still has more
// than one pod.
func runsSeveralPods(sts *appsv1.StatefulSet) bool {
	return liveReplicas(sts) > 1 || sts.Status.Replicas > 1
}

// liveReplicas is the replica count a StatefulSet runs, at least one: a nil
// count defaults to one, and a stopped one restarts with one pod.
func liveReplicas(sts *appsv1.StatefulSet) int32 {
	if sts.Spec.Replicas == nil {
		return 1
	}
	return max(*sts.Spec.Replicas, 1)
}

// setsVoteKey reports whether a pod template sets the vote key variable.
func setsVoteKey(tmpl corev1.PodTemplateSpec) bool {
	for _, c := range tmpl.Spec.Containers {
		for _, e := range c.Env {
			if e.Name == resources.VoteKeyEnv {
				return true
			}
		}
	}
	return false
}

func (r *DingoNodeReconciler) upsertPDB(
	ctx context.Context,
	dn *dingov1alpha1.DingoNode,
) error {
	desired := resources.BuildPodDisruptionBudget(dn)
	pdb := &policyv1.PodDisruptionBudget{
		ObjectMeta: objectMeta(desired.Name, desired.Namespace),
	}
	err := createOrUpdateWithRetry(ctx, r.Client, pdb, func() error {
		pdb.Labels = desired.Labels
		if pdb.CreationTimestamp.IsZero() {
			pdb.Spec = desired.Spec
		} else {
			// The selector is immutable once set.
			pdb.Spec.MinAvailable = desired.Spec.MinAvailable
		}
		return ctrl.SetControllerReference(dn, pdb, r.Scheme)
	})
	return err
}

// deletePDB removes the block producer's PodDisruptionBudget once it is
// disabled. Only a budget this node controls is deleted.
func (r *DingoNodeReconciler) deletePDB(
	ctx context.Context,
	dn *dingov1alpha1.DingoNode,
) error {
	pdb := &policyv1.PodDisruptionBudget{}
	key := client.ObjectKey{Name: dn.Name, Namespace: dn.Namespace}
	if err := r.Get(ctx, key, pdb); err != nil {
		return client.IgnoreNotFound(err)
	}
	if !metav1.IsControlledBy(pdb, dn) {
		return nil
	}
	return client.IgnoreNotFound(r.Delete(ctx, pdb))
}

func (r *DingoNodeReconciler) upsertNetworkPolicy(
	ctx context.Context,
	dn *dingov1alpha1.DingoNode,
	desired *networkingv1.NetworkPolicy,
) error {
	np := &networkingv1.NetworkPolicy{
		ObjectMeta: objectMeta(desired.Name, desired.Namespace),
	}
	err := createOrUpdateWithRetry(ctx, r.Client, np, func() error {
		np.Labels = desired.Labels
		np.Spec = desired.Spec
		return ctrl.SetControllerReference(dn, np, r.Scheme)
	})
	return err
}

func (r *DingoNodeReconciler) upsertPodMonitor(
	ctx context.Context,
	dn *dingov1alpha1.DingoNode,
) error {
	desired := resources.BuildPodMonitor(dn)
	pm := &unstructured.Unstructured{}
	pm.SetGroupVersionKind(resources.PodMonitorGVK)
	pm.SetName(dn.Name)
	pm.SetNamespace(dn.Namespace)
	err := createOrUpdateWithRetry(ctx, r.Client, pm, func() error {
		pm.SetLabels(desired.GetLabels())
		if pm.Object == nil {
			pm.Object = make(map[string]any)
		}
		pm.Object["spec"] = desired.Object["spec"]
		return ctrl.SetControllerReference(dn, pm, r.Scheme)
	})
	return err
}

// dataVolumeName returns the data claim template name for the node's
// StatefulSet, or "" to use the default. Claim templates are immutable, so an
// existing StatefulSet keeps its name. Without one, claims retained from an
// earlier StatefulSet decide it: dingo-data when any exist, as the dingo chart
// creates them, else data, as earlier operator versions did.
//
// Kubernetes binds a claim template to an existing PVC by name without
// checking its labels, so a retained claim under the selected name that is not
// labelled with the node's network would mount another network's database.
// Such a claim is refused rather than skipped.
func (r *DingoNodeReconciler) dataVolumeName(
	ctx context.Context,
	dn *dingov1alpha1.DingoNode,
) (string, error) {
	sts := &appsv1.StatefulSet{}
	err := r.Get(ctx, client.ObjectKey{
		Name:      dn.Name,
		Namespace: dn.Namespace,
	}, sts)
	if err == nil {
		if len(sts.Spec.VolumeClaimTemplates) == 0 {
			return "", nil
		}
		return sts.Spec.VolumeClaimTemplates[0].Name, nil
	}
	if !apierrors.IsNotFound(err) {
		return "", fmt.Errorf("read statefulset: %w", err)
	}
	claims := &corev1.PersistentVolumeClaimList{}
	if err := r.List(ctx, claims, client.InNamespace(dn.Namespace)); err != nil {
		return "", fmt.Errorf("list data claims: %w", err)
	}
	matched := map[string]bool{}
	foreign := map[string]string{}
	for i := range claims.Items {
		pvc := &claims.Items[i]
		for _, template := range []string{
			resources.DefaultDataVolumeName, legacyDataVolumeName,
		} {
			if _, ok := claimOrdinal(pvc.Name, template, dn.Name); !ok {
				continue
			}
			if pvc.Labels["cardano_network"] == dn.Spec.Network {
				matched[template] = true
			} else if _, seen := foreign[template]; !seen {
				foreign[template] = pvc.Name
			}
		}
	}
	selected := resources.DefaultDataVolumeName
	if !matched[selected] && matched[legacyDataVolumeName] {
		selected = legacyDataVolumeName
	}
	if name, ok := foreign[selected]; ok {
		return "", fmt.Errorf(
			"retained claim %s is not labelled cardano_network=%s and would be mounted as this node's data volume",
			name, dn.Spec.Network,
		)
	}
	if selected == resources.DefaultDataVolumeName && !matched[selected] {
		return "", nil
	}
	return selected, nil
}
