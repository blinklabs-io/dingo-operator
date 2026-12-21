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
	"errors"
	"fmt"
	"slices"
	"strconv"

	dingov1alpha1 "github.com/blinklabs-io/dingo-operator/api/v1alpha1"
	"github.com/blinklabs-io/dingo-operator/internal/opcert"
	"github.com/blinklabs-io/dingo-operator/internal/resources"
	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/common"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// forgerHeldError refuses a block producer its keys. Any other error from
// forgerHeld is a failed lookup, which must neither halt a running forger nor
// admit a new one. halt is false when the only evidence is a workload no live
// DingoNode accounts for, or a claim from another namespace not backed by the
// pool's keys: anyone who may create a pod can forge one, so it may keep a
// producer from starting or its template from rolling, but must not scale a
// running one to zero. forgerHeld still halts a producer so refused whose held
// template would stage another pool's keys (restagesOtherPool).
type forgerHeldError struct {
	msg  string
	halt bool
}

func (e *forgerHeldError) Error() string { return e.msg }

func heldf(format string, a ...any) error {
	return &forgerHeldError{msg: fmt.Sprintf(format, a...), halt: true}
}

// unverifiedHeldf refuses without halting; see forgerHeldError.
func unverifiedHeldf(format string, a ...any) error {
	return &forgerHeldError{msg: fmt.Sprintf(format, a...)}
}

// manualStep is appended to a refusal of a producer the operator may not stop
// on the other's claim: nothing it can verify shows which of the two holds
// custody, so it stops neither and an operator must stop one. Listing both
// namespaces is offered only for one party's own namespaces: a listed
// namespace's older DingoNode may stop producers in every other listed one.
func manualStep(backed bool) string {
	if backed {
		return ""
	}
	return "; the operator cannot verify which of the two producers holds " +
		"custody of the keys and stops neither: stop one of the producers, " +
		"or, if one party controls both namespaces, list both in the " +
		"operator's --forger-fence-namespaces"
}

// trustedPair reports whether one authority controls both namespaces: the
// same namespace's users, or the cluster admin, who lists namespaces that may
// fence each other. A pool ID, being public, never makes a pair trusted.
func (r *DingoNodeReconciler) trustedPair(a, b string) bool {
	return a == b ||
		(slices.Contains(r.FenceNamespaces, a) &&
			slices.Contains(r.FenceNamespaces, b))
}

// workloadState is what a workload proves about the keys it runs.
type workloadState int

const (
	workloadDown workloadState = iota
	// workloadUnverified runs, but nothing ties it to the DingoNode: it only
	// has the DingoNode's name or name label.
	workloadUnverified
	// workloadVerified is the StatefulSet the DingoNode controls, by UID, or
	// a pod that StatefulSet controls.
	workloadVerified
)

// forgerIdentity is what makes two block producers the same forger: a pool
// (from poolId, from the cold key in the delivered opcert, or recorded on the
// pod that staged the keys) or a keys Secret. checksum is the keys Secret's
// keys checksum, compared against what a pod recorded when it staged its keys.
// keyed lists the pools whose keys the Secret holds: a pool ID and an opcert
// are public, a KES signing key bound to an opcert is not.
//
// Pools are public and one cold key can register the same pool ID on several
// networks, so a shared pool makes one forger only on the same network; see
// networkKey. A shared keys Secret is one forger whatever network each node
// names: the Secret is the keys.
type forgerIdentity struct {
	pools     []string
	keyed     []string
	namespace string
	// secrets are the keys Secrets of the node: one, or one per pool of a
	// pool list.
	secrets  []string
	checksum string
	network  string
}

// backedBy reports whether b's claim on a's keys may halt a. A writer in a's
// namespace can scale a's StatefulSet directly, so any shared identity counts
// there. Across namespaces only b's custody of a pool a names counts: anyone
// may copy a pool ID, or an opcert from a block header, into a DingoNode.
func (a forgerIdentity) backedBy(b forgerIdentity) bool {
	if a.namespace == b.namespace {
		return true
	}
	if !sameNetwork(a.network, b.network) {
		return false
	}
	for _, p := range b.keyed {
		if slices.Contains(a.pools, p) {
			return true
		}
	}
	return false
}

// sharedWith describes what a and b share, or returns "" when they are
// different forgers.
func (a forgerIdentity) sharedWith(b forgerIdentity) string {
	if sameNetwork(a.network, b.network) {
		for _, p := range a.pools {
			if slices.Contains(b.pools, p) {
				return "pool " + p
			}
		}
	}
	if a.namespace == b.namespace {
		for _, s := range a.secrets {
			if s != "" && slices.Contains(b.secrets, s) {
				return fmt.Sprintf("keys Secret %q", s)
			}
		}
	}
	return ""
}

// keysPoolID returns the pool the keys Secret's opcert belongs to, and the
// Secret's keys checksum: a copy of the same bundle under another Secret name
// still hashes to the same cold key, which poolId (optional) does not reveal.
// keyed reports whether the Secret also holds the KES signing key that opcert
// certifies. An absent Secret yields "" for both, and one without a parseable
// opcert "" for the pool. A failed read is an error, since treating it as "no
// pool" would admit a copy of the keys.
func (r *DingoNodeReconciler) keysPoolID(
	ctx context.Context,
	namespace, secretName string,
) (pool, sum string, keyed bool, err error) {
	if r.APIReader == nil || secretName == "" {
		return "", "", false, nil
	}
	secret := &corev1.Secret{}
	key := types.NamespacedName{Name: secretName, Namespace: namespace}
	if err := r.APIReader.Get(ctx, key, secret); err != nil {
		if apierrors.IsNotFound(err) {
			return "", "", false, nil
		}
		return "", "", false, fmt.Errorf("read keys Secret %s: %w", key, err)
	}
	pool = opCertPoolID(secret.Data)
	return pool, keysChecksum(secret), pool != "" && holdsKESKey(secret.Data),
		nil
}

// holdsKESKey reports whether a keys Secret's opcert is signed by its cold key
// and certifies the KES signing key beside it, the key a forger signs with.
func holdsKESKey(data map[string][]byte) bool {
	cert, _, err := opCertFile(data)
	if err != nil || cert == nil {
		return false
	}
	oc, coldVkey, err := opcert.Parse(cert)
	if err != nil {
		return holdsPostQuantumKESKey(data)
	}
	if ledger.VerifyOpCertSignature(oc, coldVkey) != nil {
		return false
	}
	kesRaw, err := checkKeyEnvelope(
		data[keyFileKES], keyFileKES, kesEnvelopeTypePrefix,
	)
	return err == nil && checkKESBinding(kesRaw, oc.KesVkey) == nil
}

// opCertPoolID returns the pool of the opcert in a keys Secret's data, or ""
// when there is no parseable opcert. A post-quantum bundle has no opcert the
// operator can parse, so it returns the bundle's key identity instead; see
// postQuantumKeyIdentity.
func opCertPoolID(data map[string][]byte) string {
	cert, _, err := opCertFile(data)
	if err != nil || cert == nil {
		return ""
	}
	_, coldVkey, err := opcert.Parse(cert)
	if err != nil {
		return postQuantumKeyIdentity(data)
	}
	return common.Blake2b224Hash(coldVkey).String()
}

func (r *DingoNodeReconciler) nodeIdentity(
	ctx context.Context,
	dn *dingov1alpha1.DingoNode,
) (forgerIdentity, error) {
	id := forgerIdentity{namespace: dn.Namespace, network: networkKey(dn)}
	bp := dn.Spec.BlockProducer
	if bp != nil && len(bp.Pools) > 0 {
		// Every listed pool is claimed, a pool left out of the pod for its
		// keys included: dropping it must not free the pool for another node
		// while the Secret and the spec still name it. The spec's claims come
		// first, so a failed Secret read still returns all of them.
		for _, p := range bp.Pools {
			if pool := normalizedPoolID(p.PoolID); pool != "" {
				id.pools = append(id.pools, pool)
			}
			id.secrets = append(id.secrets, p.Keys.SecretRef)
		}
		for _, p := range bp.Pools {
			pool, _, keyed, err := r.keysPoolID(
				ctx, id.namespace, p.Keys.SecretRef,
			)
			if err != nil {
				return id, err
			}
			if pool != "" {
				id.pools = append(id.pools, pool)
			}
			if keyed {
				id.keyed = append(id.keyed, pool)
			}
		}
		return id, nil
	}
	if bp != nil {
		id.secrets = []string{bp.Keys.SecretRef}
		if p := normalizedPoolID(bp.PoolID); p != "" {
			id.pools = append(id.pools, p)
		}
	}
	var secret string
	if len(id.secrets) > 0 {
		secret = id.secrets[0]
	}
	p, sum, keyed, err := r.keysPoolID(ctx, id.namespace, secret)
	if err != nil {
		return id, err
	}
	if p != "" {
		id.pools = append(id.pools, p)
	}
	if keyed {
		id.keyed = append(id.keyed, p)
	}
	id.checksum = sum
	return id, nil
}

// forgesWithLocalKES reports whether a pod spec mounts block producer keys,
// one Secret or one per pool, without signing through an agent.
func forgesWithLocalKES(spec corev1.PodSpec) bool {
	return len(resources.KeysSecretNames(spec)) > 0 &&
		!resources.PodSignsThroughAgent(spec)
}

// forgerHeld returns an error when dn may not run its keys yet: an older live
// block producer holds them (by spec, or by the cold key in the Secret), or a
// newer one or a DingoNode that is gone or being deleted still runs them. The
// DingoNode going away does not stop its pod; the StatefulSet and pod outlive
// it through garbage collection and the termination grace period.
//
// A refusal that may not halt dn still halts it when dn's held template would
// start a pod on another pool's keys; see restagesOtherPool.
func (r *DingoNodeReconciler) forgerHeld(
	ctx context.Context,
	dn *dingov1alpha1.DingoNode,
	all []dingov1alpha1.DingoNode,
) error {
	if err := forgerConflict(dn, all); err != nil {
		return err
	}
	mine, err := r.nodeIdentity(ctx, dn)
	if err != nil {
		return err
	}
	err = r.heldBy(ctx, dn, all, mine)
	held, ok := errors.AsType[*forgerHeldError](err)
	if !ok || held.halt {
		return err
	}
	restages, rerr := r.restagesOtherPool(ctx, dn)
	if rerr != nil {
		return rerr
	}
	held.halt = restages
	return held
}

// heldBy is forgerHeld for a dn no older DingoNode refuses by spec alone.
func (r *DingoNodeReconciler) heldBy(
	ctx context.Context,
	dn *dingov1alpha1.DingoNode,
	all []dingov1alpha1.DingoNode,
	mine forgerIdentity,
) error {
	// A refusal that may not halt dn must not hide a later one that does:
	// the order of all is arbitrary, and a third node naming a public pool ID
	// would otherwise keep the newer of a trusted pair running.
	var unverified error
	for i := range all {
		o := &all[i]
		if !o.DeletionTimestamp.IsZero() {
			continue
		}
		if client.ObjectKeyFromObject(o) == client.ObjectKeyFromObject(dn) ||
			!resources.IsBlockProducer(o) {
			continue
		}
		theirs, err := r.nodeIdentity(ctx, o)
		if err != nil {
			// A denied read is a limit of the operator's current permissions,
			// not proof the node never ran: fail closed while its workload
			// runs, and otherwise compare only its poolId and Secret name.
			// Failing on every denial would stall all block producers on one
			// unreadable namespace.
			if !apierrors.IsForbidden(err) {
				return err
			}
			up, uerr := r.workloadUp(ctx, o)
			if uerr != nil {
				return uerr
			}
			if up != workloadDown {
				return err
			}
		}
		what := mine.sharedWith(theirs)
		if what == "" {
			continue
		}
		// Without custody of the keys, a node in another namespace holds dn
		// back but does not halt it.
		backed := mine.backedBy(theirs) ||
			r.trustedPair(mine.namespace, theirs.namespace)
		// An older node whose spec fails validation is not reconciled, so it
		// keeps the pool only while the workload it already has runs.
		if forgerOutranks(o, dn) && validateSpec(o) == nil {
			if backed {
				return heldf(
					"block producer %s/%s already forges with the same %s; "+
						"only one DingoNode may stage a pool's keys",
					o.Namespace, o.Name, what,
				)
			}
			if unverified == nil {
				unverified = unverifiedHeldf(
					"block producer %s/%s already forges with the same %s; "+
						"only one DingoNode may stage a pool's keys%s",
					o.Namespace, o.Name, what, manualStep(backed),
				)
			}
			continue
		}
		// In a trusted pair a newer o that is valid is fenced when it
		// reconciles, so a dn that already runs keeps running rather than
		// being halted by o; a dn that is not up still waits.
		if validateSpec(o) == nil &&
			r.trustedPair(mine.namespace, theirs.namespace) {
			// Only dn's own StatefulSet shows that it runs: a pod that merely
			// carries its name label must not start it beside o.
			if own, err := r.workloadUp(ctx, dn); err != nil {
				return err
			} else if own == workloadVerified {
				continue
			}
		}
		// o is refused and halts itself, or is invalid and keeps only the
		// workload it has, so this cannot wait forever; until its pod is gone
		// it still forges.
		up, err := r.workloadUp(ctx, o)
		if err != nil {
			return err
		}
		if up == workloadDown {
			continue
		}
		if up == workloadVerified && backed {
			return heldf(
				"block producer %s/%s still runs with the same %s; waiting "+
					"for it to stop",
				o.Namespace, o.Name, what,
			)
		}
		if unverified == nil {
			unverified = unverifiedHeldf(
				"block producer %s/%s still runs with the same %s; waiting "+
					"for it to stop%s",
				o.Namespace, o.Name, what, manualStep(backed),
			)
		}
	}
	if unverified != nil {
		return unverified
	}
	return r.orphanForger(ctx, dn, mine)
}

// workloadUp reports whether o's StatefulSet wants a replica or any of its
// pods has not finished, and whether that workload verifies as o's: the
// StatefulSet o controls, or a pod that StatefulSet controls. One that only
// has o's name, or a pod that only carries its name label, is unverified.
// Controller references are set by whoever creates the object, so a verified
// workload shows only that its creator may write in o's namespace.
func (r *DingoNodeReconciler) workloadUp(
	ctx context.Context,
	o *dingov1alpha1.DingoNode,
) (workloadState, error) {
	state := workloadDown
	sts := &appsv1.StatefulSet{}
	err := r.uncachedReader().Get(ctx, client.ObjectKeyFromObject(o), sts)
	owned := false
	switch {
	case err == nil:
		owned = metav1.IsControlledBy(sts, o)
		if sts.Spec.Replicas == nil || *sts.Spec.Replicas > 0 {
			if owned {
				return workloadVerified, nil
			}
			state = workloadUnverified
		}
	case !apierrors.IsNotFound(err):
		return workloadDown, fmt.Errorf("read statefulset %s/%s: %w",
			o.Namespace, o.Name, err)
	}
	var pods corev1.PodList
	if err := r.uncachedReader().List(ctx, &pods,
		client.InNamespace(o.Namespace),
		client.MatchingLabels{resources.NodeLabel: o.Name},
	); err != nil {
		return workloadDown, fmt.Errorf("list pods of %s/%s: %w",
			o.Namespace, o.Name, err)
	}
	for i := range pods.Items {
		p := &pods.Items[i]
		if !podRunning(p) {
			continue
		}
		if owned && metav1.IsControlledBy(p, sts) {
			return workloadVerified, nil
		}
		state = workloadUnverified
	}
	return state, nil
}

// uncachedReader reads workloads for the fence from the API server: no
// cluster-wide Pod informer is held, and a StatefulSet the cache has not seen
// yet must not read as stopped.
func (r *DingoNodeReconciler) uncachedReader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

func podRunning(p *corev1.Pod) bool {
	return p.Status.Phase != corev1.PodSucceeded &&
		p.Status.Phase != corev1.PodFailed
}

// orphanForger returns an error when any block-producer workload other than
// dn's own still runs keys dn shares, whatever DingoNode now carries its name:
// a name reused by a relay or another pool does not own the old pod. A
// StatefulSet at zero replicas with no pods is down. Live block producers that
// share dn's keys were already decided by forgerHeld, so this finds workloads
// they no longer account for, and the workload of a newer producer of a
// trusted pair that dn, already running, outranks; that one is fenced when it
// reconciles. Such a workload refuses without halting, except as
// restagesOtherPool decides: a running dn was admitted when none held its
// keys, and none of this is proof the operator started it.
func (r *DingoNodeReconciler) orphanForger(
	ctx context.Context,
	dn *dingov1alpha1.DingoNode,
	mine forgerIdentity,
) error {
	own, err := r.ownStatefulSet(ctx, dn)
	if err != nil {
		return err
	}
	selector := client.MatchingLabels{
		"app.kubernetes.io/managed-by": resources.ManagedByName,
		"app.kubernetes.io/component":  resources.ComponentBlockProducer,
	}
	var sets appsv1.StatefulSetList
	if err := r.uncachedReader().List(ctx, &sets, selector); err != nil {
		return fmt.Errorf("list block producer StatefulSets: %w", err)
	}
	for i := range sets.Items {
		s := &sets.Items[i]
		if s.Spec.Replicas != nil && *s.Spec.Replicas == 0 {
			continue
		}
		// A pod a template starts stages the Secret as it is then, so only
		// a pod can have staged a pool its Secret no longer shows.
		if ownedBy(s, own) {
			continue
		}
		if _, err := r.orphanHolds(
			ctx, mine, "StatefulSet", s.Namespace, s.Name,
			s.Spec.Template.Annotations, "", s.Spec.Template.Spec,
		); err != nil {
			return err
		}
	}

	var pods corev1.PodList
	if err := r.uncachedReader().List(ctx, &pods, selector); err != nil {
		return fmt.Errorf("list block producer pods: %w", err)
	}
	var unknown *corev1.Pod
	for i := range pods.Items {
		p := &pods.Items[i]
		// A pod is dn's own only when the StatefulSet dn controls controls
		// it: its labels are copied by whoever creates it.
		if !podRunning(p) || ownedBy(p, own) {
			continue
		}
		u, err := r.orphanHolds(
			ctx, mine, "pod", p.Namespace, p.Name, p.Annotations,
			p.Annotations[resources.KeysChecksumAnnotation], p.Spec,
		)
		if err != nil {
			return err
		}
		if u && unknown == nil {
			unknown = p
		}
	}
	if unknown == nil {
		return nil
	}
	rolls, err := r.rollsPastUnknownPool(ctx, dn, mine)
	if err != nil || rolls {
		return err
	}
	return unverifiedHeldf(
		"pod %s/%s of another block producer staged keys its keys Secret no "+
			"longer holds, for a pool recorded nowhere; waiting for it to stop",
		unknown.Namespace, unknown.Name,
	)
}

// ownStatefulSet returns the StatefulSet dn controls, or nil when there is
// none: a StatefulSet that only has dn's name is not dn's workload.
func (r *DingoNodeReconciler) ownStatefulSet(
	ctx context.Context,
	dn *dingov1alpha1.DingoNode,
) (*appsv1.StatefulSet, error) {
	sts := &appsv1.StatefulSet{}
	if err := r.uncachedReader().Get(
		ctx, client.ObjectKeyFromObject(dn), sts,
	); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("read statefulset %s/%s: %w",
			dn.Namespace, dn.Name, err)
	}
	if !metav1.IsControlledBy(sts, dn) {
		return nil, nil
	}
	return sts, nil
}

// ownedBy reports whether obj is own, the StatefulSet a DingoNode controls,
// or a pod own controls by UID.
func ownedBy(obj client.Object, own *appsv1.StatefulSet) bool {
	if own == nil || obj.GetNamespace() != own.Namespace {
		return false
	}
	if _, ok := obj.(*appsv1.StatefulSet); ok {
		return obj.GetName() == own.Name
	}
	ref := metav1.GetControllerOf(obj)
	return ref != nil && ref.Kind == "StatefulSet" && ref.Name == own.Name &&
		ref.UID == own.UID
}

// restagesOtherPool reports whether the StatefulSet dn controls would start a
// pod on keys for a pool its template was not rendered for. A refused
// producer's template is held, but it mounts the keys Secret by name, so a pod
// recreated after a node failure or eviction copies what the Secret holds
// then, whatever another producer still forges: neither holding reconciliation
// nor a PodDisruptionBudget prevents that. Keys equal to the template's, or
// for the pool the template records, as after a KES rotation, start no new
// forger. A template that records no pool cannot show its keys' pool, so new
// keys halt it. A missing keys Secret fails the pod's volume mount.
func (r *DingoNodeReconciler) restagesOtherPool(
	ctx context.Context,
	dn *dingov1alpha1.DingoNode,
) (bool, error) {
	sts, err := r.ownStatefulSet(ctx, dn)
	if err != nil || sts == nil {
		return false, err
	}
	if sts.Spec.Replicas != nil && *sts.Spec.Replicas == 0 {
		return false, nil
	}
	tmpl := sts.Spec.Template
	secret, ok := resources.KeysSecretName(tmpl.Spec)
	if !ok {
		return r.restagesOtherPoolOfList(ctx, sts)
	}
	pool, sum, _, err := r.keysPoolID(ctx, sts.Namespace, secret)
	if err != nil || sum == "" {
		return false, err
	}
	if sum == tmpl.Annotations[resources.KeysChecksumAnnotation] {
		return false, nil
	}
	staged := normalizedPoolID(tmpl.Annotations[resources.KeysPoolAnnotation])
	return staged == "" || staged != pool, nil
}

// restagesOtherPoolOfList is restagesOtherPool for a template of a pool list:
// it mounts one Secret per pool, in pool ID order, and records the pools it
// was rendered for. A Secret that now holds another pool's opcert would have a
// recreated pod forge for that pool, since Dingo takes the pool from the
// opcert. A template whose record does not match its Secrets cannot show which
// pools it stages.
func (r *DingoNodeReconciler) restagesOtherPoolOfList(
	ctx context.Context,
	sts *appsv1.StatefulSet,
) (bool, error) {
	secrets := resources.KeysSecretNames(sts.Spec.Template.Spec)
	if len(secrets) == 0 {
		return false, nil
	}
	staged := resources.SplitKeysPools(
		sts.Spec.Template.Annotations[resources.KeysPoolAnnotation],
	)
	if len(staged) != len(secrets) {
		return true, nil
	}
	for i, secret := range secrets {
		pool, sum, _, err := r.keysPoolID(ctx, sts.Namespace, secret)
		if err != nil {
			return false, err
		}
		if sum != "" && normalizedPoolID(staged[i]) != pool {
			return true, nil
		}
	}
	return false, nil
}

// rollsPastUnknownPool reports whether dn may proceed while another producer's
// pod of unknown staged pool runs. dn must already run a pod controlled by the
// StatefulSet dn controls, and each such pod must have staged the pool dn's
// keys now name, so the roll is the same forger's, as for a KES rotation. A
// pod of dn's that is itself of unknown pool does not qualify: the other pod
// may have staged the pool dn's keys now name, and dn's roll would then start
// a second forger of it. Two such producers hold each other; each whose keys
// moved to another pool is halted (restagesOtherPool), and the first whose
// rival pod stops rolls. A pool-list node's pod must have staged every pool
// the node lists: a pool new to it may be the one the other pod forges.
func (r *DingoNodeReconciler) rollsPastUnknownPool(
	ctx context.Context,
	dn *dingov1alpha1.DingoNode,
	mine forgerIdentity,
) (bool, error) {
	sts := &appsv1.StatefulSet{}
	if err := r.uncachedReader().Get(
		ctx, client.ObjectKeyFromObject(dn), sts,
	); err != nil {
		return false, client.IgnoreNotFound(err)
	}
	if !metav1.IsControlledBy(sts, dn) {
		return false, nil
	}
	var pods corev1.PodList
	if err := r.uncachedReader().List(ctx, &pods,
		client.InNamespace(dn.Namespace),
		client.MatchingLabels{resources.NodeLabel: dn.Name},
	); err != nil {
		return false, fmt.Errorf("list pods of %s/%s: %w",
			dn.Namespace, dn.Name, err)
	}
	runs := false
	for i := range pods.Items {
		p := &pods.Items[i]
		if !podRunning(p) || !metav1.IsControlledBy(p, sts) {
			continue
		}
		runs = true
		if recorded := resources.SplitKeysPools(
			p.Annotations[resources.KeysPoolAnnotation],
		); len(recorded) > 0 {
			staged := make([]string, 0, len(recorded))
			for _, pool := range recorded {
				pool = normalizedPoolID(pool)
				if !slices.Contains(mine.pools, pool) {
					return false, nil
				}
				staged = append(staged, pool)
			}
			if resources.UsesPoolList(dn) {
				for _, pool := range poolIDs(dn.Spec.BlockProducer) {
					if !slices.Contains(staged, pool) {
						return false, nil
					}
				}
			}
			continue
		}
		// An unannotated pod names its pool only by the keys checksum it
		// recorded: equal to the Secret's, it staged the bundle dn has now.
		sum := p.Annotations[resources.KeysChecksumAnnotation]
		if sum == "" || sum != mine.checksum {
			return false, nil
		}
	}
	return runs, nil
}

// orphanHolds returns an error when another producer's workload holds keys
// mine shares. A pod keeps the keys its init container copied until it stops,
// whatever its Secret now holds, so the pool recorded on it when it was created
// counts as well as the Secret's current one. A template rendered before that
// record existed gains it only at its next keys change; until then its pods are
// judged by their Secret, and by stagedSum, the keys checksum the pod recorded:
// equal to mine's, it staged the same bundle. Such a pod's Secret names its
// pool only while stagedSum equals the Secret's checksum; otherwise unknown is
// true, since the pod may still forge a pool recorded nowhere. A pod that
// recorded no checksum started from a template rendered before its keys were
// first accepted, and is judged by its Secret.
// A pod holds a pool only on the network its dingo container's env names; see
// podNetwork.
func (r *DingoNodeReconciler) orphanHolds(
	ctx context.Context,
	mine forgerIdentity,
	kind, namespace, name string,
	annotations map[string]string,
	stagedSum string,
	spec corev1.PodSpec,
) (unknown bool, err error) {
	secrets := resources.KeysSecretNames(spec)
	if len(secrets) == 0 {
		return false, nil
	}
	theirs := forgerIdentity{
		namespace: namespace,
		secrets:   secrets,
		network:   podNetwork(spec),
	}
	recorded := resources.SplitKeysPools(
		annotations[resources.KeysPoolAnnotation],
	)
	for _, pool := range recorded {
		theirs.pools = append(theirs.pools, normalizedPoolID(pool))
	}
	var sum string
	for _, secret := range secrets {
		p, secretSum, _, err := r.keysPoolID(ctx, namespace, secret)
		if err != nil {
			return false, err
		}
		if p != "" {
			theirs.pools = append(theirs.pools, p)
		}
		// Only a single-pool pod is judged by its Secret's checksum.
		if len(secrets) == 1 {
			sum = secretSum
		}
	}
	what := mine.sharedWith(theirs)
	if what == "" && stagedSum != "" && stagedSum == mine.checksum &&
		sameNetwork(mine.network, theirs.network) {
		what = "keys bundle"
	}
	if what == "" {
		return len(recorded) == 0 && stagedSum != "" && stagedSum != sum &&
			sameNetwork(mine.network, theirs.network), nil
	}
	return false, unverifiedHeldf(
		"%s %s/%s of another block producer still holds the same %s; "+
			"waiting for it to stop",
		kind, namespace, name, what,
	)
}

// networkKey is the network a DingoNode's Dingo runs on, from the environment
// the operator renders for it, spec.environment overrides included: Dingo takes
// its network from that environment, not from spec.network.
func networkKey(dn *dingov1alpha1.DingoNode) string {
	return envNetwork(resources.BuildEnv(dn, resources.RenderOptions{}), false)
}

// podNetwork is the network a pod spec or template runs Dingo on, from the
// environment of its dingo container. Container env is fixed when the pod is
// created, unlike annotations. A container that takes env from elsewhere
// (envFrom), or sets a command or arguments (Dingo's --network and
// --network-magic flags override env), can set the network where it cannot be
// read, so it is unknown. The operator renders neither.
func podNetwork(spec corev1.PodSpec) string {
	c, ok := resources.DingoContainer(spec)
	if !ok || len(c.Command) > 0 || len(c.Args) > 0 {
		return ""
	}
	return envNetwork(c.Env, len(c.EnvFrom) > 0)
}

// envNetwork resolves the network identity of an env list as Dingo does:
// CARDANO_NETWORK_MAGIC when it is a plain, non-zero integer, parsed as Dingo
// parses it (a Go integer literal, so "010" is 8), otherwise the
// magic of a known CARDANO_NETWORK name. Named and custom networks with one
// magic are one network, and two magics are two. "" means unknown: a
// valueFrom, an unparseable magic, an unknown name, no network, or envFrom. It
// matches every network, so an unknown network can never separate two forgers.
// A name with no known magic is not compared by name: it could be the same
// network under a spelling this operator does not know.
func envNetwork(env []corev1.EnvVar, envFrom bool) string {
	if envFrom {
		return ""
	}
	var magic, name *corev1.EnvVar
	for i := range env {
		switch env[i].Name {
		case "CARDANO_NETWORK_MAGIC":
			magic = &env[i]
		case "CARDANO_NETWORK":
			name = &env[i]
		}
	}
	if magic != nil {
		if magic.ValueFrom != nil {
			return ""
		}
		if magic.Value != "" {
			m, err := strconv.ParseUint(magic.Value, 0, 32)
			if err != nil {
				return ""
			}
			if m != 0 {
				return "magic:" + strconv.FormatUint(m, 10)
			}
		}
	}
	if name == nil || name.ValueFrom != nil {
		return ""
	}
	if n, ok := ouroboros.NetworkByName(name.Value); ok {
		return "magic:" + strconv.FormatUint(uint64(n.NetworkMagic), 10)
	}
	return ""
}

// sameNetwork reports whether two network keys may name one network. Only two
// known, different networks separate forgers; an unknown one matches any.
func sameNetwork(a, b string) bool {
	return a == "" || b == "" || a == b
}
