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
	"fmt"
	"maps"
	"strings"

	dingov1alpha1 "github.com/blinklabs-io/dingo-operator/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	policyv1 "k8s.io/api/policy/v1"
	apivalidation "k8s.io/apimachinery/pkg/api/validation"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

// PDBEnabled reports whether a block producer gets its PodDisruptionBudget.
// It is on unless spec.blockProducer.podDisruptionBudget.enabled is false.
func PDBEnabled(dn *dingov1alpha1.DingoNode) bool {
	bp := dn.Spec.BlockProducer
	if bp == nil || bp.PodDisruptionBudget.Enabled == nil {
		return true
	}
	return *bp.PodDisruptionBudget.Enabled
}

// BuildPodDisruptionBudget keeps at least one node available during voluntary
// disruptions. A block producer with one pod cannot be evicted voluntarily, as
// that would leave no forger; with several, all but one may be evicted at a
// time.
func BuildPodDisruptionBudget(
	dn *dingov1alpha1.DingoNode,
) *policyv1.PodDisruptionBudget {
	minAvailable := intstr.FromInt32(1)
	return &policyv1.PodDisruptionBudget{
		ObjectMeta: metav1.ObjectMeta{
			Name:      dn.Name,
			Namespace: dn.Namespace,
			Labels:    Labels(dn),
		},
		Spec: policyv1.PodDisruptionBudgetSpec{
			MinAvailable: &minAvailable,
			Selector: &metav1.LabelSelector{
				MatchLabels: SelectorLabels(dn),
			},
		},
	}
}

// NodeToClientAccessLabel opts a client into a managed block producer's
// node-to-client port. It must be set on the client's pod, and — when the
// client runs in another namespace — on that namespace as well.
//
// This label is the *only* way in. Nothing carries it by default, so the
// default posture is unchanged: NtC stays closed. It is named for what it
// grants because granting it is not a formality. Node-to-client is a far
// heavier interface than a metrics scrape — arbitrary ledger-state queries,
// transaction submission and mempool inspection against a forging node — so it
// is opt-in per client rather than allowed namespace-wide the way metrics
// scraping is, and it is not implied by any other relationship to the node.
const NodeToClientAccessLabel = "dingo.blinklabs.io/node-to-client"

// NodeToClientAccessAllowed is the only value NodeToClientAccessLabel honours.
// An explicit value (rather than mere presence) keeps the grant readable in
// `kubectl get pods --show-labels` and leaves room for future values.
const NodeToClientAccessAllowed = "allowed"

// MetricsAccessLabel grants a client access to block-producer metrics. Clients
// in another namespace must label both their pod and namespace.
const MetricsAccessLabel = "dingo.blinklabs.io/metrics"

// BuildNetworkPolicy restricts inbound traffic to managed nodes. Relays accept
// node-to-node traffic on the relay port and metrics only from labelled clients.
// Block producers additionally limit node-to-node ingress to declared relays.
// A node of either role admits node-to-client only from opted-in clients, and
// only while NodeToClientEnabled reports it on.
// Egress is left open so the node can reach DNS, peers, and Mithril aggregators.
func BuildNetworkPolicy(
	dn *dingov1alpha1.DingoNode,
) *networkingv1.NetworkPolicy {
	tcp := corev1.ProtocolTCP
	metricsPort := intstr.FromInt32(portMetrics)

	metricsIngress := networkingv1.NetworkPolicyIngressRule{
		From: labelledClientPeers(MetricsAccessLabel),
		Ports: []networkingv1.NetworkPolicyPort{
			{Protocol: &tcp, Port: &metricsPort},
		},
	}

	var ingress []networkingv1.NetworkPolicyIngressRule
	relayPeers := relayIngressPeers(dn)
	if !IsBlockProducer(dn) || len(relayPeers) > 0 {
		// Peering grants only node-to-node traffic. It never grants access to
		// the separate node-to-client listener.
		relayPort := intstr.FromInt32(RelayPort(dn))
		ingress = append(ingress, networkingv1.NetworkPolicyIngressRule{
			From: relayPeers,
			Ports: []networkingv1.NetworkPolicyPort{{
				Protocol: &tcp,
				Port:     &relayPort,
			}},
		})
	}
	// Only open the port the node is actually serving. Emitting this rule
	// unconditionally would let a hand-set CARDANO_PRIVATE_BIND_ADDR expose NtC
	// to labelled peers while the operator, which keys off the spec field, never
	// queries it — policy and listener disagreeing in the direction that grants
	// access.
	if NodeToClientEnabled(dn) {
		ingress = append(ingress, nodeToClientIngress(tcp))
	}
	for _, listener := range apiListeners(dn) {
		if listener.port == 0 {
			continue
		}
		peers := apiIngressPeers(dn, listener.name)
		port := intstr.FromInt32(listener.port)
		ingress = append(
			ingress,
			networkingv1.NetworkPolicyIngressRule{
				From: peers,
				Ports: []networkingv1.NetworkPolicyPort{
					{Protocol: &tcp, Port: &port},
				},
			},
		)
	}
	ingress = append(ingress, metricsIngress)

	return &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{
			Name:      dn.Name,
			Namespace: dn.Namespace,
			Labels:    Labels(dn),
		},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{MatchLabels: SelectorLabels(dn)},
			PolicyTypes: []networkingv1.PolicyType{
				networkingv1.PolicyTypeIngress,
				networkingv1.PolicyTypeEgress,
			},
			Ingress: ingress,
			Egress: []networkingv1.NetworkPolicyEgressRule{
				{},
			}, // allow all egress
		},
	}
}

// apiIngressPeers returns the sources allowed to reach one API listener.
// Bark has its own peers, so granting the other APIs never opens its
// management services.
func apiIngressPeers(
	dn *dingov1alpha1.DingoNode,
	listener string,
) []networkingv1.NetworkPolicyPeer {
	label := APIAccessLabel
	var custom []networkingv1.NetworkPolicyPeer
	if a := dn.Spec.APIs; a != nil {
		c := &dingov1alpha1.APISpec{}
		a.DeepCopyInto(c)
		custom = c.IngressFrom
		if listener == "bark" {
			custom = c.BarkIngressFrom
		}
	}
	if listener == "bark" {
		label = BarkAccessLabel
	}
	if len(custom) > 0 {
		return custom
	}
	return labelledClientPeers(label)
}

// relayIngressPeers returns the sources allowed to reach the node-to-node
// listener. An empty result deliberately has different meanings at the call
// site: relays accept all sources, while block producers emit no relay rule.
func relayIngressPeers(
	dn *dingov1alpha1.DingoNode,
) []networkingv1.NetworkPolicyPeer {
	relay := &dingov1alpha1.RelayServiceSpec{}
	dn.Spec.RelayService.DeepCopyInto(relay)
	peers := relay.IngressFrom

	if !IsBlockProducer(dn) || len(dn.Spec.Topology.RelayRefs) == 0 {
		return peers
	}

	peerSelector := metav1.LabelSelector{
		MatchExpressions: []metav1.LabelSelectorRequirement{
			{
				Key:      NodeLabel,
				Operator: metav1.LabelSelectorOpIn,
				Values:   append([]string(nil), dn.Spec.Topology.RelayRefs...),
			},
		},
	}
	return append(
		[]networkingv1.NetworkPolicyPeer{{PodSelector: &peerSelector}},
		peers...,
	)
}

// nodeToClientIngress allows the node-to-client port from clients that have
// explicitly opted in with NodeToClientAccessLabel, and is the only rule that
// opens that port. With no such client in the cluster it matches nothing, so it
// does not widen the default posture.
//
// Two peers, deliberately asymmetric. Within the node's own namespace the pod
// label alone is enough: whoever can label a pod there is already inside the
// blast radius. From any other namespace both the pod *and* its namespace must
// carry the label — the two selectors in a single peer are ANDed — so a tenant
// cannot reach a block producer in someone else's namespace just by labelling
// their own pod. A cluster-scoped controller (this operator, dingoctl, an SPO's
// own tooling) is granted access by labelling its pod and its namespace, with
// no operator-specific exception in this policy.
func nodeToClientIngress(
	tcp corev1.Protocol,
) networkingv1.NetworkPolicyIngressRule {
	port := intstr.FromInt32(PortNodeToClient)
	return networkingv1.NetworkPolicyIngressRule{
		From: labelledClientPeers(NodeToClientAccessLabel),
		Ports: []networkingv1.NetworkPolicyPort{
			{Protocol: &tcp, Port: &port},
		},
	}
}

func labelledClientPeers(label string) []networkingv1.NetworkPolicyPeer {
	// A fresh selector per field: sharing one pointer across three selector
	// fields would make any later mutation of one silently change the others.
	allowed := func() *metav1.LabelSelector {
		return &metav1.LabelSelector{
			MatchLabels: map[string]string{
				label: NodeToClientAccessAllowed,
			},
		}
	}
	return []networkingv1.NetworkPolicyPeer{
		{PodSelector: allowed()},
		{
			NamespaceSelector: allowed(),
			PodSelector:       allowed(),
		},
	}
}

// BuildServiceAccount constructs the per-node ServiceAccount referenced by the
// StatefulSet pod template. Automount is disabled: a Dingo node needs no API
// access. Its annotations are a copy of spec.serviceAccountAnnotations.
func BuildServiceAccount(dn *dingov1alpha1.DingoNode) *corev1.ServiceAccount {
	return &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{
			Name:        dn.Name,
			Namespace:   dn.Namespace,
			Labels:      Labels(dn),
			Annotations: maps.Clone(dn.Spec.ServiceAccountAnnotations),
		},
		AutomountServiceAccountToken: new(false),
	}
}

// ValidateServiceAccountAnnotations rejects spec.serviceAccountAnnotations
// that Kubernetes would refuse on the ServiceAccount (an invalid key, or more
// than 256 KiB in all), and keys under dingo.blinklabs.io/, which belong to
// the operator.
func ValidateServiceAccountAnnotations(dn *dingov1alpha1.DingoNode) error {
	annotations := dn.Spec.ServiceAccountAnnotations
	fld := field.NewPath("spec", "serviceAccountAnnotations")
	if errs := apivalidation.ValidateAnnotations(
		annotations, fld,
	); len(errs) > 0 {
		return errs.ToAggregate()
	}
	for _, key := range sortedKeys(annotations) {
		if strings.HasPrefix(strings.ToLower(key), "dingo.blinklabs.io/") {
			return fmt.Errorf(
				"serviceAccountAnnotations key %q is reserved for the operator",
				key,
			)
		}
	}
	return nil
}
