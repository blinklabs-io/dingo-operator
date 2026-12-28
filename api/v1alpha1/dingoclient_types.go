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

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// DingoClientSpec authorizes one client certificate identity on the
// protected Bark services of the DingoNodes it selects.
// +kubebuilder:validation:XValidation:rule="has(self.nodeSelector) || (has(self.nodeRefs) && size(self.nodeRefs) > 0)",message="set nodeSelector or nodeRefs"
// +kubebuilder:validation:XValidation:rule="!has(self.certManager) || !has(self.certificateFingerprints) || size(self.certificateFingerprints) == 0 || has(self.commonName)",message="certManager requires commonName when certificateFingerprints is set"
type DingoClientSpec struct {
	// NodeSelector selects DingoNodes of this namespace by label.
	// +optional
	NodeSelector *metav1.LabelSelector `json:"nodeSelector,omitempty"`
	// NodeRefs names DingoNodes of this namespace.
	// +listType=set
	// +optional
	NodeRefs []string `json:"nodeRefs,omitempty"`
	// CommonName is the client certificate's common name, which must be its
	// whole subject. Defaults to <namespace>/<name> of the DingoClient unless
	// certificateFingerprints is set; set it when that exceeds 64 characters.
	// Nodes that trust the same client CA share one space of common names,
	// barkTLS.operatorClient.commonName included, so keep it unique across
	// them. Names starting with system: are reserved for the operator, and
	// the operator's common name on any DingoNode of the namespace is refused.
	// +kubebuilder:validation:MaxLength=64
	// +kubebuilder:validation:Pattern=`^[^,$\s]([^,$\r\n]*[^,$\s])?$`
	// +kubebuilder:validation:XValidation:rule="!self.startsWith('system:')",message="the system: prefix is reserved"
	// +optional
	CommonName string `json:"commonName,omitempty"`
	// CertificateFingerprints pins client certificates by the hex SHA-256 of
	// their DER encoding, colons optional.
	// +kubebuilder:validation:items:Pattern=`^([0-9A-Fa-f]{2}:?){31}[0-9A-Fa-f]{2}$`
	// +optional
	CertificateFingerprints []string `json:"certificateFingerprints,omitempty"`
	// Services lists the protected Bark services this client may call.
	// +kubebuilder:validation:MinItems=1
	// +listType=set
	Services []BarkProtectedService `json:"services"`
	// CertManager has the operator request the client certificate from
	// cert-manager.
	// +optional
	CertManager *DingoClientCertManagerSpec `json:"certManager,omitempty"`
}

// DingoClientCertManagerSpec requests a client certificate for the
// DingoClient's common name from cert-manager.
type DingoClientCertManagerSpec struct {
	// SecretName receives the certificate and key.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	SecretName string `json:"secretName"`
	// IssuerRef should be the issuer of barkTLS.clientsCA.
	IssuerRef CertManagerIssuerRef `json:"issuerRef"`
	// +optional
	Duration *metav1.Duration `json:"duration,omitempty"`
	// +optional
	RenewBefore *metav1.Duration `json:"renewBefore,omitempty"`
}

// DingoClientStatus reports where the client is authorized.
type DingoClientStatus struct {
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// MatchedNodes are the DingoNodes that authorize this client on at least
	// one of its services.
	// +optional
	MatchedNodes []string `json:"matchedNodes,omitempty"`
	// CertificateSecretName is the Secret cert-manager writes, when
	// certManager is set.
	// +optional
	CertificateSecretName string `json:"certificateSecretName,omitempty"`
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=dc,categories=cardano
// +kubebuilder:printcolumn:name="CommonName",type=string,JSONPath=`.spec.commonName`
// +kubebuilder:printcolumn:name="Services",type=string,JSONPath=`.spec.services`
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// DingoClient is the Schema for the dingoclients API.
type DingoClient struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   DingoClientSpec   `json:"spec,omitempty"`
	Status DingoClientStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// DingoClientList contains a list of DingoClient.
type DingoClientList struct {
	metav1.TypeMeta `              json:",inline"`
	metav1.ListMeta `              json:"metadata,omitempty"`
	Items           []DingoClient `json:"items"`
}
