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
	"net"
	"slices"

	dingov1alpha1 "github.com/blinklabs-io/dingo-operator/api/v1alpha1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// CertificateGVK is cert-manager's Certificate. The operator builds it
// unstructured so cert-manager stays an optional install, not a dependency.
var CertificateGVK = schema.GroupVersionKind{
	Group:   "cert-manager.io",
	Version: "v1",
	Kind:    "Certificate",
}

// NewCertificate returns an empty unstructured Certificate to read into.
func NewCertificate() *unstructured.Unstructured {
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(CertificateGVK)
	return u
}

// CertificateSpec is the cert-manager Certificate spec the operator owns.
type CertificateSpec struct {
	SecretName  string
	CommonName  string
	DNSNames    []string
	IPAddresses []string
	Usages      []string
	IssuerRef   dingov1alpha1.CertManagerIssuerRef
	Duration    string
	RenewBefore string
}

// Map returns the spec as unstructured content. The key is ECDSA P-256 and
// is replaced on every renewal. A client certificate carries its common name
// alone as its subject, which Dingo requires to authorize it by that name.
func (s CertificateSpec) Map() map[string]any {
	kind, group := s.IssuerRef.Kind, s.IssuerRef.Group
	if kind == "" {
		kind = "ClusterIssuer"
	}
	if group == "" {
		group = "cert-manager.io"
	}
	spec := map[string]any{
		"secretName": s.SecretName,
		"issuerRef": map[string]any{
			"name": s.IssuerRef.Name, "kind": kind, "group": group,
		},
		"usages": toAny(s.Usages),
		"privateKey": map[string]any{
			"algorithm":      "ECDSA",
			"size":           int64(256),
			"rotationPolicy": "Always",
		},
	}
	if s.CommonName != "" {
		spec["commonName"] = s.CommonName
	}
	if len(s.DNSNames) > 0 {
		spec["dnsNames"] = toAny(s.DNSNames)
	}
	if len(s.IPAddresses) > 0 {
		spec["ipAddresses"] = toAny(s.IPAddresses)
	}
	if s.Duration != "" {
		spec["duration"] = s.Duration
	}
	if s.RenewBefore != "" {
		spec["renewBefore"] = s.RenewBefore
	}
	return spec
}

func appendNew(list []string, v string) []string {
	if slices.Contains(list, v) {
		return list
	}
	return append(list, v)
}

func toAny(values []string) []any {
	out := make([]any, len(values))
	for i, v := range values {
		out[i] = v
	}
	return out
}

// BarkServerCertificate returns the server certificate Bark serves, for the
// names in-cluster clients dial, the client Service and each pod, and the
// extra names of barkTLS. IP addresses are rendered in canonical form, as
// cert-manager reads them back from the issued certificate to compare.
func BarkServerCertificate(dn *dingov1alpha1.DingoNode) CertificateSpec {
	ns, headless := dn.Namespace, HeadlessServiceName(dn)
	names := []string{
		dn.Name,
		dn.Name + "." + ns + ".svc",
		dn.Name + "." + ns + ".svc.cluster.local",
		headless + "." + ns + ".svc",
		headless + "." + ns + ".svc.cluster.local",
		"*." + headless + "." + ns + ".svc.cluster.local",
	}
	var ips []string
	if t := barkTLS(dn); t != nil {
		for _, name := range t.ExtraDNSNames {
			names = appendNew(names, name)
		}
		for _, s := range t.ExtraIPAddresses {
			if ip := net.ParseIP(s); ip != nil {
				ips = appendNew(ips, ip.String())
			}
		}
	}
	return CertificateSpec{
		SecretName:  BarkServerSecretName(dn),
		DNSNames:    names,
		IPAddresses: ips,
		Usages:      []string{"digital signature", "server auth"},
		IssuerRef:   barkIssuerRef(dn),
	}
}

// BarkOperatorClientCertificate returns the client certificate the operator
// presents to the node's Bark.
func BarkOperatorClientCertificate(
	dn *dingov1alpha1.DingoNode,
) CertificateSpec {
	return CertificateSpec{
		SecretName: BarkOperatorClientCertificateName(dn),
		CommonName: BarkOperatorCommonName(dn),
		Usages:     []string{"digital signature", "client auth"},
		IssuerRef:  barkIssuerRef(dn),
	}
}

func barkIssuerRef(
	dn *dingov1alpha1.DingoNode,
) dingov1alpha1.CertManagerIssuerRef {
	if ref := BarkIssuer(dn); ref != nil {
		return *ref
	}
	return dingov1alpha1.CertManagerIssuerRef{}
}

// DingoClientCertificate returns the client certificate a DingoClient
// requests. Call only with spec.certManager set.
func DingoClientCertificate(dc *dingov1alpha1.DingoClient) CertificateSpec {
	cm := dc.Spec.CertManager
	spec := CertificateSpec{
		SecretName: cm.SecretName,
		CommonName: DingoClientCommonName(dc),
		Usages:     []string{"digital signature", "client auth"},
		IssuerRef:  cm.IssuerRef,
	}
	if cm.Duration != nil {
		spec.Duration = cm.Duration.Duration.String()
	}
	if cm.RenewBefore != nil {
		spec.RenewBefore = cm.RenewBefore.Duration.String()
	}
	return spec
}
