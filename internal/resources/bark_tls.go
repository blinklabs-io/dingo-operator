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
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"net"
	"slices"
	"strings"
	"unicode"

	dingov1alpha1 "github.com/blinklabs-io/dingo-operator/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/validation"
)

const (
	barkTLSVolume      = "bark-tls"
	barkTLSPath        = "/var/run/dingo-bark-tls"
	barkClientCAVolume = "bark-client-ca"
	barkClientCAPath   = "/var/run/dingo-bark-client-ca"
	// BarkCAKey is the key of a CA bundle that names none, and of the merged
	// client CA ConfigMap.
	BarkCAKey = "ca.crt"
	// DefaultBarkOperatorCommonName is the operator's client certificate
	// common name unless barkTLS.operatorClient.commonName sets one.
	DefaultBarkOperatorCommonName = "system:dingo-operator"
	// MinBarkTLSVersion is the first Dingo release that reads Bark's dedicated
	// TLS key pair and per-service client common name allowlists. Dingo
	// ignores environment variables it does not know, so an older image
	// would serve every protected service to anonymous callers. It is also
	// the first release of ReloadsSigningAgentCert: one Dingo change
	// (blinklabs-io/dingo#8390) brought both.
	MinBarkTLSVersion = "0.104.0"
	minBarkTLSMinor   = 104
	maxCommonNameLen  = 64
)

// The variables barkTLS renders. Reserved only while barkTLS is set, so a
// node that sets Bark's fingerprint lists itself keeps doing so.
const (
	barkTLSCertEnv        = "DINGO_BARK_TLS_CERT_FILE_PATH"
	barkTLSKeyEnv         = "DINGO_BARK_TLS_KEY_FILE_PATH"
	barkClientCAEnv       = "DINGO_BARK_CLIENT_CA_FILE_PATH"
	barkLifecycleEnv      = "DINGO_BARK_LIFECYCLE_ENABLED"
	barkEventEnv          = "DINGO_BARK_EVENT_ENABLED"
	barkEventPublishEnv   = "DINGO_BARK_EVENT_PUBLISH_ENABLED"
	barkDatabaseCNEnv     = "DINGO_BARK_OPERATOR_CLIENT_COMMON_NAMES"
	barkDatabaseFPEnv     = "DINGO_BARK_OPERATOR_CERTIFICATE_FINGERPRINTS"
	barkLifecycleCNEnv    = "DINGO_BARK_LIFECYCLE_OPERATOR_CLIENT_COMMON_NAMES"
	barkLifecycleFPEnv    = "DINGO_BARK_LIFECYCLE_OPERATOR_CERTIFICATE_FINGERPRINTS"
	barkEventPublishCNEnv = "DINGO_BARK_EVENT_PUBLISH_OPERATOR_CLIENT_COMMON_NAMES"
	barkEventPublishFPEnv = "DINGO_BARK_EVENT_PUBLISH_OPERATOR_CERTIFICATE_FINGERPRINTS"
	barkSecretMode        = int32(0o440)
	barkConfigMapMode     = int32(0o444)
)

var barkTLSManagedEnv = []string{
	barkTLSCertEnv, barkTLSKeyEnv, barkClientCAEnv,
	barkLifecycleEnv, barkEventEnv, barkEventPublishEnv,
	barkDatabaseCNEnv, barkDatabaseFPEnv,
	barkLifecycleCNEnv, barkLifecycleFPEnv,
	barkEventPublishCNEnv, barkEventPublishFPEnv,
}

// BarkTLSRenderOptions are the resolved inputs of Bark's TLS settings.
type BarkTLSRenderOptions struct {
	// ServerSecretName is the TLS Secret Bark serves.
	ServerSecretName string
	// ClientCA mounts the client CA bundle; nil without one.
	ClientCA *BarkClientCASource
	// The authorized principals of each protected service, sorted and
	// without duplicates. An unprotected service has none.
	DatabaseCNs              []string
	DatabaseFingerprints     []string
	LifecycleCNs             []string
	LifecycleFingerprints    []string
	EventPublishCNs          []string
	EventPublishFingerprints []string
}

// BarkClientCASource is the ConfigMap or Secret mounted as Bark's client CA.
type BarkClientCASource struct {
	ConfigMapName string
	SecretName    string
	Key           string
}

// BarkClientIdentity is one DingoClient's principal, as it applies to a node.
type BarkClientIdentity struct {
	CommonName   string
	Fingerprints []string
	Services     []dingov1alpha1.BarkProtectedService
}

func barkTLS(dn *dingov1alpha1.DingoNode) *dingov1alpha1.BarkTLSSpec {
	if dn.Spec.APIs == nil {
		return nil
	}
	return dn.Spec.APIs.BarkTLS
}

// UsesBarkTLS reports whether spec.apis.barkTLS is set.
func UsesBarkTLS(dn *dingov1alpha1.DingoNode) bool {
	return barkTLS(dn) != nil
}

// BarkOperatorCommonName returns the common name the operator is authorized
// by on the node's protected Bark services.
func BarkOperatorCommonName(dn *dingov1alpha1.DingoNode) string {
	if t := barkTLS(dn); t != nil && t.OperatorClient != nil &&
		t.OperatorClient.CommonName != "" {
		return t.OperatorClient.CommonName
	}
	return DefaultBarkOperatorCommonName
}

// BarkIssuer returns barkTLS.clusterCA.issuerRef, or nil.
func BarkIssuer(
	dn *dingov1alpha1.DingoNode,
) *dingov1alpha1.CertManagerIssuerRef {
	if t := barkTLS(dn); t != nil && t.ClusterCA != nil {
		return t.ClusterCA.IssuerRef
	}
	return nil
}

// BarkServerSecretName returns the TLS Secret Bark serves.
func BarkServerSecretName(dn *dingov1alpha1.DingoNode) string {
	t := barkTLS(dn)
	if t == nil {
		return ""
	}
	if t.ServerSecretRef != "" {
		return t.ServerSecretRef
	}
	return dn.Name + "-bark-tls"
}

// BarkServerCertificateName is the cert-manager Certificate the operator
// requests Bark's server certificate with.
func BarkServerCertificateName(dn *dingov1alpha1.DingoNode) string {
	return dn.Name + "-bark-tls"
}

// BarkOperatorClientCertificateName is the cert-manager Certificate, and
// Secret, of the operator's client certificate when it requests one.
func BarkOperatorClientCertificateName(dn *dingov1alpha1.DingoNode) string {
	return dn.Name + "-bark-operator-client-tls"
}

// BarkRequestsOperatorClientCert reports whether the operator requests its
// own client certificate from the cluster CA's issuer.
func BarkRequestsOperatorClientCert(dn *dingov1alpha1.DingoNode) bool {
	t := barkTLS(dn)
	if t == nil || t.ClusterCA == nil || t.ClusterCA.IssuerRef == nil {
		return false
	}
	return t.OperatorClient == nil || t.OperatorClient.ClientCertSecretRef == ""
}

// BarkOperatorClientSecretName returns the Secret the operator presents to
// the node's Bark, or "" when it has none.
func BarkOperatorClientSecretName(dn *dingov1alpha1.DingoNode) string {
	t := barkTLS(dn)
	if t == nil {
		return ""
	}
	if t.OperatorClient != nil && t.OperatorClient.ClientCertSecretRef != "" {
		return t.OperatorClient.ClientCertSecretRef
	}
	if BarkRequestsOperatorClientCert(dn) {
		return BarkOperatorClientCertificateName(dn)
	}
	return ""
}

// BarkClientCAConfigMapName is the ConfigMap the operator merges two client
// CA bundles into.
func BarkClientCAConfigMapName(dn *dingov1alpha1.DingoNode) string {
	return dn.Name + "-bark-client-ca"
}

// BarkCABundles returns the configured client CA bundles, cluster CA first.
func BarkCABundles(dn *dingov1alpha1.DingoNode) []*dingov1alpha1.CABundleRef {
	t := barkTLS(dn)
	if t == nil {
		return nil
	}
	var out []*dingov1alpha1.CABundleRef
	for _, ca := range []*dingov1alpha1.BarkCASpec{t.ClusterCA, t.ClientsCA} {
		if ca != nil && ca.CABundle != nil {
			out = append(out, ca.CABundle)
		}
	}
	return out
}

// BarkClusterCABundle returns barkTLS.clusterCA.caBundle, or nil.
func BarkClusterCABundle(
	dn *dingov1alpha1.DingoNode,
) *dingov1alpha1.CABundleRef {
	if t := barkTLS(dn); t != nil && t.ClusterCA != nil {
		return t.ClusterCA.CABundle
	}
	return nil
}

// BarkMergesClientCA reports whether the client CA is the merged ConfigMap.
func BarkMergesClientCA(dn *dingov1alpha1.DingoNode) bool {
	return len(BarkCABundles(dn)) > 1
}

// CABundleKey returns the bundle's key, defaulting to ca.crt.
func CABundleKey(ref *dingov1alpha1.CABundleRef) string {
	if ref.Key != "" {
		return ref.Key
	}
	return BarkCAKey
}

// BarkProtectedServices returns the services that admit only authorized
// client certificates.
func BarkProtectedServices(
	dn *dingov1alpha1.DingoNode,
) []dingov1alpha1.BarkProtectedService {
	t := barkTLS(dn)
	if t == nil || len(BarkCABundles(dn)) == 0 {
		return nil
	}
	if len(t.ProtectServices) > 0 {
		return slices.Clone(t.ProtectServices)
	}
	out := []dingov1alpha1.BarkProtectedService{
		dingov1alpha1.BarkServiceDatabase,
	}
	if t.LifecycleEnabled {
		out = append(out, dingov1alpha1.BarkServiceLifecycle)
	}
	if t.EventPublishEnabled {
		out = append(out, dingov1alpha1.BarkServiceEventPublish)
	}
	return out
}

// ResolveBarkTLS returns the render options for the node's Bark TLS from the
// identities of the DingoClients that select it, or nil without barkTLS.
// The operator's common name is authorized on every protected service, so a
// protected service's lists are never empty: Dingo serves a service whose
// lists are both empty to anonymous callers.
func ResolveBarkTLS(
	dn *dingov1alpha1.DingoNode,
	clients []BarkClientIdentity,
) *BarkTLSRenderOptions {
	if barkTLS(dn) == nil {
		return nil
	}
	out := &BarkTLSRenderOptions{ServerSecretName: BarkServerSecretName(dn)}
	bundles := BarkCABundles(dn)
	switch {
	case len(bundles) > 1:
		out.ClientCA = &BarkClientCASource{
			ConfigMapName: BarkClientCAConfigMapName(dn),
			Key:           BarkCAKey,
		}
	case len(bundles) == 1:
		out.ClientCA = &BarkClientCASource{
			ConfigMapName: bundles[0].ConfigMapName,
			SecretName:    bundles[0].SecretName,
			Key:           CABundleKey(bundles[0]),
		}
	}
	operatorCN := BarkOperatorCommonName(dn)
	for _, svc := range BarkProtectedServices(dn) {
		cns := map[string]bool{operatorCN: true}
		fps := map[string]bool{}
		for _, c := range clients {
			if !slices.Contains(c.Services, svc) {
				continue
			}
			if c.CommonName != "" {
				cns[c.CommonName] = true
			}
			for _, fp := range c.Fingerprints {
				if n, err := NormalizeBarkFingerprint(fp); err == nil {
					fps[n] = true
				}
			}
		}
		cnList := slices.Sorted(maps.Keys(cns))
		fpList := slices.Sorted(maps.Keys(fps))
		switch svc {
		case dingov1alpha1.BarkServiceDatabase:
			out.DatabaseCNs, out.DatabaseFingerprints = cnList, fpList
		case dingov1alpha1.BarkServiceLifecycle:
			out.LifecycleCNs, out.LifecycleFingerprints = cnList, fpList
		case dingov1alpha1.BarkServiceEventPublish:
			out.EventPublishCNs, out.EventPublishFingerprints = cnList, fpList
		}
	}
	return out
}

// NormalizeBarkFingerprint returns a hex SHA-256 certificate fingerprint in
// the lowercase form without colons that Dingo compares.
func NormalizeBarkFingerprint(fp string) (string, error) {
	s := strings.ReplaceAll(strings.TrimSpace(fp), ":", "")
	b, err := hex.DecodeString(s)
	if err != nil || len(b) != 32 {
		return "", fmt.Errorf(
			"%q is not a hex SHA-256 fingerprint (64 hex characters)", fp,
		)
	}
	return hex.EncodeToString(b), nil
}

// ValidateBarkCommonName checks a common name Bark is to authorize. Dingo
// trims each listed name and splits the variable on commas, and the kubelet
// expands $(NAME) in a container's environment values, which could copy
// another service's list into this one, so none of them may change what is
// authorized.
func ValidateBarkCommonName(field, cn string) error {
	switch {
	case cn == "":
		return fmt.Errorf("%s must not be empty", field)
	case len(cn) > maxCommonNameLen:
		return fmt.Errorf(
			"%s must be at most %d characters", field, maxCommonNameLen,
		)
	case strings.TrimSpace(cn) != cn:
		return fmt.Errorf(
			"%s must not start or end with whitespace", field,
		)
	case strings.ContainsRune(cn, ','):
		return fmt.Errorf("%s must not contain a comma", field)
	case strings.ContainsRune(cn, '$'):
		return fmt.Errorf("%s must not contain '$'", field)
	case strings.IndexFunc(cn, unicode.IsControl) >= 0:
		return fmt.Errorf(
			"%s must not contain control characters", field,
		)
	}
	return nil
}

// SupportsBarkTLS reports whether the selected image reads barkTLS's
// settings. Unlike SupportsTracing, an image whose version cannot be
// determined is refused: an image that ignores the common name lists leaves
// the protected services open. That includes a digest without a
// capabilityVersion, whatever its tag says: the digest selects the image. A
// digest embedded in the tag selects it too, so such a tag is refused.
func SupportsBarkTLS(dn *dingov1alpha1.DingoNode) bool {
	img := dn.Spec.Image
	if strings.ContainsRune(img.Tag, '@') ||
		img.Digest != "" && img.CapabilityVersion == "" {
		return false
	}
	major, minor, _, ok := canonicalImageVersion(dn)
	return ok && (major > 0 || minor >= minBarkTLSMinor)
}

// ReloadsSigningAgentCert reports whether the selected image reads a renewed
// signing agent client certificate from its mount for the next session, so a
// renewal needs no pod roll. An image whose version cannot be determined is
// taken to read the pair at startup only, so a renewal keeps rolling it.
func ReloadsSigningAgentCert(dn *dingov1alpha1.DingoNode) bool {
	return SupportsBarkTLS(dn)
}

// DingoClientCommonName returns the common name a DingoClient authorizes, or
// "" when it pins fingerprints only. The default carries the namespace: nodes
// of several namespaces can trust one client CA, where a bare name would let
// a client of one namespace pass for its namesake in another.
func DingoClientCommonName(dc *dingov1alpha1.DingoClient) string {
	if dc.Spec.CommonName != "" {
		return dc.Spec.CommonName
	}
	if len(dc.Spec.CertificateFingerprints) > 0 {
		return ""
	}
	if dc.Namespace == "" {
		return dc.Name
	}
	return dc.Namespace + "/" + dc.Name
}

// ValidateDingoClient checks what the CRD schema cannot.
func ValidateDingoClient(dc *dingov1alpha1.DingoClient) error {
	if dc.Spec.NodeSelector == nil && len(dc.Spec.NodeRefs) == 0 {
		return errors.New("set spec.nodeSelector or spec.nodeRefs")
	}
	if dc.Spec.NodeSelector != nil {
		if _, err := metav1.LabelSelectorAsSelector(
			dc.Spec.NodeSelector,
		); err != nil {
			return fmt.Errorf("spec.nodeSelector: %w", err)
		}
	}
	if len(dc.Spec.Services) == 0 {
		return errors.New("spec.services must list at least one service")
	}
	for _, s := range dc.Spec.Services {
		switch s {
		case dingov1alpha1.BarkServiceDatabase,
			dingov1alpha1.BarkServiceLifecycle,
			dingov1alpha1.BarkServiceEventPublish:
		default:
			return fmt.Errorf("spec.services: unknown service %q", s)
		}
	}
	cn := DingoClientCommonName(dc)
	if cn != "" {
		if err := ValidateBarkCommonName("commonName", cn); err != nil {
			if dc.Spec.CommonName == "" {
				return fmt.Errorf(
					"default %w; set spec.commonName explicitly", err,
				)
			}
			return err
		}
		if strings.HasPrefix(cn, "system:") {
			return errors.New(
				"commonName: the system: prefix is reserved for the operator",
			)
		}
	}
	for i, fp := range dc.Spec.CertificateFingerprints {
		if _, err := NormalizeBarkFingerprint(fp); err != nil {
			return fmt.Errorf("spec.certificateFingerprints[%d]: %w", i, err)
		}
	}
	if cm := dc.Spec.CertManager; cm != nil {
		if cn == "" {
			return errors.New("spec.certManager requires a commonName")
		}
		if cm.SecretName == "" || cm.IssuerRef.Name == "" {
			return errors.New(
				"spec.certManager requires secretName and issuerRef.name",
			)
		}
	}
	return nil
}

// DingoClientSelects reports whether the DingoClient selects the node, by
// name or by its labels with the operator's labels over them.
func DingoClientSelects(
	dc *dingov1alpha1.DingoClient,
	dn *dingov1alpha1.DingoNode,
) bool {
	if dc.Namespace != dn.Namespace {
		return false
	}
	if slices.Contains(dc.Spec.NodeRefs, dn.Name) {
		return true
	}
	if dc.Spec.NodeSelector == nil {
		return false
	}
	sel, err := metav1.LabelSelectorAsSelector(dc.Spec.NodeSelector)
	if err != nil {
		return false
	}
	set := labels.Set{}
	maps.Copy(set, dn.Labels)
	maps.Copy(set, Labels(dn))
	return sel.Matches(set)
}

// BarkClientIdentityFor returns the DingoClient's identity on the node, and
// false when it authorizes nothing there: it is invalid or being deleted,
// does not select the node, takes the operator's common name, or names no
// service the node protects.
func BarkClientIdentityFor(
	dc *dingov1alpha1.DingoClient,
	dn *dingov1alpha1.DingoNode,
) (BarkClientIdentity, bool) {
	if !dc.DeletionTimestamp.IsZero() || ValidateDingoClient(dc) != nil ||
		!DingoClientSelects(dc, dn) {
		return BarkClientIdentity{}, false
	}
	cn := DingoClientCommonName(dc)
	if cn == BarkOperatorCommonName(dn) {
		return BarkClientIdentity{}, false
	}
	protected := BarkProtectedServices(dn)
	var services []dingov1alpha1.BarkProtectedService
	for _, s := range dc.Spec.Services {
		if slices.Contains(protected, s) {
			services = append(services, s)
		}
	}
	if len(services) == 0 {
		return BarkClientIdentity{}, false
	}
	return BarkClientIdentity{
		CommonName:   cn,
		Fingerprints: dc.Spec.CertificateFingerprints,
		Services:     services,
	}, true
}

// validateBarkTLS checks spec.apis.barkTLS.
func validateBarkTLS(dn *dingov1alpha1.DingoNode) error {
	t := barkTLS(dn)
	if t == nil {
		return nil
	}
	if dn.Spec.APIs.Bark == 0 {
		return errors.New("apis.barkTLS requires the Bark API port")
	}
	if !SupportsBarkTLS(dn) {
		return fmt.Errorf(
			"apis.barkTLS requires a Dingo image of v%s or later; declare "+
				"spec.image.capabilityVersion for a digest-pinned image",
			MinBarkTLSVersion,
		)
	}
	if t.ServerSecretRef == "" && BarkIssuer(dn) == nil {
		return errors.New(
			"apis.barkTLS.serverSecretRef is required unless " +
				"apis.barkTLS.clusterCA.issuerRef is set",
		)
	}
	for _, ref := range []struct{ field, name string }{
		{"serverSecretRef", t.ServerSecretRef},
		{"operatorClient.clientCertSecretRef", operatorClientRef(t)},
	} {
		if err := checkObjectName(ref.field, ref.name); err != nil {
			return err
		}
	}
	for _, ca := range []struct {
		field string
		spec  *dingov1alpha1.BarkCASpec
	}{{"clusterCA", t.ClusterCA}, {"clientsCA", t.ClientsCA}} {
		if err := validateBarkCA(dn, ca.field, ca.spec); err != nil {
			return err
		}
	}
	if t.EventPublishEnabled && !t.EventEnabled {
		return errors.New(
			"apis.barkTLS.eventPublishEnabled requires eventEnabled",
		)
	}
	// Without a client CA nothing is protected, and these two services act on
	// the node: anonymous callers could stop it or inject events.
	if len(BarkCABundles(dn)) == 0 {
		for _, s := range []struct {
			field string
			on    bool
		}{
			{"lifecycleEnabled", t.LifecycleEnabled},
			{"eventPublishEnabled", t.EventPublishEnabled},
		} {
			if s.on {
				return fmt.Errorf(
					"apis.barkTLS.%s requires a client CA bundle "+
						"(clusterCA.caBundle or clientsCA.caBundle)",
					s.field,
				)
			}
		}
	}
	if len(t.ProtectServices) > 0 && len(BarkCABundles(dn)) == 0 {
		return errors.New(
			"apis.barkTLS.protectServices requires a client CA bundle " +
				"(clusterCA.caBundle or clientsCA.caBundle)",
		)
	}
	// Bark verifies client certificates against the mounted bundles alone, so
	// it would refuse the certificate the cluster CA issues the operator.
	if BarkRequestsOperatorClientCert(dn) &&
		len(BarkProtectedServices(dn)) > 0 && BarkClusterCABundle(dn) == nil {
		return errors.New(
			"apis.barkTLS.clusterCA.caBundle is required when " +
				"clusterCA.issuerRef issues the operator's client " +
				"certificate and services are protected; set it, or set " +
				"operatorClient.clientCertSecretRef to a certificate that " +
				"clientsCA.caBundle trusts",
		)
	}
	if err := validateBarkSANs(t); err != nil {
		return err
	}
	for _, s := range t.ProtectServices {
		switch s {
		case dingov1alpha1.BarkServiceDatabase:
		case dingov1alpha1.BarkServiceLifecycle:
			if !t.LifecycleEnabled {
				return errors.New(
					"apis.barkTLS.protectServices lists lifecycle, which " +
						"requires lifecycleEnabled",
				)
			}
		case dingov1alpha1.BarkServiceEventPublish:
			if !t.EventPublishEnabled {
				return errors.New(
					"apis.barkTLS.protectServices lists eventPublish, which " +
						"requires eventPublishEnabled",
				)
			}
		default:
			return fmt.Errorf(
				"apis.barkTLS.protectServices: unknown service %q", s,
			)
		}
	}
	if err := ValidateBarkCommonName(
		"apis.barkTLS.operatorClient.commonName",
		BarkOperatorCommonName(dn),
	); err != nil {
		return err
	}
	// Dingo reads every setting under CARDANO_ too, and that name wins, so
	// the alias would override the rendered lists.
	for _, key := range barkTLSManagedEnv {
		for _, name := range []string{key, cardanoEnvPrefix + key} {
			if _, ok := dn.Spec.Environment[name]; ok {
				return fmt.Errorf(
					"%s is managed by apis.barkTLS and must not be set "+
						"in spec.environment",
					name,
				)
			}
		}
	}
	return nil
}

// validateBarkSANs checks the extra names of Bark's server certificate.
func validateBarkSANs(t *dingov1alpha1.BarkTLSSpec) error {
	for i, name := range t.ExtraDNSNames {
		if errs := validation.IsDNS1123Subdomain(name); len(errs) > 0 {
			return fmt.Errorf(
				"apis.barkTLS.extraDNSNames[%d]: %q is not a DNS name: %s",
				i, name, strings.Join(errs, "; "),
			)
		}
		if net.ParseIP(name) != nil {
			return fmt.Errorf(
				"apis.barkTLS.extraDNSNames[%d]: %q is an IP address; list "+
					"it in extraIPAddresses",
				i, name,
			)
		}
	}
	for i, ip := range t.ExtraIPAddresses {
		if net.ParseIP(ip) == nil {
			return fmt.Errorf(
				"apis.barkTLS.extraIPAddresses[%d]: %q is not an IP address",
				i, ip,
			)
		}
	}
	return nil
}

func operatorClientRef(t *dingov1alpha1.BarkTLSSpec) string {
	if t.OperatorClient == nil {
		return ""
	}
	return t.OperatorClient.ClientCertSecretRef
}

func validateBarkCA(
	dn *dingov1alpha1.DingoNode,
	field string,
	ca *dingov1alpha1.BarkCASpec,
) error {
	if ca == nil {
		return nil
	}
	if ref := ca.IssuerRef; ref != nil {
		if ref.Name == "" {
			return fmt.Errorf(
				"apis.barkTLS.%s.issuerRef.name is required",
				field,
			)
		}
		if ref.Kind != "" && ref.Kind != "Issuer" &&
			ref.Kind != "ClusterIssuer" {
			return fmt.Errorf(
				"apis.barkTLS.%s.issuerRef.kind must be Issuer or "+
					"ClusterIssuer",
				field,
			)
		}
	}
	b := ca.CABundle
	if b == nil {
		return nil
	}
	if (b.ConfigMapName == "") == (b.SecretName == "") {
		return fmt.Errorf(
			"apis.barkTLS.%s.caBundle must set exactly one of configMapName "+
				"or secretName",
			field,
		)
	}
	if err := checkObjectName(
		field+".caBundle.configMapName", b.ConfigMapName,
	); err != nil {
		return err
	}
	// Merging the operator's own output into itself would grow it on every
	// reconcile.
	if b.ConfigMapName == BarkClientCAConfigMapName(dn) {
		return fmt.Errorf(
			"apis.barkTLS.%s.caBundle.configMapName must not be %q, which the "+
				"operator writes",
			field, b.ConfigMapName,
		)
	}
	if err := checkObjectName(
		field+".caBundle.secretName", b.SecretName,
	); err != nil {
		return err
	}
	if b.Key != "" && len(validation.IsConfigMapKey(b.Key)) > 0 {
		return fmt.Errorf("apis.barkTLS.%s.caBundle.key is invalid", field)
	}
	return nil
}

func checkObjectName(field, name string) error {
	if name != "" && len(validation.IsDNS1123Subdomain(name)) > 0 {
		return fmt.Errorf("apis.barkTLS.%s must be a valid object name", field)
	}
	return nil
}

// activeBarkTLS returns barkTLS and its resolved options when the node
// renders them: the spec sets barkTLS and the reconcile resolved it. Nothing
// renders otherwise, the service toggles included, so no service is enabled
// without its authorization.
func activeBarkTLS(
	dn *dingov1alpha1.DingoNode,
	opts RenderOptions,
) (*dingov1alpha1.BarkTLSSpec, *BarkTLSRenderOptions) {
	a := dn.Spec.APIs
	if a == nil || a.BarkTLS == nil || a.Bark == 0 || opts.BarkTLS == nil {
		return nil, nil
	}
	return a.BarkTLS, opts.BarkTLS
}

func barkTLSEnv(
	dn *dingov1alpha1.DingoNode,
	opts RenderOptions,
) []corev1.EnvVar {
	t, o := activeBarkTLS(dn, opts)
	if t == nil || o == nil {
		return nil
	}
	env := []corev1.EnvVar{
		{Name: barkTLSCertEnv, Value: barkTLSPath + "/" + corev1.TLSCertKey},
		{
			Name:  barkTLSKeyEnv,
			Value: barkTLSPath + "/" + corev1.TLSPrivateKeyKey,
		},
	}
	if o.ClientCA != nil {
		env = append(env, corev1.EnvVar{
			Name: barkClientCAEnv, Value: barkClientCAPath + "/" + BarkCAKey,
		})
	}
	for _, b := range []struct {
		name string
		on   bool
	}{
		{barkLifecycleEnv, t.LifecycleEnabled},
		{barkEventEnv, t.EventEnabled},
		{barkEventPublishEnv, t.EventPublishEnabled},
	} {
		if b.on {
			env = append(env, corev1.EnvVar{Name: b.name, Value: "true"})
		}
	}
	for _, l := range []struct {
		name   string
		values []string
	}{
		{barkDatabaseCNEnv, o.DatabaseCNs},
		{barkDatabaseFPEnv, o.DatabaseFingerprints},
		{barkLifecycleCNEnv, o.LifecycleCNs},
		{barkLifecycleFPEnv, o.LifecycleFingerprints},
		{barkEventPublishCNEnv, o.EventPublishCNs},
		{barkEventPublishFPEnv, o.EventPublishFingerprints},
	} {
		if len(l.values) > 0 {
			env = append(env, corev1.EnvVar{
				Name: l.name, Value: strings.Join(l.values, ","),
			})
		}
	}
	return env
}

// barkTLSMounts mounts whole directories, never a subPath, so the kubelet's
// atomic swap of a renewed Secret or ConfigMap reaches Dingo, which reloads
// the key pair and the client CA in place.
func barkTLSMounts(
	dn *dingov1alpha1.DingoNode,
	opts RenderOptions,
) []corev1.VolumeMount {
	t, o := activeBarkTLS(dn, opts)
	if t == nil || o == nil {
		return nil
	}
	mounts := []corev1.VolumeMount{
		{Name: barkTLSVolume, MountPath: barkTLSPath, ReadOnly: true},
	}
	if o.ClientCA != nil {
		mounts = append(mounts, corev1.VolumeMount{
			Name:      barkClientCAVolume,
			MountPath: barkClientCAPath,
			ReadOnly:  true,
		})
	}
	return mounts
}

// TemplateBarkServerSecret returns the Secret a pod template serves Bark's TLS
// key pair from, or "".
func TemplateBarkServerSecret(tmpl corev1.PodTemplateSpec) string {
	for _, v := range tmpl.Spec.Volumes {
		if v.Name == barkTLSVolume && v.Secret != nil {
			return v.Secret.SecretName
		}
	}
	return ""
}

// TemplateBarkClientCAConfigMap returns the ConfigMap a pod template mounts
// Bark's client CA from, or "".
func TemplateBarkClientCAConfigMap(tmpl corev1.PodTemplateSpec) string {
	for _, v := range tmpl.Spec.Volumes {
		if v.Name == barkClientCAVolume && v.ConfigMap != nil {
			return v.ConfigMap.Name
		}
	}
	return ""
}

// barkTLSVolumes renders the key pair with the group read bit, as for the
// UTxORPC key: Dingo runs non-root and reads it through the pod fsGroup.
func barkTLSVolumes(
	dn *dingov1alpha1.DingoNode,
	opts RenderOptions,
) []corev1.Volume {
	t, o := activeBarkTLS(dn, opts)
	if t == nil || o == nil {
		return nil
	}
	server := corev1.Volume{
		Name: barkTLSVolume,
		VolumeSource: corev1.VolumeSource{
			Secret: &corev1.SecretVolumeSource{
				SecretName: o.ServerSecretName,
				Items: []corev1.KeyToPath{
					{Key: corev1.TLSCertKey, Path: corev1.TLSCertKey},
					{
						Key:  corev1.TLSPrivateKeyKey,
						Path: corev1.TLSPrivateKeyKey,
					},
				},
				DefaultMode: new(barkSecretMode),
			},
		},
	}
	ca := o.ClientCA
	if ca == nil {
		return []corev1.Volume{server}
	}
	items := []corev1.KeyToPath{{Key: ca.Key, Path: BarkCAKey}}
	src := corev1.VolumeSource{
		ConfigMap: &corev1.ConfigMapVolumeSource{
			LocalObjectReference: corev1.LocalObjectReference{
				Name: ca.ConfigMapName,
			},
			Items:       items,
			DefaultMode: new(barkConfigMapMode),
		},
	}
	if ca.SecretName != "" {
		src = corev1.VolumeSource{
			Secret: &corev1.SecretVolumeSource{
				SecretName:  ca.SecretName,
				Items:       items,
				DefaultMode: new(barkSecretMode),
			},
		}
	}
	return []corev1.Volume{
		server,
		{Name: barkClientCAVolume, VolumeSource: src},
	}
}
