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
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"

	dingov1alpha1 "github.com/blinklabs-io/dingo-operator/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1validation "k8s.io/apimachinery/pkg/apis/meta/v1/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"sigs.k8s.io/yaml"
)

// APIAccessLabel grants access to enabled APIs other than Bark.
// Cross-namespace clients must carry the label on both their pod and
// namespace.
const APIAccessLabel = "dingo.blinklabs.io/api"

// BarkAccessLabel grants access to the Bark port, which carries node
// management services as well as ArchiveService and is meant to stay
// private. Cross-namespace clients must carry the label on both their pod and
// namespace.
const BarkAccessLabel = "dingo.blinklabs.io/bark"

const (
	apiTLSVolume = "api-tls"
	apiTLSPath   = "/var/run/dingo-api-tls"
)

type apiListener struct {
	name     string
	port     int32
	portEnvs []string
	hostEnv  string
	// providerHostEnv is the provider's own listen host. Dingo uses it ahead
	// of the node bind address, and defaults it to 127.0.0.1. Empty for an
	// image that has no such field.
	providerHostEnv string
}

// Releases from which the Blockfrost and UTxORPC plugin configuration has a
// host field. Dingo decodes plugin configuration strictly, so an earlier
// release refuses the variable, and binds the node bind address anyway.
const (
	minBlockfrostHostMinor = 86
	minUTxORPCHostMinor    = 88
)

// providerHostSupported reports whether the selected image can take the
// provider's own listen host. As for supportsHealthProbes, an image whose
// version cannot be determined gets nothing: the variable is emitted
// automatically and mergeEnv cannot remove it, so a mirror of an older release
// would fail Dingo's strict config decode with no way out. A custom image that
// has the field sets it in spec.environment, which passes through.
func providerHostSupported(dn *dingov1alpha1.DingoNode, name string) bool {
	var minMinor int
	switch name {
	case "blockfrost":
		minMinor = minBlockfrostHostMinor
	case "utxorpc":
		minMinor = minUTxORPCHostMinor
	default:
		return false
	}
	major, minor, _, ok := canonicalImageVersion(dn)
	return ok && (major > 0 || minor >= minMinor) &&
		(name != "blockfrost" || !blockfrostHostRefused(dn))
}

// blockfrostHostRefused reports whether the selected image would refuse to
// start Blockfrost on a non-loopback host. Dingo v0.86.0 through v0.92.3 do
// so when an auth token is set without server TLS, so such a node keeps the
// loopback default. A provider tls mode overrides DINGO_API_TLS_MODE; a tls
// section the operator cannot read counts as no TLS.
func blockfrostHostRefused(dn *dingov1alpha1.DingoNode) bool {
	major, minor, patch, ok := canonicalImageVersion(dn)
	if !ok || major > 0 || minor > 92 || minor == 92 && patch >= 4 {
		return false
	}
	const prefix = "DINGO_PLUGINS_API_BLOCKFROST_CONFIG_"
	env := dn.Spec.Environment
	if env[prefix+"AUTH_TOKEN"] == "" && env[prefix+"AUTH_TOKEN_FILE"] == "" &&
		!specEnvSet(dn, prefix+"AUTH_TOKEN") &&
		!specEnvSet(dn, prefix+"AUTH_TOKEN_FILE") {
		return false
	}
	mode := env["DINGO_API_TLS_MODE"]
	for key, value := range env {
		if !strings.HasPrefix(key, prefix+"TLS") {
			continue
		}
		var tls map[string]any
		if key != prefix+"TLS" || yaml.Unmarshal([]byte(value), &tls) != nil {
			return true
		}
		if m, set := tls["mode"]; set && m != nil {
			s, isString := m.(string)
			if !isString {
				return true
			}
			mode = s
		}
	}
	return mode != "server"
}

// WithServedAPIPorts returns dn with each API listener at the port the live
// pod template serves, for the Services and the policy to follow while the
// template is held: a spec port change the pod does not run yet must not point
// one listener's peers at another listener's port. It returns dn itself when
// the ports already match or the template has no node container.
func WithServedAPIPorts(
	dn *dingov1alpha1.DingoNode,
	tmpl corev1.PodTemplateSpec,
) *dingov1alpha1.DingoNode {
	var env map[string]string
	for _, c := range tmpl.Spec.Containers {
		if c.Name == containerName {
			env = make(map[string]string, len(c.Env))
			for _, e := range c.Env {
				env[e.Name] = e.Value
			}
		}
	}
	if env == nil {
		return dn
	}
	apis := dingov1alpha1.APISpec{}
	if dn.Spec.APIs != nil {
		apis = *dn.Spec.APIs
	}
	changed := false
	for _, l := range apiListeners(dn) {
		var live int32
		for _, key := range l.portEnvs {
			if value, ok := env[key]; ok {
				if n, err := strconv.ParseInt(value, 10, 32); err == nil &&
					n >= 0 && n <= 65535 {
					live = int32(n)
				}
				break
			}
		}
		if live == l.port {
			continue
		}
		changed = true
		switch l.name {
		case "utxorpc":
			apis.UTxORPC = live
		case "blockfrost":
			apis.Blockfrost = live
		case "mesh":
			apis.Mesh = live
		case "kupo":
			apis.Kupo = live
		case "bark":
			apis.Bark = live
		case "midnight":
			apis.Midnight = live
		case "mcp":
			apis.MCP = live
		}
	}
	if !changed {
		return dn
	}
	// A shallow copy suffices: the builders only read the spec.
	served := *dn
	served.Spec.APIs = &apis
	return &served
}

// MCPEnabled reports whether the node serves the MCP API, from spec.apis.mcp
// or, without spec.apis, from its port in the environment.
func MCPEnabled(dn *dingov1alpha1.DingoNode) bool {
	for _, l := range apiListeners(dn) {
		if l.name == "mcp" {
			return l.port != 0
		}
	}
	return false
}

func apiListeners(dn *dingov1alpha1.DingoNode) []apiListener {
	a := dn.Spec.APIs
	if a == nil {
		a = &dingov1alpha1.APISpec{}
	}
	listeners := []apiListener{
		{name: "utxorpc", port: a.UTxORPC},
		{name: "blockfrost", port: a.Blockfrost},
		{name: "mesh", port: a.Mesh},
		{name: "kupo", port: a.Kupo},
		{name: "bark", port: a.Bark},
		{name: "midnight", port: a.Midnight},
		{name: "mcp", port: a.MCP},
	}
	for i := range listeners {
		l := &listeners[i]
		upper := strings.ToUpper(l.name)
		switch l.name {
		case "bark", "midnight":
			l.portEnvs = []string{"DINGO_" + upper + "_PORT"}
			l.hostEnv = "DINGO_" + upper + "_HOST"
		case "mcp":
			// MCP reads only its own host, which defaults to loopback.
			l.portEnvs = []string{
				"DINGO_PLUGINS_API_MCP_CONFIG_PORT",
				"DINGO_MCP_PORT",
			}
			l.providerHostEnv = "DINGO_PLUGINS_API_MCP_CONFIG_HOST"
		default:
			l.portEnvs = []string{"DINGO_PLUGINS_API_" + upper + "_CONFIG_PORT"}
			l.hostEnv = "CARDANO_BIND_ADDR"
			if l.name != "kupo" {
				l.portEnvs = append(l.portEnvs, "DINGO_"+upper+"_PORT")
			}
			if providerHostSupported(dn, l.name) {
				l.providerHostEnv = "DINGO_PLUGINS_API_" + upper +
					"_CONFIG_HOST"
			}
		}
		if dn.Spec.APIs == nil {
			for _, key := range l.portEnvs {
				if value, ok := dn.Spec.Environment[key]; ok {
					port, err := strconv.ParseInt(value, 10, 32)
					if err == nil && port >= 0 && port <= 65535 {
						l.port = int32(port)
					}
					break
				}
			}
		}
	}
	return listeners
}

// listenerNeedsAPIMode reports whether Dingo serves the listener only in api
// storage mode. Blockfrost, Kupo, Mesh and Midnight read the IndexerDB, which
// core mode does not keep; UTxO RPC and Bark run in either mode. Dingo
// refuses a mismatch at startup; this reports it at admission instead.
func listenerNeedsAPIMode(name string) bool {
	switch name {
	case "blockfrost", "kupo", "mesh", "midnight":
		return true
	}
	return false
}

// ValidateAPIs rejects listener/Service disagreement before resources are changed.
func ValidateAPIs(dn *dingov1alpha1.DingoNode) error {
	if err := validateRelayPort(dn); err != nil {
		return err
	}
	if err := validateManagedPortEnv(dn); err != nil {
		return err
	}
	if err := validateIngressPeers(
		"relayService.ingressFrom",
		dn.Spec.RelayService.IngressFrom,
	); err != nil {
		return err
	}
	if a := dn.Spec.APIs; a != nil {
		if err := validateIngressPeers("apis.ingressFrom", a.IngressFrom); err != nil {
			return err
		}
		if err := validateIngressPeers(
			"apis.barkIngressFrom",
			a.BarkIngressFrom,
		); err != nil {
			return err
		}
	}
	used := map[int32]string{
		RelayPort(dn): "relay", PortNodeToClient: "private",
		portMetrics: "metrics", portHealth: "health",
	}
	needsAPIMode := ""
	for _, l := range apiListeners(dn) {
		for _, key := range l.portEnvs {
			if value, ok := dn.Spec.Environment[key]; ok {
				port, err := strconv.ParseInt(value, 10, 32)
				if err != nil || port < 0 || port > 65535 {
					return fmt.Errorf(
						"%s must be a port between 0 and 65535",
						key,
					)
				}
				if port != int64(l.port) {
					return fmt.Errorf(
						"%s disagrees with the %s API port",
						key,
						l.name,
					)
				}
			}
		}
		if l.port < 0 || l.port > 65535 {
			return fmt.Errorf("%s API port must be between 0 and 65535", l.name)
		}
		if l.port == 0 {
			continue
		}
		if needsAPIMode == "" && listenerNeedsAPIMode(l.name) {
			needsAPIMode = l.name
		}
		if other, ok := used[l.port]; ok {
			return fmt.Errorf("%s API port conflicts with %s", l.name, other)
		}
		used[l.port] = l.name
		for _, key := range []string{l.hostEnv, l.providerHostEnv} {
			if host, ok := dn.Spec.Environment[key]; key != "" && ok &&
				host != "0.0.0.0" {
				return fmt.Errorf("%s must be 0.0.0.0 for Service access", key)
			}
		}
		if l.name == "midnight" {
			for _, key := range []string{"DINGO_MIDNIGHT_ENABLED", "DINGO_MIDNIGHT_SERVER_ENABLED"} {
				if v, ok := dn.Spec.Environment[key]; ok && v != "true" {
					return fmt.Errorf(
						"%s must be true when the Midnight API is enabled",
						key,
					)
				}
			}
		}
	}
	if needsAPIMode != "" {
		if storageMode(dn) != "api" {
			return fmt.Errorf(
				"%s API requires spec.storageMode=api", needsAPIMode,
			)
		}
		if v, ok := dn.Spec.Environment["DINGO_STORAGE_MODE"]; ok &&
			v != "api" {
			return fmt.Errorf(
				"DINGO_STORAGE_MODE must be api when the %s API is enabled",
				needsAPIMode,
			)
		}
	}
	if a := dn.Spec.APIs; a != nil && a.UTxORPCTLSSecretRef != "" {
		if a.UTxORPC == 0 {
			return errors.New(
				"utxorpcTLSSecretRef requires the UTxORPC API port",
			)
		}
		for key, want := range map[string]string{
			"TLS_CERT_FILE_PATH": apiTLSPath + "/tls.crt",
			"TLS_KEY_FILE_PATH":  apiTLSPath + "/tls.key",
		} {
			if value, ok := dn.Spec.Environment[key]; ok && value != want {
				return fmt.Errorf("%s conflicts with utxorpcTLSSecretRef", key)
			}
		}
	}
	return validateBarkTLS(dn)
}

func validateIngressPeers(
	path string,
	peers []networkingv1.NetworkPolicyPeer,
) error {
	parts := strings.Split(path, ".")
	for i, peer := range peers {
		peerPath := field.NewPath(parts[0], parts[1:]...).Index(i)
		selectors := peer.NamespaceSelector != nil || peer.PodSelector != nil
		if peer.IPBlock != nil && selectors {
			return fmt.Errorf(
				"%s[%d] cannot combine ipBlock with selectors",
				path,
				i,
			)
		}
		if peer.IPBlock == nil && !selectors {
			return fmt.Errorf(
				"%s[%d] must set ipBlock or a selector",
				path,
				i,
			)
		}
		if peer.NamespaceSelector != nil {
			errs := metav1validation.ValidateLabelSelector(
				peer.NamespaceSelector,
				metav1validation.LabelSelectorValidationOptions{},
				peerPath.Child("namespaceSelector"),
			)
			if len(errs) > 0 {
				return errs.ToAggregate()
			}
		}
		if peer.PodSelector != nil {
			errs := metav1validation.ValidateLabelSelector(
				peer.PodSelector,
				metav1validation.LabelSelectorValidationOptions{},
				peerPath.Child("podSelector"),
			)
			if len(errs) > 0 {
				return errs.ToAggregate()
			}
		}
		if peer.IPBlock == nil {
			continue
		}
		_, parent, err := net.ParseCIDR(peer.IPBlock.CIDR)
		if err != nil {
			return fmt.Errorf(
				"%s[%d].ipBlock.cidr is invalid: %w",
				path,
				i,
				err,
			)
		}
		parentOnes, parentBits := parent.Mask.Size()
		for j, excluded := range peer.IPBlock.Except {
			excludedIP, excludedNet, err := net.ParseCIDR(excluded)
			if err != nil {
				return fmt.Errorf(
					"%s[%d].ipBlock.except[%d] is invalid: %w",
					path,
					i,
					j,
					err,
				)
			}
			excludedOnes, excludedBits := excludedNet.Mask.Size()
			if excludedBits != parentBits || excludedOnes <= parentOnes ||
				!parent.Contains(excludedIP) {
				return fmt.Errorf(
					"%s[%d].ipBlock.except[%d] must be a strict subnet of %s",
					path,
					i,
					j,
					peer.IPBlock.CIDR,
				)
			}
		}
	}
	return nil
}

// validateRelayPort rejects a relay port that is out of range or already owned
// by another fixed listener. Zero means the default.
func validateRelayPort(dn *dingov1alpha1.DingoNode) error {
	port := dn.Spec.RelayService.Port
	if port < 0 || port > 65535 {
		return errors.New("relayService.port must be between 1 and 65535")
	}
	if dn.Spec.HostNetwork {
		if dn.Spec.Role == dingov1alpha1.RoleBlockProducer {
			return errors.New(
				"spec.hostNetwork is not supported for a blockProducer: " +
					"NetworkPolicy is undefined for host-network pods",
			)
		}
		if hp := dn.Spec.RelayService.HostPort; hp != 0 && hp != RelayPort(dn) {
			return fmt.Errorf(
				"relayService.hostPort %d must equal relayService.port %d "+
					"when spec.hostNetwork is set",
				hp, RelayPort(dn),
			)
		}
	}
	for _, fixed := range []struct {
		name string
		port int32
	}{
		{"private", PortNodeToClient},
		{"metrics", portMetrics},
		{"health", portHealth},
	} {
		if port == fixed.port {
			return fmt.Errorf(
				"relayService.port %d conflicts with the %s port",
				port, fixed.name,
			)
		}
	}
	return nil
}

// validateManagedPortEnv rejects environment overrides that move a listener
// the operator wires into container ports, Services, NetworkPolicy, probes and
// topology dialing. Those are fixed by the spec (the relay port by
// relayService.port), so a moved listener would silently stop accepting
// traffic. Restating the managed port is harmless.
func validateManagedPortEnv(dn *dingov1alpha1.DingoNode) error {
	for _, m := range []struct {
		key  string
		port int32
	}{
		{"CARDANO_PORT", RelayPort(dn)},
		{"CARDANO_PRIVATE_PORT", PortNodeToClient},
		{"CARDANO_METRICS_PORT", portMetrics},
		{"DINGO_HEALTH_PORT", portHealth},
	} {
		value, ok := dn.Spec.Environment[m.key]
		if !ok {
			continue
		}
		// Dingo reads these through envconfig, which parses base-zero, so
		// "03001" binds 1537; compare the value it would actually bind.
		port, err := strconv.ParseUint(value, 0, 32)
		if err != nil ||
			strconv.FormatUint(port, 10) != strconv.Itoa(int(m.port)) {
			return fmt.Errorf(
				"%s is managed by the operator and must be %d or unset",
				m.key,
				m.port,
			)
		}
	}
	return nil
}

func apiEnv(dn *dingov1alpha1.DingoNode) []corev1.EnvVar {
	var env []corev1.EnvVar
	for _, l := range apiListeners(dn) {
		// MCP's port already defaults to 0, so a disabled MCP needs no
		// variables, and an image without MCP is not handed any.
		if (dn.Spec.APIs == nil || l.name == "mcp") && l.port == 0 {
			continue
		}
		for _, key := range l.portEnvs {
			env = append(
				env,
				corev1.EnvVar{
					Name:  key,
					Value: strconv.FormatInt(int64(l.port), 10),
				},
			)
		}
		if l.port == 0 {
			continue
		}
		if l.hostEnv != "" {
			env = append(
				env,
				corev1.EnvVar{Name: l.hostEnv, Value: "0.0.0.0"},
			)
		}
		if l.providerHostEnv != "" {
			env = append(
				env,
				corev1.EnvVar{Name: l.providerHostEnv, Value: "0.0.0.0"},
			)
		}
		if l.name == "midnight" {
			env = append(
				env,
				corev1.EnvVar{Name: "DINGO_MIDNIGHT_ENABLED", Value: "true"},
				corev1.EnvVar{
					Name:  "DINGO_MIDNIGHT_SERVER_ENABLED",
					Value: "true",
				},
			)
		}
	}
	if a := dn.Spec.APIs; a != nil && a.UTxORPCTLSSecretRef != "" {
		env = append(
			env,
			corev1.EnvVar{
				Name:  "TLS_CERT_FILE_PATH",
				Value: apiTLSPath + "/tls.crt",
			},
			corev1.EnvVar{
				Name:  "TLS_KEY_FILE_PATH",
				Value: apiTLSPath + "/tls.key",
			},
		)
	}
	out := make([]corev1.EnvVar, 0, len(env))
	seen := map[string]bool{}
	for _, e := range env {
		if !seen[e.Name] {
			out = append(out, e)
			seen[e.Name] = true
		}
	}
	return out
}
