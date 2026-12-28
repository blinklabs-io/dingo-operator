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
	"path"
	"slices"
	"strings"

	dingov1alpha1 "github.com/blinklabs-io/dingo-operator/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/validation"
)

// legacyDataVolumeName is the data claim template name of StatefulSets
// created before DefaultDataVolumeName; the controller still renders the data
// volume under it for those (see internal/controller/storage.go).
const legacyDataVolumeName = "data"

// reservedVolumeNames are the pod volume names the operator renders, on any
// role and with any option. KeysSecretNames and mountsPoolList read a pod's
// keys and pool list back by these names, so a user volume carrying one
// would be taken for the operator's.
var reservedVolumeNames = []string{
	DefaultDataVolumeName,
	legacyDataVolumeName,
	tmpVolumeName,
	ipcVolumeName,
	topologyVolumeName,
	configBundleVolumeName,
	poolsConfigVolumeName,
	signingAgentTLSVolume,
	apiTLSVolume,
	barkTLSVolume,
	barkClientCAVolume,
}

// reservedMountPaths are the paths the operator mounts in the node or its
// staging containers, on any role and with any option. The pool Secrets
// mount under keysSourcePath and the vote key under keysMountPath.
var reservedMountPaths = []string{
	dataMountPath,
	"/tmp",
	ipcMountPath,
	topologyMountPath,
	configBundleMountPath,
	keysMountPath,
	poolsConfigMountPath,
	keysSourcePath,
	keysApprovalPath,
	signingAgentTLSPath,
	apiTLSPath,
	barkTLSPath,
	barkClientCAPath,
}

// imageMountPaths are paths of the Dingo image a mount must not replace: the
// entrypoint and binary in /bin, the shell, tools and the libraries on
// LD_LIBRARY_PATH under /usr (Debian merges /bin, /sbin and /lib into it),
// the network configurations the entrypoint selects under /opt/cardano when
// no spec.configRef is set, and the kernel filesystems the container runtime
// sets up.
var imageMountPaths = []string{
	"/bin",
	"/sbin",
	"/lib",
	"/lib64",
	"/usr",
	"/opt/cardano",
	"/proc",
	"/sys",
}

// imageHomeDir is the home directory of the dingo user in the Dingo image,
// uid 1000 and the uid 100 of images before v0.70.0 alike. A uid with no
// passwd entry, such as one spec.podSecurityContext sets, runs with HOME /.
const imageHomeDir = "/nonexistent"

// userConfigPaths returns where Dingo looks for its configuration file ahead
// of /etc/dingo/dingo.yaml: ~/.dingo/dingo.yaml, for each HOME the node can
// run with (internal/config resolveConfigFile in Dingo). A file there would
// replace the pool list the operator mounts and carry settings it never
// sees. A relative HOME resolves from /, the image's working directory.
func userConfigPaths(dn *dingov1alpha1.DingoNode) []string {
	homes := []string{imageHomeDir, "/"}
	if h, ok := dn.Spec.Environment["HOME"]; ok {
		homes = append(homes, path.Join("/", h))
	}
	paths := make([]string, 0, len(homes))
	for _, h := range homes {
		paths = append(paths, path.Join(h, ".dingo", "dingo.yaml"))
	}
	return paths
}

// reservedVolumeName reports whether name is, or may become, one of the
// operator's volumes. Everything under block-producer-keys is the operator's:
// the staged keys, their Secret (one per pool, numbered) and the approval
// ConfigMap.
func reservedVolumeName(name string) bool {
	return slices.Contains(reservedVolumeNames, name) ||
		name == keysVolumeName ||
		strings.HasPrefix(name, keysVolumeName+"-")
}

// pathsOverlap reports whether one clean absolute path equals the other or
// sits under it, comparing whole segments: /data overlaps /data/db but not
// /database.
func pathsOverlap(a, b string) bool {
	return a == b ||
		strings.HasPrefix(a, b+"/") ||
		strings.HasPrefix(b, a+"/")
}

// homeHidden reports whether the node's effective HOME is hidden from path
// checks: a valueFrom entry in spec.env, or a $(VAR) reference in
// spec.environment that Kubernetes expands from other variables at pod start.
func homeHidden(dn *dingov1alpha1.DingoNode) bool {
	return specEnvSet(dn, "HOME") ||
		strings.Contains(dn.Spec.Environment["HOME"], "$(")
}

// ValidateSpecVolumes checks spec.volumes and spec.volumeMounts. The node
// container mounts user volumes beside the operator's, so a volume may not
// take an operator volume's name, a mount may not reach an operator volume or
// cover, shadow or nest in an operator mount or the image's own files, and
// only the volume types the restricted Pod Security Standard admits are
// accepted.
func ValidateSpecVolumes(dn *dingov1alpha1.DingoNode) error {
	declared := make(map[string]bool, len(dn.Spec.Volumes))
	for i := range dn.Spec.Volumes {
		v := &dn.Spec.Volumes[i]
		if v.Name == "" {
			return fmt.Errorf("spec.volumes[%d] needs a name", i)
		}
		if err := checkVolume(dn, v); err != nil {
			return fmt.Errorf("spec.volumes[%d] (%s) %w", i, v.Name, err)
		}
		if declared[v.Name] {
			return fmt.Errorf(
				"spec.volumes[%d] (%s) is listed twice", i, v.Name,
			)
		}
		declared[v.Name] = true
	}
	if len(dn.Spec.VolumeMounts) > 0 && specEnvSet(dn, "HOME") {
		return errors.New(
			"spec.env HOME hides where Dingo reads its configuration file, " +
				"which spec.volumeMounts must keep clear; set HOME in " +
				"spec.environment",
		)
	}
	if len(dn.Spec.VolumeMounts) > 0 &&
		strings.Contains(dn.Spec.Environment["HOME"], "$(") {
		return errors.New(
			"spec.environment HOME must not use $(...) variable expansion " +
				"while spec.volumeMounts is set; set a literal HOME path",
		)
	}
	mounted := make(map[string]bool, len(dn.Spec.VolumeMounts))
	for i := range dn.Spec.VolumeMounts {
		m := &dn.Spec.VolumeMounts[i]
		if m.Name == "" {
			return fmt.Errorf("spec.volumeMounts[%d] needs a name", i)
		}
		if err := checkVolumeMount(dn, m); err != nil {
			return fmt.Errorf("spec.volumeMounts[%d] (%s) %w", i, m.Name, err)
		}
		if !declared[m.Name] {
			return fmt.Errorf(
				"spec.volumeMounts[%d] (%s) names no volume in spec.volumes",
				i, m.Name,
			)
		}
		if mounted[m.MountPath] {
			return fmt.Errorf(
				"spec.volumeMounts[%d] (%s) mountPath %s is listed twice",
				i, m.Name, m.MountPath,
			)
		}
		mounted[m.MountPath] = true
	}
	return nil
}

// checkVolume checks one spec.volumes entry on its own.
func checkVolume(dn *dingov1alpha1.DingoNode, v *corev1.Volume) error {
	if errs := validation.IsDNS1123Label(v.Name); len(errs) > 0 {
		return fmt.Errorf("name is invalid: %s", strings.Join(errs, "; "))
	}
	if reservedVolumeName(v.Name) {
		return errors.New("is a volume name the operator uses")
	}
	return checkVolumeSource(dn, &v.VolumeSource)
}

// checkVolumeSource requires exactly one source of the volume types the
// restricted Pod Security Standard admits, complete enough for Kubernetes to
// accept the pod, and refuses a source that hands the node container a
// Secret or ConfigMap the operator keeps from it.
func checkVolumeSource(
	dn *dingov1alpha1.DingoNode,
	src *corev1.VolumeSource,
) error {
	n := 0
	if s := src.Secret; s != nil {
		n++
		if s.SecretName == "" {
			return errors.New("secret needs a secretName")
		}
		if err := checkSecretRef(dn, s.SecretName); err != nil {
			return fmt.Errorf("secret %w", err)
		}
	}
	if s := src.ConfigMap; s != nil {
		n++
		if s.Name == "" {
			return errors.New("configMap needs a name")
		}
		if err := checkConfigMapRef(dn, s.Name); err != nil {
			return fmt.Errorf("configMap %w", err)
		}
	}
	if src.EmptyDir != nil {
		n++
	}
	if s := src.Projected; s != nil {
		n++
		if len(s.Sources) == 0 {
			return errors.New("projected needs sources")
		}
		for j := range s.Sources {
			if err := checkProjection(dn, &s.Sources[j]); err != nil {
				return fmt.Errorf("projected.sources[%d] %w", j, err)
			}
		}
	}
	if src.DownwardAPI != nil {
		n++
	}
	if s := src.PersistentVolumeClaim; s != nil {
		n++
		if s.ClaimName == "" {
			return errors.New("persistentVolumeClaim needs a claimName")
		}
	}
	if s := src.CSI; s != nil {
		n++
		if s.Driver == "" {
			return errors.New("csi needs a driver")
		}
		if ref := s.NodePublishSecretRef; ref != nil {
			if ref.Name == "" {
				return errors.New("csi nodePublishSecretRef needs a name")
			}
			if err := checkSecretRef(dn, ref.Name); err != nil {
				return fmt.Errorf("csi nodePublishSecretRef %w", err)
			}
		}
	}
	if s := src.Ephemeral; s != nil {
		n++
		if s.VolumeClaimTemplate == nil {
			return errors.New("ephemeral needs a volumeClaimTemplate")
		}
	}
	if src.HostPath != nil {
		return errors.New(
			"hostPath is not supported: it exposes the host's filesystem",
		)
	}
	// Every VolumeSource field is a pointer, so what is left once the
	// accepted sources are cleared is zero only when none other is set.
	rest := *src
	rest.Secret, rest.ConfigMap, rest.EmptyDir, rest.Projected = nil, nil, nil, nil
	rest.DownwardAPI, rest.PersistentVolumeClaim = nil, nil
	rest.CSI, rest.Ephemeral = nil, nil
	if n != 1 || rest != (corev1.VolumeSource{}) {
		return errors.New("must set exactly one of secret, configMap, " +
			"emptyDir, projected, downwardAPI, persistentVolumeClaim, csi " +
			"or ephemeral")
	}
	return nil
}

// checkProjection requires exactly one source in a projected volume entry and
// applies the Secret and ConfigMap checks to it, so a projected volume
// reaches nothing a plain one cannot.
func checkProjection(
	dn *dingov1alpha1.DingoNode,
	p *corev1.VolumeProjection,
) error {
	n := 0
	if s := p.Secret; s != nil {
		n++
		if s.Name == "" {
			return errors.New("secret needs a name")
		}
		if err := checkSecretRef(dn, s.Name); err != nil {
			return fmt.Errorf("secret %w", err)
		}
	}
	if s := p.ConfigMap; s != nil {
		n++
		if s.Name == "" {
			return errors.New("configMap needs a name")
		}
		if err := checkConfigMapRef(dn, s.Name); err != nil {
			return fmt.Errorf("configMap %w", err)
		}
	}
	if p.DownwardAPI != nil {
		n++
	}
	if s := p.ServiceAccountToken; s != nil {
		n++
		if s.Path == "" {
			return errors.New("serviceAccountToken needs a path")
		}
	}
	// Both are behind Kubernetes feature gates; an API server without them
	// drops the source and the pod mounts less than the spec says.
	if p.ClusterTrustBundle != nil || p.PodCertificate != nil {
		return errors.New(
			"clusterTrustBundle and podCertificate are not supported",
		)
	}
	if n != 1 {
		return errors.New("must set exactly one source")
	}
	return nil
}

// checkSecretRef refuses the Secrets that hold key material the node must
// only receive through the operator: the block-producer keys, which the
// operator validates and stages owner-only (a mounted copy would hand Dingo
// an unapproved KES key and opcert, readable by the pod's fsGroup), and the
// cold signer's key and client certificate and the signing agent's control
// certificate, which only the operator reads.
func checkSecretRef(dn *dingov1alpha1.DingoNode, name string) error {
	if ref := BarkOperatorClientSecretName(dn); ref != "" && ref == name {
		return fmt.Errorf(
			"%s is the operator's Bark client certificate, which only the "+
				"operator reads",
			name,
		)
	}
	bp := dn.Spec.BlockProducer
	if bp == nil {
		return nil
	}
	refs := []struct{ name, field string }{
		{bp.Keys.SecretRef, "spec.blockProducer.keys.secretRef"},
		{
			bp.Rotation.ColdSigner.SecretRef,
			"spec.blockProducer.rotation.coldSigner.secretRef",
		},
		{
			bp.Rotation.ColdSigner.MTLSSecretRef,
			"spec.blockProducer.rotation.coldSigner.mtlsSecretRef",
		},
	}
	for i, p := range bp.Pools {
		refs = append(refs, struct{ name, field string }{
			p.Keys.SecretRef,
			fmt.Sprintf("spec.blockProducer.pools[%d].keys.secretRef", i),
		})
	}
	if sa := bp.SigningAgent; sa != nil {
		refs = append(refs, struct{ name, field string }{
			sa.ControlClientCertSecretRef,
			"spec.blockProducer.signingAgent.controlClientCertSecretRef",
		})
	}
	for _, r := range refs {
		if r.name != "" && r.name == name {
			return fmt.Errorf(
				"%s is %s, which only the operator reads", name, r.field,
			)
		}
	}
	return nil
}

// checkConfigMapRef refuses the ConfigMaps the operator writes for the node:
// it mounts them itself where Dingo reads them, and deletes or rewrites them
// as the node changes.
func checkConfigMapRef(dn *dingov1alpha1.DingoNode, name string) error {
	if slices.Contains([]string{
		TopologyConfigMapName(dn),
		PoolsConfigMapName(dn),
		KeysApprovalConfigMapName(dn),
		BarkClientCAConfigMapName(dn),
	}, name) {
		return fmt.Errorf("%s is managed by the operator", name)
	}
	return nil
}

// checkVolumeMount checks one spec.volumeMounts entry on its own.
func checkVolumeMount(
	dn *dingov1alpha1.DingoNode,
	m *corev1.VolumeMount,
) error {
	p := m.MountPath
	if !path.IsAbs(p) || path.Clean(p) != p || p == "/" {
		return fmt.Errorf(
			"mountPath %q must be a clean absolute path other than /", p,
		)
	}
	for _, r := range reservedMountPaths {
		if pathsOverlap(p, r) {
			return fmt.Errorf(
				"mountPath %s overlaps %s, which the operator mounts", p, r,
			)
		}
	}
	for _, r := range imageMountPaths {
		if pathsOverlap(p, r) {
			return fmt.Errorf(
				"mountPath %s overlaps %s of the Dingo image", p, r,
			)
		}
	}
	for _, r := range userConfigPaths(dn) {
		if pathsOverlap(p, r) {
			return fmt.Errorf(
				"mountPath %s overlaps %s, which Dingo reads as its "+
					"configuration file ahead of the operator's",
				p, r,
			)
		}
	}
	if m.SubPathExpr != "" {
		return errors.New("subPathExpr is not supported; use subPath")
	}
	if s := m.SubPath; s != "" &&
		(path.IsAbs(s) || slices.Contains(strings.Split(s, "/"), "..")) {
		return fmt.Errorf(
			"subPath %q must be a relative path inside the volume", s,
		)
	}
	if mp := m.MountPropagation; mp != nil &&
		*mp != corev1.MountPropagationNone {
		return fmt.Errorf("mountPropagation %s is not supported; use None", *mp)
	}
	if rro := m.RecursiveReadOnly; rro != nil &&
		*rro != corev1.RecursiveReadOnlyDisabled && !m.ReadOnly {
		return errors.New("recursiveReadOnly needs readOnly")
	}
	if len(m.BindMountOptions) > 0 {
		return errors.New(
			"bindMountOptions is an alpha field and is not supported",
		)
	}
	return nil
}

// specVolumes returns deep copies of the spec.volumes entries the pod carries
// and the set of their names. ValidateSpecVolumes keeps them apart from the
// operator's, and any name seen more than once or failing checkVolume is
// skipped in order so an invalid first entry can never be selected by a valid
// duplicate after it.
func specVolumes(
	dn *dingov1alpha1.DingoNode,
	opts RenderOptions,
) ([]corev1.Volume, map[string]bool) {
	if len(dn.Spec.Volumes) == 0 {
		return nil, nil
	}
	seen := map[string]bool{opts.dataVolume(): true}
	for _, v := range operatorVolumes(dn, opts) {
		seen[v.Name] = true
	}
	accepted := make([]corev1.Volume, 0, len(dn.Spec.Volumes))
	names := make(map[string]bool, len(dn.Spec.Volumes))
	for i := range dn.Spec.Volumes {
		v := &dn.Spec.Volumes[i]
		if seen[v.Name] {
			continue
		}
		seen[v.Name] = true
		if checkVolume(dn, v) != nil {
			continue
		}
		names[v.Name] = true
		accepted = append(accepted, *v.DeepCopy())
	}
	return accepted, names
}

// appendSpecVolumes appends copies of the spec.volumes entries the pod
// carries, so the rendered pod never shares memory with the DingoNode.
func appendSpecVolumes(
	dn *dingov1alpha1.DingoNode,
	opts RenderOptions,
	vols []corev1.Volume,
) []corev1.Volume {
	accepted, _ := specVolumes(dn, opts)
	return append(vols, accepted...)
}

// appendSpecVolumeMounts appends copies of the spec.volumeMounts entries
// whose volume the pod carries and whose path passes checkVolumeMount and
// meets no path mounted already, so an operator mount is never shadowed or
// pointed at a user volume, whatever got past validation.
func appendSpecVolumeMounts(
	dn *dingov1alpha1.DingoNode,
	opts RenderOptions,
	mounts []corev1.VolumeMount,
) []corev1.VolumeMount {
	if len(dn.Spec.VolumeMounts) == 0 || homeHidden(dn) {
		return mounts
	}
	_, names := specVolumes(dn, opts)
	operator := make([]string, 0, len(mounts))
	for _, m := range mounts {
		operator = append(operator, m.MountPath)
	}
	seen := make(map[string]bool, len(dn.Spec.VolumeMounts))
	for i := range dn.Spec.VolumeMounts {
		m := &dn.Spec.VolumeMounts[i]
		if !names[m.Name] || seen[m.MountPath] ||
			checkVolumeMount(dn, m) != nil ||
			slices.ContainsFunc(operator, func(p string) bool {
				return pathsOverlap(m.MountPath, p)
			}) {
			continue
		}
		seen[m.MountPath] = true
		mounts = append(mounts, *m.DeepCopy())
	}
	return mounts
}
