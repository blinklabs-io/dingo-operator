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
	"bytes"
	"context"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"strconv"

	dingov1alpha1 "github.com/blinklabs-io/dingo-operator/api/v1alpha1"
	"github.com/blinklabs-io/dingo-operator/internal/barkclient"
	"github.com/blinklabs-io/dingo-operator/internal/resources"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

const (
	// condBarkTLSValid is False while spec.apis.barkTLS cannot be applied:
	// a client CA bundle is missing or invalid, cert-manager is absent, or
	// the server certificate it requests has not been issued yet.
	condBarkTLSValid = "BarkTLSValid"

	reasonBarkTLSAccepted        = "BarkTLSAccepted"
	reasonBarkClientCAInvalid    = "BarkClientCAInvalid"
	reasonCertManagerUnavailable = "CertManagerUnavailable"
	reasonBarkCertificatePending = "BarkCertificatePending"

	barkTLSHeldMessage = "pod template update held until apis.barkTLS " +
		"validates"
)

// errNotControlled refuses to change an object of a managed name that the
// owner does not control.
var errNotControlled = errors.New("exists and is not controlled by its owner")

// barkTLSProblem is why barkTLS cannot be applied as specified.
type barkTLSProblem struct {
	reason  string
	message string
}

// normalizeCABundlePEM accepts only a non-empty run of PEM CERTIFICATE blocks
// that parse, separated by whitespace, and returns them encoded anew from the
// parsed certificates. None of the input's bytes are copied, so a misnamed key
// (such as tls.key) never reaches a ConfigMap. Its errors reach status and
// Events, so they never quote a block that is not well formed.
func normalizeCABundlePEM(data []byte) ([]byte, error) {
	var out []byte
	rest := data
	n := 0
	for {
		rest = bytes.TrimLeft(rest, " \t\r\n")
		if len(rest) == 0 {
			break
		}
		if !bytes.HasPrefix(rest, []byte("-----BEGIN ")) {
			return nil, errors.New("holds data outside PEM blocks")
		}
		n++
		segment, tail, ok := cutPEMBlock(rest)
		if !ok {
			return nil, fmt.Errorf(
				"block %d is a truncated or malformed PEM block", n,
			)
		}
		block, after := pem.Decode(segment)
		if block == nil || len(after) > 0 {
			return nil, fmt.Errorf(
				"block %d is a truncated or malformed PEM block", n,
			)
		}
		rest = tail
		if block.Type != "CERTIFICATE" {
			return nil, fmt.Errorf(
				"block %d is a %q, not a CERTIFICATE", n, block.Type,
			)
		}
		if len(block.Headers) > 0 {
			return nil, fmt.Errorf("block %d has PEM headers", n)
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("block %d does not parse: %w", n, err)
		}
		out = append(out, pem.EncodeToMemory(&pem.Block{
			Type: "CERTIFICATE", Bytes: cert.Raw,
		})...)
	}
	if n == 0 {
		return nil, errors.New("holds no certificate")
	}
	return out, nil
}

// cutPEMBlock splits data, which starts with a BEGIN line, after the END line
// that closes it. pem.Decode silently skips a block it cannot decode and
// returns the next one, so it must only ever see one block: ok is false unless
// the first dashes after the BEGIN line are its own END line.
func cutPEMBlock(data []byte) (block, rest []byte, ok bool) {
	dashes := []byte("-----")
	newline := bytes.IndexByte(data, '\n')
	if newline < 0 {
		return nil, nil, false
	}
	body := data[newline+1:]
	label, isBegin := bytes.CutPrefix(
		bytes.TrimRight(data[:newline], " \t\r"), []byte("-----BEGIN "),
	)
	label, closed := bytes.CutSuffix(label, dashes)
	if !isBegin || !closed || bytes.Contains(label, dashes) {
		return nil, nil, false
	}
	end := "-----END " + string(label) + "-----"
	i := bytes.Index(body, dashes)
	if i < 0 || !bytes.HasPrefix(body[i:], []byte(end)) {
		return nil, nil, false
	}
	size := newline + 1 + i + len(end)
	block, rest = data[:size], data[size:]
	endLine, _, _ := bytes.Cut(rest, []byte("\n"))
	return block, rest, len(bytes.TrimSpace(endLine)) == 0
}

// readCABundle reads one client CA bundle. A ConfigMap comes from the cache;
// a Secret through the uncached APIReader, as the keys Secret does, so no
// Secret is ever cached. data is the bundle encoded anew. problem describes a
// bundle that is missing or invalid; err is a failed read other than
// not-found.
func (r *DingoNodeReconciler) readCABundle(
	ctx context.Context,
	dn *dingov1alpha1.DingoNode,
	ref *dingov1alpha1.CABundleRef,
) (data []byte, problem string, err error) {
	key := resources.CABundleKey(ref)
	var what string
	if ref.ConfigMapName != "" {
		what = fmt.Sprintf("ConfigMap %q key %q", ref.ConfigMapName, key)
		cm := &corev1.ConfigMap{}
		err = r.Get(ctx, types.NamespacedName{
			Name: ref.ConfigMapName, Namespace: dn.Namespace,
		}, cm)
		if err == nil {
			if v, ok := cm.Data[key]; ok {
				data = []byte(v)
			} else {
				data = cm.BinaryData[key]
			}
		}
	} else {
		what = fmt.Sprintf("Secret %q key %q", ref.SecretName, key)
		if r.APIReader == nil {
			return nil, "", errors.New("no reader for the client CA Secret")
		}
		secret := &corev1.Secret{}
		err = r.APIReader.Get(ctx, types.NamespacedName{
			Name: ref.SecretName, Namespace: dn.Namespace,
		}, secret)
		if err == nil {
			data = secret.Data[key]
		}
	}
	if apierrors.IsNotFound(err) {
		return nil, "Bark client CA " + what + " not found", nil
	}
	if err != nil {
		return nil, "", fmt.Errorf("read Bark client CA %s: %w", what, err)
	}
	bundle, verr := normalizeCABundlePEM(data)
	if verr != nil {
		return nil, fmt.Sprintf("Bark client CA %s: %v", what, verr), nil
	}
	return bundle, "", nil
}

// barkClientIdentities returns the principals of the DingoClients that
// authorize something on the node. A failed list is an error, never an empty
// result: rendering no clients would revoke every one of them.
func (r *DingoNodeReconciler) barkClientIdentities(
	ctx context.Context,
	dn *dingov1alpha1.DingoNode,
) ([]resources.BarkClientIdentity, error) {
	var clients dingov1alpha1.DingoClientList
	if err := r.List(
		ctx, &clients, client.InNamespace(dn.Namespace),
	); err != nil {
		return nil, fmt.Errorf("list DingoClients: %w", err)
	}
	var out []resources.BarkClientIdentity
	for i := range clients.Items {
		if id, ok := resources.BarkClientIdentityFor(
			&clients.Items[i], dn,
		); ok {
			out = append(out, id)
		}
	}
	return out, nil
}

// resolveBarkTLS returns the node's Bark TLS render options and, when two
// client CA bundles are merged, the merged bundle. Every configured bundle is
// validated, also one that is mounted directly. A problem leaves the options
// rendered, so a new StatefulSet never starts with less protection than the
// spec asks for: it waits on a volume it cannot mount, or mounts the one
// bundle as it is. An invalid bundle returns no merged bundle, so the merged
// ConfigMap keeps its last valid content.
func (r *DingoNodeReconciler) resolveBarkTLS(
	ctx context.Context,
	dn *dingov1alpha1.DingoNode,
) (*resources.BarkTLSRenderOptions, []byte, *barkTLSProblem, error) {
	if !resources.UsesBarkTLS(dn) {
		return nil, nil, nil, nil
	}
	ids, err := r.barkClientIdentities(ctx, dn)
	if err != nil {
		return nil, nil, nil, err
	}
	opts := resources.ResolveBarkTLS(dn, ids)
	if resources.BarkIssuer(dn) != nil && !r.CertManagerCRD {
		return opts, nil, &barkTLSProblem{
			reason: reasonCertManagerUnavailable,
			message: "apis.barkTLS.clusterCA.issuerRef needs cert-manager, " +
				"whose Certificate CRD is not installed",
		}, nil
	}
	var merged []byte
	merges := resources.BarkMergesClientCA(dn)
	for _, ref := range resources.BarkCABundles(dn) {
		data, problem, err := r.readCABundle(ctx, dn, ref)
		if err != nil {
			return nil, nil, nil, err
		}
		if problem != "" {
			return opts, nil, &barkTLSProblem{
				reason: reasonBarkClientCAInvalid, message: problem,
			}, nil
		}
		if merges {
			merged = append(merged, data...)
		}
	}
	pending, err := r.barkServerCertificatePending(ctx, dn)
	if err != nil {
		return nil, nil, nil, err
	}
	if pending != "" {
		return opts, merged, &barkTLSProblem{
			reason: reasonBarkCertificatePending, message: pending,
		}, nil
	}
	return opts, merged, nil, nil
}

// barkServerCertificatePending reports why the server Certificate that
// clusterCA.issuerRef requests has not yet been issued into the Secret the
// spec names: until it is, that Secret may not exist, and a pod rolled onto it
// would not start. status.revision counts issuances into any earlier
// spec.secretName, so it proves the Secret only while the live template
// already mounts it, and then a renewal or reissue never holds the template. A
// template about to move to another Secret waits for Ready at the current
// generation instead. The Secret itself is not read: its name is arbitrary and
// the operator may have no grant on it.
func (r *DingoNodeReconciler) barkServerCertificatePending(
	ctx context.Context,
	dn *dingov1alpha1.DingoNode,
) (string, error) {
	if resources.BarkIssuer(dn) == nil || !r.CertManagerCRD {
		return "", nil
	}
	name := resources.BarkServerCertificateName(dn)
	u := resources.NewCertificate()
	err := r.Get(ctx, types.NamespacedName{
		Name: name, Namespace: dn.Namespace,
	}, u)
	if apierrors.IsNotFound(err) {
		return fmt.Sprintf("Bark server certificate %q not issued yet", name),
			nil
	}
	if err != nil {
		return "", fmt.Errorf("read certificate %q: %w", name, err)
	}
	want := resources.BarkServerSecretName(dn)
	pending := func(why string) string {
		return fmt.Sprintf(
			"Bark server certificate %q not issued yet into Secret %q: %s",
			name, want, why,
		)
	}
	if got, _, _ := unstructured.NestedString(
		u.Object, "spec", "secretName",
	); got != want {
		return pending(fmt.Sprintf("it still names Secret %q", got)), nil
	}
	ready, msg := certificateReady(u)
	currentGen := certificateReadyGeneration(u) == u.GetGeneration()
	if ready && currentGen {
		return "", nil
	}
	if _, hasRevision, _ := unstructured.NestedInt64(
		u.Object, "status", "revision",
	); hasRevision {
		live, err := r.liveTemplate(ctx, dn)
		if err != nil {
			return "", err
		}
		// Without a StatefulSet there is no running pod to protect.
		if live == nil || resources.TemplateBarkServerSecret(*live) == want {
			return "", nil
		}
	}
	if !currentGen {
		return pending("cert-manager has not observed its latest spec"), nil
	}
	return pending(msg), nil
}

// rejectBarkTLS reports barkTLS that cannot be applied, as BarkTLSValid=False
// and Degraded, with a Warning Event.
func (r *DingoNodeReconciler) rejectBarkTLS(
	ctx context.Context,
	dn *dingov1alpha1.DingoNode,
	p *barkTLSProblem,
) {
	log.FromContext(ctx).Info("Bark TLS refused", "problem", p.message)
	if r.Recorder != nil {
		r.Recorder.Eventf(
			dn, nil, corev1.EventTypeWarning, p.reason, "ValidateBarkTLS",
			"%s", p.message,
		)
	}
	meta.SetStatusCondition(&dn.Status.Conditions, metav1.Condition{
		Type:               condBarkTLSValid,
		Status:             metav1.ConditionFalse,
		Reason:             p.reason,
		Message:            p.message,
		ObservedGeneration: dn.Generation,
	})
	meta.SetStatusCondition(&dn.Status.Conditions, metav1.Condition{
		Type:               condDegraded,
		Status:             metav1.ConditionTrue,
		Reason:             p.reason,
		Message:            p.message,
		ObservedGeneration: dn.Generation,
	})
}

// recordBarkTLS sets BarkTLSValid from the outcome of resolveBarkTLS.
func (r *DingoNodeReconciler) recordBarkTLS(
	ctx context.Context,
	dn *dingov1alpha1.DingoNode,
	p *barkTLSProblem,
) {
	switch {
	case !resources.UsesBarkTLS(dn):
		meta.RemoveStatusCondition(&dn.Status.Conditions, condBarkTLSValid)
	case p != nil:
		r.rejectBarkTLS(ctx, dn, p)
	default:
		meta.SetStatusCondition(&dn.Status.Conditions, metav1.Condition{
			Type:               condBarkTLSValid,
			Status:             metav1.ConditionTrue,
			Reason:             reasonBarkTLSAccepted,
			Message:            "Bark TLS settings applied",
			ObservedGeneration: dn.Generation,
		})
	}
}

// barkCertificate is a cert-manager Certificate barkTLS can need.
type barkCertificate struct {
	name string
	want bool
	spec func(*dingov1alpha1.DingoNode) resources.CertificateSpec
}

func barkCertificates(dn *dingov1alpha1.DingoNode) []barkCertificate {
	return []barkCertificate{
		{
			resources.BarkServerCertificateName(dn),
			resources.BarkIssuer(dn) != nil,
			resources.BarkServerCertificate,
		},
		{
			resources.BarkOperatorClientCertificateName(dn),
			resources.BarkRequestsOperatorClientCert(dn),
			resources.BarkOperatorClientCertificate,
		},
	}
}

// applyBarkTLS writes the objects barkTLS needs ahead of the pod that mounts
// them: the merged client CA ConfigMap, when merged is set, and the
// cert-manager Certificates. An object of the same name that dn does not
// control is refused, never overwritten. cleanupBarkTLS removes those no
// longer needed.
func (r *DingoNodeReconciler) applyBarkTLS(
	ctx context.Context,
	dn *dingov1alpha1.DingoNode,
	merged []byte,
	problem *barkTLSProblem,
) error {
	if merged != nil {
		if err := r.upsertBarkClientCA(ctx, dn, merged); err != nil {
			return err
		}
	}
	if !r.CertManagerCRD {
		return nil
	}
	if problem != nil && problem.reason == reasonCertManagerUnavailable {
		return nil
	}
	for _, c := range barkCertificates(dn) {
		if !c.want {
			continue
		}
		if err := upsertCertificate(
			ctx, r.Client, dn, c.name, resources.Labels(dn), c.spec(dn),
		); err != nil {
			return err
		}
	}
	return nil
}

// cleanupBarkTLS removes the objects barkTLS no longer needs. Call it only
// once the rendered pod template is applied: a pod restarted on a held template
// still mounts them. An agent move is fenced on the old template without being
// held, so what the live template mounts is checked as well, uncached.
func (r *DingoNodeReconciler) cleanupBarkTLS(
	ctx context.Context,
	dn *dingov1alpha1.DingoNode,
) error {
	caName := resources.BarkClientCAConfigMapName(dn)
	serverName := resources.BarkServerCertificateName(dn)
	var caUnneeded bool
	if !resources.BarkMergesClientCA(dn) {
		var err error
		caUnneeded, err = controlsObject(
			ctx, r.Client, dn, &corev1.ConfigMap{}, caName,
		)
		if err != nil {
			return err
		}
	}
	var certs []string
	serverSecret := ""
	if r.CertManagerCRD {
		for _, c := range barkCertificates(dn) {
			if c.want {
				continue
			}
			u := resources.NewCertificate()
			ok, err := controlsObject(ctx, r.Client, dn, u, c.name)
			if err != nil {
				return err
			}
			if !ok {
				continue
			}
			certs = append(certs, c.name)
			if c.name == serverName {
				serverSecret, _, _ = unstructured.NestedString(
					u.Object, "spec", "secretName",
				)
			}
		}
	}
	if !caUnneeded && len(certs) == 0 {
		return nil
	}
	sts := &appsv1.StatefulSet{}
	if err := r.uncachedReader().Get(
		ctx, client.ObjectKeyFromObject(dn), sts,
	); err != nil {
		return fmt.Errorf("read statefulset: %w", err)
	}
	live := sts.Spec.Template
	if caUnneeded &&
		resources.TemplateBarkClientCAConfigMap(live) != caName {
		if err := deleteControlledObject(
			ctx, r.Client, dn, &corev1.ConfigMap{}, caName,
		); err != nil {
			return err
		}
	}
	// A server Secret the spec still names is the user's to renew now, so its
	// Certificate goes although the pod mounts the Secret.
	mounted := resources.TemplateBarkServerSecret(live)
	keepServer := mounted != "" && mounted == serverSecret &&
		mounted != resources.BarkServerSecretName(dn)
	for _, name := range certs {
		if name == serverName && keepServer {
			continue
		}
		if err := deleteControlledObject(
			ctx, r.Client, dn, resources.NewCertificate(), name,
		); err != nil {
			return err
		}
	}
	return nil
}

func (r *DingoNodeReconciler) upsertBarkClientCA(
	ctx context.Context,
	dn *dingov1alpha1.DingoNode,
	merged []byte,
) error {
	cm := &corev1.ConfigMap{
		ObjectMeta: objectMeta(
			resources.BarkClientCAConfigMapName(dn), dn.Namespace,
		),
	}
	err := createOrUpdateWithRetry(ctx, r.Client, cm, func() error {
		if cm.UID != "" && !metav1.IsControlledBy(cm, dn) {
			return fmt.Errorf("configmap %q %w", cm.Name, errNotControlled)
		}
		cm.Labels = resources.Labels(dn)
		cm.Data = map[string]string{resources.BarkCAKey: string(merged)}
		cm.BinaryData = nil
		return ctrl.SetControllerReference(dn, cm, r.Scheme)
	})
	if err != nil {
		return fmt.Errorf("apply Bark client CA configmap: %w", err)
	}
	return nil
}

// upsertCertificate applies a cert-manager Certificate that owner controls.
func upsertCertificate(
	ctx context.Context,
	c client.Client,
	owner client.Object,
	name string,
	labels map[string]string,
	spec resources.CertificateSpec,
) error {
	u := resources.NewCertificate()
	u.SetName(name)
	u.SetNamespace(owner.GetNamespace())
	err := createOrUpdateWithRetry(ctx, c, u, func() error {
		if u.GetUID() != "" && !metav1.IsControlledBy(u, owner) {
			return fmt.Errorf("certificate %q %w", name, errNotControlled)
		}
		u.SetLabels(labels)
		u.Object["spec"] = spec.Map()
		return ctrl.SetControllerReference(owner, u, c.Scheme())
	})
	if err != nil {
		return fmt.Errorf("apply certificate %q: %w", name, err)
	}
	return nil
}

// controlsObject reads the named object into obj and reports whether it exists
// and owner controls it.
func controlsObject(
	ctx context.Context,
	c client.Client,
	owner client.Object,
	obj client.Object,
	name string,
) (bool, error) {
	key := types.NamespacedName{Name: name, Namespace: owner.GetNamespace()}
	if err := c.Get(ctx, key, obj); err != nil {
		return false, client.IgnoreNotFound(err)
	}
	return metav1.IsControlledBy(obj, owner), nil
}

// deleteControlledObject deletes the named object when owner controls it,
// and leaves anything else of that name alone.
func deleteControlledObject(
	ctx context.Context,
	c client.Client,
	owner client.Object,
	obj client.Object,
	name string,
) error {
	ok, err := controlsObject(ctx, c, owner, obj, name)
	if err != nil || !ok {
		return err
	}
	if err := c.Delete(ctx, obj); client.IgnoreNotFound(err) != nil {
		return fmt.Errorf("delete %s: %w", name, err)
	}
	return nil
}

// certificateReady reports cert-manager's Ready condition of a Certificate.
func certificateReady(u *unstructured.Unstructured) (bool, string) {
	conds, _, _ := unstructured.NestedSlice(u.Object, "status", "conditions")
	for _, c := range conds {
		m, ok := c.(map[string]any)
		if !ok || m["type"] != "Ready" {
			continue
		}
		msg, _ := m["message"].(string)
		return m["status"] == "True", msg
	}
	return false, "cert-manager has not reported the Certificate Ready"
}

// certificateReadyGeneration returns the metadata.generation cert-manager set
// the Ready condition for, or 0 when it has not reported one.
func certificateReadyGeneration(u *unstructured.Unstructured) int64 {
	conds, _, _ := unstructured.NestedSlice(u.Object, "status", "conditions")
	for _, c := range conds {
		if m, ok := c.(map[string]any); ok && m["type"] == "Ready" {
			gen, _ := m["observedGeneration"].(int64)
			return gen
		}
	}
	return 0
}

// BarkClientForNode returns an mTLS client for the node's Bark listener: the
// operator's client certificate, and the cluster CA bundle (or the client
// Secret's ca.crt) to verify the server. Secrets are read on demand through
// the uncached APIReader. The operator pod needs the Bark NetworkPolicy grant
// to reach the listener.
func (r *DingoNodeReconciler) BarkClientForNode(
	ctx context.Context,
	dn *dingov1alpha1.DingoNode,
) (*barkclient.Client, error) {
	cfg, err := r.barkClientConfig(ctx, dn)
	if err != nil {
		return nil, err
	}
	return barkclient.NewClient(cfg)
}

// barkClientConfig is the client configuration BarkClientForNode dials with.
func (r *DingoNodeReconciler) barkClientConfig(
	ctx context.Context,
	dn *dingov1alpha1.DingoNode,
) (barkclient.Config, error) {
	if !resources.UsesBarkTLS(dn) || dn.Spec.APIs.Bark == 0 {
		return barkclient.Config{}, errors.New(
			"node does not serve Bark over TLS",
		)
	}
	name := resources.BarkOperatorClientSecretName(dn)
	if name == "" {
		return barkclient.Config{}, errors.New(
			"apis.barkTLS names no operator client certificate",
		)
	}
	if r.APIReader == nil {
		return barkclient.Config{}, errors.New(
			"no reader for the operator client Secret",
		)
	}
	secret := &corev1.Secret{}
	if err := r.APIReader.Get(ctx, types.NamespacedName{
		Name: name, Namespace: dn.Namespace,
	}, secret); err != nil {
		return barkclient.Config{}, fmt.Errorf(
			"read operator client secret %q: %w", name, err,
		)
	}
	// barkclient.NewClient takes neither as a client with no certificate, so
	// an unfilled Secret would silently dial Bark anonymously.
	certPEM := secret.Data[corev1.TLSCertKey]
	keyPEM := secret.Data[corev1.TLSPrivateKeyKey]
	if len(certPEM) == 0 || len(keyPEM) == 0 {
		return barkclient.Config{}, fmt.Errorf(
			"operator client secret %q needs both %s and %s",
			name, corev1.TLSCertKey, corev1.TLSPrivateKeyKey,
		)
	}
	ca := secret.Data["ca.crt"]
	if ref := resources.BarkClusterCABundle(dn); ref != nil {
		data, problem, err := r.readCABundle(ctx, dn, ref)
		if err != nil {
			return barkclient.Config{}, err
		}
		if problem != "" {
			return barkclient.Config{}, errors.New(problem)
		}
		ca = data
	}
	if len(ca) == 0 {
		return barkclient.Config{}, errors.New(
			"no CA to verify Bark: set apis.barkTLS.clusterCA.caBundle or " +
				"ca.crt in the operator client Secret",
		)
	}
	host := dn.Name + "." + dn.Namespace + ".svc"
	return barkclient.Config{
		Endpoint: "https://" + host + ":" +
			strconv.FormatInt(int64(dn.Spec.APIs.Bark), 10),
		ServerName: host,
		CACert:     ca,
		ClientCert: certPEM,
		ClientKey:  keyPEM,
	}, nil
}
