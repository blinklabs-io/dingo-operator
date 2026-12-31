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
	"testing"

	dingov1alpha1 "github.com/blinklabs-io/dingo-operator/api/v1alpha1"
	"github.com/blinklabs-io/dingo-operator/internal/resources"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

// barkTLSRelay is a relay that merges a ConfigMap cluster CA and a Secret
// clients CA.
func barkTLSRelay(ns string) *dingov1alpha1.DingoNode {
	return &dingov1alpha1.DingoNode{
		ObjectMeta: metav1.ObjectMeta{Name: "relay", Namespace: ns},
		Spec: dingov1alpha1.DingoNodeSpec{
			Role:    dingov1alpha1.RoleRelay,
			Network: "preview",
			Image:   dingov1alpha1.ImageSpec{Tag: resources.MinBarkTLSVersion},
			APIs: &dingov1alpha1.APISpec{
				Bark: 3003,
				BarkTLS: &dingov1alpha1.BarkTLSSpec{
					ServerSecretRef: "bark-server",
					ClusterCA: &dingov1alpha1.BarkCASpec{
						CABundle: &dingov1alpha1.CABundleRef{
							ConfigMapName: "cluster-ca",
						},
					},
					ClientsCA: &dingov1alpha1.BarkCASpec{
						CABundle: &dingov1alpha1.CABundleRef{
							SecretName: "clients-ca",
						},
					},
				},
			},
		},
	}
}

func createCABundles(
	t *testing.T,
	ctx context.Context,
	c client.Client,
	ns string,
	clients []byte,
) []byte {
	t.Helper()
	cluster, _ := testClientCertPair(t)
	require.NoError(t, c.Create(ctx, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "cluster-ca", Namespace: ns},
		Data:       map[string]string{"ca.crt": string(cluster)},
	}))
	require.NoError(t, c.Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "clients-ca", Namespace: ns},
		Data:       map[string][]byte{"ca.crt": clients},
	}))
	return cluster
}

func nodeEnv(
	t *testing.T,
	ctx context.Context,
	c client.Client,
	ns string,
) map[string]string {
	t.Helper()
	sts := &appsv1.StatefulSet{}
	require.NoError(t, c.Get(ctx, types.NamespacedName{
		Name: "relay", Namespace: ns,
	}, sts))
	ctr, ok := resources.DingoContainer(sts.Spec.Template.Spec)
	require.True(t, ok)
	env := map[string]string{}
	for _, e := range ctr.Env {
		env[e.Name] = e.Value
	}
	return env
}

func TestBarkTLSMergesClientCAsAndAuthorizesClients(t *testing.T) {
	c, ctx := startEnv(t)
	const ns = "bark-merge"
	createNamespace(t, ctx, c, ns)
	clientsCA, _ := testClientCertPair(t)
	clusterCA := createCABundles(t, ctx, c, ns, clientsCA)
	dc := &dingov1alpha1.DingoClient{
		ObjectMeta: metav1.ObjectMeta{Name: "dingoctl", Namespace: ns},
		Spec: dingov1alpha1.DingoClientSpec{
			NodeRefs: []string{"relay"},
			Services: []dingov1alpha1.BarkProtectedService{
				dingov1alpha1.BarkServiceDatabase,
			},
		},
	}
	require.NoError(t, c.Create(ctx, dc))
	dn := barkTLSRelay(ns)
	require.NoError(t, c.Create(ctx, dn))

	r := reconcilerFor(c)
	reconcile(t, ctx, r, "relay", ns)

	cm := &corev1.ConfigMap{}
	require.NoError(t, c.Get(ctx, types.NamespacedName{
		Name: "relay-bark-client-ca", Namespace: ns,
	}, cm))
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(dn), dn))
	assert.True(t, metav1.IsControlledBy(cm, dn))
	assert.Equal(
		t,
		string(clusterCA)+string(clientsCA),
		cm.Data["ca.crt"],
	)
	assert.True(t, meta.IsStatusConditionTrue(
		dn.Status.Conditions, condBarkTLSValid,
	))
	env := nodeEnv(t, ctx, c, ns)
	assert.Equal(t, "bark-merge/dingoctl,system:dingo-operator",
		env["DINGO_BARK_OPERATOR_CLIENT_COMMON_NAMES"])
	assert.Equal(t, "/var/run/dingo-bark-client-ca/ca.crt",
		env["DINGO_BARK_CLIENT_CA_FILE_PATH"])

	cr := &DingoClientReconciler{Client: c}
	_, err := cr.Reconcile(ctx, ctrl.Request{
		NamespacedName: client.ObjectKeyFromObject(dc),
	})
	require.NoError(t, err)
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(dc), dc))
	assert.Equal(t, []string{"relay"}, dc.Status.MatchedNodes)
	assert.True(t, meta.IsStatusConditionTrue(dc.Status.Conditions, condReady))

	// Revoking the last client leaves the operator's name, never an empty
	// list, which Dingo would serve to anonymous callers.
	require.NoError(t, c.Delete(ctx, dc))
	reconcile(t, ctx, r, "relay", ns)
	env = nodeEnv(t, ctx, c, ns)
	assert.Equal(t, "system:dingo-operator",
		env["DINGO_BARK_OPERATOR_CLIENT_COMMON_NAMES"])

	// Dropping the second bundle mounts the first directly and removes the
	// merged ConfigMap.
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(dn), dn))
	dn.Spec.APIs.BarkTLS.ClientsCA = nil
	require.NoError(t, c.Update(ctx, dn))
	reconcile(t, ctx, r, "relay", ns)
	err = c.Get(ctx, types.NamespacedName{
		Name: "relay-bark-client-ca", Namespace: ns,
	}, &corev1.ConfigMap{})
	assert.True(t, apierrors.IsNotFound(err),
		"merged ConfigMap removed, got %v", err)
}

// TestBarkTLSKeepsClientCAWhileTemplateHeld drops the second bundle in an
// update that also holds the template: the live template still mounts the merged
// ConfigMap, so it goes only once the template has moved off it.
func TestBarkTLSKeepsClientCAWhileTemplateHeld(t *testing.T) {
	c, ctx := startEnv(t)
	const ns = "bark-held-ca"
	createNamespace(t, ctx, c, ns)
	clientsCA, _ := testClientCertPair(t)
	createCABundles(t, ctx, c, ns, clientsCA)
	dn := barkTLSRelay(ns)
	require.NoError(t, c.Create(ctx, dn))
	r := reconcilerFor(c)
	reconcile(t, ctx, r, "relay", ns)
	key := client.ObjectKeyFromObject(dn)
	caKey := types.NamespacedName{Name: "relay-bark-client-ca", Namespace: ns}
	mounted := func() string {
		sts := &appsv1.StatefulSet{}
		require.NoError(t, c.Get(ctx, key, sts))
		return resources.TemplateBarkClientCAConfigMap(sts.Spec.Template)
	}
	require.Equal(t, caKey.Name, mounted())

	// No cert-manager is installed, so the issuer holds the template.
	require.NoError(t, c.Get(ctx, key, dn))
	dn.Spec.APIs.BarkTLS.ClientsCA = nil
	issuer := &dingov1alpha1.CertManagerIssuerRef{Name: "cluster"}
	dn.Spec.APIs.BarkTLS.ClusterCA.IssuerRef = issuer
	require.NoError(t, c.Update(ctx, dn))
	for range 2 {
		reconcile(t, ctx, r, "relay", ns)
		require.Equal(t, caKey.Name, mounted(), "template is held")
		require.NoError(t, c.Get(ctx, caKey, &corev1.ConfigMap{}),
			"the held template still mounts the merged ConfigMap")
	}

	require.NoError(t, c.Get(ctx, key, dn))
	dn.Spec.APIs.BarkTLS.ClusterCA.IssuerRef = nil
	require.NoError(t, c.Update(ctx, dn))
	reconcile(t, ctx, r, "relay", ns)
	assert.Equal(t, "cluster-ca", mounted())
	err := c.Get(ctx, caKey, &corev1.ConfigMap{})
	assert.True(t, apierrors.IsNotFound(err),
		"merged ConfigMap removed, got %v", err)
}

func TestBarkTLSRefusesNonCertificateClientCA(t *testing.T) {
	c, ctx := startEnv(t)
	const ns = "bark-badca"
	createNamespace(t, ctx, c, ns)
	_, key := testClientCertPair(t)
	createCABundles(t, ctx, c, ns, key)
	dn := barkTLSRelay(ns)
	require.NoError(t, c.Create(ctx, dn))

	r := reconcilerFor(c)
	recorder := events.NewFakeRecorder(10)
	r.Recorder = recorder
	reconcile(t, ctx, r, "relay", ns)

	err := c.Get(ctx, types.NamespacedName{
		Name: "relay-bark-client-ca", Namespace: ns,
	}, &corev1.ConfigMap{})
	assert.True(t, apierrors.IsNotFound(err),
		"a key never lands in a ConfigMap, got %v", err)
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(dn), dn))
	valid := meta.FindStatusCondition(dn.Status.Conditions, condBarkTLSValid)
	require.NotNil(t, valid)
	assert.Equal(t, metav1.ConditionFalse, valid.Status)
	assert.Equal(t, reasonBarkClientCAInvalid, valid.Reason)
	assert.Contains(t, valid.Message, `"PRIVATE KEY"`)
	degraded := meta.FindStatusCondition(dn.Status.Conditions, condDegraded)
	require.NotNil(t, degraded, "Degraded survives the status write")
	assert.Equal(t, reasonBarkClientCAInvalid, degraded.Reason)
	select {
	case ev := <-recorder.Events:
		assert.Contains(t, ev, reasonBarkClientCAInvalid)
	default:
		t.Fatal("no Warning Event")
	}

	// A valid bundle clears the refusal.
	cert, _ := testClientCertPair(t)
	secret := &corev1.Secret{}
	require.NoError(t, c.Get(ctx, types.NamespacedName{
		Name: "clients-ca", Namespace: ns,
	}, secret))
	secret.Data["ca.crt"] = cert
	require.NoError(t, c.Update(ctx, secret))
	reconcile(t, ctx, r, "relay", ns)
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(dn), dn))
	assert.True(t, meta.IsStatusConditionTrue(
		dn.Status.Conditions, condBarkTLSValid,
	))
	assert.Nil(t, meta.FindStatusCondition(dn.Status.Conditions, condDegraded))
}

// TestBarkTLSHoldsTemplateForSingleInvalidClientCA covers a bundle that is
// mounted directly: an invalid one must not roll a running pod onto it.
func TestBarkTLSHoldsTemplateForSingleInvalidClientCA(t *testing.T) {
	c, ctx := startEnv(t)
	const ns = "bark-single-badca"
	createNamespace(t, ctx, c, ns)
	_, key := testClientCertPair(t)
	createCABundles(t, ctx, c, ns, key)
	dn := barkTLSRelay(ns)
	dn.Spec.APIs.BarkTLS.ClientsCA = nil
	require.NoError(t, c.Create(ctx, dn))
	r := reconcilerFor(c)
	reconcile(t, ctx, r, "relay", ns)
	nodeKey := client.ObjectKeyFromObject(dn)
	mounted := func() string {
		sts := &appsv1.StatefulSet{}
		require.NoError(t, c.Get(ctx, nodeKey, sts))
		return resources.TemplateBarkClientCAConfigMap(sts.Spec.Template)
	}
	require.Equal(t, "cluster-ca", mounted())

	require.NoError(t, c.Get(ctx, nodeKey, dn))
	dn.Spec.APIs.BarkTLS.ClusterCA = nil
	dn.Spec.APIs.BarkTLS.ClientsCA = &dingov1alpha1.BarkCASpec{
		CABundle: &dingov1alpha1.CABundleRef{SecretName: "clients-ca"},
	}
	require.NoError(t, c.Update(ctx, dn))
	reconcile(t, ctx, r, "relay", ns)
	assert.Equal(t, "cluster-ca", mounted(), "template is held")
	require.NoError(t, c.Get(ctx, nodeKey, dn))
	valid := meta.FindStatusCondition(dn.Status.Conditions, condBarkTLSValid)
	require.NotNil(t, valid)
	assert.Equal(t, metav1.ConditionFalse, valid.Status)
	assert.Equal(t, reasonBarkClientCAInvalid, valid.Reason)
}

func TestBarkTLSRefusesUnownedClientCAConfigMap(t *testing.T) {
	c, ctx := startEnv(t)
	const ns = "bark-unowned"
	createNamespace(t, ctx, c, ns)
	clientsCA, _ := testClientCertPair(t)
	createCABundles(t, ctx, c, ns, clientsCA)
	require.NoError(t, c.Create(ctx, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name: "relay-bark-client-ca", Namespace: ns,
		},
		Data: map[string]string{"ca.crt": "someone else's"},
	}))
	require.NoError(t, c.Create(ctx, barkTLSRelay(ns)))

	_, err := reconcilerFor(c).Reconcile(ctx, ctrl.Request{
		NamespacedName: types.NamespacedName{Name: "relay", Namespace: ns},
	})
	require.ErrorIs(t, err, errNotControlled)
	cm := &corev1.ConfigMap{}
	require.NoError(t, c.Get(ctx, types.NamespacedName{
		Name: "relay-bark-client-ca", Namespace: ns,
	}, cm))
	assert.Equal(t, "someone else's", cm.Data["ca.crt"])
	assert.Empty(t, cm.OwnerReferences)
}

func TestBarkTLSWithoutCertManager(t *testing.T) {
	c, ctx := startEnv(t)
	const ns = "bark-nocm"
	createNamespace(t, ctx, c, ns)
	dn := barkTLSRelay(ns)
	dn.Spec.APIs.BarkTLS = &dingov1alpha1.BarkTLSSpec{
		ClusterCA: &dingov1alpha1.BarkCASpec{
			IssuerRef: &dingov1alpha1.CertManagerIssuerRef{Name: "cluster"},
		},
	}
	require.NoError(t, c.Create(ctx, dn))
	reconcile(t, ctx, reconcilerFor(c), "relay", ns)
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(dn), dn))
	valid := meta.FindStatusCondition(dn.Status.Conditions, condBarkTLSValid)
	require.NotNil(t, valid)
	assert.Equal(t, reasonCertManagerUnavailable, valid.Reason)

	dc := &dingov1alpha1.DingoClient{
		ObjectMeta: metav1.ObjectMeta{Name: "dingoctl", Namespace: ns},
		Spec: dingov1alpha1.DingoClientSpec{
			NodeRefs: []string{"relay"},
			Services: []dingov1alpha1.BarkProtectedService{
				dingov1alpha1.BarkServiceDatabase,
			},
			CertManager: &dingov1alpha1.DingoClientCertManagerSpec{
				SecretName: "dingoctl-tls",
				IssuerRef:  dingov1alpha1.CertManagerIssuerRef{Name: "clients"},
			},
		},
	}
	require.NoError(t, c.Create(ctx, dc))
	_, err := (&DingoClientReconciler{Client: c}).Reconcile(ctx, ctrl.Request{
		NamespacedName: client.ObjectKeyFromObject(dc),
	})
	require.NoError(t, err)
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(dc), dc))
	ready := meta.FindStatusCondition(dc.Status.Conditions, condReady)
	require.NotNil(t, ready)
	assert.Equal(t, metav1.ConditionFalse, ready.Status)
	assert.Equal(t, reasonCertManagerUnavailable, ready.Reason)
	assert.Equal(t, "dingoctl-tls", dc.Status.CertificateSecretName)
	assert.Empty(t, dc.Status.MatchedNodes, "no client CA protects nothing")
}

func TestDingoClientSchemaRefusesReservedName(t *testing.T) {
	c, ctx := startEnv(t)
	const ns = "dc-schema"
	createNamespace(t, ctx, c, ns)
	dc := &dingov1alpha1.DingoClient{
		ObjectMeta: metav1.ObjectMeta{Name: "x", Namespace: ns},
		Spec: dingov1alpha1.DingoClientSpec{
			NodeRefs:   []string{"relay"},
			CommonName: "system:dingo-operator",
			Services: []dingov1alpha1.BarkProtectedService{
				dingov1alpha1.BarkServiceDatabase,
			},
		},
	}
	require.ErrorContains(t, c.Create(ctx, dc), "reserved")
	dc.Spec.CommonName = "$(DINGO_BARK_OPERATOR_CLIENT_COMMON_NAMES)"
	require.ErrorContains(t, c.Create(ctx, dc), "spec.commonName")
	dc.Spec.CommonName = ""
	dc.Spec.NodeRefs = nil
	require.ErrorContains(t, c.Create(ctx, dc), "set nodeSelector or nodeRefs")
}

// The operator's certificate from the cluster CA is useless to a Bark that
// trusts the clients CA alone, so the node is refused before anything rolls.
func TestBarkTLSRefusesUntrustedOperatorCertificate(t *testing.T) {
	c, ctx := startEnv(t)
	const ns = "bark-lockout"
	createNamespace(t, ctx, c, ns)
	dn := barkTLSRelay(ns)
	dn.Spec.APIs.BarkTLS.ExtraDNSNames = []string{"bark.example.com"}
	dn.Spec.APIs.BarkTLS.ExtraIPAddresses = []string{"127.0.0.1"}
	dn.Spec.APIs.BarkTLS.ClusterCA = &dingov1alpha1.BarkCASpec{
		IssuerRef: &dingov1alpha1.CertManagerIssuerRef{Name: "cluster"},
	}
	require.NoError(t, c.Create(ctx, dn))
	reconcile(t, ctx, reconcilerFor(c), "relay", ns)
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(dn), dn))
	ready := meta.FindStatusCondition(dn.Status.Conditions, condReady)
	require.NotNil(t, ready)
	assert.Equal(t, "InvalidSpec", ready.Reason)
	assert.Contains(t, ready.Message, "clusterCA.caBundle is required")
	assert.Equal(t, []string{"127.0.0.1"},
		dn.Spec.APIs.BarkTLS.ExtraIPAddresses)
	err := c.Get(ctx, client.ObjectKeyFromObject(dn), &appsv1.StatefulSet{})
	assert.True(t, apierrors.IsNotFound(err), "nothing rolled, got %v", err)
}

// installCertificateCRD serves a Certificate with cert-manager's status
// subresource and an open schema.
func installCertificateCRD(t *testing.T, cfg *rest.Config) {
	t.Helper()
	gvk := resources.CertificateGVK
	open := apiextensionsv1.JSONSchemaProps{
		Type: "object", XPreserveUnknownFields: new(true),
	}
	_, err := envtest.InstallCRDs(cfg, envtest.CRDInstallOptions{
		CRDs: []*apiextensionsv1.CustomResourceDefinition{{
			ObjectMeta: metav1.ObjectMeta{Name: "certificates." + gvk.Group},
			Spec: apiextensionsv1.CustomResourceDefinitionSpec{
				Group: gvk.Group,
				Scope: apiextensionsv1.NamespaceScoped,
				Names: apiextensionsv1.CustomResourceDefinitionNames{
					Kind: gvk.Kind, ListKind: gvk.Kind + "List",
					Plural: "certificates", Singular: "certificate",
				},
				Versions: []apiextensionsv1.CustomResourceDefinitionVersion{{
					Name: gvk.Version, Served: true, Storage: true,
					Subresources: &apiextensionsv1.CustomResourceSubresources{
						Status: &apiextensionsv1.CustomResourceSubresourceStatus{},
					},
					Schema: &apiextensionsv1.CustomResourceValidation{
						OpenAPIV3Schema: &apiextensionsv1.JSONSchemaProps{
							Type: "object",
							Properties: map[string]apiextensionsv1.JSONSchemaProps{
								"spec":   open,
								"status": open,
							},
						},
					},
				}},
			},
		}},
	})
	require.NoError(t, err)
}

// A Certificate stays Ready=True for its previous spec until cert-manager
// observes the new one, which must not carry over to the DingoClient.
func TestDingoClientWaitsForCurrentCertificate(t *testing.T) {
	cfg := startEnvConfig(t)
	installCertificateCRD(t, cfg)
	c, err := client.New(cfg, client.Options{Scheme: certificateScheme(t)})
	require.NoError(t, err)
	ctx := context.Background()
	const ns = "dc-generation"
	createNamespace(t, ctx, c, ns)
	dc := certClient("")
	dc.Namespace, dc.UID = ns, ""
	require.NoError(t, c.Create(ctx, dc))
	key := client.ObjectKeyFromObject(dc)
	r := &DingoClientReconciler{Client: c, CertManagerCRD: true}

	reconciled := func() *metav1.Condition {
		t.Helper()
		_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
		require.NoError(t, err)
		require.NoError(t, c.Get(ctx, key, dc))
		ready := meta.FindStatusCondition(dc.Status.Conditions, condReady)
		require.NotNil(t, ready)
		return ready
	}
	certificate := func(generation int64) *unstructured.Unstructured {
		t.Helper()
		cert := resources.NewCertificate()
		require.NoError(t, c.Get(ctx, key, cert))
		require.Equal(t, generation, cert.GetGeneration())
		return cert
	}
	// observe reports Ready=True as cert-manager does for a generation.
	observe := func(generation int64) {
		t.Helper()
		cert := certificate(generation)
		cert.Object["status"] = map[string]any{"conditions": []any{
			map[string]any{
				"type": "Ready", "status": "True",
				"message":            "Certificate is up to date",
				"observedGeneration": generation,
			},
		}}
		require.NoError(t, c.Status().Update(ctx, cert))
	}

	ready := reconciled()
	assert.Equal(t, metav1.ConditionFalse, ready.Status, "never issued")
	assert.Equal(t, reasonCertificateNotReady, ready.Reason)
	observe(1)
	assert.Equal(t, metav1.ConditionTrue, reconciled().Status)

	dc.Spec.CertManager.SecretName = "admin-tls-2"
	require.NoError(t, c.Update(ctx, dc))
	ready = reconciled()
	stale, _ := certificateReady(certificate(2))
	require.True(t, stale, "the Certificate still reports Ready=True")
	assert.Equal(t, metav1.ConditionFalse, ready.Status)
	assert.Equal(t, reasonCertificateNotReady, ready.Reason)
	assert.Contains(t, ready.Message, "latest spec")

	observe(2)
	assert.Equal(t, metav1.ConditionTrue, reconciled().Status)
	assert.Equal(t, "admin-tls-2", dc.Status.CertificateSecretName)
}
