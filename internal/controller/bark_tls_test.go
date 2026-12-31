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
	"slices"
	"testing"

	dingov1alpha1 "github.com/blinklabs-io/dingo-operator/api/v1alpha1"
	"github.com/blinklabs-io/dingo-operator/internal/resources"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestNormalizeCABundlePEM(t *testing.T) {
	cert1, key := testClientCertPair(t)
	cert2, _ := testClientCertPair(t)
	tests := []struct {
		name string
		data []byte
		out  []byte
		want string
	}{
		{name: "one certificate", data: cert1, out: cert1},
		{
			name: "two certificates with whitespace",
			data: append(
				append(append([]byte("\n  "), cert1...), '\n'),
				cert2...),
			out: append(slices.Clone(cert1), cert2...),
		},
		{
			name: "CRLF line endings",
			data: bytes.ReplaceAll(cert1, []byte("\n"), []byte("\r\n")),
			out:  cert1,
		},
		{
			name: "no final newline",
			data: bytes.TrimSpace(cert1),
			out:  cert1,
		},
		{
			name: "unclosed private key, then a certificate",
			data: append(unclosedPEM(key), cert1...),
			want: "truncated",
		},
		{
			name: "truncated certificate, then a certificate",
			data: append(unclosedPEM(cert2), cert1...),
			want: "truncated",
		},
		{
			name: "certificate, then an unclosed private key and another",
			data: slices.Concat(cert1, unclosedPEM(key), cert2),
			want: "block 2",
		},
		{
			name: "certificate BEGIN closed as a private key",
			data: slices.Concat(
				[]byte("-----BEGIN CERTIFICATE-----\n"),
				bytes.SplitN(key, []byte("\n"), 2)[1], cert1,
			),
			want: "truncated",
		},
		{
			name: "undecodable certificate, then a certificate",
			data: append([]byte("-----BEGIN CERTIFICATE-----\n!!!!\n"+
				"-----END CERTIFICATE-----\n"), cert1...),
			want: "malformed",
		},
		{
			name: "text after the END line",
			data: slices.Concat(bytes.TrimSpace(cert1), []byte(" garbage\n")),
			want: "malformed",
		},
		{name: "empty", data: nil, want: "no certificate"},
		{
			name: "whitespace only",
			data: []byte(" \n\t"),
			want: "no certificate",
		},
		{name: "private key", data: key, want: `"PRIVATE KEY"`},
		{
			name: "certificate then key",
			data: append(append([]byte{}, cert1...), key...),
			want: "block 2",
		},
		{
			name: "leading text",
			data: append([]byte("subject=CN\n"), cert1...),
			want: "outside PEM blocks",
		},
		{
			name: "trailing text",
			data: append(append([]byte{}, cert1...), []byte("garbage")...),
			want: "outside PEM blocks",
		},
		{
			name: "truncated",
			data: cert1[:len(cert1)-30],
			want: "truncated",
		},
		{
			name: "not a certificate inside",
			data: []byte("-----BEGIN CERTIFICATE-----\nAAAA\n" +
				"-----END CERTIFICATE-----\n"),
			want: "does not parse",
		},
		{
			name: "headers",
			data: bytes.Replace(cert1, []byte("-----\n"),
				[]byte("-----\nProc-Type: 4,ENCRYPTED\n\n"), 1),
			want: "headers",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := normalizeCABundlePEM(tc.data)
			if tc.want == "" {
				require.NoError(t, err)
				assert.Equal(t, string(tc.out), string(got))
				return
			}
			require.ErrorContains(t, err, tc.want)
			assert.Empty(t, got)
		})
	}
}

// unclosedPEM drops a PEM block's END line.
func unclosedPEM(data []byte) []byte {
	return slices.Clone(data[:bytes.Index(data, []byte("-----END "))])
}

// A key flattened onto one line is all BEGIN line; it must not be quoted as
// the block's type in a status message.
func TestNormalizeCABundlePEMDoesNotQuoteAKey(t *testing.T) {
	_, key := testClientCertPair(t)
	body := string(bytes.Split(key, []byte("\n"))[1])
	flat := bytes.ReplaceAll(bytes.TrimSpace(key), []byte("\n"), []byte(" "))
	for name, data := range map[string][]byte{
		"flattened": flat, "unclosed": unclosedPEM(key), "whole": key,
	} {
		_, err := normalizeCABundlePEM(data)
		require.Error(t, err, name)
		assert.NotContains(t, err.Error(), body, name)
	}
}

// TestResolveBarkTLSValidatesEveryBundle covers one bundle, which is mounted
// directly, as well as two, which are merged.
func TestResolveBarkTLSValidatesEveryBundle(t *testing.T) {
	ctx := context.Background()
	cluster, key := testClientCertPair(t)
	clients, _ := testClientCertPair(t)
	leaky := append(unclosedPEM(key), clients...)
	tests := []struct {
		name          string
		mutate        func(*dingov1alpha1.BarkTLSSpec)
		clusterBundle []byte
		clientsBundle []byte
		wantMerged    []byte
		wantProblem   string
	}{
		{
			name:          "two bundles",
			clusterBundle: append([]byte("\n"), cluster...),
			clientsBundle: clients,
			wantMerged:    slices.Concat(cluster, clients),
		},
		{
			name:          "two bundles, unclosed key in one",
			clusterBundle: cluster, clientsBundle: leaky,
			wantProblem: "truncated",
		},
		{
			name:          "one ConfigMap bundle",
			mutate:        func(s *dingov1alpha1.BarkTLSSpec) { s.ClientsCA = nil },
			clusterBundle: cluster,
		},
		{
			name:        "one ConfigMap bundle, missing",
			mutate:      func(s *dingov1alpha1.BarkTLSSpec) { s.ClientsCA = nil },
			wantProblem: `ConfigMap "cluster-ca" key "ca.crt" not found`,
		},
		{
			name:          "one Secret bundle",
			mutate:        func(s *dingov1alpha1.BarkTLSSpec) { s.ClusterCA = nil },
			clientsBundle: clients,
		},
		{
			name:        "one Secret bundle, missing",
			mutate:      func(s *dingov1alpha1.BarkTLSSpec) { s.ClusterCA = nil },
			wantProblem: `Secret "clients-ca" key "ca.crt" not found`,
		},
		{
			name:          "one Secret bundle holding a key",
			mutate:        func(s *dingov1alpha1.BarkTLSSpec) { s.ClusterCA = nil },
			clientsBundle: key,
			wantProblem:   `"PRIVATE KEY"`,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			b := fake.NewClientBuilder().WithScheme(watchScheme(t))
			if tc.clusterBundle != nil {
				b = b.WithObjects(&corev1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{
						Name: "cluster-ca", Namespace: "a",
					},
					Data: map[string]string{
						"ca.crt": string(tc.clusterBundle),
					},
				})
			}
			if tc.clientsBundle != nil {
				b = b.WithObjects(&corev1.Secret{
					ObjectMeta: metav1.ObjectMeta{
						Name: "clients-ca", Namespace: "a",
					},
					Data: map[string][]byte{"ca.crt": tc.clientsBundle},
				})
			}
			c := b.Build()
			dn := barkTLSRelay("a")
			if tc.mutate != nil {
				tc.mutate(dn.Spec.APIs.BarkTLS)
			}
			r := &DingoNodeReconciler{Client: c, APIReader: c}
			opts, merged, problem, err := r.resolveBarkTLS(ctx, dn)
			require.NoError(t, err)
			require.NotNil(t, opts)
			assert.Equal(t, string(tc.wantMerged), string(merged))
			if tc.wantProblem == "" {
				assert.Nil(t, problem)
				return
			}
			require.NotNil(t, problem)
			assert.Equal(t, reasonBarkClientCAInvalid, problem.reason)
			assert.Contains(t, problem.message, tc.wantProblem)
		})
	}
}

func TestKeyBundleRefsIncludesBarkSecrets(t *testing.T) {
	dn := &dingov1alpha1.DingoNode{
		ObjectMeta: metav1.ObjectMeta{Name: "relay", Namespace: "ns"},
		Spec: dingov1alpha1.DingoNodeSpec{
			Role:    dingov1alpha1.RoleRelay,
			Network: "preview",
			APIs: &dingov1alpha1.APISpec{
				Bark: 3003,
				BarkTLS: &dingov1alpha1.BarkTLSSpec{
					ClusterCA: &dingov1alpha1.BarkCASpec{
						IssuerRef: &dingov1alpha1.CertManagerIssuerRef{
							Name: "c",
						},
						CABundle: &dingov1alpha1.CABundleRef{
							SecretName: "cluster-ca",
						},
					},
				},
			},
		},
	}
	// One Secret bundle is mounted directly, and still read to validate it.
	want := []string{
		"cluster-ca", resources.BarkOperatorClientCertificateName(dn),
	}
	assert.Equal(t, want, keyBundleRefs(dn))
	dn.Spec.APIs.BarkTLS.ClientsCA = &dingov1alpha1.BarkCASpec{
		CABundle: &dingov1alpha1.CABundleRef{ConfigMapName: "clients-ca"},
	}
	assert.Equal(t, want, keyBundleRefs(dn))
}

func TestBarkWatchMappers(t *testing.T) {
	bark := barkTLSRelay("a")
	bark.Name = "bark"
	bark.Labels = map[string]string{"tier": "archive"}
	plain := watchNode("a", "plain", "")
	plain.Labels = map[string]string{"tier": "archive"}
	other := barkTLSRelay("b")
	c := fake.NewClientBuilder().
		WithScheme(watchScheme(t)).
		WithObjects(bark, plain, other).
		Build()
	r := &DingoNodeReconciler{Client: c}
	ctx := context.Background()

	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "cluster-ca", Namespace: "a"},
	}
	assert.Equal(
		t,
		[]string{"a/bark"},
		requestNames(r.dingoNodesForConfigMap(ctx, cm)),
	)

	dc := &dingov1alpha1.DingoClient{
		ObjectMeta: metav1.ObjectMeta{Name: "x", Namespace: "a"},
		Spec: dingov1alpha1.DingoClientSpec{
			NodeSelector: &metav1.LabelSelector{
				MatchLabels: map[string]string{"tier": "archive"},
			},
		},
	}
	// Only nodes serving barkTLS render clients.
	assert.Equal(
		t,
		[]string{"a/bark"},
		requestNames(r.dingoNodesForDingoClient(ctx, dc)),
	)
	assert.Empty(t, r.dingoNodesForDingoClient(ctx, &corev1.ConfigMap{}))
}

func barkClientNode(withClusterCA bool) *dingov1alpha1.DingoNode {
	dn := barkTLSRelay("a")
	dn.Spec.APIs.BarkTLS.OperatorClient = &dingov1alpha1.BarkOperatorClientSpec{
		ClientCertSecretRef: "op-client",
	}
	if !withClusterCA {
		dn.Spec.APIs.BarkTLS.ClusterCA = nil
	}
	return dn
}

func TestBarkClientConfig(t *testing.T) {
	ctx := context.Background()
	clientCrt, clientKey := testClientCertPair(t)
	secretCA, _ := testClientCertPair(t)
	clusterCA, _ := testClientCertPair(t)
	opSecret := func(ca []byte) *corev1.Secret {
		data := map[string][]byte{
			corev1.TLSCertKey:       clientCrt,
			corev1.TLSPrivateKeyKey: clientKey,
		}
		if ca != nil {
			data["ca.crt"] = ca
		}
		return &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "op-client", Namespace: "a"},
			Data:       data,
		}
	}
	clusterCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "cluster-ca", Namespace: "a"},
		Data:       map[string]string{"ca.crt": string(clusterCA)},
	}
	tests := []struct {
		name          string
		withClusterCA bool
		objects       []client.Object
		wantCA        []byte
		wantErr       string
	}{
		{
			name:          "cluster CA bundle wins over the Secret's ca.crt",
			withClusterCA: true,
			objects:       []client.Object{opSecret(secretCA), clusterCM},
			wantCA:        clusterCA,
		},
		{
			name:    "the Secret's ca.crt without a cluster CA bundle",
			objects: []client.Object{opSecret(secretCA)},
			wantCA:  secretCA,
		},
		{
			name:    "no CA at all",
			objects: []client.Object{opSecret(nil)},
			wantErr: "no CA to verify Bark",
		},
		{
			name:          "missing client Secret",
			withClusterCA: true,
			objects:       []client.Object{clusterCM},
			wantErr:       `read operator client secret "op-client"`,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := fake.NewClientBuilder().
				WithScheme(watchScheme(t)).
				WithObjects(tc.objects...).
				Build()
			r := &DingoNodeReconciler{Client: c, APIReader: c}
			dn := barkClientNode(tc.withClusterCA)
			cfg, err := r.barkClientConfig(ctx, dn)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, "https://relay.a.svc:3003", cfg.Endpoint)
			assert.Equal(t, "relay.a.svc", cfg.ServerName)
			assert.Equal(t, tc.wantCA, cfg.CACert)
			assert.Equal(t, clientCrt, cfg.ClientCert)
			assert.Equal(t, clientKey, cfg.ClientKey)
			bc, err := r.BarkClientForNode(ctx, dn)
			require.NoError(t, err)
			bc.Close()
		})
	}
}

// A cluster CA bundle is set, so only the missing client identity can fail.
func TestBarkClientForNodeRequiresClientIdentity(t *testing.T) {
	ctx := context.Background()
	crt, key := testClientCertPair(t)
	tests := []struct {
		name string
		data map[string][]byte
	}{
		{name: "empty Secret"},
		{
			name: "empty values",
			data: map[string][]byte{
				corev1.TLSCertKey: {}, corev1.TLSPrivateKeyKey: {},
			},
		},
		{
			name: "no key",
			data: map[string][]byte{corev1.TLSCertKey: crt},
		},
		{
			name: "no certificate",
			data: map[string][]byte{corev1.TLSPrivateKeyKey: key},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := fake.NewClientBuilder().
				WithScheme(watchScheme(t)).
				WithObjects(
					&corev1.ConfigMap{
						ObjectMeta: metav1.ObjectMeta{
							Name: "cluster-ca", Namespace: "a",
						},
						Data: map[string]string{"ca.crt": string(crt)},
					},
					&corev1.Secret{
						ObjectMeta: metav1.ObjectMeta{
							Name: "op-client", Namespace: "a",
						},
						Data: tc.data,
					},
				).
				Build()
			r := &DingoNodeReconciler{Client: c, APIReader: c}
			bc, err := r.BarkClientForNode(ctx, barkClientNode(true))
			require.ErrorContains(t, err,
				`operator client secret "op-client" needs both`)
			assert.Nil(t, bc)
		})
	}
}

func certificateScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := watchScheme(t)
	scheme.AddKnownTypeWithName(
		resources.CertificateGVK, &unstructured.Unstructured{},
	)
	list := resources.CertificateGVK
	list.Kind += "List"
	scheme.AddKnownTypeWithName(list, &unstructured.UnstructuredList{})
	return scheme
}

func barkStatefulSet(
	dn *dingov1alpha1.DingoNode,
	opts *resources.BarkTLSRenderOptions,
) *appsv1.StatefulSet {
	sts := resources.BuildStatefulSet(dn, resources.RenderOptions{
		Replicas: 1, BarkTLS: opts,
	})
	sts.CreationTimestamp = metav1.Now()
	return sts
}

func TestBarkServerCertificatePending(t *testing.T) {
	ctx := context.Background()
	const oldSecret, newSecret = "bark-old", "bark-new"
	issuer := &dingov1alpha1.CertManagerIssuerRef{Name: "cluster-issuer"}
	node := func(secret string) *dingov1alpha1.DingoNode {
		dn := barkTLSRelay("a")
		dn.Spec.APIs.BarkTLS.ServerSecretRef = secret
		dn.Spec.APIs.BarkTLS.ClusterCA.IssuerRef = issuer
		return dn
	}
	dn := node(newSecret)
	live := func(secret string) client.Object {
		old := node(secret)
		return barkStatefulSet(old, resources.ResolveBarkTLS(old, nil))
	}
	// cert is at generation 2; revision 0 is a Certificate never issued.
	cert := func(
		secret string, revision int64, ready string, observed int64,
	) client.Object {
		u := resources.NewCertificate()
		u.SetName(resources.BarkServerCertificateName(dn))
		u.SetNamespace("a")
		u.SetGeneration(2)
		status := map[string]any{"conditions": []any{map[string]any{
			"type": "Ready", "status": ready, "message": "reported reason",
			"observedGeneration": observed,
		}}}
		if revision > 0 {
			status["revision"] = revision
		}
		u.Object["spec"] = map[string]any{"secretName": secret}
		u.Object["status"] = status
		return u
	}
	tests := []struct {
		name    string
		noCRD   bool
		objects []client.Object
		want    string
	}{
		{name: "no cert-manager", noCRD: true},
		{name: "certificate absent", want: "not issued yet"},
		{
			name: "never issued",
			objects: []client.Object{
				cert(newSecret, 0, "False", 2), live(oldSecret),
			},
			want: "reported reason",
		},
		{
			name: "never issued, Secret already in the live template",
			objects: []client.Object{
				cert(newSecret, 0, "False", 2), live(newSecret),
			},
			want: "reported reason",
		},
		{
			name:    "issued, no StatefulSet",
			objects: []client.Object{cert(newSecret, 1, "False", 2)},
		},
		{
			name: "renewing in place, Ready",
			objects: []client.Object{
				cert(newSecret, 3, "True", 2), live(newSecret),
			},
		},
		{
			name: "renewal failing in place",
			objects: []client.Object{
				cert(newSecret, 3, "False", 2), live(newSecret),
			},
		},
		{
			name: "reissue in place for a changed spec",
			objects: []client.Object{
				cert(newSecret, 3, "True", 1), live(newSecret),
			},
		},
		{
			name: "renamed, Certificate not updated yet",
			objects: []client.Object{
				cert(oldSecret, 1, "True", 2), live(oldSecret),
			},
			want: `still names Secret "bark-old"`,
		},
		{
			name: "renamed, Ready from the previous generation",
			objects: []client.Object{
				cert(newSecret, 1, "True", 1), live(oldSecret),
			},
			want: "not observed its latest spec",
		},
		{
			name: "renamed, issuing at the current generation",
			objects: []client.Object{
				cert(newSecret, 1, "False", 2), live(oldSecret),
			},
			want: "reported reason",
		},
		{
			name: "renamed, issued at the current generation",
			objects: []client.Object{
				cert(newSecret, 2, "True", 2), live(oldSecret),
			},
		},
		{
			name:    "adopted existing Secret with no revision, no StatefulSet",
			objects: []client.Object{cert(newSecret, 0, "True", 2)},
		},
		{
			name: "adopted existing Secret with no revision, live on new Secret",
			objects: []client.Object{
				cert(newSecret, 0, "True", 2), live(newSecret),
			},
		},
		{
			name: "adopted existing Secret with no revision, live on old Secret",
			objects: []client.Object{
				cert(newSecret, 0, "True", 2), live(oldSecret),
			},
		},
		{
			name: "adopted at previous generation, latest spec unobserved",
			objects: []client.Object{
				cert(newSecret, 0, "True", 1), live(oldSecret),
			},
			want: "not observed its latest spec",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := fake.NewClientBuilder().
				WithScheme(certificateScheme(t)).
				WithObjects(tc.objects...).
				Build()
			r := &DingoNodeReconciler{Client: c, CertManagerCRD: !tc.noCRD}
			got, err := r.barkServerCertificatePending(ctx, dn)
			require.NoError(t, err)
			if tc.want == "" {
				assert.Empty(t, got)
				return
			}
			assert.Contains(t, got, tc.want)
		})
	}
}

// TestCleanupBarkTLSKeepsWhatTheLiveTemplateMounts covers a template that is
// neither held nor applied, as while an agent move is fenced.
func TestCleanupBarkTLSKeepsWhatTheLiveTemplateMounts(t *testing.T) {
	ctx := context.Background()
	issuer := &dingov1alpha1.CertManagerIssuerRef{Name: "cluster-issuer"}
	before := barkTLSRelay("a")
	before.UID = "node-uid"
	before.Spec.APIs.BarkTLS.ServerSecretRef = ""
	before.Spec.APIs.BarkTLS.ClusterCA.IssuerRef = issuer
	manual := func(secret string) *dingov1alpha1.DingoNode {
		dn := barkTLSRelay("a")
		dn.UID = before.UID
		dn.Spec.APIs.BarkTLS.ServerSecretRef = secret
		dn.Spec.APIs.BarkTLS.ClientsCA = nil
		return dn
	}
	after, sameSecret := manual("manual"), manual("relay-bark-tls")
	removed := barkTLSRelay("a")
	removed.UID = before.UID
	removed.Spec.APIs.BarkTLS = nil

	tests := []struct {
		name             string
		dn, live         *dingov1alpha1.DingoNode
		foreign          bool
		wantCA, wantCert bool
	}{
		{
			name: "old template live", dn: after, live: before,
			wantCA: true, wantCert: true,
		},
		{
			name: "barkTLS removed, old template live",
			dn:   removed, live: before, wantCA: true, wantCert: true,
		},
		{name: "new template live", dn: after, live: after},
		{name: "barkTLS removed", dn: removed, live: removed},
		{
			name: "Secret handed to the user",
			dn:   sameSecret, live: sameSecret,
		},
		{
			name: "still needed", dn: before, live: before,
			wantCA: true, wantCert: true,
		},
		{
			name: "not controlled", dn: after, live: after, foreign: true,
			wantCA: true, wantCert: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			scheme := certificateScheme(t)
			cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{
				Name: resources.BarkClientCAConfigMapName(
					before,
				), Namespace: "a",
			}}
			cert := resources.NewCertificate()
			cert.SetName(resources.BarkServerCertificateName(before))
			cert.SetNamespace("a")
			cert.Object["spec"] = resources.BarkServerCertificate(before).Map()
			if !tc.foreign {
				require.NoError(t, ctrl.SetControllerReference(
					before, cm, scheme,
				))
				require.NoError(t, ctrl.SetControllerReference(
					before, cert, scheme,
				))
			}
			c := fake.NewClientBuilder().
				WithScheme(scheme).
				WithObjects(cm, cert, barkStatefulSet(
					tc.live, resources.ResolveBarkTLS(tc.live, nil),
				)).
				Build()
			r := &DingoNodeReconciler{Client: c, CertManagerCRD: true}
			require.NoError(t, r.cleanupBarkTLS(ctx, tc.dn))
			assertExists(t, c, cm, tc.wantCA)
			assertExists(t, c, cert, tc.wantCert)
		})
	}
}

func assertExists(
	t *testing.T,
	c client.Client,
	obj client.Object,
	want bool,
) {
	t.Helper()
	got, ok := obj.DeepCopyObject().(client.Object)
	require.True(t, ok)
	err := c.Get(
		context.Background(), client.ObjectKeyFromObject(obj), got,
	)
	if want {
		require.NoError(t, err, "%s is kept", obj.GetName())
		return
	}
	assert.True(t, apierrors.IsNotFound(err),
		"%s is removed, got %v", obj.GetName(), err)
}

// TestBarkCertificateKeptWhileTemplateHeld moves a node off its issuer while a
// missing client CA holds the template.
func TestBarkCertificateKeptWhileTemplateHeld(t *testing.T) {
	ctx := context.Background()
	scheme := certificateScheme(t)
	ca, _ := testClientCertPair(t)
	issuer := &dingov1alpha1.CertManagerIssuerRef{Name: "cluster-issuer"}
	dn := barkTLSRelay("a")
	dn.UID = "node-uid"
	dn.Spec.APIs.BarkTLS.ServerSecretRef = ""
	dn.Spec.APIs.BarkTLS.ClientsCA = nil
	dn.Spec.APIs.BarkTLS.ClusterCA.IssuerRef = issuer
	sts := barkStatefulSet(dn, resources.ResolveBarkTLS(dn, nil))
	server, operator := resources.NewCertificate(), resources.NewCertificate()
	server.SetName(resources.BarkServerCertificateName(dn))
	server.Object["spec"] = resources.BarkServerCertificate(dn).Map()
	operator.SetName(resources.BarkOperatorClientCertificateName(dn))
	operator.Object["spec"] = resources.BarkOperatorClientCertificate(dn).Map()
	for _, u := range []client.Object{server, operator} {
		u.SetNamespace("a")
		require.NoError(t, ctrl.SetControllerReference(dn, u, scheme))
	}
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(dn, sts, server, operator, &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: "cluster-ca", Namespace: "a"},
			Data:       map[string]string{"ca.crt": string(ca)},
		}).
		Build()
	r := &DingoNodeReconciler{
		Client: c, Scheme: scheme, APIReader: c, CertManagerCRD: true,
	}
	liveSecret := func() string {
		got := &appsv1.StatefulSet{}
		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(sts), got))
		return resources.TemplateBarkServerSecret(got.Spec.Template)
	}

	dn.Spec.APIs.BarkTLS.ServerSecretRef = "manual"
	dn.Spec.APIs.BarkTLS.ClusterCA.IssuerRef = nil
	dn.Spec.APIs.BarkTLS.ClientsCA = &dingov1alpha1.BarkCASpec{
		CABundle: &dingov1alpha1.CABundleRef{SecretName: "clients-ca"},
	}
	require.NoError(t, r.reconcileResources(ctx, dn))
	require.Equal(t, "relay-bark-tls", liveSecret(), "template is held")
	assertExists(t, c, server, true)
	assertExists(t, c, operator, true)

	require.NoError(t, c.Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "clients-ca", Namespace: "a"},
		Data:       map[string][]byte{"ca.crt": ca},
	}))
	require.NoError(t, r.reconcileResources(ctx, dn))
	require.Equal(t, "manual", liveSecret(), "hold cleared")
	assertExists(t, c, server, false)
	assertExists(t, c, operator, false)
}
