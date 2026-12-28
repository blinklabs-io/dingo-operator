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
	"testing"

	dingov1alpha1 "github.com/blinklabs-io/dingo-operator/api/v1alpha1"
	"github.com/blinklabs-io/dingo-operator/internal/resources"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

// certClient is a DingoClient of namespace a that requests its certificate.
func certClient(cn string) *dingov1alpha1.DingoClient {
	return &dingov1alpha1.DingoClient{
		ObjectMeta: metav1.ObjectMeta{
			Name: "admin", Namespace: "a", UID: "client-uid",
		},
		Spec: dingov1alpha1.DingoClientSpec{
			CommonName: cn,
			NodeRefs:   []string{"relay"},
			Services: []dingov1alpha1.BarkProtectedService{
				dingov1alpha1.BarkServiceDatabase,
			},
			CertManager: &dingov1alpha1.DingoClientCertManagerSpec{
				SecretName: "admin-tls",
				IssuerRef:  dingov1alpha1.CertManagerIssuerRef{Name: "clients"},
			},
		},
	}
}

func clientCertificate(
	t *testing.T,
	dc *dingov1alpha1.DingoClient,
	owned bool,
) *unstructured.Unstructured {
	t.Helper()
	u := resources.NewCertificate()
	u.SetName(dc.Name)
	u.SetNamespace(dc.Namespace)
	u.SetUID("cert-uid")
	u.Object["spec"] = map[string]any{"secretName": "theirs"}
	if owned {
		require.NoError(t, ctrl.SetControllerReference(
			dc, u, certificateScheme(t),
		))
	}
	return u
}

func dingoClientFake(
	t *testing.T,
	objs ...client.Object,
) *fake.ClientBuilder {
	t.Helper()
	return fake.NewClientBuilder().
		WithScheme(certificateScheme(t)).
		WithStatusSubresource(&dingov1alpha1.DingoClient{}).
		WithObjects(objs...)
}

func TestDingoClientRefusesOperatorCommonName(t *testing.T) {
	ctx := context.Background()
	operatorNode := func(ns, cn string, bark bool) *dingov1alpha1.DingoNode {
		dn := barkTLSRelay(ns)
		dn.Name = "other"
		dn.Spec.APIs.BarkTLS.OperatorClient = &dingov1alpha1.BarkOperatorClientSpec{
			CommonName: cn,
		}
		if !bark {
			dn.Spec.APIs.BarkTLS = nil
		}
		return dn
	}
	tests := []struct {
		name     string
		cn       string
		other    *dingov1alpha1.DingoNode
		conflict bool
	}{
		{
			name:     "explicit name of a node it does not select",
			cn:       "ops",
			other:    operatorNode("a", "ops", true),
			conflict: true,
		},
		{
			name:     "default name of a node it does not select",
			other:    operatorNode("a", "a/admin", true),
			conflict: true,
		},
		{name: "another name", cn: "me", other: operatorNode("a", "ops", true)},
		{
			name: "node without barkTLS", cn: "ops",
			other: operatorNode("a", "ops", false),
		},
		{
			name: "node of another namespace", cn: "ops",
			other: operatorNode("b", "ops", true),
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dc := certClient(tc.cn)
			cert := clientCertificate(t, dc, true)
			c := dingoClientFake(
				t, dc, barkTLSRelay("a"), tc.other, cert,
			).Build()
			r := &DingoClientReconciler{Client: c, CertManagerCRD: true}
			_, err := r.Reconcile(ctx, ctrl.Request{
				NamespacedName: client.ObjectKeyFromObject(dc),
			})
			require.NoError(t, err)
			require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(dc), dc))
			ready := meta.FindStatusCondition(dc.Status.Conditions, condReady)
			require.NotNil(t, ready)
			// What the selected node renders does not depend on the others.
			assert.Equal(t, []string{"relay"}, dc.Status.MatchedNodes)
			assertExists(t, c, cert, !tc.conflict)
			if !tc.conflict {
				assert.NotEqual(t, "OperatorCommonNameConflict", ready.Reason)
				return
			}
			assert.Equal(t, metav1.ConditionFalse, ready.Status)
			assert.Equal(t, "OperatorCommonNameConflict", ready.Reason)
			assert.Contains(t, ready.Message, `DingoNode "other"`)
			assert.Empty(t, dc.Status.CertificateSecretName)
		})
	}
}

// A conflict must also stop the first request, not only undo an earlier one,
// and leave a Certificate it does not control alone.
func TestDingoClientConflictRequestsNoCertificate(t *testing.T) {
	ctx := context.Background()
	node := barkTLSRelay("a")
	node.Spec.APIs.BarkTLS.OperatorClient = &dingov1alpha1.BarkOperatorClientSpec{
		CommonName: "ops",
	}
	dc := certClient("ops")
	foreign := clientCertificate(t, dc, false)
	for name, objs := range map[string][]client.Object{
		"absent": {dc, node}, "foreign": {dc, node, foreign},
	} {
		t.Run(name, func(t *testing.T) {
			c := dingoClientFake(t, objs...).Build()
			r := &DingoClientReconciler{Client: c, CertManagerCRD: true}
			_, err := r.Reconcile(ctx, ctrl.Request{
				NamespacedName: client.ObjectKeyFromObject(dc),
			})
			require.NoError(t, err)
			assertExists(t, c, foreign, name == "foreign")
		})
	}
}

func TestDingoClientReportsCertificateError(t *testing.T) {
	ctx := context.Background()
	apiErr := errors.New("webhook refused it")
	tests := []struct {
		name    string
		foreign bool
		want    string
	}{
		{name: "not controlled", foreign: true, want: "is not controlled"},
		{name: "refused by the API server", want: apiErr.Error()},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dc := certClient("")
			b := dingoClientFake(t, dc, barkTLSRelay("a"))
			if tc.foreign {
				b = b.WithObjects(clientCertificate(t, dc, false))
			} else {
				b = b.WithInterceptorFuncs(interceptor.Funcs{
					Create: func(
						context.Context, client.WithWatch,
						client.Object, ...client.CreateOption,
					) error {
						return apiErr
					},
				})
			}
			c := b.Build()
			r := &DingoClientReconciler{Client: c, CertManagerCRD: true}
			res, err := r.Reconcile(ctx, ctrl.Request{
				NamespacedName: client.ObjectKeyFromObject(dc),
			})
			if tc.foreign {
				require.NoError(t, err, "retrying at once cannot help")
				assert.Equal(t, requeueInterval, res.RequeueAfter)
			} else {
				require.ErrorIs(t, err, apiErr)
			}
			require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(dc), dc))
			ready := meta.FindStatusCondition(dc.Status.Conditions, condReady)
			require.NotNil(t, ready)
			assert.Equal(t, metav1.ConditionFalse, ready.Status)
			assert.Equal(t, "CertificateError", ready.Reason)
			assert.Contains(t, ready.Message, tc.want)
		})
	}
}
