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
	"fmt"
	"slices"
	"strconv"

	dingov1alpha1 "github.com/blinklabs-io/dingo-operator/api/v1alpha1"
	"github.com/blinklabs-io/dingo-operator/internal/resources"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
)

const (
	reasonDingoClientReconciled = "Reconciled"
	reasonCertificateNotReady   = "CertificateNotReady"
	reasonCertificateError      = "CertificateError"
	// reasonOperatorCNConflict refuses a client certificate that nodes
	// trusting the same client CA would take for the operator's.
	reasonOperatorCNConflict = "OperatorCommonNameConflict"
)

// DingoClientReconciler reconciles a DingoClient: it requests the client's
// certificate from cert-manager when asked and reports which DingoNodes
// authorize it. The authorization itself is rendered by the DingoNode
// reconciler, from the same BarkClientIdentityFor, so status.matchedNodes
// and what the nodes enforce cannot disagree.
type DingoClientReconciler struct {
	client.Client
	// CertManagerCRD reports that cert-manager's Certificate CRD is
	// installed.
	CertManagerCRD bool
}

// +kubebuilder:rbac:groups=dingo.blinklabs.io,resources=dingoclients,verbs=get;list;watch
// +kubebuilder:rbac:groups=dingo.blinklabs.io,resources=dingoclients/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=dingo.blinklabs.io,resources=dingoclients/finalizers,verbs=update
// +kubebuilder:rbac:groups=cert-manager.io,resources=certificates,verbs=get;list;watch;create;update;patch;delete

// Reconcile drives a DingoClient toward its desired state.
func (r *DingoClientReconciler) Reconcile(
	ctx context.Context,
	req ctrl.Request,
) (ctrl.Result, error) {
	dc := &dingov1alpha1.DingoClient{}
	if err := r.Get(ctx, req.NamespacedName, dc); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !dc.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}
	status := dingov1alpha1.DingoClientStatus{
		Conditions: slices.Clone(dc.Status.Conditions),
	}
	ready := metav1.Condition{
		Type:               condReady,
		Status:             metav1.ConditionTrue,
		Reason:             reasonDingoClientReconciled,
		ObservedGeneration: dc.Generation,
	}
	if err := resources.ValidateDingoClient(dc); err != nil {
		log.FromContext(ctx).Info("invalid DingoClient", "error", err.Error())
		ready.Status = metav1.ConditionFalse
		ready.Reason = "InvalidSpec"
		ready.Message = err.Error()
		meta.SetStatusCondition(&status.Conditions, ready)
		return ctrl.Result{}, r.updateStatus(ctx, dc, status)
	}
	var nodes dingov1alpha1.DingoNodeList
	if err := r.List(
		ctx, &nodes, client.InNamespace(dc.Namespace),
	); err != nil {
		return ctrl.Result{}, fmt.Errorf("list DingoNodes: %w", err)
	}
	matched := matchedNodes(dc, nodes.Items)
	status.MatchedNodes = matched
	if node := operatorCNConflict(dc, nodes.Items); node != "" {
		ready.Status = metav1.ConditionFalse
		ready.Reason = reasonOperatorCNConflict
		ready.Message = fmt.Sprintf(
			"commonName %q is the operator's common name on DingoNode %q; set "+
				"another spec.commonName",
			resources.DingoClientCommonName(dc), node,
		)
		meta.SetStatusCondition(&status.Conditions, ready)
		var deleteErr error
		if r.CertManagerCRD {
			deleteErr = deleteControlledObject(
				ctx, r.Client, dc, resources.NewCertificate(), dc.Name,
			)
		}
		return ctrl.Result{}, errors.Join(
			deleteErr, r.updateStatus(ctx, dc, status),
		)
	}
	ready.Message = "authorized on " + strconv.Itoa(len(matched)) +
		" DingoNode(s)"
	if cm := dc.Spec.CertManager; cm != nil {
		status.CertificateSecretName = cm.SecretName
		switch {
		case !r.CertManagerCRD:
			ready.Status = metav1.ConditionFalse
			ready.Reason = reasonCertManagerUnavailable
			ready.Message = "spec.certManager needs cert-manager, whose " +
				"Certificate CRD is not installed"
		default:
			if err := upsertCertificate(
				ctx, r.Client, dc, dc.Name, map[string]string{
					"app.kubernetes.io/managed-by": "dingo-operator",
				},
				resources.DingoClientCertificate(dc),
			); err != nil {
				ready.Status = metav1.ConditionFalse
				ready.Reason = reasonCertificateError
				ready.Message = err.Error()
				meta.SetStatusCondition(&status.Conditions, ready)
				statusErr := r.updateStatus(ctx, dc, status)
				if errors.Is(err, errNotControlled) {
					// Retrying at once cannot help, and no watch reports
					// the removal of a Certificate dc does not own.
					return ctrl.Result{
						RequeueAfter: requeueInterval,
					}, statusErr
				}
				return ctrl.Result{}, errors.Join(err, statusErr)
			}
			cert := resources.NewCertificate()
			if err := r.Get(ctx, types.NamespacedName{
				Name: dc.Name, Namespace: dc.Namespace,
			}, cert); err != nil {
				return ctrl.Result{}, fmt.Errorf("read certificate: %w", err)
			}
			ok, msg := certificateReady(cert)
			if ok && certificateReadyGeneration(cert) != cert.GetGeneration() {
				// Ready still describes the certificate of an earlier spec.
				ok = false
				msg = "cert-manager has not observed the Certificate's " +
					"latest spec"
			}
			if !ok {
				ready.Status = metav1.ConditionFalse
				ready.Reason = reasonCertificateNotReady
				ready.Message = msg
			}
		}
	} else if r.CertManagerCRD {
		if err := deleteControlledObject(
			ctx, r.Client, dc, resources.NewCertificate(), dc.Name,
		); err != nil {
			return ctrl.Result{}, err
		}
	}
	meta.SetStatusCondition(&status.Conditions, ready)
	return ctrl.Result{}, r.updateStatus(ctx, dc, status)
}

// matchedNodes returns the sorted names of the DingoNodes that authorize the
// client on at least one of its services.
func matchedNodes(
	dc *dingov1alpha1.DingoClient,
	nodes []dingov1alpha1.DingoNode,
) []string {
	var out []string
	for i := range nodes {
		if _, ok := resources.BarkClientIdentityFor(dc, &nodes[i]); ok {
			out = append(out, nodes[i].Name)
		}
	}
	slices.Sort(out)
	return out
}

// operatorCNConflict returns the name of the DingoNode serving barkTLS whose
// operator common name the client takes, the first by name, or "". The client
// need not select the node: nodes of a namespace often trust one client CA, and
// Bark authorizes by name whichever client the certificate was issued for.
func operatorCNConflict(
	dc *dingov1alpha1.DingoClient,
	nodes []dingov1alpha1.DingoNode,
) string {
	cn := resources.DingoClientCommonName(dc)
	if cn == "" {
		return ""
	}
	first := ""
	for i := range nodes {
		if resources.UsesBarkTLS(&nodes[i]) &&
			resources.BarkOperatorCommonName(&nodes[i]) == cn &&
			(first == "" || nodes[i].Name < first) {
			first = nodes[i].Name
		}
	}
	return first
}

func (r *DingoClientReconciler) updateStatus(
	ctx context.Context,
	dc *dingov1alpha1.DingoClient,
	status dingov1alpha1.DingoClientStatus,
) error {
	status.ObservedGeneration = dc.Generation
	if equality.Semantic.DeepEqual(status, dc.Status) {
		return nil
	}
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		latest := &dingov1alpha1.DingoClient{}
		if err := r.Get(ctx, client.ObjectKeyFromObject(dc), latest); err != nil {
			if apierrors.IsNotFound(err) {
				return nil
			}
			return err
		}
		latest.Status = status
		return r.Status().Update(ctx, latest)
	})
}

// dingoClientsForDingoNode enqueues every DingoClient in the node's
// namespace: a change to the node's labels or barkTLS can start or stop any
// of them matching.
func (r *DingoClientReconciler) dingoClientsForDingoNode(
	ctx context.Context,
	obj client.Object,
) []ctrl.Request {
	var clients dingov1alpha1.DingoClientList
	if err := r.List(
		ctx, &clients, client.InNamespace(obj.GetNamespace()),
	); err != nil {
		log.FromContext(ctx).Error(
			err, "list DingoClients for a DingoNode",
			"namespace", obj.GetNamespace(),
		)
		return nil
	}
	reqs := make([]ctrl.Request, 0, len(clients.Items))
	for i := range clients.Items {
		reqs = append(reqs, ctrl.Request{
			NamespacedName: client.ObjectKeyFromObject(&clients.Items[i]),
		})
	}
	return reqs
}

// SetupWithManager registers the reconciler.
func (r *DingoClientReconciler) SetupWithManager(mgr ctrl.Manager) error {
	b := ctrl.NewControllerManagedBy(mgr).
		For(
			&dingov1alpha1.DingoClient{},
			builder.WithPredicates(predicate.GenerationChangedPredicate{}),
		).
		Watches(
			&dingov1alpha1.DingoNode{},
			handler.EnqueueRequestsFromMapFunc(r.dingoClientsForDingoNode),
			builder.WithPredicates(predicate.Or(
				predicate.GenerationChangedPredicate{},
				predicate.LabelChangedPredicate{},
			)),
		)
	if r.CertManagerCRD {
		b = b.Owns(resources.NewCertificate())
	}
	return b.Named("dingoclient").Complete(r)
}
