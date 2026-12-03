// SPDX-FileCopyrightText: SAP SE or an SAP affiliate company and IronCore contributors
// SPDX-License-Identifier: Apache-2.0

package tls

// +kubebuilder:rbac:groups=certificates.k8s.io,resources=clustertrustbundles,verbs=get;list;watch

import (
	"context"
	"fmt"
	"time"

	"github.com/go-logr/logr"
	certificatesv1alpha1 "k8s.io/api/certificates/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// CTBSource is a controller-runtime Reconciler that watches ClusterTrustBundle
// objects whose spec.signerName matches a configured value and feeds their PEM
// trust anchors into a DynamicPool.
//
// If the ClusterTrustBundle CRD is not installed on the cluster, SetupWithManager
// returns nil and logs a warning — MTO continues without this source.
type CTBSource struct {
	client     client.Client
	pool       *DynamicPool
	signerName string
	log        logr.Logger
}

// NewCTBSource creates a CTBSource that feeds ClusterTrustBundles whose
// spec.signerName equals signerName into pool.
func NewCTBSource(c client.Client, pool *DynamicPool, signerName string) *CTBSource {
	return &CTBSource{
		client:     c,
		pool:       pool,
		signerName: signerName,
		log:        logr.Discard(),
	}
}

// SetupWithManager registers the reconciler with the manager. If the
// ClusterTrustBundle API is not available on the cluster, it logs a warning and
// returns nil — this source is optional.
func (s *CTBSource) SetupWithManager(mgr ctrl.Manager) error {
	s.client = mgr.GetClient()
	s.log = mgr.GetLogger().WithName("tls-ctb-source").WithValues("signerName", s.signerName)

	gvk := schema.GroupVersionKind{
		Group:   "certificates.k8s.io",
		Version: "v1alpha1",
		Kind:    "ClusterTrustBundle",
	}
	_, err := mgr.GetRESTMapper().RESTMapping(gvk.GroupKind(), gvk.Version)
	if err != nil {
		if meta.IsNoMatchError(err) {
			s.log.Info("ClusterTrustBundle API not available on this cluster; CTB source disabled")
			return nil
		}
		return fmt.Errorf("check ClusterTrustBundle API: %w", err)
	}

	if err := certificatesv1alpha1.AddToScheme(mgr.GetScheme()); err != nil {
		return fmt.Errorf("add certificates/v1alpha1 to scheme: %w", err)
	}

	return ctrl.NewControllerManagedBy(mgr).
		For(&certificatesv1alpha1.ClusterTrustBundle{}).
		Named("tls-ctb-source").
		Complete(s)
}

// Reconcile implements reconcile.Reconciler.
func (s *CTBSource) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	sourceKey := fmt.Sprintf("ctb/%s", req.Name)
	log := s.log.WithValues("name", req.Name)

	var ctb certificatesv1alpha1.ClusterTrustBundle
	if err := s.client.Get(ctx, types.NamespacedName{Name: req.Name}, &ctb); err != nil {
		if apierrors.IsNotFound(err) {
			log.Info("ClusterTrustBundle not found, removing from pool")
			s.pool.RemoveSource(sourceKey)
			return ctrl.Result{}, nil
		}
		// Distinguish API-not-available from transient errors.
		if meta.IsNoMatchError(err) {
			log.Info("ClusterTrustBundle API not available; will retry", "requeue", 60*time.Second)
			return ctrl.Result{RequeueAfter: 60 * time.Second}, nil
		}
		return ctrl.Result{}, fmt.Errorf("get ClusterTrustBundle: %w", err)
	}

	// Filter: only process bundles whose signerName matches.
	if ctb.Spec.SignerName != s.signerName {
		return ctrl.Result{}, nil
	}

	if !ctb.DeletionTimestamp.IsZero() {
		log.Info("ClusterTrustBundle is being deleted, removing from pool")
		s.pool.RemoveSource(sourceKey)
		return ctrl.Result{}, nil
	}

	if ctb.Spec.TrustBundle == "" {
		log.Info("ClusterTrustBundle has empty TrustBundle, removing from pool")
		s.pool.RemoveSource(sourceKey)
		return ctrl.Result{}, nil
	}

	log.V(1).Info("Updating pool from ClusterTrustBundle")
	s.pool.SetSource(sourceKey, []byte(ctb.Spec.TrustBundle))
	return ctrl.Result{}, nil
}
