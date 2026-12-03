// SPDX-FileCopyrightText: SAP SE or an SAP affiliate company and IronCore contributors
// SPDX-License-Identifier: Apache-2.0

package tls

import (
	"context"
	"fmt"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

// SecretSource is a controller-runtime Reconciler that watches a single named Kubernetes
// Secret and feeds its CA PEM into a DynamicPool. The Secret data key "ca.crt" is used;
// "tls.crt" is the fallback when "ca.crt" is absent.
//
// On creation or update: pool.SetSource("secret/<name>", pem).
// On deletion: pool.RemoveSource("secret/<name>").
type SecretSource struct {
	client    client.Client
	pool      *DynamicPool
	name      string
	namespace string
	log       logr.Logger
}

// NewSecretSource creates a SecretSource that watches the named Secret in the given namespace.
func NewSecretSource(c client.Client, pool *DynamicPool, name, namespace string) *SecretSource {
	return &SecretSource{
		client:    c,
		pool:      pool,
		name:      name,
		namespace: namespace,
		log:       logr.Discard(),
	}
}

// SetupWithManager registers the reconciler with the manager. It watches only the
// specific Secret named at construction time.
func (s *SecretSource) SetupWithManager(mgr ctrl.Manager) error {
	s.client = mgr.GetClient()
	s.log = mgr.GetLogger().WithName("tls-secret-source").WithValues("secret", s.name, "namespace", s.namespace)
	return ctrl.NewControllerManagedBy(mgr).
		For(&corev1.Secret{}).
		Named("tls-secret-source").
		Complete(s)
}

// Reconcile implements reconcile.Reconciler.
func (s *SecretSource) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	// Filter: only process the one Secret this source is configured for.
	if req.Name != s.name || req.Namespace != s.namespace {
		return ctrl.Result{}, nil
	}

	sourceKey := fmt.Sprintf("secret/%s", s.name)
	log := s.log

	var secret corev1.Secret
	if err := s.client.Get(ctx, types.NamespacedName{Name: s.name, Namespace: s.namespace}, &secret); err != nil {
		if apierrors.IsNotFound(err) {
			log.Info("Secret not found, removing from pool")
			s.pool.RemoveSource(sourceKey)
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, fmt.Errorf("get secret: %w", err)
	}

	if !secret.DeletionTimestamp.IsZero() {
		log.Info("Secret is being deleted, removing from pool")
		s.pool.RemoveSource(sourceKey)
		// Remove our finalizer if present (best-effort).
		if controllerutil.ContainsFinalizer(&secret, "tls.metal-telemetry.io/ca-source") {
			controllerutil.RemoveFinalizer(&secret, "tls.metal-telemetry.io/ca-source")
			_ = s.client.Update(ctx, &secret) //nolint:errcheck
		}
		return ctrl.Result{}, nil
	}

	pem := secret.Data["ca.crt"]
	if len(pem) == 0 {
		pem = secret.Data["tls.crt"]
	}
	if len(pem) == 0 {
		log.Info("Secret has no ca.crt or tls.crt data key, removing from pool")
		s.pool.RemoveSource(sourceKey)
		return ctrl.Result{}, nil
	}

	log.V(1).Info("Updating pool from Secret")
	s.pool.SetSource(sourceKey, pem)
	return ctrl.Result{}, nil
}
