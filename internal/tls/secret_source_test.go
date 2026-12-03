// SPDX-FileCopyrightText: SAP SE or an SAP affiliate company and IronCore contributors
// SPDX-License-Identifier: Apache-2.0

package tls_test

import (
	"context"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	bmctls "github.com/SAP-cloud-infrastructure/metal-telemetry-operator/internal/tls"
)

const (
	testSecretName      = "bmc-ca"
	testSecretNamespace = "test-ns"
	testCACrtKey        = "ca.crt"
)

func newTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := corev1.AddToScheme(s); err != nil {
		t.Fatalf("add corev1 to scheme: %v", err)
	}
	return s
}

func reconcileSecret(t *testing.T, r *bmctls.SecretSource) {
	t.Helper()
	ctx := context.Background()
	_, err := r.Reconcile(ctx, reconcile.Request{
		NamespacedName: types.NamespacedName{Name: testSecretName, Namespace: testSecretNamespace},
	})
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
}

func TestSecretSource_Create_addsToPool(t *testing.T) {
	ca := selfSignedCA(t)
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: testSecretName, Namespace: testSecretNamespace},
		Data:       map[string][]byte{testCACrtKey: ca},
	}
	fc := fake.NewClientBuilder().WithScheme(newTestScheme(t)).WithObjects(secret).Build()
	pool := bmctls.NewDynamicPool(false)
	r := bmctls.NewSecretSource(fc, pool, testSecretName, testSecretNamespace)

	reconcileSecret(t, r)

	if pool.BuildTLSConfig("") == nil {
		t.Error("expected pool to be populated after create reconcile")
	}
}

func TestSecretSource_FallbackToTLSCrt(t *testing.T) {
	ca := selfSignedCA(t)
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: testSecretName, Namespace: testSecretNamespace},
		Data:       map[string][]byte{"tls.crt": ca},
	}
	fc := fake.NewClientBuilder().WithScheme(newTestScheme(t)).WithObjects(secret).Build()
	pool := bmctls.NewDynamicPool(false)
	r := bmctls.NewSecretSource(fc, pool, testSecretName, testSecretNamespace)

	reconcileSecret(t, r)

	if pool.BuildTLSConfig("") == nil {
		t.Error("expected pool to be populated from tls.crt fallback")
	}
}

func TestSecretSource_Update_replacesPool(t *testing.T) {
	ca1 := selfSignedCA(t)
	ca2 := selfSignedCA(t)
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: testSecretName, Namespace: testSecretNamespace},
		Data:       map[string][]byte{testCACrtKey: ca1},
	}
	fc := fake.NewClientBuilder().WithScheme(newTestScheme(t)).WithObjects(secret).Build()
	pool := bmctls.NewDynamicPool(false)
	r := bmctls.NewSecretSource(fc, pool, testSecretName, testSecretNamespace)

	reconcileSecret(t, r)
	gen1 := pool.Generation()

	// Update the secret data.
	secret.Data[testCACrtKey] = ca2
	if err := fc.Update(context.Background(), secret); err != nil {
		t.Fatalf("update secret: %v", err)
	}

	reconcileSecret(t, r)
	if pool.Generation() <= gen1 {
		t.Error("generation should increment after update reconcile")
	}
}

func TestSecretSource_Delete_removesFromPool(t *testing.T) {
	ca := selfSignedCA(t)
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: testSecretName, Namespace: testSecretNamespace},
		Data:       map[string][]byte{testCACrtKey: ca},
	}
	fc := fake.NewClientBuilder().WithScheme(newTestScheme(t)).WithObjects(secret).Build()
	pool := bmctls.NewDynamicPool(false)
	r := bmctls.NewSecretSource(fc, pool, testSecretName, testSecretNamespace)

	reconcileSecret(t, r)
	if pool.BuildTLSConfig("") == nil {
		t.Fatal("expected pool to be populated before delete")
	}

	// Simulate deletion by reconciling a not-found secret.
	if err := fc.Delete(context.Background(), secret); err != nil {
		t.Fatalf("delete secret: %v", err)
	}
	reconcileSecret(t, r)

	if pool.BuildTLSConfig("") != nil {
		t.Error("expected pool to be empty after delete reconcile")
	}
}

func TestSecretSource_DeletionTimestamp_removesFromPool(t *testing.T) {
	ca := selfSignedCA(t)
	now := metav1.Now()
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:              testSecretName,
			Namespace:         testSecretNamespace,
			DeletionTimestamp: &now,
			Finalizers:        []string{"some-other-finalizer"},
		},
		Data: map[string][]byte{testCACrtKey: ca},
	}
	fc := fake.NewClientBuilder().WithScheme(newTestScheme(t)).WithObjects(secret).Build()
	pool := bmctls.NewDynamicPool(false)
	pool.SetSource("secret/"+testSecretName, ca) // prime the pool first

	r := bmctls.NewSecretSource(fc, pool, testSecretName, testSecretNamespace)
	reconcileSecret(t, r)

	if pool.BuildTLSConfig("") != nil {
		t.Error("expected pool to be empty when Secret has DeletionTimestamp")
	}
}

func TestSecretSource_MissingDataKeys_removesFromPool(t *testing.T) {
	ca := selfSignedCA(t)
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: testSecretName, Namespace: testSecretNamespace},
		Data:       map[string][]byte{testCACrtKey: ca},
	}
	fc := fake.NewClientBuilder().WithScheme(newTestScheme(t)).WithObjects(secret).Build()
	pool := bmctls.NewDynamicPool(false)
	r := bmctls.NewSecretSource(fc, pool, testSecretName, testSecretNamespace)

	reconcileSecret(t, r)

	// Remove the data key.
	secret.Data = nil
	if err := fc.Update(context.Background(), secret); err != nil {
		t.Fatalf("update secret: %v", err)
	}
	reconcileSecret(t, r)

	if pool.BuildTLSConfig("") != nil {
		t.Error("expected pool to be empty when Secret has no CA data keys")
	}
}

func TestSecretSource_OtherSecretIgnored(t *testing.T) {
	pool := bmctls.NewDynamicPool(false)
	fc := fake.NewClientBuilder().WithScheme(newTestScheme(t)).Build()
	r := bmctls.NewSecretSource(fc, pool, testSecretName, testSecretNamespace)

	// Reconcile a different secret — should not affect the pool.
	_, err := r.Reconcile(context.Background(), reconcile.Request{
		NamespacedName: types.NamespacedName{Name: "other-secret", Namespace: testSecretNamespace},
	})
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if pool.Generation() != 0 {
		t.Error("pool should be unaffected by reconcile of unrelated secret")
	}
}

func TestSecretSource_Subscribe_firesOnSecretChange(t *testing.T) {
	ca := selfSignedCA(t)
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: testSecretName, Namespace: testSecretNamespace},
		Data:       map[string][]byte{testCACrtKey: ca},
	}
	fc := fake.NewClientBuilder().WithScheme(newTestScheme(t)).WithObjects(secret).Build()
	pool := bmctls.NewDynamicPool(false)

	ch := make(chan struct{ ignored bool }, 1)
	_ = ch // just check pool.Generation increments, subscription tested in pool_test.go

	r := bmctls.NewSecretSource(fc, pool, testSecretName, testSecretNamespace)
	reconcileSecret(t, r)

	if pool.Generation() == 0 {
		t.Error("generation should be non-zero after first reconcile")
	}
	gen := pool.Generation()

	if err := fc.Delete(context.Background(), secret); err != nil {
		t.Fatalf("delete: %v", err)
	}
	reconcileSecret(t, r)

	if pool.Generation() <= gen {
		t.Error("generation should increment after delete reconcile")
	}

	// Also check timing: reconcile must return within reasonable time.
	done := make(chan struct{})
	go func() {
		reconcileSecret(t, r)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("reconcile did not return within 1s")
	}
}
