// SPDX-FileCopyrightText: SAP SE or an SAP affiliate company and IronCore contributors
// SPDX-License-Identifier: Apache-2.0

package tls_test

import (
	"context"
	"testing"

	certificatesv1alpha1 "k8s.io/api/certificates/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	bmctls "github.com/SAP-cloud-infrastructure/metal-telemetry-operator/internal/tls"
)

const (
	testCTBName       = "bmc-signer"
	testCTBSignerName = "bmc.example.com/ca"
)

func newCTBScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := certificatesv1alpha1.AddToScheme(s); err != nil {
		t.Fatalf("add certificates/v1alpha1 to scheme: %v", err)
	}
	return s
}

func reconcileCTB(t *testing.T, r *bmctls.CTBSource, name string) {
	t.Helper()
	ctx := context.Background()
	_, err := r.Reconcile(ctx, reconcile.Request{
		NamespacedName: types.NamespacedName{Name: name},
	})
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
}

func TestCTBSource_Create_addsToPool(t *testing.T) {
	ca := selfSignedCA(t)
	ctb := &certificatesv1alpha1.ClusterTrustBundle{
		ObjectMeta: metav1.ObjectMeta{Name: testCTBName},
		Spec: certificatesv1alpha1.ClusterTrustBundleSpec{
			SignerName:  testCTBSignerName,
			TrustBundle: string(ca),
		},
	}
	fc := fake.NewClientBuilder().WithScheme(newCTBScheme(t)).WithObjects(ctb).Build()
	pool := bmctls.NewDynamicPool(false)
	r := bmctls.NewCTBSource(fc, pool, testCTBSignerName)

	reconcileCTB(t, r, testCTBName)

	if pool.BuildTLSConfig("") == nil {
		t.Error("expected pool to be populated after create reconcile")
	}
}

func TestCTBSource_Update_incrementsGeneration(t *testing.T) {
	ca1 := selfSignedCA(t)
	ca2 := selfSignedCA(t)
	ctb := &certificatesv1alpha1.ClusterTrustBundle{
		ObjectMeta: metav1.ObjectMeta{Name: testCTBName},
		Spec: certificatesv1alpha1.ClusterTrustBundleSpec{
			SignerName:  testCTBSignerName,
			TrustBundle: string(ca1),
		},
	}
	fc := fake.NewClientBuilder().WithScheme(newCTBScheme(t)).WithObjects(ctb).Build()
	pool := bmctls.NewDynamicPool(false)
	r := bmctls.NewCTBSource(fc, pool, testCTBSignerName)

	reconcileCTB(t, r, testCTBName)
	gen1 := pool.Generation()

	ctb.Spec.TrustBundle = string(ca2)
	if err := fc.Update(context.Background(), ctb); err != nil {
		t.Fatalf("update ctb: %v", err)
	}
	reconcileCTB(t, r, testCTBName)

	if pool.Generation() <= gen1 {
		t.Error("generation should increment after update reconcile")
	}
}

func TestCTBSource_Delete_removesFromPool(t *testing.T) {
	ca := selfSignedCA(t)
	ctb := &certificatesv1alpha1.ClusterTrustBundle{
		ObjectMeta: metav1.ObjectMeta{Name: testCTBName},
		Spec: certificatesv1alpha1.ClusterTrustBundleSpec{
			SignerName:  testCTBSignerName,
			TrustBundle: string(ca),
		},
	}
	fc := fake.NewClientBuilder().WithScheme(newCTBScheme(t)).WithObjects(ctb).Build()
	pool := bmctls.NewDynamicPool(false)
	r := bmctls.NewCTBSource(fc, pool, testCTBSignerName)

	reconcileCTB(t, r, testCTBName)
	if pool.BuildTLSConfig("") == nil {
		t.Fatal("expected pool to be populated before delete")
	}

	if err := fc.Delete(context.Background(), ctb); err != nil {
		t.Fatalf("delete ctb: %v", err)
	}
	reconcileCTB(t, r, testCTBName)

	if pool.BuildTLSConfig("") != nil {
		t.Error("expected pool to be empty after delete reconcile")
	}
}

func TestCTBSource_DeletionTimestamp_removesFromPool(t *testing.T) {
	ca := selfSignedCA(t)
	now := metav1.Now()
	ctb := &certificatesv1alpha1.ClusterTrustBundle{
		ObjectMeta: metav1.ObjectMeta{
			Name:              testCTBName,
			DeletionTimestamp: &now,
			Finalizers:        []string{"some-finalizer"},
		},
		Spec: certificatesv1alpha1.ClusterTrustBundleSpec{
			SignerName:  testCTBSignerName,
			TrustBundle: string(ca),
		},
	}
	fc := fake.NewClientBuilder().WithScheme(newCTBScheme(t)).WithObjects(ctb).Build()
	pool := bmctls.NewDynamicPool(false)
	pool.SetSource("ctb/bmc-signer", ca) // prime the pool
	r := bmctls.NewCTBSource(fc, pool, testCTBSignerName)

	reconcileCTB(t, r, testCTBName)

	if pool.BuildTLSConfig("") != nil {
		t.Error("expected pool to be empty when CTB has DeletionTimestamp")
	}
}

func TestCTBSource_EmptyTrustBundle_removesFromPool(t *testing.T) {
	ca := selfSignedCA(t)
	ctb := &certificatesv1alpha1.ClusterTrustBundle{
		ObjectMeta: metav1.ObjectMeta{Name: testCTBName},
		Spec: certificatesv1alpha1.ClusterTrustBundleSpec{
			SignerName:  testCTBSignerName,
			TrustBundle: string(ca),
		},
	}
	fc := fake.NewClientBuilder().WithScheme(newCTBScheme(t)).WithObjects(ctb).Build()
	pool := bmctls.NewDynamicPool(false)
	r := bmctls.NewCTBSource(fc, pool, testCTBSignerName)

	reconcileCTB(t, r, testCTBName)

	ctb.Spec.TrustBundle = ""
	if err := fc.Update(context.Background(), ctb); err != nil {
		t.Fatalf("update ctb: %v", err)
	}
	reconcileCTB(t, r, testCTBName)

	if pool.BuildTLSConfig("") != nil {
		t.Error("expected pool to be empty when TrustBundle is empty")
	}
}

func TestCTBSource_WrongSignerName_ignored(t *testing.T) {
	ca := selfSignedCA(t)
	ctb := &certificatesv1alpha1.ClusterTrustBundle{
		ObjectMeta: metav1.ObjectMeta{Name: "other-signer"},
		Spec: certificatesv1alpha1.ClusterTrustBundleSpec{
			SignerName:  "other.example.com/ca",
			TrustBundle: string(ca),
		},
	}
	fc := fake.NewClientBuilder().WithScheme(newCTBScheme(t)).WithObjects(ctb).Build()
	pool := bmctls.NewDynamicPool(false)
	r := bmctls.NewCTBSource(fc, pool, testCTBSignerName)

	reconcileCTB(t, r, "other-signer")

	if pool.Generation() != 0 {
		t.Error("pool should be unaffected by CTB with non-matching signerName")
	}
}

func TestCTBSource_NotFound_removesFromPool(t *testing.T) {
	fc := fake.NewClientBuilder().WithScheme(newCTBScheme(t)).Build()
	pool := bmctls.NewDynamicPool(false)
	pool.SetSource("ctb/bmc-signer", selfSignedCA(t)) // prime
	r := bmctls.NewCTBSource(fc, pool, testCTBSignerName)

	reconcileCTB(t, r, testCTBName)

	if pool.BuildTLSConfig("") != nil {
		t.Error("expected pool to be empty after reconcile of not-found CTB")
	}
}
