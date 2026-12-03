// SPDX-FileCopyrightText: SAP SE or an SAP affiliate company and IronCore contributors
// SPDX-License-Identifier: Apache-2.0

package tls_test

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"testing"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/event"

	bmctls "github.com/SAP-cloud-infrastructure/metal-telemetry-operator/internal/tls"
)

// selfSignedCA returns a PEM-encoded self-signed CA certificate.
func selfSignedCA(t *testing.T) []byte {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create certificate: %v", err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}

func TestDynamicPool_SetSource_mergesUnion(t *testing.T) {
	ca1 := selfSignedCA(t)
	ca2 := selfSignedCA(t)

	pool := bmctls.NewDynamicPool(false)

	pool.SetSource("src1", ca1)
	cfg := pool.BuildTLSConfig("")
	if cfg == nil || cfg.RootCAs == nil {
		t.Fatal("expected non-nil TLS config with RootCAs after first SetSource")
	}

	pool.SetSource("src2", ca2)
	cfg2 := pool.BuildTLSConfig("")
	if cfg2 == nil || cfg2.RootCAs == nil {
		t.Fatal("expected non-nil TLS config with RootCAs after second SetSource")
	}

	// Both CAs should be present — verify by parsing each cert and checking pool.
	parsePEM := func(pemBytes []byte) *x509.Certificate {
		b, _ := pem.Decode(pemBytes)
		cert, err := x509.ParseCertificate(b.Bytes)
		if err != nil {
			t.Fatalf("parse cert: %v", err)
		}
		return cert
	}
	cert1 := parsePEM(ca1)
	cert2 := parsePEM(ca2)
	chains1, err := cert1.Verify(x509.VerifyOptions{Roots: cfg2.RootCAs, CurrentTime: time.Now()})
	if err != nil || len(chains1) == 0 {
		t.Errorf("cert1 not found in union pool: %v", err)
	}
	chains2, err := cert2.Verify(x509.VerifyOptions{Roots: cfg2.RootCAs, CurrentTime: time.Now()})
	if err != nil || len(chains2) == 0 {
		t.Errorf("cert2 not found in union pool: %v", err)
	}
}

func TestDynamicPool_RemoveSource_dropsCerts(t *testing.T) {
	ca1 := selfSignedCA(t)
	ca2 := selfSignedCA(t)
	pool := bmctls.NewDynamicPool(false)

	pool.SetSource("src1", ca1)
	pool.SetSource("src2", ca2)
	gen := pool.Generation()

	pool.RemoveSource("src1")
	if pool.Generation() == gen {
		t.Error("generation should increment after RemoveSource")
	}

	cfg := pool.BuildTLSConfig("")
	parsePEM := func(pemBytes []byte) *x509.Certificate {
		b, _ := pem.Decode(pemBytes)
		cert, _ := x509.ParseCertificate(b.Bytes)
		return cert
	}
	cert1 := parsePEM(ca1)
	cert2 := parsePEM(ca2)

	_, err := cert1.Verify(x509.VerifyOptions{Roots: cfg.RootCAs, CurrentTime: time.Now()})
	if err == nil {
		t.Error("cert1 should not be in pool after RemoveSource")
	}
	_, err = cert2.Verify(x509.VerifyOptions{Roots: cfg.RootCAs, CurrentTime: time.Now()})
	if err != nil {
		t.Errorf("cert2 should still be in pool: %v", err)
	}
}

func TestDynamicPool_RemoveSource_noopIfAbsent(t *testing.T) {
	pool := bmctls.NewDynamicPool(false)
	gen := pool.Generation()
	pool.RemoveSource("nonexistent")
	if pool.Generation() != gen {
		t.Error("generation should not change when removing absent source")
	}
}

func TestDynamicPool_InsecureFlag_bypassesPool(t *testing.T) {
	ca := selfSignedCA(t)
	pool := bmctls.NewDynamicPool(true)
	pool.SetSource("src", ca)

	cfg := pool.BuildTLSConfig("")
	if cfg == nil {
		t.Fatal("expected non-nil TLS config for insecure pool")
	}
	if !cfg.InsecureSkipVerify {
		t.Error("InsecureSkipVerify should be true for insecure pool")
	}
	if cfg.RootCAs != nil {
		t.Error("RootCAs should be nil for insecure pool (pool ignored)")
	}
}

func TestDynamicPool_EmptyPool_returnsNilConfig(t *testing.T) {
	pool := bmctls.NewDynamicPool(false)
	if cfg := pool.BuildTLSConfig(""); cfg != nil {
		t.Errorf("expected nil config for empty pool, got %+v", cfg)
	}
}

func TestDynamicPool_Subscribe_firesOnChange(t *testing.T) {
	pool := bmctls.NewDynamicPool(false)
	ch := make(chan event.GenericEvent, 2)
	pool.Subscribe(ch)

	ca := selfSignedCA(t)
	pool.SetSource("src", ca)

	select {
	case <-ch:
	case <-time.After(time.Second):
		t.Fatal("expected event on Subscribe channel after SetSource")
	}

	pool.RemoveSource("src")
	select {
	case <-ch:
	case <-time.After(time.Second):
		t.Fatal("expected event on Subscribe channel after RemoveSource")
	}
}

func TestDynamicPool_Subscribe_fullChannelSkipped(t *testing.T) {
	pool := bmctls.NewDynamicPool(false)
	ch := make(chan event.GenericEvent) // zero capacity — will block
	pool.Subscribe(ch)

	// SetSource must not block even when the subscriber channel is full.
	done := make(chan struct{})
	go func() {
		pool.SetSource("src", selfSignedCA(t))
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("SetSource blocked on full subscriber channel")
	}
}

func TestDynamicPool_DialTLSFunc_returnsCallable(t *testing.T) {
	pool := bmctls.NewDynamicPool(true) // insecure so we don't need a real server
	dial := pool.DialTLSFunc("")
	if dial == nil {
		t.Fatal("expected non-nil dial func")
	}
	// Verify it returns a callable with the right signature by calling it on a
	// non-routable address; we expect a network error, not a panic or nil pointer.
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	conn, err := dial(ctx, "tcp", "192.0.2.1:443") // TEST-NET — unreachable
	if conn != nil {
		_ = conn.Close()
	}
	if err == nil {
		t.Error("expected connection error to unreachable address")
	}
}

func TestDynamicPool_GenerationIncrementsOnSetAndRemove(t *testing.T) {
	pool := bmctls.NewDynamicPool(false)
	initial := pool.Generation()

	ca := selfSignedCA(t)
	pool.SetSource("src", ca)
	if pool.Generation() <= initial {
		t.Error("generation should increment after SetSource")
	}

	g2 := pool.Generation()
	pool.SetSource("src", ca) // replace same source
	if pool.Generation() <= g2 {
		t.Error("generation should increment on replace SetSource")
	}

	g3 := pool.Generation()
	pool.RemoveSource("src")
	if pool.Generation() <= g3 {
		t.Error("generation should increment after RemoveSource")
	}
}
