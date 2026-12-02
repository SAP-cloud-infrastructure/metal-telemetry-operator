// SPDX-FileCopyrightText: SAP SE or an SAP affiliate company and IronCore contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"crypto/x509"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

func TestBuildBMCTLSConfig_insecure(t *testing.T) {
	cfg, err := buildBMCTLSConfig(true, "/nonexistent/path")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg == nil {
		t.Fatal("expected non-nil *tls.Config for insecure mode")
	}
	if !cfg.InsecureSkipVerify {
		t.Error("expected InsecureSkipVerify=true for insecure mode")
	}
}

func TestBuildBMCTLSConfig_noBundle(t *testing.T) {
	cfg, err := buildBMCTLSConfig(false, "/nonexistent/bundle.pem")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg != nil {
		t.Errorf("expected nil *tls.Config when bundle is absent, got %+v", cfg)
	}
}

func TestBuildBMCTLSConfig_withBundle(t *testing.T) {
	dir := t.TempDir()
	pemPath := filepath.Join(dir, "ca-bundle.pem")

	// Use httptest's self-signed cert as a loadable CA bundle.
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	buf := make([]byte, 0, len(srv.TLS.Certificates)*1024)
	for _, cert := range srv.TLS.Certificates {
		leaf, err := x509.ParseCertificate(cert.Certificate[0])
		if err != nil {
			t.Fatalf("parse test cert: %v", err)
		}
		buf = append(buf, pem.EncodeToMemory(&pem.Block{
			Type:  "CERTIFICATE",
			Bytes: leaf.Raw,
		})...)
	}
	if err := os.WriteFile(pemPath, buf, 0o600); err != nil {
		t.Fatalf("write test cert: %v", err)
	}

	cfg, err := buildBMCTLSConfig(false, pemPath)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg == nil {
		t.Fatal("expected non-nil *tls.Config when bundle is present")
	}
	if cfg.InsecureSkipVerify {
		t.Error("expected InsecureSkipVerify=false when using custom CA bundle")
	}
	if cfg.RootCAs == nil {
		t.Error("expected non-nil RootCAs pool when bundle is loaded")
	}
}

func TestBuildBMCTLSConfig_invalidBundle(t *testing.T) {
	dir := t.TempDir()
	pemPath := filepath.Join(dir, "bad.pem")
	if err := os.WriteFile(pemPath, []byte("not a cert"), 0o600); err != nil {
		t.Fatalf("write bad cert: %v", err)
	}

	_, err := buildBMCTLSConfig(false, pemPath)
	if err == nil {
		t.Error("expected error for invalid PEM, got nil")
	}
}

// Silence unused import lint — tls is used by the InsecureSkipVerify check.
