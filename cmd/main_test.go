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

func TestLoadPEMFile_absent(t *testing.T) {
	got, err := loadPEMFile("/nonexistent/path/ca.pem")
	if err != nil {
		t.Fatalf("unexpected error for absent file: %v", err)
	}
	if got != nil {
		t.Errorf("expected nil for absent file, got %d bytes", len(got))
	}
}

func TestLoadPEMFile_present(t *testing.T) {
	dir := t.TempDir()
	pemPath := filepath.Join(dir, "ca.pem")
	content := []byte("hello")
	if err := os.WriteFile(pemPath, content, 0o600); err != nil {
		t.Fatalf("write file: %v", err)
	}
	got, err := loadPEMFile(pemPath)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if string(got) != string(content) {
		t.Errorf("content mismatch: got %q, want %q", got, content)
	}
}

func TestValidatePEM_valid(t *testing.T) {
	dir := t.TempDir()
	pemPath := filepath.Join(dir, "ca-bundle.pem")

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

	if err := validatePEM(pemPath, buf); err != nil {
		t.Errorf("unexpected error for valid PEM: %v", err)
	}
}

func TestValidatePEM_invalid(t *testing.T) {
	dir := t.TempDir()
	pemPath := filepath.Join(dir, "bad.pem")
	content := []byte("not a cert")
	if err := os.WriteFile(pemPath, content, 0o600); err != nil {
		t.Fatalf("write bad cert: %v", err)
	}

	if err := validatePEM(pemPath, content); err == nil {
		t.Error("expected error for invalid PEM, got nil")
	}
}
