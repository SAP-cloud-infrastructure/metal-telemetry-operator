// SPDX-FileCopyrightText: SAP SE or an SAP affiliate company and IronCore contributors
// SPDX-License-Identifier: Apache-2.0

package push

// White-box tests for defaultClientFactory — package push (not push_test) so
// unexported types are accessible.

import (
	"context"
	"net/http"
	"testing"

	bmctls "github.com/SAP-cloud-infrastructure/metal-telemetry-operator/internal/tls"
)

func TestDefaultClientFactory_nilTLSProvider(t *testing.T) {
	f := &defaultClientFactory{tlsProvider: nil}
	c, err := f.NewClient(context.Background(), "host:443", "user", "pass")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	defer c.Close()

	rc, ok := c.(*redfishClient)
	if !ok {
		t.Fatalf("expected *redfishClient, got %T", c)
	}
	tr, ok := rc.hc.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("expected *http.Transport, got %T", rc.hc.Transport)
	}
	if tr.DialTLSContext != nil {
		t.Error("expected nil DialTLSContext when factory tlsProvider is nil")
	}
}

func TestDefaultClientFactory_insecureTLSProvider(t *testing.T) {
	f := &defaultClientFactory{tlsProvider: bmctls.NewDynamicPool(true)}
	c, err := f.NewClient(context.Background(), "host:443", "user", "pass")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	defer c.Close()

	rc, ok := c.(*redfishClient)
	if !ok {
		t.Fatalf("expected *redfishClient, got %T", c)
	}
	tr, ok := rc.hc.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("expected *http.Transport, got %T", rc.hc.Transport)
	}
	if tr.DialTLSContext == nil {
		t.Error("expected non-nil DialTLSContext for insecure provider")
	}
}

func TestDefaultClientFactory_secureTLSProvider(t *testing.T) {
	f := &defaultClientFactory{tlsProvider: bmctls.NewDynamicPool(false)}
	c, err := f.NewClient(context.Background(), "host:443", "user", "pass")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	defer c.Close()

	rc, ok := c.(*redfishClient)
	if !ok {
		t.Fatalf("expected *redfishClient, got %T", c)
	}
	tr, ok := rc.hc.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("expected *http.Transport, got %T", rc.hc.Transport)
	}
	if tr.DialTLSContext == nil {
		t.Error("expected non-nil DialTLSContext for non-nil secure provider")
	}
}
