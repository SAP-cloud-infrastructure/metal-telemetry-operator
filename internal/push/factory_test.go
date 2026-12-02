// SPDX-FileCopyrightText: SAP SE or an SAP affiliate company and IronCore contributors
// SPDX-License-Identifier: Apache-2.0

package push

// White-box tests for defaultClientFactory — package push (not push_test) so
// unexported types are accessible.

import (
	"context"
	"crypto/tls"
	"net/http"
	"testing"
)

func TestDefaultClientFactory_nilTLSConfig(t *testing.T) {
	f := &defaultClientFactory{tlsCfg: nil}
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
		// nil Transport means the DefaultTransport is used — also acceptable for nil cfg.
		if rc.hc.Transport != nil {
			t.Fatalf("expected *http.Transport or nil transport, got %T", rc.hc.Transport)
		}
		return
	}
	if tr.TLSClientConfig != nil {
		t.Errorf("expected nil TLSClientConfig when factory tlsCfg is nil, got %+v", tr.TLSClientConfig)
	}
}

func TestDefaultClientFactory_insecureTLSConfig(t *testing.T) {
	insecureCfg := &tls.Config{InsecureSkipVerify: true} //nolint:gosec
	f := &defaultClientFactory{tlsCfg: insecureCfg}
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
	if tr.TLSClientConfig != insecureCfg {
		t.Errorf("TLSClientConfig should be the exact config passed in; InsecureSkipVerify=%v",
			tr.TLSClientConfig != nil && tr.TLSClientConfig.InsecureSkipVerify)
	}
}

func TestDefaultClientFactory_customTLSConfig(t *testing.T) {
	customCfg := &tls.Config{ServerName: "bmc.example.com"}
	f := &defaultClientFactory{tlsCfg: customCfg}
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
	if tr.TLSClientConfig != customCfg {
		t.Errorf("TLSClientConfig should be the exact config passed in")
	}
	if tr.TLSClientConfig.InsecureSkipVerify {
		t.Error("InsecureSkipVerify must not be set on a non-insecure config")
	}
}
