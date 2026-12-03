// SPDX-FileCopyrightText: SAP SE or an SAP affiliate company and IronCore contributors
// SPDX-License-Identifier: Apache-2.0

package tls

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"net"
	"sync"
	"sync/atomic"

	"sigs.k8s.io/controller-runtime/pkg/event"
)

// DynamicPool holds a merged x509.CertPool built from multiple named PEM sources.
// Sources are added or removed via SetSource/RemoveSource; the pool is rebuilt atomically
// on each change. A generation counter increments on every rebuild. Subscribers are
// notified via a channel on each change.
//
// When insecure is true, all pool logic is bypassed and TLS certificate verification
// is disabled for all connections.
type DynamicPool struct {
	insecure bool

	mu         sync.Mutex
	sources    map[string][]byte
	generation atomic.Uint64
	pool       atomic.Pointer[x509.CertPool]
	subs       []chan<- event.GenericEvent
}

// NewDynamicPool creates a DynamicPool. When insecure is true, all TLS certificate
// verification is skipped regardless of pool contents.
func NewDynamicPool(insecure bool) *DynamicPool {
	return &DynamicPool{
		insecure: insecure,
		sources:  make(map[string][]byte),
	}
}

// SetSource adds or replaces a named PEM source in the pool. The pool is rebuilt and
// the generation incremented on every call.
func (p *DynamicPool) SetSource(name string, pem []byte) {
	p.mu.Lock()
	p.sources[name] = pem
	p.rebuild()
	subs := p.subs
	p.mu.Unlock()
	p.notify(subs)
}

// RemoveSource removes a named source from the pool. If the source was not present this
// is a no-op. The pool is rebuilt and the generation incremented when removal occurs.
func (p *DynamicPool) RemoveSource(name string) {
	p.mu.Lock()
	if _, ok := p.sources[name]; !ok {
		p.mu.Unlock()
		return
	}
	delete(p.sources, name)
	p.rebuild()
	subs := p.subs
	p.mu.Unlock()
	p.notify(subs)
}

// Generation returns the current pool generation counter. It increments on every
// SetSource or RemoveSource call that changes the pool.
func (p *DynamicPool) Generation() uint64 {
	return p.generation.Load()
}

// Insecure reports whether this pool was created with insecure=true.
func (p *DynamicPool) Insecure() bool {
	return p.insecure
}

// Subscribe registers ch to receive a GenericEvent whenever the pool changes.
// Sends are non-blocking; a full channel is silently skipped.
func (p *DynamicPool) Subscribe(ch chan<- event.GenericEvent) {
	p.mu.Lock()
	p.subs = append(p.subs, ch)
	p.mu.Unlock()
}

// BuildTLSConfig returns a *tls.Config for the current pool state.
//   - insecure=true  → {InsecureSkipVerify: true}
//   - pool non-empty → {RootCAs: pool}
//   - pool empty     → nil (caller falls back to system CAs)
func (p *DynamicPool) BuildTLSConfig(_ string) *tls.Config {
	if p.insecure {
		return &tls.Config{InsecureSkipVerify: true} //nolint:gosec
	}
	pool := p.pool.Load()
	if pool == nil {
		return nil
	}
	return &tls.Config{RootCAs: pool}
}

// DialTLSFunc returns a DialTLSContext callback that reads the current pool atomically
// at each new TLS dial, so reconnect retries within an HTTP transport always use the
// latest trust anchors without rebuilding the client.
func (p *DynamicPool) DialTLSFunc(serverName string) func(context.Context, string, string) (net.Conn, error) {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		cfg := p.BuildTLSConfig(serverName)
		if cfg == nil {
			cfg = &tls.Config{}
		} else {
			cfg = cfg.Clone()
		}
		if serverName != "" {
			cfg.ServerName = serverName
		}
		d := &tls.Dialer{Config: cfg}
		return d.DialContext(ctx, network, addr)
	}
}

// rebuild reconstructs the merged pool from all current sources.
// Must be called with p.mu held.
func (p *DynamicPool) rebuild() {
	if len(p.sources) == 0 {
		p.pool.Store(nil)
	} else {
		merged := x509.NewCertPool()
		for _, pem := range p.sources {
			merged.AppendCertsFromPEM(pem)
		}
		p.pool.Store(merged)
	}
	p.generation.Add(1)
}

func (p *DynamicPool) notify(subs []chan<- event.GenericEvent) {
	for _, ch := range subs {
		select {
		case ch <- event.GenericEvent{}:
		default:
		}
	}
}
