// SPDX-FileCopyrightText: SAP SE or an SAP affiliate company and IronCore contributors
// SPDX-License-Identifier: Apache-2.0

package tls

import (
	"context"
	"crypto/tls"
	"net"

	"sigs.k8s.io/controller-runtime/pkg/event"
)

// TLSProvider is the interface consumed by the sse, push, and controller packages.
// It decouples those packages from the concrete *DynamicPool type.
type TLSProvider interface {
	// DialTLSFunc returns a DialTLSContext callback suitable for http.Transport.
	// The callback reads the current CA pool atomically on each new TLS dial.
	DialTLSFunc(serverName string) func(context.Context, string, string) (net.Conn, error)

	// Generation returns the current pool generation. The caller stores this in
	// ConnConfig.TLSGeneration so configEqual can detect pool changes.
	Generation() uint64

	// BuildTLSConfig returns a *tls.Config snapshot for the current pool state.
	// Returns nil when the pool is empty (fall back to system CAs).
	BuildTLSConfig(serverName string) *tls.Config

	// Insecure reports whether TLS certificate verification is disabled.
	Insecure() bool

	// Subscribe registers ch to receive a GenericEvent on every pool change.
	// The channel should be buffered. Full channels are silently skipped.
	Subscribe(ch chan<- event.GenericEvent)
}

// compile-time assertion: *DynamicPool satisfies TLSProvider.
var _ TLSProvider = (*DynamicPool)(nil)
