# Design

## Context

See [proposal.md](proposal.md) for motivation.

MTO's current TLS stack is a single `*tls.Config` built once at startup in `buildBMCTLSConfig`
and threaded to `BMCReconciler.TLSConfig`, `push.Options.TLSConfig`, and `sse.ConnConfig.TLSConfig`.
The SSE connection manager (`sse.ConnectionManager.Ensure`) compares a snapshot `ConnConfig` via
`configEqual`; that function does not compare `TLSConfig`, so a trust pool change does not cause
reconnect today.

The SSE layer uses a plain `*http.Client` built from the static `*tls.Config` snapshot.
Long-lived SSE connections only dial a new TLS session on reconnect; changing the `*tls.Config`
pointer does nothing to an already-established stream.

## Goals / Non-Goals

**Goals:**
- Support file, Secret, and ClusterTrustBundle as independent, composable CA sources
- Live-reload from Secret and ClusterTrustBundle without pod restart
- Trigger SSE reconnect when the pool changes so the new trust anchors take effect
- Keep all existing flags and behavior unchanged (backward-compatible)

**Non-Goals:**
- Per-BMC trust isolation (different CAs for different BMCs) — union pool is sufficient
- Live reload of the file source — pod restart remains the mechanism for file-based updates
- Modifying metal-operator or metal-maintenance-operator

## Decisions

### New package: `internal/tls`

Introduces `DynamicPool` as the central type owning the CA pool lifecycle. Placing it in its own
package (not `cmd/`) avoids pulling it into reconciler packages directly and makes it testable in
isolation.

`DynamicPool` stores a `map[string][]byte` keyed by source name (`"file"`, `"secret/<name>"`,
`"ctb/<name>"`). On any `SetSource` / `RemoveSource` call, it rebuilds the `x509.CertPool` from
the union of all stored PEM bytes and stores the result in an `atomic.Pointer[x509.CertPool]`.
It also atomically increments a generation counter.

Alternative considered: a mutex-guarded `*tls.Config` rebuilt on each change — rejected because
it doesn't address the need for `DialTLSContext` to read the _current_ pool at each dial without
holding a lock during the TLS handshake.

### `DialTLSContext` on `http.Transport` instead of a static `*tls.Config`

`buildHTTPClient` is updated to accept a `TLSProvider` interface and build a transport whose
`DialTLSContext` reads the atomic pool pointer on each new connection:

```go
DialTLSContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
    dialer := tls.Dialer{Config: provider.BuildTLSConfig(serverName)}
    return dialer.DialContext(ctx, network, addr)
}
```

This means reconnect retries within a backoff window automatically use the latest pool — no
reconnect of the whole SSE goroutine is needed for reconnect retries within an already-stopped
connection.

Alternative: Pass a refreshed `*tls.Config` on each `Ensure()` call. Rejected because it doesn't
help retries that happen inside the SSE goroutine's own reconnect loop.

### `TLSGeneration uint64` in `ConnConfig` triggers `Ensure` reconnect

`configEqual` doesn't compare `TLSConfig`, so pool changes are invisible to the existing
reconnect mechanism. Adding `TLSGeneration uint64` to `ConnConfig` and comparing it in
`configEqual` is the minimal change: when the pool changes, the reconciler reads the new
generation and passes it in the next `ConnConfig`; `Ensure` sees a changed config and
reconnects.

Alternative: Explicit `connMgr.StopBMC()` calls from a pool watcher goroutine. Rejected because
it bypasses the controlled `Ensure` lifecycle (semaphore, state cleanup) and races with concurrent
reconciles for the same BMC.

### `TLSProvider` interface in the `sse` package

`sse.ConnConfig` takes a `TLSProvider` interface (`DialTLSFunc`, `Generation`, `BuildTLSConfig`,
`Insecure`) rather than a concrete `*DynamicPool`. This keeps the `sse` package independent of
`internal/tls` and allows straightforward test doubles.

Same interface is used in `push` for the subscription HTTP client.

### Source watchers as controller-runtime Reconcilers

Each source (Secret, ClusterTrustBundle) is a small controller-runtime `Reconciler` registered
with the manager. This reuses the existing informer/cache infrastructure, inherits leader
election, and handles watch re-establishment on disconnect automatically.

Alternative: `client.Watch` calls in background goroutines. Rejected due to added complexity
around reconnect, leader election coordination, and graceful shutdown.

### Pool change → BMC reconcile enqueue via `source.Channel`

`DynamicPool.Subscribe(chan<- event.GenericEvent)` sends an event when the pool changes.
`BMCReconciler.SetupWithManager` registers a `source.Channel` that maps each event to all
currently known BMC names (via `mgr.GetClient().List`). This is the idiomatic controller-runtime
pattern for external triggers and avoids a goroutine directly accessing the reconciler's internal
queue.

## Risks / Trade-offs

**Reconnect storm on pool change** → All BMC reconciles are enqueued when the pool changes. With
many BMCs, this can cause a reconnect burst. Mitigation: the existing `maxConcurrentConnects`
semaphore in `ConnectionManager` already bounds simultaneous SSE connects; the enqueue storm
is absorbed by the work queue with no additional rate limiting needed.

**TLS session does not update mid-stream** → `DialTLSContext` is called only when a new TCP+TLS
connection is established. An already-open SSE stream is not affected until it reconnects
naturally or is stopped. The pool-change → reconcile enqueue path handles the forced reconnect;
`DialTLSContext` only helps reconnect retries within the SSE goroutine's own backoff loop.
This is an acceptable trade-off: TLS sessions are long-lived by design.

**Secret RBAC scope** → The Secret watcher needs list/watch on Secrets. The scope is narrowed to
the config namespace via the manager's cache `ByObject` filter — the same mechanism already used
for the push ConfigMap. If `--bmc-ca-secret-namespace` differs from `--bmc-config-namespace`, a
second namespace entry is added to `ByObject`.

**ClusterTrustBundle API stability** → `ClusterTrustBundle` is `v1alpha1` as of k8s 1.27 (beta
in 1.29). If the API is not available on the cluster (older k8s), the watcher reconciler returns
`ctrl.Result{RequeueAfter: 60s}` with a startup log warning and does not block MTO startup.
Mitigation: the flag is off by default; CRD availability is checked at registration time.

## Migration Plan

1. Deploy the updated MTO with no new flags — existing `--bmc-ca-bundle-file` and
   `--bmc-insecure-tls` behavior is unchanged (file source loads at startup as before).
2. To enable live-reload via Secret: create the Secret and add `--bmc-ca-secret-name` / 
   `--bmc-ca-secret-namespace` to the deployment.
3. To enable ClusterTrustBundle: add `--bmc-signer-name` once the PKI signer creates the bundle.
4. Rollback: remove the new flags; MTO reverts to static file-based TLS config.
