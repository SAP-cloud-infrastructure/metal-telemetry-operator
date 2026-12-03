# Proposal

## Why

MTO connects to BMC Redfish endpoints over TLS. With BMC certificate lifecycle management
(automated CSR generation → signing by a custom signer controller → `ClusterTrustBundle`
publication → certificate installation on the BMC), BMCs will present certificates signed by an
operator-controlled CA rather than self-signed certs. MTO must verify these certificates, which
requires the signer's CA bundle to be available at connection time — and because MTO is a public,
multi-tenant project, consumers must be able to deliver that CA bundle through whichever mechanism
they already use (file mount, Kubernetes Secret, `ClusterTrustBundle`, vault-agent, ESO,
cert-manager, etc.) without code changes, and have it take effect without a pod restart.

## What Changes

- **New `internal/tls` package** with a `DynamicPool` type: holds an `atomic.Pointer[x509.CertPool]`
  updated by multiple named sources; emits a generation counter on each change; notifies subscribers
  via channel.
- **File source** (existing `--bmc-ca-bundle-file`): loaded at startup into the pool; file mount +
  pod restart remains the reload mechanism for this source (backward-compatible, no behaviour change).
- **New Secret source** (`--bmc-ca-secret-name` / `--bmc-ca-secret-namespace` flags): controller-runtime
  reconciler watching a named Secret; reads `ca.crt` data key (falls back to `tls.crt`); calls
  `pool.SetSource` on creation/update, `pool.RemoveSource` on deletion.
- **New ClusterTrustBundle source** (`--bmc-signer-name` flag): controller-runtime reconciler watching
  `ClusterTrustBundle` objects filtered by `spec.signerName`; reads `spec.trustBundle` PEM; calls
  `pool.SetSource` on change.
- **`sse.ConnConfig.TLSProvider` interface + `TLSGeneration uint64`**: replaces the static
  `*tls.Config` snapshot; `configEqual` gains a generation comparison so a pool change triggers
  SSE reconnect.
- **`DialTLSContext` on `http.Transport`**: `buildHTTPClient` uses a callback that reads the atomic
  pool pointer at each new TLS dial, so reconnect retries within a session always use the current CA
  bundle.
- **Pool change → BMC reconcile enqueue**: `DynamicPool.Subscribe` registers a channel; `BMCReconciler`
  uses a `source.Channel` watch to re-enqueue all BMC objects when the pool changes.
- **Merge semantics**: all active sources are unioned into one `x509.CertPool`. When pool is empty:
  falls back to system CAs. `--bmc-insecure-tls=true` overrides all pool logic.

## Capabilities

### New Capabilities

- `bmc-tls-trust`: Dynamic, multi-source CA bundle trust management for all outbound BMC TLS
  connections. Covers pool merge semantics, source types (file, Secret, ClusterTrustBundle), live
  reload behaviour, reconnect triggering on pool change, and fallback priority.

### Modified Capabilities

- `bmc-sse-collection`: The SSE connection lifecycle gains a requirement that pool changes trigger
  reconnect of active SSE streams via the existing `Ensure`/`configEqual` mechanism.

## Impact

- **New flags**: `--bmc-ca-secret-name`, `--bmc-ca-secret-namespace`, `--bmc-signer-name`
- **Existing flags unchanged**: `--bmc-insecure-tls`, `--bmc-ca-bundle-file`
- **New RBAC**: `get`/`list`/`watch` on `certificates.k8s.io/v1alpha1/ClusterTrustBundle`
  (cluster-scoped); Secret `get`/`list`/`watch` scoped to config namespace
- **Files changed**: `cmd/main.go`, `internal/sse/conn.go`, `internal/sse/manager.go`,
  `internal/controller/bmc_reconciler.go`, `internal/push/push.go`, `config/rbac/`
- **New files**: `internal/tls/pool.go`, `internal/tls/secret_source.go`, `internal/tls/ctb_source.go`
- **No API changes** to CRDs or existing flags
