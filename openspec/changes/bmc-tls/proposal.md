# Proposal

## Why

MTO's outbound connections to BMCs over Redfish use `InsecureSkipVerify: true` today,
bypassing TLS certificate validation entirely. This prevents deployment in environments
that require verified TLS and conflates two separate concerns: the `--push-insecure-tls`
flag only controls push subscriptions, while SSE connections have no configurable TLS
mode at all.

## What Changes

- **New flag `--bmc-insecure-tls`** replaces `--push-insecure-tls` and governs all outbound
  BMC connections: SSE probe, SSE stream, and push Redfish subscription client
- **Hostname-based connection in strict mode**: when `--bmc-insecure-tls=false`, all outbound
  connections use `bmc.spec.hostname` as the TLS SNI host instead of `bmc.status.ip`
- **Fail-safe for missing hostname**: if `--bmc-insecure-tls=false` and `bmc.spec.hostname`
  is nil, the probe fails immediately with a descriptive log message rather than falling back
  silently
- **Optional CA bundle**: at startup, the operator loads a PEM CA bundle from
  `/etc/ssl/bmc-certs/ca-bundle.pem` if present; the file is provided via an optional
  Kubernetes Secret (`metal-telemetry-operator-bmc-ca-bundle`) mounted with `optional: true`
  so deployments without a custom CA are unaffected
- **Fix push Redfish client TLS**: the push subscription reconciler's Redfish client currently
  hardcodes `InsecureSkipVerify: true` and ignores the flag; it will use the same `*tls.Config`
  as the SSE path
- **BREAKING**: Helm values key `push.insecureTLS` renamed to `bmc.insecureTLS`

## Capabilities

### New Capabilities

- `bmc-tls-verification`: Governs TLS verification for all outbound BMC connections — strict
  vs insecure mode, hostname selection when strict, fail-safe when hostname is unset, and
  optional custom CA bundle loaded from a Secret-backed volume mount at startup

### Modified Capabilities

- `bmc-sse-collection`: SSE probe and stream connection now use `bmc.spec.hostname` as the
  connection host when TLS strict mode is active
- `push-telemetry`: push Redfish subscription client now respects the operator's configurable
  TLS mode instead of hardcoding `InsecureSkipVerify: true`

## Impact

- `cmd/main.go` — flag rename, CA bundle loading, `*tls.Config` construction and injection
- `internal/sse/vendor.go` — `buildHTTPClient(bool)` → `buildHTTPClient(*tls.Config)`;
  `ProbeEventService` signature updated
- `internal/sse/conn.go` — `ConnConfig.InsecureTLS bool` → `TLSConfig *tls.Config`
- `internal/controller/bmc_reconciler.go` — `BMCReconciler.InsecureTLS bool` →
  `TLSConfig *tls.Config`; hostname selection logic in `probeEventServiceForBMC`
- `internal/push/reconciler.go` — `defaultClientFactory` uses configurable TLS config
- `config/manager/manager.yaml` — optional Secret volume + mount for CA bundle (survives
  `make helm` via kustomize)
- `dist/chart/values.yaml` — **BREAKING** `push.insecureTLS` → `bmc.insecureTLS`; new
  `--bmc-insecure-tls` arg in `manager.args`
