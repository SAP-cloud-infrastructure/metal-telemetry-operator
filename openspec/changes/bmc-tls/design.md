# Design

## Context

MTO makes outbound Redfish HTTPS connections to BMCs via two paths:

1. **SSE path** (`internal/sse/vendor.go`, `internal/sse/conn.go`,
   `internal/controller/bmc_reconciler.go`) — probes `/redfish/v1/EventService` and
   maintains a long-lived SSE stream per BMC
2. **Push path** (`internal/push/reconciler.go`) — creates/deletes
   EventDestination subscriptions on the BMC

Today both paths hardcode or default to `InsecureSkipVerify: true`. The SSE path
has a `--push-insecure-tls` flag that only controls the SSE probe/connection. The push
path ignores the flag entirely and always skips verification.

The key external type comes from `metal-operator`: `bmc.Spec.Hostname *string` (optional
field, populated for all BMCs in the target fleet).

## Goals / Non-Goals

**Goals**
- Single unified `*tls.Config` threaded through both paths from `cmd/main.go`
- `--bmc-insecure-tls` replaces `--push-insecure-tls` with broader scope
- In strict mode, connections use `bmc.spec.hostname` as the dial target
- Optional CA bundle loaded once at startup from a Secret-backed mount
- Helm values restructured: `push.insecureTLS` → `bmc.insecureTLS`

**Non-Goals**
- Live reload of CA bundle without restart (deferred)
- Per-BMC TLS configuration
- mTLS (client certificates)

## Decisions

### Decision: `*tls.Config` as the single TLS abstraction

Pass `*tls.Config` (not `bool`) through the call stack. Three states map naturally:

| Config value | Meaning |
|---|---|
| `{InsecureSkipVerify: true}` | insecure mode |
| `nil` | system root CAs, standard validation |
| `{RootCAs: pool}` | custom CA bundle |

This avoids `(bool, *x509.CertPool)` pairs and allows adding future fields
(e.g., client certificates) without touching call signatures.

**Alternative considered**: keep `bool insecure` and add a separate `*x509.CertPool`
parameter. Rejected: two parameters conflate concerns and complicate every call site.

### Decision: Fail-fast on missing hostname in strict mode

When `--bmc-insecure-tls=false` and `bmc.spec.hostname == nil`, fail the probe
with a clear log message rather than silently falling back to the IP. The fallback
would defeat the security intent of enabling strict TLS.

The check lives in `probeEventServiceForBMC` in `bmc_reconciler.go`, before
`ProbeEventService` is called, since that is where both the BMC object and the TLS
config are in scope.

### Decision: Optional Secret volume with `optional: true`

The CA bundle is delivered via a Kubernetes Secret
(`metal-telemetry-operator-bmc-ca-bundle`) mounted at `/etc/ssl/bmc-certs/`.
Using `optional: true` on the volume means:
- The pod starts even if the Secret does not exist
- Deployments that don't need a custom CA require zero configuration change
- Conditional Helm template logic (which would be clobbered by `make helm`) is avoided

The file path (`/etc/ssl/bmc-certs/ca-bundle.pem`) is exposed as a flag
`--bmc-ca-bundle-file` defaulting to that path, so operators can override it.

### Decision: `config/manager/manager.yaml` for volume changes

The kubebuilder `helm alpha v2` plugin fully regenerates `dist/chart/templates/`
from `config/` via `make helm`. Volume and volumeMount additions MUST be in
`config/manager/manager.yaml` to survive regeneration. `dist/chart/values.yaml`
is preserved and is the right place for values changes.

### Decision: Rename flag in-place, no deprecation shim

`--push-insecure-tls` is renamed to `--bmc-insecure-tls` as a clean break.
Helm values follow: `push.insecureTLS` → `bmc.insecureTLS`. A shim is not
warranted because this is an internal operator flag; deployments are updated
via the Helm chart.

## Risks / Trade-offs

**[Risk]** BMC certificate hostname mismatch → **Mitigation**: the fleet already
populates `bmc.spec.hostname`, which should match the certificate CN/SAN. Operators
should validate before setting `--bmc-insecure-tls=false` fleet-wide.

**[Risk]** Breaking change in Helm values → **Mitigation**: the `bmc.insecureTLS`
key defaults to `false` in `values.yaml`, matching the new secure default. Operators
running with `push.insecureTLS: true` must update their values on upgrade.

**[Risk]** CA bundle file absent after mount (Secret deleted post-startup) →
**Mitigation**: bundle is loaded once at startup. A pod restart will re-evaluate.
Live reload is a known non-goal.

## Migration Plan

1. Update Helm values: rename `mto-core.push.insecureTLS` → `mto-core.bmc.insecureTLS`
2. If using a custom CA, create the Secret
   `metal-telemetry-operator-bmc-ca-bundle` with key `ca-bundle.pem`
3. Deploy the new chart version; the operator pod restarts and picks up the
   new flag and volume mount
4. **Rollback**: redeploy the previous chart version; the old `--push-insecure-tls`
   flag is restored

## Open Questions

None — all decisions needed for the task breakdown are resolved above.
