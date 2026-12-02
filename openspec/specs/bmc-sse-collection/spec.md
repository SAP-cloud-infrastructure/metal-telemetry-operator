# bmc-sse-collection Specification

## Purpose

Defines how the operator discovers BMC SSE capability, selects the correct filter syntax per vendor, maintains persistent SSE connections, and recovers from failures — the end-to-end lifecycle of streaming MetricReport events from a BMC.

## Requirements

### Requirement: SSE capability detection

For each BMC resource, the operator probes `/redfish/v1/EventService` to determine whether SSE MetricReport streaming is available and which filter syntax variant to use.

#### Scenario: BMC has no SSE URI
- **WHEN** `EventService.ServerSentEventUri` is absent or empty
- **THEN** the operator marks the BMC with mode `Unsupported`, makes no connection attempt, and does not requeue for SSE-related reconciliation

#### Scenario: Lenovo XCC3 detected
- **WHEN** `EventService` response contains an `SSEFilterPropertiesSupported` object
- **THEN** the operator selects filter syntax `Unquoted` (`eq MetricReport`)

#### Scenario: Dell iDRAC10 detected
- **WHEN** `EventService.@odata.type` contains `v1_11_0` and `SSEFilterPropertiesSupported` is absent
- **THEN** the operator selects filter syntax `Quoted` (`eq 'MetricReport'`)

#### Scenario: Dell iDRAC9 or unknown vendor with SSE URI
- **WHEN** `ServerSentEventUri` is present, `SSEFilterPropertiesSupported` is absent, and `@odata.type` does not contain `v1_11_0`
- **THEN** the operator selects filter syntax `Unquoted` (`eq MetricReport`)

### Requirement: Persistent SSE connection per BMC

The operator maintains one long-lived HTTP GET connection per SSE-capable BMC, streaming `#MetricReport` format events.

#### Scenario: SSE connection established
- **WHEN** a BMC is detected as SSE-capable with a valid SSE URI and credentials
- **THEN** the operator opens an HTTP GET to `<ServerSentEventUri>?$filter=EventFormatType eq ['MetricReport']` with TLS and Basic Auth, and begins consuming the event stream

#### Scenario: SSE stream delivers MetricReport event
- **WHEN** an SSE event with `@odata.type` matching `#MetricReport.*` arrives on the stream
- **THEN** the operator parses the event body and forwards MetricValues to the metric sink

#### Scenario: SSE stream delivers non-MetricReport event
- **WHEN** an SSE event with `@odata.type` NOT matching `#MetricReport.*` arrives (e.g. `#Event.*`)
- **THEN** the operator discards the event without publishing metrics or logging an error

#### Scenario: SSE connection drops
- **WHEN** the HTTP stream is closed, errors, or times out
- **THEN** the operator reconnects with exponential backoff and jitter; `BMCTelemetry.status.connectionState` transitions to `Reconnecting` during the backoff interval

### Requirement: Bounded concurrent connections (thundering herd prevention)

The operator bounds the number of simultaneously in-flight SSE connect attempts to prevent a fleet-wide restart from overwhelming the network.

#### Scenario: Startup with many BMCs
- **WHEN** the operator starts and reconciles a large number of SSE-capable BMCs simultaneously
- **THEN** new SSE connect attempts are serialized through a semaphore (configurable `maxConcurrentConnects`, default 50); BMCs beyond the limit queue and connect as slots become available

#### Scenario: Reconnect after failure
- **WHEN** an existing SSE connection drops and the operator attempts to reconnect
- **THEN** the reconnect attempt also acquires the semaphore before dialing, subject to the same concurrency limit

### Requirement: Credential rotation handling

When a `BMCSecret` referenced by a BMC is updated, the operator reconnects with the new credentials.

#### Scenario: Credential update detected
- **WHEN** the reconciler observes that the credentials for a connected BMC have changed (e.g. password rotation)
- **THEN** the existing SSE connection is cancelled and a new connection is established with the updated credentials

### Requirement: BMC deletion cleanup

When a BMC resource is deleted, the operator terminates its SSE connection and removes associated metrics.

#### Scenario: BMC deleted
- **WHEN** a BMC resource is deleted from Kubernetes
- **THEN** the operator cancels the BMC's SSE goroutine, removes the connection from the manager, deletes the `BMCTelemetry` resource, and calls `Forget(bmcName)` on the metric sink to remove all associated Prometheus series

### Requirement: EventService probe failure backoff
When the EventService probe fails, the operator SHALL apply exponential backoff per BMC, beginning at 5 minutes and doubling on each consecutive failure up to a maximum of 30 minutes. The failure counter SHALL reset when a new reconcile is triggered for the BMC (not only on success), so that any external change — credential rotation, spec update, or BMC object change — causes an immediate retry.

#### Scenario: First probe failure requeues after 5 minutes
- **WHEN** the EventService probe fails for the first time for a given BMC
- **THEN** the reconciler requeues after 5 minutes

#### Scenario: Consecutive failures double the requeue interval
- **WHEN** the EventService probe fails on consecutive reconcile cycles for the same BMC
- **THEN** each failure doubles the requeue interval (5 min → 10 min → 20 min → 30 min), and the interval does not grow beyond 30 minutes

#### Scenario: Failure counter resets on any reconcile trigger
- **WHEN** a new reconcile is triggered for a BMC that was in probe backoff (e.g. via credential rotation or a BMC spec change)
- **THEN** the failure counter is reset and the next probe failure starts backoff from 5 minutes again

#### Scenario: Successful probe clears backoff
- **WHEN** the EventService probe succeeds after one or more prior failures
- **THEN** the failure counter is reset and the BMC proceeds to SSE connection setup with no residual backoff

### Requirement: Idempotent EventService probe condition updates
The operator SHALL NOT issue a Kubernetes status patch for the `SchemaDetected` condition when the condition's `Status` and `Reason` fields are unchanged from their current values. This prevents the `Owns(BMCTelemetry)` watch from re-enqueueing an immediate reconcile on every probe failure, which would otherwise bypass the probe backoff.

#### Scenario: Repeated probe failure does not re-enqueue via watch
- **WHEN** the EventService probe fails and the `SchemaDetected` condition is already `False/ProbeFailed`
- **THEN** no status patch is issued and no watch-triggered reconcile is enqueued for the owning BMC

#### Scenario: First probe failure writes the condition
- **WHEN** the EventService probe fails and `SchemaDetected` is not yet `False/ProbeFailed`
- **THEN** the condition is patched to `False/ProbeFailed`

#### Scenario: Probe recovery writes the condition
- **WHEN** the EventService probe succeeds and `SchemaDetected` is not yet `True/Probed`
- **THEN** the condition is patched to `True/Probed`

### Requirement: Stable EventService probe error messages
The error message stored in the `SchemaDetected` condition SHALL NOT include ephemeral TCP connection details (source address, source port). The message SHALL convey the failure type in a stable, human-readable form so that repeated failures for the same root cause produce an identical condition message. The message SHALL also append the computed next-retry duration in the form `(next retry in ~Xm)` so that operators can understand the current backoff state without inspecting controller logs.

#### Scenario: Connection reset error is normalised
- **WHEN** the EventService probe fails with a `connection reset by peer` TCP error
- **THEN** the `SchemaDetected` condition message is `"EventService probe failed: connection reset by peer"` (no port or address)

#### Scenario: Other network errors are normalised
- **WHEN** the EventService probe fails with any network-level error containing ephemeral address or port data
- **THEN** the `SchemaDetected` condition message omits those ephemeral parts and retains only the stable error class

#### Scenario: Retry hint is appended to condition message
- **WHEN** the EventService probe fails and the backoff duration is 20 minutes
- **THEN** the `SchemaDetected` condition message ends with `(next retry in ~20m)`

### Requirement: Connected condition coherence during probe backoff
When the EventService probe fails, the operator SHALL set the `Connected` condition on the BMCTelemetry resource to `False` with reason `ProbeFailed`. The operator SHALL NOT issue a status patch for the `Connected` condition when it is already `False/ProbeFailed`. The condition returns to `True` only via the SSE stream layer when a stream is successfully established.

#### Scenario: Probe failure clears stale Connected condition
- **WHEN** the EventService probe fails and the `Connected` condition is currently `True`
- **THEN** the `Connected` condition is patched to `False/ProbeFailed`

#### Scenario: Repeated probe failure does not re-patch Connected
- **WHEN** the EventService probe fails and the `Connected` condition is already `False/ProbeFailed`
- **THEN** no status patch is issued for the `Connected` condition

#### Scenario: Probe success does not directly update Connected
- **WHEN** the EventService probe succeeds after prior failures
- **THEN** the `Connected` condition is managed by the SSE stream layer (not set to `True` by the probe itself)

### Requirement: ProbeBackoff ConnectionState during probe failure
When the EventService probe fails, the operator SHALL set `status.connectionState` to `ProbeBackoff`. The `ConnectionState` type in the CRD SHALL include `ProbeBackoff` as a valid enum value. The field is updated by the SSE stream layer when a stream is established; the probe only writes `ProbeBackoff` on failure.

#### Scenario: Probe failure sets ProbeBackoff connectionState
- **WHEN** the EventService probe fails (regardless of prior connectionState value)
- **THEN** `status.connectionState` is set to `ProbeBackoff`

#### Scenario: ProbeBackoff is a valid CRD enum value
- **WHEN** a BMCTelemetry resource has `connectionState: ProbeBackoff`
- **THEN** the Kubernetes API server accepts the value without a validation error
