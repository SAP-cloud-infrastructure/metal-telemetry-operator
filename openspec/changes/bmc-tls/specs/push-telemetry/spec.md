# Spec Delta

## ADDED Requirements

### Requirement: Outbound Redfish client uses configurable TLS mode
The push subscription reconciler's outbound Redfish client (used to create and delete
EventDestination subscriptions on BMCs) SHALL use the same TLS configuration as the
SSE collection path. It SHALL NOT hardcode `InsecureSkipVerify=true`.

#### Scenario: Strict mode — subscription client validates BMC certificate
- **WHEN** `--bmc-insecure-tls=false` and a BMC has a hostname set
- **THEN** subscription creation and deletion requests to the BMC validate the TLS
  certificate against the configured CA bundle or platform root CAs

#### Scenario: Insecure mode — subscription client skips verification
- **WHEN** `--bmc-insecure-tls=true`
- **THEN** subscription creation and deletion requests use `InsecureSkipVerify=true`,
  preserving existing behavior
