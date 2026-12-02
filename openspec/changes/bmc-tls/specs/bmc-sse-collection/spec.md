# Spec Delta

## ADDED Requirements

### Requirement: Host selection for SSE probe and connections
When TLS strict mode is active, the SSE EventService probe and all subsequent SSE stream
connections SHALL use `bmc.spec.hostname` as the HTTP host. This requirement is governed
by the `bmc-tls-verification` capability; when hostname is unset in strict mode the probe
fails rather than falling back to `bmc.status.ip`.

#### Scenario: Strict mode — SSE probe dials hostname
- **WHEN** `--bmc-insecure-tls=false` and `bmc.spec.hostname` is set
- **THEN** the EventService probe issues its GET request against `bmc.spec.hostname`,
  enabling TLS certificate hostname validation

#### Scenario: Insecure mode — SSE probe dials IP
- **WHEN** `--bmc-insecure-tls=true`
- **THEN** the EventService probe issues its GET request against `bmc.status.ip`,
  preserving existing behavior
