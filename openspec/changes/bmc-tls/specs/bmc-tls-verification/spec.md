# Spec Delta

## Purpose

Governs TLS verification for all outbound Redfish BMC connections: configurable strict
or insecure mode, hostname-based connection when strict, fail-safe when hostname is unset,
and optional custom CA bundle loaded from a Kubernetes Secret-backed volume at startup.

## ADDED Requirements

### Requirement: Configurable TLS verification mode
The system SHALL support two TLS verification modes for all outbound BMC connections:
strict (certificate chain and hostname validated) and insecure (verification skipped).
The mode is configured via `--bmc-insecure-tls` and applies uniformly to SSE probes,
SSE streams, and push Redfish subscription requests.

#### Scenario: Insecure mode skips TLS verification
- **WHEN** the operator starts with `--bmc-insecure-tls=true`
- **THEN** all outbound BMC connections use `InsecureSkipVerify=true` and no hostname
  or certificate validation is performed

#### Scenario: Strict mode enforces certificate validation
- **WHEN** the operator starts with `--bmc-insecure-tls=false` (default)
- **THEN** all outbound BMC connections validate the server certificate against the
  configured CA bundle or platform root CAs, and validate the hostname

### Requirement: Hostname selection in strict TLS mode
When strict TLS verification is active, the system SHALL use `bmc.spec.hostname` as
the connection host, enabling correct TLS SNI and certificate CN/SAN validation.

#### Scenario: Strict mode uses hostname as connection target
- **WHEN** `--bmc-insecure-tls=false` and `bmc.spec.hostname` is set
- **THEN** all outbound BMC connections dial `bmc.spec.hostname`, not `bmc.status.ip`

### Requirement: Fail-safe when hostname is unset in strict mode
When strict TLS verification is active but `bmc.spec.hostname` is nil, the system
SHALL fail the operation with a descriptive message and SHALL NOT fall back to the IP.

#### Scenario: Missing hostname fails probe with descriptive message
- **WHEN** `--bmc-insecure-tls=false` and `bmc.spec.hostname` is nil
- **THEN** the probe fails and the operator logs a message indicating that
  `insecureTLS=false` requires either `bmc.spec.hostname` to be set or
  `--bmc-insecure-tls=true` to be passed

### Requirement: Optional CA bundle from Secret-backed volume
The system SHALL load a PEM CA bundle from `/etc/ssl/bmc-certs/ca-bundle.pem` at
startup when the file exists. When present, that bundle SHALL be used as the trust
anchor for all outbound BMC TLS connections. When absent, the platform root CA store
is used. The file is provided via an optional Kubernetes Secret volume mount so that
deployments without a custom CA require no configuration change.

#### Scenario: CA bundle present — used as trust anchor
- **WHEN** `/etc/ssl/bmc-certs/ca-bundle.pem` is present at startup and contains
  valid PEM certificate data
- **THEN** the operator uses that bundle as the TLS trust anchor for all outbound
  BMC connections

#### Scenario: CA bundle absent — platform CAs used without error
- **WHEN** `/etc/ssl/bmc-certs/ca-bundle.pem` does not exist at startup
- **THEN** the operator uses the platform root CA store and starts without error
