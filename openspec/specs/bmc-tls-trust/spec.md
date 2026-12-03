# bmc-tls-trust Specification

## Purpose

Manages the set of CA certificates the operator trusts when verifying TLS certificates
presented by BMC Redfish endpoints, supporting multiple delivery mechanisms (file, Secret,
ClusterTrustBundle) that can be configured independently and updated at runtime.

## Requirements

### Requirement: File CA bundle source
The operator SHALL load PEM CA certificates from the file at `--bmc-ca-bundle-file` at startup
and add them to the trust pool. If the file is absent at startup, this source contributes no
certificates and no error is raised. The file source is static; a pod restart is required to
pick up changes to the file.

#### Scenario: File exists at startup
- **WHEN** the file at `--bmc-ca-bundle-file` exists and contains valid PEM certificates
- **THEN** those certificates are added to the trust pool before any BMC connection is attempted

#### Scenario: File is absent at startup
- **WHEN** the file at `--bmc-ca-bundle-file` does not exist
- **THEN** the operator starts successfully, the file source contributes no certificates, and other configured sources or the system CA fallback apply

### Requirement: Secret CA bundle source
When `--bmc-ca-secret-name` is configured, the operator SHALL watch the named Kubernetes Secret
for a `ca.crt` data key. On Secret creation or update, the PEM value SHALL be merged into the
trust pool. On Secret deletion, its contribution SHALL be removed from the pool.

#### Scenario: Secret is created
- **WHEN** the Secret named by `--bmc-ca-secret-name` is created with a valid `ca.crt` PEM value
- **THEN** the certificates are added to the trust pool without a pod restart

#### Scenario: Secret is updated
- **WHEN** the `ca.crt` value in the watched Secret changes
- **THEN** the trust pool is updated with the new certificates and existing BMC connections are re-established

#### Scenario: Secret is deleted
- **WHEN** the watched Secret is deleted
- **THEN** its certificates are removed from the trust pool and existing BMC connections are re-established

### Requirement: ClusterTrustBundle source
When `--bmc-signer-name` is configured, the operator SHALL watch `ClusterTrustBundle` resources
whose `spec.signerName` matches the configured value. On bundle creation or update, the
`spec.trustBundle` PEM SHALL be merged into the trust pool. On deletion, its contribution SHALL
be removed.

#### Scenario: Matching ClusterTrustBundle exists
- **WHEN** a `ClusterTrustBundle` with `spec.signerName` equal to `--bmc-signer-name` exists
- **THEN** its `spec.trustBundle` PEM certificates are added to the trust pool

#### Scenario: ClusterTrustBundle is updated
- **WHEN** the `spec.trustBundle` of a matching ClusterTrustBundle changes (e.g. CA rotation)
- **THEN** the trust pool is updated and existing BMC connections are re-established

#### Scenario: ClusterTrustBundle is deleted
- **WHEN** a matching ClusterTrustBundle is deleted
- **THEN** its certificates are removed from the trust pool and existing BMC connections are re-established

### Requirement: Union pool merge
When multiple sources are configured and active, the operator SHALL merge all contributed PEM
certificates into a single trust pool. A BMC TLS certificate is accepted if its chain verifies
against any CA present in the merged pool.

#### Scenario: File and Secret both configured
- **WHEN** `--bmc-ca-bundle-file` and `--bmc-ca-secret-name` are both set and each contributes valid PEM data
- **THEN** a BMC whose certificate chains to either source's CA is accepted

#### Scenario: One source removed at runtime
- **WHEN** one source is removed (e.g. Secret deleted) while another source remains active
- **THEN** BMCs whose certificates chain to the remaining source continue to connect successfully

### Requirement: System CA fallback
When no source has contributed PEM data to the trust pool, the operator SHALL use the platform
root CA store for BMC TLS verification.

#### Scenario: No sources configured
- **WHEN** `--bmc-ca-bundle-file` is absent, `--bmc-ca-secret-name` is unset, and `--bmc-signer-name` is unset
- **THEN** BMC TLS connections are verified against the platform root CA store

#### Scenario: All sources become inactive at runtime
- **WHEN** all previously active sources are removed (secrets deleted, CTBs deleted) and no file source is loaded
- **THEN** the operator falls back to the platform root CA store for subsequent BMC connections

### Requirement: Insecure TLS override
When `--bmc-insecure-tls=true`, the operator SHALL skip TLS certificate verification for all
BMC connections regardless of pool contents or other source configuration.

#### Scenario: Insecure flag set
- **WHEN** `--bmc-insecure-tls=true` is configured
- **THEN** all outbound BMC TLS connections proceed without certificate verification, and all pool sources are ignored
