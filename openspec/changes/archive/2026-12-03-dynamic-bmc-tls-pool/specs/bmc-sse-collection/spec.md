# Spec Delta

## ADDED Requirements

### Requirement: Trust anchor refresh reconnect
When the CA trust pool changes (a source is added, updated, or removed), the operator SHALL
re-establish all active SSE connections for all BMCs so that subsequent TLS dials use the
updated trust anchors.

#### Scenario: New CA added to pool while SSE streams are active
- **WHEN** the trust pool gains a new CA certificate (e.g. a Secret is created or ClusterTrustBundle updated) while one or more BMC SSE streams are active
- **THEN** all active SSE streams are stopped and restarted; connections that previously failed TLS verification may now succeed

#### Scenario: CA removed from pool while SSE streams are active
- **WHEN** the trust pool loses a CA certificate (e.g. a Secret is deleted) while SSE streams are active
- **THEN** all active SSE streams are stopped and restarted; connections that relied solely on that CA will fail TLS verification after reconnect
