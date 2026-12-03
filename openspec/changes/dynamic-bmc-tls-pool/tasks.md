# Tasks

## 1. `internal/tls` package — DynamicPool

- [x] 1.1 Create `internal/tls/pool.go` with the `DynamicPool` struct: `map[string][]byte` keyed by source name, `atomic.Pointer[x509.CertPool]`, `atomic.Uint64` generation counter, subscriber slice. Implement `SetSource(name string, pem []byte)`, `RemoveSource(name string)`, `Generation() uint64`, `Subscribe(ch chan<- event.GenericEvent)`, `BuildTLSConfig(serverName string) *tls.Config`, and `DialTLSFunc(serverName string) func(ctx, network, addr) (net.Conn, error)`. Verify: unit tests in `internal/tls/pool_test.go` cover SetSource merges union, RemoveSource drops certs, insecure flag bypasses pool, empty pool returns nil config, and Subscribe channel fires on each change.

- [x] 1.2 Define the `TLSProvider` interface in `internal/tls/provider.go` (exported, consumed by `sse` and `push` packages): `DialTLSFunc(serverName string)`, `Generation() uint64`, `BuildTLSConfig(serverName string) *tls.Config`, `Insecure() bool`. Verify: `*DynamicPool` satisfies the interface (compile-time assertion).

## 2. SSE layer — TLSProvider and TLSGeneration

- [x] 2.1 Replace `ConnConfig.TLSConfig *tls.Config` with `ConnConfig.TLSProvider tls.TLSProvider` and add `ConnConfig.TLSGeneration uint64`. Update `buildHTTPClient` to build a transport with `DialTLSContext: cfg.TLSProvider.DialTLSFunc(serverName)`. Verify: existing SSE connection tests compile and pass.

- [x] 2.2 Update `configEqual` in `internal/sse/manager.go` to compare `TLSGeneration`. Verify: add a unit test that two `ConnConfig` values differing only in `TLSGeneration` are not equal, and two values with the same generation are equal.

## 3. Push layer — TLSProvider

- [x] 3.1 Replace `push.Options.TLSConfig *tls.Config` with `push.Options.TLSProvider tls.TLSProvider`. Update `defaultClientFactory` to use `provider.DialTLSFunc("")` on its transport (push uses IP-based endpoints; SNI is not required). Verify: existing push tests compile and pass; a nil `TLSProvider` falls back to no custom dialer (system CAs).

## 4. Secret source reconciler

- [x] 4.1 Create `internal/tls/secret_source.go`: a controller-runtime `Reconciler` that watches a named Secret (`--bmc-ca-secret-name`) in a configured namespace. On reconcile, read the `ca.crt` data key (fall back to `tls.crt`); call `pool.SetSource("secret/<name>", pem)` on creation/update and `pool.RemoveSource("secret/<name>")` on deletion (deletionTimestamp set or not-found). Verify: unit tests with fake client cover create, update, and delete paths.

## 5. ClusterTrustBundle source reconciler

- [x] 5.1 Create `internal/tls/ctb_source.go`: a controller-runtime `Reconciler` that watches `certificates.k8s.io/v1alpha1 ClusterTrustBundle` resources filtered by `spec.signerName == --bmc-signer-name`. On reconcile, call `pool.SetSource("ctb/<name>", []byte(spec.TrustBundle))` or `pool.RemoveSource` on deletion. If the CRD is not installed on the cluster (API discovery returns not-found), log a warning and return `ctrl.Result{RequeueAfter: 60s}` without crashing. Verify: unit tests with fake client cover create, update, delete, and missing-API paths.

## 6. BMC reconciler — wire pool generation and pool-change enqueue

- [x] 6.1 Replace `BMCReconciler.TLSConfig *tls.Config` with `BMCReconciler.TLSProvider tls.TLSProvider`. Update all sites that build a `ConnConfig` to set `TLSProvider: r.TLSProvider` and `TLSGeneration: r.TLSProvider.Generation()`. Verify: `go build ./...` succeeds; reconciler tests compile.

- [x] 6.2 In `BMCReconciler.SetupWithManager`, create a `chan event.GenericEvent`, call `r.TLSProvider.Subscribe(ch)`, and register a `source.Channel` watch that maps each event to all current BMC names (via `mgr.GetClient().List(&metalv1alpha1.BMCList{})`). Verify: a unit test that calls `pool.SetSource` causes the reconciler to enqueue all known BMC objects.

## 7. `cmd/main.go` — flags and wiring

- [x] 7.1 Add flags: `--bmc-ca-secret-name string`, `--bmc-ca-secret-namespace string` (defaults to `--bmc-config-namespace`), `--bmc-signer-name string`. Verify: `--help` output includes all three flags with descriptions.

- [x] 7.2 Replace `buildBMCTLSConfig` with `DynamicPool` construction: create pool with `insecure` flag; if file exists call `pool.SetSource("file", pem)` at startup. Register `SecretSource` reconciler with manager when `--bmc-ca-secret-name` is set. Register `CTBSource` reconciler with manager when `--bmc-signer-name` is set. Pass `pool` as `TLSProvider` to `BMCReconciler` and `push.Options`. Verify: `go build ./...` succeeds; `make run` starts without errors with no new flags set (backward compatibility).

## 8. RBAC and generated config

- [x] 8.1 Add kubebuilder RBAC markers in `internal/tls/ctb_source.go` for `get`, `list`, `watch` on `certificates.k8s.io/v1alpha1 ClusterTrustBundle`. Verify that `config/rbac/role.yaml` (or the generated equivalent) includes the `ClusterTrustBundle` rule after running `make manifests`.

- [x] 8.2 Confirm the Secret RBAC is scoped to the config namespace: the existing `ByObject` cache filter in `cmd/main.go` already restricts ConfigMap informers; extend it to cover the CA Secret namespace. Verify: the manager's cache does not list Secrets cluster-wide.

## 9. README documentation

- [x] 9.1 Add a `## BMC TLS Configuration` section to `README.md` (after the existing `## BMC Configuration` section). Document all TLS flags (`--bmc-insecure-tls`, `--bmc-ca-bundle-file`, `--bmc-ca-secret-name`, `--bmc-ca-secret-namespace`, `--bmc-signer-name`) with a flag reference table and four use-case examples: (1) insecure/test mode, (2) static file bundle, (3) live-reload via Secret (vault-agent, ESO, cert-manager), (4) ClusterTrustBundle for k8s-native signer trust. Verify: section renders correctly in Markdown and all flag names match the actual `--help` output.

## 10. Integration verification

- [ ] 10.1 Deploy MTO with no new flags against a BMC using `--bmc-insecure-tls=true`. Verify SSE connects and existing behavior is unchanged (backward-compatibility check).

- [ ] 10.2 Create a Secret with a `ca.crt` PEM value in the config namespace and set `--bmc-ca-secret-name`. Verify SSE connects to a BMC with a CA-signed cert without `--bmc-insecure-tls`. Update the Secret and verify the pool reloads and connections re-establish without a pod restart.

- [ ] 10.3 If a cluster with `ClusterTrustBundle` support is available: create a `ClusterTrustBundle` with a matching `spec.signerName`, set `--bmc-signer-name`, and verify the same live-reload reconnect behavior as 10.2.

## Workflow follow-up

- Archive the change after peer review is complete and all integration checks pass.
