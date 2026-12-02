# Tasks

## 1. Flag and TLS config construction (`cmd/main.go`)

- [x] 1.1 Rename `--push-insecure-tls` to `--bmc-insecure-tls`; add
  `--bmc-ca-bundle-file` flag defaulting to `/etc/ssl/bmc-certs/ca-bundle.pem`;
  verify `go build ./...` succeeds

- [x] 1.2 Add CA bundle loading: stat the file, skip silently if absent, load with
  `x509.NewCertPool()` + `AppendCertsFromPEM`, fail fast if the file exists but
  cannot be parsed; verify operator starts without error when no bundle file exists

- [x] 1.3 Build `*tls.Config` from the loaded state: `{InsecureSkipVerify: true}` when
  `--bmc-insecure-tls=true`, `{RootCAs: pool}` when bundle loaded, `nil` for system
  roots otherwise; verify via unit test covering all three branches in `cmd/main_test.go`
  or equivalent

## 2. SSE client TLS refactoring (`internal/sse/`)

- [x] 2.1 Change `buildHTTPClient(insecure bool)` → `buildHTTPClient(cfg *tls.Config)`:
  set `Transport.TLSClientConfig = cfg`; remove the bool branch; verify unit tests
  for `buildHTTPClient` pass

- [x] 2.2 Update `ProbeEventService` signature: replace `insecureTLS bool` with
  `tlsCfg *tls.Config`; pass `tlsCfg` to `buildHTTPClient`; verify
  `go vet ./internal/sse/...` passes

- [x] 2.3 Update `ConnConfig`: replace `InsecureTLS bool` field with
  `TLSConfig *tls.Config`; update `c.stream()` call to `buildHTTPClient(c.cfg.TLSConfig)`;
  verify `go build ./internal/sse/...` passes

## 3. BMC reconciler: hostname selection + TLS (`internal/controller/bmc_reconciler.go`)

- [x] 3.1 Replace `BMCReconciler.InsecureTLS bool` with `TLSConfig *tls.Config`;
  update `SetupWithManager` call and construction in `cmd/main.go`; verify
  `go build ./...` passes

- [x] 3.2 In `probeEventServiceForBMC`: add hostname selection logic before calling
  `ProbeEventService` — when `TLSConfig` is not insecure and `bmc.Spec.Hostname == nil`,
  return an error with the prescribed message; when not insecure and hostname is set,
  use `*bmc.Spec.Hostname` as host; otherwise use `bmc.Status.IP.String()`; verify
  unit test covering all three branches (insecure+IP, strict+hostname, strict+missing
  hostname)

- [x] 3.3 Update `ConnConfig` construction to pass `TLSConfig: r.TLSConfig` and use
  the same host that `probeEventServiceForBMC` resolved; verify existing reconciler
  integration tests pass

## 4. Push reconciler TLS fix (`internal/push/reconciler.go`)

- [x] 4.1 Add `TLSConfig *tls.Config` to `push.Options`; thread it into
  `defaultClientFactory`; replace hardcoded `InsecureSkipVerify: true` with
  `TLSClientConfig: o.TLSConfig`; wire `TLSConfig` from `cmd/main.go` when
  constructing push options; verify `go build ./...` passes

- [x] 4.2 Add a unit test for `defaultClientFactory.NewClient()` asserting that
  the returned client's transport uses the provided `*tls.Config` (not a hardcoded
  insecure config)

## 5. Deployment config: CA bundle volume (`config/manager/manager.yaml`)

- [x] 5.1 Add an optional Secret volume (`metal-telemetry-operator-bmc-ca-bundle`,
  `optional: true`) and a matching volumeMount at `/etc/ssl/bmc-certs` (readOnly)
  to the manager container spec; run `make helm` and confirm the generated
  `dist/chart/templates/` contains the volume/mount while `dist/chart/values.yaml`
  is unchanged

## 6. Helm values update (`dist/chart/values.yaml`)

- [x] 6.1 Add `bmc:\n  insecureTLS: false` section; remove `insecureTLS` from the
  `push:` section; replace the `--push-insecure-tls` entry in `manager.args` with
  `--bmc-insecure-tls={{ .Values.bmc.insecureTLS }}`; run `make helm` and verify
  the chart renders correctly with `helm template`

## 7. Integration verification

- [x] 7.1 Run `make test` (or `go test ./...`) and confirm all tests pass with no
  regressions across the SSE, push, and controller packages

- [x] 7.2 Run `openspec validate bmc-tls` and confirm the change is valid

## Workflow follow-up

- Archive the change after peer review: `openspec archive bmc-tls`
