# 0003. Pipeline manifests declared in Rust

- Status: Accepted
- Date: 2026-12-10

## Context

Pipelines are `cello.dev/v1alpha1` `Pipeline` resources. A stage with a `worker` block makes the orchestrator run the stage image as a Deployment or as one Job per task, which is how a Rust worker image is hosted. cello-sdk-go (ADR 0005) mirrors only part of the `worker` block; Rust services need all of the v0.2.0 CRD, including `resources`, `tolerations`, `podSecurityContext` and `securityContext`, whose types come from Kubernetes `core/v1`.

## Decision

- The module `cello_sdk::pipeline` is behind the cargo feature `pipeline`. Its types mirror the CRD of the release in `cello.version` field for field; unset optional fields are left out of the manifest.
- **The `core/v1` types are written by hand** (`pipeline::core_v1`): `EnvVar`, `EnvVarSource`, `EnvFromSource`, `ResourceRequirements`, `Toleration`, `PodSecurityContext`, `SecurityContext` and their nested types, with exactly the properties of the pinned CRD schema (so also `fileKeyRef` and `claims`) and quantities as `String`. The alternative, `k8s-openapi`, is not usable in a library: its crate selects the Kubernetes version through a `v1_*` cargo feature, exactly one must be enabled or it fails to compile, and a library "must not enable" one. Using it would force every user of the SDK to add `k8s-openapi` to their own manifest with a version feature that matches. Hand-written types cost a schema port per CRD release, which `scripts/pin-cello.sh` and the strict dry-run in `scripts/crd-test.sh` check: a field the CRD does not know, or one that is missing here, fails that test.
- **YAML** is written with `serde_yaml_ng` (a maintained fork of `serde_yaml`), an optional dependency enabled only by the feature `pipeline`; `scripts/deps-allowlist.txt` lists it as `serde_yaml_ng:pipeline`. Context7 has no entry for it; its API (`to_string`) is `serde_yaml`'s.
- Durations are `std::time::Duration` and are written in Go's `time.Duration.String()` format (`1m30s`, `1h0m0s`), at least one second, as the CRD requires.
- `Pipeline::validate()` collects every violation with its manifest field path. It ports the rules of cello-sdk-go's `pipeline/validate.go` and `cron.go` and adds the CRD's CEL rules for the fields Go lacks. `fanOut: PerAvailableWorker` is accepted with a deprecation warning (`Pipeline::warnings`).
- The generator (`to_yaml`, `write_dir`, `main`) validates every pipeline before it writes anything.

## Consequences

- Users who do not declare pipelines do not compile `serde_yaml_ng`.
- Updating the pinned cello release can need new fields in `core_v1`; the CRD test names them.
- The hand-written types are not interchangeable with `k8s-openapi`'s; a user who wants those converts by serializing.
