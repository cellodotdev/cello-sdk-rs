//! Writes the manifests that `scripts/crd-test.sh` checks against the pinned Pipeline CRD with a
//! real API server: the example pipelines and a pipeline that sets every field of cello 0.2.0.
//! The command line is that of `cello_sdk::pipeline::main`.

use std::collections::BTreeMap;
use std::process::ExitCode;
use std::time::Duration;

use cello_sdk::pipeline::core_v1::{
    AppArmorProfile, Capabilities, EnvFromSource, EnvSource, EnvVar, EnvVarSource, FileKeySelector,
    KeySelector, ObjectFieldSelector, PodSecurityContext, ResourceClaim, ResourceFieldSelector,
    ResourceRequirements, SeLinuxOptions, SeccompProfile, SecurityContext, Sysctl, Toleration,
    WindowsSecurityContextOptions,
};
use cello_sdk::pipeline::{
    Backoff, ConcurrencyPolicy, FailurePolicy, FanOut, HistoryLimit, Pipeline, RateLimit,
    RateLimitPause, Retry, Stage, Worker, WorkerMode,
};
use example_pipelines::{Images, pipelines};

const NAMESPACE: &str = "examples";

fn main() -> ExitCode {
    let images = Images {
        worker: "example.invalid/cello-sdk-rs/worker:crd".to_owned(),
        single_task: "example.invalid/cello-sdk-rs/single-task:crd".to_owned(),
    };
    let mut all = pipelines(&images, NAMESPACE);
    all.push(every_field());
    cello_sdk::pipeline::main(&all)
}

fn map<const N: usize>(pairs: [(&str, &str); N]) -> BTreeMap<String, String> {
    pairs
        .into_iter()
        .map(|(k, v)| (k.to_owned(), v.to_owned()))
        .collect()
}

fn secs(n: u64) -> Duration {
    Duration::from_secs(n)
}

/// A pipeline that sets every field of the v0.2.0 spec, including every field of a stage's
/// `worker` block.
fn every_field() -> Pipeline {
    let mut p = Pipeline::new("every-field")
        .namespace(NAMESPACE)
        .label("app.kubernetes.io/name", "every-field")
        .annotation("example.com/owner", "platform")
        .schedule("*/15 9-17 * * MON-FRI")
        .suspend(true)
        .history_limit(HistoryLimit {
            succeeded: Some(5),
            failed: Some(10),
        })
        .concurrency_policy(ConcurrencyPolicy::Allow)
        .run_timeout(secs(3600 + 30 * 60));
    p = p.stage(
        Stage::new("ingest", "example.invalid/ingest:1")
            .command(["/worker", "ingest"])
            .max_parallel(2)
            .retry(Retry {
                max_attempts: 5,
                backoff: Some(Backoff::exponential(secs(1), secs(3600))),
            })
            .rate_limit(RateLimit {
                max: Some(10),
                period: Some(secs(60)),
                pause: Some(RateLimitPause {
                    initial: secs(30),
                    max: secs(600),
                }),
            })
            .timeout(secs(120))
            .worker(full_worker()),
    );
    p = p.stage(
        Stage::new("transform", "example.invalid/transform:1")
            .fan_out(FanOut::PerItem)
            .batch_size(10)
            .max_parallel(4)
            .failure_policy(FailurePolicy::Continue)
            .max_failed_percent(20)
            .retry(Retry {
                max_attempts: 2,
                backoff: Some(Backoff::fixed(secs(5))),
            })
            .worker(
                Worker::job()
                    .capacity(1)
                    .termination_grace_period_seconds(60),
            ),
    );
    p.stage(Stage::new("legacy", "example.invalid/legacy:1").fan_out(FanOut::PerAvailableWorker))
}

/// A worker block with every field set.
fn full_worker() -> Worker {
    Worker {
        mode: Some(WorkerMode::Deployment),
        node_selector: map([("kubernetes.io/os", "linux")]),
        pod_labels: map([("team", "data")]),
        pod_annotations: map([("example.com/note", "hello")]),
        ..Worker::deployment(0, 5)
            .capacity(4)
            .env(vec![
                EnvVar::new("LOG_LEVEL", "info"),
                EnvVar::new("GREETING", "hello $(LOG_LEVEL)"),
                EnvVar::from_secret("API_TOKEN", "api-credentials", "token"),
                EnvVar {
                    name: "REGION".to_owned(),
                    value: None,
                    value_from: Some(EnvVarSource {
                        config_map_key_ref: Some(KeySelector {
                            name: "settings".to_owned(),
                            key: "region".to_owned(),
                            optional: Some(true),
                        }),
                        ..EnvVarSource::default()
                    }),
                },
                EnvVar {
                    name: "POD_NAME".to_owned(),
                    value: None,
                    value_from: Some(EnvVarSource {
                        field_ref: Some(ObjectFieldSelector {
                            api_version: Some("v1".to_owned()),
                            field_path: "metadata.name".to_owned(),
                        }),
                        ..EnvVarSource::default()
                    }),
                },
                EnvVar {
                    name: "MEMORY_LIMIT_MI".to_owned(),
                    value: None,
                    value_from: Some(EnvVarSource {
                        resource_field_ref: Some(ResourceFieldSelector {
                            container_name: Some("worker".to_owned()),
                            divisor: Some("1Mi".to_owned()),
                            resource: "limits.memory".to_owned(),
                        }),
                        ..EnvVarSource::default()
                    }),
                },
                EnvVar {
                    name: "CLIENT_CERT".to_owned(),
                    value: None,
                    value_from: Some(EnvVarSource {
                        file_key_ref: Some(FileKeySelector {
                            key: "CERT".to_owned(),
                            optional: Some(false),
                            path: "certs.env".to_owned(),
                            volume_name: "certs".to_owned(),
                        }),
                        ..EnvVarSource::default()
                    }),
                },
            ])
            .env_from(vec![
                EnvFromSource {
                    prefix: Some("APP_".to_owned()),
                    ..EnvFromSource::secret("app-settings")
                },
                EnvFromSource {
                    config_map_ref: Some(EnvSource {
                        name: "app-config".to_owned(),
                        optional: Some(true),
                    }),
                    ..EnvFromSource::default()
                },
            ])
            .resources(ResourceRequirements {
                claims: vec![ResourceClaim {
                    name: "gpu".to_owned(),
                    request: Some("gpu-0".to_owned()),
                }],
                limits: map([("cpu", "1"), ("memory", "512Mi")]),
                requests: map([("cpu", "250m"), ("memory", "256Mi")]),
            })
            .service_account_name("data-worker")
            .image_pull_secrets(vec!["registry-credentials".to_owned()])
            .tolerations(vec![Toleration {
                effect: Some("NoSchedule".to_owned()),
                key: Some("dedicated".to_owned()),
                operator: Some("Equal".to_owned()),
                toleration_seconds: Some(300),
                value: Some("data".to_owned()),
            }])
            .termination_grace_period_seconds(45)
            .pod_security_context(PodSecurityContext {
                app_armor_profile: Some(AppArmorProfile {
                    localhost_profile: None,
                    kind: "RuntimeDefault".to_owned(),
                }),
                fs_group: Some(65532),
                fs_group_change_policy: Some("OnRootMismatch".to_owned()),
                run_as_group: Some(65532),
                run_as_non_root: Some(true),
                run_as_user: Some(65532),
                se_linux_change_policy: Some("Recursive".to_owned()),
                se_linux_options: Some(SeLinuxOptions {
                    level: Some("s0:c123,c456".to_owned()),
                    role: Some("object_r".to_owned()),
                    kind: Some("container_t".to_owned()),
                    user: Some("system_u".to_owned()),
                }),
                seccomp_profile: Some(SeccompProfile {
                    localhost_profile: None,
                    kind: "RuntimeDefault".to_owned(),
                }),
                supplemental_groups: vec![1000, 2000],
                supplemental_groups_policy: Some("Merge".to_owned()),
                sysctls: vec![Sysctl {
                    name: "net.ipv4.ip_local_port_range".to_owned(),
                    value: "32768 60999".to_owned(),
                }],
                windows_options: Some(WindowsSecurityContextOptions {
                    gmsa_credential_spec: None,
                    gmsa_credential_spec_name: Some("gmsa".to_owned()),
                    host_process: Some(false),
                    run_as_user_name: Some("ContainerUser".to_owned()),
                }),
            })
            .security_context(SecurityContext {
                allow_privilege_escalation: Some(false),
                app_armor_profile: Some(AppArmorProfile {
                    localhost_profile: Some("profile".to_owned()),
                    kind: "Localhost".to_owned(),
                }),
                capabilities: Some(Capabilities {
                    add: vec!["NET_BIND_SERVICE".to_owned()],
                    drop: vec!["ALL".to_owned()],
                }),
                privileged: Some(false),
                proc_mount: Some("Default".to_owned()),
                read_only_root_filesystem: Some(true),
                run_as_group: Some(65532),
                run_as_non_root: Some(true),
                run_as_user: Some(65532),
                se_linux_options: None,
                seccomp_profile: Some(SeccompProfile {
                    localhost_profile: Some("profiles/worker.json".to_owned()),
                    kind: "Localhost".to_owned(),
                }),
                windows_options: None,
            })
    }
}
