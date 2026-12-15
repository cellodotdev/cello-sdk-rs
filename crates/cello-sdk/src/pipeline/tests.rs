//! Rule tests of `Pipeline::validate` and the behaviour of the generator.

use std::collections::BTreeMap;
use std::time::Duration;

use super::core_v1::{
    EnvFromSource, EnvSource, EnvVar, EnvVarSource, KeySelector, ObjectFieldSelector,
    ResourceFieldSelector,
};
use super::{
    Backoff, ConcurrencyPolicy, Error, FailurePolicy, FanOut, HistoryLimit, Pipeline, RateLimit,
    RateLimitPause, Replicas, Retry, Stage, Worker, WorkerMode, to_yaml, write_dir,
};

fn secs(n: u64) -> Duration {
    Duration::from_secs(n)
}

/// A pipeline that is valid.
fn valid() -> Pipeline {
    Pipeline::new("orders")
        .namespace("shop")
        .stage(Stage::new("extract", "example/extract:1"))
        .stage(Stage::new("load", "example/load:1").fan_out(FanOut::PerItem))
}

/// The paths and messages of the violations of `p`.
fn violations(p: &Pipeline) -> Vec<(String, String)> {
    match p.validate() {
        Ok(()) => Vec::new(),
        Err(e) => e.0.into_iter().map(|v| (v.path, v.message)).collect(),
    }
}

/// Asserts that `p` breaks exactly the rule at `path` with a message containing `text`.
#[track_caller]
fn assert_violation(p: &Pipeline, path: &str, text: &str) {
    let found = violations(p);
    assert!(
        found.iter().any(|(p, m)| p == path && m.contains(text)),
        "want {path}: …{text}… in {found:#?}"
    );
}

fn with_worker(worker: Worker) -> Pipeline {
    Pipeline::new("p").stage(Stage::new("s", "img").worker(worker))
}

#[test]
fn a_valid_pipeline_has_no_violations() {
    assert_eq!(violations(&valid()), []);
}

#[test]
fn metadata_rules() {
    let mut p = valid();
    p.name = String::new();
    assert_violation(&p, "metadata.name", "is required");
    p.name = "Not_Valid".to_owned();
    assert_violation(&p, "metadata.name", "not a DNS-1123 subdomain");
    let mut p = valid();
    p.namespace = Some("a.b".to_owned());
    assert_violation(&p, "metadata.namespace", "not a DNS-1123 label");
    let p = valid().label("bad key!", "v").label("ok", "-bad");
    assert_violation(&p, "metadata.labels[bad key!]", "qualified name");
    assert_violation(&p, "metadata.labels[ok]", "not a label value");
    let p = valid()
        .annotation("example.com/ok", "anything at all")
        .annotation("a b", "x");
    assert_violation(&p, "metadata.annotations[a b]", "qualified name");
    assert_eq!(violations(&valid().annotation("example.com/ok", "x y")), []);
}

#[test]
fn a_bad_cron_expression_names_spec_schedule() {
    let p = valid().schedule("61 * * * *");
    assert_violation(
        &p,
        "spec.schedule",
        "cron: minute field: \"61\" is outside 0 to 59",
    );
    assert_violation(&valid().schedule("@daily"), "spec.schedule", "descriptor");
    assert_eq!(violations(&valid().schedule("0 3 * * *")), []);
}

#[test]
fn stage_rules() {
    let none = Pipeline::new("p");
    assert_violation(&none, "spec.stages", "needs 1 to 64 stages, has 0");

    let mut p = Pipeline::new("p");
    for i in 0..65 {
        p = p.stage(Stage::new(format!("s{i}"), "img"));
    }
    assert_violation(&p, "spec.stages", "has 65");

    let p = Pipeline::new("p")
        .stage(Stage::new("a", "img"))
        .stage(Stage::new("a", "img"));
    assert_violation(&p, "spec.stages[1].name", "duplicates stage \"a\"");

    let p = Pipeline::new("p").stage(Stage::new("Bad_Name", ""));
    assert_violation(&p, "spec.stages[0].name", "must match");
    assert_violation(&p, "spec.stages[0].image", "is required");

    let p = Pipeline::new("p").stage(Stage::new("a", "img").fan_out(FanOut::PerItem));
    assert_violation(
        &p,
        "spec.stages[0].fanOut",
        "the first stage cannot fan out",
    );
}

#[test]
fn fan_out_batch_and_failure_policy_rules() {
    let base = || Pipeline::new("p").stage(Stage::new("a", "img"));
    let with = |s: Stage| base().stage(s);

    let p = with(Stage::new("b", "img").batch_size(5));
    assert_violation(
        &p,
        "spec.stages[1].batchSize",
        "only allowed with fanOut PerItem",
    );
    let p = with(
        Stage::new("b", "img")
            .fan_out(FanOut::PerItem)
            .batch_size(0),
    );
    assert_violation(&p, "spec.stages[1].batchSize", "must be 1 to 10000");
    let p = with(
        Stage::new("b", "img")
            .fan_out(FanOut::PerItem)
            .batch_size(10_001),
    );
    assert_violation(&p, "spec.stages[1].batchSize", "must be 1 to 10000");

    let p = with(Stage::new("b", "img").failure_policy(FailurePolicy::Continue));
    assert_violation(
        &p,
        "spec.stages[1].failurePolicy",
        "Continue is only allowed on a stage with fanOut",
    );
    let p = with(Stage::new("b", "img").max_failed_percent(10));
    assert_violation(
        &p,
        "spec.stages[1].maxFailedPercent",
        "only allowed with failurePolicy Continue",
    );
    let p = with(
        Stage::new("b", "img")
            .fan_out(FanOut::PerItem)
            .failure_policy(FailurePolicy::Continue)
            .max_failed_percent(101),
    );
    assert_violation(&p, "spec.stages[1].maxFailedPercent", "must be 0 to 100");
    let ok = with(
        Stage::new("b", "img")
            .fan_out(FanOut::PerItem)
            .batch_size(2)
            .failure_policy(FailurePolicy::Continue)
            .max_failed_percent(100),
    );
    assert_eq!(violations(&ok), []);

    assert_violation(
        &with(Stage::new("b", "img").max_parallel(0)),
        "spec.stages[1].maxParallel",
        "1 or more",
    );
}

#[test]
fn retry_and_backoff_rules() {
    let stage = |r: Retry| Pipeline::new("p").stage(Stage::new("a", "img").retry(r));
    assert_violation(
        &stage(Retry {
            max_attempts: 0,
            backoff: None,
        }),
        "spec.stages[0].retry.maxAttempts",
        "must be 1 to 100",
    );
    assert_violation(
        &stage(Retry {
            max_attempts: 101,
            backoff: None,
        }),
        "spec.stages[0].retry.maxAttempts",
        "must be 1 to 100",
    );
    let backoff = |b: Backoff| {
        stage(Retry {
            max_attempts: 3,
            backoff: Some(b),
        })
    };
    assert_violation(
        &backoff(Backoff {
            kind: super::BackoffType::Fixed,
            initial: Duration::ZERO,
            max: None,
        }),
        "spec.stages[0].retry.backoff.initial",
        "is required",
    );
    assert_violation(
        &backoff(Backoff {
            kind: super::BackoffType::Fixed,
            initial: secs(1),
            max: Some(secs(5)),
        }),
        "spec.stages[0].retry.backoff.max",
        "only allowed with type Exponential",
    );
    assert_violation(
        &backoff(Backoff::exponential(secs(10), secs(5))),
        "spec.stages[0].retry.backoff.max",
        "must be at least initial",
    );
    assert_violation(
        &backoff(Backoff::fixed(Duration::from_millis(500))),
        "spec.stages[0].retry.backoff.initial",
        "must be at least 1s, is 500ms",
    );
    assert_eq!(
        violations(&backoff(Backoff::exponential(secs(1), secs(30)))),
        []
    );
}

#[test]
fn rate_limit_rules() {
    let stage = |r: RateLimit| Pipeline::new("p").stage(Stage::new("a", "img").rate_limit(r));
    assert_violation(
        &stage(RateLimit {
            max: Some(5),
            period: None,
            pause: None,
        }),
        "spec.stages[0].rateLimit",
        "max and period are set together",
    );
    assert_violation(
        &stage(RateLimit::default()),
        "spec.stages[0].rateLimit",
        "sets max and period, or pause",
    );
    assert_violation(
        &stage(RateLimit {
            max: Some(0),
            period: Some(secs(1)),
            pause: None,
        }),
        "spec.stages[0].rateLimit.max",
        "1 or more",
    );
    let pause = |initial, max| {
        stage(RateLimit {
            max: None,
            period: None,
            pause: Some(RateLimitPause { initial, max }),
        })
    };
    assert_violation(
        &pause(secs(60), secs(30)),
        "spec.stages[0].rateLimit.pause",
        "max must be at least initial",
    );
    assert_violation(
        &pause(Duration::ZERO, secs(30)),
        "spec.stages[0].rateLimit.pause.initial",
        "is required",
    );
    assert_eq!(violations(&pause(secs(30), secs(600))), []);
}

#[test]
fn duration_rules() {
    let p = valid().run_timeout(Duration::from_millis(999));
    assert_violation(&p, "spec.runTimeout", "must be at least 1s");
    let p = Pipeline::new("p").stage(Stage::new("a", "img").timeout(Duration::from_millis(1)));
    assert_violation(&p, "spec.stages[0].timeout", "must be at least 1s");
    // The longest rendering a Duration can have: 33 characters, one more than the CRD allows.
    let long = Duration::new(5_124_095_576_030_430 * 3600 + 59 * 60 + 59, 999_999_999);
    assert_violation(
        &valid().run_timeout(long),
        "spec.runTimeout",
        "characters; the limit is 32",
    );
}

#[test]
fn history_limit_needs_one_of_the_two() {
    let p = valid().history_limit(HistoryLimit::default());
    assert_violation(&p, "spec.historyLimit", "sets neither succeeded nor failed");
    let p = valid().history_limit(HistoryLimit {
        succeeded: Some(0),
        failed: None,
    });
    assert_eq!(violations(&p), []);
}

#[test]
fn replicas_min_above_max_names_the_replicas_field() {
    let p = valid().stage(Stage::new("third", "img").worker(Worker::deployment(5, 2)));
    assert_violation(
        &p,
        "spec.stages[2].worker.replicas",
        "min 5 is greater than max 2",
    );
    let p = with_worker(Worker::deployment(0, 0));
    assert_violation(&p, "spec.stages[0].worker.replicas.max", "1 or more");
}

#[test]
fn worker_mode_rules() {
    // Deployment is the default mode and needs replicas.
    assert_violation(
        &with_worker(Worker::default()),
        "spec.stages[0].worker.replicas",
        "is required with mode Deployment",
    );
    assert_violation(
        &with_worker(Worker {
            mode: Some(WorkerMode::Deployment),
            ..Worker::default()
        }),
        "spec.stages[0].worker.replicas",
        "is required",
    );
    // Job forbids replicas, needs capacity 1 and a maxParallel on the stage.
    let job = Pipeline::new("p").stage(Stage::new("s", "img").worker(Worker::job()));
    assert_violation(
        &job,
        "spec.stages[0].maxParallel",
        "is required with worker mode Job",
    );
    let job = Pipeline::new("p").stage(Stage::new("s", "img").max_parallel(2).worker(Worker {
        replicas: Some(Replicas { min: 0, max: 1 }),
        ..Worker::job()
    }));
    assert_violation(
        &job,
        "spec.stages[0].worker.replicas",
        "not allowed with mode Job",
    );
    let job = Pipeline::new("p").stage(
        Stage::new("s", "img")
            .max_parallel(2)
            .worker(Worker::job().capacity(2)),
    );
    assert_violation(
        &job,
        "spec.stages[0].worker.capacity",
        "must be 1 with mode Job",
    );
    let ok = Pipeline::new("p").stage(
        Stage::new("s", "img")
            .max_parallel(2)
            .worker(Worker::job().capacity(1)),
    );
    assert_eq!(violations(&ok), []);
}

#[test]
fn worker_field_rules() {
    assert_violation(
        &with_worker(Worker::deployment(1, 2).capacity(0)),
        "spec.stages[0].worker.capacity",
        "1 to 1024",
    );
    assert_violation(
        &with_worker(Worker::deployment(1, 2).capacity(1025)),
        "spec.stages[0].worker.capacity",
        "1 to 1024",
    );
    assert_violation(
        &with_worker(Worker::deployment(1, 2).image_pull_secrets(vec!["Bad_Secret".to_owned()])),
        "spec.stages[0].worker.imagePullSecrets[0].name",
        "DNS-1123 subdomain",
    );
    assert_violation(
        &with_worker(Worker::deployment(1, 2).termination_grace_period_seconds(-1)),
        "spec.stages[0].worker.terminationGracePeriodSeconds",
        "0 or more",
    );
    assert_violation(
        &with_worker(Worker::deployment(1, 2).service_account_name("Bad_SA")),
        "spec.stages[0].worker.serviceAccountName",
        "DNS-1123 subdomain",
    );
    let mut w = Worker::deployment(1, 2);
    w.pod_labels = BTreeMap::from([("ok".to_owned(), "has space".to_owned())]);
    assert_violation(
        &with_worker(w),
        "spec.stages[0].worker.podLabels[ok]",
        "not a label value",
    );
}

#[test]
fn env_rules() {
    let env = |e: Vec<EnvVar>| with_worker(Worker::deployment(1, 2).env(e));
    assert_violation(
        &env(vec![EnvVar::new("CELLO_TOKEN", "x")]),
        "spec.stages[0].worker.env[0].name",
        "starts with CELLO_",
    );
    assert_violation(
        &env(vec![EnvVar::new("A=B", "x")]),
        "spec.stages[0].worker.env[0].name",
        "printable ASCII without '='",
    );
    assert_violation(
        &env(vec![EnvVar::new("", "x")]),
        "spec.stages[0].worker.env[0].name",
        "is required",
    );

    let from = |v: EnvVarSource| EnvVar {
        name: "A".to_owned(),
        value: None,
        value_from: Some(v),
    };
    assert_violation(
        &env(vec![from(EnvVarSource::default())]),
        "spec.stages[0].worker.env[0].valueFrom",
        "sets none of",
    );
    let mut both = EnvVar::from_secret("A", "s", "k");
    both.value = Some("literal".to_owned());
    assert_violation(
        &env(vec![both]),
        "spec.stages[0].worker.env[0].valueFrom",
        "not allowed when value is set",
    );
    let two = EnvVarSource {
        secret_key_ref: Some(KeySelector {
            name: "s".into(),
            key: "k".into(),
            optional: None,
        }),
        field_ref: Some(ObjectFieldSelector {
            api_version: None,
            field_path: "metadata.name".into(),
        }),
        ..EnvVarSource::default()
    };
    assert_violation(
        &env(vec![from(two)]),
        "spec.stages[0].worker.env[0].valueFrom",
        "more than one",
    );

    let key = |name: &str, key: &str| {
        from(EnvVarSource {
            secret_key_ref: Some(KeySelector {
                name: name.into(),
                key: key.into(),
                optional: None,
            }),
            ..EnvVarSource::default()
        })
    };
    assert_violation(
        &env(vec![key("Bad", "k")]),
        "spec.stages[0].worker.env[0].valueFrom.secretKeyRef.name",
        "DNS-1123",
    );
    assert_violation(
        &env(vec![key("s", "..k")]),
        "spec.stages[0].worker.env[0].valueFrom.secretKeyRef.key",
        "not a Secret or ConfigMap key",
    );
    assert_violation(
        &env(vec![key("s", "")]),
        "spec.stages[0].worker.env[0].valueFrom.secretKeyRef.key",
        "is required",
    );

    let field = |path: &str| {
        from(EnvVarSource {
            field_ref: Some(ObjectFieldSelector {
                api_version: None,
                field_path: path.into(),
            }),
            ..EnvVarSource::default()
        })
    };
    assert_violation(
        &env(vec![field("spec.hostname")]),
        "spec.stages[0].worker.env[0].valueFrom.fieldRef.fieldPath",
        "not a supported pod field",
    );
    for ok in [
        "metadata.name",
        "status.podIPs",
        "metadata.labels['app.kubernetes.io/name']",
        "metadata.annotations['Example.com/Note']",
    ] {
        assert_eq!(violations(&env(vec![field(ok)])), [], "{ok}");
    }
    assert_violation(
        &env(vec![field("metadata.labels['bad key']")]),
        "spec.stages[0].worker.env[0].valueFrom.fieldRef.fieldPath",
        "not a supported pod field",
    );

    let resource = |r: &str, d: Option<&str>| {
        from(EnvVarSource {
            resource_field_ref: Some(ResourceFieldSelector {
                container_name: None,
                divisor: d.map(str::to_owned),
                resource: r.into(),
            }),
            ..EnvVarSource::default()
        })
    };
    assert_violation(
        &env(vec![resource("limits.gpu", None)]),
        "spec.stages[0].worker.env[0].valueFrom.resourceFieldRef.resource",
        "is not one of",
    );
    assert_violation(
        &env(vec![resource("limits.cpu", Some("1Mi"))]),
        "spec.stages[0].worker.env[0].valueFrom.resourceFieldRef.divisor",
        "use 1m or 1",
    );
    assert_violation(
        &env(vec![resource("limits.memory", Some("1m"))]),
        "spec.stages[0].worker.env[0].valueFrom.resourceFieldRef.divisor",
        "use 1, 1k",
    );
    assert_eq!(
        violations(&env(vec![
            resource("limits.memory", Some("1Mi")),
            resource("requests.cpu", Some("1m")),
            resource("limits.hugepages-2Mi", None)
        ])),
        []
    );
}

#[test]
fn env_from_rules() {
    let env_from = |e: Vec<EnvFromSource>| with_worker(Worker::deployment(1, 2).env_from(e));
    assert_violation(
        &env_from(vec![EnvFromSource::default()]),
        "spec.stages[0].worker.envFrom[0]",
        "sets neither",
    );
    let both = EnvFromSource {
        config_map_ref: Some(EnvSource {
            name: "c".into(),
            optional: None,
        }),
        ..EnvFromSource::secret("s")
    };
    assert_violation(
        &env_from(vec![both]),
        "spec.stages[0].worker.envFrom[0]",
        "sets both",
    );
    let bad = EnvFromSource {
        prefix: Some("CELLO_".into()),
        ..EnvFromSource::secret("Bad_Name")
    };
    let found = violations(&env_from(vec![bad]));
    assert!(
        found
            .iter()
            .any(|(p, _)| p == "spec.stages[0].worker.envFrom[0].prefix"),
        "{found:?}"
    );
    assert!(
        found
            .iter()
            .any(|(p, _)| p == "spec.stages[0].worker.envFrom[0].secretRef.name"),
        "{found:?}"
    );
}

#[test]
fn every_violation_is_reported_at_once_and_displays_one_line_each() {
    let p = Pipeline::new("Bad_Name")
        .schedule("nope")
        .stage(Stage::new("a", "").fan_out(FanOut::PerItem));
    let err = p.validate().unwrap_err();
    assert!(err.0.len() >= 4, "{err}");
    let text = err.to_string();
    assert_eq!(text.lines().count(), err.0.len());
    assert!(
        text.lines()
            .all(|l| l.starts_with("pipeline: validate: Bad_Name: ")),
        "{text}"
    );
    assert!(
        text.contains("pipeline: validate: Bad_Name: spec.stages[0].image: is required"),
        "{text}"
    );
}

#[test]
fn per_available_worker_is_accepted_with_a_warning() {
    let p = valid().stage(Stage::new("legacy", "img").fan_out(FanOut::PerAvailableWorker));
    assert_eq!(violations(&p), []);
    let warnings = p.warnings();
    assert_eq!(warnings.len(), 1);
    assert_eq!(warnings[0].path, "spec.stages[2].fanOut");
    assert!(warnings[0].message.contains("deprecated"));
    assert!(valid().warnings().is_empty());
}

#[test]
fn to_yaml_writes_the_header_and_one_prefixed_document_per_pipeline() {
    let a = valid();
    let mut b = valid();
    b.name = "billing".to_owned();
    let yaml = to_yaml(&[a, b]).unwrap();
    assert!(yaml.starts_with("# Generated by cello-sdk-rs. DO NOT EDIT.\n---\napiVersion: cello.dev/v1alpha1\nkind: Pipeline\n"), "{yaml}");
    // One separator after the header and one between the documents.
    assert_eq!(yaml.matches("\n---\n").count(), 2, "{yaml}");
    assert_eq!(yaml.matches("kind: Pipeline").count(), 2);
}

#[test]
fn to_yaml_validates_everything_first() {
    let mut bad = valid();
    bad.name = "bad_name".to_owned();
    let err = to_yaml(&[valid(), bad]).unwrap_err();
    assert!(matches!(err, Error::Validation(_)));
    assert!(
        err.to_string()
            .contains("pipeline: validate: bad_name: metadata.name"),
        "{err}"
    );
}

#[test]
fn optional_fields_are_left_out_and_durations_use_the_go_format() {
    let p = Pipeline::new("p")
        .schedule("0 3 * * *")
        .concurrency_policy(ConcurrencyPolicy::Allow)
        .run_timeout(secs(5400))
        .stage(Stage::new("a", "img").timeout(Duration::from_millis(90_500)));
    let yaml = to_yaml(&[p]).unwrap();
    for line in [
        "concurrencyPolicy: Allow",
        "runTimeout: 1h30m0s",
        "timeout: 1m30.5s",
    ] {
        assert!(yaml.contains(line), "{line} in {yaml}");
    }
    for absent in [
        "suspend",
        "labels",
        "annotations",
        "historyLimit",
        "namespace",
        "command",
        "worker",
        "retry",
    ] {
        assert!(!yaml.contains(absent), "{absent} in {yaml}");
    }
    let yaml = to_yaml(&[Pipeline {
        suspend: true,
        ..valid()
    }])
    .unwrap();
    assert!(yaml.contains("suspend: true"));
}

#[test]
fn write_dir_names_files_by_namespace_and_name() {
    let dir = tempfile::tempdir().unwrap();
    let mut bare = valid();
    bare.namespace = None;
    bare.name = "bare".to_owned();
    write_dir(dir.path().join("out"), &[valid(), bare]).unwrap();
    let mut names: Vec<_> = std::fs::read_dir(dir.path().join("out"))
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    assert_eq!(names, ["bare.yaml", "shop.orders.yaml"]);
    let text = std::fs::read_to_string(dir.path().join("out/shop.orders.yaml")).unwrap();
    assert!(
        text.starts_with(
            "# Generated by cello-sdk-rs. DO NOT EDIT.\napiVersion: cello.dev/v1alpha1\n"
        ),
        "{text}"
    );
    assert!(!text.contains("---"));
}

#[test]
fn write_dir_writes_no_file_when_a_pipeline_is_invalid() {
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let bad = valid().stage(Stage::new("worker-stage", "img").worker(Worker::deployment(5, 2)));
    let err = write_dir(&out, &[valid(), bad]).unwrap_err();
    assert!(
        err.to_string().contains("spec.stages[2].worker.replicas"),
        "{err}"
    );
    assert!(!out.exists(), "the directory was created");
}

#[test]
fn write_dir_refuses_pipelines_that_share_a_file_and_writes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let err = write_dir(&out, &[valid(), valid()]).unwrap_err();
    assert!(
        matches!(&err, Error::DuplicateFile(name) if name == "shop.orders.yaml"),
        "{err}"
    );
    assert!(!out.exists());
}

#[test]
fn the_unset_namespace_is_left_to_the_applier() {
    let mut p = valid();
    p.namespace = None;
    assert!(!to_yaml(&[p]).unwrap().contains("namespace"));
}
