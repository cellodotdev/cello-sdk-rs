//! Pins the manifests the example generates. Rewrite the snapshot with `UPDATE_SNAPSHOTS=1`.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use cello_sdk::pipeline::to_yaml;
use example_pipelines::{Images, pipelines};

const SNAPSHOT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/testdata/pipelines.yaml");

#[test]
fn the_generated_manifests_match_the_snapshot() {
    let images = Images {
        worker: "ghcr.io/cellodotdev/cello-sdk-rs-example-worker:0.1.0".to_owned(),
        single_task: "ghcr.io/cellodotdev/cello-sdk-rs-example-single-task:0.1.0".to_owned(),
    };
    let yaml = to_yaml(&pipelines(&images, "examples")).unwrap();
    if std::env::var_os("UPDATE_SNAPSHOTS").is_some() {
        std::fs::write(SNAPSHOT, &yaml).unwrap();
    }
    let want = std::fs::read_to_string(SNAPSHOT).expect("run with UPDATE_SNAPSHOTS=1 to create it");
    assert_eq!(
        yaml, want,
        "run with UPDATE_SNAPSHOTS=1 to update the snapshot"
    );
}
