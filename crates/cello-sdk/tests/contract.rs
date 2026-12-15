//! The client's operation table against the OpenAPI documents of the pinned cello release
//! (`test/contract/testdata`, written by `scripts/pin-cello.sh`).
#![allow(clippy::unwrap_used, clippy::expect_used)]

use cello_sdk::client::OPERATIONS;
use serde_yaml_ng::Value;

const ORCHESTRATOR: &str =
    include_str!("../../../test/contract/testdata/orchestrator-v1.openapi.yaml");
const WORKER: &str = include_str!("../../../test/contract/testdata/worker-v1.openapi.yaml");

/// `(operationId, METHOD, path)` of every operation in an OpenAPI document.
fn operations(document: &str) -> Vec<(String, String, String)> {
    let doc: Value = serde_yaml_ng::from_str(document).unwrap();
    let mut found = Vec::new();
    for (path, item) in doc["paths"].as_mapping().unwrap() {
        for (method, op) in item.as_mapping().unwrap() {
            let (Some(method), Some(id)) = (method.as_str(), op["operationId"].as_str()) else {
                continue;
            };
            found.push((
                id.to_owned(),
                method.to_uppercase(),
                path.as_str().unwrap().to_owned(),
            ));
        }
    }
    found
}

#[test]
fn every_operation_of_the_pinned_documents_has_exactly_one_matching_table_entry() {
    let orchestrator = operations(ORCHESTRATOR);
    assert_eq!(orchestrator.len(), 13, "{orchestrator:?}");
    let mut expected = orchestrator;
    // The worker API's listWorkers is part of the client; its other operations are the worker's.
    expected.extend(
        operations(WORKER)
            .into_iter()
            .filter(|(id, ..)| id == "listWorkers"),
    );
    assert_eq!(expected.len(), 14);

    for (id, method, path) in &expected {
        let entries: Vec<_> = OPERATIONS.iter().filter(|o| o.id == id).collect();
        assert_eq!(
            entries.len(),
            1,
            "{id}: want exactly one entry in OPERATIONS, have {entries:?}"
        );
        assert_eq!(
            (entries[0].method, entries[0].path),
            (method.as_str(), path.as_str()),
            "{id}"
        );
    }
    assert_eq!(
        OPERATIONS.len(),
        expected.len(),
        "OPERATIONS has an entry the documents do not"
    );
}
