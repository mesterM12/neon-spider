//! The committed OpenAPI `SearchRequest` must declare exactly the fields
//! `POST /v1/search` deserializes.
//!
//! The spec is hand-maintained and `check-openapi.sh` only proves the served
//! spec equals the committed one, so a field added to the Rust type and not to
//! the spec (or the reverse) passes that check. This one compares the spec with
//! the type itself: `SearchRequest` serializes every public field (camelCase,
//! `None` as `null`), and its only `serde(skip)` field is never on the wire.

use crw_core::types::SearchRequest;
use serde_json::{Value, json};
use std::collections::BTreeSet;

fn wire_fields() -> BTreeSet<String> {
    let req: SearchRequest =
        serde_json::from_value(json!({ "query": "q" })).expect("minimal search body parses");
    serde_json::to_value(&req)
        .expect("SearchRequest serializes")
        .as_object()
        .expect("SearchRequest serializes to an object")
        .keys()
        .cloned()
        .collect()
}

fn declared_fields(spec: &str) -> BTreeSet<String> {
    let spec: Value = serde_json::from_str(spec).expect("valid OpenAPI");
    spec["components"]["schemas"]["SearchRequest"]["properties"]
        .as_object()
        .expect("SearchRequest.properties is an object")
        .keys()
        .cloned()
        .collect()
}

fn assert_parity(label: &str, spec: &str) {
    let wire = wire_fields();
    let declared = declared_fields(spec);
    let missing: Vec<_> = wire.difference(&declared).collect();
    let phantom: Vec<_> = declared.difference(&wire).collect();
    assert!(
        missing.is_empty(),
        "{label}: SearchRequest accepts {missing:?} but the spec does not declare them"
    );
    assert!(
        phantom.is_empty(),
        "{label}: SearchRequest declares {phantom:?}, which the server does not accept"
    );
}

#[test]
fn openapi_3_1_search_request_declares_every_accepted_field() {
    assert_parity("openapi.json", include_str!("../openapi/openapi.json"));
}

#[test]
fn openapi_3_0_search_request_declares_every_accepted_field() {
    assert_parity(
        "openapi-3.0.json",
        include_str!("../openapi/openapi-3.0.json"),
    );
}

#[test]
fn every_wire_field_round_trips_through_its_camel_case_name() {
    // Guards the premise of the parity check: a field the spec declares must
    // actually reach the typed request under that exact name, not be dropped
    // as an unknown key.
    let body = json!({
        "query": "q",
        "summarizeResults": true,
        "answer": true,
        "answerTopN": 3,
        "maxCharsPerSource": 4096,
        "maxContentChars": 20000,
        "summaryPrompt": "terse",
        "answerPrompt": "two sentences",
        "answerTemperature": 0.0,
        "queryExpand": true,
        "queryExpandVariants": 2,
        "multiRound": false,
        "snippetFirst": false,
        "answerListFormat": true,
        "llmApiKey": "k",
        "llmProvider": "openai",
        "llmModel": "m",
        "baseUrl": "https://gateway.example/v1"
    });
    let req: SearchRequest = serde_json::from_value(body.clone()).unwrap();
    let back = serde_json::to_value(&req).unwrap();
    for (key, sent) in body.as_object().unwrap() {
        assert_eq!(&back[key], sent, "{key} did not survive deserialization");
    }
}
