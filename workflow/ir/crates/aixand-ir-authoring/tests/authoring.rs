use aixand_ir::{VERIFIER_CATALOG, parse_catalog, parse_json};
use aixand_ir_authoring::{AUTHORING_V1_SCHEMA, Authoring};
use serde_json::{Value as Json, json};
use std::sync::LazyLock;

const SCHEMA: &str = "aixand.workflow-authoring/v1";
const BRANCH: &str = include_str!("../../../examples/branching/workflow.py");
const GENERATED: &str = include_str!("../../../examples/branching/generated.json");
const SEQUENCE: &str = include_str!("../../../examples/real-agent/workflow.json");
static ENVELOPE: LazyLock<jsonschema::Validator> = LazyLock::new(|| {
    jsonschema::draft202012::new(&parse_json(AUTHORING_V1_SCHEMA).unwrap()).unwrap()
});

fn request(authoring: &Authoring, operation: Json) -> Json {
    let response = authoring.respond_json(json!({"schema":SCHEMA,"operation":operation}));
    let response = serde_json::to_value(response).unwrap();
    assert_eq!(response["schema"], SCHEMA);
    ENVELOPE.validate(&response).unwrap();
    response
}

#[test]
fn validates_and_discovers_against_the_selected_catalogs() {
    let bundled = Authoring::bundled().unwrap();
    let selected = Authoring::new(vec![parse_catalog(VERIFIER_CATALOG).unwrap()]).unwrap();
    let catalogs = request(&selected, json!({"op":"catalogs"}));
    assert_eq!(catalogs["result"]["catalogs"].as_array().unwrap().len(), 1);
    assert_eq!(
        catalogs["result"]["catalogs"][0]["package"]["id"],
        "verifier"
    );
    let example = request(&bundled, json!({"op":"example","variant":"hand"}));
    assert_eq!(example["result"]["document"], parse_json(SEQUENCE).unwrap());
    let operation = json!({"op":"validate","source":SEQUENCE});
    let missing_catalog = request(&selected, operation.clone());
    assert_eq!(missing_catalog["result"]["phase"], "semantic");
    assert_eq!(
        missing_catalog["result"]["document"],
        example["result"]["document"]
    );
    let validated = request(&bundled, operation);
    assert_eq!(validated["result"]["valid"], true);
    assert_eq!(
        parse_json(validated["result"]["canonical"].as_str().unwrap()).unwrap(),
        example["result"]["document"]
    );
}

#[test]
fn compilation_keeps_the_branch_fixture_and_source_spans() {
    let authoring = Authoring::bundled().unwrap();
    let operation =
        json!({"op":"compile","language":"python","filename":"branch.py","source":BRANCH});
    let compiled = request(&authoring, operation.clone());
    ENVELOPE
        .validate(&json!({"schema":SCHEMA,"operation":operation}))
        .unwrap();
    let result = &compiled["result"];
    assert_eq!(result["ir_version"], "0.2");
    assert_eq!(result["document"], parse_json(GENERATED).unwrap());
    assert_eq!(request(&authoring, operation), compiled);
    let source = &result["source_map"]["/body/steps/1/then/steps/0"];
    assert_eq!(source["file"], "branch.py");
    assert!(source["line"].as_u64().unwrap() > 1);
    let validated = request(
        &authoring,
        json!({"op":"validate","source":result["canonical"]}),
    );
    assert_eq!(validated["result"]["canonical"], result["canonical"]);
    let references = request(
        &authoring,
        json!({"op":"references","source":result["canonical"],
        "expected":{"kind":"boolean"},"before":0,"sequence":"/body/steps/1/else"}),
    );
    let references = references["result"].as_array().unwrap();
    assert_eq!(references.len(), 1);
    assert_eq!(references[0]["label"], "verify_1.result.passed");
}

#[test]
fn rejects_unsupported_envelopes_and_preserves_compiler_diagnostics() {
    let authoring = Authoring::bundled().unwrap();
    let unsupported = authoring.respond_json(
        json!({"schema":"aixand.workflow-authoring/v2", "operation":{"op":"catalogs"}}),
    );
    assert_eq!(
        serde_json::to_value(unsupported).unwrap()["error"]["code"],
        "request"
    );
    for operation in [
        json!({"op":"run","source":SEQUENCE}),
        json!({"op":"catalogs","paths":["catalog.json"]}),
        json!({"op":"example","variant":"unknown"}),
    ] {
        assert!(!ENVELOPE.is_valid(&json!({"schema":SCHEMA,"operation":operation})));
        assert_eq!(request(&authoring, operation)["error"]["code"], "request");
    }
    let invalid = request(
        &authoring,
        json!({"op":"compile","language":"python","filename":"broken.py","source":"async def :"}),
    );
    assert_eq!(invalid["status"], "error");
    assert_eq!(invalid["error"]["code"], "compiler");
    let diagnostic = &invalid["error"]["details"]["diagnostics"][0];
    assert_eq!(diagnostic["code"], "syntax");
    assert_eq!(diagnostic["source"]["file"], "broken.py");
    assert_eq!(diagnostic["source"]["line"], 1);
}
