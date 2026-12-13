use async_trait::async_trait;
use job_runner::{
    JobState, Request, Service, Submission,
    engine::{Engine, IrEngine, Observer},
    human::{Decision, WaitAnswer},
    model::digest,
};
use serde_json::{Value, json};
use std::{path::Path, sync::Arc, time::Duration};
use tempfile::TempDir;
use tokio::{sync::Semaphore, task::JoinHandle};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Copy)]
enum GateAt {
    Admission(&'static str),
    Execution(&'static str),
    ItemAdmission(u64),
    ItemExecution(u64),
    None,
}

struct Controlled {
    ir: IrEngine,
    gate: GateAt,
    reached: Semaphore,
    release: Semaphore,
    failure: Option<&'static str>,
    failure_item: Option<u64>,
}

impl Controlled {
    fn new(gate: GateAt, failure: Option<&'static str>) -> Arc<Self> {
        Self::with_failure(gate, failure, None)
    }

    fn with_failure(
        gate: GateAt,
        failure: Option<&'static str>,
        failure_item: Option<u64>,
    ) -> Arc<Self> {
        Arc::new(Self {
            ir: IrEngine::verifier().unwrap(),
            gate,
            reached: Semaphore::new(0),
            release: Semaphore::new(0),
            failure,
            failure_item,
        })
    }

    async fn reached(&self) {
        tokio::time::timeout(Duration::from_secs(5), self.reached.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
    }
}

#[async_trait]
impl Engine for Controlled {
    fn fingerprint(&self) -> &str {
        self.ir.fingerprint()
    }

    async fn preflight(&self, submission: &Submission) -> job_runner::Result<()> {
        if matches!(self.gate, GateAt::Admission(name) if submission.workflow["name"] == name)
            || matches!(self.gate, GateAt::ItemAdmission(index) if submission.metadata["subworkflow_item_index"] == index)
        {
            self.reached.add_permits(1);
            self.release.acquire().await.unwrap().forget();
        }
        self.ir.preflight(submission).await
    }

    async fn preflight_template(&self, submission: &Submission) -> job_runner::Result<()> {
        self.ir.preflight_template(submission).await
    }

    async fn execute(
        &self,
        submission: Submission,
        observer: Observer,
        cancellation: CancellationToken,
    ) -> Result<Value, aixand_ir_runner::Failure> {
        if let Some(failure) = self.failure
            && submission.workflow["name"] == "child"
            && self
                .failure_item
                .is_none_or(|index| submission.metadata["subworkflow_item_index"] == index)
        {
            return Err(aixand_ir_runner::Failure::new(
                failure,
                "Injected child outcome",
            ));
        }
        if matches!(self.gate, GateAt::Execution(name) if submission.workflow["name"] == name)
            || matches!(self.gate, GateAt::ItemExecution(index) if submission.metadata["subworkflow_item_index"] == index)
        {
            self.reached.add_permits(1);
            tokio::select! {
                _ = cancellation.cancelled() => return Err(aixand_ir_runner::Failure::new("cancelled", "Child cancellation observed")),
                permit = self.release.acquire() => permit.unwrap().forget(),
            };
        }
        self.ir.execute(submission, observer, cancellation).await
    }
}

fn graph(include_leaf: bool) -> Value {
    fn ir(name: &str) -> Value {
        json!({"ir_version":"0.1","name":name,"inputs":{"value":{"type":{"kind":"string"}}},
            "outputs":{"echo":{"type":{"kind":"string"},"value":{"kind":"ref","source":"input","name":"value"}}},
            "body":{"kind":"sequence","steps":[]}})
    }
    fn reference(id: &str, body: &Value) -> Value {
        json!({"schema":"aixand.workflow-definition-ref/v1","scope":"suite","definitionId":id,
            "digest":digest(body).unwrap().strip_prefix("sha256:").unwrap()})
    }
    fn definition(reference: &Value, body: &Value, calls: Value) -> Value {
        json!({"reference":reference,"canonical":String::from_utf8(aixand_ir::canonicalize(body).unwrap()).unwrap(),"calls":calls})
    }
    fn call(id: &str, child: &Value, source: Value) -> Value {
        json!({"id":id,"child":child,"arguments":[{"input":"value","value":source}],
            "results":[{"output":"echo","as":"value","type":{"kind":"string"}}]})
    }
    let (root, child, leaf) = (ir("root"), ir("child"), ir("leaf"));
    let (root_ref, child_ref, leaf_ref) = (
        reference("root", &root),
        reference("child", &child),
        reference("leaf", &leaf),
    );
    let root_calls = if include_leaf {
        json!([
            call(
                "first",
                &child_ref,
                json!({"source":"parent_output","name":"echo"})
            ),
            call(
                "second",
                &leaf_ref,
                json!({"source":"call_result","call":"first","name":"value"})
            )
        ])
    } else {
        json!([call(
            "first",
            &child_ref,
            json!({"source":"parent_output","name":"echo"})
        )])
    };
    let mut definitions = vec![
        definition(
            &child_ref,
            &child,
            if include_leaf {
                json!([call(
                    "nested",
                    &leaf_ref,
                    json!({"source":"parent_input","name":"value"})
                )])
            } else {
                json!([])
            },
        ),
        definition(&root_ref, &root, root_calls),
    ];
    if include_leaf {
        definitions.insert(0, definition(&leaf_ref, &leaf, json!([])));
    }
    json!({"schema":"aixand.workflow-composition-prepared/v1","root":root_ref,"definitions":definitions,"diagnostics":[]})
}

struct Running {
    service: Arc<Service>,
    stop: CancellationToken,
    worker: JoinHandle<job_runner::Result<()>>,
}

impl Running {
    fn spawn(home: &Path, engine: Arc<Controlled>) -> Self {
        Self::with_workers(home, engine, 1)
    }

    fn with_workers(home: &Path, engine: Arc<Controlled>, workers: usize) -> Self {
        let service = Service::open_with_workers(home, engine, workers).unwrap();
        let stop = CancellationToken::new();
        let worker = tokio::spawn(service.clone().serve(stop.clone()));
        Self {
            service,
            stop,
            worker,
        }
    }

    async fn close(self) {
        self.stop.cancel();
        self.worker.await.unwrap().unwrap();
    }
}

fn iteration_graph(items: Value, max: usize, width: usize) -> Value {
    let mut graph = graph(false);
    graph["schema"] = json!("aixand.workflow-composition-prepared/v2");
    let call = &mut graph["definitions"][1]["calls"][0];
    call["forEach"] = json!({
        "collection": {"source":"literal","value":items},
        "itemType": {"kind":"string"},
        "maxItems": max, "parallelism": width,
    });
    call["arguments"][0]["value"] = json!({"source":"iteration_item"});
    graph
}

async fn jobs(service: &Service) -> Vec<Value> {
    service
        .handle(Request::List {
            after: 0,
            limit: 20,
        })
        .await
        .unwrap()["jobs"]
        .as_array()
        .unwrap()
        .clone()
}

async fn item(service: &Service, parent: &str, index: u64, expected: JobState) -> Value {
    let digest = digest(&json!([2, parent, "first", index])).unwrap();
    let key = format!(
        "runner:subworkflow:{}",
        digest.strip_prefix("sha256:").unwrap()
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let found = service
                .handle(Request::Lookup { key: key.clone() })
                .await
                .unwrap();
            if found["state"] == json!(expected) {
                assert_eq!(
                    found["submission"]["metadata"]["subworkflow_item_index"],
                    index
                );
                return found;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn collection_reuses_settled_items_and_reserved_keys_after_restart() {
    let home = TempDir::new().unwrap();
    let graph = iteration_graph(json!(["z", "a", "z"]), 5, 1);
    let gate = Controlled::new(GateAt::ItemAdmission(1), None);
    let first = Running::spawn(home.path(), gate.clone());
    let accepted = submit(&first.service, graph.clone(), "partly-done").await;
    let parent = accepted["job"]["id"].as_str().unwrap();
    gate.reached().await;
    let first_item = item(&first.service, parent, 0, JobState::Completed).await;
    assert_eq!(jobs(&first.service).await.len(), 2);
    first.close().await;

    let second = Running::spawn(home.path(), Controlled::new(GateAt::None, None));
    let outcome = state(&second.service, parent, JobState::Completed).await;
    assert_eq!(
        outcome["result"]["calls"]["first"]["value"],
        json!(["z", "a", "z"])
    );
    assert_eq!(
        item(&second.service, parent, 0, JobState::Completed).await,
        first_item
    );
    let repeated_value = item(&second.service, parent, 2, JobState::Completed).await;
    assert_ne!(first_item["id"], repeated_value["id"]);
    assert_eq!(jobs(&second.service).await.len(), 4);
    assert_eq!(
        submit(&second.service, graph, "partly-done").await["job"]["id"],
        parent
    );
    second.close().await;
}

#[tokio::test]
async fn collection_publishes_in_source_order_despite_parallel_completion() {
    let home = TempDir::new().unwrap();
    let gate = Controlled::new(GateAt::ItemExecution(0), None);
    let runner = Running::with_workers(home.path(), gate.clone(), 2);
    let graph = iteration_graph(json!(["first", "second", "third"]), 3, 2);
    let accepted = submit(&runner.service, graph, "parallel").await;
    let parent = accepted["job"]["id"].as_str().unwrap();
    gate.reached().await;
    item(&runner.service, parent, 2, JobState::Completed).await;
    item(&runner.service, parent, 0, JobState::Running).await;
    gate.release.add_permits(1);
    let outcome = state(&runner.service, parent, JobState::Completed).await;
    assert_eq!(
        outcome["result"]["calls"]["first"]["value"],
        json!(["first", "second", "third"])
    );
    runner.close().await;
}

#[tokio::test]
async fn collection_failure_waits_for_admitted_siblings_and_stops_further_admission() {
    for (failure, child_status, parent_code) in [
        ("task_failed", JobState::Failed, "subworkflow_failed"),
        (
            "effect_uncertain",
            JobState::Uncertain,
            "subworkflow_uncertain",
        ),
    ] {
        let home = TempDir::new().unwrap();
        let gate = Controlled::with_failure(GateAt::ItemExecution(0), Some(failure), Some(1));
        let runner = Running::with_workers(home.path(), gate.clone(), 2);
        let graph = iteration_graph(json!(["working", "failure", "never admitted"]), 5, 2);
        let accepted = submit(&runner.service, graph, "failed-item").await;
        let parent = accepted["job"]["id"].as_str().unwrap();
        gate.reached().await;
        let failed = item(&runner.service, parent, 1, child_status).await;
        assert_eq!(
            state(&runner.service, parent, JobState::Running).await["result"],
            Value::Null
        );
        gate.release.add_permits(1);
        let outcome = state(&runner.service, parent, child_status).await;
        assert_eq!(outcome["error"]["code"], parent_code);
        assert_eq!(outcome["error"]["message"], failed["id"]);
        assert_eq!(jobs(&runner.service).await.len(), 3);
        runner.close().await;
    }
}

#[tokio::test]
async fn collection_validates_every_item_before_admission_and_publishes_empty_arrays() {
    for (items, bound, expected, code) in [
        (json!([]), 2, JobState::Completed, Value::Null),
        (
            json!(["one", 2]),
            2,
            JobState::Failed,
            json!("composition_mapping"),
        ),
        (
            json!(["one", "two"]),
            1,
            JobState::Failed,
            json!("composition_iteration"),
        ),
    ] {
        let home = TempDir::new().unwrap();
        let runner = Running::spawn(home.path(), Controlled::new(GateAt::None, None));
        let accepted = submit(&runner.service, iteration_graph(items, bound, 1), "bound").await;
        let parent = accepted["job"]["id"].as_str().unwrap();
        let outcome = state(&runner.service, parent, expected).await;
        assert_eq!(outcome["error"]["code"], code);
        if expected == JobState::Completed {
            assert_eq!(outcome["result"]["calls"]["first"]["value"], json!([]));
        }
        assert_eq!(jobs(&runner.service).await.len(), 1);
        runner.close().await;
    }
}

async fn pending_wait(service: &Service, parent: &str) -> Value {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let list = service
                .handle(Request::HumanWaits {
                    id: parent.into(),
                    after: 0,
                    limit: 5,
                })
                .await
                .unwrap();
            if let Some(first) = list["waits"].as_array().unwrap().first() {
                assert_eq!(first["wait"]["state"], "pending");
                return first["wait"].clone();
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap()
}

fn answer(parent: &str, wait: &Value, responder: &str, decision: Decision) -> Request {
    Request::AnswerHumanWait {
        id: parent.into(),
        wait_id: wait["id"].as_str().unwrap().into(),
        answer: WaitAnswer {
            key: "original-response".into(),
            responder: responder.into(),
            decision,
            comment: None,
        },
    }
}

#[tokio::test]
async fn nested_human_wait_resumes_after_restart_and_replays_the_authorized_response() {
    let home = TempDir::new().unwrap();
    let mut snapshot = graph(true);
    snapshot["schema"] = json!("aixand.workflow-composition-prepared/v3");
    snapshot["definitions"][1]["calls"][0]["humanWait"] = json!({
        "prompt":"Review the exact child result", "responder":"operator:a", "timeoutMs":10_000,
    });
    let first = Running::spawn(home.path(), Controlled::new(GateAt::None, None));
    let accepted = submit(&first.service, snapshot, "approval-parent").await;
    let parent = accepted["job"]["id"].as_str().unwrap();
    let opened = pending_wait(&first.service, parent).await;
    assert_ne!(opened["job_id"], parent);
    assert_eq!(jobs(&first.service).await.len(), 2);
    first.close().await;

    let second = Running::spawn(home.path(), Controlled::new(GateAt::None, None));
    assert_eq!(pending_wait(&second.service, parent).await, opened);
    let error = second
        .service
        .handle(answer(parent, &opened, "operator:b", Decision::Approve))
        .await
        .unwrap_err();
    assert_eq!(error.code, "responder");
    let other = submit(&second.service, graph(false), "unrelated").await;
    let other_id = other["job"]["id"].as_str().unwrap();
    let error = second
        .service
        .handle(answer(other_id, &opened, "operator:a", Decision::Approve))
        .await
        .unwrap_err();
    assert_eq!(error.code, "not_found");
    let receipt = second
        .service
        .handle(answer(parent, &opened, "operator:a", Decision::Approve))
        .await
        .unwrap();
    assert_eq!(receipt["state"], "approved");
    assert_eq!(receipt["expires_at"], opened["expires_at"]);
    state(&second.service, parent, JobState::Completed).await;
    assert_eq!(
        second
            .service
            .handle(answer(parent, &opened, "operator:a", Decision::Approve))
            .await
            .unwrap(),
        receipt
    );
    let error = second
        .service
        .handle(answer(parent, &opened, "operator:a", Decision::Reject))
        .await
        .unwrap_err();
    assert_eq!(error.code, "conflict");
    second.close().await;
}

#[tokio::test]
async fn rejection_expiry_and_cancellation_block_approval_and_child_admission() {
    for (mode, wait_state, job_state, code) in [
        (
            "reject",
            "rejected",
            JobState::Failed,
            json!("human_rejected"),
        ),
        (
            "expire",
            "expired",
            JobState::Failed,
            json!("human_wait_expired"),
        ),
        ("cancel", "cancelled", JobState::Cancelled, Value::Null),
    ] {
        let home = TempDir::new().unwrap();
        let mut graph = graph(false);
        graph["schema"] = json!("aixand.workflow-composition-prepared/v3");
        graph["definitions"][1]["calls"][0]["humanWait"] = json!({
            "prompt":"Continue?", "responder":"operator:a", "timeoutMs":if mode == "expire" { 250 } else { 10_000 },
        });
        let first = Running::spawn(home.path(), Controlled::new(GateAt::None, None));
        let accepted = submit(&first.service, graph, mode).await;
        let parent = accepted["job"]["id"].as_str().unwrap();
        let opened = pending_wait(&first.service, parent).await;
        let runner = if mode == "expire" {
            first.close().await;
            Running::spawn(home.path(), Controlled::new(GateAt::None, None))
        } else {
            first
        };
        if mode == "cancel" {
            runner
                .service
                .handle(Request::CancelKey { key: mode.into() })
                .await
                .unwrap();
        } else if mode == "reject" {
            runner
                .service
                .handle(answer(parent, &opened, "operator:a", Decision::Reject))
                .await
                .unwrap();
        }
        let result = state(&runner.service, parent, job_state).await;
        assert_eq!(result["error"]["code"], code);
        assert_eq!(jobs(&runner.service).await.len(), 1);
        let page = runner
            .service
            .handle(Request::HumanWaits {
                id: parent.into(),
                after: 0,
                limit: 1,
            })
            .await
            .unwrap();
        assert_eq!(page["waits"][0]["wait"]["state"], wait_state);
        assert_eq!(page["has_more"], false);
        let error = runner
            .service
            .handle(answer(parent, &opened, "operator:a", Decision::Approve))
            .await
            .unwrap_err();
        assert_eq!(
            error.code,
            if mode == "reject" {
                "conflict"
            } else {
                "wait_closed"
            }
        );
        runner.close().await;
    }
}

async fn submit(service: &Service, workflow: Value, key: &str) -> Value {
    service
        .handle(Request::Submit {
            submission: Submission {
                key: key.into(),
                workflow,
                inputs: json!({"value":"retained"}),
                metadata: json!({}),
            },
        })
        .await
        .unwrap()
}

async fn state(service: &Service, id: &str, expected: JobState) -> Value {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let result = service
                .handle(Request::Inspect { id: id.into() })
                .await
                .unwrap();
            if result["state"] == serde_json::to_value(expected).unwrap() {
                return result;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn restart_before_and_after_admission_reuses_child_jobs_and_releases_the_only_worker() {
    let home = TempDir::new().unwrap();
    let graph = graph(true);
    let gate = Controlled::new(GateAt::Admission("child"), None);
    let first = Running::spawn(home.path(), gate.clone());
    let initial = submit(&first.service, graph.clone(), "composition").await;
    let parent = initial["job"]["id"].as_str().unwrap();
    gate.reached().await;
    let simple = json!({"ir_version":"0.1","name":"Independent",
        "inputs":{"value":{"type":{"kind":"string"}}},"outputs":{},"body":{"kind":"sequence","steps":[]}});
    let other = submit(&first.service, simple, "independent").await;
    state(
        &first.service,
        other["job"]["id"].as_str().unwrap(),
        JobState::Completed,
    )
    .await;
    first.close().await;

    let gate = Controlled::new(GateAt::Admission("leaf"), None);
    let second = Running::spawn(home.path(), gate.clone());
    gate.reached().await;
    let list = second
        .service
        .handle(Request::List {
            after: 0,
            limit: 20,
        })
        .await
        .unwrap();
    let jobs = list["jobs"].as_array().unwrap();
    assert_eq!(jobs.len(), 3);
    let child = jobs[2]["id"].as_str().unwrap();
    second.close().await;

    let third = Running::spawn(home.path(), Controlled::new(GateAt::None, None));
    let result = state(&third.service, parent, JobState::Completed).await;
    assert_eq!(
        result["result"],
        json!({"body":{"echo":"retained"},"calls":{"first":{"value":"retained"},"second":{"value":"retained"}}})
    );
    let original = state(&third.service, child, JobState::Completed).await;
    assert_eq!(original["result"]["calls"]["nested"]["value"], "retained");
    let replay = submit(&third.service, graph, "composition").await;
    assert_eq!(replay["job"]["id"], parent);
    assert_eq!(replay["replayed"], true);
    let list = third
        .service
        .handle(Request::List {
            after: 0,
            limit: 20,
        })
        .await
        .unwrap();
    assert_eq!(list["jobs"].as_array().unwrap().len(), 5);
    third.close().await;
}

#[tokio::test]
async fn cancellation_serializes_with_child_admission_and_waits_for_the_admitted_child() {
    for gate_at in [GateAt::Admission("child"), GateAt::Execution("child")] {
        let home = TempDir::new().unwrap();
        let gate = Controlled::new(gate_at, None);
        let runner = Running::spawn(home.path(), gate.clone());
        let accepted = submit(&runner.service, graph(false), "cancel-parent").await;
        let parent = accepted["job"]["id"].as_str().unwrap();
        gate.reached().await;
        runner
            .service
            .handle(Request::Cancel { id: parent.into() })
            .await
            .unwrap();
        if matches!(gate_at, GateAt::Admission(_)) {
            gate.release.add_permits(1);
        }
        state(&runner.service, parent, JobState::Cancelled).await;
        let list = runner
            .service
            .handle(Request::List {
                after: 0,
                limit: 20,
            })
            .await
            .unwrap();
        let jobs = list["jobs"].as_array().unwrap();
        if matches!(gate_at, GateAt::Execution(_)) {
            assert_eq!(jobs.len(), 2);
            assert_eq!(jobs[1]["state"], "cancelled");
        } else {
            assert_eq!(jobs.len(), 1);
            let db = rusqlite::Connection::open(home.path().join("jobs.sqlite3")).unwrap();
            let cancelled: String = db
                .query_row(
                    "SELECT submission_key FROM cancelled_submissions",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            assert!(cancelled.starts_with("runner:subworkflow:"));
        }
        runner.close().await;
    }
}

#[tokio::test]
async fn invalid_mappings_and_child_outcomes_block_later_calls() {
    for (failure, expected, code) in [
        (None, JobState::Failed, "composition_mapping"),
        (Some("task_failed"), JobState::Failed, "subworkflow_failed"),
        (
            Some("effect_uncertain"),
            JobState::Uncertain,
            "subworkflow_uncertain",
        ),
    ] {
        let home = TempDir::new().unwrap();
        let runner = Running::spawn(home.path(), Controlled::new(GateAt::None, failure));
        let mut graph = graph(true);
        if failure.is_none() {
            graph["definitions"][2]["calls"][0]["arguments"][0]["value"]["path"] =
                json!(["missing"]);
        }
        let accepted = submit(&runner.service, graph, "failed-parent").await;
        let parent = accepted["job"]["id"].as_str().unwrap();
        let observed = state(&runner.service, parent, expected).await;
        assert_eq!(observed["error"]["code"], code);
        let list = runner
            .service
            .handle(Request::List {
                after: 0,
                limit: 20,
            })
            .await
            .unwrap();
        assert_eq!(
            list["jobs"].as_array().unwrap().len(),
            if failure.is_none() { 1 } else { 2 }
        );
        runner.close().await;
    }
}
