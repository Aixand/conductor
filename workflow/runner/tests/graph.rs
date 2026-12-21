use aixand_ir::{AIXAND_CATALOG, CatalogRegistry, Named, Value, parse_catalog};
use aixand_ir_runner::{
    Binding, BindingRegistry, Cleanup, CleanupPolicy, Failure, InvocationContext,
};
use async_trait::async_trait;
use job_runner::{
    Submission,
    engine::{Engine, ExecutionJournal, IrEngine},
    graph,
};
use serde_json::json;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};
use tokio::sync::Barrier;
use tokio_util::sync::CancellationToken;

struct NoEffects;
#[async_trait]
impl Binding for NoEffects {
    async fn invoke(&self, _: InvocationContext, _: Named<Value>) -> Result<Named<Value>, Failure> {
        panic!("compiler contract preflight must never invoke an effect")
    }
}

#[test]
#[ignore = "Generate current canvas programs with aixand-web npm run test:workflows:contract"]
fn compiled_canvas_programs_pass_authoritative_preflight() {
    let directory = std::env::var("RUNNER_CANVAS_FIXTURES").expect("compiler fixture directory");
    let catalogs = CatalogRegistry::new([
        parse_catalog(AIXAND_CATALOG).unwrap(),
        parse_catalog(aixand_ir::VERIFIER_CATALOG).unwrap(),
        graph::catalog().unwrap(),
    ])
    .unwrap();
    let mut bindings = BindingRegistry::default();
    for definition in catalogs.definitions() {
        bindings
            .register(definition.clone(), Arc::new(NoEffects))
            .unwrap();
    }
    let runner = aixand_ir_runner::Runner::new(catalogs, bindings);
    let mut checked = 0;
    for entry in std::fs::read_dir(directory).unwrap() {
        let path = entry.unwrap().path();
        let value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        let graph = graph::Graph::parse(&value).unwrap();
        if value["context"]["resourceCapture"] == "workflow" {
            let mut mutable = value.clone();
            mutable["context"]["profileRequirements"] = serde_json::Value::Null;
            assert!(graph::Graph::parse(&mutable).is_err());
        }
        runner
            .preflight_json(
                &graph.workflow,
                &json!({}),
                &aixand_ir_runner::Scope::default(),
            )
            .unwrap_or_else(|error| panic!("{}: {error}", path.display()));
        runner
            .validate_graph(&graph.workflow, &graph.dependencies)
            .unwrap_or_else(|error| panic!("{}: {error}", path.display()));
        checked += 1;
    }
    assert_eq!(checked, 6);
}

fn submission(
    steps: serde_json::Value,
    dependencies: serde_json::Value,
    result: serde_json::Value,
) -> Submission {
    serde_json::from_value(json!({"key":"graph-test","workflow":{"format":"aixand.workflow-graph","version":1,"context":{},
        "workflow":{"ir_version":"0.1","name":"Graph","inputs":{},"body":{"kind":"sequence","steps":steps},
            "outputs":{"result":{"type":{"kind":"json"},"value":result}}},"dependencies":dependencies},"inputs":{},"metadata":{}})).unwrap()
}
fn operation(id: &str, name: &str, inputs: serde_json::Value) -> serde_json::Value {
    json!({"kind":"operation","id":id,"operation":{"id":name,"version":"1.0.0"},"inputs":inputs})
}
fn literal(value: serde_json::Value) -> serde_json::Value {
    json!({"kind":"literal","value":value})
}
fn reference(id: &str, name: &str) -> serde_json::Value {
    json!({"kind":"ref","source":"step","step":id,"output":name})
}
fn journal() -> ExecutionJournal {
    ExecutionJournal {
        job_id: "JOB-test".into(),
        attempt_id: None,
        checkpoint: json!({}),
        persist: Arc::new(|_| Ok(())),
        cancel_requested: Arc::new(|| false),
        control: None,
        legacy_chat_control: None,
        binding_admission: None,
        policy: None,
        placement_policy: None,
        workspace_placement: Default::default(),
    }
}
struct Rendezvous {
    barrier: Arc<Barrier>,
    arrivals: Arc<Mutex<Vec<String>>>,
}
#[async_trait]
impl Binding for Rendezvous {
    async fn invoke(
        &self,
        context: InvocationContext,
        inputs: Named<Value>,
    ) -> Result<Named<Value>, Failure> {
        self.arrivals.lock().unwrap().push(context.invocation_id);
        self.barrier.wait().await;
        Ok(inputs)
    }
}
#[tokio::test]
async fn siblings_overlap_and_the_join_waits_for_both_outputs() {
    let extra = parse_catalog(&json!({"contract_version":"0.1","package":{"id":"test","version":"1.0.0"},"operations":[
        {"id":"test.rendezvous","version":"1.0.0","inputs":{"value":{"type":{"kind":"json"},"required":true}},"outputs":{"value":{"type":{"kind":"json"}}}}
    ]}).to_string()).unwrap();
    let catalogs = CatalogRegistry::new([graph::catalog().unwrap(), extra]).unwrap();
    let mut bindings = BindingRegistry::default();
    let arrivals = Arc::new(Mutex::new(Vec::new()));
    let definition = catalogs
        .definitions()
        .find(|definition| definition.id == "test.rendezvous")
        .unwrap()
        .clone();
    bindings
        .register(
            definition,
            Arc::new(Rendezvous {
                barrier: Arc::new(Barrier::new(2)),
                arrivals: arrivals.clone(),
            }),
        )
        .unwrap();
    let engine = IrEngine::with_bindings(catalogs, bindings, "graph-test").unwrap();
    let plan = submission(
        json!([
            operation(
                "left",
                "test.rendezvous",
                json!({"value":literal(json!("left report"))})
            ),
            operation(
                "right",
                "test.rendezvous",
                json!({"value":literal(json!("right report"))})
            ),
            operation(
                "join",
                "workflow.value",
                json!({"value":{"kind":"object","fields":{"left":reference("left","value"),"right":reference("right","value")}}})
            )
        ]),
        json!({"left":[],"right":[],"join":["left","right"]}),
        reference("join", "value"),
    );
    engine.preflight(&plan).await.unwrap();
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        engine.execute_journaled(plan, Arc::new(|_| {}), CancellationToken::new(), journal()),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        result["result"],
        json!({"left":"left report","right":"right report"})
    );
    assert_eq!(arrivals.lock().unwrap().len(), 2);
}

struct SessionBindings {
    dispatched: Arc<tokio::sync::Notify>,
    closed: Arc<AtomicBool>,
    send_error: Option<&'static str>,
}
struct CloseSession(Arc<AtomicBool>);
#[async_trait]
impl Cleanup for CloseSession {
    async fn close(&self, _policy: CleanupPolicy) -> Result<(), Failure> {
        self.0.store(true, Ordering::SeqCst);
        Ok(())
    }
}
#[async_trait]
impl Binding for SessionBindings {
    async fn invoke(
        &self,
        context: InvocationContext,
        inputs: Named<Value>,
    ) -> Result<Named<Value>, Failure> {
        assert!(!self.closed.load(Ordering::SeqCst));
        if context.invocation_id == "pending" {
            self.dispatched.notify_one();
            if context.operation.id == "aixand.agent.send" {
                return context.track_effect(std::future::pending()).await;
            }
            return std::future::pending().await;
        }
        match context.operation.id.as_str() {
            "aixand.agent.inspect" => {
                self.dispatched.notified().await;
                Err(Failure::new("inspection_failed", "no observation"))
            }
            "aixand.agents.spawn" => {
                context
                    .scope
                    .register_cleanup(Arc::new(CloseSession(self.closed.clone())))?;
                Ok(Named::from([
                    (
                        "agent".into(),
                        Value::Opaque(context.scope.insert(
                            "aixand.agent",
                            "1",
                            Arc::new("owned-session".to_owned()),
                        )?),
                    ),
                    ("run_id".into(), Value::from_json(&json!("run"))?),
                    ("address".into(), Value::Null),
                ]))
            }
            "aixand.agent.send" => {
                let Value::Opaque(atom) = &inputs["agent"] else {
                    panic!("agent")
                };
                assert_eq!(context.scope.get::<String>(atom)?.as_str(), "owned-session");
                if let Some(certainty) = self.send_error {
                    return Err(Failure::new("UndercurrentError", "terminal input failed")
                        .with_details(json!({"effect_certainty":certainty})));
                }
                Ok(Named::from([(
                    "receipt".into(),
                    Value::Opaque(context.scope.insert(
                        "aixand.input_receipt",
                        "1",
                        Arc::new("receipt".to_owned()),
                    )?),
                )]))
            }
            "aixand.agent.wait" => {
                let Value::Opaque(atom) = &inputs["agent"] else {
                    panic!("agent")
                };
                let Value::Opaque(receipt) = &inputs["after"] else {
                    panic!("receipt")
                };
                assert_eq!(context.scope.get::<String>(atom)?.as_str(), "owned-session");
                assert_eq!(context.scope.get::<String>(receipt)?.as_str(), "receipt");
                Ok(Named::from([(
                    "observation".into(),
                    Value::from_json(
                        &json!({"session_id":"owned-session","name":"Agent","revision":1,"lifecycle":"running","execution":"idle","interaction":"ready","constraint":"none","health":"healthy"}),
                    )?,
                )]))
            }
            _ => unreachable!(),
        }
    }
}
fn session_engine(closed: &Arc<AtomicBool>, send_error: Option<&'static str>) -> IrEngine {
    session_engine_with_signal(closed, send_error, Default::default())
}

fn session_engine_with_signal(
    closed: &Arc<AtomicBool>,
    send_error: Option<&'static str>,
    dispatched: Arc<tokio::sync::Notify>,
) -> IrEngine {
    let catalogs = CatalogRegistry::new([
        parse_catalog(AIXAND_CATALOG).unwrap(),
        graph::catalog().unwrap(),
    ])
    .unwrap();
    let mut bindings = BindingRegistry::default();
    for id in [
        "aixand.agents.spawn",
        "aixand.agent.send",
        "aixand.agent.wait",
        "aixand.agent.inspect",
    ] {
        let definition = catalogs
            .definitions()
            .find(|definition| definition.id == id && definition.version == "1.0.0")
            .unwrap()
            .clone();
        bindings
            .register(
                definition,
                Arc::new(SessionBindings {
                    dispatched: dispatched.clone(),
                    send_error,
                    closed: closed.clone(),
                }),
            )
            .unwrap();
    }
    IrEngine::with_bindings(catalogs, bindings, "fake-sdk").unwrap()
}

fn interrupted_graph(read_only: bool, fail_sibling: bool, notify: bool) -> Submission {
    let mut steps = vec![
        operation("spawn", "aixand.agents.spawn", json!({})),
        if read_only {
            operation(
                "pending",
                "aixand.agent.inspect",
                json!({"agent":reference("spawn","agent")}),
            )
        } else {
            operation(
                "pending",
                "aixand.agent.send",
                json!({"agent":reference("spawn","agent"),"text":literal(json!("Audit"))}),
            )
        },
    ];
    let mut deps = json!({"spawn":[],"pending":["spawn"]});
    if fail_sibling {
        steps.push(operation(
            "sibling",
            "aixand.agent.inspect",
            json!({"agent":reference("spawn","agent")}),
        ));
        deps["sibling"] = json!(["spawn"]);
    }
    if notify {
        steps.push(operation(
            "notice",
            "carrier.human.deliver",
            json!({"title":literal(json!("Result")), "value":literal(json!("done"))}),
        ));
        deps["notice"] = json!(["pending", "sibling"]);
    }
    submission(json!(steps), deps, literal(json!(true)))
}

#[tokio::test]
async fn only_a_dropped_mutation_holds_the_sibling_failure_notice() {
    for read_only in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let closed = Arc::new(AtomicBool::new(false));
        let engine = session_engine(&closed, None)
            .with_suite_socket(root.path().join("unavailable.sock"))
            .unwrap();
        let error = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            engine.execute_journaled(
                interrupted_graph(read_only, true, true),
                Arc::new(|_| {}),
                CancellationToken::new(),
                journal(),
            ),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert!(closed.load(Ordering::SeqCst));
        assert_eq!(error.code, "inspection_failed");
        assert_eq!(error.cleanup_errors.len(), 1, "{error:?}");
        let cleanup = &error.cleanup_errors[0];
        // The unavailable endpoint returns a delivery error only for a read.
        assert_eq!(
            cleanup.invocation_id.as_deref(),
            (!read_only).then_some("pending"),
            "{error:?}"
        );
        if !read_only {
            assert_eq!(cleanup.code, "effect_uncertain");
            assert_eq!(cleanup.operation.as_ref().unwrap().id, "aixand.agent.send");
        }
    }
}

#[tokio::test]
async fn dropped_sdk_write_survives_failure_or_cancellation_and_restart() {
    use job_runner::{
        Service,
        model::{Job, JobState, Request},
    };
    use std::time::Duration;

    for cancel in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let closed = Arc::new(AtomicBool::new(false));
        let dispatched = Arc::new(tokio::sync::Notify::new());
        let engine = Arc::new(session_engine_with_signal(
            &closed,
            None,
            dispatched.clone(),
        ));
        let mut plan = interrupted_graph(false, !cancel, false);
        plan.workflow["version"] = json!(2);
        let ids: Vec<_> = plan.workflow["dependencies"]
            .as_object()
            .unwrap()
            .keys()
            .cloned()
            .collect();
        plan.workflow["groups"] = json!({"agent":ids});
        let home = root.path().join("runner");
        let service = Service::open(&home, engine.clone()).unwrap();
        let submit = || Request::Submit {
            submission: plan.clone(),
        };
        let id = service.handle(submit()).await.unwrap()["job"]["id"]
            .as_str()
            .unwrap()
            .to_owned();
        let shutdown = CancellationToken::new();
        let task = tokio::spawn(service.clone().serve(shutdown.clone()));
        let job = tokio::time::timeout(Duration::from_secs(10), async {
            if cancel {
                dispatched.notified().await;
                service
                    .handle(Request::Cancel { id: id.clone() })
                    .await
                    .unwrap();
            }
            loop {
                let job: Job = serde_json::from_value(
                    service
                        .handle(Request::Inspect { id: id.clone() })
                        .await
                        .unwrap(),
                )
                .unwrap();
                if job.state.settled() {
                    break job;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        shutdown.cancel();
        task.await.unwrap().unwrap();
        drop(service);
        assert!(closed.load(Ordering::SeqCst));
        assert_eq!(job.state, JobState::Uncertain, "{:?}", job.error);
        let error = job.error.unwrap();
        assert_eq!(
            error["code"],
            if cancel {
                "cancelled"
            } else {
                "inspection_failed"
            }
        );
        assert_eq!(error["cleanup_errors"][0]["invocation_id"], "pending");
        let reopened = Service::open(&home, engine).unwrap();
        let plan = reopened
            .handle(Request::Plan { id: id.clone() })
            .await
            .unwrap();
        assert_eq!(plan["operations"]["pending"], "uncertain", "{plan}");
        if !cancel {
            assert_eq!(plan["operations"]["sibling"], "failed");
        }
        let duplicate = reopened.handle(submit()).await.unwrap();
        assert_eq!(duplicate["job"]["id"], id);
        assert_eq!(duplicate["job"]["state"], "uncertain");
        assert_eq!(duplicate["job"]["attempt_id"], json!(job.attempt_id));
    }
}

#[tokio::test]
async fn unknown_sdk_write_holds_the_job_and_suppresses_failure_delivery() {
    use job_runner::{
        Service,
        model::{Job, JobState, Request},
    };
    use std::time::Duration;

    for (certainty, expected, notify) in [
        ("known_absent", JobState::Failed, false),
        ("unknown", JobState::Uncertain, false),
        ("unknown", JobState::Uncertain, true),
        ("known_absent", JobState::Failed, true),
    ] {
        let root = tempfile::tempdir().unwrap();
        let closed = Arc::new(AtomicBool::new(false));
        let engine = session_engine(&closed, Some(certainty))
            .with_suite_socket(root.path().join("unavailable.sock"))
            .unwrap();
        let mut steps = vec![
            operation("spawn", "aixand.agents.spawn", json!({})),
            operation(
                "send",
                "aixand.agent.send",
                json!({
                    "agent":reference("spawn","agent"),"text":literal(json!("Audit"))
                }),
            ),
        ];
        let mut deps = json!({"spawn":[],"send":["spawn"]});
        if notify {
            steps.push(operation(
                "notice",
                "carrier.human.deliver",
                json!({
                    "title":literal(json!("Result")), "value":literal(json!("done"))
                }),
            ));
            deps["notice"] = json!(["send"]);
        }
        let mut plan = submission(json!(steps), deps, literal(json!(true)));
        if notify {
            // Run past preflight with an unavailable notice endpoint. Only a
            // confirmed failure should attempt delivery and collect its error.
            let error = engine
                .execute_journaled(plan, Arc::new(|_| {}), CancellationToken::new(), journal())
                .await
                .unwrap_err();
            assert!(closed.load(Ordering::SeqCst));
            assert_eq!(error.code, "UndercurrentError");
            assert_eq!(
                error.cleanup_errors.len(),
                usize::from(certainty == "known_absent")
            );
            continue;
        }
        plan.workflow["version"] = json!(2);
        plan.workflow["groups"] = json!({"agent":["spawn","send"]});
        let service = Service::open(root.path().join("runner"), Arc::new(engine)).unwrap();
        let submit = || Request::Submit {
            submission: plan.clone(),
        };
        let id = service.handle(submit()).await.unwrap()["job"]["id"]
            .as_str()
            .unwrap()
            .to_owned();
        let shutdown = CancellationToken::new();
        let task = tokio::spawn(service.clone().serve(shutdown.clone()));
        let job = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let job: Job = serde_json::from_value(
                    service
                        .handle(Request::Inspect { id: id.clone() })
                        .await
                        .unwrap(),
                )
                .unwrap();
                if job.state.settled() {
                    break job;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        shutdown.cancel();
        task.await.unwrap().unwrap();
        assert!(closed.load(Ordering::SeqCst));
        assert_eq!(job.state, expected, "{:?}", job.error);
        let error = job.error.unwrap();
        assert_eq!(error["code"], "UndercurrentError");
        assert_eq!(error["details"]["effect_certainty"], certainty);
        let snapshot = service
            .handle(Request::Plan { id: id.clone() })
            .await
            .unwrap();
        assert_eq!(
            snapshot["operations"]["send"],
            json!(expected),
            "{snapshot}"
        );
        let duplicate = service.handle(submit()).await.unwrap();
        assert_eq!(duplicate["job"]["id"], id);
        assert_eq!(duplicate["job"]["attempt_id"], json!(job.attempt_id));
    }
}

#[tokio::test]
async fn spawn_send_wait_keep_opaque_handles_in_one_scope_until_the_graph_finishes() {
    let closed = Arc::new(AtomicBool::new(false));
    let engine = session_engine(&closed, None);
    let plan = submission(
        json!([
            operation("spawn", "aixand.agents.spawn", json!({})),
            operation(
                "send",
                "aixand.agent.send",
                json!({"agent":reference("spawn","agent"),"text":literal(json!("Audit"))})
            ),
            operation(
                "wait",
                "aixand.agent.wait",
                json!({"agent":reference("spawn","agent"),"after":reference("send","receipt")})
            ),
            operation(
                "collector",
                "workflow.value",
                json!({"value":reference("wait","observation")})
            ),
        ]),
        json!({"spawn":[],"send":["spawn"],"wait":["send"],"collector":["wait"]}),
        reference("collector", "value"),
    );
    assert!(!engine.resumable(&plan)); // live SDK handles cannot be replayed after a crash
    engine.preflight(&plan).await.unwrap();
    assert!(!closed.load(Ordering::SeqCst));
    let result = engine
        .execute_journaled(plan, Arc::new(|_| {}), CancellationToken::new(), journal())
        .await
        .unwrap();
    assert_eq!(result["result"]["session_id"], "owned-session");
    assert!(closed.load(Ordering::SeqCst));
}

#[tokio::test]
async fn missing_dependency_paths_are_rejected_before_effects_and_json_outputs_restore_without_replay()
 {
    let engine = IrEngine::verifier().unwrap();
    let mut plan = submission(
        json!([
            operation(
                "first",
                "workflow.value",
                json!({"value":literal(json!("saved"))})
            ),
            operation(
                "second",
                "workflow.value",
                json!({"value":reference("first","value")})
            ),
        ]),
        json!({"first":[],"second":[]}),
        reference("second", "value"),
    );
    assert_eq!(engine.preflight(&plan).await.unwrap_err().code, "graph");
    plan.workflow["dependencies"]["second"] = json!(["first"]);
    engine.preflight(&plan).await.unwrap();
    let events = Arc::new(Mutex::new(Vec::new()));
    let sink = events.clone();
    let mut saved = journal();
    saved.checkpoint = json!({"published":{"first":{"value":"saved"}}});
    let result = engine
        .execute_journaled(
            plan,
            Arc::new(move |event| sink.lock().unwrap().push(event)),
            CancellationToken::new(),
            saved,
        )
        .await
        .unwrap();
    assert_eq!(result["result"], "saved");
    assert!(
        !events
            .lock()
            .unwrap()
            .iter()
            .any(|event| event["event"] == "started" && event["invocation"] == "first")
    );
}
