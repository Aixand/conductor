use crate::{Error, Result, Submission, admission::JobPolicy, model::digest};
use aixand_ir::{
    AIXAND_CATALOG, CatalogRegistry, VERIFIER_CATALOG, Workflow, parse_catalog, parse_workflow,
};
use aixand_ir_runner::{
    BindingRegistry, CleanupPolicy, Event, Failure, InvocationAdmission, Runner, Scope,
};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

pub type Observer = Arc<dyn Fn(Value) + Send + Sync>;
pub type CheckpointWriter = Arc<dyn Fn(&Value) -> Result<()> + Send + Sync>;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderWorkspace {
    project: String,
    provider: String,
    backend: Option<String>,
    environment: String,
    path_digest: String,
    directory_digest: String,
}

#[derive(Clone, Default)]
pub enum WorkspacePlacement {
    #[default]
    Unrestricted,
    Reviewed(Option<ProviderWorkspace>),
}

impl WorkspacePlacement {
    pub(crate) fn bind(&self, request: &mut Value) -> Result<()> {
        match self {
            Self::Unrestricted => Ok(()),
            Self::Reviewed(Some(workspace)) => {
                request["provider_workspace"] = serde_json::to_value(workspace)?;
                Ok(())
            }
            Self::Reviewed(None) => Err(Error::new(
                "effect_uncertain",
                "Reconcile the reviewed revision before launching in its new provider workspace",
            )),
        }
    }
}

/// A host-owned checkpoint. External effects must have stable identities before dispatch.
pub struct ExecutionJournal {
    pub job_id: String,
    pub attempt_id: Option<String>,
    pub checkpoint: Value,
    pub persist: CheckpointWriter,
    pub cancel_requested: Arc<dyn Fn() -> bool + Send + Sync>,
    pub control: Option<Arc<crate::plans::PlanControl>>,
    pub legacy_chat_control: Option<Arc<crate::plans::PlanControl>>,
    pub binding_admission: Option<Arc<dyn InvocationAdmission>>,
    pub policy: Option<Arc<JobPolicy>>,
    pub placement_policy: Option<Arc<JobPolicy>>,
    pub workspace_placement: WorkspacePlacement,
}

/// Embedders register executable bindings; portable requests cannot load code.
#[async_trait]
pub trait Engine: Send + Sync {
    fn fingerprint(&self) -> &str;
    fn capabilities(&self) -> Value {
        json!({})
    }
    fn supports_effect_admission(&self) -> bool {
        false
    }
    fn submission_fingerprint(&self, _submission: &Submission) -> &str {
        self.fingerprint()
    }
    async fn preflight(&self, submission: &Submission) -> Result<()>;
    async fn provider_workspace(
        &self,
        _submission: &Submission,
    ) -> Result<Option<ProviderWorkspace>> {
        Ok(None)
    }
    async fn qualify_token_meter(&self, _submission: &Submission, _binding: Value) {}
    async fn verify_output_handoff(&self, _handoff: Value) -> Result<()> {
        Err(Error::new(
            "unsupported",
            "This execution host cannot verify project report handoffs",
        ))
    }
    async fn preflight_template(&self, submission: &Submission) -> Result<()> {
        self.preflight(submission).await
    }
    async fn execute(
        &self,
        submission: Submission,
        observer: Observer,
        cancellation: CancellationToken,
    ) -> std::result::Result<Value, Failure>;

    fn resumable(&self, _submission: &Submission) -> bool {
        false
    }

    async fn execute_journaled(
        &self,
        submission: Submission,
        observer: Observer,
        cancellation: CancellationToken,
        _journal: ExecutionJournal,
    ) -> std::result::Result<Value, Failure> {
        self.execute(submission, observer, cancellation).await
    }
}

// SDK handles cannot be reattached by this host. A dropped future gives us
// no owner receipt, even after the resource scope has closed successfully.
// Chat and graph publication have their own owner reconciliation protocols.
fn retain_interrupted_writes(scope: &Scope, observer: &Observer, error: &mut Failure) {
    for interrupted in scope.interrupted_effects() {
        observer(json!({"event":"failed","failure":interrupted,"uncertain":true}));
        error.cleanup_errors.push(interrupted);
    }
}

fn ir_event(event: Event) -> Value {
    match event {
        Event::Prepared { warnings } => json!({"event":"prepared","warnings":warnings}),
        Event::Started {
            invocation,
            operation,
        } => json!({"event":"started","invocation":invocation,"operation":operation}),
        Event::Published { invocation } => json!({"event":"published","invocation":invocation}),
        Event::Failed { failure } => {
            json!({"event":"failed","failure":failure,"uncertain":failure.is_uncertain()})
        }
        Event::BranchEvaluated {
            invocation,
            result,
            selected,
        } => {
            json!({"event":"branch_evaluated","invocation":invocation,"result":result,"selected":selected})
        }
        Event::Completed => json!({"event":"completed"}),
    }
}

pub struct IrEngine {
    catalogs: CatalogRegistry,
    bindings: BindingRegistry,
    fingerprint: String,
    graph_fingerprint: String,
    graph_v2_fingerprint: String,
    suite_socket: std::path::PathBuf,
    #[cfg(feature = "sdk")]
    sdk: Option<aixand_ir_aixand::Config>,
}

impl IrEngine {
    pub fn verifier() -> Result<Self> {
        let catalogs = CatalogRegistry::new([
            parse_catalog(VERIFIER_CATALOG)?,
            parse_catalog(AIXAND_CATALOG)?,
            crate::graph::catalog()?,
        ])?;
        let mut bindings = BindingRegistry::default();
        aixand_ir_verifier::register(&mut bindings)?;
        Self::with_bindings(catalogs, bindings, "builtin-verifier-1")
    }

    /// `binding_version` must change when executable behavior changes incompatibly.
    pub fn with_bindings(
        catalogs: CatalogRegistry,
        bindings: BindingRegistry,
        binding_version: &str,
    ) -> Result<Self> {
        let all_contracts: Vec<_> = catalogs.definitions().map(|d| d.as_ref()).collect();
        let contracts: Vec<_> = all_contracts
            .iter()
            .filter(|definition| {
                ![
                    "workflow.value",
                    "workflow.text",
                    "aixand.project.chat",
                    "carrier.human.deliver",
                ]
                .contains(&definition.id.as_str())
            })
            .collect();
        let fingerprint = digest(
            &json!({"host":env!("CARGO_PKG_VERSION"),"bindings":binding_version,"contracts":contracts}),
        )?;
        let graph_fingerprint =
            digest(&json!({"legacy":fingerprint,"graph_bindings":1,"contracts":all_contracts}))?;
        let graph_v2_fingerprint = digest(&json!({"legacy":graph_fingerprint,"mutable_graph":2}))?;
        Ok(Self {
            catalogs,
            bindings,
            graph_fingerprint,
            graph_v2_fingerprint,
            fingerprint,
            suite_socket: crate::native::default_suite_socket(),
            #[cfg(feature = "sdk")]
            sdk: None,
        })
    }

    #[cfg(feature = "sdk")]
    pub fn with_sdk(config: aixand_ir_aixand::Config) -> Result<Self> {
        config
            .initialize_python()
            .map_err(|e| Error::new(&e.code, e.message))?;
        let mut engine = Self::verifier()?;
        engine.fingerprint = digest(&json!({"engine":engine.fingerprint,"sdk_config":config}))?;
        engine.graph_fingerprint =
            digest(&json!({"engine":engine.graph_fingerprint,"sdk_config":config}))?;
        engine.graph_v2_fingerprint =
            digest(&json!({"engine":engine.graph_v2_fingerprint,"sdk_config":config}))?;
        engine.sdk = Some(config);
        Ok(engine)
    }

    pub fn with_suite_socket(mut self, socket: std::path::PathBuf) -> Result<Self> {
        self.graph_fingerprint =
            digest(&json!({"engine":self.graph_fingerprint,"suite_socket":socket}))?;
        self.graph_v2_fingerprint =
            digest(&json!({"engine":self.graph_v2_fingerprint,"suite_socket":socket}))?;
        self.suite_socket = socket;
        Ok(self)
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Keep the existing operation signature explicit"
    )]
    async fn prepare(
        &self,
        workflow: &Workflow,
        _observer: Option<Observer>,
        effects: Option<Arc<crate::graph::Effects>>,
        agent_context: &Value,
        job_id: Option<&str>,
        _all_bindings: bool,
        _placement_policy: Option<Arc<JobPolicy>>,
    ) -> std::result::Result<(Runner, Scope), Failure> {
        let scope = Scope::new(CleanupPolicy::StopOwned);
        #[allow(unused_mut)]
        let mut bindings = self.bindings.clone();
        if let Some(effects) = effects {
            crate::graph::install(&self.catalogs, &mut bindings, effects)
                .map_err(|error| Failure::new(&error.code, error.message))?;
        }
        #[cfg(feature = "sdk")]
        if (_all_bindings
            || workflow.body.operations().iter().any(|step| {
                step.identity()
                    .is_some_and(|op| op.id.starts_with("aixand."))
            }))
            && let Some(config) = &self.sdk
        {
            let mut labels = json!({"orchestrator":"runner"});
            if let Some(job_id) = job_id {
                labels["runner.job_id"] = json!(job_id);
            }
            if let Some(name) = &workflow.name
                && name.len() <= 256
                && !name.chars().any(char::is_control)
            {
                labels["workflow.name"] = json!(name);
            }
            let config = config.with_context(agent_context)?;
            if let Some(job_id) = job_id
                && config
                    .connection
                    .get("labels")
                    .and_then(|v| v.get("workflow.run_id"))
                    .is_none()
            {
                labels["workflow.run_id"] = json!(job_id);
            }
            if config
                .connection
                .get("labels")
                .and_then(|v| v.get("workflow.name"))
                .is_some()
            {
                labels
                    .as_object_mut()
                    .expect("label map")
                    .remove("workflow.name");
            }
            let config = config.with_context(&json!({"labels":labels}))?;
            let config = if config
                .connection
                .get("labels")
                .and_then(|v| v.get("app"))
                .is_none()
            {
                config.with_context(&json!({"labels":{"app":"runner"}}))?
            } else {
                config
            };
            let session_observer =
                _observer.map(|observer| -> aixand_ir_aixand::AgentSessionObserver {
                    Arc::new(move |session| {
                        observer(
                            json!({"event":"agent_session", "invocation":session.invocation,
                            "run_id":session.run_id, "session_id":session.session_id,
                            "provider":session.provider}),
                        );
                    })
                });
            let installed = match (_placement_policy, session_observer) {
                (Some(placement), observer) => aixand_ir_aixand::install_with_spawn_admission(
                    &scope,
                    &mut bindings,
                    config,
                    observer,
                    placement,
                ),
                (None, Some(observer)) => aixand_ir_aixand::install_with_session_observer(
                    &scope,
                    &mut bindings,
                    config,
                    observer,
                ),
                (None, None) => aixand_ir_aixand::install(&scope, &mut bindings, config),
            };
            if let Err(mut error) = installed {
                if let Err(cleanup) = scope.close().await {
                    error.cleanup_errors.push(cleanup);
                }
                return Err(error);
            }
        }
        let _ = workflow;
        let _ = (agent_context, job_id);
        Ok((Runner::new(self.catalogs.clone(), bindings), scope))
    }

    async fn refresh_failed_chat_ack(
        &self,
        journal: &ExecutionJournal,
        failure: &Failure,
    ) -> std::result::Result<(), Failure> {
        let (Some(control), Some(attempt), Some(step)) = (
            &journal.control,
            journal.attempt_id.as_deref(),
            failure.invocation_id.as_deref(),
        ) else {
            return Ok(());
        };
        let saved = &journal.checkpoint["failed_chat_acks"][step];
        if failure.code != "task_failed" || saved.is_null() || saved["attempt_id"] == attempt {
            return Ok(());
        }
        let report = &journal.checkpoint["graph_reports"][step];
        let Some(binding) = crate::graph::report_binding(&journal.job_id, step, report)? else {
            // Legacy boolean acknowledgments cannot prove a prior attempt's
            // exact report. Do not issue a new compensation receipt for one.
            return Ok(());
        };
        let uncertain = |error: Error| Failure::new("effect_uncertain", error.message);
        let task = report["task_id"].as_str().unwrap_or_default();
        if report["state"] != "failed"
            || saved["owner_task_id"] != task
            || saved["report_digest"] != crate::model::digest(report).map_err(uncertain)?
        {
            return Err(Failure::new(
                "effect_uncertain",
                "The retained failed assignment changed",
            ));
        }
        let acknowledgment = crate::graph::rpc(
            &self.suite_socket,
            "ack_result",
            crate::graph::report_ack_request(&journal.job_id, step, Some(&binding)),
        )
        .await
        .map_err(uncertain)?;
        crate::graph::verify_report_ack(Some(&binding), &acknowledgment)?;
        control
            .record_failed_chat_ack(step, task)
            .map_err(uncertain)
    }

    async fn finish_graph_failure(
        &self,
        graph: &crate::graph::Graph,
        journal: &mut ExecutionJournal,
        mut failure: Failure,
        observer: &Observer,
        cancellation: &CancellationToken,
    ) -> Failure {
        let job = &journal.job_id;
        for step in graph.workflow.body.operations().into_iter().filter(|step| {
            step.identity()
                .is_some_and(|op| op.id == "aixand.project.chat")
        }) {
            if journal.checkpoint["published"].get(step.id()).is_some() {
                continue;
            }
            let stopped = crate::graph::cancel_chat(
                &self.suite_socket,
                job,
                step.id(),
                &journal.checkpoint["graph_reports"][step.id()],
            )
            .await;
            let recorded = stopped.and_then(|receipt| {
                let Some(receipt) = receipt else {
                    return Ok(());
                };
                if let Some(control) = &journal.control {
                    return control.record_graph_report(step.id(), &receipt);
                }
                crate::graph::retain_report(&mut journal.checkpoint, step.id(), &receipt);
                (journal.persist)(&journal.checkpoint)
            });
            if let Err(error) = recorded {
                failure
                    .cleanup_errors
                    .push(Failure::new("effect_uncertain", error.message));
            }
        }
        if cancellation.is_cancelled() && (journal.cancel_requested)() {
            if let Some(control) = journal
                .control
                .as_ref()
                .or(journal.legacy_chat_control.as_ref())
                && let Err(error) = control
                    .reconcile_cancelled_publication(&self.suite_socket)
                    .await
            {
                failure.cleanup_errors.push(error);
            }
            return failure;
        }
        // A failure notice is itself a dependent effect. Reconcile every
        // outstanding sibling before authorizing delivery or compensation.
        if failure.is_uncertain() || !failure.cleanup_errors.is_empty() {
            return failure;
        }
        if !cancellation.is_cancelled()
            && let Err(error) = self.refresh_failed_chat_ack(journal, &failure).await
        {
            failure.cleanup_errors.push(error);
            return failure;
        }
        if failure.code == "carrier_publication_denied"
            && failure.operation.as_ref().is_some_and(|operation| {
                operation.id == crate::failed_effect::GRAPH_DELIVERY_OPERATION
            })
            && let Some(invocation) = failure.invocation_id.as_deref()
        {
            match crate::failed_effect::confirm_publication_refusal(
                &self.suite_socket,
                "graph_publication_refusal",
                journal,
                invocation,
                false,
                &failure,
            )
            .await
            {
                Ok(Some(proof)) => {
                    if let Some(details) = &mut failure.details {
                        details["_publication_refusal"] = proof;
                    }
                }
                Ok(None) => (),
                Err(error) => return error,
            }
        }
        if graph.has_delivery()
            && !matches!(
                failure.code.as_str(),
                "cancelled" | "carrier_publication_denied"
            )
        {
            let invocation = crate::failed_effect::FAILURE_NOTICE_INVOCATION;
            let args = json!({"job_id":job,"context":graph.context,"title":graph.workflow.name,"value":format!("Workflow could not finish: {}", failure.message),"failed":true});
            if let Some(policy) = &journal.policy
                && let Err(denied) = policy
                    .wait_for_effect(
                        "runner.graph.publish",
                        invocation,
                        &args,
                        crate::graph::effect_facts(&args, invocation, 1),
                        cancellation,
                        false,
                    )
                    .await
            {
                if denied.code == "cancelled" {
                    if (journal.cancel_requested)() {
                        return denied;
                    }
                    if graph.resumable() {
                        return Failure::new(
                            "suspended",
                            "Workflow suspended before its failure delivery",
                        );
                    }
                }
                let mut details = failure
                    .details
                    .take()
                    .map(|details| *details)
                    .unwrap_or(json!({}));
                if !details.is_object() {
                    details = json!({"cause":details});
                }
                details["failure_delivery"] = json!({"code":denied.code,"details":denied.details});
                return failure.with_details(details);
            }
            let mut dispatch = args;
            if graph.context.suite_route.is_some() {
                dispatch["report_provenance"] = json!({"attempts": {}, "reports": []});
            }
            if let Err(error) = crate::graph::publish(
                &self.suite_socket,
                dispatch,
                invocation,
                observer,
                cancellation,
                None,
                journal
                    .control
                    .as_deref()
                    .or(journal.legacy_chat_control.as_deref()),
            )
            .await
            {
                if error.code == "cancelled" {
                    if (journal.cancel_requested)() {
                        return error;
                    }
                    if graph.resumable() {
                        return Failure::new(
                            "suspended",
                            "Workflow suspended before its failure delivery",
                        );
                    }
                }
                if error.code == "carrier_publication_denied" {
                    let proof = crate::failed_effect::confirm_publication_refusal(
                        &self.suite_socket,
                        "graph_publication_refusal",
                        journal,
                        invocation,
                        true,
                        &error,
                    )
                    .await;
                    crate::failed_effect::note_failure_notice_refusal(
                        &mut failure,
                        &error.code,
                        error.details,
                        proof,
                    );
                } else {
                    failure.cleanup_errors.push(error);
                }
            }
        }
        failure
    }

    async fn execute_ir(
        &self,
        submission: Submission,
        observer: Observer,
        cancellation: CancellationToken,
        job_id: Option<&str>,
        admission: Option<Arc<dyn InvocationAdmission>>,
        placement_policy: Option<Arc<JobPolicy>>,
    ) -> std::result::Result<Value, Failure> {
        let workflow = parse_workflow(&submission.workflow.to_string())?;
        let (runner, scope) = self
            .prepare(
                &workflow,
                Some(observer.clone()),
                None,
                submission
                    .metadata
                    .get("agent_context")
                    .unwrap_or(&json!({})),
                job_id,
                false,
                placement_policy,
            )
            .await?;
        let notify = observer.clone();
        let mut result = runner
            .with_admission(admission)
            .with_observer(move |event| notify(ir_event(event)))
            .run_scoped_json(&workflow, submission.inputs, scope.clone(), cancellation)
            .await;
        if let Err(error) = &mut result {
            retain_interrupted_writes(&scope, &observer, error);
        }
        result
    }
}

#[async_trait]
impl Engine for IrEngine {
    async fn verify_output_handoff(&self, handoff: Value) -> Result<()> {
        const OP: &str = "graph_verify_output_handoff";
        const FRAME_BYTES: usize = 1024 * 1024;
        let fits = |args: &Value| -> Result<bool> {
            Ok(serde_json::to_vec(&json!({"op":OP,"args":args}))?.len() < FRAME_BYTES)
        };
        let verify = |args: Value| async move {
            let binding = args["binding"].clone();
            let receipt = crate::graph::rpc(&self.suite_socket, OP, args).await?;
            if receipt["verified"] != true || receipt["binding"] != binding {
                return Err(Error::new(
                    "suite_unavailable",
                    "Suite did not confirm the exact workflow output handoff",
                ));
            }
            Ok(())
        };
        if fits(&handoff)? {
            return verify(handoff).await;
        }
        let proof: crate::graph::ReportProof = serde_json::from_value(handoff["proof"].clone())?;
        for (index, (inputs, proof)) in proof
            .handoff_batches(&handoff["inputs"])?
            .into_iter()
            .enumerate()
        {
            let binding = digest(&json!([handoff["binding"], index, &inputs, &proof]))?;
            let batch = json!({
                "job_id": handoff["job_id"], "context": {"suiteRoute":handoff["context"]["suiteRoute"]},
                "inputs":inputs, "proof":proof, "binding":binding,
            });
            if !fits(&batch)? {
                return Err(Error::new(
                    "result_limit",
                    "The report verification batch exceeds the Suite frame limit",
                ));
            }
            verify(batch).await?;
        }
        Ok(())
    }
    fn fingerprint(&self) -> &str {
        &self.fingerprint
    }
    fn supports_effect_admission(&self) -> bool {
        true
    }
    fn submission_fingerprint(&self, submission: &Submission) -> &str {
        if submission.workflow["format"] == crate::graph::FORMAT {
            if submission.workflow["version"] == 2 {
                &self.graph_v2_fingerprint
            } else {
                &self.graph_fingerprint
            }
        } else {
            &self.fingerprint
        }
    }
    fn capabilities(&self) -> Value {
        json!({"workflow_graphs":[1,2],"workflow_amendments":[2],"workflow_continuations":[1],"workflow_edits_adoption":[1],"workflow_binding_retry":[1],"resource_capture_policies":["stage","workflow"]})
    }
    async fn provider_workspace(
        &self,
        submission: &Submission,
    ) -> Result<Option<ProviderWorkspace>> {
        if submission.workflow["format"] != crate::graph::FORMAT {
            return Ok(None);
        }
        let graph = crate::graph::Graph::parse(&submission.workflow)?;
        if !graph.has_chats() {
            return Ok(None);
        }
        let workspace = crate::graph::rpc(
            &self.suite_socket,
            "provider_workspace",
            json!({"context":graph.context}),
        )
        .await?;
        Ok(Some(serde_json::from_value(workspace)?))
    }
    async fn qualify_token_meter(&self, submission: &Submission, binding: Value) {
        if submission.workflow["format"] == crate::graph::FORMAT
            && let Ok(graph) = crate::graph::Graph::parse(&submission.workflow)
            && graph.token_meterable()
        {
            if !graph.retry_policies.is_empty()
                && !crate::graph::rpc(&self.suite_socket, "graph_retry_support", json!({}))
                    .await
                    .is_ok_and(|capabilities| {
                        crate::graph::Graph::supports_metered_retries(&capabilities)
                    })
            {
                return;
            }
            // Sentinel uses the reporter's positive registration. Non-enforced projects
            // can still use an older effect host or a route without a meter.
            let _ = crate::graph::rpc(
                &self.suite_socket,
                "graph_qualify_token_meter",
                json!({"context": graph.context, "binding": binding}),
            )
            .await;
        }
    }
    fn resumable(&self, submission: &Submission) -> bool {
        submission.workflow["format"] == crate::graph::FORMAT
            && crate::graph::Graph::parse(&submission.workflow).is_ok_and(|graph| graph.resumable())
    }
    async fn execute_journaled(
        &self,
        submission: Submission,
        observer: Observer,
        cancellation: CancellationToken,
        mut journal: ExecutionJournal,
    ) -> std::result::Result<Value, Failure> {
        if submission.workflow["format"] != crate::graph::FORMAT {
            return self
                .execute_ir(
                    submission,
                    observer,
                    cancellation,
                    Some(&journal.job_id),
                    journal.binding_admission.or_else(|| {
                        journal
                            .policy
                            .map(|gate| -> Arc<dyn InvocationAdmission> { gate })
                    }),
                    journal.placement_policy,
                )
                .await;
        }
        let graph = crate::graph::Graph::parse(&submission.workflow)
            .map_err(|error| Failure::new(&error.code, error.message))?;
        let resumable = graph.resumable();
        if resumable && let Some(failure) = journal.checkpoint.get("graph_failure") {
            let failure = serde_json::from_value(failure.clone())
                .map_err(|_| Failure::new("effect_uncertain", "Saved graph failure is invalid"))?;
            return Err(self
                .finish_graph_failure(&graph, &mut journal, failure, &observer, &cancellation)
                .await);
        }
        let restored = if resumable {
            journal
                .checkpoint
                .get("published")
                .cloned()
                .unwrap_or(json!({}))
        } else {
            json!({})
        };
        let restored_reports = journal
            .checkpoint
            .get("graph_reports")
            .cloned()
            .unwrap_or(json!({}));
        let imported = crate::graph::input_provenance(&journal.checkpoint)
            .map_err(|error| Failure::new(&error.code, error.message))?;
        let checkpoint = Arc::new(std::sync::Mutex::new(std::mem::take(
            &mut journal.checkpoint,
        )));
        let report_checkpoint = checkpoint.clone();
        let report_writer = journal.persist.clone();
        let report_control = journal.control.clone();
        let read_control = journal.control.clone();
        let read_checkpoint = checkpoint.clone();
        let reports = crate::graph::GraphReports {
            restored: restored_reports,
            imported,
            read_attempts: Arc::new(move |stages| {
                if let Some(control) = &read_control {
                    return control.report_attempts(stages);
                }
                let checkpoint = read_checkpoint
                    .lock()
                    .map_err(|_| Error::new("checkpoint", "Checkpoint lock failed"))?;
                crate::graph::report_attempts(&checkpoint, stages)
            }),
            persist: Arc::new(move |id, report| {
                if let Some(control) = &report_control {
                    return control.record_graph_report(id, report);
                }
                let mut checkpoint = report_checkpoint
                    .lock()
                    .map_err(|_| Error::new("checkpoint", "Checkpoint lock failed"))?;
                crate::graph::retain_report(&mut checkpoint, id, report);
                report_writer(&checkpoint)
            }),
        };
        let effects = Arc::new(crate::graph::Effects {
            job_id: journal.job_id.clone(),
            context: graph.context.clone(),
            observer: observer.clone(),
            socket: self.suite_socket.clone(),
            agent_context: submission
                .metadata
                .get("agent_context")
                .cloned()
                .unwrap_or(json!({})),
            control: journal.control.clone(),
            legacy_chat_control: journal.legacy_chat_control.clone(),
            workflow: journal.control.is_none().then(|| graph.workflow.clone()),
            reports: Some(reports),
            policy: journal.policy.clone(),
            placement_policy: journal.placement_policy.clone(),
            workspace_placement: journal.workspace_placement.clone(),
        });
        let (runner, scope) = self
            .prepare(
                &graph.workflow,
                Some(observer.clone()),
                Some(effects),
                submission
                    .metadata
                    .get("agent_context")
                    .unwrap_or(&json!({})),
                Some(&journal.job_id),
                graph.version == 2,
                journal.placement_policy.clone(),
            )
            .await?;
        let notify = observer.clone();
        let runner = runner
            .with_admission(journal.binding_admission.clone().or_else(|| {
                journal
                    .policy
                    .clone()
                    .map(|gate| -> Arc<dyn InvocationAdmission> { gate })
            }))
            .with_observer(move |event| notify(ir_event(event)));
        let saved = checkpoint.clone();
        let persist = journal.persist.clone();
        let publish = Arc::new(move |id: &str, outputs: &Value| {
            if resumable {
                let mut value = saved
                    .lock()
                    .map_err(|_| Failure::new("checkpoint", "Checkpoint lock failed"))?;
                crate::graph::record_publication(&mut value, id, outputs);
                persist(&value).map_err(|error| Failure::new(&error.code, error.message))?;
            }
            Ok(())
        });
        let mut result = if let Some(control) = journal.control.clone() {
            runner
                .run_graph_controlled(
                    submission.inputs,
                    &scope,
                    cancellation.clone(),
                    restored,
                    control,
                )
                .await
        } else {
            runner
                .run_graph_json(
                    &graph.workflow,
                    submission.inputs,
                    &graph.dependencies,
                    &scope,
                    cancellation.clone(),
                    restored,
                    publish,
                )
                .await
        };
        if let Err(cleanup) = scope.close().await {
            match &mut result {
                Err(error) => error.cleanup_errors.push(cleanup),
                Ok(_) => result = Err(cleanup),
            }
        }
        if let Err(error) = &mut result {
            retain_interrupted_writes(&scope, &observer, error);
        }
        let current_graph = journal
            .control
            .as_ref()
            .map(|control| control.snapshot())
            .transpose()
            .map_err(|error| Failure::new(&error.code, error.message))?
            .map(|plan| crate::graph::Graph::parse(&plan.workflow))
            .transpose()
            .map_err(|error| Failure::new(&error.code, error.message))?
            .unwrap_or(graph);
        let graph = current_graph;
        if cancellation.is_cancelled() && !(journal.cancel_requested)() && graph.resumable() {
            if result
                .as_ref()
                .err()
                .is_some_and(|error| !error.cleanup_errors.is_empty())
            {
                return result;
            }
            return Err(Failure::new(
                "suspended",
                "Workflow suspended for service shutdown",
            ));
        }
        if cancellation.is_cancelled()
            && !(journal.cancel_requested)()
            && journal.control.is_some()
            && !graph.resumable()
        {
            return Err(Failure::new(
                "effect_uncertain",
                "SDK resources cannot be restored after service interruption",
            ));
        }
        let Err(error) = result else {
            return result;
        };
        if graph.resumable() && error.is_uncertain() {
            return Err(error);
        }
        if graph.resumable() && error.code != "cancelled" {
            let record = if let Some(control) = &journal.control {
                control.record_graph_failure(&error)
            } else {
                let mut checkpoint = checkpoint
                    .lock()
                    .map_err(|_| Failure::new("effect_uncertain", "Checkpoint lock failed"))?;
                checkpoint["graph_failure"] = serde_json::to_value(&error)
                    .map_err(|error| Failure::new("effect_uncertain", error.to_string()))?;
                (journal.persist)(&checkpoint)
            };
            record.map_err(|error| Failure::new("effect_uncertain", error.message))?;
        }
        // The running graph saved its reports after the initial checkpoint
        // was read. Cleanup must target the last accepted task for each step.
        if graph.has_chats() {
            journal.checkpoint = if let Some(control) = &journal.control {
                control
                    .graph_checkpoint()
                    .map_err(|error| Failure::new("effect_uncertain", error.message))?
            } else {
                std::mem::take(
                    &mut *checkpoint
                        .lock()
                        .map_err(|_| Failure::new("effect_uncertain", "Checkpoint lock failed"))?,
                )
            };
        }
        Err(self
            .finish_graph_failure(&graph, &mut journal, error, &observer, &cancellation)
            .await)
    }

    async fn preflight(&self, submission: &Submission) -> Result<()> {
        if submission.workflow["format"] == crate::graph::FORMAT {
            let graph = crate::graph::Graph::parse(&submission.workflow)?;
            let effects = Arc::new(crate::graph::Effects {
                job_id: String::new(),
                context: graph.context.clone(),
                observer: Arc::new(|_| {}),
                socket: self.suite_socket.clone(),
                agent_context: submission
                    .metadata
                    .get("agent_context")
                    .cloned()
                    .unwrap_or(json!({})),
                control: None,
                legacy_chat_control: None,
                workflow: None,
                reports: None,
                policy: None,
                placement_policy: None,
                workspace_placement: WorkspacePlacement::Unrestricted,
            });
            let (runner, scope) = self
                .prepare(
                    &graph.workflow,
                    None,
                    Some(effects),
                    submission
                        .metadata
                        .get("agent_context")
                        .unwrap_or(&json!({})),
                    None,
                    graph.version == 2,
                    None,
                )
                .await?;
            let result = runner
                .preflight_json(&graph.workflow, &submission.inputs, &scope)
                .and_then(|_| runner.validate_graph(&graph.workflow, &graph.dependencies));
            let cleanup = scope.close().await;
            result?;
            cleanup?;
            crate::graph::validate(&graph, &self.suite_socket).await?;
            return Ok(());
        }
        let workflow = parse_workflow(&submission.workflow.to_string())?;
        let (runner, scope) = self
            .prepare(
                &workflow,
                None,
                None,
                submission
                    .metadata
                    .get("agent_context")
                    .unwrap_or(&json!({})),
                None,
                false,
                None,
            )
            .await?;
        let result = runner
            .preflight_json(&workflow, &submission.inputs, &scope)
            .map_err(Error::from);
        let cleanup = scope.close().await.map_err(Error::from);
        result.and(cleanup)
    }

    async fn preflight_template(&self, submission: &Submission) -> Result<()> {
        let (workflow, graph) = if submission.workflow["format"] == crate::graph::FORMAT {
            let graph = crate::graph::Graph::parse(&submission.workflow)?;
            (graph.workflow.clone(), Some(graph))
        } else {
            (parse_workflow(&submission.workflow.to_string())?, None)
        };
        let effects = graph.as_ref().map(|graph| {
            Arc::new(crate::graph::Effects {
                job_id: String::new(),
                context: graph.context.clone(),
                observer: Arc::new(|_| {}),
                socket: self.suite_socket.clone(),
                agent_context: submission
                    .metadata
                    .get("agent_context")
                    .cloned()
                    .unwrap_or(json!({})),
                control: None,
                legacy_chat_control: None,
                workflow: None,
                reports: None,
                policy: None,
                placement_policy: None,
                workspace_placement: WorkspacePlacement::Unrestricted,
            })
        });
        let (runner, scope) = self
            .prepare(
                &workflow,
                None,
                effects,
                submission
                    .metadata
                    .get("agent_context")
                    .unwrap_or(&json!({})),
                None,
                graph.as_ref().is_some_and(|g| g.version == 2),
                None,
            )
            .await?;
        let result = runner
            .preflight_template(&workflow, &scope)
            .and_then(|_| match &graph {
                Some(g) => runner.validate_graph(&workflow, &g.dependencies),
                None => Ok(()),
            });
        let cleanup = scope.close().await;
        result?;
        cleanup?;
        if let Some(graph) = graph {
            crate::graph::validate(&graph, &self.suite_socket).await?;
        }
        Ok(())
    }

    async fn execute(
        &self,
        submission: Submission,
        observer: Observer,
        cancellation: CancellationToken,
    ) -> std::result::Result<Value, Failure> {
        self.execute_ir(submission, observer, cancellation, None, None, None)
            .await
    }
}
