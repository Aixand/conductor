use crate::{
    Error, JobState, Result, Submission,
    composition::Composition,
    model::{EMERGENCY_CAPACITY_METADATA, RootBudgetContract, digest},
    store::{ContinuationReviewClosure, DispatchReviewUpdate, Store, event, get},
    workflow_control::ControlReview,
};
use aixand_ir::{Named, Opaque, Value as IrValue};
use aixand_ir_runner::{Failure, InvocationAdmission, InvocationContext};
pub(crate) use aixand_sentinel_client::valid_id;
use aixand_sentinel_client::{Method, RouteResponse, SentinelClient};
use async_trait::async_trait;
use rusqlite::{OptionalExtension, params};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    env,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio_util::sync::CancellationToken;

const RETRY_DELAY: Duration = Duration::from_secs(1);

pub(crate) const DISPATCH_REVIEW_OPERATIONS: [&str; 8] = [
    "runner.binding.invoke",
    "runner.chat.start",
    "runner.graph.chat.start",
    "runner.workflow.place",
    "runner.graph.worker.place",
    "runner.chat.worker.place",
    "runner.sdk.agent.place",
    "runner.subworkflow.admit",
];

pub struct AdmissionPolicy {
    client: SentinelClient,
    project: String,
    actor: String,
    scope: String,
    route: String,
    deferred: Mutex<Deferred>,
    effects: bool,
    child_budgets: bool,
    child_usage_estimate: Option<Value>,
    root_budgets: bool,
    root_usage_estimate: Option<Value>,
    workflow_controls: bool,
    workflow_reads: bool,
    placement: Option<String>,
    worker_route_max_age: Option<u16>,
    worker_tool_review: bool,
}

pub struct JobPolicy {
    policy: Arc<AdmissionPolicy>,
    store: Arc<Store>,
    job_id: String,
    attempt: Option<String>,
    binding: String,
    atoms: Mutex<Vec<Opaque>>,
}

#[derive(Default)]
struct Deferred {
    unavailable_until: Option<Instant>,
    approvals: HashMap<String, (Instant, Error)>,
}

#[derive(Deserialize)]
struct Decision {
    schema_version: u8,
    decision_id: String,
    effect: Effect,
    reason: String,
    approval_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum Effect {
    Allow,
    Deny,
    RequireApproval,
}

#[derive(Deserialize)]
struct Approval {
    approval_id: String,
    status: ApprovalState,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum ApprovalState {
    Pending,
    Approved,
    Redeemed,
    Rejected,
    Expired,
    Closed,
    Superseded,
}

#[derive(Deserialize)]
struct DispatchReviewClosure {
    job_id: String,
    decision_id: String,
}

#[derive(Deserialize)]
struct DispatchReviewFloor {
    job_id: String,
    decision_id: String,
    plan_revision: i64,
    dispatch_generation: i64,
    workflow_digest: Option<String>,
}

#[derive(Deserialize)]
struct ControlReviewClosure {
    #[serde(flatten)]
    review: ControlReview,
    conductor_scope: String,
    owner_route: String,
    decision_id: String,
}

#[derive(Deserialize)]
struct ContinuationReviewReceipt {
    #[serde(flatten)]
    target: ContinuationReviewClosure,
    decision_id: String,
}

pub(crate) struct Admission<'a> {
    pub operation: &'static str,
    pub parent_id: &'a str,
    pub key: &'a str,
    pub intent: &'a str,
    pub context: Value,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ApprovalUse {
    Effect,
    Control,
    Read,
    Placement,
}

fn configuration() -> Error {
    Error::new(
        "configuration",
        "Configure the Runner Sentinel origin, credential, project, actor, scope, and route",
    )
}

pub(crate) fn unavailable() -> Error {
    Error::new(
        "policy_unavailable",
        "Runner could not confirm a Sentinel admission decision",
    )
}

fn approval_pending(approval: &str) -> Error {
    let mut error = Error::new(
        "policy_approval_required",
        "Runner is waiting for Sentinel approval",
    );
    error.details = Some(json!({"approval_id": approval}));
    error
}

pub(crate) fn retryable(error: &Error) -> bool {
    matches!(
        error.code.as_str(),
        "policy_approval_required" | "policy_unavailable"
    )
}

impl JobPolicy {
    pub(crate) fn new(
        policy: Arc<AdmissionPolicy>,
        store: Arc<Store>,
        job: &crate::Job,
        submission: &Submission,
    ) -> Result<Self> {
        let binding = digest(&json!([
            &job.engine_digest,
            submission.metadata,
            submission.workflow.get("context"),
        ]))?;
        Ok(Self {
            policy,
            store,
            job_id: job.id.clone(),
            attempt: job.attempt_id.clone(),
            binding,
            atoms: Mutex::default(),
        })
    }

    async fn authorize_effect(
        &self,
        operation: &'static str,
        invocation: &str,
        intent: &str,
        mut context: Value,
        bound_by_deadline: bool,
    ) -> Result<()> {
        context["invocation_id"] = json!(invocation);
        let generation = context.get("dispatch_generation").cloned();
        let revision = context.get("plan_revision").cloned();
        let key = match (&revision, &generation) {
            (Some(revision), generation) => digest(&json!([
                &self.job_id,
                operation,
                invocation,
                revision,
                generation
            ]))?,
            (None, Some(generation)) => {
                digest(&json!([&self.job_id, operation, invocation, generation]))?
            }
            (None, None) => digest(&json!([&self.job_id, operation, invocation]))?,
        };
        // A pre-upgrade receipt can reconcile an already claimed handoff. A
        // pending dispatch needs the decision for its exact sealed retry plan.
        let key = if let Some(retry) = context.get("retry_policy") {
            if !bound_by_deadline && existing_effect(&*self.store.connection()?, &key, intent)? {
                return Ok(());
            }
            digest(&json!([key, retry]))?
        } else {
            key
        };
        if existing_effect(&*self.store.connection()?, &key, intent)? {
            return Ok(());
        }
        let decision = self
            .policy
            .authorize_with(
                &self.store,
                Admission {
                    operation,
                    parent_id: &self.job_id,
                    key: &key,
                    intent,
                    context,
                },
                ApprovalUse::Effect,
                bound_by_deadline,
            )
            .await?;
        let mut connection = self.store.connection()?;
        let tx = connection.transaction()?;
        if existing_effect(&tx, &key, intent)? {
            return Ok(());
        }
        let job = get(&tx, &self.job_id)?;
        if job.state != JobState::Running || job.cancel_requested {
            return Err(Error::new(
                "cancelled",
                "Runner stopped the job before effect admission",
            ));
        }
        tx.execute(
            "INSERT INTO runner_effect_admissions VALUES (?,?,?,?)",
            params![key, self.job_id, intent, decision],
        )?;
        let mut authorized = json!({
            "operation":operation,"invocation_id":invocation,"decision_id":decision,
        });
        if let Some(generation) = generation {
            authorized["dispatch_generation"] = generation;
        }
        if let Some(revision) = revision {
            authorized["plan_revision"] = revision;
        }
        event(&tx, &self.job_id, "policy_effect_authorized", &authorized)?;
        tx.commit()?;
        Ok(())
    }

    pub(crate) async fn authorize_native(
        &self,
        operation: &'static str,
        invocation: &str,
        request: &Value,
        facts: Value,
        bound_by_deadline: bool,
    ) -> Result<()> {
        self.authorize_effect(
            operation,
            invocation,
            &digest(&json!([self.binding, request]))?,
            facts,
            bound_by_deadline,
        )
        .await
    }

    pub(crate) async fn wait_for_effect(
        &self,
        effect: &'static str,
        invocation: &str,
        request: &Value,
        facts: Value,
        cancellation: &CancellationToken,
        bound_by_deadline: bool,
    ) -> std::result::Result<(), Failure> {
        let cancelled = || Failure::new("cancelled", "Effect cancelled before admission");
        loop {
            let result = tokio::select! {
                biased;
                _ = cancellation.cancelled() => return Err(cancelled()),
                result = self.authorize_native(effect, invocation, request, facts.clone(), bound_by_deadline) => result,
            };
            match result {
                Err(error) if retryable(&error) => (),
                outcome => return outcome.map_err(effect_failure),
            }
            tokio::select! {
                _ = cancellation.cancelled() => return Err(cancelled()),
                _ = tokio::time::sleep(RETRY_DELAY) => (),
            }
        }
    }

    fn input_fingerprint(&self, inputs: &Named<IrValue>) -> Result<(String, bool)> {
        if let Ok(json) = IrValue::Object(Arc::new(inputs.clone())).to_json() {
            return Ok((digest(&json!(["json", self.binding, json]))?, false));
        }
        let mut atoms = self
            .atoms
            .lock()
            .map_err(|_| Error::new("policy_scope", "Could not identify opaque inputs"))?;
        let values = inputs
            .iter()
            .map(|(name, value)| Ok((name.clone(), describe(value, &mut atoms)?)))
            .collect::<Result<serde_json::Map<String, Value>>>()?;
        Ok((
            digest(&json!(["opaque", self.binding, self.attempt, values]))?,
            true,
        ))
    }

    async fn authorize_binding(
        &self,
        context: &InvocationContext,
        inputs: &Named<IrValue>,
        dispatch: Option<crate::plans::BindingDispatch>,
        bound_by_deadline: bool,
    ) -> Result<()> {
        let (inputs, opaque) = self.input_fingerprint(inputs)?;
        let intent = digest(&json!([context.operation, inputs]))?;
        let mut facts = json!({"binding_id":context.operation.id,"binding_version":context.operation.version,"has_opaque_inputs":opaque});
        if let Some(dispatch) = dispatch {
            facts["plan_revision"] = json!(dispatch.revision);
            facts["dispatch_generation"] = json!(dispatch.generation);
        }
        self.authorize_effect(
            "runner.binding.invoke",
            &context.invocation_id,
            &intent,
            facts,
            bound_by_deadline,
        )
        .await
    }

    async fn wait_for_binding(
        &self,
        context: &InvocationContext,
        inputs: &Named<IrValue>,
        bound_by_deadline: bool,
    ) -> std::result::Result<(), Failure> {
        loop {
            match self
                .authorize_binding(context, inputs, None, bound_by_deadline)
                .await
            {
                Err(error) if retryable(&error) => tokio::time::sleep(RETRY_DELAY).await,
                result => return result.map_err(effect_failure),
            }
        }
    }
}

fn existing_effect(connection: &rusqlite::Connection, key: &str, intent: &str) -> Result<bool> {
    let retained: Option<String> = connection
        .query_row(
            "SELECT intent FROM runner_effect_admissions WHERE effect_key=?",
            [key],
            |row| row.get(0),
        )
        .optional()?;
    match retained {
        None => Ok(false),
        Some(prior) if prior == intent => Ok(true),
        Some(_) => Err(Error::new(
            "effect_uncertain",
            "The retained Sentinel admission identifies a different effect",
        )),
    }
}

fn describe(value: &IrValue, atoms: &mut Vec<Opaque>) -> Result<Value> {
    Ok(match value {
        IrValue::Opaque(atom) => {
            let index = match atoms.iter().position(|known| known.same_identity(atom)) {
                Some(index) => index,
                None => {
                    atoms.push(atom.clone());
                    atoms.len() - 1
                }
            };
            json!(["opaque", index, atom.type_id(), atom.version()])
        }
        IrValue::Array(items) => json!([
            "array",
            items
                .iter()
                .map(|item| describe(item, atoms))
                .collect::<Result<Vec<_>>>()?
        ]),
        IrValue::Object(fields) => json!([
            "object",
            fields
                .iter()
                .map(|(key, item)| Ok((key.clone(), describe(item, atoms)?)))
                .collect::<Result<serde_json::Map<String, Value>>>()?
        ]),
        _ => json!(["json", value.to_json()?]),
    })
}

#[async_trait]
impl InvocationAdmission for JobPolicy {
    async fn authorize(
        &self,
        context: &InvocationContext,
        inputs: &Named<IrValue>,
    ) -> std::result::Result<(), Failure> {
        self.wait_for_binding(context, inputs, false).await
    }
}

pub(crate) struct BindingAdmission {
    pub policy: Option<Arc<JobPolicy>>,
    pub budget_policy: Option<Arc<AdmissionPolicy>>,
    pub store: Arc<Store>,
    pub job_id: String,
    pub attempt: Option<String>,
    pub graph: bool,
    pub control: Option<Arc<crate::plans::PlanControl>>,
}

fn binding_needs_live_budget(operation: &str, graph: bool) -> bool {
    // These graph bindings already own their dispatch or restore accepted results.
    if graph
        && matches!(
            operation,
            "aixand.project.chat"
                | "carrier.human.deliver"
                | "workflow.value"
                | "workflow.text"
                | "verifier.verify"
        )
    {
        return false;
    }
    !matches!(
        operation,
        "aixand.agents.get"
            | "aixand.agent.wait"
            | "aixand.agent.inspect"
            | "aixand.agent.read_screen"
            | "aixand.agent.stop"
            | "aixand.messaging.mailbox"
            | "carrier.message.wait_for_reply"
            | "carrier.mailbox.wait"
            | "carrier.message.ack"
    )
}

impl BindingAdmission {
    fn check_current(&self) -> Result<()> {
        let connection = self.store.connection()?;
        let job = get(&connection, &self.job_id)?;
        if job.state != JobState::Running || job.cancel_requested || job.attempt_id != self.attempt
        {
            return Err(Error::new(
                "cancelled",
                "Runner stopped the job before binding dispatch",
            ));
        }
        crate::job_budget::check_workflow_deadline(&connection, &self.job_id, "binding dispatch")
    }

    async fn verify_budget(&self) -> Result<()> {
        crate::job_budget::verify_composition_budgets(
            self.budget_policy.as_deref(),
            &self.store,
            &self.job_id,
            true,
            "binding dispatch",
        )
        .await
    }

    async fn authorize_controlled(
        &self,
        control: &crate::plans::PlanControl,
        context: &InvocationContext,
        inputs: &Named<IrValue>,
    ) -> Result<()> {
        loop {
            if let Some(dispatch) = control.open_binding_dispatch()? {
                let admitted = async {
                    if let Some(policy) = &self.policy {
                        policy
                            .authorize_binding(context, inputs, Some(dispatch), true)
                            .await?;
                    }
                    self.verify_budget().await
                }
                .await;
                match admitted {
                    Ok(())
                        if control.claim_binding_dispatch(&context.invocation_id, dispatch)? =>
                    {
                        return Ok(());
                    }
                    Err(error)
                        if !retryable(&error)
                            && control.open_binding_dispatch()? == Some(dispatch) =>
                    {
                        return Err(error);
                    }
                    _ => (),
                }
            }
            tokio::time::sleep(RETRY_DELAY).await;
        }
    }
}

#[async_trait]
impl InvocationAdmission for BindingAdmission {
    async fn authorize(
        &self,
        context: &InvocationContext,
        inputs: &Named<IrValue>,
    ) -> std::result::Result<(), Failure> {
        if !binding_needs_live_budget(&context.operation.id, self.graph) {
            if let Some(policy) = &self.policy {
                policy.authorize(context, inputs).await?;
            }
            return Ok(());
        }

        let authorize = async {
            if let Some(control) = &self.control {
                return self
                    .authorize_controlled(control, context, inputs)
                    .await
                    .map_err(effect_failure);
            }
            if let Some(policy) = &self.policy {
                policy.wait_for_binding(context, inputs, true).await?;
            }
            loop {
                self.check_current().map_err(effect_failure)?;
                match self.verify_budget().await {
                    Err(error) if retryable(&error) => tokio::time::sleep(RETRY_DELAY).await,
                    result => {
                        result.map_err(effect_failure)?;
                        return self.check_current().map_err(effect_failure);
                    }
                }
            }
        };
        tokio::select! {
            biased;
            error = crate::job_budget::wait_for_workflow_deadline(&self.store, &self.job_id, "binding dispatch") => Err(effect_failure(error)),
            result = authorize => result,
        }
    }
}

pub(crate) fn effect_failure(error: Error) -> Failure {
    let mut failure = Failure::new(&error.code, error.message);
    failure.details = error.details.map(Box::new);
    failure
}

impl JobPolicy {
    pub(crate) fn worker_tool_review(&self) -> bool {
        self.policy.worker_tool_review
    }

    pub(crate) fn worker_route_max_age(&self) -> Option<u16> {
        self.policy.worker_route_max_age
    }

    pub(crate) async fn worker_start(
        &self,
        placement_operation: &str,
        invocation: &str,
        ordinal: u64,
        action: &str,
        mut body: Value,
    ) -> Result<()> {
        // This identity survives a fresh evaluation, closed socket or daemon restart.
        let identity = digest(&json!([
            self.store.budget_home()?,
            self.job_id,
            invocation,
            ordinal
        ]))?;
        body["scope"] = json!(self.policy.scope);
        body["route"] = json!(self.policy.route);
        let namespace = match placement_operation {
            "runner.graph.worker.place" => "graph",
            "runner.chat.worker.place" => "chat",
            _ => return Err(configuration()),
        };
        body["key"] = json!(format!("{namespace}:{}", &identity["sha256:".len()..]));
        let outcome: Value = self
            .policy
            .send(
                Method::POST,
                &format!("v1/conversation-provider-starts/{action}"),
                Some(body),
            )
            .await?;
        match (action, outcome["state"].as_str()) {
            ("reserve", Some("reserved"))
            | ("start", Some("started"))
            | ("unsubmitted", Some("unsubmitted")) => Ok(()),
            ("reserve", Some("waiting")) => Err(Error::new(
                "provider_start_waiting",
                "The verified worker route is at capacity",
            )),
            _ => Err(Error::new(
                "effect_uncertain",
                "Sentinel did not confirm the worker start receipt",
            )),
        }
    }

    pub(crate) async fn wait_for_worker_placement(
        &self,
        operation: &'static str,
        invocation: &str,
        input_digest: &str,
        facts: Value,
        check_live_budget: bool,
        cancellation: &CancellationToken,
    ) -> Result<String> {
        let placement = self.policy.placement().ok_or_else(|| {
            Error::new(
                "configuration",
                "Runner worker placement review is required",
            )
        })?;
        let home = self.store.budget_home()?;
        let control = crate::plans::PlanControl::new(
            self.store.clone(),
            self.job_id.clone(),
            self.attempt.clone(),
            cancellation.clone(),
        );
        loop {
            if check_live_budget {
                crate::job_budget::check_workflow_deadline(
                    &*self.store.connection()?,
                    &self.job_id,
                    "worker dispatch",
                )?;
            }
            let revision = control.snapshot()?;
            if let Some(generation) = control.open_dispatch_generation()? {
                let mut context = dispatch_facts(facts.clone(), Some(generation));
                context["invocation_id"] = json!(invocation);
                context["plan_revision"] = json!(revision.revision);
                context["workflow_digest"] = json!(digest(&revision.workflow)?);
                context["runner_placement"] = json!(placement);
                context["runner_home"] = json!(home);
                context["engine_digest"] = json!(revision.engine_digest);
                let intent = digest(&json!([operation, input_digest, &context]))?;
                let authorize = self.policy.authorize_placement(
                    &self.store,
                    Admission {
                        operation,
                        parent_id: &self.job_id,
                        key: invocation,
                        intent: &intent,
                        context,
                    },
                    check_live_budget,
                );
                let result = tokio::select! {
                    biased;
                    _ = cancellation.cancelled() => return Err(Error::new("cancelled", "Worker placement review cancelled")),
                    error = control.wait_for_deadline("worker dispatch"), if check_live_budget => return Err(error),
                    result = authorize => result,
                };
                let result = match result {
                    Ok(decision) if check_live_budget => {
                        crate::job_budget::verify_composition_budgets(
                            Some(&self.policy),
                            &self.store,
                            &self.job_id,
                            true,
                            "worker dispatch",
                        )
                        .await
                        .map(|()| decision)
                    }
                    result => result,
                };
                let connection = self.store.connection()?;
                if check_live_budget {
                    crate::job_budget::check_workflow_deadline(
                        &connection,
                        &self.job_id,
                        "worker dispatch",
                    )?;
                }
                if control.dispatch_generation(&connection)? == Some(generation)
                    && crate::plans::snapshot(&connection, &get(&connection, &self.job_id)?)?
                        .revision
                        == revision.revision
                {
                    match result {
                        Ok(decision) => {
                            let kind = if operation == "runner.sdk.agent.place" {
                                "policy_sdk_placement_authorized"
                            } else {
                                "policy_worker_placement_authorized"
                            };
                            let mut evidence = facts.clone();
                            evidence["operation"] = json!(operation);
                            evidence["decision_id"] = json!(decision);
                            evidence["plan_revision"] = json!(revision.revision);
                            evidence["invocation_id"] = json!(invocation);
                            event(&connection, &self.job_id, kind, &evidence)?;
                            return Ok(decision);
                        }
                        Err(error) if retryable(&error) => (),
                        Err(error) => return Err(error),
                    }
                }
            }
            tokio::select! {
                _ = cancellation.cancelled() => return Err(Error::new("cancelled", "Worker placement review cancelled")),
                _ = tokio::time::sleep(RETRY_DELAY) => (),
            }
        }
    }
}

#[cfg(feature = "sdk")]
#[async_trait]
impl aixand_ir_aixand::SpawnPlacementAdmission for JobPolicy {
    async fn authorize_spawn(
        &self,
        invocation: &InvocationContext,
        inputs: &Named<IrValue>,
        workspace: &Value,
    ) -> std::result::Result<(), Failure> {
        let (input_digest, _) = self.input_fingerprint(inputs).map_err(effect_failure)?;
        let intent =
            digest(&json!([invocation.operation, input_digest])).map_err(effect_failure)?;
        self.wait_for_worker_placement(
            "runner.sdk.agent.place",
            &invocation.invocation_id,
            &intent,
            json!({"provider_workspace":workspace}),
            true,
            &invocation.cancellation,
        )
        .await
        .map(|_| ())
        .map_err(effect_failure)
    }
}

pub(crate) fn dispatch_facts(mut facts: Value, generation: Option<i64>) -> Value {
    if let Some(generation) = generation.filter(|generation| *generation > 0) {
        facts["dispatch_generation"] = json!(generation);
    }
    facts
}

impl AdmissionPolicy {
    pub fn from_environment() -> Result<Option<Self>> {
        const SETTINGS: [&str; 6] = [
            "RUNNER_SENTINEL_URL",
            "RUNNER_SENTINEL_TOKEN",
            "RUNNER_SENTINEL_PROJECT",
            "RUNNER_SENTINEL_ACTOR",
            "RUNNER_SENTINEL_SCOPE",
            "RUNNER_SENTINEL_ROUTE",
        ];
        let flag = |key| match env::var(key) {
            Ok(value) if value == "1" => Ok(true),
            Err(env::VarError::NotPresent) => Ok(false),
            _ => Err(configuration()),
        };
        let effects = flag("RUNNER_SENTINEL_EFFECTS")?;
        let child_budgets = flag("RUNNER_SENTINEL_CHILD_BUDGETS")?;
        let root_budgets = flag("RUNNER_SENTINEL_ROOT_BUDGETS")?;
        let workflow_controls = flag("RUNNER_SENTINEL_WORKFLOW_CONTROLS")?;
        let workflow_reads = flag("RUNNER_SENTINEL_WORKFLOW_ACCESS")?;
        let placement = match env::var("RUNNER_SENTINEL_PLACEMENT") {
            Ok(value) if valid_id(&value) => Some(value),
            Err(env::VarError::NotPresent) => None,
            _ => return Err(configuration()),
        };
        let worker_route_max_age = match env::var("RUNNER_SENTINEL_WORKER_ROUTE_MAX_AGE_SECONDS") {
            Ok(value) if placement.is_some() => Some(
                value
                    .parse::<u16>()
                    .ok()
                    .filter(|age| (1..=3600).contains(age))
                    .ok_or_else(configuration)?,
            ),
            Err(env::VarError::NotPresent) => None,
            _ => return Err(configuration()),
        };
        let worker_tool_review = flag("RUNNER_SENTINEL_WORKER_TOOL_REVIEW")?;
        if worker_tool_review && worker_route_max_age.is_none() {
            return Err(configuration());
        }
        let estimate = |setting, enabled| match env::var(setting) {
            Ok(value) if enabled => {
                crate::job_budget::parse_usage_estimate(&value, setting).map(Some)
            }
            Err(env::VarError::NotPresent) => Ok(None),
            _ => Err(Error::new(
                "configuration",
                format!("Enable the corresponding Runner budgets to configure {setting}"),
            )),
        };
        let child_usage_estimate = estimate("RUNNER_SENTINEL_CHILD_USAGE_ESTIMATE", child_budgets)?;
        let root_usage_estimate = estimate("RUNNER_SENTINEL_ROOT_USAGE_ESTIMATE", root_budgets)?;
        if !effects
            && !child_budgets
            && !root_budgets
            && !workflow_controls
            && !workflow_reads
            && placement.is_none()
            && env::var_os("RUNNER_SENTINEL_NEXT_TOKEN").is_none()
            && SETTINGS.iter().all(|key| env::var_os(key).is_none())
        {
            return Ok(None);
        }
        let [url, token, project, actor, scope, route] = SETTINGS.map(env::var);
        Self::new(
            &url.map_err(|_| configuration())?,
            token.map_err(|_| configuration())?,
            project.map_err(|_| configuration())?,
            actor.map_err(|_| configuration())?,
            scope.map_err(|_| configuration())?,
            route.map_err(|_| configuration())?,
        )
        .and_then(|mut policy| {
            if let Some(next) = env::var_os("RUNNER_SENTINEL_NEXT_TOKEN") {
                policy.client = policy
                    .client
                    .with_successor(next.into_string().map_err(|_| configuration())?)
                    .ok_or_else(configuration)?;
            }
            policy.child_budgets = child_budgets;
            policy.child_usage_estimate = child_usage_estimate;
            policy.root_budgets = root_budgets;
            policy.root_usage_estimate = root_usage_estimate;
            policy.workflow_controls = workflow_controls;
            policy.workflow_reads = workflow_reads;
            policy.placement = placement;
            policy.worker_route_max_age = worker_route_max_age;
            policy.worker_tool_review = worker_tool_review;
            Ok(Some(policy.with_effects(effects)))
        })
    }

    pub fn new(
        url: &str,
        token: String,
        project: String,
        actor: String,
        scope: String,
        route: String,
    ) -> Result<Self> {
        if ![&project, &actor, &scope, &route]
            .into_iter()
            .all(|text| valid_id(text))
        {
            return Err(configuration());
        }
        let client = SentinelClient::new(url, token).ok_or_else(configuration)?;
        Ok(Self {
            client,
            project,
            actor,
            scope,
            route,
            deferred: Mutex::new(Deferred::default()),
            effects: false,
            child_budgets: false,
            child_usage_estimate: None,
            root_budgets: false,
            root_usage_estimate: None,
            workflow_controls: false,
            workflow_reads: false,
            placement: None,
            worker_route_max_age: None,
            worker_tool_review: false,
        })
    }

    pub fn with_effects(mut self, effects: bool) -> Self {
        self.effects = effects;
        self
    }

    pub(crate) fn guards_worker_starts(&self) -> bool {
        self.worker_route_max_age.is_some()
    }

    pub(crate) fn placement(&self) -> Option<&str> {
        self.placement.as_deref()
    }

    pub(crate) fn effects(&self) -> bool {
        self.effects
    }

    pub(crate) fn child_budgets(&self) -> bool {
        self.child_budgets
    }

    pub(crate) fn owns_budgets(&self) -> bool {
        self.root_budgets || self.child_budgets
    }

    pub(crate) fn budget_incident_source(&self, home: &str) -> Result<Value> {
        Ok(json!({"authority":self.authority()?,"scope":self.scope,"home":home}))
    }

    pub(crate) fn root_budget_contract(&self) -> Result<Option<RootBudgetContract>> {
        if !self.root_budgets {
            return Ok(None);
        }
        Ok(Some(RootBudgetContract {
            authority: self.authority()?,
            scope: self.scope.clone(),
            usage_estimate: self.root_usage_estimate.clone(),
        }))
    }

    pub(crate) fn authority(&self) -> Result<String> {
        Ok(
            digest(&json!([self.client.origin(), self.project, self.actor]))?
                .trim_start_matches("sha256:")
                .to_owned(),
        )
    }

    pub(crate) fn workflow_controls(&self) -> bool {
        self.workflow_controls
    }

    pub(crate) fn workflow_control_authority(&self) -> Result<Option<String>> {
        self.workflow_controls.then(|| self.authority()).transpose()
    }

    pub(crate) fn workflow_read_authority(&self) -> Result<Option<String>> {
        self.workflow_reads
            .then(|| digest(&json!([self.authority()?, self.identity()?])))
            .transpose()
    }

    pub(crate) fn root_budget_request(
        &self,
        submission: &Submission,
        intent: &str,
        checks_definitions: bool,
        checks_saved_workflows: bool,
    ) -> Value {
        let definition = if checks_definitions {
            if Composition::version(&submission.workflow).is_some() {
                &submission.workflow["root"]
            } else {
                &submission.metadata["conductor.definition_ref"]
            }
        } else {
            &Value::Null
        };
        let mut request = json!({
            "schema_version":1,"operation":"job.run","project_id":self.project,"actor_id":self.actor,
            "context":{
                "conductor_operation":"workflow.submit",
                "conductor_scope":self.scope,"owner_route":self.route,
                "workflow_schema":submission.workflow["schema"].as_str(),
                "definition":definition,
            },
            "parameters":{"operation_key":submission.key,"intent_digest":intent},
        });
        if let Some(id) = definition["definitionId"].as_str() {
            request["context"]["definition_id"] = json!(id);
        }
        if checks_saved_workflows
            && let Some(reference) = submission.metadata.get("conductor.saved_workflow_ref")
        {
            request["context"]["saved_workflow_reference"] = reference.clone();
            request["parameters"]["saved_workflow_reference"] = reference.clone();
        }
        if let Some(estimate) = &self.root_usage_estimate {
            request["usage_estimate"] = estimate.clone();
        }
        if let Some(emergency) = submission.metadata.get(EMERGENCY_CAPACITY_METADATA) {
            request["emergency_capacity"] = emergency.clone();
        }
        request
    }

    pub(crate) fn child_budget_request(
        &self,
        key: &str,
        intent: &str,
        mut context: Value,
        emergency: Option<&Value>,
    ) -> Value {
        context["conductor_scope"] = json!(self.scope);
        context["owner_route"] = json!(self.route);
        let mut request = json!({
            "schema_version":1,"operation":"runner.child.run","project_id":self.project,"actor_id":self.actor,
            "context":context,"parameters":{"operation_key":key,"intent_digest":intent,"child":context},
        });
        if let Some(estimate) = &self.child_usage_estimate {
            request["usage_estimate"] = estimate.clone();
        }
        if let Some(emergency) = emergency {
            request["emergency_capacity"] = emergency.clone();
        }
        request
    }

    pub(crate) fn identity(&self) -> Result<String> {
        digest(&json!([
            &self.project,
            &self.actor,
            &self.scope,
            &self.route
        ]))
    }

    pub(crate) fn validate_scope(&self, submission: &Submission) -> Result<()> {
        if Composition::version(&submission.workflow).is_some()
            && submission.workflow["root"]["scope"] != self.scope
        {
            return Err(Error::new(
                "policy_scope",
                "The prepared workflow belongs to a different Runner policy scope",
            ));
        }
        Ok(())
    }

    pub(crate) async fn authorize_child(
        &self,
        store: &Store,
        admission: Admission<'_>,
    ) -> Result<String> {
        let bounded = admission.operation == "runner.subworkflow.admit";
        self.authorize_with(store, admission, ApprovalUse::Effect, bounded)
            .await
    }

    pub(crate) async fn authorize_current_control(
        &self,
        store: &Store,
        admission: Admission<'_>,
    ) -> Result<String> {
        self.authorize_with(store, admission, ApprovalUse::Control, false)
            .await
    }

    pub(crate) async fn authorize_read(
        &self,
        store: &Store,
        admission: Admission<'_>,
    ) -> Result<String> {
        self.authorize_with(store, admission, ApprovalUse::Read, false)
            .await
    }

    pub(crate) async fn authorize_placement(
        &self,
        store: &Store,
        admission: Admission<'_>,
        bound_by_deadline: bool,
    ) -> Result<String> {
        self.authorize_with(store, admission, ApprovalUse::Placement, bound_by_deadline)
            .await
    }

    async fn authorize_with(
        &self,
        store: &Store,
        mut admission: Admission<'_>,
        usage: ApprovalUse,
        bound_by_deadline: bool,
    ) -> Result<String> {
        admission.context["conductor_scope"] = json!(self.scope);
        admission.context["owner_route"] = json!(self.route);
        let mut parameters =
            json!({"operation_key":admission.key,"intent_digest":admission.intent});
        if admission.context.get("invocation_id").is_some() {
            parameters["effect"] = admission.context.clone();
        }
        if usage == ApprovalUse::Read {
            parameters["read"] = admission.context.clone();
        }
        let request = json!({
            "schema_version": 1,
            "operation": admission.operation,
            "project_id": self.project,
            "actor_id": self.actor,
            "resource_id": admission.parent_id,
            "context": admission.context,
            "parameters": parameters,
        });
        let identity = digest(&request)?;
        let deadline = if bound_by_deadline {
            crate::job_budget::workflow_deadline(&*store.connection()?, admission.parent_id)?
        } else {
            None
        };
        let now = Instant::now();
        {
            let mut deferred = self.deferred.lock().map_err(|_| unavailable())?;
            if deferred.unavailable_until.is_some_and(|until| until > now) {
                return Err(unavailable());
            }
            deferred.approvals.retain(|_, (until, _)| *until > now);
            if let Some((_, error)) = deferred.approvals.get(&identity) {
                return Err(error.clone());
            }
        }
        if DISPATCH_REVIEW_OPERATIONS.contains(&admission.operation) {
            store.track_dispatch_reviews(admission.parent_id)?;
        }
        let result = self
            .evaluate(store, &admission, &request, &identity, usage, deadline)
            .await;
        let result = if matches!(&result, Err(error) if error.code == "placement_review_changed") {
            self.evaluate(store, &admission, &request, &identity, usage, deadline)
                .await
        } else {
            result
        };
        if let Err(error) = &result
            && retryable(error)
        {
            let next = Instant::now() + RETRY_DELAY;
            let mut deferred = self.deferred.lock().map_err(|_| unavailable())?;
            if error.code == "policy_unavailable" {
                deferred.unavailable_until = Some(next);
            } else {
                deferred.approvals.insert(identity, (next, error.clone()));
            }
        }
        result
    }

    async fn evaluate(
        &self,
        store: &Store,
        admission: &Admission<'_>,
        request: &Value,
        identity: &str,
        usage: ApprovalUse,
        deadline: Option<i64>,
    ) -> Result<String> {
        let mut prior = store.admission_approval(identity)?;
        if let Some(id) = &prior {
            let path = format!("v1/approvals/{id}/status");
            let approval: Approval = self.send(Method::GET, &path, None).await?;
            if &approval.approval_id != id {
                return Err(unavailable());
            }
            match approval.status {
                ApprovalState::Pending if usage != ApprovalUse::Placement && deadline.is_none() => {
                    return Err(approval_pending(id));
                }
                ApprovalState::Expired if deadline.is_some() => {}
                ApprovalState::Expired
                    if matches!(usage, ApprovalUse::Read | ApprovalUse::Placement) =>
                {
                    store.forget_admission_approval(identity, id)?;
                    prior = None;
                }
                ApprovalState::Rejected | ApprovalState::Expired => {
                    let mut error =
                        Error::new("policy_denied", "Sentinel approval was rejected or expired");
                    error.details = Some(json!({"approval_id": id}));
                    return Err(error);
                }
                ApprovalState::Closed if usage == ApprovalUse::Control => {
                    return Err(crate::workflow_control::stale());
                }
                ApprovalState::Closed => {
                    let mut error = Error::new(
                        "policy_denied",
                        "Sentinel closed the Runner dispatch review",
                    );
                    error.details =
                        Some(json!({"approval_id": id, "reason": "runner_dispatch_closed"}));
                    return Err(error);
                }
                ApprovalState::Superseded => {
                    let mut error = Error::new(
                        "policy_denied",
                        "Sentinel superseded the Runner dispatch review",
                    );
                    error.details =
                        Some(json!({"approval_id": id, "reason": "runner_dispatch_superseded"}));
                    return Err(error);
                }
                ApprovalState::Pending | ApprovalState::Approved | ApprovalState::Redeemed => {}
            }
        }
        let body = if let Some(id) = &prior {
            let mut body = json!({"request": request, "approval_id": id, "evaluation_key": digest(&json!(["runner-redemption", identity, id]))?});
            if usage != ApprovalUse::Effect
                || admission.context.get("continuation_resources").is_some()
            {
                body["revalidate_approval"] = json!(true);
            }
            body
        } else {
            json!({"request":request})
        };
        let decision: Decision = if let Some(deadline) = deadline {
            let mut bounded = body.clone();
            bounded["dispatch_deadline_at"] = json!(deadline);
            let path = if admission.operation == "runner.subworkflow.admit" {
                "v1/evaluate-runner-subworkflow"
            } else {
                "v1/evaluate-runner-dispatch"
            };
            match self
                .client
                .send_optional_route(Method::POST, path, Some(bounded))
                .await
                .ok_or_else(unavailable)?
            {
                RouteResponse::Reply(decision) => decision,
                RouteResponse::NotFound => {
                    self.send(Method::POST, "v1/evaluate", Some(body)).await?
                }
            }
        } else {
            self.send(Method::POST, "v1/evaluate", Some(body)).await?
        };
        if decision.schema_version != 1
            || !valid_id(&decision.decision_id)
            || !valid_id(&decision.reason)
        {
            return Err(unavailable());
        }
        match decision.effect {
            Effect::Allow => Ok(decision.decision_id),
            Effect::Deny
                if usage == ApprovalUse::Control && decision.reason == "runner_control_closed" =>
            {
                Err(crate::workflow_control::stale())
            }
            Effect::Deny => {
                if deadline.is_some() && decision.reason == crate::job_budget::DEADLINE_EXCEEDED {
                    return Err(Error::new(
                        crate::job_budget::DEADLINE_EXCEEDED,
                        "The workflow deadline elapsed before Runner dispatch approval",
                    ));
                }
                if usage == ApprovalUse::Placement
                    && matches!(
                        decision.reason.as_str(),
                        "approval_policy_changed"
                            | "approval_expired"
                            | "approval_authority_revoked"
                    )
                    && let Some(id) = &prior
                {
                    store.forget_admission_approval(identity, id)?;
                    return Err(Error::new(
                        "placement_review_changed",
                        "Runner placement approval needs a fresh policy decision",
                    ));
                }
                if usage == ApprovalUse::Read
                    && matches!(
                        decision.reason.as_str(),
                        "approval_policy_changed" | "approval_expired"
                    )
                    && let Some(id) = &prior
                {
                    store.forget_admission_approval(identity, id)?;
                }
                let mut error = Error::new("policy_denied", "Sentinel denied the Runner admission");
                error.details =
                    Some(json!({"decision_id": decision.decision_id,"reason": decision.reason}));
                Err(error)
            }
            Effect::RequireApproval => {
                let id = decision
                    .approval_id
                    .filter(|id| valid_id(id))
                    .ok_or_else(unavailable)?;
                store.remember_admission_approval(
                    identity,
                    admission,
                    &id,
                    &decision.decision_id,
                    usage,
                )?;
                Err(approval_pending(&id))
            }
        }
    }

    pub(crate) async fn sync_dispatch_reviews(&self, update: &DispatchReviewUpdate) -> Result<()> {
        let job_id = &update.job_id;
        if !update.settled {
            let body = json!({
                "job_id": job_id,
                "plan_revision": update.plan_revision,
                "dispatch_generation": update.dispatch_generation,
            });
            let receipt: DispatchReviewFloor = if let Some(digest) = &update.workflow_digest {
                let mut selected = body.clone();
                selected["workflow_digest"] = json!(digest);
                match self
                    .client
                    .send_optional_route(
                        Method::POST,
                        "v1/runner-dispatch-reviews/bind-plan",
                        Some(selected),
                    )
                    .await
                    .ok_or_else(unavailable)?
                {
                    RouteResponse::Reply(receipt) => receipt,
                    RouteResponse::NotFound => {
                        // Older services can still supersede reviews for earlier revisions and holds.
                        if update.plan_revision > 1 || update.dispatch_generation > 0 {
                            let _: DispatchReviewFloor = self
                                .send(
                                    Method::POST,
                                    "v1/runner-dispatch-reviews/advance",
                                    Some(body),
                                )
                                .await?;
                        }
                        return Err(unavailable());
                    }
                }
            } else {
                self.send(
                    Method::POST,
                    "v1/runner-dispatch-reviews/advance",
                    Some(body),
                )
                .await?
            };
            if &receipt.job_id != job_id
                || !valid_id(&receipt.decision_id)
                || receipt.plan_revision < update.plan_revision
                || receipt.dispatch_generation < update.dispatch_generation
                || (receipt.plan_revision == update.plan_revision
                    && update
                        .workflow_digest
                        .as_ref()
                        .is_some_and(|digest| receipt.workflow_digest.as_ref() != Some(digest)))
            {
                return Err(unavailable());
            }
            return Ok(());
        }
        let receipt: DispatchReviewClosure = self
            .send(
                Method::POST,
                "v1/runner-dispatch-reviews/close",
                Some(json!({"job_id": job_id})),
            )
            .await?;
        if &receipt.job_id != job_id || !valid_id(&receipt.decision_id) {
            return Err(unavailable());
        }
        Ok(())
    }

    pub(crate) async fn close_control_review(&self, review: &ControlReview) -> Result<()> {
        let mut payload = json!(review);
        payload["conductor_scope"] = json!(self.scope);
        payload["owner_route"] = json!(self.route);
        let receipt: ControlReviewClosure = self
            .send(
                Method::POST,
                "v1/runner-control-reviews/close",
                Some(payload),
            )
            .await?;
        if &receipt.review != review
            || receipt.conductor_scope != self.scope
            || receipt.owner_route != self.route
            || !valid_id(&receipt.decision_id)
        {
            return Err(unavailable());
        }
        Ok(())
    }

    pub(crate) async fn close_continuation_review(
        &self,
        target: &ContinuationReviewClosure,
    ) -> Result<()> {
        let receipt: ContinuationReviewReceipt = self
            .send(
                Method::POST,
                "v1/runner-continuation-reviews/close",
                Some(json!(target)),
            )
            .await?;
        if &receipt.target != target || !valid_id(&receipt.decision_id) {
            return Err(unavailable());
        }
        Ok(())
    }

    pub(crate) async fn evaluate_runner_budget<Reply: for<'de> Deserialize<'de>>(
        &self,
        body: Value,
        deadline: Option<i64>,
    ) -> Result<Reply> {
        if let Some(deadline) = deadline {
            let mut bounded = body.clone();
            bounded["admission_deadline_at"] = json!(deadline);
            match self
                .client
                .send_optional_route(
                    Method::POST,
                    "v1/evaluate-runner-budget-admission",
                    Some(bounded),
                )
                .await
                .ok_or_else(unavailable)?
            {
                RouteResponse::Reply(decision) => return Ok(decision),
                RouteResponse::NotFound => (),
            }
        }
        self.send(Method::POST, "v1/evaluate", Some(body)).await
    }

    pub(crate) async fn send<Reply: for<'de> Deserialize<'de>>(
        &self,
        method: Method,
        path: &str,
        body: Option<Value>,
    ) -> Result<Reply> {
        self.client
            .send(method, path, body)
            .await
            .ok_or_else(unavailable)
    }
}

impl Store {
    pub(crate) fn bind_admission_policy(
        &self,
        identity: Option<String>,
        effects: bool,
        child_budgets: bool,
        root_budget_authority: Option<&str>,
        workflow_control_authority: Option<&str>,
        placement: bool,
    ) -> Result<()> {
        let connection = self.connection()?;
        let retained = connection
            .query_row(
                "SELECT identity,effects,child_budgets,root_budget_authority,workflow_control_authority,placement FROM runner_admission_policy WHERE singleton=1",
                [],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, bool>(1)?, row.get::<_, bool>(2)?,
                    row.get::<_, Option<String>>(3)?, row.get::<_, Option<String>>(4)?, row.get::<_, bool>(5)?)),
            )
            .optional()?;
        if retained.as_ref().is_some_and(
            |(prior, required, budgets_required, root_authority, controls, placement_required)| {
                Some(prior) != identity.as_ref()
                    || (*required && !effects)
                    || (*budgets_required && !child_budgets)
                    || (root_authority.is_some()
                        && root_authority.as_deref() != root_budget_authority)
                    || (controls.is_some() && controls.as_deref() != workflow_control_authority)
                    || (*placement_required && !placement)
            },
        ) {
            return Err(Error::new(
                "configuration",
                "Runner home requires its configured Sentinel admission identity",
            ));
        }
        if let Some(identity) = identity {
            connection.execute(
                "INSERT INTO runner_admission_policy(singleton,identity,effects,child_budgets,root_budget_authority,workflow_control_authority,placement) VALUES (1,?,?,?,?,?,?)
                   ON CONFLICT(singleton) DO UPDATE SET effects=excluded.effects,child_budgets=excluded.child_budgets,
                   root_budget_authority=excluded.root_budget_authority,workflow_control_authority=excluded.workflow_control_authority,
                   placement=excluded.placement",
                params![identity, effects, child_budgets, root_budget_authority, workflow_control_authority, placement],
            )?;
        }
        Ok(())
    }

    fn admission_approval(&self, identity: &str) -> Result<Option<String>> {
        Ok(self
            .connection()?
            .query_row(
                "SELECT approval_id FROM runner_admission_approvals WHERE identity=?",
                [identity],
                |row| row.get(0),
            )
            .optional()?)
    }

    fn forget_admission_approval(&self, identity: &str, approval: &str) -> Result<()> {
        self.connection()?.execute(
            "DELETE FROM runner_admission_approvals WHERE identity=? AND approval_id=?",
            params![identity, approval],
        )?;
        Ok(())
    }

    fn remember_admission_approval(
        &self,
        identity: &str,
        admission: &Admission<'_>,
        approval: &str,
        decision: &str,
        usage: ApprovalUse,
    ) -> Result<()> {
        let mut connection = self.connection()?;
        let tx = connection.transaction()?;
        let inserted = tx.execute(
            "INSERT OR IGNORE INTO runner_admission_approvals VALUES (?,?)",
            params![identity, approval],
        )?;
        if inserted > 0 && usage != ApprovalUse::Read {
            let mut data = json!({
                "operation": admission.operation, "submission_key": admission.key,
                "approval_id": approval, "decision_id": decision,
            });
            for name in [
                "invocation_id",
                "dispatch_generation",
                "plan_revision",
                "runner_placement",
                "provider_worker",
            ] {
                if let Some(value) = admission.context.get(name) {
                    data[name] = value.clone();
                }
            }
            let job_exists: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM jobs WHERE id=?)",
                [admission.parent_id],
                |row| row.get(0),
            )?;
            if job_exists {
                event(&tx, admission.parent_id, "policy_approval_required", &data)?;
            }
        }
        tx.commit()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identical_opaque_types_keep_distinct_effect_identities() {
        let first = Opaque::new("aixand.agent", "1");
        let second = Opaque::new("aixand.agent", "1");
        let array = IrValue::Array(
            [
                IrValue::Opaque(first.clone()),
                IrValue::Opaque(second),
                IrValue::Opaque(first.clone()),
            ]
            .into(),
        );
        let mut atoms = Vec::new();
        let described = describe(&array, &mut atoms).unwrap();
        assert_ne!(described[1][0], described[1][1]);
        assert_eq!(described[1][0], described[1][2]);
        assert_eq!(
            described[1][0],
            describe(&IrValue::Opaque(first), &mut atoms).unwrap()
        );
        assert_eq!(atoms.len(), 2);
    }
}
