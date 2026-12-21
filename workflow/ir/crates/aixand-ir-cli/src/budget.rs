use crate::journal::{BudgetState, Journal, fingerprint};
use aixand_ir_runner::Failure;
use aixand_sentinel_client::{Method, SentinelClient, usage_estimate, valid_id};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{env, sync::Arc, time::Duration};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

mod placement;

const HEARTBEAT_TIMEOUT: u64 = 30;
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(10);
const HEARTBEAT_RETRY: Duration = Duration::from_secs(1);
const CONFIRMATION_LIMIT: Duration = Duration::from_secs(24);

pub struct Policy {
    client: SentinelClient,
    project: String,
    actor: String,
    scope: String,
    estimate: Option<Value>,
    placement: Option<String>,
}

#[derive(Deserialize)]
struct Decision {
    schema_version: u8,
    effect: String,
    decision_id: String,
    reason: String,
    approval_id: Option<String>,
    started: Option<bool>,
    job_queue: Option<Value>,
    estimate_subject: Option<Value>,
}

#[derive(Deserialize)]
struct Approval {
    approval_id: String,
    status: String,
}

#[derive(Deserialize)]
struct Run {
    decision_id: String,
    status: String,
    last_sequence: u64,
}

#[derive(Deserialize)]
struct Receipt {
    event_id: String,
    decision_id: String,
    kind: String,
    sequence: u64,
}

fn unavailable() -> Failure {
    Failure::new(
        "policy_unavailable",
        "Could not confirm the standalone workflow budget with Sentinel",
    )
}

fn configuration() -> Failure {
    Failure::new(
        "configuration",
        "Configure the standalone IR Sentinel origin, credential, project, actor, and scope",
    )
}

fn approval_required(approval_id: &str) -> Failure {
    Failure::new(
        "policy_approval_required",
        "Sentinel requires review of this standalone workflow run",
    )
    .with_details(json!({"approval_id":approval_id,"operation":"job.run"}))
}

fn closed(decision_id: &str) -> Failure {
    Failure::new("budget_closed", "The standalone workflow budget is closed")
        .with_details(json!({"run_decision_id":decision_id}))
}

pub enum Outcome {
    Succeeded,
    Failed,
}

impl Outcome {
    fn status(&self) -> &'static str {
        match self {
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
        }
    }
}

impl Policy {
    pub fn from_environment() -> Result<Option<Self>, Failure> {
        let placement = match env::var("AIXAND_IR_SENTINEL_PLACEMENT") {
            Err(env::VarError::NotPresent) => None,
            Ok(id) if valid_id(&id) => Some(id),
            _ => {
                return Err(Failure::new(
                    "configuration",
                    "Invalid standalone IR placement ID",
                ));
            }
        };
        match env::var("AIXAND_IR_SENTINEL_ROOT_BUDGETS") {
            Err(env::VarError::NotPresent) if placement.is_none() => return Ok(None),
            Ok(value) if value == "0" && placement.is_none() => return Ok(None),
            Ok(value) if value == "1" => (),
            _ => {
                return Err(Failure::new(
                    "configuration",
                    "Set AIXAND_IR_SENTINEL_ROOT_BUDGETS to 0 or 1. Placement requires 1",
                ));
            }
        }
        let required = |key| env::var(key).map_err(|_| configuration());
        let project = required("AIXAND_IR_SENTINEL_PROJECT")?;
        let actor = required("AIXAND_IR_SENTINEL_ACTOR")?;
        let scope = match env::var("AIXAND_IR_SENTINEL_SCOPE") {
            Ok(scope) => scope,
            Err(env::VarError::NotPresent) => project.clone(),
            Err(_) => return Err(configuration()),
        };
        if ![&project, &actor, &scope]
            .into_iter()
            .all(|id| valid_id(id))
        {
            return Err(configuration());
        }
        let client = SentinelClient::new(
            &required("AIXAND_IR_SENTINEL_URL")?,
            required("AIXAND_IR_SENTINEL_TOKEN")?,
        )
        .ok_or_else(configuration)?;
        let client = match env::var("AIXAND_IR_SENTINEL_NEXT_TOKEN") {
            Ok(next) => client.with_successor(next).ok_or_else(configuration)?,
            Err(env::VarError::NotPresent) => client,
            Err(_) => return Err(configuration()),
        };
        let estimate_error = || {
            Failure::new(
                "configuration",
                "Set AIXAND_IR_SENTINEL_USAGE_ESTIMATE to a valid runtime, token, or cost estimate",
            )
        };
        let estimate = match env::var("AIXAND_IR_SENTINEL_USAGE_ESTIMATE") {
            Ok(source) => Some(usage_estimate(&source).ok_or_else(estimate_error)?),
            Err(env::VarError::NotPresent) => None,
            Err(_) => return Err(estimate_error()),
        };
        Ok(Some(Self {
            client,
            project,
            actor,
            scope,
            estimate,
            placement,
        }))
    }

    pub fn binding(&self) -> Value {
        let mut binding = json!([
            self.client.origin(),
            self.project,
            self.actor,
            self.scope,
            self.estimate
        ]);
        if self.placement.is_some() {
            // A different installation may resume after independent admission.
            // Disabling placement on an enrolled journal must fail the fingerprint check.
            binding.as_array_mut().unwrap().push(json!("placement-v1"));
        }
        binding
    }

    pub async fn start(
        &self,
        journal: &Journal,
        intent_digest: &str,
        workflow_schema: &str,
    ) -> Result<String, Failure> {
        let state = journal.budget()?;
        let decision_id = match state.decision_id {
            Some(id) => id,
            None => {
                self.admit(journal, state, intent_digest, workflow_schema)
                    .await?
            }
        };
        // Confirm a fresh heartbeat before either first dispatch or checkpoint recovery.
        self.heartbeat(&decision_id).await?;
        Ok(decision_id)
    }

    async fn admit(
        &self,
        journal: &Journal,
        state: BudgetState,
        intent_digest: &str,
        workflow_schema: &str,
    ) -> Result<String, Failure> {
        let approval_id = state.approval_id;
        if let Some(id) = &approval_id {
            if let Some(ticket) = &state.queue_ticket {
                let queue: Value = self
                    .client
                    .send(Method::GET, &format!("v1/job-queue/{ticket}"), None)
                    .await
                    .ok_or_else(unavailable)?;
                if queue["id"].as_str() != Some(ticket) {
                    return Err(unavailable());
                }
                if let Some(status @ ("expired" | "withdrawn")) = queue["state"].as_str() {
                    return Err(Failure::new(
                        "policy_denied",
                        "The standalone workflow is no longer waiting for budget capacity",
                    )
                    .with_details(
                        json!({"reason":format!("budget_queue_{status}"),"queue_id":ticket}),
                    ));
                }
            }
            let approval: Approval = self
                .client
                .send(Method::GET, &format!("v1/approvals/{id}/status"), None)
                .await
                .ok_or_else(unavailable)?;
            if &approval.approval_id != id {
                return Err(unavailable());
            }
            match approval.status.as_str() {
                "pending" | "approved" | "redeemed" | "superseded" => (),
                "rejected" | "expired" => {
                    return Err(Failure::new(
                        "policy_denied",
                        "The standalone workflow budget review was rejected or expired",
                    )
                    .with_details(json!({"approval_id":id})));
                }
                _ => return Err(unavailable()),
            }
        }
        let mut request = json!({
            "schema_version":1,"operation":"job.run","project_id":self.project,"actor_id":self.actor,
            "resource_id":journal.execution_id,
            "context":{
                "conductor_operation":"workflow.submit","conductor_scope":self.scope,
                "owner_route":"standalone-ir","workflow_schema":workflow_schema,
            },
            "parameters":{"operation_key":journal.execution_id,"intent_digest":intent_digest},
        });
        if let Some(estimate) = &self.estimate {
            request["usage_estimate"] = estimate.clone();
        }
        if self.placement.is_some() {
            request["context"]["placement_required"] = json!(true);
        }
        let key = fingerprint(&json!([
            "standalone-root-budget",
            journal.execution_id,
            approval_id
        ]))?;
        let mut body = json!({
            "request":request,"evaluation_key":key,"start_timeout_seconds":HEARTBEAT_TIMEOUT,
        });
        if let Some(id) = approval_id {
            body["approval_id"] = json!(id);
        }
        let decision: Decision = self
            .client
            .send(Method::POST, "v1/evaluate", Some(body))
            .await
            .ok_or_else(unavailable)?;
        if decision.schema_version != 1 || !valid_id(&decision.decision_id) {
            return Err(unavailable());
        }
        if decision.effect != "ALLOW"
            && let Some(entry) = &decision.job_queue
        {
            let ticket = entry["id"]
                .as_str()
                .filter(|id| valid_id(id))
                .ok_or_else(unavailable)?;
            journal.budget_queued(ticket)?;
        }
        match decision.effect.as_str() {
            "ALLOW" if decision.started == Some(true) => {
                journal.budget_started(decision.decision_id.clone())?;
                Ok(decision.decision_id)
            }
            "REQUIRE_APPROVAL" => {
                let id = decision
                    .approval_id
                    .filter(|id| valid_id(id))
                    .ok_or_else(unavailable)?;
                journal.budget_approval(id.clone())?;
                Err(approval_required(&id))
            }
            "DENY" => {
                let mut details =
                    json!({"decision_id":decision.decision_id,"reason":decision.reason});
                if let Some(queue) = decision.job_queue {
                    details["job_queue"] = queue;
                }
                if let Some(subject) = decision.estimate_subject {
                    details["estimate_subject"] = subject;
                }
                Err(Failure::new(
                    "policy_denied",
                    "Sentinel denied the standalone workflow budget",
                )
                .with_details(details))
            }
            _ => Err(unavailable()),
        }
    }

    async fn inspect(&self, decision_id: &str) -> Result<Run, Failure> {
        if !valid_id(decision_id) {
            return Err(unavailable());
        }
        let run: Run = self
            .client
            .send(Method::GET, &format!("v1/runs/{decision_id}"), None)
            .await
            .ok_or_else(unavailable)?;
        if run.decision_id != decision_id || run.last_sequence == 0 {
            return Err(unavailable());
        }
        Ok(run)
    }

    async fn report(&self, run: Run, kind: &str) -> Result<(), Failure> {
        let sequence = run.last_sequence.checked_add(1).ok_or_else(unavailable)?;
        let event_id = format!("{kind}:{}:{sequence}", run.decision_id);
        let receipt: Receipt = self
            .client
            .send(
                Method::POST,
                "v1/events",
                Some(json!({
                    "schema_version":1,"event_id":event_id,"decision_id":run.decision_id,
                    "kind":kind,"sequence":sequence,
                })),
            )
            .await
            .ok_or_else(unavailable)?;
        if receipt.decision_id != run.decision_id
            || receipt.event_id != event_id
            || receipt.kind != kind
            || receipt.sequence != sequence
        {
            return Err(unavailable());
        }
        Ok(())
    }

    async fn heartbeat(&self, decision_id: &str) -> Result<(), Failure> {
        let run = self.inspect(decision_id).await?;
        match run.status.as_str() {
            "running" => self.report(run, "heartbeat").await,
            "succeeded" | "failed" | "reconciled" => Err(closed(decision_id)),
            _ => Err(unavailable()),
        }
    }

    pub fn supervise(
        self: Arc<Self>,
        decision_id: String,
        stop: CancellationToken,
        execution: CancellationToken,
    ) -> JoinHandle<Result<(), Failure>> {
        tokio::spawn(async move {
            let mut confirmed = Instant::now();
            let mut interval = HEARTBEAT_INTERVAL;
            loop {
                tokio::select! {
                    _ = stop.cancelled() => return Ok(()),
                    _ = tokio::time::sleep(interval) => (),
                }
                let heartbeat = tokio::time::timeout_at(
                    confirmed + CONFIRMATION_LIMIT,
                    self.heartbeat(&decision_id),
                )
                .await
                .unwrap_or_else(|_| Err(unavailable()));
                match heartbeat {
                    Ok(()) => {
                        confirmed = Instant::now();
                        interval = HEARTBEAT_INTERVAL;
                    }
                    Err(error)
                        if error.code == "policy_unavailable"
                            && confirmed.elapsed() < CONFIRMATION_LIMIT =>
                    {
                        interval = HEARTBEAT_RETRY;
                    }
                    Err(error) => {
                        execution.cancel();
                        return Err(error);
                    }
                }
            }
        })
    }

    pub async fn settle(&self, journal: &Journal, outcome: Outcome) -> Result<(), Failure> {
        let state = journal.budget()?;
        if state.settled {
            return Ok(());
        }
        let id = state.decision_id.ok_or_else(unavailable)?;
        let run = self.inspect(&id).await?;
        match run.status.as_str() {
            "running" => self.report(run, outcome.status()).await?,
            "reconciled" => (),
            status if status == outcome.status() => (),
            _ => return Err(closed(&id)),
        }
        journal.budget_settled()
    }
}
