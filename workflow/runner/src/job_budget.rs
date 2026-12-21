//! Durable admission and run accounting for Runner-owned jobs.
use crate::{
    Error, Job, JobControl, JobControlAction, JobState, Result,
    admission::{AdmissionPolicy, unavailable, valid_id},
    definition_registry::{self, DefinitionRegistry, SavedWorkflowRegistry},
    engine::Engine,
    model::{
        ConductorBudgetMetering, ConductorChatAdmission, DispatchBudgetGrant, JobIncident,
        JobIncidentKind, Submission, digest, now,
    },
    store::{Store, event, get, settle},
};
use aixand_sentinel_client::{Method, SentinelClient, usage_estimate};
use rusqlite::{Connection, OptionalExtension, params};
use serde::Deserialize;
use serde_json::{Value, json};
use uuid::Uuid;

const HEARTBEAT_TIMEOUT: u64 = 30;
const HEARTBEAT_INTERVAL_MS: i64 = 15_000;
const ADMISSION_POLL_INTERVAL_MS: i64 = 1_000;
pub(crate) const RECOVERY_AUTHORIZATION_REQUIRED: &str = "budget_recovery_authorization_required";
pub(crate) const DEADLINE_EXCEEDED: &str = "run_deadline_exceeded";
pub(crate) const BUDGET_DISPATCH_BLOCKED: &str = "budget_dispatch_blocked";

fn conductor_metering_conflict() -> Error {
    Error::new(
        "budget_metering_conflict",
        "The workflow has a different Conductor metering binding",
    )
}

fn conductor_metering(db: &Connection, job: &str) -> Result<Option<ConductorBudgetMetering>> {
    let retained: Option<String> = db
        .query_row(
            "SELECT binding FROM conductor_job_metering WHERE job_id=?",
            [job],
            |row| row.get(0),
        )
        .optional()?;
    Ok(retained
        .map(|binding| serde_json::from_str(&binding))
        .transpose()?)
}

fn protected_recovery(db: &Connection, job: &str) -> Result<Option<(String, Option<String>)>> {
    let native: Option<String> = db
        .query_row(
            "SELECT budget.decision_id FROM runner_job_budgets AS budget
        JOIN runner_budget_recovery_required USING(job_id) WHERE job_id=?",
            [job],
            |row| row.get(0),
        )
        .optional()?;
    if let Some(decision) = native {
        return Ok(Some((decision, None)));
    }
    Ok(conductor_metering(db, job)?.and_then(|binding| {
        binding
            .recovery_authority
            .map(|authority| (binding.decision_id, Some(authority)))
    }))
}

pub(crate) fn recovery_required(db: &Connection, job: &str) -> Result<bool> {
    Ok(delegated_recovery_required(db, job)? || protected_recovery(db, job)?.is_some())
}

pub(crate) fn delegated_recovery_required(db: &Connection, job: &str) -> Result<bool> {
    Ok(conductor_metering(db, job)?.is_some_and(|binding| binding.delegated_recovery))
}

pub(crate) fn recovery_authorization_required() -> Error {
    Error::new(
        RECOVERY_AUTHORIZATION_REQUIRED,
        "This workflow requires a Sentinel decision for the exact recovery control",
    )
}

pub(crate) fn waiting_for_recovery(job: &Job) -> bool {
    job.state == JobState::Uncertain
        && !job.cancel_requested
        && job.error.as_ref().and_then(|error| error["code"].as_str())
            == Some(RECOVERY_AUTHORIZATION_REQUIRED)
}

fn dispatch_grant_version(grant: &DispatchBudgetGrant) -> Option<u8> {
    match grant.token.as_bytes().get(..5)? {
        b"sdg1." => Some(1),
        b"sdg2." => Some(2),
        b"sdg3." => Some(3),
        b"sdg4." => Some(4),
        _ => None,
    }
}

pub(crate) fn dispatch_grant_client(grant: &DispatchBudgetGrant) -> Option<SentinelClient> {
    dispatch_grant_version(grant)?;
    let token = &grant.token[5..];
    if grant.origin.len() > 512
        || token.len() != 64
        || !token
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return None;
    }
    SentinelClient::new(&grant.origin, grant.token.clone())
}

fn conductor_dispatch_grant(db: &Connection, job: &str) -> Result<Option<DispatchBudgetGrant>> {
    Ok(db
        .query_row(
            "SELECT origin, token FROM conductor_chat_budget_grants WHERE job_id=?",
            [job],
            |row| {
                Ok(DispatchBudgetGrant {
                    origin: row.get(0)?,
                    token: row.get(1)?,
                })
            },
        )
        .optional()?)
}

pub(crate) fn incident_grant_version(db: &Connection, job: &str) -> Result<u8> {
    Ok(conductor_dispatch_grant(db, job)?
        .as_ref()
        .and_then(dispatch_grant_version)
        .unwrap_or_default())
}

pub(crate) async fn verify_composition_budgets(
    policy: Option<&AdmissionPolicy>,
    store: &Store,
    job: &str,
    include_job: bool,
    operation: &str,
) -> Result<()> {
    let lineage = {
        let db = store.connection()?;
        db.prepare(
            "WITH RECURSIVE lineage(id, depth) AS (SELECT ?1, 0 UNION ALL
                SELECT job_id, depth+1 FROM composition_calls JOIN lineage ON child_id=id)
             SELECT id FROM lineage WHERE ?2 OR depth>0 ORDER BY depth DESC",
        )?
        .query_map(params![job, include_job], |row| row.get::<_, String>(0))?
        .collect::<std::result::Result<Vec<_>, _>>()?
    };
    for id in lineage {
        verify_dispatch_budget(policy, store, &id, operation).await?;
    }
    Ok(())
}

async fn verify_dispatch_budget(
    policy: Option<&AdmissionPolicy>,
    store: &Store,
    job: &str,
    operation: &str,
) -> Result<()> {
    enum Target {
        Reporter(String, Option<String>),
        Grant {
            binding: ConductorBudgetMetering,
            key: String,
            grant: DispatchBudgetGrant,
        },
    }
    let target = {
        let db = store.connection()?;
        let runner_decision: Option<String> = db
            .query_row(
                "SELECT decision_id FROM runner_job_budgets WHERE job_id=?",
                [job],
                |row| row.get(0),
            )
            .optional()?
            .flatten();
        if let Some(decision) = runner_decision {
            Some(Target::Reporter(decision, None))
        } else if let Some(grant) = conductor_dispatch_grant(&db, job)? {
            Some(Target::Grant {
                grant,
                key: get(&db, job)?.submission.key,
                binding: conductor_metering(&db, job)?.ok_or_else(unavailable)?,
            })
        } else {
            let conductor: Option<(String, Option<String>)> = db
                .query_row(
                    "SELECT decision_id, authority FROM conductor_chat_budget_authorities
                     JOIN conductor_job_metering USING(job_id) WHERE job_id=?",
                    [job],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?;
            conductor
                .or(protected_recovery(&db, job)?)
                .map(|(decision, authority)| Target::Reporter(decision, authority))
        }
    };
    let Some(target) = target else {
        return Ok(());
    };
    #[derive(Deserialize)]
    struct Status {
        decision_id: String,
        allowed: bool,
        reason: String,
        home: Option<String>,
        submission_key: Option<String>,
        submission_digest: Option<String>,
    }
    let (decision, status) = match target {
        Target::Reporter(decision, authority) => {
            let policy = policy.ok_or_else(unavailable)?;
            if let Some(authority) = authority
                && policy.authority()? != authority
            {
                return Err(unavailable());
            }
            let status: Status = policy
                .send(
                    Method::GET,
                    &format!("v1/runs/{decision}/dispatch-budget"),
                    None,
                )
                .await?;
            (decision, status)
        }
        Target::Grant {
            binding,
            key,
            grant,
        } => {
            let decision = binding.decision_id;
            let status: Status = dispatch_grant_client(&grant)
                .ok_or_else(unavailable)?
                .send(
                    Method::GET,
                    &format!("v1/runs/{decision}/delegated-dispatch-budget"),
                    None,
                )
                .await
                .ok_or_else(unavailable)?;
            if status.home.as_deref() != Some(binding.home.as_str())
                || status.submission_key.as_deref() != Some(key.as_str())
                || status.submission_digest.as_deref() != Some(binding.submission_digest.as_str())
            {
                return Err(unavailable());
            }
            (decision, status)
        }
    };
    if status.decision_id != decision
        || !valid_id(&status.reason)
        || status.allowed != (status.reason == "budget_dispatch_ready")
    {
        return Err(unavailable());
    }
    if !status.allowed {
        return Err(Error {
            code: if matches!(
                status.reason.as_str(),
                "workflow_run_deadline_exceeded" | "budget_run_deadline_exceeded"
            ) {
                DEADLINE_EXCEEDED.into()
            } else {
                BUDGET_DISPATCH_BLOCKED.into()
            },
            message: format!("Sentinel blocked {operation} under the existing job budget"),
            details: Some(json!({ "reason": status.reason, "decision_id": decision })),
        });
    }
    Ok(())
}

pub(crate) async fn verify_recovery(
    policy: Option<&AdmissionPolicy>,
    store: &Store,
    job: &str,
) -> Result<()> {
    if delegated_recovery_required(&*store.connection()?, job)? {
        return Err(recovery_authorization_required());
    }
    let Some((decision, authority)) = protected_recovery(&*store.connection()?, job)? else {
        return Ok(());
    };
    let policy = policy
        .filter(|policy| policy.workflow_controls())
        .ok_or_else(unavailable)?;
    if let Some(authority) = authority
        && policy.workflow_control_authority()?.as_deref() != Some(&authority)
    {
        return Err(unavailable());
    }
    #[derive(Deserialize)]
    struct Status {
        decision_id: String,
        required: bool,
        allowed: bool,
        reason: String,
    }
    let status: Status = policy
        .send(
            Method::GET,
            &format!("v1/runs/{decision}/budget-recovery"),
            None,
        )
        .await?;
    if status.decision_id != decision
        || !status.required
        || !valid_id(&status.reason)
        || status.allowed != (status.reason == "budget_recovery_ready")
    {
        return Err(unavailable());
    }
    if !status.allowed {
        return Err(Error {
            code: "budget_recovery_blocked".into(),
            message: "Sentinel blocked recovery under the existing job budget".into(),
            details: Some(json!({ "reason": status.reason, "decision_id": decision })),
        });
    }
    Ok(())
}

pub(crate) async fn verify_delegated_recovery(
    store: &Store,
    control: &JobControl,
    decision_id: &str,
    native: bool,
) -> Result<()> {
    let (binding, grant) = {
        let db = store.connection()?;
        let binding = conductor_metering(&db, &control.job_id)?
            .filter(|binding| binding.delegated_recovery)
            .ok_or_else(recovery_authorization_required)?;
        let grant = conductor_dispatch_grant(&db, &control.job_id)?
            .filter(|grant| dispatch_grant_version(grant) == Some(4))
            .ok_or_else(unavailable)?;
        (binding, grant)
    };
    #[derive(Deserialize)]
    struct Status {
        decision_id: String,
        home: String,
        submission_key: String,
        submission_digest: String,
        control_authorized: bool,
        allowed: Option<bool>,
        reason: Option<String>,
    }
    let decision = binding.decision_id;
    let result: Status = dispatch_grant_client(&grant)
        .ok_or_else(unavailable)?
        .send(
            Method::POST,
            &format!("v1/runs/{decision}/delegated-recovery"),
            Some(json!({ "decision_id": decision_id, "native": native, "control": control })),
        )
        .await
        .ok_or_else(unavailable)?;
    if result.decision_id != decision
        || result.home != binding.home
        || result.submission_key != control.submission_key
        || result.submission_digest != binding.submission_digest
    {
        return Err(unavailable());
    }
    if !result.control_authorized {
        return Err(recovery_authorization_required());
    }
    let (Some(allowed), Some(reason)) = (result.allowed, result.reason) else {
        return Err(unavailable());
    };
    if !valid_id(&reason) || allowed != (reason == "budget_recovery_ready") {
        return Err(unavailable());
    }
    if !allowed {
        return Err(Error {
            code: "budget_recovery_blocked".into(),
            message: "Sentinel blocked recovery under the existing job budget".into(),
            details: Some(json!({ "reason": reason, "decision_id": decision })),
        });
    }
    Ok(())
}

pub(crate) fn verify_conductor_metering(
    db: &Connection,
    job: &str,
    binding: &ConductorBudgetMetering,
) -> Result<()> {
    if conductor_metering(db, job)?.as_ref() != Some(binding) {
        return Err(conductor_metering_conflict());
    }
    Ok(())
}

pub(crate) fn attach_conductor_metering(
    db: &Connection,
    job: &str,
    binding: &ConductorBudgetMetering,
) -> Result<()> {
    let inserted = db.execute(
        "INSERT INTO conductor_job_metering VALUES (?,?,?) ON CONFLICT(decision_id) DO NOTHING",
        params![job, binding.decision_id, serde_json::to_string(binding)?],
    )?;
    if inserted == 0 {
        return Err(conductor_metering_conflict());
    }
    Ok(())
}

pub(crate) fn stale_incident() -> Error {
    Error::new(
        "stale_incident",
        "The workflow run incident is no longer current",
    )
}

pub(crate) async fn verify_incident(
    policy: Option<&AdmissionPolicy>,
    store: &Store,
    control: &JobControl,
    expected: &JobIncident,
) -> Result<()> {
    let heartbeat = expected.kind.is_none();
    if !matches!(
        control.action,
        JobControlAction::Hold | JobControlAction::Cancel
    ) || control.expected_attempt_id.is_none()
        || !valid_id(&expected.id)
        || !valid_id(&expected.decision_id)
        || if heartbeat {
            expected.last_sequence.is_none_or(|sequence| sequence == 0)
        } else {
            expected.last_sequence.is_some()
        }
    {
        return Err(Error::new(
            "request",
            "Invalid workflow run incident control",
        ));
    }
    let job = store.get(&control.job_id)?;
    if job.state != JobState::Running
        || job.cancel_requested
        || job.attempt_id != control.expected_attempt_id
        || job.submission.key != control.submission_key
    {
        return Err(stale_incident());
    }
    let kind = match expected.kind {
        Some(JobIncidentKind::RunDeadlineExceeded) => "run_deadline_exceeded",
        Some(JobIncidentKind::RunUsageExceeded) => "run_usage_exceeded",
        None => "heartbeat_missing",
    };
    let delegation = {
        let db = store.connection()?;
        conductor_dispatch_grant(&db, &job.id)?
            .and_then(|grant| dispatch_grant_version(&grant).map(|version| (grant, version)))
            .filter(|(_, version)| *version >= 3 || (*version == 2 && kind == "run_usage_exceeded"))
            .map(|(grant, version)| {
                let binding = conductor_metering(&db, &job.id)?.ok_or_else(unavailable)?;
                Ok::<_, Error>((grant, version, binding))
            })
            .transpose()?
    };
    if let Some((grant, version, binding)) = delegation {
        return verify_delegated_incident(&grant, version, &binding, &job, expected, kind).await;
    }
    let policy = policy
        .filter(|policy| policy.owns_budgets() && policy.workflow_controls())
        .ok_or_else(|| {
            Error::new(
                "unsupported",
                "This job has no configured Runner incident verification authority",
            )
        })?;
    let Some(budget) = store.inspect_workflow_budget_job(&control.job_id, None)? else {
        return Err(stale_incident());
    };
    if budget["closed"] != false || budget["decision_id"] != expected.decision_id {
        return Err(stale_incident());
    }
    #[derive(Deserialize)]
    struct State {
        id: String,
        decision_id: String,
        kind: String,
        last_sequence: u64,
        review_requested_at: Option<String>,
    }
    #[derive(Deserialize)]
    struct Check {
        incident: Option<State>,
    }
    let path = format!("v1/runs/{}/check-incident", expected.decision_id);
    let path = if heartbeat {
        path
    } else {
        format!("{path}?kind={kind}")
    };
    let check: Check = policy.send(Method::POST, &path, Some(json!({}))).await?;
    if !check.incident.is_some_and(|current| {
        current.id == expected.id
            && current.decision_id == expected.decision_id
            && current.kind == kind
            && (!heartbeat || Some(current.last_sequence) == expected.last_sequence)
            && current.review_requested_at.is_some()
    }) {
        return Err(stale_incident());
    }
    Ok(())
}

async fn verify_delegated_incident(
    grant: &DispatchBudgetGrant,
    version: u8,
    binding: &ConductorBudgetMetering,
    job: &Job,
    expected: &JobIncident,
    kind: &str,
) -> Result<()> {
    if binding.decision_id != expected.decision_id {
        return Err(stale_incident());
    }
    #[derive(Deserialize)]
    struct Check {
        decision_id: String,
        incident_id: String,
        home: String,
        submission_key: String,
        submission_digest: String,
        current: bool,
        kind: Option<String>,
    }
    let mut path = if version == 2 {
        format!(
            "v1/runs/{}/delegated-usage-incident/{}",
            expected.decision_id, expected.id
        )
    } else {
        format!(
            "v1/runs/{}/delegated-run-incident/{}?kind={kind}",
            expected.decision_id, expected.id
        )
    };
    if let Some(sequence) = expected.last_sequence {
        path.push_str(&format!("&last_sequence={sequence}"));
    }
    let check: Check = dispatch_grant_client(grant)
        .ok_or_else(unavailable)?
        .send(Method::GET, &path, None)
        .await
        .ok_or_else(unavailable)?;
    if check.decision_id != expected.decision_id
        || check.incident_id != expected.id
        || check.home != binding.home
        || check.submission_key != job.submission.key
        || check.submission_digest != binding.submission_digest
        || (version >= 3 && check.kind.as_deref() != Some(kind))
    {
        return Err(unavailable());
    }
    if !check.current {
        return Err(stale_incident());
    }
    Ok(())
}

pub(crate) fn parse_usage_estimate(source: &str, setting: &str) -> Result<Value> {
    usage_estimate(source).ok_or_else(|| {
        Error::new(
            "configuration",
            format!(
                "{setting} requires positive runtime_seconds, tokens, or cost in the project currency"
            ),
        )
    })
}

pub(crate) fn saved_executable_evidence(submission_digest: &str) -> Value {
    json!({"schema_version": 1, "submission_digest": submission_digest})
}

pub(crate) fn bind_saved_continuation_budget(
    request: &mut Value,
    target: &crate::Submission,
) -> Result<()> {
    let digest = target.digest()?;
    let reference = &target.metadata[definition_registry::SAVED_WORKFLOW_REF];
    let context = request["context"].as_object_mut().ok_or_else(unavailable)?;
    context.remove("definition_id");
    context.insert("saved_workflow_reference".into(), reference.clone());
    context.insert(
        "saved_workflow_executable".into(),
        saved_executable_evidence(&digest),
    );
    request["parameters"]["child"] = request["context"].clone();
    request["parameters"]["saved_workflow_reference"] = reference.clone();
    request["parameters"]["intent_digest"] = json!(digest);
    Ok(())
}

pub(crate) fn guard_saved_plan(connection: &Connection, id: &str) -> Result<()> {
    let bound = connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM runner_job_budgets WHERE job_id=?
         AND json_type(request, '$.context.saved_workflow_executable')='object')",
        [id],
        |row| row.get::<_, bool>(0),
    )?;
    if bound {
        return Err(Error::new(
            "budget_saved_revision",
            "Launch a new saved revision to change this workflow plan",
        ));
    }
    Ok(())
}

pub(crate) fn attach_child_budget(
    connection: &Connection,
    job: &Job,
    request: &Value,
    registry_checked: bool,
) -> Result<()> {
    if registry_checked
        && let Some(reference) = definition_registry::budget_definition(&job.submission)
    {
        let mut request = request.clone();
        request["context"]["definition"] = reference.clone();
        attach(connection, job, &request)
    } else {
        attach(connection, job, request)
    }
}

pub(crate) fn attach(connection: &Connection, job: &Job, request: &Value) -> Result<()> {
    let mut request = request.clone();
    request["resource_id"] = json!(job.id);
    connection.execute(
        "INSERT INTO runner_job_budgets(job_id,request) VALUES (?,?)",
        params![job.id, serde_json::to_string(&request)?],
    )?;
    Ok(())
}

pub(crate) struct Budget {
    pub seq: i64,
    pub job_id: String,
    request: String,
    inflight: Option<String>,
    approval_id: Option<String>,
    pub decision_id: Option<String>,
    queue_ticket: Option<String>,
}

#[derive(Deserialize)]
struct Decision {
    schema_version: u8,
    effect: String,
    decision_id: String,
    reason: String,
    approval_id: Option<String>,
    started: Option<bool>,
    job_queue: Option<QueueTicket>,
    #[serde(default)]
    token_meter_required: bool,
    #[serde(default)]
    budget_recovery_required: bool,
}

impl Decision {
    fn validate(&self) -> Result<()> {
        if self.schema_version != 1 || !valid_id(&self.decision_id) || !valid_id(&self.reason) {
            return Err(unavailable());
        }
        Ok(())
    }
}

#[derive(Deserialize)]
struct ClosedAdmission {
    job_id: String,
    decision_id: String,
    started: Option<Decision>,
}

#[derive(Deserialize)]
struct QueueTicket {
    id: String,
}

#[derive(Deserialize)]
struct QueueStatus {
    id: String,
    state: String,
}

impl QueueStatus {
    async fn read(policy: &AdmissionPolicy, ticket: &str) -> Result<Self> {
        let path = format!("v1/job-queue/{ticket}");
        let queue: Self = policy.send(Method::GET, &path, None).await?;
        if queue.id != ticket {
            return Err(unavailable());
        }
        Ok(queue)
    }
}

pub(crate) fn token_meter_required(db: &Connection, job: &str) -> Result<bool> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM runner_token_meter_required WHERE job_id=?1
        UNION ALL SELECT 1 FROM conductor_job_metering WHERE job_id=?1
          AND json_extract(binding, '$.token_meter_required') = 1)",
        [job],
        |row| row.get(0),
    )?)
}

#[derive(Deserialize)]
struct Approval {
    approval_id: String,
    status: String,
}

/// A completed job is not sufficient when its budget reporter has yet to
/// acknowledge success. Only bound, terminal successes can release outputs.
#[derive(serde::Serialize)]
pub(crate) struct OutputSource {
    pub job_id: String,
    pub attempt_id: String,
    pub result_digest: String,
    pub budget_decision_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub conductor_binding: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub conductor_contract_digest: Option<String>,
}

// Match Sentinel's sorted, ASCII-escaped metering contract even for keys with
// non-BMP characters. The key itself must stay out of the child request.
fn conductor_contract_digest(home: &str, submission_digest: &str, key: &str) -> Result<String> {
    use sha2::{Digest, Sha256};
    let encoded = serde_json::to_string(&json!({
        "home": home, "submission_digest": submission_digest, "submission_key": key,
    }))?;
    let mut hash = Sha256::new();
    for unit in encoded.encode_utf16() {
        if unit < 0x7f {
            hash.update([unit as u8]);
        } else {
            hash.update(format!("\\u{unit:04x}"));
        }
    }
    Ok(format!("sha256:{:x}", hash.finalize()))
}

impl OutputSource {
    pub fn verify(&self, job: &Job) -> Result<()> {
        if job.id != self.job_id
            || job.state != JobState::Completed
            || job.cancel_requested
            || job.error.is_some()
            || job.attempt_id.as_ref() != Some(&self.attempt_id)
            || job.result.as_ref().map(digest).transpose()?.as_ref() != Some(&self.result_digest)
        {
            return Err(Error::new(
                "conflict",
                "The producing attempt or its result changed",
            ));
        }
        Ok(())
    }
}

pub(crate) async fn output_source(
    policy: Option<&AdmissionPolicy>,
    store: &Store,
    job: &Job,
) -> Result<OutputSource> {
    let mut source = OutputSource {
        job_id: job.id.clone(),
        attempt_id: job
            .attempt_id
            .clone()
            .ok_or_else(|| Error::new("input_mapping", "Missing producer attempt"))?,
        result_digest: digest(
            job.result
                .as_ref()
                .ok_or_else(|| Error::new("input_mapping", "Missing producer result"))?,
        )?,
        budget_decision_id: None,
        conductor_binding: None,
        conductor_contract_digest: None,
    };
    source.verify(job)?;
    let native = store
        .connection()?
        .query_row(
            "SELECT decision_id,closed FROM runner_job_budgets WHERE job_id=?",
            [&job.id],
            |row| Ok((row.get::<_, Option<String>>(0)?, row.get::<_, bool>(1)?)),
        )
        .optional()?;
    let (decision, outcome) = if let Some((decision, closed)) = native {
        if !closed {
            return Err(unavailable());
        }
        let decision = decision.ok_or_else(unavailable)?;
        let run = Run::read(policy.ok_or_else(unavailable)?, &decision).await?;
        (decision, run.status)
    } else if let Some(binding) = store.conductor_metering(&job.id)? {
        if binding.submission_digest != job.request_digest {
            return Err(conductor_metering_conflict());
        }
        source.conductor_binding = Some(digest(&json!([binding.home, binding.submission_digest]))?);
        source.conductor_contract_digest = Some(conductor_contract_digest(
            &binding.home,
            &binding.submission_digest,
            &job.submission.key,
        )?);
        let grant = conductor_dispatch_grant(&*store.connection()?, &job.id)?;
        let decision = binding.decision_id;
        let outcome = if let Some(grant) = grant {
            #[derive(Deserialize)]
            struct Receipt {
                decision_id: String,
                allowed: bool,
                reason: String,
                settlement: Option<String>,
                home: String,
                submission_key: String,
                submission_digest: String,
            }
            let receipt: Receipt = dispatch_grant_client(&grant)
                .ok_or_else(unavailable)?
                .send(
                    Method::GET,
                    &format!("v1/runs/{decision}/delegated-dispatch-budget"),
                    None,
                )
                .await
                .ok_or_else(unavailable)?;
            if receipt.home != binding.home
                || receipt.decision_id != decision
                || receipt.submission_key != job.submission.key
                || receipt.submission_digest != binding.submission_digest
                || receipt.allowed
                || receipt.reason != "budget_run_inactive"
            {
                return Err(unavailable());
            }
            receipt.settlement.ok_or_else(unavailable)?
        } else {
            Run::read(policy.ok_or_else(unavailable)?, &decision)
                .await?
                .status
        };
        (decision, outcome)
    } else {
        return Ok(source);
    };
    match outcome.as_str() {
        "succeeded" => source.budget_decision_id = Some(decision),
        "failed" | "reconciled" => {
            return Err(Error::new(
                "output_unsettled",
                "Sentinel did not record a successful producer run",
            ));
        }
        _ => return Err(unavailable()),
    }
    Ok(source)
}

#[derive(Deserialize)]
struct Run {
    #[serde(default)]
    heartbeat_time_required: bool,
    decision_id: String,
    status: String,
    last_sequence: u64,
    emergency_pool_id: Option<String>,
    emergency_binding: Option<Value>,
    wall_deadline_at: Option<String>,
}

impl Run {
    async fn read(policy: &AdmissionPolicy, decision: &str) -> Result<Self> {
        let run: Self = policy
            .send(Method::GET, &format!("v1/runs/{decision}"), None)
            .await?;
        if run.decision_id != decision || run.last_sequence == 0 {
            return Err(unavailable());
        }
        Ok(run)
    }

    fn running(&self) -> Result<bool> {
        match &*self.status {
            "running" => Ok(true),
            "succeeded" | "failed" | "reconciled" => Ok(false),
            _ => Err(unavailable()),
        }
    }
}

pub(crate) fn retain_chat_deadline(
    db: &Connection,
    job: &str,
    deadline: Option<&str>,
) -> Result<()> {
    let Some(deadline) = deadline else {
        return Ok(());
    };
    let legacy_milliseconds = || {
        db.query_row(
            "SELECT CAST(unixepoch(?, 'subsec') * 1000 AS INTEGER)",
            [deadline],
            |row| row.get::<_, Option<i64>>(0),
        )
    };
    let milliseconds = if let Some((whole_seconds, fraction)) = deadline.split_once('.')
        && whole_seconds
            .as_bytes()
            .get(10)
            .is_some_and(|separator| matches!(separator, b'T' | b' '))
    {
        // SQLite rounds fractional seconds. Keep three digits before parsing the
        // whole-second timestamp, so the local cutoff never exceeds Sentinel's.
        let digits = fraction.bytes().take_while(u8::is_ascii_digit).count();
        let precision = digits.min(3);
        let subsecond = fraction[..precision]
            .parse::<i64>()
            .map_err(|_| unavailable())?
            * 10_i64.pow((3 - precision) as u32);
        let timestamp = format!("{whole_seconds}{}", &fraction[digits..]);
        db.query_row(
            "SELECT unixepoch(?) * 1000 + ?",
            params![timestamp, subsecond],
            |row| row.get(0),
        )?
    } else {
        legacy_milliseconds()?
    }
    .filter(|value| *value > 0)
    .ok_or_else(unavailable)?;
    db.execute(
        "INSERT OR IGNORE INTO runner_chat_deadlines VALUES (?,?)",
        params![job, milliseconds],
    )?;
    let retained: i64 = db.query_row(
        "SELECT deadline_at FROM runner_chat_deadlines WHERE job_id=?",
        [job],
        |row| row.get(0),
    )?;
    if retained != milliseconds {
        if legacy_milliseconds()? != Some(retained) {
            return Err(Error::new(
                "budget_owner_conflict",
                "The retained workflow deadline changed",
            ));
        }
        if milliseconds < retained {
            db.execute(
                "UPDATE runner_chat_deadlines SET deadline_at=? WHERE job_id=?",
                params![milliseconds, job],
            )?;
        }
    }
    Ok(())
}

pub(crate) fn retain_conductor_chat_admission(
    db: &Connection,
    job: &str,
    admission: ConductorChatAdmission<'_>,
) -> Result<()> {
    retain_chat_deadline(db, job, admission.deadline)?;
    if let Some(grant) = admission.grant {
        db.execute(
            "INSERT OR IGNORE INTO conductor_chat_budget_grants VALUES (?,?,?)",
            params![job, grant.origin, grant.token],
        )?;
        let retained: bool = db.query_row(
            "SELECT origin=? AND token=? FROM conductor_chat_budget_grants WHERE job_id=?",
            params![grant.origin, grant.token, job],
            |row| row.get(0),
        )?;
        if !retained {
            return Err(Error::new(
                "budget_owner_conflict",
                "The retained workflow dispatch grant changed",
            ));
        }
    }
    if let Some(authority) = admission.authority {
        db.execute(
            "INSERT OR IGNORE INTO conductor_chat_budget_authorities VALUES (?,?)",
            params![job, authority],
        )?;
        let retained: String = db.query_row(
            "SELECT authority FROM conductor_chat_budget_authorities WHERE job_id=?",
            [job],
            |row| row.get(0),
        )?;
        if retained != authority {
            return Err(Error::new(
                "budget_owner_conflict",
                "The retained chat budget reporting authority changed",
            ));
        }
    }
    Ok(())
}

pub(crate) fn workflow_deadline(db: &Connection, job: &str) -> Result<Option<i64>> {
    Ok(db.query_row(
        "WITH RECURSIVE lineage(id) AS (SELECT ?1 UNION ALL
            SELECT job_id FROM composition_calls JOIN lineage ON child_id=lineage.id)
         SELECT MIN(deadline_at) FROM runner_chat_deadlines JOIN lineage ON job_id=id",
        [job],
        |row| row.get(0),
    )?)
}

fn workflow_deadline_elapsed(db: &Connection, job: &str) -> Result<bool> {
    Ok(workflow_deadline(db, job)?.is_some_and(|deadline| deadline <= now()))
}

fn deadline_exceeded(operation: &str) -> Error {
    Error::new(
        DEADLINE_EXCEEDED,
        format!("The workflow deadline elapsed before {operation}"),
    )
}

pub(crate) fn check_workflow_deadline(db: &Connection, job: &str, operation: &str) -> Result<()> {
    if workflow_deadline_elapsed(db, job)? {
        return Err(deadline_exceeded(operation));
    }
    Ok(())
}

pub(crate) async fn wait_for_workflow_deadline(store: &Store, job: &str, operation: &str) -> Error {
    loop {
        let deadline = match store
            .connection()
            .and_then(|db| workflow_deadline(&db, job))
        {
            Ok(Some(deadline)) => deadline,
            Ok(None) => return std::future::pending().await,
            Err(error) => return error,
        };
        let remaining = deadline.saturating_sub(now());
        if remaining <= 0 {
            return deadline_exceeded(operation);
        }
        tokio::time::sleep(std::time::Duration::from_millis(remaining.min(1_000) as u64)).await;
    }
}

pub(crate) async fn verify_conductor_emergency(
    policy: &AdmissionPolicy,
    metering: &ConductorBudgetMetering,
    submission: &Submission,
    emergency: &Value,
) -> Result<()> {
    let run = Run::read(policy, &metering.decision_id).await?;
    if !run.running()?
        || run.emergency_pool_id.as_deref() != emergency["pool_id"].as_str()
        || run.emergency_binding
            != Some(json!({
                "schema_version": 1,
                "home": metering.home,
                "submission_digest": metering.submission_digest,
                "submission_key": submission.key,
            }))
    {
        return Err(Error::new(
            "budget_owner_conflict",
            "Sentinel did not confirm emergency capacity for this exact workflow submission",
        ));
    }
    Ok(())
}

#[derive(Deserialize)]
struct RunReceipt {
    observed_at_ms: Option<i64>,
    event_id: String,
    decision_id: String,
    kind: String,
    sequence: u64,
}

impl Store {
    pub(crate) fn conductor_metering(&self, id: &str) -> Result<Option<ConductorBudgetMetering>> {
        conductor_metering(&*self.connection()?, id)
    }

    pub(crate) fn budget_home(&self) -> Result<String> {
        let c = self.connection()?;
        c.execute(
            "INSERT OR IGNORE INTO runner_budget_home VALUES (1,?)",
            [format!("runner-{}", Uuid::new_v4())],
        )?;
        Ok(c.query_row(
            "SELECT id FROM runner_budget_home WHERE singleton=1",
            [],
            |row| row.get(0),
        )?)
    }

    pub(crate) fn inspect_workflow_budget_job(
        &self,
        id: &str,
        effect: Option<&Value>,
    ) -> Result<Option<Value>> {
        let mut c = self.connection()?;
        let tx = c.transaction()?;
        let budget: Option<(Option<String>, bool, String)> = tx
            .query_row(
                "SELECT decision_id,closed,json_extract(request,'$.operation') FROM runner_job_budgets
             WHERE job_id=? AND json_extract(request,'$.operation') IN ('job.run','runner.child.run')",
                [id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()?;
        let conductor = if budget.is_none() {
            conductor_metering(&tx, id)?
        } else {
            None
        };
        if budget.is_none() && conductor.is_none() {
            return Ok(None);
        }
        let job = get(&tx, id)?;
        let meter_required = token_meter_required(&tx, id)?;
        if let Some(effect) = effect {
            let native = job.submission.workflow["format"] == "aixand.chat-workflow"
                && crate::native::ChatWorkflow::parse(&job.submission.workflow)
                    .is_ok_and(|plan| plan.token_meterable());
            let step = effect["step"]["id"].as_str();
            let request: Option<(Option<String>, bool)> = tx
                .query_row(
                    "SELECT request, COALESCE(json_type(definition,'$.retry_policy')='object',0)
                     FROM operation_runs WHERE job_id=? AND invocation=?
                     AND (? OR json_extract(definition,'$.step.operation.id')='aixand.project.chat')",
                    params![id, step, native],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?;
            let changed = || {
                Error::new(
                    "effect_binding_changed",
                    "Workflow metering requires the current Runner's exact accepted chat effect",
                )
            };
            let (Some(request), retryable) = request.ok_or_else(changed)? else {
                return Err(changed());
            };
            let retained: Value = serde_json::from_str(&request)?;
            let mut effect = effect.clone();
            let proof = effect
                .as_object_mut()
                .and_then(|fields| fields.remove("retry_attempt"));
            if retained != effect || job.cancel_requested {
                return Err(changed());
            }
            if proof.is_some() || meter_required && retryable {
                let checkpoint = crate::store::read_checkpoint(&tx, id)?;
                let attempt = checkpoint["graph_retries"]
                    .get(step.ok_or_else(changed)?)
                    .cloned()
                    .ok_or_else(changed)?;
                let attempt: crate::plans::RetryAttempt = serde_json::from_value(attempt)?;
                if !retryable
                    || attempt.exhausted
                    || !attempt.owner_receipts
                    || !matches!(attempt.handoff, crate::plans::DispatchHandoff::Claimed(_))
                    || proof != Some(json!({"id":attempt.id,"ordinal":attempt.ordinal}))
                {
                    return Err(changed());
                }
            }
        }
        let mut view = json!({
            "id":id,"state":job.state,"attempt_id":job.attempt_id,
            "cancel_requested":job.cancel_requested,"submission_key":job.submission.key,
        });
        if meter_required {
            view["token_meter_required"] = json!(true);
        }
        if let Some((decision_id, closed, operation)) = budget {
            view["decision_id"] = json!(decision_id);
            view["closed"] = json!(closed);
            if operation == "runner.child.run" {
                view["budget_operation"] = json!(operation);
            }
        } else if let Some(conductor) = conductor {
            view["decision_id"] = json!(conductor.decision_id);
            view["closed"] = json!(job.state.settled() && job.state != JobState::Uncertain);
            view["conductor_metering"] = json!({"submission_digest":conductor.submission_digest});
        }
        Ok(Some(view))
    }

    pub(crate) fn legacy_workflow_budget_jobs(
        &self,
        after: i64,
        limit: usize,
        include_children: bool,
    ) -> Result<Value> {
        crate::store::page(after, limit)?;
        let c = self.connection()?;
        let mut query = c.prepare(
            "SELECT j.seq,j.id,b.decision_id,json_extract(b.request,'$.operation')
             FROM jobs j JOIN runner_job_budgets b ON b.job_id=j.id
             WHERE j.seq>? AND b.closed=0 AND b.decision_id IS NOT NULL
               AND json_extract(b.request,'$.operation') IN ('job.run','runner.child.run')
               AND (? OR json_extract(b.request,'$.operation')='job.run')
               AND json_extract(b.request,'$.context.runner_budget_home') IS NULL
             ORDER BY j.seq LIMIT ?",
        )?;
        let rows = query
            .query_map(params![after, include_children, limit as i64 + 1], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                ))
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let next = (rows.len() > limit).then(|| rows[limit - 1].0);
        let runs: Vec<_> = rows
            .into_iter()
            .take(limit)
            .map(|(_, job, decision, operation)| {
                let mut found = json!({"job_id":job,"decision_id":decision});
                if operation == "runner.child.run" {
                    found["budget_operation"] = json!(operation);
                }
                found
            })
            .collect();
        Ok(json!({"runs":runs,"next_after":next}))
    }

    pub(crate) fn root_budget(&self, id: &str) -> Result<Option<Value>> {
        let connection = self.connection()?;
        Ok(connection
            .query_row(
                "SELECT approval_id,decision_id,closed,queue_ticket FROM runner_job_budgets
                 WHERE job_id=? AND json_extract(request,'$.operation')='job.run'",
                [id],
                |row| {
                    let approval: Option<String> = row.get(0)?;
                    let decision: Option<String> = row.get(1)?;
                    let closed: bool = row.get(2)?;
                    let state = if closed {
                        "closed"
                    } else if decision.is_some() {
                        "started"
                    } else if approval.is_some() {
                        "awaiting_approval"
                    } else {
                        "pending"
                    };
                    let mut view =
                        json!({"state":state,"approval_id":approval,"decision_id":decision});
                    if let Some(ticket) = row.get::<_, Option<String>>(3)? {
                        view["queue_id"] = json!(ticket);
                    }
                    Ok(view)
                },
            )
            .optional()?)
    }

    pub(crate) fn job_budgets(
        &self,
        after: i64,
        limit: usize,
        settled_only: bool,
    ) -> Result<Vec<Budget>> {
        let connection = self.connection()?;
        let mut query = connection.prepare(
            "SELECT j.seq,j.id,b.request,b.inflight,b.approval_id,b.decision_id,b.queue_ticket
             FROM runner_job_budgets b JOIN jobs j ON j.id=b.job_id
             WHERE j.seq>? AND b.closed=0
               AND (?=0 OR j.state IN ('completed','failed','cancelled','blocked'))
               AND ((b.decision_id IS NULL AND (j.state!='queued' OR j.cancel_requested=1 OR b.heartbeat_at<=?3))
                 OR (b.decision_id IS NOT NULL AND j.state!='uncertain'
                   AND (j.state NOT IN ('queued','running') OR b.heartbeat_at<=?3)))
             ORDER BY j.seq LIMIT ?",
        )?;
        let rows = query.query_map(params![after, settled_only, now(), limit as i64], |row| {
            Ok(Budget {
                seq: row.get(0)?,
                job_id: row.get(1)?,
                request: row.get(2)?,
                inflight: row.get(3)?,
                approval_id: row.get(4)?,
                decision_id: row.get(5)?,
                queue_ticket: row.get(6)?,
            })
        })?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Keep the existing operation signature explicit"
    )]
    fn start_job_budget(
        &self,
        job: &str,
        decision: &str,
        operation: &str,
        meter_required: bool,
        recovery_required: bool,
        wall_deadline_at: Option<&str>,
        mut rejection: Option<Error>,
    ) -> Result<()> {
        let mut connection = self.connection()?;
        let tx = connection.transaction()?;
        tx.execute(
            "UPDATE runner_job_budgets SET decision_id=?,inflight=NULL,queue_ticket=NULL,heartbeat_at=? WHERE job_id=?",
            params![decision, now() + HEARTBEAT_INTERVAL_MS, job],
        )?;
        retain_chat_deadline(&tx, job, wall_deadline_at)?;
        if meter_required {
            tx.execute("INSERT INTO runner_token_meter_required VALUES (?)", [job])?;
            let revised: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM plan_revisions WHERE job_id=? AND revision>1)",
                [job],
                |row| row.get(0),
            )?;
            if revised && rejection.is_none() {
                rejection = Some(Error::new(
                    "budget_metering_revision",
                    "Admit the revised workflow under a new run to verify its token meter",
                ));
            }
        }
        if recovery_required {
            tx.execute(
                "INSERT INTO runner_budget_recovery_required VALUES (?)",
                [job],
            )?;
        }
        event(
            &tx,
            job,
            if operation == "job.run" {
                "job_budget_started"
            } else {
                "child_budget_started"
            },
            &json!({"decision_id":decision}),
        )?;
        if let Some(error) = rejection {
            let mut retained = get(&tx, job)?;
            if retained.state == JobState::Queued {
                settle(
                    &tx,
                    &mut retained,
                    JobState::Blocked,
                    None,
                    Some(serde_json::to_value(error)?),
                )?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    fn job_budget_pending(
        &self,
        job: &str,
        approval: &str,
        decision: &str,
        operation: &str,
        ticket: Option<&str>,
    ) -> Result<()> {
        let mut connection = self.connection()?;
        let tx = connection.transaction()?;
        let previous: Option<String> = tx.query_row(
            "SELECT approval_id FROM runner_job_budgets WHERE job_id=?",
            [job],
            |row| row.get(0),
        )?;
        tx.execute(
            "UPDATE runner_job_budgets SET approval_id=?,inflight=NULL,queue_ticket=?,heartbeat_at=? WHERE job_id=?",
            params![approval, ticket, now() + ADMISSION_POLL_INTERVAL_MS, job],
        )?;
        if previous.as_deref() != Some(approval) {
            event(
                &tx,
                job,
                "policy_approval_required",
                &json!({"operation":operation,"approval_id":approval,"decision_id":decision}),
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    fn delay_job_budget(&self, job: &str, ticket: &str) -> Result<()> {
        self.connection()?.execute(
            "UPDATE runner_job_budgets SET queue_ticket=?, heartbeat_at=? WHERE job_id=?",
            params![ticket, now() + ADMISSION_POLL_INTERVAL_MS, job],
        )?;
        Ok(())
    }

    fn finish_unstarted_job_budget(
        &self,
        id: &str,
        denial: Option<Value>,
        closed: bool,
    ) -> Result<Option<String>> {
        let mut connection = self.connection()?;
        let tx = connection.transaction()?;
        let mut job = get(&tx, id)?;
        if job.state == JobState::Queued
            && let Some(error) = denial
        {
            settle(&tx, &mut job, JobState::Blocked, None, Some(error))?;
        }
        let inflight = if closed {
            tx.execute(
                "UPDATE runner_job_budgets SET closed=1,inflight=NULL WHERE job_id=?",
                [id],
            )?;
            None
        } else {
            tx.query_row(
                "SELECT inflight FROM runner_job_budgets WHERE job_id=?",
                [id],
                |row| row.get(0),
            )?
        };
        tx.commit()?;
        Ok(inflight)
    }

    fn close_job_budget(&self, id: &str, denial: Option<Value>) -> Result<()> {
        self.finish_unstarted_job_budget(id, denial, true)?;
        Ok(())
    }

    fn close_settled_job_budget(&self, job: &str) -> Result<()> {
        self.close_job_budget(
            job,
            Some(json!({"code":"budget_closed","message":"The Sentinel run is already settled"})),
        )
    }
}

impl Budget {
    async fn expire_unstarted(&self, policy: &AdmissionPolicy, store: &Store) -> Result<()> {
        self.retire(
            policy,
            store,
            Some(json!({
                "code":DEADLINE_EXCEEDED,
                "message":"The workflow deadline elapsed before budget admission",
            })),
        )
        .await
    }

    async fn retire(
        &self,
        policy: &AdmissionPolicy,
        store: &Store,
        denial: Option<Value>,
    ) -> Result<()> {
        // Keep the exact attempt until Sentinel has fenced it and returned any retained start.
        let inflight = store.finish_unstarted_job_budget(&self.job_id, denial, false)?;
        let request: Value = serde_json::from_str(&self.request)?;
        let mut body = json!({"request":request});
        if let Some(inflight) = inflight {
            let attempt: Value = serde_json::from_str(&inflight)?;
            for field in ["evaluation_key", "start_timeout_seconds", "approval_id"] {
                if let Some(value) = attempt.get(field) {
                    body[field] = value.clone();
                }
            }
        }
        let closed: ClosedAdmission = policy
            .send(
                Method::POST,
                "v1/runner-budget-admissions/close",
                Some(body),
            )
            .await?;
        if closed.job_id != self.job_id || !valid_id(&closed.decision_id) {
            return Err(unavailable());
        }
        let Some(decision) = closed.started else {
            return store.close_job_budget(&self.job_id, None);
        };
        decision.validate()?;
        if decision.effect != "ALLOW" || decision.started != Some(true) {
            return Err(unavailable());
        }
        let run = Run::read(policy, &decision.decision_id).await?;
        let operation = request["operation"].as_str().ok_or_else(unavailable)?;
        store.start_job_budget(
            &self.job_id,
            &decision.decision_id,
            operation,
            decision.token_meter_required,
            decision.budget_recovery_required,
            run.wall_deadline_at.as_deref(),
            None,
        )?;
        let job = store.get(&self.job_id)?;
        self.report(policy, store, &job, &decision.decision_id)
            .await
    }

    async fn parent_budget_allows_start(
        &self,
        policy: &AdmissionPolicy,
        store: &Store,
    ) -> Result<bool> {
        match verify_composition_budgets(
            Some(policy),
            store,
            &self.job_id,
            false,
            "subworkflow budget admission",
        )
        .await
        {
            Ok(()) => Ok(true),
            Err(error)
                if matches!(
                    error.code.as_str(),
                    DEADLINE_EXCEEDED | BUDGET_DISPATCH_BLOCKED
                ) =>
            {
                self.retire(policy, store, Some(serde_json::to_value(error)?))
                    .await?;
                Ok(false)
            }
            Err(error) => {
                if error.code == "policy_unavailable"
                    && self.inflight.is_some()
                    && let Some(ticket) = &self.queue_ticket
                    && QueueStatus::read(policy, ticket).await?.state == "admitted"
                {
                    // A retained acceptance can be reconciled without another dispatch grant.
                    return Ok(true);
                }
                Err(error)
            }
        }
    }

    pub(crate) async fn reconcile(
        &self,
        policy: &AdmissionPolicy,
        store: &Store,
        registry: Option<&DefinitionRegistry>,
        saved: Option<&SavedWorkflowRegistry>,
        metering_home: &str,
        engine: &dyn Engine,
    ) -> Result<()> {
        let job = store.get(&self.job_id)?;
        if let Some(decision) = &self.decision_id {
            return self.report(policy, store, &job, decision).await;
        }
        if job.state != JobState::Queued || job.cancel_requested {
            return self.retire(policy, store, None).await;
        }
        if workflow_deadline_elapsed(&*store.connection()?, &job.id)? {
            return self.expire_unstarted(policy, store).await;
        }
        let request: Value = serde_json::from_str(&self.request)?;
        let operation = request["operation"].as_str().ok_or_else(unavailable)?;
        let root = operation == "job.run";
        let continuation = request["context"]["conductor_operation"] == "runner.continuation.admit";
        let proof = request["context"].get("saved_workflow_executable");
        let lock_definition = || {
            // A composition's in-graph children use its accepted snapshot.
            // A continuation admits a separate submission and its own pins.
            if !root && !continuation {
                return Ok(definition_registry::RegistryLease::default());
            }
            let lease = if continuation
                && job
                    .submission
                    .metadata
                    .get(definition_registry::SAVED_CONTINUATION)
                    .is_some()
            {
                if proof.is_none() {
                    return Err(definition_registry::saved_executable_mismatch());
                }
                let registration = store
                    .connection()?
                    .query_row(
                        "SELECT request_digest FROM continuations
                     WHERE id=? AND parent_id=? AND child_id=? AND state='submitted'",
                        params![
                            request["context"]["continuation_id"].as_str(),
                            request["context"]["parent_job_id"].as_str(),
                            job.id,
                        ],
                        |row| row.get::<_, String>(0),
                    )
                    .optional()?
                    .ok_or_else(definition_registry::saved_executable_mismatch)?;
                definition_registry::lock_saved_continuation(
                    saved,
                    &job.submission,
                    metering_home,
                    &registration,
                )?
            } else {
                definition_registry::lock_submission(
                    registry,
                    saved,
                    &job.submission,
                    root.then_some(metering_home),
                )?
            };
            if let Some(evidence) = proof
                && (!lease.saved_executable()
                    || evidence != &saved_executable_evidence(&job.request_digest)
                    || request["parameters"]["intent_digest"] != job.request_digest)
            {
                return Err(definition_registry::saved_executable_mismatch());
            }
            Ok(lease)
        };
        if self.inflight.is_none()
            && crate::composition::recovery_pending(&*store.connection()?, &job.id)?
        {
            return Ok(());
        }
        if let Err(error) = lock_definition() {
            if error.code == "definition_unavailable"
                || !definition_registry::admission_error(&error)
            {
                return Err(error);
            }
            return self
                .retire(policy, store, Some(serde_json::to_value(error)?))
                .await;
        }
        if let Some(home) = request["context"]["runner_budget_home"].as_str() {
            engine
                .qualify_token_meter(
                    &job.submission,
                    json!({
                        "schema_version":1, "home":home, "submission_digest":job.request_digest,
                        "submission_key":job.submission.key,
                    }),
                )
                .await;
        }
        let body = if let Some(exact) = &self.inflight {
            if self.queue_ticket.is_some()
                && !self.parent_budget_allows_start(policy, store).await?
            {
                return Ok(());
            }
            serde_json::from_str(exact)?
        } else {
            if let Some(approval_id) = &self.approval_id {
                if let Some(ticket) = &self.queue_ticket {
                    let queue = QueueStatus::read(policy, ticket).await?;
                    if matches!(queue.state.as_str(), "expired" | "withdrawn") {
                        return self.retire(policy, store, Some(json!({
                            "code":"policy_denied","message":"The job is no longer waiting for budget capacity",
                            "reason":format!("budget_queue_{}", queue.state),
                        }))).await;
                    }
                }
                let approval: Approval = policy
                    .send(
                        Method::GET,
                        &format!("v1/approvals/{approval_id}/status"),
                        None,
                    )
                    .await?;
                if &approval.approval_id != approval_id {
                    return Err(unavailable());
                }
                match &*approval.status {
                    "pending" | "approved" | "redeemed" | "superseded" => (),
                    "rejected" | "expired" | "closed" => {
                        return self.retire(policy, store, Some(json!({"code":"policy_denied","message":"Budget approval ended","approval_id":approval_id}))).await;
                    }
                    _ => return Err(unavailable()),
                }
            }
            // Keep the original evaluation namespace for retained child jobs.
            let namespace = if root {
                "runner-root-job-budget"
            } else {
                "runner-child-job-budget"
            };
            let mut body = json!({
                "request":request,
                "evaluation_key":digest(&json!([namespace,request,self.approval_id]))?,
                "start_timeout_seconds":HEARTBEAT_TIMEOUT,
            });
            if let Some(approval) = &self.approval_id {
                body["approval_id"] = json!(approval);
            }
            if !self.parent_budget_allows_start(policy, store).await? {
                return Ok(());
            }
            let stored = {
                let db = store.connection()?;
                if crate::composition::recovery_pending(&db, &job.id)? {
                    return Ok(());
                }
                db.execute(
                    "UPDATE runner_job_budgets SET inflight=? WHERE job_id=? AND EXISTS(
                       SELECT 1 FROM jobs WHERE id=? AND state='queued' AND cancel_requested=0)",
                    params![serde_json::to_string(&body)?, job.id, job.id],
                )?
            };
            if stored == 0 {
                return self.retire(policy, store, None).await;
            }
            body
        };
        let latest = store.get(&job.id)?;
        if latest.state != JobState::Queued || latest.cancel_requested {
            return self.retire(policy, store, None).await;
        }
        let deadline = workflow_deadline(&*store.connection()?, &job.id)?;
        if deadline.is_some_and(|deadline| deadline <= now()) {
            return self.expire_unstarted(policy, store).await;
        }
        let decision: Decision = policy.evaluate_runner_budget(body, deadline).await?;
        decision.validate()?;
        let latest = store.get(&job.id)?;
        if latest.state != JobState::Queued || latest.cancel_requested {
            return self.retire(policy, store, None).await;
        }
        match &*decision.effect {
            "ALLOW" if decision.started == Some(true) => {
                let run = Run::read(policy, &decision.decision_id).await?;
                if !run.running()? {
                    return store.close_settled_job_budget(&job.id);
                }
                {
                    let (_guard, mut rejection) = match lock_definition() {
                        Ok(guard) => (Some(guard), None),
                        Err(error)
                            if error.code != "definition_unavailable"
                                && definition_registry::admission_error(&error) =>
                        {
                            (None, Some(error))
                        }
                        Err(error) => return Err(error),
                    };
                    if decision.budget_recovery_required
                        && !policy.workflow_controls()
                        && rejection.is_none()
                    {
                        rejection = Some(Error::new(
                            "budget_owner_conflict",
                            "Enable Runner workflow controls for a protected budget",
                        ));
                    }
                    store.start_job_budget(
                        &job.id,
                        &decision.decision_id,
                        operation,
                        decision.token_meter_required,
                        decision.budget_recovery_required,
                        run.wall_deadline_at.as_deref(),
                        rejection,
                    )?;
                }
                let job = store.get(&job.id)?;
                if job.state.settled() {
                    self.report(policy, store, &job, &decision.decision_id)
                        .await?;
                }
                Ok(())
            }
            "DENY" if decision.reason == "budget_queue_waiting" => {
                let ticket = decision
                    .job_queue
                    .filter(|ticket| valid_id(&ticket.id))
                    .ok_or_else(unavailable)?;
                store.delay_job_budget(&job.id, &ticket.id)
            }
            "DENY" if decision.reason == "budget_admission_deadline_elapsed" => {
                self.expire_unstarted(policy, store).await
            }
            "DENY" => {
                self.retire(
                    policy,
                    store,
                    Some(json!({
                        "code":"policy_denied","message":"Sentinel denied the job budget",
                        "decision_id":decision.decision_id,"reason":decision.reason,
                    })),
                )
                .await
            }
            "REQUIRE_APPROVAL" => {
                let approval = decision
                    .approval_id
                    .filter(|id| valid_id(id))
                    .ok_or_else(unavailable)?;
                let ticket = decision.job_queue.as_ref().map(|ticket| ticket.id.as_str());
                if ticket.is_some_and(|id| !valid_id(id)) {
                    return Err(unavailable());
                }
                store.job_budget_pending(
                    &job.id,
                    &approval,
                    &decision.decision_id,
                    operation,
                    ticket,
                )
            }
            _ => Err(unavailable()),
        }
    }

    async fn report(
        &self,
        policy: &AdmissionPolicy,
        store: &Store,
        job: &Job,
        decision: &str,
    ) -> Result<()> {
        // Capture the owner's sample before the round trip to read the run.
        let observed = now();
        let kind = match job.state {
            JobState::Uncertain => return Ok(()),
            JobState::Queued | JobState::Running => "heartbeat",
            JobState::Completed => "succeeded",
            JobState::Failed | JobState::Cancelled | JobState::Blocked => "failed",
        };
        let run = Run::read(policy, decision).await?;
        if !run.running()? {
            return store.close_settled_job_budget(&job.id);
        }
        let sequence = run.last_sequence.checked_add(1).ok_or_else(unavailable)?;
        let event_id = format!("{kind}:{decision}:{sequence}");
        let mut event = json!({
            "schema_version":1,"event_id":event_id,"decision_id":decision,"kind":kind,"sequence":sequence,
        });
        let timed = kind == "heartbeat" && run.heartbeat_time_required;
        if timed {
            event["observed_at_ms"] = json!(observed);
        }
        let receipt: RunReceipt = policy.send(Method::POST, "v1/events", Some(event)).await?;
        if (timed && receipt.observed_at_ms != Some(observed))
            || receipt.event_id != event_id
            || receipt.decision_id != decision
            || receipt.kind != kind
            || receipt.sequence != sequence
        {
            return Err(unavailable());
        }
        if kind != "heartbeat" {
            return store.close_job_budget(&job.id, None);
        }
        let mut connection = store.connection()?;
        let tx = connection.transaction()?;
        retain_chat_deadline(&tx, &job.id, run.wall_deadline_at.as_deref())?;
        tx.execute(
            "UPDATE runner_job_budgets SET heartbeat_at=? WHERE job_id=?",
            params![now() + HEARTBEAT_INTERVAL_MS, job.id],
        )?;
        tx.commit()?;
        Ok(())
    }
}

#[cfg(test)]
mod discovery_tests {
    use super::*;
    use crate::Submission;

    #[test]
    fn contract_digest_matches_the_original_sentinel_encoding() -> Result<()> {
        assert_eq!(
            conductor_contract_digest(
                "runner-home",
                &format!("sha256:{}", "a".repeat(64)),
                "build-🦀-é-\u{7f}-\n-\""
            )?,
            "sha256:50e9b93bf2261e88712d62080043077eccf9a2c4811861a2c252cdd7259266d7"
        );
        Ok(())
    }

    #[test]
    fn wall_deadline_truncates_fractional_milliseconds_and_tightens_a_legacy_cutoff() -> Result<()>
    {
        let home = tempfile::tempdir()?;
        let store = Store::open(&home.path().join("jobs.sqlite3"))?;
        let (job, _) = store.submit(
            Submission {
                key: "fractional-deadline".into(),
                workflow: json!({}),
                inputs: json!({}),
                metadata: json!({}),
            },
            "engine",
        )?;
        let db = store.connection()?;
        const TIMESTAMP: &str = "2030-01-01T02:00:00.439900+02:00";
        const CUTOFF: i64 = 1_893_456_000_439;
        retain_chat_deadline(&db, &job.id, Some(TIMESTAMP))?;
        assert_eq!(workflow_deadline(&db, &job.id)?, Some(CUTOFF));

        db.execute(
            "UPDATE runner_chat_deadlines SET deadline_at=CAST(unixepoch(?, 'subsec') * 1000 AS INTEGER)
             WHERE job_id=?",
            params![TIMESTAMP, job.id],
        )?;
        assert_eq!(workflow_deadline(&db, &job.id)?, Some(CUTOFF + 1));
        retain_chat_deadline(&db, &job.id, Some(TIMESTAMP))?;
        assert_eq!(workflow_deadline(&db, &job.id)?, Some(CUTOFF));
        let error = retain_chat_deadline(&db, &job.id, Some("2030-01-01T02:00:01.439900+02:00"))
            .unwrap_err();
        assert_eq!(error.code, "budget_owner_conflict");
        Ok(())
    }

    #[test]
    fn conductor_metering_is_retained_with_the_job_and_cannot_be_rebound() {
        let home = tempfile::tempdir().unwrap();
        let path = home.path().join("runner.sqlite3");
        let store = Store::open(&path).unwrap();
        let submission = Submission {
            key: "metered".into(),
            workflow: json!({}),
            inputs: json!({}),
            metadata: json!({}),
        };
        let binding = ConductorBudgetMetering {
            home: store.budget_home().unwrap(),
            submission_digest: submission.digest().unwrap(),
            decision_id: "metered-decision".into(),
            token_meter_required: false,
            recovery_authority: None,
            delegated_recovery: false,
        };
        let chat_admission = ConductorChatAdmission {
            deadline: Some("2099-01-01T00:00:00+00:00"),
            authority: Some("original-authority"),
            grant: None,
        };
        let (job, replayed) = store
            .submit_with_accounting(
                submission.clone(),
                "test-engine",
                None,
                Some(&binding),
                chat_admission,
                false,
            )
            .unwrap();
        assert!(!replayed);
        let reopened = Store::open(&path).unwrap();
        assert_eq!(reopened.conductor_metering(&job.id).unwrap(), Some(binding));
        let binding = reopened.conductor_metering(&job.id).unwrap().unwrap();
        let (same, replayed) = reopened
            .submit_with_accounting(
                submission.clone(),
                "test-engine",
                None,
                Some(&binding),
                Default::default(),
                false,
            )
            .unwrap();
        assert!(replayed);
        assert_eq!(same.id, job.id);
        let error = reopened
            .verify_conductor_metering(
                &job.id,
                &binding,
                ConductorChatAdmission {
                    deadline: Some("2099-01-02T00:00:00+00:00"),
                    ..chat_admission
                },
            )
            .unwrap_err();
        assert_eq!(error.code, "budget_owner_conflict");
        let error = reopened
            .verify_conductor_metering(
                &job.id,
                &binding,
                ConductorChatAdmission {
                    authority: Some("different-authority"),
                    ..chat_admission
                },
            )
            .unwrap_err();
        assert_eq!(error.code, "budget_owner_conflict");
        reopened
            .verify_conductor_metering(&job.id, &binding, chat_admission)
            .unwrap();

        let wrong = ConductorBudgetMetering {
            decision_id: "other-decision".into(),
            ..binding
        };
        let error = reopened
            .submit_with_accounting(
                submission.clone(),
                "test-engine",
                None,
                Some(&wrong),
                Default::default(),
                false,
            )
            .unwrap_err();
        assert_eq!(error.code, "budget_metering_conflict");
        let duplicate = Submission {
            key: "duplicate".into(),
            ..submission
        };
        let binding = ConductorBudgetMetering {
            submission_digest: duplicate.digest().unwrap(),
            decision_id: "metered-decision".into(),
            ..wrong
        };
        let error = reopened
            .submit_with_accounting(
                duplicate,
                "test-engine",
                None,
                Some(&binding),
                Default::default(),
                false,
            )
            .unwrap_err();
        assert_eq!(error.code, "budget_metering_conflict");
        assert!(reopened.lookup("duplicate").unwrap().is_none());
    }

    #[test]
    fn budget_home_survives_reopen_and_legacy_scan_excludes_tagged_or_closed_jobs() {
        let home = tempfile::tempdir().unwrap();
        let path = home.path().join("runner.sqlite3");
        let store = Store::open(&path).unwrap();
        let identity = store.budget_home().unwrap();
        let add = |key: &str, operation: &str, context: Value| {
            let decision_id = format!("run-{key}");
            let (job, _) = store
                .submit_with_budget(
                    Submission {
                        key: key.into(),
                        workflow: json!({}),
                        inputs: json!({}),
                        metadata: json!({}),
                    },
                    "test-engine",
                    Some(&json!({ "operation":operation, "context":context })),
                )
                .unwrap();
            store
                .start_job_budget(&job.id, &decision_id, operation, false, false, None, None)
                .unwrap();
            json!({ "job_id":job.id, "decision_id":decision_id })
        };
        let first = add("first", "job.run", json!({}));
        let second = add("second", "job.run", json!({}));
        let tagged = add("tagged", "job.run", json!({"runner_budget_home":identity}));
        let mut child = add("child", "runner.child.run", json!({}));
        child["budget_operation"] = json!("runner.child.run");
        add(
            "tagged-child",
            "runner.child.run",
            json!({"runner_budget_home":identity}),
        );
        let closed = add("closed", "job.run", json!({}));
        store
            .close_job_budget(closed["job_id"].as_str().unwrap(), None)
            .unwrap();
        let reopened = Store::open(&path).unwrap();
        assert_eq!(reopened.budget_home().unwrap(), identity);
        let page = reopened.legacy_workflow_budget_jobs(0, 1, false).unwrap();
        assert_eq!(page["runs"], json!([first]));
        let cursor = page["next_after"].as_i64().unwrap();
        assert_eq!(
            reopened
                .legacy_workflow_budget_jobs(cursor, 1, false)
                .unwrap(),
            json!({"runs":[second],"next_after":null})
        );
        assert_eq!(
            reopened
                .legacy_workflow_budget_jobs(cursor, 2, true)
                .unwrap(),
            json!({"runs":[second,child],"next_after":null})
        );
        let child_view = reopened
            .inspect_workflow_budget_job(child["job_id"].as_str().unwrap(), None)
            .unwrap()
            .unwrap();
        assert_eq!(child_view["budget_operation"], child["budget_operation"]);
        assert_eq!(child_view["decision_id"], child["decision_id"]);
        let view = reopened
            .inspect_workflow_budget_job(tagged["job_id"].as_str().unwrap(), None)
            .unwrap()
            .unwrap();
        assert_eq!(view["submission_key"], "tagged");
        assert_eq!(view["decision_id"], tagged["decision_id"]);
        assert_eq!(view["closed"], false);
    }
}
