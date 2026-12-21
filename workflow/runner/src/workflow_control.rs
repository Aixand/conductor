use crate::{
    Error, JobControlAction, Request, Result,
    admission::{Admission, AdmissionPolicy},
    composition::Composition,
    model::digest,
    store::{Store, event, get},
};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};

#[derive(Serialize)]
enum Target {
    Job(String),
    Submission(String),
    Continuation(String),
    Wait { root: String, id: String },
}

struct Control<'a> {
    operation: &'static str,
    target: Target,
    native_key: Option<&'a str>,
    parameters: Value,
}

impl<'a> Control<'a> {
    fn describe(request: &'a Request) -> Option<Self> {
        let (operation, target, native_key, parameters) = match request {
            Request::Cancel { id } => (
                "runner.workflow.cancel",
                Target::Job(id.clone()),
                None,
                json!({}),
            ),
            Request::CancelKey { key } => (
                "runner.workflow.cancel",
                Target::Submission(key.clone()),
                None,
                json!({}),
            ),
            Request::Hold { id } => (
                "runner.workflow.hold",
                Target::Job(id.clone()),
                None,
                json!({}),
            ),
            Request::Release {
                id,
                expected_control_revision,
            } => (
                "runner.workflow.release",
                Target::Job(id.clone()),
                expected_control_revision.as_deref(),
                json!({}),
            ),
            Request::Resume {
                id,
                expected_control_revision,
            } => (
                "runner.workflow.resume",
                Target::Job(id.clone()),
                expected_control_revision.as_deref(),
                json!({}),
            ),
            Request::JobControl { control } | Request::JobIncidentControl { control, .. } => {
                let operation = match control.action {
                    JobControlAction::Cancel => "runner.workflow.cancel",
                    JobControlAction::Resume => "runner.workflow.resume",
                    JobControlAction::Hold => "runner.workflow.hold",
                    JobControlAction::Release => "runner.workflow.release",
                };
                let context = match request {
                    Request::JobIncidentControl { incident, .. } if incident.kind.is_some() => {
                        json!({
                            "incident_id":incident.id,
                            "run_decision_id":incident.decision_id,
                            "incident_kind":incident.kind,
                        })
                    }
                    Request::JobIncidentControl { incident, .. } => json!({
                        "incident_id":incident.id,
                        "run_decision_id":incident.decision_id,
                        "last_heartbeat_sequence":incident.last_sequence,
                    }),
                    _ => json!({}),
                };
                (
                    operation,
                    Target::Job(control.job_id.clone()),
                    Some(control.operation_id.as_str()),
                    context,
                )
            }
            Request::Amend {
                id,
                key,
                expected_revision,
                ..
            } => (
                "runner.workflow.amend",
                Target::Job(id.clone()),
                Some(key.as_str()),
                json!({"requested_revision":expected_revision}),
            ),
            Request::EnableEdits { id, key, .. } => (
                "runner.workflow.enable_edits",
                Target::Job(id.clone()),
                Some(key.as_str()),
                json!({}),
            ),
            Request::Continue { id, key, .. } => (
                "runner.workflow.continue",
                Target::Job(id.clone()),
                Some(key.as_str()),
                json!({}),
            ),
            Request::CancelContinuation { id }
            | Request::CancelBoundContinuation(crate::model::ContinuationBinding { id, .. }) => (
                "runner.workflow.cancel_continuation",
                Target::Continuation(id.clone()),
                None,
                json!({}),
            ),
            Request::AnswerHumanWait {
                id,
                wait_id,
                answer,
            } => (
                "runner.workflow.answer_human_wait",
                Target::Wait {
                    root: id.clone(),
                    id: wait_id.clone(),
                },
                Some(answer.key.as_str()),
                json!({"responder":answer.responder,"answer":answer.decision}),
            ),
            _ => return None,
        };
        Some(Self {
            operation,
            target,
            native_key,
            parameters,
        })
    }

    fn validate_pending_target(&self, evidence: &Value) -> Result<()> {
        if self.operation == "runner.workflow.amend"
            && self.parameters["requested_revision"] != evidence["plan_revision"]
        {
            return Err(stale());
        }
        if !matches!(self.target, Target::Wait { .. }) {
            return Ok(());
        }
        let state = evidence["wait_state"].as_str();
        if matches!(state, Some("expired" | "cancelled"))
            || (state == Some("pending")
                && evidence["wait_expires_at"]
                    .as_i64()
                    .is_some_and(|deadline| deadline <= crate::model::now()))
        {
            return Err(Error::new(
                "wait_closed",
                "The workflow approval is no longer pending",
            ));
        }
        if state == Some("pending") && evidence["wait_recovery_pending"] == true {
            return Err(crate::job_budget::recovery_authorization_required());
        }
        if self.parameters["responder"] != evidence["expected_responder"] {
            return Err(Error::new(
                "responder",
                "This principal cannot answer the workflow wait",
            ));
        }
        Ok(())
    }
}

pub(crate) fn is_control(request: &Request) -> bool {
    Control::describe(request).is_some()
}

impl Target {
    fn retained(evidence: &Value) -> Result<Self> {
        if let Some(id) = evidence["continuation_id"].as_str() {
            return Ok(Self::Continuation(id.into()));
        }
        if let Some(job) = evidence["job_id"].as_str() {
            if let Some(id) = evidence["wait_id"].as_str() {
                return Ok(Self::Wait {
                    root: job.into(),
                    id: id.into(),
                });
            }
            return Ok(Self::Job(job.into()));
        }
        evidence["submission_key"]
            .as_str()
            .map(|key| Self::Submission(key.into()))
            .ok_or_else(|| {
                Error::new(
                    "storage",
                    "A retained workflow control is missing its target",
                )
            })
    }

    fn evidence(&self, connection: &Connection) -> Result<Value> {
        match self {
            Self::Job(id) => job_evidence(connection, id),
            Self::Submission(key) => {
                let id: Option<String> = connection
                    .query_row("SELECT id FROM jobs WHERE submission_key=?", [key], |row| {
                        row.get(0)
                    })
                    .optional()?;
                match id {
                    Some(id) => job_evidence(connection, &id),
                    None => {
                        let cancelled: bool = connection.query_row(
                            "SELECT EXISTS(SELECT 1 FROM cancelled_submissions WHERE submission_key=?)",
                            [key],
                            |row| row.get(0),
                        )?;
                        let state = if cancelled {
                            "cancelled"
                        } else {
                            "unsubmitted"
                        };
                        Ok(json!({"job_id":null,"submission_key":key,"job_state":state}))
                    }
                }
            }
            Self::Continuation(id) => {
                let (parent, state, child): (String, String, Option<String>) = connection
                    .query_row(
                        "SELECT parent_id,state,child_id FROM continuations WHERE id=?",
                        [id],
                        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                    )
                    .optional()?
                    .ok_or_else(|| Error::new("not_found", "Unknown workflow continuation"))?;
                let mut facts = job_evidence(connection, &parent)?;
                facts["continuation_id"] = json!(id);
                facts["continuation_state"] = json!(state);
                facts["child_job_id"] = json!(child);
                Ok(facts)
            }
            Self::Wait { root, id } => {
                let lookup = format!(
                    "{} SELECT job_id,status,json_extract(payload,'$.expires_at'),
                     json_extract(payload,'$.request.responder') FROM human_waits
                     JOIN descendants USING(job_id) WHERE id=?2",
                    crate::human::DESCENDANTS,
                );
                let (owner, state, expires_at, responder): (String, String, i64, String) =
                    connection
                        .query_row(&lookup, params![root, id], |row| {
                            Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
                        })
                        .optional()?
                        .ok_or_else(|| {
                            Error::new("not_found", "Unknown approval wait for this workflow")
                        })?;
                let mut facts = job_evidence(connection, root)?;
                facts["wait_id"] = json!(id);
                facts["wait_state"] = json!(state);
                facts["wait_expires_at"] = json!(expires_at);
                facts["expected_responder"] = json!(responder);
                facts["wait_owner"] = job_evidence(connection, &owner)?;
                if crate::composition::recovery_pending(connection, &owner)? {
                    facts["wait_recovery_pending"] = json!(true);
                }
                Ok(facts)
            }
        }
    }
}

pub(crate) fn job_evidence(connection: &Connection, id: &str) -> Result<Value> {
    let job = get(connection, id)?;
    let plan: Option<(i64, String, bool)> = connection
        .query_row(
            "SELECT revision,phase,held FROM execution_plans WHERE job_id=?",
            [id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()?;
    let composition = crate::composition::Composition::version(&job.submission.workflow).is_some();
    let (revision, phase, held) = match plan {
        Some(plan) => plan,
        None if composition => (
            0,
            "legacy".into(),
            crate::composition::dispatch_hold(connection, id)?.1,
        ),
        None => (0, "legacy".into(), false),
    };
    let generation: i64 = connection.query_row(
        "SELECT COALESCE(MAX(seq),0) FROM events WHERE job_id=? AND kind='workflow_control_applied'",
        [id], |row| row.get(0),
    )?;
    let mut facts = json!({
        "job_id":job.id,"submission_key":job.submission.key,"job_state":job.state,
        "attempt_id":job.attempt_id,"cancel_requested":job.cancel_requested,
        "plan_revision":revision,"plan_phase":phase,"held":held,"control_generation":generation,
    });
    if composition {
        facts["composition_parked"] = json!(crate::composition::parked(connection, id)?);
    }
    let publication: Option<(String, Option<i64>)> = connection
        .query_row(
            "SELECT invocation,generation FROM runner_publication_dispatches WHERE job_id=?",
            [id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    if let Some((invocation, dispatch)) = publication {
        facts["publication_invocation"] = json!(invocation);
        facts["publication_dispatch_generation"] = json!(dispatch);
    }
    Ok(facts)
}

pub(crate) struct AuthorizedControl {
    target: Target,
    operation: &'static str,
    key: String,
    evidence: Value,
    decision: Option<String>,
    pub receipt: Option<Value>,
}

#[derive(Debug, Deserialize, PartialEq, Eq, Serialize)]
pub(crate) struct ControlReview {
    pub resource_id: String,
    pub operation_key: String,
    pub intent_digest: String,
}

impl ControlReview {
    fn new(key: &str, request_digest: &str, evidence: &Value) -> Result<Self> {
        let resource_id = match evidence["job_id"].as_str() {
            Some(job) => job.to_owned(),
            None => digest(&evidence["submission_key"])?,
        };
        Ok(Self {
            resource_id,
            operation_key: key.into(),
            intent_digest: digest(&json!([request_digest, evidence]))?,
        })
    }
}

pub(crate) fn retired_reviews(store: &Store, after: &str) -> Result<(String, Vec<ControlReview>)> {
    let connection = store.connection()?;
    let mut statement = connection.prepare(
        "SELECT control_key,request_digest,evidence,review_state
         FROM runner_workflow_controls
         WHERE receipt IS NULL AND review_state IN ('watching','closing') AND control_key>?
         ORDER BY control_key LIMIT 50",
    )?;
    let page = statement
        .query_map([after], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let after = page.last().map_or_else(String::new, |row| row.0.clone());
    let mut retired = Vec::new();
    for (key, request, stored, review_state) in page {
        let evidence: Value = serde_json::from_str(&stored)?;
        if review_state == "watching" {
            match Target::retained(&evidence)?.evidence(&connection) {
                Ok(current) if current == evidence => continue,
                Ok(_) => (),
                Err(error) if error.code == "not_found" => (),
                Err(error) => return Err(error),
            }
            connection.execute(
                "UPDATE runner_workflow_controls SET review_state='closing' WHERE control_key=?",
                [&key],
            )?;
        }
        retired.push(ControlReview::new(&key, &request, &evidence)?);
    }
    Ok((after, retired))
}

pub(crate) fn record_review_closed(store: &Store, review: &ControlReview) -> Result<()> {
    store.connection()?.execute(
        "UPDATE runner_workflow_controls SET review_state='closed'
         WHERE control_key=? AND review_state='closing'",
        [&review.operation_key],
    )?;
    Ok(())
}

impl AuthorizedControl {
    pub fn delegated_recovery(
        store: &Store,
        control: &crate::JobControl,
        decision: &str,
        native: bool,
        reserve: bool,
    ) -> Result<Option<Self>> {
        let target = Target::Job(control.job_id.clone());
        let operation = match (&control.action, native) {
            (JobControlAction::Release, true) => "workflow.release",
            (JobControlAction::Resume, true) => "workflow.resume",
            (JobControlAction::Release, false) => "workflow.intervention_release",
            (JobControlAction::Resume, false) => "workflow.intervention_resume",
            _ => {
                return Err(Error::new(
                    "request",
                    "Expected a workflow recovery control",
                ));
            }
        };
        let key = digest(&json!([
            "delegated-recovery",
            control.operation_id,
            decision
        ]))?;
        let request_digest = digest(&json!([control, native]))?;
        let connection = store.connection()?;
        let previous: Option<(String, String, Option<String>)> = connection.query_row(
            "SELECT request_digest,evidence,receipt FROM runner_workflow_controls WHERE control_key=?",
            [&key], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        ).optional()?;
        let (evidence, receipt) = if let Some((retained, evidence, receipt)) = previous {
            if retained != request_digest {
                return Err(Error::new(
                    "conflict",
                    "This recovery decision names a different control",
                ));
            }
            if receipt.is_none() && !reserve {
                return Ok(None);
            }
            (
                serde_json::from_str(&evidence)?,
                receipt
                    .map(|value| serde_json::from_str(&value))
                    .transpose()?,
            )
        } else if reserve {
            let evidence = target.evidence(&connection)?;
            connection.execute(
                "INSERT INTO runner_workflow_controls(control_key,request_digest,evidence,review_state)
                 VALUES (?,?,?,'unmanaged')",
                params![key, request_digest, serde_json::to_string(&evidence)?],
            )?;
            (evidence, None)
        } else {
            return Ok(None);
        };
        Ok(Some(Self {
            target,
            operation,
            key,
            evidence,
            decision: Some(decision.to_owned()),
            receipt,
        }))
    }

    pub async fn authorize(
        policy: &AdmissionPolicy,
        store: &Store,
        request: &Request,
        explicit_key: Option<&str>,
    ) -> Result<Option<Self>> {
        let Some(control) = Control::describe(request) else {
            if explicit_key.is_some() {
                return Err(Error::new(
                    "request",
                    "Choose a workflow control for this operation key",
                ));
            }
            return Ok(None);
        };
        let request_digest = digest(&serde_json::to_value(request)?)?;
        let (key, evidence, receipt) = {
            let connection = store.connection()?;
            let current = control.target.evidence(&connection)?;
            // Cancellation changes the evidence used to derive the default key.
            // Only a committed receipt for this exact terminal binding can replay.
            let cancelled_key: Option<String> = if explicit_key.is_none()
                && matches!(request, Request::CancelBoundContinuation(_))
                && current["continuation_state"] == "cancelled"
            {
                connection
                    .query_row(
                        "SELECT control_key FROM runner_workflow_controls
                     WHERE request_digest=? AND receipt IS NOT NULL LIMIT 1",
                        [&request_digest],
                        |row| row.get(0),
                    )
                    .optional()?
            } else {
                None
            };
            let key = if let Some(key) = cancelled_key {
                key
            } else if let Some(key) = explicit_key {
                crate::plans::validate_key(key)?;
                digest(&json!(["workflow-control-key", key]))?
            } else if let Some(key) = control.native_key {
                digest(&json!([control.operation, control.target, key]))?
            } else {
                digest(&json!([control.operation, request_digest, current]))?
            };
            let previous: Option<(String, String, Option<String>, bool)> = connection
                .query_row(
                    "SELECT request_digest,evidence,receipt,review_state IN ('closing','closed')
                 FROM runner_workflow_controls WHERE control_key=?",
                    [&key],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
                )
                .optional()?;
            if let Some((digest, evidence, receipt, retired)) = previous {
                if digest != request_digest {
                    return Err(Error::new(
                        "conflict",
                        "This workflow control key names different content",
                    ));
                }
                let evidence = serde_json::from_str(&evidence)?;
                if receipt.is_none() {
                    control.validate_pending_target(&current)?;
                    if retired || current != evidence {
                        return Err(stale());
                    }
                }
                (
                    key,
                    evidence,
                    receipt
                        .map(|receipt| serde_json::from_str(&receipt))
                        .transpose()?,
                )
            } else {
                control.validate_pending_target(&current)?;
                connection.execute(
                    "INSERT INTO runner_workflow_controls(control_key,request_digest,evidence) VALUES (?,?,?)",
                    params![key,request_digest,serde_json::to_string(&current)?],
                )?;
                (key, current, None)
            }
        };
        let decision = if receipt.is_some() {
            None
        } else {
            let review = ControlReview::new(&key, &request_digest, &evidence)?;
            let mut context = evidence.clone();
            if let Request::Amend { id, workflow, .. } = request {
                // The edit can only replace the plan. Inputs and metadata are retained by Runner.
                let mut proposed = get(&*store.connection()?, id)?.submission;
                proposed.workflow = workflow.clone();
                context["workflow_material"] = proposed.workflow_material()?;
                context["composition_bounds"] = Composition::version(workflow)
                    .map(|_| Composition::parse(workflow).map(|plan| plan.bounds()))
                    .transpose()?
                    .unwrap_or_default()
                    .evidence();
            }
            context
                .as_object_mut()
                .unwrap()
                .extend(control.parameters.as_object().unwrap().clone());
            Some(
                policy
                    .authorize_current_control(
                        store,
                        Admission {
                            operation: control.operation,
                            parent_id: &review.resource_id,
                            key: &key,
                            intent: &review.intent_digest,
                            context,
                        },
                    )
                    .await?,
            )
        };
        Ok(Some(Self {
            target: control.target,
            operation: control.operation,
            key,
            evidence,
            decision,
            receipt,
        }))
    }

    pub fn job_id(&self) -> Option<&str> {
        self.evidence["job_id"].as_str()
    }

    pub fn cancels_job(&self) -> bool {
        self.operation == "runner.workflow.cancel"
    }
}

pub(crate) fn check<T: DeserializeOwned>(
    connection: &Connection,
    permit: Option<&AuthorizedControl>,
) -> Result<Option<T>> {
    let Some(permit) = permit else {
        return Ok(None);
    };
    let (receipt, retired): (Option<String>, bool) = connection.query_row(
        "SELECT receipt,review_state IN ('closing','closed') FROM runner_workflow_controls
         WHERE control_key=?",
        [&permit.key],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    if let Some(receipt) = receipt {
        return Ok(Some(serde_json::from_str(&receipt)?));
    }
    if (retired && permit.operation.starts_with("runner.workflow."))
        || permit.decision.is_none()
        || permit.target.evidence(connection)? != permit.evidence
    {
        return Err(stale());
    }
    Ok(None)
}

pub(crate) fn record<T: Serialize>(
    connection: &Connection,
    permit: Option<&AuthorizedControl>,
    receipt: &T,
) -> Result<()> {
    record_with_outcome(connection, permit, receipt, true)
}

pub(crate) fn record_with_outcome<T: Serialize>(
    connection: &Connection,
    permit: Option<&AuthorizedControl>,
    receipt: &T,
    applied: bool,
) -> Result<()> {
    if let Some(permit) = permit {
        connection.execute(
            "UPDATE runner_workflow_controls SET receipt=? WHERE control_key=?",
            params![serde_json::to_string(receipt)?, permit.key],
        )?;
        if let Some(job) = permit.job_id() {
            event(
                connection,
                job,
                if applied {
                    "workflow_control_applied"
                } else {
                    "workflow_control_rejected"
                },
                &json!({
                    "operation":permit.operation,"operation_key":permit.key,"policy_decision_id":permit.decision,
                }),
            )?;
        }
    }
    Ok(())
}

pub(crate) fn stale() -> Error {
    Error::new(
        "stale_control",
        "The workflow changed before the control could be applied. Review its current state and submit a new control.",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retires_the_unsubmitted_control_after_the_key_gets_a_job() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("jobs.db");
        let store = Store::open(&path)?;
        let target = Target::Submission("before-submit".into());
        let key = "control-key";
        let review = {
            let connection = store.connection()?;
            let evidence = target.evidence(&connection)?;
            connection.execute(
                "INSERT INTO runner_workflow_controls(control_key,request_digest,evidence)
                 VALUES (?,?,?)",
                params![key, "request", serde_json::to_string(&evidence)?],
            )?;
            ControlReview::new(key, "request", &evidence)?
        };
        assert!(retired_reviews(&store, "")?.1.is_empty());

        let (job, _) = store.submit(
            crate::Submission {
                key: "before-submit".into(),
                workflow: json!({}),
                inputs: json!({}),
                metadata: json!({}),
            },
            "engine",
        )?;
        assert_ne!(review.resource_id, job.id);
        assert_eq!(retired_reviews(&store, "")?.1, vec![review]);

        drop(store);
        let reopened = Store::open(&path)?;
        let (_, retired) = retired_reviews(&reopened, "")?;
        let [review] = retired.as_slice() else {
            panic!("the original closure should survive restart");
        };
        record_review_closed(&reopened, review)?;
        assert!(retired_reviews(&reopened, "")?.1.is_empty());
        Ok(())
    }
}
