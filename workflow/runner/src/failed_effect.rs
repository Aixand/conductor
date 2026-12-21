//! Read the exact acknowledged owner failure without disclosing the graph checkpoint.
use crate::{
    Error, Job, JobState, Result,
    engine::ExecutionJournal,
    model::digest,
    store::{Store, get, read_checkpoint, write_checkpoint},
};
use aixand_ir_runner::Failure;
use rusqlite::Connection;
use serde_json::{Value, json};

pub(crate) const NATIVE_CHAT_OPERATION: &str = "runner.chat.start";
const GRAPH_CHAT_OPERATION: &str = "aixand.project.chat";
pub(crate) const GRAPH_DELIVERY_OPERATION: &str = "carrier.human.deliver";
pub(crate) const FAILURE_NOTICE_INVOCATION: &str = "failure-delivery";
pub(crate) const NATIVE_DELIVERY_INVOCATION: &str = "delivery";

pub(crate) fn valid_publication_refusal(job: &str, proof: &Value) -> bool {
    proof["publication_id"] == format!("{job}:delivery")
        && proof["decision_id"].as_str().is_some_and(valid_task)
        && proof["publication_digest"].as_str().is_some_and(|digest| {
            digest.strip_prefix("sha256:").is_some_and(|hex| {
                hex.len() == 64
                    && hex
                        .bytes()
                        .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
            })
        })
}

pub(crate) async fn confirm_publication_refusal(
    socket: &std::path::Path,
    owner_read: &str,
    journal: &ExecutionJournal,
    invocation: &str,
    failed_notice: bool,
    error: &Failure,
) -> std::result::Result<Option<Value>, Failure> {
    let (Some(details), Some(attempt)) = (&error.details, &journal.attempt_id) else {
        return Ok(None);
    };
    if details["refusal_receipt_required"] != true {
        return Ok(None);
    }
    let job = &journal.job_id;
    let owner = crate::graph::rpc(
        socket,
        owner_read,
        json!({"job_id":job,"failed":failed_notice}),
    )
    .await;
    let Some(proof) = owner.ok().filter(|proof| {
        crate::failed_effect::valid_publication_refusal(job, proof)
            && details["decision_id"] == proof["decision_id"]
    }) else {
        return Err(Failure::new(
            "effect_uncertain",
            "The publication refusal could not be reconciled with its effect owner",
        ));
    };
    Ok(Some(json!({
        "publication_id": proof["publication_id"],
        "publication_digest": proof["publication_digest"],
        "decision_id": proof["decision_id"],
        "observed_attempt_id": attempt,
        "invocation_id": invocation,
    })))
}

pub(crate) fn note_failure_notice_refusal(
    original: &mut Failure,
    code: &str,
    details: Option<Box<Value>>,
    proof: std::result::Result<Option<Value>, Failure>,
) {
    let mut details = details.map(|details| *details).unwrap_or_default();
    if let Some(fields) = details.as_object_mut() {
        fields.remove("refusal_receipt_required");
    }
    let original_details = original.details.get_or_insert_with(|| Box::new(json!({})));
    if !original_details.is_object() {
        **original_details = json!({"cause":original_details.take()});
    }
    original_details["failure_delivery"] = json!({"code":code,"details":details});
    match proof {
        Ok(Some(proof)) => original_details["_publication_refusal"] = proof,
        Ok(None) => (),
        Err(error) => original.cleanup_errors.push(error),
    }
}

fn publication_denial<'a>(
    job: &Job,
    failure: &'a Value,
    invocation: &str,
) -> Option<(&'a Value, bool)> {
    let notice_invocation = match job.submission.workflow["format"].as_str() {
        Some(crate::graph::FORMAT) => FAILURE_NOTICE_INVOCATION,
        Some("aixand.chat-workflow") => NATIVE_DELIVERY_INVOCATION,
        _ => return None,
    };
    if job.state == JobState::Blocked
        && failure["code"] == "carrier_publication_denied"
        && failure["invocation_id"] == invocation
        && failure["operation"]["id"] == GRAPH_DELIVERY_OPERATION
    {
        return Some((&failure["details"], true));
    }
    let notice = &failure["details"]["failure_delivery"];
    (matches!(job.state, JobState::Failed | JobState::Blocked)
        && invocation == notice_invocation
        && notice["code"] == "carrier_publication_denied")
        .then_some((&notice["details"], false))
}

pub(crate) fn retain_publication_refusal(
    connection: &Connection,
    job: &Job,
    failure: &mut Value,
) -> Result<()> {
    if failure["code"] != "carrier_publication_denied"
        && failure["details"]["failure_delivery"]["code"] != "carrier_publication_denied"
    {
        return Ok(());
    }
    let Some(details) = failure["details"].as_object_mut() else {
        return Ok(());
    };
    details.remove("refusal_receipt_required");
    if let Some(proof) = details.remove("_publication_refusal")
        && !job.cancel_requested
        && proof["observed_attempt_id"]
            .as_str()
            .is_some_and(|attempt| job.attempt_id.as_deref() == Some(attempt))
        && proof["invocation_id"].as_str().is_some_and(|invocation| {
            publication_denial(job, failure, invocation)
                .is_some_and(|(denial, _)| denial["decision_id"] == proof["decision_id"])
        })
        && valid_publication_refusal(&job.id, &proof)
    {
        let mut checkpoint = read_checkpoint(connection, &job.id)?;
        checkpoint["publication_refusal"] = proof;
        write_checkpoint(connection, &job.id, &checkpoint)?;
    }
    Ok(())
}

pub(crate) fn native_failure_ack(
    attempt: &str,
    step: &Value,
    acknowledgment: &Value,
) -> Result<Value> {
    let Some(proof) = acknowledgment.get("failed_report") else {
        return Ok(Value::Null);
    };
    let report = &step["result"];
    let task = step["task_id"].as_str().filter(|task| valid_task(task));
    let report_digest = digest(report)?;
    if acknowledgment["acknowledged"] != true
        || report["schema"] != crate::graph::TASK_REPORT_SCHEMA
        || report["outcome"] != "failed"
        || !report["attempt_id"].as_str().is_some_and(valid_task)
        || task.is_none()
        || proof["task_id"] != step["task_id"]
        || report["task_id"] != step["task_id"]
        || proof["digest"] != report_digest
    {
        return Err(Error::new(
            "effect_uncertain",
            "The owner acknowledgment differs from the retained failed chat report",
        ));
    }
    Ok(json!({
        "attempt_id": attempt, "owner_task_id": task, "report_digest": report_digest,
    }))
}

impl Store {
    pub(crate) fn failed_delivery_effect(
        &self,
        job_id: &str,
        submission_key: &str,
        attempt: &str,
        invocation: &str,
    ) -> Result<Value> {
        let mut c = self.connection()?;
        let tx = c.transaction()?;
        let job = get(&tx, job_id)?;
        if job.submission.key != submission_key {
            return Err(Error::new(
                "not_found",
                "No workflow matches this submission",
            ));
        }
        let Some(failure) = job.error.as_ref() else {
            return Ok(Value::Null);
        };
        if job.cancel_requested
            || job.attempt_id.as_deref() != Some(attempt)
            || failure["cleanup_errors"]
                .as_array()
                .is_some_and(|errors| !errors.is_empty())
        {
            return Ok(Value::Null);
        }
        let Some((denial, primary)) = publication_denial(&job, failure, invocation) else {
            return Ok(Value::Null);
        };
        let checkpoint = read_checkpoint(&tx, job_id)?;
        let proof = &checkpoint["publication_refusal"];
        if proof["observed_attempt_id"] != attempt
            || proof["decision_id"] != denial["decision_id"]
            || !(proof["invocation_id"] == invocation
                || primary && proof["invocation_id"].is_null())
            || !valid_publication_refusal(job_id, proof)
        {
            return Ok(Value::Null);
        }
        Ok(json!({
            "job_id":job_id, "submission_key":submission_key, "attempt_id":attempt,
            "invocation_id":invocation, "operation":GRAPH_DELIVERY_OPERATION,
            "publication_id":proof["publication_id"], "publication_digest":proof["publication_digest"],
            "decision_id":proof["decision_id"],
        }))
    }

    pub(crate) fn record_failed_chat_ack(
        &self,
        job_id: &str,
        expected_attempt: &str,
        invocation: &str,
        task: &str,
    ) -> Result<()> {
        let mut connection = self.connection()?;
        let tx = connection.transaction()?;
        let job = get(&tx, job_id)?;
        if job.state != JobState::Running || job.attempt_id.as_deref() != Some(expected_attempt) {
            return Err(Error::new(
                "stale_effect",
                "The failed chat belongs to another attempt",
            ));
        }
        let mut checkpoint = read_checkpoint(&tx, job_id)?;
        let report = &checkpoint["graph_reports"][invocation];
        if report["state"] != "failed" || report["task_id"] != task {
            return Err(Error::new(
                "stale_effect",
                "The failed chat report changed before acknowledgment",
            ));
        }
        checkpoint["failed_chat_acks"][invocation] = json!({
            "attempt_id": expected_attempt, "owner_task_id": task, "report_digest": digest(report)?,
        });
        write_checkpoint(&tx, job_id, &checkpoint)?;
        tx.commit()?;
        Ok(())
    }

    pub(crate) fn failed_chat_effect(
        &self,
        job_id: &str,
        submission_key: &str,
        attempt: &str,
        invocation: &str,
        effect_operation: Option<&str>,
    ) -> Result<Value> {
        let mut connection = self.connection()?;
        let tx = connection.transaction()?;
        let job = get(&tx, job_id)?;
        if job.submission.key != submission_key {
            return Err(Error::new(
                "not_found",
                "No workflow matches this submission",
            ));
        }
        let Some(failure) = job.error.as_ref() else {
            return Ok(Value::Null);
        };
        let native = job.submission.workflow["format"] == "aixand.chat-workflow";
        let operation = if native {
            NATIVE_CHAT_OPERATION
        } else {
            GRAPH_CHAT_OPERATION
        };
        if effect_operation.unwrap_or(GRAPH_CHAT_OPERATION) != operation
            || job.state != JobState::Failed
            || job.cancel_requested
            || job.attempt_id.as_deref() != Some(attempt)
            || failure["code"] != "task_failed"
            || failure["invocation_id"] != invocation
            || failure["operation"]["id"] != operation
            || failure["cleanup_errors"]
                .as_array()
                .is_some_and(|errors| !errors.is_empty())
        {
            return Ok(Value::Null);
        }
        let checkpoint = read_checkpoint(&tx, job_id)?;
        let (acknowledged, observed, report) = if native {
            let step = &checkpoint["steps"][invocation];
            (
                &checkpoint["failed_native_chat_acks"][invocation],
                step,
                &step["result"],
            )
        } else {
            let report = &checkpoint["graph_reports"][invocation];
            (&checkpoint["failed_chat_acks"][invocation], report, report)
        };
        let Some(task) = observed["task_id"].as_str().filter(|id| valid_task(id)) else {
            return Ok(Value::Null);
        };
        if acknowledged["attempt_id"] != attempt
            || acknowledged["owner_task_id"] != task
            || observed["state"] != "failed"
            || acknowledged["report_digest"] != digest(report)?
        {
            return Ok(Value::Null);
        }
        Ok(json!({
            "job_id": job_id, "submission_key": submission_key, "attempt_id": attempt,
            "invocation_id": invocation, "owner_task_id": task,
            "operation": operation,
            "report_digest": acknowledged["report_digest"],
        }))
    }
}

pub(crate) fn valid_task(id: &str) -> bool {
    !id.is_empty() && id.len() <= 256 && !id.chars().any(|ch| ch.is_whitespace() || ch.is_control())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Submission;

    #[test]
    fn refused_notice_is_readable_on_a_failed_job_after_reopen() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("jobs.db");
        let store = Store::open(&path)?;
        let (job, _) = store.submit(
            Submission {
                key: "failed-work".into(),
                workflow: json!({"format": crate::graph::FORMAT}),
                inputs: json!({}),
                metadata: json!({}),
            },
            "fixture",
        )?;
        let attempt = store.claim()?.unwrap().attempt_id.unwrap();
        let digest = digest(&json!("sealed owner receipt"))?;
        let failure = json!({
            "code": "task_failed", "invocation_id": "review",
            "details": {
                "failure_delivery": {"code": "carrier_publication_denied", "details": {"decision_id": "refused"}},
                "_publication_refusal": {
                    "decision_id": "refused", "publication_id": format!("{}:delivery", job.id),
                    "publication_digest": digest, "observed_attempt_id": attempt,
                    "invocation_id": FAILURE_NOTICE_INVOCATION,
                },
            },
        });
        store.finish(&job.id, JobState::Failed, None, Some(failure))?;
        drop(store);
        let reopened = Store::open(&path)?;
        let view = reopened.result(&job.id)?;
        assert_eq!(view["error"]["code"], "task_failed");
        assert!(!view.to_string().contains(&digest));
        for (selected_attempt, invocation) in [
            (&attempt[..], "review"),
            ("stale", FAILURE_NOTICE_INVOCATION),
        ] {
            assert!(
                reopened
                    .failed_delivery_effect(&job.id, "failed-work", selected_attempt, invocation)?
                    .is_null()
            );
        }
        let receipt = reopened.failed_delivery_effect(
            &job.id,
            "failed-work",
            &attempt,
            FAILURE_NOTICE_INVOCATION,
        )?;
        assert_eq!(receipt["publication_digest"], digest);
        Ok(())
    }

    #[test]
    fn native_acknowledgment_must_match_the_exact_owner_report() -> Result<()> {
        let report = json!({
            "schema": crate::graph::TASK_REPORT_SCHEMA, "task_id": "task",
            "attempt_id": "owner-attempt", "outcome": "failed", "report": "Private",
        });
        let mut step = json!({"state":"failed","task_id":"task","result": report});
        let ack = json!({
            "acknowledged":true, "failed_report":{"task_id":"task","digest":digest(&step["result"])?},
        });
        assert!(native_failure_ack("current", &step, &json!({"acknowledged": true}))?.is_null());
        let proof = native_failure_ack("current", &step, &ack)?;
        assert_eq!(proof["attempt_id"], "current");
        assert_eq!(proof["report_digest"], ack["failed_report"]["digest"]);
        step["result"]["report"] = json!("Substituted body");
        assert_eq!(
            native_failure_ack("current", &step, &ack).unwrap_err().code,
            "effect_uncertain"
        );
        Ok(())
    }

    #[test]
    fn only_the_acknowledged_terminal_chat_in_the_exact_attempt_is_readable() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("jobs.db");
        let store = Store::open(&path)?;
        let (job, _) = store.submit(
            Submission {
                key: "submitted".into(),
                workflow: json!({}),
                inputs: json!({}),
                metadata: json!({}),
            },
            "fixture",
        )?;
        let attempt = store.claim()?.unwrap().attempt_id.unwrap();
        store.save_checkpoint(
            &job.id,
            &json!({"graph_reports":{"review":{
                "state":"failed", "task_id":"accepted-task", "error":"Owner failure"
            }}}),
        )?;
        assert!(
            store
                .record_failed_chat_ack(&job.id, "stale", "review", "accepted-task")
                .is_err()
        );
        assert!(
            store
                .record_failed_chat_ack(&job.id, &attempt, "review", "another-task")
                .is_err()
        );
        store.record_failed_chat_ack(&job.id, &attempt, "review", "accepted-task")?;
        assert!(
            store
                .failed_chat_effect(&job.id, "submitted", &attempt, "review", None)?
                .is_null()
        );
        store.finish(&job.id, JobState::Failed, None, Some(json!({
            "code":"task_failed", "invocation_id":"review", "operation":{"id":"aixand.project.chat","version":"1"},
        })))?;
        drop(store);
        let reopened = Store::open(&path)?;
        assert!(
            reopened
                .failed_chat_effect(&job.id, "another-key", &attempt, "review", None)
                .is_err()
        );
        assert!(
            reopened
                .failed_chat_effect(&job.id, "submitted", "stale", "review", None)?
                .is_null()
        );
        assert!(
            reopened
                .failed_chat_effect(&job.id, "submitted", &attempt, "other-effect", None)?
                .is_null()
        );
        let receipt =
            reopened.failed_chat_effect(&job.id, "submitted", &attempt, "review", None)?;
        assert_eq!(receipt["owner_task_id"], "accepted-task");
        assert_eq!(receipt["attempt_id"], attempt);
        assert!(receipt.get("error").is_none());
        reopened.save_checkpoint(
            &job.id,
            &json!({"graph_reports":{"review":{
                "state":"failed", "task_id":"accepted-task"
            }}}),
        )?;
        assert!(
            reopened
                .failed_chat_effect(&job.id, "submitted", &attempt, "review", None)?
                .is_null()
        );
        Ok(())
    }
}
