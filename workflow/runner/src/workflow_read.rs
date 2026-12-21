use crate::{
    Error, Request, Result,
    admission::{Admission, AdmissionPolicy, valid_id},
    model::{WorkflowDisclosure, WorkflowDisclosureAccess, digest},
    store::Store,
};
use rusqlite::OptionalExtension;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

pub(crate) struct WorkflowRead {
    operation: &'static str,
    target: String,
    query: Value,
}

pub(crate) enum ProtectedControlReceipt {
    Job,
    Plan,
    Amendment,
    Continuation,
    HumanWait,
}

impl ProtectedControlReceipt {
    pub fn describe(request: &Request) -> Option<Self> {
        match request {
            Request::Cancel { .. } | Request::CancelKey { .. } | Request::Resume { .. } => {
                Some(Self::Job)
            }
            Request::Hold { .. } | Request::Release { .. } | Request::EnableEdits { .. } => {
                Some(Self::Plan)
            }
            Request::Amend { .. } => Some(Self::Amendment),
            Request::Continue { .. }
            | Request::ReplayContinuation { .. }
            | Request::CancelContinuation { .. }
            | Request::CancelBoundContinuation(_) => Some(Self::Continuation),
            Request::AnswerHumanWait { .. } => Some(Self::HumanWait),
            _ => None,
        }
    }

    pub fn restrict(&self, receipt: &mut Value) -> Result<()> {
        let plan = match self {
            Self::Job => return withhold_submission(receipt),
            Self::Plan => receipt,
            Self::Amendment => {
                let Some(plan) = receipt.get_mut("plan") else {
                    return Ok(());
                };
                plan
            }
            Self::Continuation => {
                if let Some(error) = receipt.get_mut("error") {
                    *error = error
                        .get("code")
                        .map(|code| json!({"code":code}))
                        .unwrap_or(Value::Null);
                }
                return Ok(());
            }
            Self::HumanWait => {
                if let Some(wait) = receipt.as_object_mut() {
                    wait.retain(|key, _| {
                        matches!(
                            key.as_str(),
                            "id" | "job_id"
                                | "call_id"
                                | "opened_at"
                                | "expires_at"
                                | "resolved_at"
                                | "state"
                        )
                    });
                    wait.insert("request".into(), Value::Null);
                    wait.insert("answer".into(), Value::Null);
                    wait.insert("wait_payload_withheld".into(), json!(true));
                }
                return Ok(());
            }
        };
        if let Some(plan) = plan.as_object_mut() {
            plan.retain(|key, _| {
                matches!(
                    key.as_str(),
                    "id" | "revision" | "held" | "phase" | "status_sequence"
                )
            });
            plan.insert("plan_payload_withheld".into(), json!(true));
        }
        Ok(())
    }

    pub fn restrict_error(&self, error: &mut Error) {
        if (matches!(self, Self::Amendment) && error.code == "step_locked")
            || (matches!(self, Self::Continuation) && error.code == "child_submitted")
        {
            error.details = None;
        }
    }
}

fn withhold_submission(receipt: &mut Value) -> Result<()> {
    let Some(submission) = receipt.get("submission") else {
        // Cancelling a key before submission returns null.
        return Ok(());
    };
    let payload = json!({
        "workflow": submission["workflow"],
        "inputs": submission["inputs"],
        "metadata": submission["metadata"],
    });
    let mut hash = Sha256::new();
    hash_journal_json(&payload, &mut hash)?;
    receipt["submission_binding"] = json!({
        "key": submission["key"],
        "digest": format!("{:x}", hash.finalize()),
    });
    receipt["submission"] = Value::Null;
    Ok(())
}

fn array_index_key(key: &str) -> Option<u32> {
    key.parse::<u32>()
        .ok()
        .filter(|index| *index < u32::MAX && index.to_string() == key)
}

// Existing Conductor journals hash sorted JavaScript JSON. JSON.stringify writes
// array-index object keys first, even when Object.keys was sorted lexically.
fn hash_journal_json(value: &Value, hash: &mut Sha256) -> Result<()> {
    match value {
        Value::Object(object) => {
            let mut entries: Vec<_> = object.iter().collect();
            entries.sort_unstable_by(|(left, _), (right, _)| {
                match (array_index_key(left), array_index_key(right)) {
                    (Some(left), Some(right)) => left.cmp(&right),
                    (Some(_), None) => std::cmp::Ordering::Less,
                    (None, Some(_)) => std::cmp::Ordering::Greater,
                    (None, None) => left.encode_utf16().cmp(right.encode_utf16()),
                }
            });
            hash.update(b"{");
            for (position, (key, entry)) in entries.into_iter().enumerate() {
                if position > 0 {
                    hash.update(b",");
                }
                hash.update(serde_json::to_vec(key)?);
                hash.update(b":");
                hash_journal_json(entry, hash)?;
            }
            hash.update(b"}");
        }
        Value::Array(array) => {
            hash.update(b"[");
            for (position, entry) in array.iter().enumerate() {
                if position > 0 {
                    hash.update(b",");
                }
                hash_journal_json(entry, hash)?;
            }
            hash.update(b"]");
        }
        _ => hash.update(aixand_ir::canonicalize(value)?),
    }
    Ok(())
}

impl WorkflowRead {
    pub fn describe(request: &Request) -> Result<Option<Self>> {
        let (operation, target, query) = match request {
            Request::List { after, limit } => (
                "runner.workflow.list",
                "scope",
                json!({"after":after,"limit":limit}),
            ),
            Request::Runs { offset, limit } => (
                "runner.workflow.runs",
                "scope",
                json!({"offset":offset,"limit":limit}),
            ),
            Request::Lookup { key } => (
                "runner.workflow.lookup",
                "submission",
                json!({"submission_key_digest":digest(&json!(key))?}),
            ),
            Request::Inspect { id } => ("runner.workflow.inspect", id.as_str(), json!({})),
            Request::FailedChatEffect {
                id,
                submission_key,
                attempt_id,
                invocation_id,
                effect_operation,
            } => {
                let mut query = json!({"submission_key_digest":digest(&json!(submission_key))?,
                                      "attempt_id":attempt_id,"invocation_id":invocation_id});
                if let Some(operation) = effect_operation {
                    query["effect_operation"] = json!(operation);
                }
                ("runner.workflow.failed_chat_effect", id.as_str(), query)
            }
            Request::FailedDeliveryEffect {
                id,
                submission_key,
                attempt_id,
                invocation_id,
            } => (
                "runner.workflow.failed_delivery_effect",
                id.as_str(),
                json!({"submission_key_digest":digest(&json!(submission_key))?,
                      "attempt_id":attempt_id,"invocation_id":invocation_id}),
            ),
            Request::Result { id } => ("runner.workflow.result", id.as_str(), json!({})),
            Request::Plan { id } => ("runner.workflow.plan", id.as_str(), json!({})),
            Request::InspectBoundContinuation(binding) => (
                "runner.workflow.continuation",
                binding.id.as_str(),
                json!({
                    "parent_job_id":binding.parent_id,
                    "submission_key_digest":digest(&json!(binding.submission_key))?,
                    "registration_key_digest":digest(&json!(binding.registration_key))?,
                }),
            ),
            Request::Continuations { id } => {
                ("runner.workflow.continuations", id.as_str(), json!({}))
            }
            Request::WorkflowContinuationFingerprint {
                id,
                key,
                target,
                input_map,
            } => (
                "runner.workflow.continuation_fingerprint",
                id.as_str(),
                json!({"intent_digest":digest(&json!([key, target, input_map]))?}),
            ),
            Request::Events { id, after, limit } => (
                "runner.workflow.events",
                id.as_str(),
                json!({"after":after,"limit":limit}),
            ),
            Request::HumanWaits { id, after, limit } => (
                "runner.workflow.human_waits",
                id.as_str(),
                json!({"after":after,"limit":limit}),
            ),
            Request::JobControlReceipt { control } => (
                "runner.workflow.control_receipt",
                control.job_id.as_str(),
                json!({"control_digest":digest(&serde_json::to_value(control)?)?}),
            ),
            Request::JobControlTarget { id, submission_key } => (
                "runner.workflow.control_target",
                id.as_str(),
                json!({"submission_key_digest":digest(&json!(submission_key))?}),
            ),
            Request::HumanWaitAnswerTarget {
                id,
                submission_key,
                wait_id,
                answer,
            } => (
                "runner.workflow.human_wait_answer_target",
                id.as_str(),
                json!({"wait_id":wait_id,"request_digest":digest(&json!([submission_key,answer]))?}),
            ),
            Request::InspectWorkflowBudgetJob { id, effect } => (
                "runner.workflow.budget_job",
                id.as_str(),
                if let Some(effect) = effect {
                    json!({"effect_digest":digest(effect)?})
                } else {
                    json!({})
                },
            ),
            Request::LegacyWorkflowBudgetJobs {
                after,
                limit,
                include_children,
            } => (
                "runner.workflow.budget_jobs",
                "scope",
                if *include_children {
                    json!({"after":after,"limit":limit,"include_children":true})
                } else {
                    json!({"after":after,"limit":limit})
                },
            ),
            _ => return Ok(None),
        };
        let target = if valid_id(target) {
            target.to_owned()
        } else {
            digest(&json!(target))?
        };
        Ok(Some(Self {
            operation,
            target,
            query,
        }))
    }

    pub async fn release(
        self,
        policy: &AdmissionPolicy,
        store: &Store,
        home: &str,
        view: Result<Value>,
    ) -> Result<Value> {
        let context = json!({
            "runner_home":home,
            "query":self.query,
            "page_digest":digest(&serde_json::to_value(&view)?)?,
        });
        let key = digest(&json!([home, self.operation, self.target, self.query]))?;
        let intent = digest(&context)?;
        policy
            .authorize_read(
                store,
                Admission {
                    operation: self.operation,
                    parent_id: &self.target,
                    key: &key,
                    intent: &intent,
                    context,
                },
            )
            .await?;
        view
    }
}

pub(crate) async fn release_disclosure(
    policy: &AdmissionPolicy,
    store: &Store,
    home: &str,
    disclosure: WorkflowDisclosure,
) -> Result<Value> {
    let WorkflowDisclosure {
        id: job_id,
        submission_key,
        access,
        grant_id,
        binding_digest,
    } = disclosure;
    if !valid_id(&job_id)
        || !Uuid::parse_str(&grant_id).is_ok_and(|id| id.to_string() == grant_id)
        || binding_digest.len() != 64
        || !binding_digest
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    {
        return Err(Error::new("request", "Invalid workflow disclosure address"));
    }
    crate::plans::validate_key(&submission_key)?;
    let operation = match access {
        WorkflowDisclosureAccess::Inputs => "runner.workflow.inspect",
        WorkflowDisclosureAccess::Result => "runner.workflow.result",
    };
    let view = store.get(&job_id).and_then(|job| {
        if job.submission.key != submission_key {
            return Err(Error::new(
                "owner_conflict",
                "Runner workflow binding changed",
            ));
        }
        Ok(match access {
            WorkflowDisclosureAccess::Inputs => json!({"inputs":job.submission.inputs}),
            WorkflowDisclosureAccess::Result => json!({"state":job.state,"result":job.result}),
        })
    });
    let document = match view {
        Ok(value) => Ok(serde_json::to_string(&value)?),
        Err(error) => Err(error),
    };
    let page_digest = match &document {
        Ok(json) => format!("sha256:{:x}", Sha256::digest(json.as_bytes())),
        Err(error) => digest(&serde_json::to_value(error)?)?,
    };
    let query = json!({"submission_key_digest": digest(&json!(submission_key))?});
    let context = json!({
        "runner_home": home, "grant_id": grant_id, "binding_digest": binding_digest,
        "query": query, "page_digest": page_digest,
    });
    let key = digest(&json!([
        home,
        operation,
        job_id,
        grant_id,
        binding_digest,
        query
    ]))?;
    let intent = digest(&context)?;
    let decision = policy
        .authorize_read(
            store,
            Admission {
                operation,
                parent_id: &job_id,
                key: &key,
                intent: &intent,
                context,
            },
        )
        .await?;
    Ok(json!({"decision_id":decision,"snapshot_digest":page_digest,"document":document?}))
}

impl Store {
    pub(crate) fn bind_workflow_access(&self, authority: Option<&str>) -> Result<Option<String>> {
        let db = self.connection()?;
        let retained: Option<(String, String)> = db
            .query_row(
                "SELECT authority,home FROM runner_workflow_access WHERE singleton=1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        if let Some((bound, home)) = retained {
            if Some(bound.as_str()) != authority {
                return Err(Error::new(
                    "configuration",
                    "Runner home requires its configured Sentinel workflow read authority",
                ));
            }
            return Ok(Some(home));
        }
        let Some(authority) = authority else {
            return Ok(None);
        };
        let home = format!("runner-{}", Uuid::new_v4());
        db.execute(
            "INSERT INTO runner_workflow_access VALUES (1,?,?)",
            [authority, &home],
        )?;
        Ok(Some(home))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn control_failures_keep_codes_without_protected_details() {
        let mut continuation = json!({
            "id": "continuation-1",
            "state": "blocked",
            "error": {
                "code": "validation",
                "message": "The retained target rejected the input",
                "details": {"input": "private"}
            }
        });
        ProtectedControlReceipt::Continuation
            .restrict(&mut continuation)
            .unwrap();
        assert_eq!(
            continuation,
            json!({"id": "continuation-1", "state": "blocked", "error": {"code": "validation"}})
        );

        let mut amendment = Error::new("step_locked", "A started step cannot change");
        amendment.details = Some(json!({"group": "private", "operations": {"step": "claimed"}}));
        ProtectedControlReceipt::Amendment.restrict_error(&mut amendment);
        assert_eq!(amendment.code, "step_locked");
        assert!(amendment.details.is_none());
    }
}
