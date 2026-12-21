use aixand_ir_runner::{Failure, InterruptedInvocation, InvocationJournal, InvocationResume};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs::{File, OpenOptions},
    io::{BufRead, BufReader, Write},
    path::Path,
    sync::{Mutex, MutexGuard},
    time::{SystemTime, UNIX_EPOCH},
};

const VERSION: u32 = 3;

pub fn fingerprint(value: &Value) -> Result<String, Failure> {
    Ok(format!(
        "{:x}",
        Sha256::digest(aixand_ir::canonicalize(value)?)
    ))
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Record {
    Header {
        version: u32,
        fingerprint: String,
        execution_id: String,
    },
    Started {
        id: String,
        approval_id: Option<String>,
    },
    Ready {
        id: String,
        approval_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        decision_id: Option<String>,
    },
    Published {
        id: String,
        checkpoint: Option<Value>,
    },
    HistoryReview {
        id: String,
        message_id: i64,
        operation: String,
        approval_id: Option<String>,
        decision_id: Option<String>,
    },
    BudgetApproval {
        approval_id: String,
    },
    PlacementDecision {
        attempt: u64,
        target_digest: String,
        decision_id: String,
        approval_id: Option<String>,
    },
    BudgetQueued {
        ticket: String,
    },
    BudgetStarted {
        decision_id: String,
    },
    BudgetFailed {
        error: Failure,
    },
    BudgetSettled,
    Completed {
        outputs: Value,
    },
}

enum Step {
    Started(Option<String>),
    Ready(Option<String>),
    Published(Option<Value>),
}

struct State {
    file: File,
    steps: BTreeMap<String, Step>,
    history_reviews: BTreeMap<String, BTreeMap<String, String>>,
    placement: Option<(u64, String, Option<String>)>,
    outputs: Option<Value>,
    budget: BudgetState,
}

#[derive(Clone, Default)]
pub struct BudgetState {
    pub approval_id: Option<String>,
    pub queue_ticket: Option<String>,
    pub decision_id: Option<String>,
    pub failure: Option<Failure>,
    pub settled: bool,
}

impl State {
    fn apply(&mut self, record: Record) -> Result<(), Failure> {
        let terminal = self.outputs.is_some() || self.budget.failure.is_some();
        if terminal && !matches!(record, Record::BudgetSettled) {
            return Err(Failure::new(
                "journal",
                "The journal contains data after completion",
            ));
        }
        match record {
            Record::Header { .. } => {
                return Err(Failure::new("journal", "Duplicate journal header"));
            }
            Record::Started { id, approval_id } => {
                self.steps.insert(id, Step::Started(approval_id));
            }
            Record::Ready {
                id, approval_id, ..
            } => {
                self.steps.insert(id, Step::Ready(approval_id));
            }
            Record::Published { id, checkpoint } => {
                self.steps.insert(id, Step::Published(checkpoint));
            }
            Record::HistoryReview {
                id,
                message_id,
                approval_id,
                ..
            } => {
                // A review of history must never turn a published send into a new send.
                let Some(Step::Published(Some(saved))) = self.steps.get(&id) else {
                    return Err(Failure::new(
                        "journal",
                        "History review has no published checkpoint",
                    ));
                };
                if message_id <= 0
                    || !saved
                        .get("snapshot")
                        .into_iter()
                        .chain(saved["snapshots"].as_array().into_iter().flatten())
                        .any(|row| row["id"].as_i64() == Some(message_id))
                {
                    return Err(Failure::new(
                        "journal",
                        "History review has no matching message",
                    ));
                }
                let reviews = self.history_reviews.entry(id).or_default();
                if let Some(approval_id) = approval_id {
                    reviews.insert(message_id.to_string(), approval_id);
                } else {
                    reviews.remove(&message_id.to_string());
                }
            }
            Record::BudgetApproval { approval_id } if self.budget.decision_id.is_none() => {
                self.budget.approval_id = Some(approval_id);
            }
            Record::PlacementDecision {
                attempt,
                target_digest,
                approval_id,
                ..
            } => {
                self.placement = Some((attempt, target_digest, approval_id));
            }
            Record::BudgetQueued { ticket } if self.budget.decision_id.is_none() => {
                self.budget.queue_ticket = Some(ticket);
            }
            Record::BudgetStarted { decision_id } if self.budget.decision_id.is_none() => {
                self.budget.decision_id = Some(decision_id);
            }
            Record::BudgetFailed { error } if self.budget.decision_id.is_some() => {
                self.budget.failure = Some(error);
            }
            Record::BudgetSettled
                if terminal && self.budget.decision_id.is_some() && !self.budget.settled =>
            {
                self.budget.settled = true;
            }
            Record::Completed { outputs } => self.outputs = Some(outputs),
            _ => {
                return Err(Failure::new(
                    "journal",
                    "Invalid standalone budget state transition",
                ));
            }
        }
        Ok(())
    }

    fn write(&mut self, record: &Record) -> Result<(), Failure> {
        let mut row = serde_json::to_vec(record).map_err(journal_error)?;
        row.push(b'\n');
        self.file.write_all(&row).map_err(journal_error)?;
        self.file.sync_all().map_err(journal_error)
    }

    fn append(&mut self, record: Record) -> Result<(), Failure> {
        self.write(&record)?;
        self.apply(record)
    }
}

fn journal_error(error: impl std::fmt::Display) -> Failure {
    Failure::new("journal", error.to_string())
}

fn next_record(reader: &mut impl BufRead) -> Result<Option<Record>, Failure> {
    let mut row = String::new();
    if reader.read_line(&mut row).map_err(journal_error)? == 0 {
        return Ok(None);
    }
    if !row.ends_with('\n') {
        return Err(Failure::new(
            "journal",
            "The journal ends with an incomplete record",
        ));
    }
    serde_json::from_str(&row).map(Some).map_err(journal_error)
}

pub struct Journal {
    pub execution_id: String,
    version: u32,
    state: Mutex<State>,
}

impl Journal {
    pub fn open(path: &Path, expected: &str, resume: bool) -> Result<Self, Failure> {
        let mut options = OpenOptions::new();
        options.read(true).append(true).create_new(!resume);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let file = options.open(path).map_err(journal_error)?;
        file.try_lock()
            .map_err(|_| Failure::new("journal_busy", "This run state is already in use"))?;
        let mut state = State {
            file,
            steps: BTreeMap::new(),
            history_reviews: BTreeMap::new(),
            placement: None,
            outputs: None,
            budget: BudgetState::default(),
        };
        let (execution_id, version) = if resume {
            let mut reader = BufReader::new(state.file.try_clone().map_err(journal_error)?);
            let Some(Record::Header {
                version,
                fingerprint,
                execution_id,
            }) = next_record(&mut reader)?
            else {
                return Err(Failure::new(
                    "journal",
                    "Missing or unsupported standalone run state",
                ));
            };
            if !(1..=VERSION).contains(&version) {
                return Err(Failure::new("journal", "Unsupported standalone run state"));
            }
            if fingerprint != expected {
                return Err(Failure::new(
                    "journal_changed",
                    "Workflow, inputs or trusted run configuration changed",
                ));
            }
            while let Some(record) = next_record(&mut reader)? {
                state.apply(record)?;
            }
            (execution_id, version)
        } else {
            let nonce = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_err(journal_error)?
                .as_nanos();
            let execution_id = format!("ir-{}-{nonce}", std::process::id());
            state.write(&Record::Header {
                version: VERSION,
                fingerprint: expected.into(),
                execution_id: execution_id.clone(),
            })?;
            (execution_id, VERSION)
        };
        Ok(Self {
            execution_id,
            version,
            state: Mutex::new(state),
        })
    }

    fn state(&self) -> Result<MutexGuard<'_, State>, Failure> {
        self.state.lock().map_err(journal_error)
    }

    pub fn outputs(&self) -> Result<Option<Value>, Failure> {
        Ok(self.state()?.outputs.clone())
    }

    pub fn complete(&self, outputs: Value) -> Result<(), Failure> {
        self.state()?.append(Record::Completed { outputs })
    }

    pub fn budget(&self) -> Result<BudgetState, Failure> {
        Ok(self.state()?.budget.clone())
    }

    pub fn placement_attempt(&self, target: &str) -> Result<(u64, Option<String>), Failure> {
        match &self.state()?.placement {
            None => Ok((1, None)),
            Some((n, digest, Some(id))) if digest == target => Ok((*n, Some(id.clone()))),
            Some((n, _, _)) => Ok((
                n.checked_add(1)
                    .ok_or_else(|| journal_error("Placement attempt limit reached"))?,
                None,
            )),
        }
    }

    pub fn record_placement(
        &self,
        attempt: u64,
        target_digest: String,
        decision_id: String,
        approval_id: Option<String>,
    ) -> Result<(), Failure> {
        self.state()?.append(Record::PlacementDecision {
            attempt,
            target_digest,
            decision_id,
            approval_id,
        })
    }

    pub fn budget_approval(&self, approval_id: String) -> Result<(), Failure> {
        let mut state = self.state()?;
        if state.budget.approval_id.as_ref() == Some(&approval_id) {
            return Ok(());
        }
        state.append(Record::BudgetApproval { approval_id })
    }

    pub fn budget_started(&self, decision_id: String) -> Result<(), Failure> {
        self.state()?.append(Record::BudgetStarted { decision_id })
    }

    pub fn budget_queued(&self, ticket: &str) -> Result<(), Failure> {
        let mut state = self.state()?;
        if state.budget.queue_ticket.as_deref() != Some(ticket) {
            state.append(Record::BudgetQueued {
                ticket: ticket.into(),
            })?;
        }
        Ok(())
    }

    pub fn budget_failed(&self, error: Failure) -> Result<(), Failure> {
        self.state()?.append(Record::BudgetFailed { error })
    }

    pub fn budget_settled(&self) -> Result<(), Failure> {
        self.state()?.append(Record::BudgetSettled)
    }

    pub fn needs_reconciliation(&self, error: &Failure) -> Result<bool, Failure> {
        let state = self.state()?;
        // Restore failures and explicit Ready transitions (including rejected
        // writes) leave this invocation resumable under its original budget.
        Ok(state
            .steps
            .values()
            .any(|step| matches!(step, Step::Started(_)))
            || error.invocation_id.as_ref().is_some_and(|id| {
                matches!(
                    state.steps.get(id),
                    Some(Step::Published(_) | Step::Ready(_))
                )
            }))
    }
}

impl InvocationJournal for Journal {
    fn effect_key(&self, id: &str) -> Option<String> {
        (self.version >= 2).then(|| {
            format!(
                "{:x}",
                Sha256::digest(format!("standalone-effect\0{}\0{id}", self.execution_id))
            )
        })
    }

    fn effect_key_for(&self, id: &str, operation: &aixand_ir::OperationIdentity) -> Option<String> {
        // A request made with an older CLI could already have committed with
        // no message key. Never assign a new one when reopening its journal.
        if self.version < 3
            && matches!(
                operation.id.as_str(),
                "carrier.message.send" | "carrier.message.reply"
            )
        {
            return None;
        }
        self.effect_key(id)
    }

    fn begin(
        &self,
        id: &str,
        interrupted: InterruptedInvocation,
    ) -> Result<InvocationResume, Failure> {
        let mut state = self.state()?;
        let approval_id = match state.steps.get(id) {
            Some(Step::Published(Some(value))) => {
                return Ok(InvocationResume::Restore(value.clone()));
            }
            Some(Step::Published(None)) => {
                return Err(Failure::new(
                    "checkpoint_unavailable",
                    "A completed binding has a resource without a restore contract",
                ));
            }
            Some(Step::Started(approval_id))
                if matches!(interrupted, InterruptedInvocation::Retry) =>
            {
                approval_id.clone()
            }
            Some(Step::Started(_)) if matches!(interrupted, InterruptedInvocation::Reconcile) => {
                return Ok(InvocationResume::Reconcile);
            }
            Some(Step::Started(_)) => {
                return Err(Failure::new(
                    "effect_uncertain",
                    "An earlier invocation may have reached its owner; reconcile it before rerunning",
                ));
            }
            Some(Step::Ready(approval_id)) => approval_id.clone(),
            None => None,
        };
        state.append(Record::Started {
            id: id.into(),
            approval_id: approval_id.clone(),
        })?;
        Ok(InvocationResume::Invoke { approval_id })
    }

    fn completed(&self, id: &str, checkpoint: Option<Value>) -> Result<(), Failure> {
        self.state()?.append(Record::Published {
            id: id.into(),
            checkpoint,
        })
    }

    fn restore_approvals(&self, id: &str) -> Result<BTreeMap<String, String>, Failure> {
        Ok(self
            .state()?
            .history_reviews
            .get(id)
            .cloned()
            .unwrap_or_default())
    }

    fn restore_failed(
        &self,
        id: &str,
        operation: &aixand_ir::OperationIdentity,
        error: &Failure,
    ) -> Result<(), Failure> {
        let expected = match operation.id.as_str() {
            "carrier.message.send" | "carrier.message.reply" => "carrier.message.read_sent",
            "carrier.mailbox.wait" | "carrier.message.wait_for_reply" => {
                "carrier.message.read_inbox"
            }
            _ => return Ok(()),
        };
        let Some(details) = error.details.as_deref() else {
            return Ok(());
        };
        let policy = &details["policy"];
        if error.code != "PolicyError" || policy["operation"].as_str() != Some(expected) {
            return Ok(());
        }
        let Some(message_id) = details["restore_message_id"].as_i64() else {
            return Ok(());
        };
        let mut state = self.state()?;
        let retained = state
            .history_reviews
            .get(id)
            .and_then(|rows| rows.get(&message_id.to_string()));
        let approval_id = match policy["effect"].as_str() {
            Some("REQUIRE_APPROVAL") => {
                let Some(value) = policy["approval_id"].as_str() else {
                    return Ok(());
                };
                Some(value.to_owned())
            }
            Some("DENY" | "target_changed") => None,
            _ => return Ok(()),
        };
        if retained == approval_id.as_ref() {
            return Ok(());
        }
        state.append(Record::HistoryReview {
            id: id.into(),
            message_id,
            operation: expected.into(),
            approval_id,
            decision_id: policy["decision_id"].as_str().map(str::to_owned),
        })
    }

    fn failed(
        &self,
        id: &str,
        operation: &aixand_ir::OperationIdentity,
        error: &Failure,
    ) -> Result<(), Failure> {
        // Only an exact pre-dispatch rejection permits a new admission.
        // The operation may already have redeemed its previous approval.
        let rejected = match (
            operation.id.as_str(),
            error.code.as_str(),
            error.details.as_deref(),
        ) {
            ("aixand.agent.send", "UndercurrentError", Some(details))
                if details["effect_certainty"] == "known_absent"
                    && details["product_category"] == "revision_precondition_failed" =>
            {
                details["blocked_input_id"].as_str()
            }
            ("aixand.agent.stop", "UndercurrentError", Some(details))
                if details["effect_certainty"] == "known_absent"
                    && details["product_category"] == "revision_precondition_failed" =>
            {
                details["blocked_stop_id"].as_str()
            }
            ("aixand.agents.spawn", "ProviderPlacementChanged", Some(details))
                if details["effect_certainty"] == "known_absent" =>
            {
                details["blocked_launch_id"].as_str()
            }
            _ => None,
        };
        if rejected.is_some() && rejected == self.effect_key(id).as_deref() {
            let mut state = self.state()?;
            if matches!(state.steps.get(id), Some(Step::Started(_))) {
                state.append(Record::Ready {
                    id: id.into(),
                    approval_id: None,
                    decision_id: None,
                })?;
            }
            return Ok(());
        }
        // A nested policy failure can follow an owner effect (for example, a
        // successful launch followed by denied setup input).
        if error.code != "PolicyError" {
            return Ok(());
        }
        let Some(policy) = error
            .details
            .as_deref()
            .and_then(|value| value.get("policy"))
        else {
            return Ok(());
        };
        // A receipt review can interrupt a later send before its own admission.
        // Only the SDK's explicit proof for this delivery permits a fresh send.
        if operation.id == "aixand.agent.send"
            && matches!(
                policy["operation"].as_str(),
                Some("carrier.message.read_inbox" | "carrier.message.ack")
            )
            && let Some(key) = self.effect_key(id)
            && error
                .details
                .as_deref()
                .and_then(|d| d["blocked_input_id"].as_str())
                == Some(key.as_str())
        {
            let mut state = self.state()?;
            if let Some(Step::Started(approval_id)) = state.steps.get(id) {
                let approval_id = approval_id.clone();
                state.append(Record::Ready {
                    id: id.into(),
                    approval_id,
                    decision_id: None,
                })?;
            }
            return Ok(());
        }
        let expected = match operation.id.as_str() {
            "aixand.agents.spawn" => "sdk.agent.spawn",
            "aixand.agent.send" => "sdk.agent.send",
            "aixand.agent.stop" => "sdk.agent.stop",
            "carrier.message.send" | "carrier.message.reply" => "carrier.message.send",
            "carrier.message.ack" => "carrier.message.ack",
            "carrier.mailbox.wait" | "carrier.message.wait_for_reply" => {
                "carrier.message.read_pending"
            }
            _ => return Ok(()),
        };
        if policy["operation"].as_str() != Some(expected) {
            return Ok(());
        }
        let mut state = self.state()?;
        let approval_id = match policy["effect"].as_str() {
            Some("REQUIRE_APPROVAL") => {
                let Some(approval_id) = policy["approval_id"].as_str() else {
                    return Ok(());
                };
                Some(approval_id.to_owned())
            }
            Some("unavailable") => match state.steps.get(id) {
                Some(Step::Started(approval_id)) => approval_id.clone(),
                _ => None,
            },
            Some("DENY" | "target_changed") => None,
            _ => return Ok(()),
        };
        state.append(Record::Ready {
            id: id.into(),
            approval_id,
            decision_id: policy["decision_id"].as_str().map(str::to_owned),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unproven_placement_failure_stays_in_reconciliation() -> Result<(), Failure> {
        let file = std::env::temp_dir().join(format!(
            "ir-placement-{}-{}.state",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let journal = Journal::open(&file, "workflow", false)?;
        let spawn = aixand_ir::OperationIdentity {
            id: "aixand.agents.spawn".into(),
            version: "1.0.0".into(),
        };
        journal.begin("launch", InterruptedInvocation::Reconcile)?;
        let key = journal.effect_key("launch");
        for details in [
            serde_json::json!({}),
            serde_json::json!({"effect_certainty":"unknown", "blocked_launch_id":key}),
            serde_json::json!({"effect_certainty":"known_absent", "blocked_launch_id":journal.effect_key("other")}),
            serde_json::json!({"effect_certainty":"known_absent", "blocked_input_id":key}),
        ] {
            let error = Failure::new("ProviderPlacementChanged", "changed").with_details(details);
            journal.failed("launch", &spawn, &error)?;
            assert!(matches!(
                journal.begin("launch", InterruptedInvocation::Reconcile)?,
                InvocationResume::Reconcile
            ));
        }
        drop(journal);
        std::fs::remove_file(file).map_err(journal_error)
    }

    #[test]
    fn rejected_write_needs_exact_evidence_and_new_admission() -> Result<(), Failure> {
        rejected_mutation("aixand.agent.send", "blocked_input_id")
    }

    #[test]
    fn rejected_stop_needs_exact_evidence_and_new_admission() -> Result<(), Failure> {
        rejected_mutation("aixand.agent.stop", "blocked_stop_id")
    }

    fn rejected_mutation(operation: &str, field: &str) -> Result<(), Failure> {
        let file = std::env::temp_dir().join(format!(
            "ir-rejected-{field}-{}-{}.state",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let journal = Journal::open(&file, "workflow", false)?;
        let mutation = aixand_ir::OperationIdentity {
            id: operation.into(),
            version: "1.0.0".into(),
        };
        journal.state()?.append(Record::Started {
            id: "step".into(),
            approval_id: Some("redeemed".into()),
        })?;
        let evidence = serde_json::json!({
            "effect_certainty": "known_absent",
            "product_category": "revision_precondition_failed",
            (field): journal.effect_key("step"),
        });
        let failure = |details| {
            Failure::new("UndercurrentError", "rejected")
                .at("step", &mutation)
                .with_details(details)
        };
        for (name, value) in [
            ("effect_certainty", "unknown"),
            ("product_category", "failed_precondition"),
            (field, "another"),
        ] {
            let mut wrong = evidence.clone();
            wrong[name] = value.into();
            journal.failed("step", &mutation, &failure(wrong))?;
            assert!(matches!(
                journal.begin("step", InterruptedInvocation::Reconcile)?,
                InvocationResume::Reconcile
            ));
        }
        let rejected = failure(evidence);
        journal.failed("step", &mutation, &rejected)?;
        assert!(journal.needs_reconciliation(&rejected)?);
        drop(journal);
        let resumed = Journal::open(&file, "workflow", true)?;
        let admission = resumed.begin("step", InterruptedInvocation::Reconcile)?;
        drop(resumed);
        std::fs::remove_file(file).map_err(journal_error)?;
        assert!(matches!(
            admission,
            InvocationResume::Invoke { approval_id: None }
        ));
        Ok(())
    }

    #[test]
    fn prior_receipt_review_must_identify_the_unstarted_input() -> Result<(), Failure> {
        let file = std::env::temp_dir().join(format!(
            "ir-receipt-{}-{}.state",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let journal = Journal::open(&file, "workflow", false)?;
        let send = aixand_ir::OperationIdentity {
            id: "aixand.agent.send".into(),
            version: "1.0.0".into(),
        };
        journal.state()?.append(Record::Started {
            id: "next".into(),
            approval_id: Some("input-review".into()),
        })?;
        let blocked = |key| {
            Failure::new("PolicyError", "waiting").with_details(serde_json::json!({
                "blocked_input_id": key,
                "policy": {"operation":"carrier.message.ack", "effect":"REQUIRE_APPROVAL",
                           "approval_id":"receipt-review"}
            }))
        };
        for proof in [None, journal.effect_key("other")] {
            journal.failed("next", &send, &blocked(proof))?;
            assert!(matches!(
                journal.begin("next", InterruptedInvocation::Reconcile)?,
                InvocationResume::Reconcile
            ));
        }
        journal.failed("next", &send, &blocked(journal.effect_key("next")))?;
        drop(journal);
        let resumed = Journal::open(&file, "workflow", true)?;
        let admission = resumed.begin("next", InterruptedInvocation::Reconcile)?;
        drop(resumed);
        std::fs::remove_file(file).map_err(journal_error)?;
        assert!(matches!(
            admission,
            InvocationResume::Invoke { approval_id: Some(id) } if id == "input-review"
        ));
        Ok(())
    }
}
