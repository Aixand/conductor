use crate::{Error, Result};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::time::{SystemTime, UNIX_EPOCH};

pub const MAX_REQUEST_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_RESPONSE_BYTES: usize = 16 * 1024 * 1024;
pub(crate) const EMERGENCY_CAPACITY_METADATA: &str = "sentinel.emergency_capacity";

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Submission {
    pub key: String,
    pub workflow: Value,
    #[serde(default = "object")]
    pub inputs: Value,
    #[serde(default = "object")]
    pub metadata: Value,
}

fn object() -> Value {
    json!({})
}

impl Submission {
    pub fn validate_envelope(&self) -> Result<()> {
        if self.key.trim().is_empty() || self.key.len() > 256 {
            return Err(Error::new(
                "request",
                "key must contain 1–256 bytes of nonempty text",
            ));
        }
        if !self.inputs.is_object() || !self.metadata.is_object() {
            return Err(Error::new(
                "request",
                "inputs and metadata must be JSON objects",
            ));
        }
        if let Some(context) = self.metadata.get("agent_context") {
            validate_agent_context(context)?;
        }
        if let Some(emergency) = self.metadata.get(EMERGENCY_CAPACITY_METADATA)
            && !(emergency.as_object().is_some_and(|value| value.len() == 2)
                && emergency["pool_id"]
                    .as_str()
                    .is_some_and(crate::admission::valid_id)
                && emergency["reason"].as_str().is_some_and(|reason| {
                    !reason.trim().is_empty() && reason.chars().count() <= 512
                }))
        {
            return Err(Error::new(
                "request",
                "Emergency capacity requires a pool identifier and a nonempty reason of at most 512 characters",
            ));
        }
        if serde_json::to_vec(self)?.len() > MAX_REQUEST_BYTES {
            return Err(Error::new("request", "submission exceeds 4 MiB"));
        }
        Ok(())
    }

    /// Reviewed content is independent of the operation key used for replay.
    pub fn workflow_material(&self) -> Result<Value> {
        Ok(json!({
            "schema_version": 1,
            "workflow_digest": digest(&self.workflow)?,
            "inputs_digest": digest(&self.inputs)?,
            "metadata_digest": digest(&self.metadata)?,
        }))
    }

    pub fn digest(&self) -> Result<String> {
        digest(&serde_json::to_value(self)?)
    }
}

fn validate_agent_context(value: &Value) -> Result<()> {
    let object = value
        .as_object()
        .ok_or_else(|| Error::new("agent_context", "Agent context must be an object"))?;
    if object
        .keys()
        .any(|key| key != "labels" && key != "metadata")
    {
        return Err(Error::new(
            "agent_context",
            "Agent context accepts labels and metadata only",
        ));
    }
    for kind in ["labels", "metadata"] {
        let Some(layer) = object.get(kind) else {
            continue;
        };
        let entries = layer.as_object().ok_or_else(|| {
            Error::new("agent_context", "Agent attributes must be string mappings")
        })?;
        if entries.len() > 64 {
            return Err(Error::new(
                "agent_context",
                "Agent attribute maps accept at most 64 entries",
            ));
        }
        for (key, value) in entries {
            let maximum = if kind == "labels" { 256 } else { 4096 };
            let value = value.as_str().ok_or_else(|| {
                Error::new("agent_context", "Agent attribute values must be strings")
            })?;
            if key.is_empty()
                || key.len() > 64
                || key.starts_with("agent_manager.")
                || key.chars().any(char::is_control)
                || value.len() > maximum
                || value.chars().any(char::is_control)
            {
                return Err(Error::new(
                    "agent_context",
                    "Invalid agent attribute key or value",
                ));
            }
        }
    }
    Ok(())
}

pub fn digest(value: &Value) -> Result<String> {
    Ok(format!(
        "sha256:{:x}",
        Sha256::digest(aixand_ir::canonicalize(value)?)
    ))
}

pub(crate) fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobState {
    Queued,
    Running,
    Completed,
    Failed,
    Cancelled,
    Blocked,
    Uncertain,
}

impl JobState {
    pub fn settled(self) -> bool {
        !matches!(self, Self::Queued | Self::Running)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobControlAction {
    Hold,
    Release,
    Cancel,
    Resume,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JobControl {
    pub operation_id: String,
    pub job_id: String,
    pub submission_key: String,
    pub action: JobControlAction,
    #[serde(default)]
    pub expected_attempt_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_control_revision: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JobIncident {
    pub id: String,
    pub decision_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_sequence: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<JobIncidentKind>,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum JobIncidentKind {
    RunDeadlineExceeded,
    RunUsageExceeded,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct JobControlReceipt {
    pub control: JobControl,
    pub state: JobState,
    pub attempt_id: Option<String>,
    pub held: bool,
    pub cancel_requested: bool,
    pub status_sequence: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub applied: Option<bool>,
    pub error: Option<Value>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Job {
    pub sequence: i64,
    pub id: String,
    pub state: JobState,
    pub submission: Submission,
    pub request_digest: String,
    pub engine_digest: String,
    pub attempt_id: Option<String>,
    pub created_at: i64,
    pub updated_at: i64,
    pub cancel_requested: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub control_sequence: Option<i64>,
    pub result: Option<Value>,
    pub error: Option<Value>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct JobSummary {
    pub sequence: i64,
    pub id: String,
    pub key: String,
    pub state: JobState,
    pub created_at: i64,
    pub updated_at: i64,
    pub cancel_requested: bool,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Event {
    pub sequence: i64,
    pub job_id: String,
    pub recorded_at: i64,
    pub kind: String,
    pub data: Value,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Events {
    pub events: Vec<Event>,
    pub state: JobState,
    pub next_after: i64,
    pub has_more: bool,
}

fn page_size() -> usize {
    100
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RootBudgetContract {
    pub authority: String,
    pub scope: String,
    pub usage_estimate: Option<Value>,
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConductorBudgetMetering {
    pub home: String,
    pub submission_digest: String,
    pub decision_id: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub token_meter_required: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recovery_authority: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub delegated_recovery: bool,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "owner", rename_all = "snake_case", deny_unknown_fields)]
pub enum BudgetOwner {
    Conductor {
        #[serde(default)]
        metering: Option<ConductorBudgetMetering>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        wall_deadline_at: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        dispatch_budget_authority: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        dispatch_budget_grant: Option<DispatchBudgetGrant>,
    },
    Runner {
        contract: RootBudgetContract,
    },
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DispatchBudgetGrant {
    pub origin: String,
    pub token: String,
}

impl std::fmt::Debug for DispatchBudgetGrant {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("DispatchBudgetGrant")
            .field("origin", &self.origin)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Copy, Default)]
pub(crate) struct ConductorChatAdmission<'a> {
    pub deadline: Option<&'a str>,
    pub authority: Option<&'a str>,
    pub grant: Option<&'a DispatchBudgetGrant>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkflowDisclosureAccess {
    Inputs,
    Result,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkflowDisclosure {
    pub id: String,
    pub submission_key: String,
    pub access: WorkflowDisclosureAccess,
    pub grant_id: String,
    pub binding_digest: String,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContinuationBinding {
    pub id: String,
    pub parent_id: String,
    pub submission_key: String,
    pub registration_key: String,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum Request {
    Health,
    PrepareWorkflowBudgetMetering {
        submission: Submission,
    },
    WorkflowSubmissionFingerprint {
        submission: Submission,
    },
    WorkflowContinuationFingerprint {
        id: String,
        key: String,
        target: Submission,
        #[serde(default)]
        input_map: BTreeMap<String, String>,
    },
    Submit {
        submission: Submission,
    },
    SubmitWithBudget {
        submission: Submission,
        budget: BudgetOwner,
    },
    WorkflowControl {
        key: String,
        request: Box<Request>,
    },
    List {
        #[serde(default)]
        after: i64,
        #[serde(default = "page_size")]
        limit: usize,
    },
    Inspect {
        id: String,
    },
    WorkflowDisclosure(WorkflowDisclosure),
    FailedChatEffect {
        id: String,
        submission_key: String,
        attempt_id: String,
        invocation_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        effect_operation: Option<String>,
    },
    FailedDeliveryEffect {
        id: String,
        submission_key: String,
        attempt_id: String,
        invocation_id: String,
    },
    InspectWorkflowBudgetJob {
        id: String,
        #[serde(default)]
        effect: Option<Value>,
    },
    LegacyWorkflowBudgetJobs {
        #[serde(default)]
        after: i64,
        #[serde(default = "page_size")]
        limit: usize,
        #[serde(default)]
        include_children: bool,
    },
    Lookup {
        key: String,
    },
    Result {
        id: String,
    },
    Events {
        id: String,
        #[serde(default)]
        after: i64,
        #[serde(default = "page_size")]
        limit: usize,
    },
    HumanWaits {
        id: String,
        #[serde(default)]
        after: i64,
        #[serde(default = "page_size")]
        limit: usize,
    },
    HumanWaitAnswerTarget {
        id: String,
        submission_key: String,
        wait_id: String,
        answer: crate::human::WaitAnswer,
    },
    AnswerHumanWait {
        id: String,
        wait_id: String,
        answer: crate::human::WaitAnswer,
    },
    Cancel {
        id: String,
    },
    CancelKey {
        key: String,
    },
    SealUnsubmitted {
        key: String,
    },
    Resume {
        id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        expected_control_revision: Option<String>,
    },
    JobControl {
        control: JobControl,
    },
    WorkflowRecoveryControl {
        control: JobControl,
        decision_id: String,
        native: bool,
    },
    JobIncidentControl {
        control: JobControl,
        incident: JobIncident,
    },
    JobControlReceipt {
        control: JobControl,
    },
    JobControlTarget {
        id: String,
        submission_key: String,
    },
    Plan {
        id: String,
    },
    Amend {
        id: String,
        key: String,
        expected_revision: u64,
        workflow: Value,
        #[serde(default)]
        authoring: Option<Value>,
    },
    Hold {
        id: String,
    },
    Release {
        id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        expected_control_revision: Option<String>,
    },
    Continue {
        id: String,
        key: String,
        target: Submission,
        #[serde(default)]
        input_map: BTreeMap<String, String>,
    },
    ReplayContinuation {
        id: String,
        key: String,
        target: Submission,
        #[serde(default)]
        input_map: BTreeMap<String, String>,
    },
    Continuations {
        id: String,
    },
    CancelContinuation {
        id: String,
    },
    InspectBoundContinuation(ContinuationBinding),
    CancelBoundContinuation(ContinuationBinding),
    Runs {
        #[serde(default)]
        offset: usize,
        #[serde(default = "page_size")]
        limit: usize,
    },
    EnableEdits {
        id: String,
        key: String,
        #[serde(default)]
        authoring: Option<Value>,
        #[serde(default)]
        groups: BTreeMap<String, Vec<String>>,
        #[serde(default)]
        identities: BTreeMap<String, String>,
    },
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Response {
    pub ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<Error>,
}

impl From<Result<Value>> for Response {
    fn from(value: Result<Value>) -> Self {
        match value {
            Ok(data) => Self {
                ok: true,
                data: Some(data),
                error: None,
            },
            Err(error) => Self {
                ok: false,
                data: None,
                error: Some(error),
            },
        }
    }
}
