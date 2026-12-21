//! One Runner program for dependency graphs, native chats and SDK operations.
use crate::{
    Error, Result,
    engine::Observer,
    plans::{DispatchHandoff, PlanControl, RetryAttempt},
};
use aixand_ir::{
    CatalogRegistry, Expression, Named, PathSegment, Reference, Step, Value, Workflow,
    parse_catalog,
};
use aixand_ir_runner::{Binding, BindingRegistry, Failure, InvocationContext};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{Value as Json, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};

pub const FORMAT: &str = "aixand.workflow-graph";
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Graph {
    pub format: String,
    pub version: u32,
    pub workflow: Workflow,
    pub dependencies: Named<Vec<String>>,
    #[serde(default)]
    pub context: Context,
    #[serde(
        default,
        rename = "retryPolicies",
        skip_serializing_if = "std::collections::BTreeMap::is_empty"
    )]
    pub retry_policies: Named<RetryPolicy>,
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub groups: Named<Vec<String>>,
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub identities: Named<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RetryPolicy {
    pub version: u8,
    pub max_attempts: u8,
    pub delay_ms: u32,
}
#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Context {
    pub project_id: Option<String>,
    pub origin_chat_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub suite_route: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backend: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sdk_approval_policy: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permission_mode: Option<crate::permissions::PermissionMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permission_source: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub require_explicit_access: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile_selection: Option<crate::profiles::ProfileSelection>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile_requirements: Option<Json>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resource_capture: Option<crate::profiles::ResourceCapture>,
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub chat_policies: Named<ChatPolicy>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ChatPolicy {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sdk_approval_policy: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permission_mode: Option<crate::permissions::PermissionMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permission_source: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile_selection: Option<crate::profiles::ProfileSelection>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile_requirements: Option<Json>,
}
impl Graph {
    pub fn parse(value: &Json) -> Result<Self> {
        let graph: Self = serde_json::from_value(value.clone())?;
        let sdk = crate::native::validate_sdk_execution(
            graph.context.provider.as_deref(),
            graph.context.backend.as_deref(),
            graph.context.sdk_approval_policy.as_deref(),
        )?;
        if sdk
            && (graph.context.permission_mode.is_some()
                || graph.context.require_explicit_access == Some(true))
        {
            return Err(Error::new(
                "validation",
                "SDK workflow context cannot claim Codex sandbox presets",
            ));
        }
        if graph.format != FORMAT
            || !matches!(graph.version, 1 | 2)
            || graph.dependencies.is_empty()
            || graph.dependencies.len() > 500
        {
            return Err(Error::new(
                "graph",
                "Use a version 1 workflow graph with 1–500 operations",
            ));
        }
        if graph.version == 2 {
            let ids: std::collections::BTreeSet<_> = graph
                .workflow
                .body
                .steps()
                .iter()
                .map(|step| step.id())
                .collect();
            let grouped: Vec<_> = graph
                .groups
                .values()
                .flatten()
                .map(String::as_str)
                .collect();
            let unique: std::collections::BTreeSet<_> = grouped.iter().copied().collect();
            if graph.groups.is_empty()
                || graph.groups.values().any(Vec::is_empty)
                || grouped.len() != unique.len()
                || unique != ids
            {
                return Err(Error::new(
                    "graph",
                    "Version 2 groups must cover every operation exactly once",
                ));
            }
            let deliveries: Vec<_> = graph
                .workflow
                .body
                .steps()
                .iter()
                .filter(|step| {
                    step.identity()
                        .is_some_and(|op| op.id == "carrier.human.deliver")
                })
                .collect();
            if deliveries.len() > 1 {
                return Err(Error::new("graph", "Use one final human delivery"));
            }
            if let Some(delivery) = deliveries.first() {
                let mut ancestors = std::collections::BTreeSet::new();
                let mut todo = graph
                    .dependencies
                    .get(delivery.id())
                    .cloned()
                    .unwrap_or_default();
                while let Some(id) = todo.pop() {
                    if ancestors.insert(id.clone()) {
                        todo.extend(graph.dependencies.get(&id).cloned().unwrap_or_default());
                    }
                }
                if ids
                    .iter()
                    .any(|id| *id != delivery.id() && !ancestors.contains(*id))
                {
                    return Err(Error::new(
                        "graph",
                        "Final delivery must wait for every other operation",
                    ));
                }
            }
        }
        if !graph.retry_policies.is_empty() {
            if graph.version != 2 || !graph.resumable() {
                return Err(Error::new(
                    "retry_policy",
                    "Operation retry requires a resumable version 2 graph",
                ));
            }
            for (id, policy) in &graph.retry_policies {
                if policy.version != 1
                    || !(2..=8).contains(&policy.max_attempts)
                    || !(1..=60_000).contains(&policy.delay_ms)
                    || !graph.workflow.body.steps().iter().any(|step| {
                        step.id() == id
                            && step.identity().is_some_and(|operation| {
                                operation.id == "aixand.project.chat"
                                    && operation.version == "1.0.0"
                            })
                    })
                {
                    return Err(Error::new(
                        "retry_policy",
                        format!("Invalid retry policy for operation {id}"),
                    ));
                }
            }
        }
        if let Some(policy) = &graph.context.profile_selection {
            policy.validate()?;
        }
        if graph.context.resource_capture == Some(crate::profiles::ResourceCapture::Workflow)
            && graph.workflow.body.operations().iter().any(|step| {
                step.identity()
                    .is_some_and(|op| op.id == "aixand.project.chat")
                    && !graph
                        .context
                        .chat_policies
                        .get(step.id())
                        .and_then(|policy| policy.profile_requirements.as_ref())
                        .or(graph.context.profile_requirements.as_ref())
                        .is_some_and(crate::profiles::captured_resources)
            })
        {
            return Err(Error::new(
                "validation",
                "Workflow resource capture requires prepared immutable resources for every chat operation",
            ));
        }
        for (id, policy) in &graph.context.chat_policies {
            if graph.context.resource_capture == Some(crate::profiles::ResourceCapture::Workflow)
                && !policy
                    .profile_requirements
                    .as_ref()
                    .or(graph.context.profile_requirements.as_ref())
                    .is_some_and(crate::profiles::captured_resources)
            {
                return Err(Error::new(
                    "validation",
                    "Workflow resource capture requires prepared immutable chat resources",
                ));
            }
            if !graph.workflow.body.operations().iter().any(|step| {
                step.id() == id
                    && step
                        .identity()
                        .is_some_and(|op| op.id == "aixand.project.chat")
            }) {
                return Err(Error::new(
                    "validation",
                    "Chat policies must reference project chat operations",
                ));
            }
            if let Some(selection) = &policy.profile_selection {
                selection.validate()?;
            }
            let sdk = crate::native::validate_sdk_execution(
                graph.context.provider.as_deref(),
                graph.context.backend.as_deref(),
                graph.context.sdk_approval_policy.as_deref(),
            )?;
            if sdk
                && (policy.permission_mode.is_some()
                    || !matches!(policy.sdk_approval_policy.as_deref(), Some("ask" | "deny")))
            {
                return Err(Error::new(
                    "validation",
                    "SDK stages require explicit tool approval policies",
                ));
            }
            if !sdk && policy.permission_mode.is_none() {
                return Err(Error::new(
                    "validation",
                    "Prepare graph access before submission",
                ));
            }
        }
        if graph.context.require_explicit_access == Some(true)
            && graph.workflow.body.operations().iter().any(|step| {
                step.identity()
                    .is_some_and(|op| op.id == "aixand.project.chat")
                    && !graph.context.chat_policies.contains_key(step.id())
            })
        {
            return Err(Error::new(
                "validation",
                "Manual access requires a selection for every chat stage",
            ));
        }
        Ok(graph)
    }
    pub fn resumable(&self) -> bool {
        self.workflow.body.operations().iter().all(|step| {
            step.identity().is_some_and(|op| {
                [
                    "workflow.value",
                    "workflow.text",
                    "verifier.verify",
                    "aixand.project.chat",
                    "carrier.human.deliver",
                ]
                .contains(&op.id.as_str())
            })
        })
    }
    pub(crate) fn token_meterable(&self) -> bool {
        self.version == 2
            && self.resumable()
            && self.has_chats()
            && matches!(
                (
                    self.context.provider.as_deref(),
                    self.context.backend.as_deref()
                ),
                (Some("codex"), Some("native-codex")) | (Some("opencode"), Some("opencode-native"))
            )
            && self.context.suite_route.is_some()
    }

    pub fn has_chats(&self) -> bool {
        self.workflow.body.operations().iter().any(|step| {
            step.identity()
                .is_some_and(|op| op.id == "aixand.project.chat")
        })
    }
    pub(crate) fn supports_metered_retries(capabilities: &Json) -> bool {
        capabilities["receipt_version"] == 1 && capabilities["retry_meter_binding_version"] == 1
    }
    pub fn has_delivery(&self) -> bool {
        self.workflow.body.operations().iter().any(|step| {
            step.identity()
                .is_some_and(|op| op.id == "carrier.human.deliver")
        })
    }
}

pub fn catalog() -> Result<aixand_ir::Catalog> {
    let input = |kind: &str| json!({"type":{"kind":kind},"required":true});
    let output = |kind: &str| json!({"type":{"kind":kind}});
    Ok(parse_catalog(&json!({"contract_version":"0.1","package":{"id":"workflow","version":"1.0.0"},"operations":[
        {"id":"workflow.value","version":"1.0.0","inputs":{"value":input("json")},"outputs":{"value":output("json")}},
        {"id":"workflow.text","version":"1.0.0","inputs":{"value":input("json")},"outputs":{"text":output("string")}},
        {"id":"aixand.project.chat","version":"1.0.0","inputs":{"title":input("string"),"instruction":input("string"),"reports":input("json")},"outputs":{"result":output("json")}},
        {"id":"carrier.human.deliver","version":"1.0.0","inputs":{"title":input("string"),"value":input("json")},"outputs":{"delivery":output("json")}}
    ]}).to_string())?)
}

fn acknowledgment_details(code: &str, details: &Json, binding: Option<&str>) -> Option<Json> {
    if code == "workflow_token_meter_gap" {
        let expected = binding.filter(|value| !value.is_empty())?;
        return (details["acknowledged_report_binding"].as_str() == Some(expected))
            .then(|| json!({"acknowledged_report_binding":expected}));
    }
    let reason = details["reason"].as_str()?;
    if code == "effect_uncertain" && binding.is_none() && reason == "report_binding_required" {
        return Some(json!({"reason":reason}));
    }
    let decision = details["decision_id"]
        .as_str()
        .filter(|id| crate::failed_effect::valid_task(id))?;
    // Carrier uses SQLite integer IDs. Keep their full precision in operator-facing JSON.
    let message = details["carrier_message_id"]
        .as_str()?
        .parse::<i64>()
        .ok()
        .filter(|id| *id > 0)?;
    let mut proof =
        json!({"reason":reason,"decision_id":decision,"carrier_message_id":message.to_string()});
    match (code, reason) {
        ("suite_unavailable", "carrier_acknowledgment_approval_required") => {
            let approval = details["approval_id"]
                .as_str()
                .filter(|id| crate::failed_effect::valid_task(id))?;
            proof["approval_id"] = json!(approval);
        }
        ("effect_uncertain", "carrier_acknowledgment_denied") => {
            if let Some(approval) = details["approval_id"]
                .as_str()
                .filter(|id| crate::failed_effect::valid_task(id))
            {
                proof["approval_id"] = json!(approval);
            }
        }
        _ => return None,
    }
    Some(proof)
}

pub(crate) fn observe_acknowledgment_review(observer: &Observer, invocation: &str, error: &Error) {
    if let Some(details) = error
        .details
        .as_ref()
        .filter(|details| details["reason"] == "carrier_acknowledgment_approval_required")
    {
        observer(json!({
            "event":"carrier_acknowledgment_review", "operation":"carrier.message.ack",
            "invocation_id":invocation, "approval_id":details["approval_id"],
            "decision_id":details["decision_id"], "carrier_message_id":details["carrier_message_id"],
        }));
    }
}

pub async fn rpc(socket: &Path, op: &str, args: Json) -> Result<Json> {
    publication_rpc(socket, op, args, None).await
}

fn publication_operation(op: &str) -> bool {
    matches!(
        op,
        "graph_publish"
            | "publish"
            | "metered_publish"
            | "inspect_graph_publish"
            | "inspect_publish"
            | "inspect_metered_publish"
    )
}

pub(crate) async fn publication_rpc(
    socket: &Path,
    op: &str,
    args: Json,
    pending: Option<(&PlanControl, &str)>,
) -> Result<Json> {
    let inspected_job = args["job_id"]
        .as_str()
        .filter(|_| op.starts_with("inspect_"))
        .map(str::to_owned);
    let saved = pending.map(|_| args.clone());
    let reply = exchange_rpc(socket, op, args, None, None, pending).await;
    if publication_operation(op) {
        // A corrupt delivery receipt cannot authorize a failure notice for
        // the same job. Resume must reconcile the pinned publication.
        let unconfirmed = match &reply {
            Err(error) => matches!(
                error.code.as_str(),
                "suite_protocol" | "suite_response_limit" | "response_limit" | "effect_failed"
            ),
            Ok(receipt) if receipt.get("refused").is_some() => {
                receipt["refused"] != true
                    || receipt.as_object().is_none_or(|obj| obj.len() != 4)
                    || !inspected_job.as_ref().is_some_and(|job| {
                        crate::failed_effect::valid_publication_refusal(job, receipt)
                    })
            }
            Ok(receipt) => !confirmed_publication(receipt),
        };
        if unconfirmed {
            return Err(Error::new(
                "effect_uncertain",
                "The effect owner did not confirm the original workflow publication",
            ));
        }
    }
    if let Some((control, invocation)) = pending
        && let Err(error) = &reply
    {
        control.record_receipt_review(invocation, error)?;
    }
    if let Some((control, invocation)) = pending
        && (reply.is_ok()
            || reply.as_ref().is_err_and(|error| {
                error.code == "carrier_publication_denied" || publication_review(error).is_some()
            }))
    {
        control
            .clear_publication(
                invocation,
                op,
                saved.as_ref().expect("saved publication"),
                None,
            )
            .map_err(|error| Error::new("effect_uncertain", error.message))?;
    }
    reply
}

// Suite binds the exact request frame (including its newline) to the small,
// public receipt. The envelope proof must never become workflow output.
fn publication_matches(frame: &[u8], args: &Json, response: &Json) -> bool {
    use sha2::{Digest, Sha256};
    let receipt = &response["data"];
    let Some(binding) = response.get("publication_binding") else {
        // Record-only embedded hosts and custom transports can return a bare
        // acknowledgment. Suite project deliveries require the bound reply.
        return args["context"]["suiteRoute"].is_null()
            && receipt.get("address").is_none()
            && receipt.get("workflow_id").is_none();
    };
    let Ok(encoded) = aixand_ir::canonicalize(receipt) else {
        return false;
    };
    let digest = Sha256::new()
        .chain_update(frame)
        .chain_update(encoded)
        .finalize();
    binding == &format!("sha256:{digest:x}")
}

// Only an explicit refusal before the owner created a Carrier intent can
// release the pending success report for a separate failure notice.
fn unpublished_meter_gap(frame: &[u8], args: &Json, response: &Json) -> bool {
    use sha2::{Digest, Sha256};
    let digest = Sha256::new()
        .chain_update(frame)
        .chain_update(b"workflow_token_meter_gap")
        .finalize();
    args["failed"] == false
        && response["ok"] == false
        && response.get("data").is_none()
        && response.get("publication_binding").is_none()
        && response["error"]["code"] == "workflow_token_meter_gap"
        && response["unsubmitted_publication"] == format!("sha256:{digest:x}")
}

fn confirmed_publication(receipt: &Json) -> bool {
    let mut confirmed = false;
    for key in ["recorded", "acknowledged"] {
        if let Some(flag) = receipt.get(key) {
            if flag != true {
                return false;
            }
            confirmed = true;
        }
    }
    match receipt.get("message_id") {
        Some(id) => {
            id.as_u64().is_some_and(|id| id > 0)
                || id.as_str().is_some_and(|id| !id.trim().is_empty())
        }
        None => confirmed,
    }
}

struct WorkerReview<'a> {
    operation: &'static str,
    decision: Option<String>,
    policy: &'a crate::admission::JobPolicy,
    invocation: &'a str,
    intent: &'a str,
    facts: Json,
    new_dispatch: bool,
    cancellation: &'a tokio_util::sync::CancellationToken,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ToolInventory {
    digest: String,
    definition_digest: String,
    exposure_digest: String,
    servers: u32,
    tools: u32,
    connected: u32,
    required: u32,
    missing: u32,
}

impl ToolInventory {
    fn checked(value: Json) -> Result<Self> {
        let evidence: Self = serde_json::from_value(value)?;
        if evidence.required == 0
            || evidence.missing != 0
            || evidence.required > evidence.connected
            || evidence.connected > evidence.servers
            || evidence.tools == 0
            || [
                &evidence.digest,
                &evidence.definition_digest,
                &evidence.exposure_digest,
            ]
            .iter()
            .any(|s| !s.strip_prefix("sha256:").is_some_and(hex_digest))
        {
            return Err(Error::new(
                "validation",
                "Invalid live graph worker tool evidence",
            ));
        }
        Ok(evidence)
    }
}

#[derive(Deserialize)]
#[serde(tag = "provider_start", rename_all = "snake_case", deny_unknown_fields)]
enum StartFrame {
    Reserve {},
    Started { execution: String },
    Unsubmitted {},
}

enum PendingStart {
    Retained,
    Reserved,
}

impl PendingStart {
    fn check(self, args: &Json, result: &Result<Json>) -> Result<()> {
        // A dropped connection can retry the same guarded exchange.
        if matches!(result, Err(error) if error.code == "suite_unavailable") {
            return Ok(());
        }
        // A graph retry can retain an exact pre-admission rejection instead
        // of a launch. It cannot settle a reservation made on this connection.
        if matches!(self, Self::Retained)
            && args["operation"] == "graph_start_retry"
            && let Some(attempt) = args["request"]["retry_attempt"].as_object()
            && matches!(result, Ok(value) if *value == json!({"retry_rejection":attempt}))
        {
            return Ok(());
        }
        Err(Error::new(
            "effect_uncertain",
            "The owner did not settle the reserved worker start",
        ))
    }
}

// true records an outstanding assignment before its request can reach the
// owner. false restores the previous checkpoint after an explicit refusal.
pub(crate) type StartJournal<'a> = &'a (dyn Fn(bool) -> Result<()> + Sync);

async fn exchange_rpc(
    socket: &Path,
    op: &str,
    args: Json,
    review: Option<WorkerReview<'_>>,
    journal: Option<StartJournal<'_>>,
    publication: Option<(&PlanControl, &str)>,
) -> Result<Json> {
    const LIMIT: usize = 4 * 1024 * 1024;
    let timeout_seconds = if review.is_some() { 360 } else { 25 };
    let checkpoint = |pending| {
        if let Some(save) = journal {
            save(pending).map_err(|error| Error::new("effect_uncertain", error.message))?;
        }
        Ok::<(), Error>(())
    };
    let mut awaiting_assignment = false;
    // A retained guarded launch may already have reserved capacity on a
    // previous connection. Demand its receipt again on every recovery.
    let mut pending = review
        .as_ref()
        .filter(|gate| !gate.new_dispatch)
        .map(|_| PendingStart::Retained);
    let exchange = async {
        let mut stream = crate::transport::connect(socket).await.map_err(|error| {
            Error::new(
                "suite_unavailable",
                format!("Suite RPC {op} could not connect: {error}"),
            )
        })?;
        let mut frame = serde_json::to_vec(&json!({"op":op,"args":args}))?;
        frame.push(b'\n');
        if review.is_none() && journal.is_some() {
            checkpoint(true)?;
            awaiting_assignment = true;
        }
        if let Some((control, invocation)) = publication {
            control.pin_publication(invocation, op, &args)?;
        }
        stream.write_all(&frame).await.map_err(|error| {
            Error::new("suite_unavailable", format!("Suite RPC {op} request write was interrupted: {error}; reconcile the same operation identity"))
        })?;
        let mut stream = BufReader::new(stream);
        let mut bytes = Vec::new();
        (&mut stream)
            .take(LIMIT as u64 + 1)
            .read_until(b'\n', &mut bytes)
            .await.map_err(|error| {
                Error::new("suite_unavailable", format!("Suite RPC {op} response read was interrupted: {error}; reconcile the same operation identity"))
            })?;
        let diagnostic = |code: &str, message: String| Error {
            code: code.into(),
            message,
            details: Some(json!({"operation":op,"response_bytes":bytes.len(),
                "frame_limit_bytes":LIMIT,"newline_terminated":bytes.last() == Some(&b'\n')})),
        };
        if bytes.len() > LIMIT {
            return Err(diagnostic(
                "suite_response_limit",
                format!(
                    "Suite RPC {op} response exceeds {LIMIT}-byte limit (received at least {} bytes)",
                    bytes.len()
                ),
            ));
        }
        if bytes.last() != Some(&b'\n') {
            return Err(diagnostic(
                "suite_unavailable",
                format!(
                    "Suite RPC {op} response ended after {} bytes without a newline; reconcile the same operation identity",
                    bytes.len()
                ),
            ));
        }
        let malformed = || {
            diagnostic(
                "suite_protocol",
                format!(
                    "Suite RPC {op} returned an invalid JSON response envelope ({} bytes, newline present)",
                    bytes.len()
                ),
            )
        };
        let mut response: Json = serde_json::from_slice(&bytes).map_err(|_| malformed())?;
        if publication_operation(op)
            && response["ok"] == true
            && ((op.starts_with("inspect_") && response.get("publication_binding").is_none())
                || !publication_matches(&frame, &args, &response))
        {
            return Err(Error::new(
                "effect_uncertain",
                "The publication receipt does not match this workflow request",
            ));
        }
        if let Some(mut gate) = review {
            let ordinal = gate.facts["attempt_ordinal"]
                .as_u64()
                .ok_or_else(malformed)?;
            let mut frame_size = bytes.len();
            let mut reserved = false;
            let mut settled = false;
            let mut started = false;
            let mut reviewed = false;
            loop {
                let reply = if response.get("provider_start").is_some() {
                    if frame_size > 4096
                        || settled
                        || reviewed
                        || gate.policy.worker_route_max_age().is_none()
                    {
                        return Err(malformed());
                    }
                    let frame: StartFrame =
                        serde_json::from_value(response.clone()).map_err(|_| malformed())?;
                    let (action, body) = match frame {
                        StartFrame::Reserve {} if !reserved => {
                            let route = &gate.facts["provider_worker"]["start_route"];
                            let proof = route
                                .get("quota_fingerprint")
                                .or_else(|| route.get("launch_digest"))
                                .ok_or_else(malformed)?;
                            let decision = gate.decision.as_ref().ok_or_else(malformed)?;
                            reserved = true;
                            (
                                "reserve",
                                json!({"decision_id":decision, "provider_start":{
                                    "route_key":route["route_key"], "proof_digest":proof,
                                }}),
                            )
                        }
                        StartFrame::Started { execution }
                            if (reserved || !gate.new_dispatch)
                                && crate::admission::valid_id(&execution) =>
                        {
                            started = true;
                            settled = true;
                            ("start", json!({"execution":execution}))
                        }
                        StartFrame::Unsubmitted {} if reserved || !gate.new_dispatch => {
                            settled = true;
                            ("unsubmitted", json!({}))
                        }
                        _ => return Err(malformed()),
                    };
                    gate.policy
                        .worker_start(gate.operation, gate.invocation, ordinal, action, body)
                        .await?;
                    pending = (action == "reserve").then_some(PendingStart::Reserved);
                    json!({"accepted":action})
                } else if let Some(value) = response.get("review_tools") {
                    if reviewed
                        || frame_size > 4096
                        || !gate.policy.worker_tool_review()
                        || !started
                        || response.as_object().map(|obj| obj.len()) != Some(1)
                    {
                        return Err(malformed());
                    }
                    reviewed = true;
                    let tools = ToolInventory::checked(value.clone())?;
                    gate.facts["provider_worker"]["tool_inventory"] = json!(tools);
                    let admission = gate.policy.wait_for_worker_placement(
                        gate.operation,
                        gate.invocation,
                        gate.intent,
                        gate.facts.clone(),
                        true,
                        gate.cancellation,
                    );
                    tokio::select! {
                        biased;
                        _ = stream.fill_buf() => return Err(Error::new("effect_uncertain", "Worker tool review connection closed or changed")),
                        result = admission => { result?; },
                    }
                    json!({"allow_tools":tools.digest})
                } else {
                    break;
                };
                let mut reply = serde_json::to_vec(&reply)?;
                reply.push(b'\n');
                // Finish the required checks before allowing inspection to
                // replace the receipt. Persist before releasing the worker.
                if started && (!gate.policy.worker_tool_review() || reviewed) && journal.is_some() {
                    checkpoint(true)?;
                    awaiting_assignment = true;
                }
                stream.get_mut().write_all(&reply).await.map_err(|_| {
                    Error::new(
                        "suite_unavailable",
                        "Worker admission delivery was interrupted",
                    )
                })?;
                let mut outcome = Vec::new();
                (&mut stream)
                    .take(LIMIT as u64 + 1)
                    .read_until(b'\n', &mut outcome)
                    .await
                    .map_err(|_| {
                        Error::new(
                            "suite_unavailable",
                            "Reviewed worker startup response was interrupted",
                        )
                    })?;
                if outcome.len() > LIMIT || outcome.last() != Some(&b'\n') {
                    return Err(Error::new(
                        "suite_unavailable",
                        "Incomplete reviewed worker startup receipt",
                    ));
                }
                frame_size = outcome.len();
                response = serde_json::from_slice(&outcome).map_err(|_| malformed())?;
            }
            if (gate.new_dispatch || reserved)
                && (!started || (gate.policy.worker_tool_review() && !reviewed))
                && response["ok"] == true
                && !matches!(
                    response["data"]["state"].as_str(),
                    Some("failed" | "cancelled")
                )
                && response["data"].get("retry_rejection").is_none()
            {
                return Err(Error::new(
                    "effect_uncertain",
                    "A new worker receipt omitted start or tool review",
                ));
            }
        }
        match response.get("ok").and_then(Json::as_bool) {
            Some(true) => response.get("data").cloned().ok_or_else(malformed),
            Some(false) => {
                let error = response.get("error").ok_or_else(malformed)?;
                let code = error
                    .get("code")
                    .and_then(Json::as_str)
                    .ok_or_else(malformed)?;
                let message = error
                    .get("message")
                    .and_then(Json::as_str)
                    .ok_or_else(malformed)?;
                // A well-formed refusal is authoritative. The owner's response
                // size fallback conveys nothing about whether it launched.
                if awaiting_assignment && code != "response_limit" {
                    checkpoint(false)?;
                    awaiting_assignment = false;
                }
                let mut failure = Error::new(code, message);
                if op == "graph_publish" && code == "workflow_token_meter_gap" {
                    if !unpublished_meter_gap(&frame, &args, &response) {
                        return Err(Error::new(
                            "effect_uncertain",
                            "The owner did not confirm the report was withheld before delivery",
                        ));
                    }
                    if let Some((control, invocation)) = publication {
                        control
                            .clear_publication(invocation, op, &args, None)
                            .map_err(|error| Error::new("effect_uncertain", error.message))?;
                    }
                } else if matches!(op, "ack_result" | "metered_ack_result") {
                    failure.details = acknowledgment_details(
                        code,
                        &error["details"],
                        args["report_binding"].as_str(),
                    );
                } else if publication_operation(op)
                    && code == "effect_uncertain"
                    && error["details"]["reason"] == "carrier_receipt_review"
                {
                    let details = &error["details"];
                    if matches!(
                        details["operation"].as_str(),
                        Some(
                            "carrier.message.delivery_status" | "carrier.message.read_sent_refusal"
                        )
                    ) && ["approval_id", "decision_id"].iter().all(|key| {
                        details[key]
                            .as_str()
                            .is_some_and(crate::failed_effect::valid_task)
                    }) {
                        failure.details = Some(json!({
                            "operation":details["operation"], "approval_id":details["approval_id"],
                            "decision_id":details["decision_id"], "reason":"carrier_receipt_review"
                        }));
                    }
                } else if matches!(op, "graph_publish" | "publish" | "metered_publish") {
                    let mut details: serde_json::Map<_, _> =
                        ["approval_id", "decision_id", "reason"]
                            .into_iter()
                            .filter_map(|key| {
                                let value = error["details"][key].as_str()?;
                                crate::failed_effect::valid_task(value)
                                    .then(|| (key.into(), json!(value)))
                            })
                            .collect();
                    if code == "carrier_publication_denied"
                        && crate::failed_effect::valid_publication_refusal(
                            args["job_id"].as_str().unwrap_or_default(),
                            &error["details"],
                        )
                    {
                        details.insert("refusal_receipt_required".into(), json!(true));
                    }
                    if !details.is_empty() {
                        failure.details = Some(Json::Object(details));
                    }
                }
                Err(failure)
            }
            None => Err(malformed()),
        }
    };
    let result = tokio::time::timeout(Duration::from_secs(timeout_seconds), exchange)
        .await
        .unwrap_or_else(|_| {
            Err(Error::new(
                "suite_unavailable",
                format!("Suite RPC {op} timed out; reconcile the same operation identity"),
            ))
        });
    if let Err(error) = &result
        && !(matches!(op, "ack_result" | "metered_ack_result") && error.details.is_some())
        && matches!(
            error.code.as_str(),
            "suite_unavailable" | "suite_protocol" | "suite_response_limit"
        )
    {
        // Frame diagnostics omit response bodies, prompts and credentials.
        eprintln!("Runner workflow transport: {error}");
    }
    if let Some(start) = pending {
        start.check(&args, &result)?;
    }
    if awaiting_assignment
        && let Err(error) = &result
        && matches!(
            error.code.as_str(),
            "suite_unavailable" | "suite_protocol" | "suite_response_limit" | "response_limit"
        )
    {
        return Ok(json!({"state":"offline"}));
    }
    result
}

fn failure(error: Error) -> Failure {
    Failure::new(&error.code, error.message)
}
fn dispatch_checkpoint_failure(error: Error) -> Failure {
    if matches!(error.code.as_str(), "cancelled" | "run_deadline_exceeded") {
        failure(error)
    } else {
        Failure::new("effect_uncertain", error.message)
    }
}

fn transient(error: &Error) -> bool {
    matches!(
        error.code.as_str(),
        "suite_unavailable" | "carrier_unavailable" | "io"
    )
}

pub(crate) fn publication_review(error: &Error) -> Option<(&str, &str)> {
    let details = error.details.as_ref()?;
    (error.code == "carrier_unavailable" && details["reason"] == "carrier_approval_required")
        .then(|| {
            Some((
                details["approval_id"].as_str()?,
                details["decision_id"].as_str()?,
            ))
        })
        .flatten()
}

pub(crate) struct PublicationAdmission<'a> {
    effects: &'a Effects,
    control: &'a PlanControl,
    intent: &'a Json,
}

pub(crate) async fn publish(
    socket: &Path,
    args: Json,
    invocation: &str,
    observer: &Observer,
    cancellation: &tokio_util::sync::CancellationToken,
    admission: Option<PublicationAdmission<'_>>,
    control: Option<&PlanControl>,
) -> std::result::Result<Json, Failure> {
    let mut retained_approval = None;
    // A terminal failure notice can reconcile a lost response by repeating the exact send once.
    let mut retries_left = (args["failed"] == true).then_some(1);
    loop {
        if let Some(admission) = &admission {
            admission
                .effects
                .authorize_dispatch(
                    admission.control,
                    invocation,
                    admission.intent,
                    GraphDispatch::Publication,
                    cancellation,
                )
                .await?;
        }
        let reply = tokio::select! {
            biased;
            _ = cancellation.cancelled() => return Err(Failure::new("cancelled", "Workflow publication interrupted")),
            response = publication_rpc(socket, "graph_publish", args.clone(),control.map(|c|(c,invocation))) => response,
        };
        match reply {
            Ok(receipt) => return Ok(receipt),
            Err(error) => {
                if let Some((approval, decision)) = publication_review(&error) {
                    if let Some(admission) = &admission {
                        admission
                            .control
                            .publication_waiting_for_review(invocation)
                            .map_err(dispatch_checkpoint_failure)?;
                    }
                    if retained_approval.as_deref() != Some(approval) {
                        observer(json!({
                            "event": "carrier_publication_review",
                            "operation": "carrier.message.send",
                            "invocation_id": invocation,
                            "approval_id": approval,
                            "decision_id": decision,
                        }));
                        retained_approval = Some(approval.to_owned());
                    }
                } else {
                    if !transient(&error) || retries_left == Some(0) {
                        return Err(crate::admission::effect_failure(error));
                    }
                    if let Some(remaining) = &mut retries_left {
                        *remaining -= 1;
                    }
                }
            }
        }
        tokio::select! {
            _ = cancellation.cancelled() => return Err(Failure::new("cancelled", "Workflow publication interrupted")),
            _ = tokio::time::sleep(Duration::from_secs(1)) => (),
        }
    }
}
pub async fn validate(graph: &Graph, socket: &Path) -> Result<()> {
    if graph.has_chats() || graph.has_delivery() {
        rpc(
            socket,
            "graph_validate",
            json!({"context":graph.context,"chats":graph.has_chats(),"delivery":graph.has_delivery()}),
        )
        .await?;
    }
    Ok(())
}

// Distinct operation so an older host cannot silently ignore the pinned ID.
pub(crate) async fn cancel_chat(
    socket: &Path,
    job: &str,
    step: &str,
    progress: &Json,
) -> Result<Option<Json>> {
    if matches!(
        progress["state"].as_str(),
        Some("completed" | "failed" | "cancelled")
    ) && verify_chat_task(progress).is_ok()
    {
        return Ok(None);
    }
    // Persist only the confirmed assignment. Never replace a completed
    // report, or retain arbitrary fields from a cancellation response.
    let mut stopped = chat_handoff(progress);
    stopped["state"] = json!("cancelled");
    let mut args = json!({"job_id":job, "step_id":step});
    let op = if !progress["task_id"].is_null() {
        "cancel_task"
    } else if !progress["chat_id"].is_null() || !progress["turn_id"].is_null() {
        "cancel_chat"
    } else {
        "cancel"
    };
    for key in ["task_id", "chat_id", "turn_id"] {
        if !progress[key].is_null() {
            if !progress[key]
                .as_str()
                .is_some_and(crate::failed_effect::valid_task)
            {
                return Err(Error::new(
                    "effect_uncertain",
                    "Invalid retained chat identity",
                ));
            }
            args[key] = progress[key].clone();
            if key == "task_id" {
                break;
            }
        }
    }
    // A job and step may be the only durable identity after a lost start reply.
    // A stop for a different handoff must never release this job's reservation.
    let receipt = rpc(socket, op, args).await?;
    if receipt["cancelled"] != true
        || receipt["job_id"] != job
        || receipt["step_id"] != step
        || verify_chat_identity(progress, &receipt).is_err()
    {
        return Err(Error::new(
            "effect_uncertain",
            "The effect owner did not confirm the original job, step and assignment cancellation",
        ));
    }
    Ok(Some(stopped))
}

// Task IDs identify the entire delegation, which can include multiple turns.
// Before the host identifies a task, keep any legacy chat and turn IDs it
// supplied. Even a job/step-only reply means we must inspect on recovery.
pub(crate) fn chat_handoff(progress: &Json) -> Json {
    let mut handoff = json!({"state":"running"});
    for key in ["task_id", "chat_id", "turn_id"] {
        if progress[key]
            .as_str()
            .is_some_and(crate::failed_effect::valid_task)
        {
            handoff[key] = progress[key].clone();
            if key == "task_id" {
                break;
            }
        }
    }
    handoff
}

pub(crate) fn verify_chat_identity(
    previous: &Json,
    progress: &Json,
) -> std::result::Result<(), Failure> {
    let matches = if !previous["task_id"].is_null() {
        previous["task_id"] == progress["task_id"]
    } else {
        ["chat_id", "turn_id"]
            .iter()
            .all(|key| previous[*key].is_null() || previous[*key] == progress[*key])
    };
    if !matches {
        return Err(Failure::new(
            "effect_uncertain",
            "The effect owner did not confirm the original chat assignment",
        ));
    }
    Ok(())
}

pub(crate) fn verify_chat_task(progress: &Json) -> std::result::Result<(), Failure> {
    // Never install an owner-supplied scheduler state (pending or starting).
    // A bad observation must leave the original handoff available to inspect.
    if !matches!(
        progress["state"].as_str(),
        Some(
            "running" | "waiting" | "offline" | "uncertain" | "completed" | "failed" | "cancelled"
        )
    ) {
        return Err(Failure::new(
            "effect_uncertain",
            "The effect owner did not confirm the chat state",
        ));
    }
    let task = progress["task_id"].as_str();
    let result = &progress["result"];
    if (!progress["task_id"].is_null() && !task.is_some_and(crate::failed_effect::valid_task))
        || (task.is_none()
            && ["chat_id", "turn_id"].iter().any(|key| {
                !progress[*key].is_null()
                    && !progress[*key]
                        .as_str()
                        .is_some_and(crate::failed_effect::valid_task)
            }))
        || (result["schema"] == TASK_REPORT_SCHEMA
            && task.is_some()
            && result["task_id"].as_str() != task)
    {
        return Err(Failure::new(
            "effect_uncertain",
            "The effect owner did not confirm the original chat task",
        ));
    }
    if result["schema"] != TASK_REPORT_SCHEMA {
        // A damaged or newer task report must never use the legacy boolean
        // acknowledgment path, even when its schema field was dropped.
        if result["schema"]
            .as_str()
            .is_some_and(|schema| schema.starts_with("orchestration-mcp/task-result-"))
            || (result.get("task_id").is_some()
                && result.get("attempt_id").is_some()
                && (result.get("outcome").is_some() || result.get("report").is_some()))
        {
            return Err(Failure::new(
                "effect_uncertain",
                "The task report has no recognized schema",
            ));
        }
        if progress["state"] == "completed" && result.is_null() {
            return Err(Failure::new(
                "effect_uncertain",
                "The completed chat task has no report",
            ));
        }
        return Ok(());
    }
    if !result["task_id"]
        .as_str()
        .is_some_and(crate::failed_effect::valid_task)
        || !result["attempt_id"]
            .as_str()
            .is_some_and(crate::failed_effect::valid_task)
        || !matches!(progress["state"].as_str(), Some("completed" | "failed"))
        || result["outcome"] != progress["state"]
        || result["report"]
            .as_str()
            .is_none_or(|text| text.trim().is_empty())
    {
        return Err(Failure::new(
            "effect_uncertain",
            "The task report has no matching terminal attempt",
        ));
    }
    Ok(())
}

// Older Runners could persist an invalid observation before checking its
// report. Retain the task identity and ask the owner about it on resume.
pub(crate) fn recover_chat_observation(progress: &Json) -> Option<Json> {
    if ["task_id", "chat_id", "turn_id"]
        .iter()
        .all(|key| progress[*key].is_null())
    {
        return None;
    }
    verify_chat_task(progress)
        .is_err()
        .then(|| chat_handoff(progress))
}

// A boolean by itself cannot distinguish a retained report from a later
// attempt of the same task. Bind the complete report without resending it.
pub(crate) fn report_binding(
    job: &str,
    step: &str,
    progress: &Json,
) -> std::result::Result<Option<String>, Failure> {
    verify_chat_task(progress)?;
    let report = &progress["result"];
    if report["schema"] != TASK_REPORT_SCHEMA {
        return Ok(None);
    }
    crate::model::digest(&json!([1, job, step, report]))
        .map(Some)
        .map_err(|_| Failure::new("effect_uncertain", "Cannot bind the retained task report"))
}

// A failed turn is diagnostic evidence only. Keep the task failure and
// acknowledgment contract intact, and never forward provider response text.
pub(crate) fn turn_failure_details(progress: &Json) -> Option<Json> {
    if progress["state"] != "failed"
        || !progress["result"].is_null()
        || !["task_id", "chat_id", "turn_id"].iter().all(|key| {
            progress[*key]
                .as_str()
                .is_some_and(crate::failed_effect::valid_task)
        })
    {
        return None;
    }
    let failure = &progress["turn_failure"];
    let code = failure["code"].as_str()?;
    if !matches!(
        code,
        "quota_evidence_changed"
            | "quota_exhausted"
            | "provider_rate_limited"
            | "provider_quota_exhausted"
    ) {
        return None;
    }
    let mut details = json!({"turn_failure":{"code":code}});
    if code.starts_with("provider_")
        && let Some(delay) = failure["retry_after_ms"].as_u64().filter(|n| *n < 1 << 53)
    {
        details["turn_failure"]["retry_after_ms"] = json!(delay);
    }
    Some(details)
}

pub(crate) fn report_ack_request(job: &str, step: &str, binding: Option<&str>) -> Json {
    let mut request = json!({"job_id":job,"step_id":step});
    if let Some(binding) = binding {
        request["report_binding"] = json!(binding);
    }
    request
}

// Only a refusal of an unbound request can invalidate a legacy observation.
// Keep every bound report pinned across refusals, including changed attempts.
pub(crate) fn missing_report_handoff(progress: &Json, details: Option<&Json>) -> Option<Json> {
    (details?["reason"] == "report_binding_required"
        && progress["result"]["schema"] != TASK_REPORT_SCHEMA
        && progress["task_id"]
            .as_str()
            .is_some_and(crate::failed_effect::valid_task))
    .then(|| {
        let mut handoff = chat_handoff(progress);
        handoff["required_report_outcome"] = progress["state"].clone();
        handoff
    })
}

// Reconcile even if a native failure has already stopped normal polling.
// A replacement task, another legacy result or a different outcome cannot
// settle a report that the host has said requires a binding.
pub(crate) async fn restore_required_report(
    socket: &Path,
    job: &str,
    step: &str,
    handoff: &Json,
) -> std::result::Result<Json, Failure> {
    let mut progress = rpc(socket, "inspect", json!({"job_id":job,"step_id":step}))
        .await
        .map_err(|error| Failure::new("effect_uncertain", error.message))?;
    verify_chat_identity(handoff, &progress)?;
    verify_chat_task(&progress)?;
    if progress["result"]["schema"] != TASK_REPORT_SCHEMA
        || progress["state"] != handoff["required_report_outcome"]
    {
        return Err(Failure::new(
            "effect_uncertain",
            "The owner did not restore the required report",
        ));
    }
    if let Some(object) = progress.as_object_mut() {
        object.remove("acknowledged");
        object.remove("required_report_outcome");
    }
    Ok(progress)
}

pub(crate) fn verify_report_ack(
    binding: Option<&str>,
    acknowledgment: &Json,
) -> std::result::Result<(), Failure> {
    if acknowledgment["acknowledged"] != true || acknowledgment["report_binding"] != json!(binding)
    {
        return Err(Failure::new(
            "effect_uncertain",
            "Suite did not confirm the retained task report",
        ));
    }
    Ok(())
}

pub(crate) fn retain_report(checkpoint: &mut Json, id: &str, report: &Json) {
    if report.is_null() {
        if let Some(reports) = checkpoint["graph_reports"].as_object_mut() {
            reports.remove(id);
        }
        return;
    }
    checkpoint["graph_reports"][id] = report.clone();
}

pub(crate) fn record_publication(checkpoint: &mut Json, id: &str, result: &Json) {
    checkpoint["published"][id] = result.clone();
    if let Some(reports) = checkpoint
        .get_mut("graph_reports")
        .and_then(Json::as_object_mut)
    {
        reports.remove(id);
    }
}

pub(crate) type ReportWriter = Arc<dyn Fn(&str, &Json) -> Result<()> + Send + Sync>;
pub(crate) type ReportReader =
    Arc<dyn Fn(&BTreeSet<&str>) -> Result<Named<ReportAttempt>> + Send + Sync>;

#[derive(Clone, Deserialize, Serialize)]
pub(crate) struct ReportAttempt {
    task_id: String,
    attempt_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    owner: Option<ReportOwner>,
}

#[derive(Clone, Deserialize, Serialize)]
struct ReportOwner {
    job: String,
    stage: String,
}

#[derive(Clone, Deserialize, Serialize)]
struct ReportLocation {
    input: String,
    path: Vec<PathSegment>,
    stage: String,
}

#[derive(Clone, Default, Deserialize, Serialize)]
pub(crate) struct ReportProof {
    pub attempts: Named<ReportAttempt>,
    reports: Vec<ReportLocation>,
}

pub(crate) type InputProvenance = Named<ReportProof>;
pub(crate) const TASK_REPORT_SCHEMA: &str = "orchestration-mcp/task-result-1";
const INPUT_PROVENANCE: &str = "input_report_provenance";

pub(crate) fn input_provenance(checkpoint: &Json) -> Result<InputProvenance> {
    checkpoint
        .get(INPUT_PROVENANCE)
        .map(|value| serde_json::from_value(value.clone()).map_err(Error::from))
        .transpose()
        .map(Option::unwrap_or_default)
}

pub(crate) fn provenance_checkpoint(inputs: &InputProvenance) -> Json {
    json!({INPUT_PROVENANCE: inputs})
}

impl ReportProof {
    pub(crate) fn bind_report(
        &mut self,
        stage: &str,
        report: &Json,
        port: &str,
        path: Option<&[PathSegment]>,
    ) -> Result<()> {
        let identity = |field| {
            report[field]
                .as_str()
                .filter(|value| !value.is_empty())
                .map(str::to_owned)
                .ok_or_else(|| {
                    Error::new(
                        "effect_uncertain",
                        "The producing stage's report has no retained attempt identity",
                    )
                })
        };
        self.attempts.insert(
            stage.to_owned(),
            ReportAttempt {
                task_id: identity("task_id")?,
                attempt_id: identity("attempt_id")?,
                owner: None,
            },
        );
        if let Some(path) = path {
            self.reports.push(ReportLocation {
                input: port.to_owned(),
                path: path.to_vec(),
                stage: stage.to_owned(),
            });
        }
        Ok(())
    }

    pub(crate) fn merge(&mut self, other: Self) {
        self.attempts.extend(other.attempts);
        self.reports.extend(other.reports);
    }

    pub(crate) fn control_only(mut self) -> Self {
        self.reports.clear();
        self
    }

    pub(crate) fn select(&self, port: &str, path: &[PathSegment]) -> Self {
        Self {
            attempts: self.attempts.clone(),
            reports: self
                .reports
                .iter()
                .filter_map(|location| {
                    Some(ReportLocation {
                        input: port.to_owned(),
                        path: location.path.strip_prefix(path)?.to_vec(),
                        stage: location.stage.clone(),
                    })
                })
                .collect(),
        }
    }

    pub(crate) fn nest(mut self, port: &str, prefix: &[PathSegment]) -> Self {
        for location in &mut self.reports {
            location.input = port.to_owned();
            location.path = prefix
                .iter()
                .cloned()
                .chain(std::mem::take(&mut location.path))
                .collect();
        }
        self
    }

    // Keep original report checks within the Suite transport frame even when
    // several copies or large unrelated values are present in the handoff.
    pub(crate) fn handoff_batches(&self, inputs: &Json) -> Result<Vec<(Json, ReportProof)>> {
        let mismatch = || {
            Error::new(
                "conflict",
                "Workflow handoff report locations do not match the verified sources",
            )
        };
        let mut locations: BTreeMap<_, _> = self
            .reports
            .iter()
            .map(|binding| {
                (
                    (binding.input.as_str(), output_pointer(&binding.path)),
                    binding.stage.as_str(),
                )
            })
            .collect();
        if locations.len() != self.reports.len() {
            return Err(mismatch());
        }
        let mut reports = BTreeMap::new();
        for (name, value) in inputs.as_object().ok_or_else(mismatch)? {
            let mut pending = vec![(value, String::new())];
            while let Some((value, path)) = pending.pop() {
                if value["schema"] == TASK_REPORT_SCHEMA {
                    let stage = locations
                        .remove(&(name.as_str(), path))
                        .ok_or_else(mismatch)?;
                    if !self.attempts.contains_key(stage)
                        || reports
                            .insert(stage, value)
                            .is_some_and(|other| other != value)
                    {
                        return Err(mismatch());
                    }
                } else if let Some(fields) = value.as_object() {
                    pending.extend(fields.iter().map(|(field, value)| {
                        (
                            value,
                            format!("{path}/{}", field.replace('~', "~0").replace('/', "~1")),
                        )
                    }));
                } else if let Some(items) = value.as_array() {
                    pending.extend(
                        items
                            .iter()
                            .enumerate()
                            .map(|(index, value)| (value, format!("{path}/{index}"))),
                    );
                }
            }
        }
        if !locations.is_empty() {
            return Err(mismatch());
        }
        Ok(self
            .attempts
            .iter()
            .collect::<Vec<_>>()
            .chunks(16)
            .map(|batch| {
                let mut proof = ReportProof::default();
                let mut values = Vec::new();
                for (stage, attempt) in batch {
                    proof.attempts.insert((*stage).clone(), (*attempt).clone());
                    if let Some(value) = reports.get(stage.as_str()) {
                        proof.reports.push(ReportLocation {
                            input: "reports".to_owned(),
                            path: vec![PathSegment::Index(values.len() as u64)],
                            stage: (*stage).clone(),
                        });
                        values.push(*value);
                    }
                }
                (json!({"reports": values}), proof)
            })
            .collect())
    }

    pub(crate) fn qualify(&mut self, job: &str) {
        let mut keys = Named::new();
        self.attempts = std::mem::take(&mut self.attempts)
            .into_iter()
            .map(|(stage, mut attempt)| {
                if attempt.owner.is_none() {
                    let key = format!("{job}/{stage}");
                    keys.insert(stage.clone(), key.clone());
                    attempt.owner = Some(ReportOwner {
                        job: job.to_owned(),
                        stage,
                    });
                    (key, attempt)
                } else {
                    (stage, attempt)
                }
            })
            .collect();
        for report in &mut self.reports {
            if let Some(key) = keys.get(&report.stage) {
                report.stage.clone_from(key);
            }
        }
    }
}

pub(crate) fn result_path(result: &Json, pointer: &str) -> Result<Vec<PathSegment>> {
    let mut value = result;
    let mut path = Vec::new();
    if pointer.is_empty() {
        return Ok(path);
    }
    for segment in pointer
        .strip_prefix('/')
        .ok_or_else(|| {
            Error::new(
                "input_mapping",
                "Expected a JSON pointer to a workflow output",
            )
        })?
        .split('/')
    {
        let segment = segment.replace("~1", "/").replace("~0", "~");
        if value.is_array() {
            let index = segment
                .parse::<usize>()
                .map_err(|_| Error::new("input_mapping", "Invalid workflow output index"))?;
            value = &value[index];
            path.push(PathSegment::Index(index as u64));
        } else {
            value = &value[&segment];
            path.push(PathSegment::Key(segment));
        }
    }
    Ok(path)
}

pub(crate) fn output_pointer(path: &[PathSegment]) -> String {
    let mut pointer = String::new();
    for part in path {
        pointer.push('/');
        match part {
            PathSegment::Key(key) => pointer.push_str(&key.replace('~', "~0").replace('/', "~1")),
            PathSegment::Index(index) => pointer.push_str(&index.to_string()),
        }
    }
    pointer
}

pub(crate) fn report_attempts(
    checkpoint: &Json,
    stages: &BTreeSet<&str>,
) -> Result<Named<ReportAttempt>> {
    stages
        .iter()
        .map(|&stage| {
            let report = checkpoint["published"][stage]
                .get("result")
                .or_else(|| checkpoint["graph_reports"][stage].get("result"))
                .ok_or_else(|| {
                    Error::new(
                        "effect_uncertain",
                        "The producing stage's report is missing from the checkpoint",
                    )
                })?;
            let identity = |field| {
                report[field]
                    .as_str()
                    .filter(|value| !value.is_empty())
                    .map(str::to_owned)
                    .ok_or_else(|| {
                        Error::new(
                            "effect_uncertain",
                            "The producing stage's report has no retained attempt identity",
                        )
                    })
            };
            Ok((
                stage.to_owned(),
                ReportAttempt {
                    task_id: identity("task_id")?,
                    attempt_id: identity("attempt_id")?,
                    owner: None,
                },
            ))
        })
        .collect()
}

pub(crate) struct GraphReports {
    pub restored: Json,
    pub persist: ReportWriter,
    pub read_attempts: ReportReader,
    pub imported: InputProvenance,
}

enum GraphDispatch<'a> {
    Chat,
    Retry(&'a RetryAttempt, &'a RetryPolicy),
    Publication,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct WorkerResources {
    schema_version: u8,
    snapshot_digest: String,
    instructions: bool,
    skills: u32,
    mcp_servers: u32,
}

// Native and capture workers have different payers. Keep their projections
// in distinct proof variants so a native reading cannot authorize a listener.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct OpenRouterQuota {
    cap_state: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    remaining_microusd: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    free_daily_remaining: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    account_remaining_microusd: Option<u64>,
}

impl OpenRouterQuota {
    fn valid(&self) -> bool {
        const MAX: u64 = (1 << 53) - 1;
        self.free_daily_remaining.is_none_or(|n| n <= MAX)
            && self.account_remaining_microusd.is_none_or(|n| n <= MAX)
            && match self.cap_state.as_str() {
                "available" => self.remaining_microusd.is_some_and(|n| n <= MAX),
                "unknown" | "disabled" | "exhausted" | "unlimited" => {
                    self.remaining_microusd.is_none()
                }
                _ => false,
            }
    }
}

#[derive(Deserialize, Serialize)]
#[serde(untagged, deny_unknown_fields)]
enum WorkerRoute {
    Native {
        route_key: String,
        quota_fingerprint: String,
        max_age_seconds: u16,
        codex_server_mode: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        openrouter_quota: Option<OpenRouterQuota>,
    },
    Capture {
        route_key: String,
        launch_digest: String,
        max_age_seconds: u16,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        capture_quota: Option<OpenRouterQuota>,
    },
}

fn hex_digest(text: &str) -> bool {
    text.len() == 64
        && text
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

impl WorkerRoute {
    fn matches(&self, provider: &str, age: u16) -> bool {
        match self {
            Self::Native {
                route_key,
                quota_fingerprint,
                max_age_seconds,
                codex_server_mode,
                openrouter_quota,
            } => {
                let prefix = match (provider, codex_server_mode.as_str()) {
                    ("codex", "separate" | "shared") => "native-codex:",
                    ("opencode", "separate") => "native-openrouter:",
                    _ => return false,
                };
                *max_age_seconds == age
                    && openrouter_quota
                        .as_ref()
                        .is_none_or(|quota| provider == "opencode" && quota.valid())
                    && hex_digest(quota_fingerprint)
                    && route_key.strip_prefix(prefix).is_some_and(hex_digest)
            }
            Self::Capture {
                route_key,
                launch_digest,
                max_age_seconds,
                capture_quota,
            } => {
                provider == "opencode"
                    && capture_quota.as_ref().is_none_or(OpenRouterQuota::valid)
                    && *max_age_seconds == age
                    && hex_digest(launch_digest)
                    && route_key
                        .strip_prefix("capture-openrouter:")
                        .is_some_and(hex_digest)
            }
        }
    }
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
#[expect(
    clippy::large_enum_variant,
    reason = "Keep the owned job or placement inline on the dispatch path"
)]
enum GraphWorkerPlacement {
    Retained,
    Selected {
        provider: String,
        environment: String,
        profile: String,
        selection: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        resources: Option<WorkerResources>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        start_route: Option<WorkerRoute>,
    },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GraphWorkerDispatch {
    placement: GraphWorkerPlacement,
    new_dispatch: bool,
}

impl GraphWorkerDispatch {
    fn checked(value: Json, age: Option<u16>) -> Result<Self> {
        let dispatch: Self = serde_json::from_value(value)?;
        if let GraphWorkerPlacement::Selected {
            resources,
            provider,
            start_route,
            ..
        } = &dispatch.placement
        {
            let valid = resources.as_ref().is_some_and(|snapshot| {
                snapshot.schema_version == 1
                    && snapshot
                        .snapshot_digest
                        .strip_prefix("sha256:")
                        .is_some_and(hex_digest)
            });
            if !valid {
                return Err(Error::new(
                    "validation",
                    "Invalid graph worker resource evidence",
                ));
            }
            match (age, start_route) {
                (None, None) => (),
                (Some(age), Some(route)) if route.matches(provider, age) => (),
                _ => {
                    return Err(Error::new(
                        "validation",
                        "Invalid graph worker startup route",
                    ));
                }
            }
        } else if dispatch.new_dispatch {
            return Err(Error::new(
                "validation",
                "A fresh dispatch requires a selected worker",
            ));
        }
        Ok(dispatch)
    }
}

pub(crate) async fn start_worker_rpc(
    socket: &Path,
    policy: Option<&crate::admission::JobPolicy>,
    op: &str,
    request: Json,
    cancellation: &tokio_util::sync::CancellationToken,
    journal: Option<StartJournal<'_>>,
) -> Result<Json> {
    let native = matches!(op, "start" | "metered_start");
    if native && policy.is_none_or(|p| p.worker_route_max_age().is_none()) {
        return exchange_rpc(socket, op, request, None, journal, None).await;
    }
    let operation = if native {
        "runner.chat.worker.place"
    } else {
        "runner.graph.worker.place"
    };
    let Some(workspace) = request.get("provider_workspace").cloned() else {
        if native {
            return Err(Error::new(
                "configuration",
                "A guarded chat worker requires workspace placement",
            ));
        }
        return exchange_rpc(socket, op, request, None, journal, None).await;
    };
    let policy =
        policy.ok_or_else(|| Error::new("configuration", "Runner worker placement is required"))?;
    let invocation = request["step"]["id"]
        .as_str()
        .ok_or_else(|| Error::new("request", "Worker placement requires a step identity"))?
        .to_owned();
    let intent = crate::model::digest(&request)?;
    loop {
        if cancellation.is_cancelled() {
            return Err(Error::new("cancelled", "Worker dispatch cancelled"));
        }
        let binding = async {
            if let Some(age) = policy.worker_route_max_age() {
                // A protected route cannot use an older owner that omits account evidence.
                let response = rpc(
                    socket,
                    if native {
                        "chat_stage_worker_dispatch"
                    } else {
                        "graph_stage_worker_dispatch_v3"
                    },
                    json!({"request":request,"max_age_seconds":age}),
                )
                .await?;
                return GraphWorkerDispatch::checked(response, Some(age));
            }
            let result = match rpc(socket, "graph_stage_worker_dispatch_v2", request.clone()).await
            {
                Err(error) if error.code == "unsupported" => {
                    // Preserve older owners without inventing resource evidence for them.
                    rpc(socket, "graph_stage_worker_dispatch", request.clone()).await
                }
                Ok(value) => return GraphWorkerDispatch::checked(value, None),
                Err(error) => return Err(error),
            };
            match result {
                Err(error) if error.code == "unsupported" => {
                    // Older owners cannot distinguish a fresh selection from a retained preparation.
                    let placement = rpc(socket, "graph_stage_worker", request.clone()).await?;
                    Ok(GraphWorkerDispatch {
                        placement: serde_json::from_value(placement)?,
                        new_dispatch: false,
                    })
                }
                result => Ok::<_, Error>(serde_json::from_value(result?)?),
            }
        };
        let GraphWorkerDispatch {
            placement,
            new_dispatch,
        } = match binding.await {
            Err(error) if transient(&error) => {
                tokio::time::sleep(Duration::from_secs(1)).await;
                continue;
            }
            result => result?,
        };
        let worker = serde_json::to_value(&placement)?;
        let mut facts = json!({"provider_workspace":workspace,"provider_worker":worker,
                           "attempt_ordinal":request["retry_attempt"]["ordinal"].as_u64().unwrap_or(1)});
        if policy.worker_route_max_age().is_some() {
            facts["worker_start_protocol"] = json!(1);
        }
        if policy.worker_tool_review() {
            facts["provider_worker"]["tool_review_required"] = json!(true);
        }
        let decision = if matches!(placement, GraphWorkerPlacement::Selected { .. }) {
            Some(
                policy
                    .wait_for_worker_placement(
                        operation,
                        &invocation,
                        &intent,
                        facts.clone(),
                        new_dispatch,
                        cancellation,
                    )
                    .await?,
            )
        } else {
            None
        };
        let mut dispatch = request.clone();
        dispatch["provider_worker"] = worker;
        let result = if policy.worker_route_max_age().is_some() {
            exchange_rpc(
                    socket,
                    if native { "chat_start_guarded" } else { "graph_start_guarded" },
                    json!({"operation":op,"request":dispatch,"review_tools":policy.worker_tool_review()}),
                    Some(WorkerReview {
                        operation,
                        decision,
                        policy,
                        invocation: &invocation,
                        intent: &intent,
                        facts,
                        new_dispatch,
                        cancellation,
                    }),
                    journal,
                    None,
                )
                .await
        } else {
            exchange_rpc(socket, op, dispatch, None, journal, None).await
        };
        match result {
            Err(error) if error.code == "provider_start_waiting" => {
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
            Err(error) if error.code == "provider_worker_changed" => {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            result => return result,
        }
    }
}

pub struct Effects {
    pub agent_context: Json,
    pub job_id: String,
    pub context: Context,
    pub observer: Observer,
    pub socket: PathBuf,
    pub control: Option<Arc<crate::plans::PlanControl>>,
    pub(crate) legacy_chat_control: Option<Arc<PlanControl>>,
    pub(crate) workflow: Option<Workflow>,
    pub(crate) reports: Option<GraphReports>,
    pub(crate) policy: Option<Arc<crate::admission::JobPolicy>>,
    pub(crate) placement_policy: Option<Arc<crate::admission::JobPolicy>>,
    pub(crate) workspace_placement: crate::engine::WorkspacePlacement,
}
impl Effects {
    fn with_plan<T: Default>(&self, read: impl FnOnce(&Workflow) -> T) -> Result<T> {
        if let Some(control) = &self.control {
            let snapshot = control.snapshot()?;
            let workflow =
                serde_json::from_value::<Workflow>(snapshot.workflow["workflow"].clone())?;
            Ok(read(&workflow))
        } else {
            Ok(self.workflow.as_ref().map(read).unwrap_or_default())
        }
    }

    fn report_provenance(
        &self,
        plan: &Workflow,
        invocation: &str,
        values: &[(&str, &Json)],
    ) -> Result<Json> {
        let Some(reports) = &self.reports else {
            return Ok(Json::Null);
        };
        if self.context.suite_route.is_none() {
            return Ok(Json::Null);
        }
        let operations: Named<&Step> = plan
            .body
            .steps()
            .iter()
            .map(|step| (step.id().to_owned(), step))
            .collect();
        let mut trace = ReportTrace::new(&operations, &reports.imported);
        for &(field, value) in values {
            let Some(expr) = operations
                .get(invocation)
                .and_then(|step| step.inputs()?.get(field))
            else {
                continue;
            };
            trace.bind(expr, value, field, &[], &[])?;
        }
        let attempts = (reports.read_attempts)(&trace.stages)?;
        Ok(json!(trace.proof(attempts)))
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Keep the existing operation signature explicit"
    )]
    async fn authorize(
        &self,
        effect: &'static str,
        id: &str,
        args: &Json,
        retry: Option<(&RetryAttempt, &RetryPolicy)>,
        dispatch_generation: Option<i64>,
        cancellation: &tokio_util::sync::CancellationToken,
        bound_by_deadline: bool,
    ) -> std::result::Result<(), Failure> {
        if let Some(policy) = &self.policy {
            let ordinal = retry.map_or(1, |(attempt, _)| attempt.ordinal);
            let invocation = format!("{id}:{ordinal}");
            let mut facts = crate::admission::dispatch_facts(
                effect_facts(args, id, ordinal),
                dispatch_generation,
            );
            if effect == "runner.graph.chat.start" {
                facts["retry_policy"] = match retry {
                    Some((attempt, policy)) => json!({
                        "max_attempts": policy.max_attempts,
                        "delay_ms": policy.delay_ms,
                        "owner_receipts": attempt.owner_receipts,
                    }),
                    None => json!({"max_attempts": 1, "delay_ms": 0, "owner_receipts": false}),
                };
            }
            policy
                .wait_for_effect(
                    effect,
                    &invocation,
                    args,
                    facts,
                    cancellation,
                    bound_by_deadline,
                )
                .await?;
        }
        Ok(())
    }

    async fn admit_legacy_chat(
        &self,
        id: &str,
        cancellation: &tokio_util::sync::CancellationToken,
    ) -> std::result::Result<Option<Json>, Failure> {
        let Some(control) = &self.legacy_chat_control else {
            return Ok(None);
        };
        if control
            .legacy_graph_chat_claimed(id)
            .map_err(dispatch_checkpoint_failure)?
        {
            return Ok(None);
        }
        let previous_attempt = control
            .has_previous_attempt()
            .map_err(dispatch_checkpoint_failure)?;
        let cancelled = || Failure::new("cancelled", "Execution cancelled");
        loop {
            let admit = async {
                match control.authorize_legacy_chat().await? {
                    Some(generation) => control.claim_legacy_graph_chat(id, generation),
                    None => Ok(false),
                }
            };
            let budget = match tokio::select! {
                biased;
                _ = cancellation.cancelled() => return Err(cancelled()),
                result = admit => result,
            } {
                Ok(true) => return Ok(None),
                Ok(false) => None,
                Err(error) if crate::admission::retryable(&error) => None,
                Err(error)
                    if matches!(
                        error.code.as_str(),
                        crate::job_budget::BUDGET_DISPATCH_BLOCKED
                            | crate::job_budget::DEADLINE_EXCEEDED
                    ) =>
                {
                    Some(error)
                }
                Err(error) => return Err(crate::admission::effect_failure(error)),
            };
            if previous_attempt
                && let Some(receipt) = self.inspect_legacy_chat(id, cancellation).await?
            {
                return Ok(Some(receipt));
            }
            if let Some(budget) = budget {
                return Err(crate::admission::effect_failure(budget));
            }
            tokio::select! {
                _ = cancellation.cancelled() => return Err(cancelled()),
                _ = tokio::time::sleep(Duration::from_secs(1)) => (),
            }
        }
    }

    async fn inspect_legacy_chat(
        &self,
        id: &str,
        cancellation: &tokio_util::sync::CancellationToken,
    ) -> std::result::Result<Option<Json>, Failure> {
        let cancelled = || Failure::new("cancelled", "Execution cancelled");
        // A run started by an older Runner can have an owner receipt without a local claim.
        loop {
            let receipt = rpc(
                &self.socket,
                "inspect",
                json!({"job_id":self.job_id,"step_id":id}),
            );
            match tokio::select! {
                biased;
                _ = cancellation.cancelled() => return Err(cancelled()),
                result = receipt => result,
            } {
                Ok(progress) if progress["state"].is_string() => return Ok(Some(progress)),
                Err(error) if error.code == "not_found" => return Ok(None),
                Err(error) if transient(&error) => (),
                _ => {
                    return Err(Failure::new(
                        "effect_uncertain",
                        "Cannot confirm the retained graph chat handoff",
                    ));
                }
            }
            tokio::select! {
                _ = cancellation.cancelled() => return Err(cancelled()),
                _ = tokio::time::sleep(Duration::from_secs(1)) => (),
            }
        }
    }

    async fn authorize_legacy_chat(
        &self,
        id: &str,
        args: &Json,
        cancellation: &tokio_util::sync::CancellationToken,
    ) -> std::result::Result<Option<Json>, Failure> {
        let mut fresh = false;
        let mut retained = None;
        if let Some(control) = &self.legacy_chat_control
            && control
                .retained_deadline()
                .map_err(dispatch_checkpoint_failure)?
                .is_some()
            && !control
                .legacy_graph_chat_claimed(id)
                .map_err(dispatch_checkpoint_failure)?
        {
            if control
                .has_previous_attempt()
                .map_err(dispatch_checkpoint_failure)?
            {
                retained = self.inspect_legacy_chat(id, cancellation).await?;
            }
            fresh = retained.is_none();
        }
        let deadline = async {
            if fresh && let Some(control) = &self.legacy_chat_control {
                return Err(crate::admission::effect_failure(
                    control.wait_for_deadline("chat dispatch").await,
                ));
            }
            std::future::pending().await
        };
        tokio::select! {
            biased;
            result = self.authorize("runner.graph.chat.start", id, args, None, None, cancellation, fresh) => result?,
            result = deadline => result?,
        }
        if retained.is_some() {
            return Ok(retained);
        }
        self.admit_legacy_chat(id, cancellation).await
    }

    async fn authorize_dispatch(
        &self,
        control: &PlanControl,
        id: &str,
        args: &Json,
        kind: GraphDispatch<'_>,
        cancellation: &tokio_util::sync::CancellationToken,
    ) -> std::result::Result<Option<Json>, Failure> {
        let (operation, retry, handoff) = match kind {
            GraphDispatch::Chat => (
                "runner.graph.chat.start",
                None,
                control
                    .chat_dispatch(id)
                    .map_err(dispatch_checkpoint_failure)?,
            ),
            GraphDispatch::Retry(attempt, policy) => (
                "runner.graph.chat.start",
                Some((attempt, policy)),
                attempt.handoff,
            ),
            GraphDispatch::Publication => (
                "runner.graph.publish",
                None,
                control
                    .publication_dispatch(id)
                    .map_err(dispatch_checkpoint_failure)?,
            ),
        };
        let authorize = |generation, bounded| {
            self.authorize(
                operation,
                id,
                args,
                retry,
                generation,
                cancellation,
                bounded,
            )
        };
        match handoff {
            DispatchHandoff::Legacy if matches!(kind, GraphDispatch::Chat) => {
                return self.authorize_legacy_chat(id, args, cancellation).await;
            }
            DispatchHandoff::Legacy => return authorize(None, false).await.map(|()| None),
            DispatchHandoff::Claimed(generation) => {
                return authorize(Some(generation), false).await.map(|()| None);
            }
            DispatchHandoff::Pending => (),
        }
        let open_generation = || {
            match kind {
                GraphDispatch::Chat | GraphDispatch::Retry(..) => {
                    control.open_chat_dispatch_generation()
                }
                GraphDispatch::Publication => control.open_dispatch_generation(),
            }
            .map_err(dispatch_checkpoint_failure)
        };
        let interval = Duration::from_millis(100);
        loop {
            let Some(generation) = open_generation()? else {
                tokio::select! {
                    _ = cancellation.cancelled() => return Err(Failure::new("cancelled", "Execution cancelled")),
                    _ = tokio::time::sleep(interval) => continue,
                }
            };
            let changed = async {
                while open_generation()? == Some(generation) {
                    tokio::time::sleep(interval).await;
                }
                Ok::<(), Failure>(())
            };
            let admit = async {
                let chat = matches!(kind, GraphDispatch::Chat | GraphDispatch::Retry(..));
                authorize(Some(generation), chat).await?;
                if chat {
                    loop {
                        match control.verify_chat_budget().await {
                            Err(error) if crate::admission::retryable(&error) => {
                                tokio::time::sleep(Duration::from_secs(1)).await;
                            }
                            result => return result.map_err(crate::admission::effect_failure),
                        }
                    }
                }
                Ok(())
            };
            let admission = tokio::select! {
                _ = cancellation.cancelled() => return Err(Failure::new("cancelled", "Execution cancelled")),
                result = admit => result,
                result = changed => {
                    result?;
                    continue;
                }
            };
            if let Err(error) = admission {
                if error.code == "cancelled" || open_generation()? == Some(generation) {
                    return Err(error);
                }
                continue;
            }
            let claimed = match kind {
                GraphDispatch::Chat => control.claim_chat_dispatch(id, generation),
                GraphDispatch::Retry(attempt, _) => {
                    control.claim_retry_dispatch(id, &attempt.id, generation)
                }
                GraphDispatch::Publication => control.claim_publication_dispatch(id, generation),
            };
            if claimed.map_err(dispatch_checkpoint_failure)? {
                return Ok(None);
            }
        }
    }

    async fn start_chat(
        &self,
        id: &str,
        args: Json,
        cancellation: &tokio_util::sync::CancellationToken,
    ) -> std::result::Result<Json, Failure> {
        let mut dispatch = args.clone();
        self.workspace_placement
            .bind(&mut dispatch)
            .map_err(failure)?;
        if let Some((aliases, provenance)) = self
            .with_plan(|plan| {
                Some((
                    report_sources(plan, id),
                    self.report_provenance(
                        plan,
                        id,
                        &[
                            ("reports", &args["inputs"]),
                            ("title", &args["step"]["title"]),
                            ("instruction", &args["step"]["instruction"]),
                        ],
                    ),
                ))
            })
            .map_err(failure)?
        {
            dispatch["report_sources"] = json!(aliases);
            let provenance = provenance.map_err(failure)?;
            if !provenance.is_null() {
                dispatch["report_provenance"] = provenance;
            }
        }
        let Some(control) = &self.control else {
            if let Some(receipt) = self.authorize_legacy_chat(id, &args, cancellation).await? {
                return Ok(receipt);
            }
            return self.retry("graph_start", dispatch, cancellation).await;
        };
        let Some(policy) = control
            .retry_policy(id)
            .map_err(dispatch_checkpoint_failure)?
        else {
            if let Some(receipt) = self
                .authorize_dispatch(control, id, &args, GraphDispatch::Chat, cancellation)
                .await?
            {
                return Ok(receipt);
            }
            return self.retry("graph_start_v2", dispatch, cancellation).await;
        };
        let metered = control
            .token_meter_required()
            .map_err(dispatch_checkpoint_failure)?;
        let meter_unavailable = || {
            Failure::new(
                "workflow_token_meter_unavailable",
                "The effect owner must verify metered graph retry handoffs",
            )
        };
        let mut attempt = if let Some(retained) = control
            .retained_retry_attempt(id)
            .map_err(dispatch_checkpoint_failure)?
        {
            retained
        } else {
            let owner_receipts = match self
                .retry("graph_retry_support", json!({}), cancellation)
                .await
            {
                Ok(support) => {
                    if metered && !Graph::supports_metered_retries(&support) {
                        return Err(meter_unavailable());
                    }
                    support["receipt_version"] == 1
                }
                Err(error) if metered && error.code == "unsupported" => {
                    return Err(meter_unavailable());
                }
                Err(error) if error.code == "unsupported" => false,
                Err(error) => return Err(error),
            };
            control
                .retry_attempt(id, None, &policy, owner_receipts)
                .map_err(dispatch_checkpoint_failure)?
        };
        if metered && !attempt.owner_receipts {
            return Err(meter_unavailable());
        }
        loop {
            if attempt.exhausted {
                return Err(Failure::new(
                    "retry_exhausted",
                    "The effect owner rejected every permitted attempt before admission",
                ));
            }
            let remaining = attempt.ready_at.saturating_sub(crate::model::now()).max(0) as u64;
            tokio::select! {
                biased;
                _ = cancellation.cancelled() => return Err(Failure::new("cancelled", "Execution cancelled")),
                _ = tokio::time::sleep(Duration::from_millis(remaining)) => (),
            }
            self.authorize_dispatch(
                control,
                id,
                &args,
                GraphDispatch::Retry(&attempt, &policy),
                cancellation,
            )
            .await?;
            let retry = json!({"id":attempt.id,"ordinal":attempt.ordinal});
            let mut request = dispatch.clone();
            let op = if attempt.owner_receipts {
                request["retry_attempt"] = retry.clone();
                if metered {
                    request["retry_meter_binding_version"] = json!(1);
                }
                "graph_start_retry"
            } else {
                "graph_start_v2"
            };
            let progress = tokio::select! {
                biased;
                _ = cancellation.cancelled() => return Err(Failure::new("cancelled", "Execution cancelled")),
                // This branch reconciles the sealed retry attempt and its
                // rejection receipt, even on older owners.
                reply = self.start_chat_rpc(op, request, cancellation, None) => reply,
            };
            match progress {
                Ok(result) if attempt.owner_receipts && result["retry_rejection"] == retry => (),
                Ok(result) if result.get("retry_rejection").is_some() => {
                    return Err(Failure::new(
                        "effect_uncertain",
                        "The effect owner's rejection did not identify the recorded retry attempt",
                    ));
                }
                Ok(result) => return Ok(result),
                Err(error)
                    if !attempt.owner_receipts && error.code == "retryable_effect_rejected" => {}
                Err(error)
                    if transient(&error)
                        || error.code.starts_with("suite_")
                        || matches!(
                            error.code.as_str(),
                            "effect_failed" | "retryable_effect_rejected"
                        )
                        || (attempt.owner_receipts && error.code == "unsupported") =>
                {
                    return Err(Failure::new(
                        "effect_uncertain",
                        "Chat admission is unconfirmed; reconcile the recorded attempt",
                    ));
                }
                Err(error) => return Err(crate::admission::effect_failure(error)),
            }
            attempt = control
                .retry_attempt(id, Some(attempt.ordinal), &policy, attempt.owner_receipts)
                .map_err(dispatch_checkpoint_failure)?;
        }
    }

    async fn start_chat_rpc(
        &self,
        op: &str,
        request: Json,
        cancellation: &tokio_util::sync::CancellationToken,
        journal: Option<StartJournal<'_>>,
    ) -> Result<Json> {
        start_worker_rpc(
            &self.socket,
            self.placement_policy.as_deref(),
            op,
            request,
            cancellation,
            journal,
        )
        .await
    }

    async fn retry(
        &self,
        op: &str,
        args: Json,
        cancellation: &tokio_util::sync::CancellationToken,
    ) -> std::result::Result<Json, Failure> {
        loop {
            tokio::select! {
                _ = cancellation.cancelled() => return Err(Failure::new("cancelled", "Execution cancelled")),
                result = async {
                    if matches!(op, "graph_start" | "graph_start_v2") {
                        let record = |pending: bool| {
                            if let Some(reports) = &self.reports {
                                let id = args["step"]["id"].as_str().ok_or_else(|| Error::new("request", "Missing graph stage"))?;
                                let handoff = if pending { json!({"state":"offline"}) } else { Json::Null };
                                (reports.persist)(id, &handoff)?;
                            }
                            Ok(())
                        };
                        self.start_chat_rpc(op, args.clone(), cancellation, Some(&record)).await
                    } else {
                        rpc(&self.socket, op, args.clone()).await
                    }
                } => match result {
                    Ok(value) => return Ok(value),
                    Err(error) if transient(&error) => {
                        if op == "ack_result" && let Some(step) = args["step_id"].as_str() {
                            observe_acknowledgment_review(&self.observer, step, &error);
                        }
                    },
                    Err(error) if matches!(op, "ack_result" | "graph_start" | "graph_start_v2") => {
                        return Err(crate::admission::effect_failure(error));
                    }
                    Err(error) if op == "inspect" => {
                        return Err(Failure::new("effect_uncertain", error.message));
                    }
                    Err(error) => return Err(failure(error)),
                }
            }
            tokio::select! { _ = cancellation.cancelled() => return Err(Failure::new("cancelled", "Execution cancelled")), _ = tokio::time::sleep(Duration::from_secs(1)) => () }
        }
    }
}

fn report_sources(workflow: &Workflow, invocation: &str) -> Named<String> {
    let Some(Expression::Object { fields }) =
        graph_input(workflow, invocation, "reports").and_then(|expr| resolve_value(workflow, expr))
    else {
        return Named::new();
    };
    fields
        .iter()
        .filter_map(|(alias, value)| {
            report_source(workflow, value).map(|step| (alias.clone(), step))
        })
        .collect()
}

fn graph_input<'a>(
    workflow: &'a Workflow,
    invocation: &str,
    input: &str,
) -> Option<&'a Expression> {
    workflow
        .body
        .steps()
        .iter()
        .find(|step| step.id() == invocation)?
        .inputs()?
        .get(input)
}

fn resolve_value<'a>(workflow: &'a Workflow, mut expr: &'a Expression) -> Option<&'a Expression> {
    let operations = workflow.body.steps();
    for _ in 0..=operations.len() {
        if let Expression::Ref(Reference::Step { step, output, path }) = expr
            && output == "value"
            && path.is_empty()
            && let Some(source) = operations.iter().find(|source| source.id() == step)
            && source.identity()?.id == "workflow.value"
        {
            expr = source.inputs()?.get("value")?;
        } else {
            return Some(expr);
        }
    }
    None
}

fn report_source(workflow: &Workflow, value: &Expression) -> Option<String> {
    let Expression::Ref(Reference::Step { step, output, path }) = resolve_value(workflow, value)?
    else {
        return None;
    };
    (output == "result"
        && path.is_empty()
        && workflow.body.steps().iter().any(|source| {
            source.id() == step
                && source
                    .identity()
                    .is_some_and(|op| op.id == "aixand.project.chat")
        }))
    .then(|| step.clone())
}

#[derive(Clone, Eq, Ord, PartialEq, PartialOrd)]
enum Projection {
    Key(String),
    Index(u64),
}

impl From<&PathSegment> for Projection {
    fn from(segment: &PathSegment) -> Self {
        match segment {
            PathSegment::Key(key) => Self::Key(key.clone()),
            PathSegment::Index(index) => Self::Index(*index),
        }
    }
}

pub(crate) fn continuation_provenance(
    job: &str,
    workflow: &Workflow,
    checkpoint: &Json,
    result: &Json,
    input_map: &Named<String>,
) -> Result<(ReportProof, InputProvenance)> {
    let operations: Named<_> = workflow
        .body
        .steps()
        .iter()
        .map(|step| (step.id().to_owned(), step))
        .collect();
    let inherited = input_provenance(checkpoint)?;
    let mut proof = ReportProof::default();
    let mut mapped = Named::new();
    for (name, pointer) in input_map {
        let mut trace = ReportTrace::new(&operations, &inherited);
        let mut bind_export =
            |output: &str, value: &Json, projection: &[PathSegment], location: &[PathSegment]| {
                let expr = &workflow
                    .outputs
                    .get(output)
                    .ok_or_else(|| {
                        Error::new(
                            "input_mapping",
                            "The mapped value is not a declared workflow output",
                        )
                    })?
                    .value;
                trace.bind(expr, value, name, projection, location)
            };
        if pointer.is_empty() {
            for (output, value) in result
                .as_object()
                .ok_or_else(|| Error::new("input_mapping", "Expected named workflow outputs"))?
            {
                bind_export(output, value, &[], &[PathSegment::Key(output.clone())])?;
            }
        } else {
            let path = result_path(result, pointer)?;
            let [PathSegment::Key(output), projection @ ..] = path.as_slice() else {
                return Err(Error::new("input_mapping", "Missing workflow output"));
            };
            let value = result
                .pointer(pointer)
                .ok_or_else(|| Error::new("input_mapping", "Missing workflow export"))?;
            bind_export(output, value, projection, &[])?;
        }
        let attempts = report_attempts(checkpoint, &trace.stages)?;
        let mut port = trace.proof(attempts);
        if !port.attempts.is_empty() {
            proof.attempts.extend(port.attempts.clone());
            proof.reports.extend(port.reports.clone());
            port.qualify(job);
            mapped.insert(name.clone(), port);
        }
    }
    Ok((proof, mapped))
}

struct ReportTrace<'a, 'p> {
    operations: &'a Named<&'a Step>,
    inherited: &'p InputProvenance,
    visited: BTreeSet<(&'a str, Vec<Projection>)>,
    stages: BTreeSet<&'a str>,
    inputs: BTreeSet<&'a str>,
    locations: Vec<ReportLocation>,
}

impl<'a, 'p> ReportTrace<'a, 'p> {
    fn new(operations: &'a Named<&'a Step>, inherited: &'p InputProvenance) -> Self {
        Self {
            operations,
            inherited,
            visited: BTreeSet::new(),
            stages: BTreeSet::new(),
            inputs: BTreeSet::new(),
            locations: Vec::new(),
        }
    }

    fn proof(self, mut attempts: Named<ReportAttempt>) -> ReportProof {
        for input in self.inputs {
            if let Some(prior) = self.inherited.get(input) {
                attempts.extend(prior.attempts.clone());
            }
        }
        ReportProof {
            attempts,
            reports: self.locations,
        }
    }

    fn collect(&mut self, expr: &'a Expression, path: &[Projection]) {
        match expr {
            Expression::Ref(Reference::Input { name, .. }) => {
                self.inputs.insert(name);
            }
            Expression::Ref(Reference::Step {
                step,
                output,
                path: projection,
            }) => {
                if let Some(source) = self.operations.get(step)
                    && let Some(inputs) = source.inputs()
                {
                    match (source.identity().map(|op| op.id.as_str()), output.as_str()) {
                        (Some("aixand.project.chat"), "result") => {
                            self.stages.insert(step);
                        }
                        (Some("workflow.value"), "value") => {
                            let projection: Vec<_> = projection
                                .iter()
                                .map(Projection::from)
                                .chain(path.iter().cloned())
                                .collect();
                            if self.visited.insert((step, projection.clone()))
                                && let Some(value) = inputs.get("value")
                            {
                                self.collect(value, &projection);
                            }
                        }
                        _ if self.visited.insert((step, Vec::new())) => {
                            for input in inputs.values() {
                                self.collect(input, &[]);
                            }
                        }
                        _ => (),
                    }
                }
            }
            Expression::Object { fields } => {
                if let [Projection::Key(key), remaining @ ..] = path {
                    if let Some(value) = fields.get(key) {
                        self.collect(value, remaining);
                    }
                } else if path.is_empty() {
                    for value in fields.values() {
                        self.collect(value, &[]);
                    }
                }
            }
            Expression::Array { items } => {
                if let [Projection::Index(index), remaining @ ..] = path {
                    if let Some(value) = usize::try_from(*index)
                        .ok()
                        .and_then(|index| items.get(index))
                    {
                        self.collect(value, remaining);
                    }
                } else if path.is_empty() {
                    for value in items {
                        self.collect(value, &[]);
                    }
                }
            }
            Expression::And { operands: items } | Expression::Or { operands: items } => {
                for expr in items {
                    self.collect(expr, &[]);
                }
            }
            Expression::Compare { left, right, .. } => {
                self.collect(left, &[]);
                self.collect(right, &[]);
            }
            Expression::Not { operand } => {
                self.collect(operand, &[]);
            }
            Expression::Literal { .. } => (),
        }
    }

    fn bind(
        &mut self,
        expr: &'a Expression,
        value: &Json,
        field: &str,
        projection: &[PathSegment],
        location: &[PathSegment],
    ) -> Result<()> {
        self.collect(
            expr,
            &projection.iter().map(Projection::from).collect::<Vec<_>>(),
        );
        let mut pending = vec![(value, Vec::new())];
        while let Some((value, path)) = pending.pop() {
            if value["schema"] == TASK_REPORT_SCHEMA {
                let projected: Vec<_> = projection.iter().chain(&path).cloned().collect();
                let stage = self.producer_at(expr, &projected).ok_or_else(|| {
                    Error::new(
                        "conflict",
                        "A task report is not bound to a producing stage at this input",
                    )
                })?;
                self.locations.push(ReportLocation {
                    input: field.to_owned(),
                    path: location.iter().chain(&path).cloned().collect(),
                    stage: stage.to_owned(),
                });
            } else if let Some(fields) = value.as_object() {
                for (key, value) in fields {
                    let mut child = path.clone();
                    child.push(PathSegment::Key(key.clone()));
                    pending.push((value, child));
                }
            } else if let Some(items) = value.as_array() {
                for (index, value) in items.iter().enumerate() {
                    let mut child = path.clone();
                    child.push(PathSegment::Index(index as u64));
                    pending.push((value, child));
                }
            }
        }
        Ok(())
    }

    fn producer_at(&self, mut expr: &'a Expression, path: &[PathSegment]) -> Option<&str> {
        let mut path: Vec<_> = path.iter().rev().collect();
        let mut visited = BTreeSet::new();
        loop {
            expr = match expr {
                Expression::Object { fields } => {
                    let PathSegment::Key(key) = path.pop()? else {
                        return None;
                    };
                    fields.get(key)?
                }
                Expression::Array { items } => {
                    let PathSegment::Index(index) = path.pop()? else {
                        return None;
                    };
                    items.get(usize::try_from(*index).ok()?)?
                }
                Expression::Ref(Reference::Input {
                    name,
                    path: projection,
                }) => {
                    path.extend(projection.iter().rev());
                    return self
                        .inherited
                        .get(name)?
                        .reports
                        .iter()
                        .find(|location| {
                            location.input == *name
                                && location.path.iter().eq(path.iter().rev().copied())
                        })
                        .map(|location| location.stage.as_str());
                }
                Expression::Ref(Reference::Step {
                    step,
                    output,
                    path: projection,
                }) if visited.insert(step) => {
                    let source = self.operations.get(step)?;
                    path.extend(projection.iter().rev());
                    match (source.identity()?.id.as_str(), output.as_str()) {
                        ("aixand.project.chat", "result") if path.is_empty() => return Some(step),
                        ("workflow.value", "value") => source.inputs()?.get("value")?,
                        _ => return None,
                    }
                }
                _ => return None,
            };
        }
    }
}

pub(crate) fn effect_facts(request: &Json, step: &str, ordinal: u8) -> Json {
    let setting = |step_key: &str, context_key: &str| {
        request["step"][step_key]
            .as_str()
            .or_else(|| request["context"][context_key].as_str())
            .unwrap_or("")
    };
    json!({
        "stage_id":step,"attempt_ordinal":ordinal,
        "provider":setting("provider","provider"),"backend":setting("backend","backend"),
        "permission_mode":setting("permission_mode","permissionMode"),
        "target_project":setting("project_id","projectId"),"origin_chat":setting("origin_chat_id","originChatId"),
        "delivery_is_failure":request["failed"].as_bool().unwrap_or(false),
    })
}
#[async_trait]
impl Binding for Effects {
    async fn invoke(
        &self,
        context: InvocationContext,
        inputs: Named<Value>,
    ) -> std::result::Result<Named<Value>, Failure> {
        let values = Value::Object(Arc::new(inputs)).to_json()?;
        let (name, result) = match context.operation.id.as_str() {
            "workflow.value" => ("value", values["value"].clone()),
            "workflow.text" => ("text", json!(report_text(&values["value"]))),
            "carrier.human.deliver" => {
                let args = json!({"job_id":self.job_id,"context":self.context,"title":values["title"],"value":values["value"],"failed":false});
                let admission = if let Some(control) = &self.control {
                    Some(PublicationAdmission {
                        effects: self,
                        control,
                        intent: &args,
                    })
                } else {
                    self.authorize(
                        "runner.graph.publish",
                        &context.invocation_id,
                        &args,
                        None,
                        None,
                        &context.cancellation,
                        false,
                    )
                    .await?;
                    None
                };
                let mut dispatch = args.clone();
                if let Some((source, provenance)) = self
                    .with_plan(|plan| {
                        Some((
                            graph_input(plan, &context.invocation_id, "value")
                                .and_then(|value| report_source(plan, value)),
                            self.report_provenance(
                                plan,
                                &context.invocation_id,
                                &[("title", &dispatch["title"]), ("value", &dispatch["value"])],
                            ),
                        ))
                    })
                    .map_err(failure)?
                {
                    if let Some(source) = source {
                        dispatch["report_source"] = json!(source);
                    }
                    let provenance = provenance.map_err(failure)?;
                    if !provenance.is_null() {
                        dispatch["report_provenance"] = provenance;
                    }
                }
                (
                    "delivery",
                    publish(
                        &self.socket,
                        dispatch,
                        &context.invocation_id,
                        &self.observer,
                        &context.cancellation,
                        admission,
                        self.control
                            .as_deref()
                            .or(self.legacy_chat_control.as_deref()),
                    )
                    .await?,
                )
            }
            "aixand.project.chat" => {
                let id = context.invocation_id;
                let reports = values["reports"]
                    .as_object()
                    .ok_or_else(|| Failure::new("graph", "Chat reports must be an object"))?;
                let args = json!({"job_id":self.job_id,"context":self.context,"step":{"id":id,"title":values["title"],"instruction":values["instruction"],"depends_on":reports.keys().collect::<Vec<_>>()},"inputs":reports});
                let mut args = args;
                if let Some(policy) = self.context.chat_policies.get(&id) {
                    for (key, value) in [
                        (
                            "permission_mode",
                            serde_json::to_value(policy.permission_mode)
                                .map_err(|e| Failure::new("policy", e.to_string()))?,
                        ),
                        ("sdk_approval_policy", json!(policy.sdk_approval_policy)),
                        ("permission_source", json!(policy.permission_source)),
                        (
                            "profile_selection",
                            serde_json::to_value(&policy.profile_selection)
                                .map_err(|e| Failure::new("policy", e.to_string()))?,
                        ),
                        ("profile_requirements", json!(policy.profile_requirements)),
                    ] {
                        if !value.is_null() {
                            args["step"][key] = value;
                        }
                    }
                }
                let args = if self.agent_context != json!({}) {
                    let mut args = args;
                    args["agent_context"] = self.agent_context.clone();
                    args
                } else {
                    args
                };
                let args = match &self.control {
                    Some(control) => control.request(&id, &args).map_err(failure)?,
                    None => args,
                };
                let stored = self
                    .reports
                    .as_ref()
                    .and_then(|reports| reports.restored.get(&id));
                let mut progress = match stored {
                    Some(report) => {
                        recover_chat_observation(report).unwrap_or_else(|| report.clone())
                    }
                    None => self.start_chat(&id, args, &context.cancellation).await?,
                };
                let terminal = stored.is_some()
                    && matches!(progress["state"].as_str(), Some("completed" | "failed"));
                if !terminal && progress.get("required_report_outcome").is_some() {
                    progress =
                        restore_required_report(&self.socket, &self.job_id, &id, &progress).await?;
                }
                let mut pinned = stored.map(chat_handoff);
                let mut previous = Json::Null;
                loop {
                    if let Some(expected) = &pinned {
                        verify_chat_identity(expected, &progress)?;
                    }
                    let verified = verify_chat_task(&progress);
                    if verified.is_err()
                        || !matches!(progress["state"].as_str(), Some("completed" | "failed"))
                    {
                        let handoff = chat_handoff(&progress);
                        if pinned.as_ref() != Some(&handoff)
                            && let Some(reports) = &self.reports
                        {
                            (reports.persist)(&id, &handoff)
                                .map_err(|error| Failure::new("effect_uncertain", error.message))?;
                        }
                        pinned = Some(handoff);
                    }
                    verified?;
                    let event = json!({"event":"chat_step","invocation":id,"status":progress["state"],"chat_id":progress["chat_id"],"error":progress["error"],
                        "sdk_approval_policy":progress["sdkApprovalPolicy"],"permission_mode":progress["permissionMode"],"permission_source":progress["permissionSource"],"profile_selection":progress["profileSelection"],"profile_decision":progress["profileDecision"]});
                    if event != previous {
                        (self.observer)(event.clone());
                        previous = event;
                    }
                    match progress["state"].as_str() {
                        Some("completed" | "failed") => {
                            if !terminal && let Some(reports) = &self.reports {
                                (reports.persist)(&id, &progress).map_err(|error| {
                                    Failure::new("effect_uncertain", error.message)
                                })?;
                            }
                            let binding = report_binding(&self.job_id, &id, &progress)?;
                            let acknowledgment = self
                                .retry(
                                    "ack_result",
                                    report_ack_request(&self.job_id, &id, binding.as_deref()),
                                    &context.cancellation,
                                )
                                .await
                                .map_err(|error| {
                                    if let Some(reports) = &self.reports
                                        && let Some(handoff) = missing_report_handoff(
                                            &progress,
                                            error.details.as_deref(),
                                        )
                                        && let Err(write) = (reports.persist)(&id, &handoff)
                                    {
                                        return Failure::new("effect_uncertain", write.message);
                                    }
                                    if matches!(
                                        error.code.as_str(),
                                        "cancelled" | "effect_uncertain"
                                    ) {
                                        error
                                    } else {
                                        Failure::new("effect_uncertain", error.message)
                                    }
                                })?;
                            verify_report_ack(binding.as_deref(), &acknowledgment)?;
                            if progress["state"] == "failed" {
                                if (!terminal || binding.is_some())
                                    && let Some(control) = &self.control
                                    && let Some(task) = progress["task_id"]
                                        .as_str()
                                        .filter(|id| crate::failed_effect::valid_task(id))
                                {
                                    control.record_failed_chat_ack(&id, task).map_err(|error| {
                                        Failure::new("effect_uncertain", error.message)
                                    })?;
                                }
                                let mut failure = Failure::new(
                                    "task_failed",
                                    progress["error"].as_str().unwrap_or("Project chat failed"),
                                );
                                failure.details = turn_failure_details(&progress).map(Box::new);
                                return Err(failure);
                            }
                            break;
                        }
                        Some("uncertain") => {
                            return Err(Failure::new(
                                "effect_uncertain",
                                progress["error"]
                                    .as_str()
                                    .unwrap_or("Chat acceptance is unconfirmed"),
                            ));
                        }
                        Some("cancelled") => {
                            return Err(Failure::new("cancelled", "Project chat was cancelled"));
                        }
                        _ => (),
                    }
                    tokio::select! { _ = context.cancellation.cancelled() => return Err(Failure::new("cancelled", "Execution cancelled")), _ = tokio::time::sleep(Duration::from_secs(1)) => () }
                    progress = self
                        .retry(
                            "inspect",
                            json!({"job_id":self.job_id,"step_id":id}),
                            &context.cancellation,
                        )
                        .await?;
                }
                ("result", progress["result"].clone())
            }
            _ => return Err(Failure::new("binding", "Unknown graph operation")),
        };
        Ok(Named::from([(name.into(), Value::from_json(&result)?)]))
    }
}
pub fn install(
    catalogs: &CatalogRegistry,
    bindings: &mut BindingRegistry,
    effects: Arc<Effects>,
) -> Result<()> {
    for id in [
        "workflow.value",
        "workflow.text",
        "aixand.project.chat",
        "carrier.human.deliver",
    ] {
        let identity = aixand_ir::OperationIdentity {
            id: id.into(),
            version: "1.0.0".into(),
        };
        let definition = catalogs
            .resolve(&identity)
            .ok_or_else(|| Error::new("catalog", "Missing graph operation"))?
            .clone();
        bindings
            .register(definition, effects.clone())
            .map_err(Error::from)?;
    }
    Ok(())
}
fn report_text(value: &Json) -> String {
    if let Some(text) = value.as_str() {
        return text.to_owned();
    }
    if let Some(object) = value.as_object() {
        for field in ["report", "content", "final_reply_text"] {
            if let Some(text) = object.get(field).and_then(Json::as_str) {
                return text.to_owned();
            }
        }
        return object
            .iter()
            .map(|(name, value)| format!("### {name}\n\n{}", report_text(value)))
            .collect::<Vec<_>>()
            .join("\n\n");
    }
    serde_json::to_string_pretty(value).unwrap_or_default()
}

#[cfg(test)]
mod worker_resource_tests {
    use super::*;

    #[test]
    fn withheld_publication_requires_a_matching_preflight_refusal() {
        use sha2::{Digest, Sha256};
        let frame = b"publication request\n";
        let args = json!({"failed":false});
        let mut reply = json!({"ok":false,"error":{"code":"workflow_token_meter_gap"}});
        assert!(!unpublished_meter_gap(frame, &args, &reply));
        let digest = Sha256::digest(b"publication request\nworkflow_token_meter_gap");
        reply["unsubmitted_publication"] = json!(format!("sha256:{digest:x}"));
        assert!(unpublished_meter_gap(frame, &args, &reply));
        assert!(!unpublished_meter_gap(b"another\n", &args, &reply));
        assert!(!unpublished_meter_gap(
            frame,
            &json!({"failed":true}),
            &reply
        ));
        for field in ["data", "publication_binding"] {
            let mut conflict = reply.clone();
            conflict[field] = json!("conflicting receipt");
            assert!(!unpublished_meter_gap(frame, &args, &conflict));
        }
        reply["error"]["code"] = json!("effect_uncertain");
        assert!(!unpublished_meter_gap(frame, &args, &reply));
    }

    #[test]
    fn publication_confirmation_binds_the_whole_frame_and_the_public_receipt() {
        use sha2::{Digest, Sha256};
        let frame = b"{\"op\":\"publish\",\"args\":{\"job_id\":\"job\"}}\n";
        let encoded = br#"{"address":"suite/user","inbox":"main","message_id":9}"#;
        let digest = Sha256::new()
            .chain_update(frame)
            .chain_update(encoded)
            .finalize();
        let args = json!({"job_id":"job"});
        let mut reply =
            json!({"ok":true,"data":{"message_id":9,"inbox":"main","address":"suite/user"}});
        assert!(!publication_matches(frame, &args, &reply));
        reply["publication_binding"] = json!(format!("sha256:{digest:x}"));
        assert!(publication_matches(frame, &args, &reply));
        assert!(!publication_matches(b"other\n", &args, &reply));
        for (key, value) in [
            ("message_id", json!(10)),
            ("address", json!("other")),
            ("inbox", json!("other")),
        ] {
            let mut changed = reply.clone();
            changed["data"][key] = value;
            assert!(!publication_matches(frame, &args, &changed));
        }
        let bare = json!({"ok":true,"data":{"recorded":true}});
        assert!(publication_matches(frame, &args, &bare));
        assert!(!publication_matches(
            frame,
            &json!({"context":{"suiteRoute":"bound"}}),
            &bare
        ));
    }

    #[test]
    fn turn_failure_details_exclude_unbound_turns_reports_and_provider_text() {
        let progress = json!({"state":"failed", "task_id":"task", "turn_id":"turn", "chat_id":"chat",
            "turn_failure":{"code":"provider_rate_limited","retry_after_ms":4000,"text":"private"}});
        assert_eq!(
            turn_failure_details(&progress),
            Some(json!({
                "turn_failure":{"code":"provider_rate_limited","retry_after_ms":4000}
            }))
        );
        for key in ["task_id", "chat_id", "turn_id", "state"] {
            let mut changed = progress.clone();
            changed[key] = Json::Null;
            assert!(turn_failure_details(&changed).is_none());
        }
        let mut changed = progress.clone();
        changed["result"] = json!({"report":"task response"});
        assert!(turn_failure_details(&changed).is_none());
        for delay in [json!(-1), json!(1_u64 << 53), json!(true)] {
            let mut changed = progress.clone();
            changed["turn_failure"]["retry_after_ms"] = delay;
            assert_eq!(
                turn_failure_details(&changed),
                Some(json!({"turn_failure":{"code":"provider_rate_limited"}}))
            );
        }
        let mut changed = progress;
        changed["turn_failure"]["code"] = json!("quota_evidence_changed");
        assert_eq!(
            turn_failure_details(&changed),
            Some(json!({"turn_failure":{"code":"quota_evidence_changed"}}))
        );
        changed["turn_failure"]["code"] = json!("unrecognized");
        assert!(turn_failure_details(&changed).is_none());
    }

    #[test]
    fn missing_binding_can_only_reopen_an_unbound_report() {
        let proof = json!({"reason":"report_binding_required","private":"omit"});
        let reason = acknowledgment_details("effect_uncertain", &proof, None).unwrap();
        assert_eq!(reason, json!({"reason":"report_binding_required"}));
        assert!(acknowledgment_details("effect_uncertain", &proof, Some("first")).is_none());
        assert!(acknowledgment_details("other", &proof, None).is_none());
        let mut progress = json!({"state":"failed","task_id":"task","result":{"report":"legacy"}});
        assert_eq!(report_binding("job", "step", &progress).unwrap(), None);
        assert_eq!(
            missing_report_handoff(&progress, Some(&reason)),
            Some(json!({"state":"running","task_id":"task","required_report_outcome":"failed"}))
        );
        progress["result"] = json!({"schema":TASK_REPORT_SCHEMA,"task_id":"task","attempt_id":"first",
            "outcome":"failed","report":"original"});
        assert!(missing_report_handoff(&progress, Some(&reason)).is_none());
        progress["result"] = json!({"schema":"orchestration-mcp/task-result-2"});
        assert!(report_binding("job", "step", &progress).is_err());
    }

    #[test]
    fn meter_gap_must_confirm_the_retained_report_before_ending_recovery() {
        let code = "workflow_token_meter_gap";
        let proof = json!({"acknowledged_report_binding":"first", "private":"omit"});
        assert_eq!(
            acknowledgment_details(code, &proof, Some("first")),
            Some(json!({"acknowledged_report_binding":"first"}))
        );
        assert!(acknowledgment_details(code, &proof, None).is_none());
        assert!(acknowledgment_details(code, &proof, Some("other")).is_none());
        assert!(acknowledgment_details(code, &Json::Null, Some("first")).is_none());
        assert!(acknowledgment_details("effect_uncertain", &proof, Some("first")).is_none());
    }

    #[test]
    fn a_reserved_worker_needs_a_receipt_even_if_the_owner_reports_failure() {
        let attempt = json!({"id":"first","ordinal":1});
        let request = json!({"operation":"graph_start_retry","request":{"retry_attempt":attempt}});
        let refusal = Ok(json!({"retry_rejection":attempt}));
        PendingStart::Retained.check(&request, &refusal).unwrap();
        assert!(PendingStart::Reserved.check(&request, &refusal).is_err());
        for reply in [
            Ok(json!({"state":"failed"})),
            Ok(json!({"state":"cancelled"})),
            Ok(json!({"retry_rejection":{"id":"different","ordinal":1}})),
            Ok(json!({"retry_rejection":attempt,"task_id":"accepted"})),
            Err(Error::new("execution", "The worker could not start")),
            Err(Error::new("suite_protocol", "Malformed reply")),
        ] {
            for start in [PendingStart::Reserved, PendingStart::Retained] {
                assert_eq!(
                    start.check(&request, &reply).unwrap_err().code,
                    "effect_uncertain"
                );
            }
        }
    }

    #[test]
    fn start_frames_cannot_supply_a_route_or_mix_receipts() {
        for invalid in [
            json!({"provider_start":"reserve", "route_key":"other"}),
            json!({"provider_start":"started"}),
            json!({"provider_start":"started", "execution":"session", "ok":true}),
            json!({"provider_start":"unsubmitted", "execution":"session"}),
            json!({"provider_start":"waiting"}),
        ] {
            assert!(serde_json::from_value::<StartFrame>(invalid).is_err());
        }
    }

    #[test]
    fn live_inventory_requires_complete_sanitized_tool_evidence() {
        let hash = format!("sha256:{}", "a".repeat(64));
        let evidence = json!({"digest":hash, "exposure_digest":hash, "definition_digest":hash,
            "servers":2,"tools":3,"required":1,"connected":1,"missing":0});
        ToolInventory::checked(evidence.clone()).unwrap();
        for (field, bad) in [
            ("required", json!(0)),
            ("connected", json!(3)),
            ("missing", json!(1)),
            ("tools", json!(0)),
            ("digest", json!("raw")),
            ("commands", json!([])),
        ] {
            let mut value = evidence.clone();
            value[field] = bad;
            assert!(ToolInventory::checked(value).is_err());
        }
    }

    #[test]
    fn pinned_worker_route_needs_the_exact_provider_and_requested_freshness() {
        let mut dispatch = json!({"new_dispatch":true,"placement":{
            "state":"selected", "provider":"codex", "environment":"env", "selection":"auto","profile":"work",
            "resources":{"schema_version":1,"snapshot_digest":format!("sha256:{}", "a".repeat(64)),
                "instructions":false,"skills":0,"mcp_servers":0}
        }});
        assert!(GraphWorkerDispatch::checked(dispatch.clone(), Some(60)).is_err());
        dispatch["placement"]["start_route"] = json!({"max_age_seconds":60,"quota_fingerprint":"e".repeat(64),
            "route_key":format!("native-codex:{}", "d".repeat(64)),"codex_server_mode":"shared"});
        GraphWorkerDispatch::checked(dispatch.clone(), Some(60)).unwrap();
        assert!(GraphWorkerDispatch::checked(dispatch.clone(), Some(59)).is_err());
        dispatch["placement"]["provider"] = json!("opencode");
        assert!(GraphWorkerDispatch::checked(dispatch.clone(), Some(60)).is_err());
        dispatch["placement"]["start_route"]["route_key"] =
            json!(format!("native-openrouter:{}", "a".repeat(64)));
        assert!(GraphWorkerDispatch::checked(dispatch.clone(), Some(60)).is_err());
        dispatch["placement"]["start_route"]["codex_server_mode"] = json!("separate");
        GraphWorkerDispatch::checked(dispatch.clone(), Some(60)).unwrap();
        let quota =
            json!({"cap_state":"available","remaining_microusd":1234567,"free_daily_remaining":0});
        dispatch["placement"]["start_route"]["openrouter_quota"] = quota.clone();
        let parsed = GraphWorkerDispatch::checked(dispatch.clone(), Some(60)).unwrap();
        assert_eq!(json!(parsed.placement), dispatch["placement"]);
        for bad in [
            json!({"cap_state":"available"}),
            json!({"cap_state":"unknown","remaining_microusd":5}),
            json!({"cap_state":"disabled","free_daily_remaining":-1}),
            json!({"cap_state":"unlimited","free_daily_remaining":9007199254740992_u64}),
            json!({"cap_state":"exhausted","key":"raw"}),
        ] {
            dispatch["placement"]["start_route"]["openrouter_quota"] = bad;
            assert!(GraphWorkerDispatch::checked(dispatch.clone(), Some(60)).is_err());
        }
        dispatch["placement"]["start_route"]["openrouter_quota"] = quota.clone();
        let mut codex = dispatch.clone();
        codex["placement"]["provider"] = json!("codex");
        codex["placement"]["start_route"]["route_key"] =
            json!(format!("native-codex:{}", "d".repeat(64)));
        assert!(GraphWorkerDispatch::checked(codex, Some(60)).is_err());
        dispatch["placement"]["start_route"]["quota_fingerprint"] = json!("raw");
        assert!(GraphWorkerDispatch::checked(dispatch.clone(), Some(60)).is_err());
        dispatch["placement"]["start_route"] = json!({"max_age_seconds":60,"launch_digest":"d".repeat(64),
            "route_key":format!("capture-openrouter:{}", "c".repeat(64))});
        GraphWorkerDispatch::checked(dispatch.clone(), Some(60)).unwrap();
        assert!(GraphWorkerDispatch::checked(dispatch.clone(), Some(59)).is_err());
        dispatch["placement"]["provider"] = json!("codex");
        assert!(GraphWorkerDispatch::checked(dispatch.clone(), Some(60)).is_err());
        dispatch["placement"]["provider"] = json!("opencode");
        let mut capture = dispatch.clone();
        capture["placement"]["start_route"]["capture_quota"] = quota.clone();
        let parsed = GraphWorkerDispatch::checked(capture.clone(), Some(60)).unwrap();
        assert_eq!(json!(parsed.placement), capture["placement"]);
        let mut native = dispatch.clone();
        native["placement"]["start_route"] = json!({
            "route_key":format!("native-openrouter:{}", "c".repeat(64)),
            "quota_fingerprint":"a".repeat(64), "max_age_seconds":60, "codex_server_mode":"separate",
            "openrouter_quota": quota.clone()
        });
        GraphWorkerDispatch::checked(native.clone(), Some(60)).unwrap();
        for value in [json!(0), json!(1_000_000), json!((1_u64 << 53) - 1)] {
            native["placement"]["start_route"]["openrouter_quota"]["account_remaining_microusd"] =
                value.clone();
            let parsed = GraphWorkerDispatch::checked(native.clone(), Some(60)).unwrap();
            assert_eq!(json!(parsed.placement), native["placement"]);
            capture["placement"]["start_route"]["capture_quota"]["account_remaining_microusd"] =
                value;
            let parsed = GraphWorkerDispatch::checked(capture.clone(), Some(60)).unwrap();
            assert_eq!(json!(parsed.placement), capture["placement"]);
        }
        for value in [json!(-1), json!(1_u64 << 53), json!(true), json!(0.1)] {
            native["placement"]["start_route"]["openrouter_quota"]["account_remaining_microusd"] =
                value.clone();
            assert!(GraphWorkerDispatch::checked(native.clone(), Some(60)).is_err());
            capture["placement"]["start_route"]["capture_quota"]["account_remaining_microusd"] =
                value;
            assert!(GraphWorkerDispatch::checked(capture.clone(), Some(60)).is_err());
        }
        capture["placement"]["start_route"]["capture_quota"] = quota.clone();
        capture["placement"]["start_route"]["capture_quota"]["remaining_microusd"] = json!(-1);
        assert!(GraphWorkerDispatch::checked(capture, Some(60)).is_err());
        let mut capture = dispatch.clone();
        capture["placement"]["start_route"]["openrouter_quota"] = quota;
        assert!(GraphWorkerDispatch::checked(capture, Some(60)).is_err());
        dispatch["placement"]["start_route"]["quota_fingerprint"] = json!("a".repeat(64));
        assert!(GraphWorkerDispatch::checked(dispatch, Some(60)).is_err());
    }

    #[test]
    fn selected_workers_need_versioned_snapshot_evidence_before_review() {
        let mut dispatch = json!({"new_dispatch":true,"placement":{
            "state":"selected","provider":"codex","environment":"env","profile":"stage","selection":"specific"
        }});
        assert!(GraphWorkerDispatch::checked(dispatch.clone(), None).is_err());
        let resources = json!({"schema_version":1,"snapshot_digest":format!("sha256:{}", "a".repeat(64)),
                               "instructions":true,"skills":1,"mcp_servers":0});
        dispatch["placement"]["resources"] = resources;
        GraphWorkerDispatch::checked(dispatch.clone(), None).unwrap();
        for (key, value) in [
            ("schema_version", json!(2)),
            ("snapshot_digest", json!("secret")),
            ("skills", json!(-1)),
            ("raw", json!("private")),
        ] {
            let mut malformed = dispatch.clone();
            malformed["placement"]["resources"][key] = value;
            assert!(GraphWorkerDispatch::checked(malformed, None).is_err());
        }
        GraphWorkerDispatch::checked(
            json!({"new_dispatch":false,"placement":{"state":"retained"}}),
            None,
        )
        .unwrap();
    }
}
