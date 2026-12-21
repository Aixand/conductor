//! Admit the current CLI installation before starting or resuming a live workflow.
use super::{Decision, Policy};
use crate::journal::{Journal, fingerprint};
use aixand_ir::Workflow;
use aixand_ir_runner::Failure;
use aixand_sentinel_client::{Method, valid_id};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{env, fs::File, io};

const OPERATION: &str = "standalone.workflow.place";

fn unavailable() -> Failure {
    Failure::new(
        "policy_unavailable",
        "Could not verify standalone workflow placement",
    )
}

fn engine_digest() -> io::Result<String> {
    #[cfg(target_os = "linux")]
    let mut binary = File::open("/proc/self/exe")?;
    #[cfg(not(target_os = "linux"))]
    let mut binary = File::open(env::current_exe()?)?;
    let mut hash = Sha256::new();
    io::copy(&mut binary, &mut hash)?;
    Ok(format!("sha256:{:x}", hash.finalize()))
}

impl Policy {
    pub async fn check_placement(
        &self,
        journal: &Journal,
        submission: &str,
        workflow: &Workflow,
    ) -> Result<(), Failure> {
        let Some(installation) = &self.placement else {
            return Ok(());
        };
        let cwd = env::current_dir()
            .and_then(|p| p.canonicalize())
            .map_err(|_| unavailable())?;
        let mut context = json!({
            "owner_route": "standalone-ir",
            "conductor_scope": self.scope,
            "runner_placement": installation,
            "runner_platform": env::consts::OS,
            "runner_architecture": env::consts::ARCH,
            "runner_version": env!("CARGO_PKG_VERSION"),
            "engine_digest": engine_digest().map_err(|_| unavailable())?,
            "workspace_path_digest": format!("sha256:{:x}", Sha256::digest(cwd.as_os_str().as_encoded_bytes())),
            "workflow_schema": workflow.ir_version,
            "workflow_digest": format!("sha256:{}", fingerprint(&json!(workflow))?),
            "submission_digest": format!("sha256:{submission}"),
        });
        let target = fingerprint(&context)?;
        let (attempt, prior) = journal.placement_attempt(&target)?;
        context["attempt"] = json!(attempt);
        let intent = fingerprint(&json!([OPERATION, journal.execution_id, context]))?;
        let mut body = json!({"request": {
            "schema_version": 1, "operation": OPERATION,
            "project_id": self.project, "actor_id": self.actor,
            "resource_id": journal.execution_id, "context": context,
            "parameters": {"operation_key":journal.execution_id, "intent_digest":intent},
        }});
        if let Some(id) = &prior {
            body["approval_id"] = json!(id);
            body["evaluation_key"] = json!(fingerprint(&json!([OPERATION, intent, id]))?);
            body["revalidate_approval"] = json!(true);
        }
        let decision: Decision = self
            .client
            .send(Method::POST, "v1/evaluate", Some(body))
            .await
            .ok_or_else(unavailable)?;
        if decision.schema_version != 1 || !valid_id(&decision.decision_id) {
            return Err(unavailable());
        }
        let details = json!({"operation":OPERATION, "decision_id":decision.decision_id,
            "reason":decision.reason, "approval_id":decision.approval_id});
        let (pending, result) = match decision.effect.as_str() {
            "ALLOW" => (None, Ok(())),
            "REQUIRE_APPROVAL" => {
                let id = decision
                    .approval_id
                    .filter(|s| valid_id(s))
                    .ok_or_else(unavailable)?;
                (
                    Some(id),
                    Err(Failure::new(
                        "policy_approval_required",
                        "Review this standalone workflow placement",
                    )
                    .with_details(details)),
                )
            }
            "DENY" => (
                None,
                Err(Failure::new(
                    "policy_denied",
                    "Sentinel denied standalone workflow placement",
                )
                .with_details(details)),
            ),
            _ => return Err(unavailable()),
        };
        journal.record_placement(attempt, target, decision.decision_id, pending)?;
        result
    }
}
