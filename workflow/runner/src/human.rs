//! Durable approval gates for prepared compositions.
use crate::{
    Error, JobState, Result,
    model::now,
    store::{Store, event, get},
    workflow_control::{self, AuthorizedControl},
};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

const MAX_TIMEOUT_MS: u32 = 7 * 24 * 60 * 60 * 1000;
pub(crate) const DESCENDANTS: &str = "WITH RECURSIVE descendants(job_id) AS (
    SELECT id FROM jobs WHERE id=?1
    UNION ALL
    SELECT child_id FROM composition_calls JOIN descendants USING(job_id) WHERE child_id IS NOT NULL
)";

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct WaitRequest {
    prompt: String,
    responder: String,
    timeout_ms: u32,
}

fn identifier(text: &str) -> bool {
    !text.is_empty()
        && text.len() <= 128
        && text.trim() == text
        && !text.chars().any(char::is_control)
}

impl WaitRequest {
    pub fn validate(&self) -> Result<()> {
        if self.prompt.trim().is_empty()
            || self.prompt.len() > 2_000
            || !identifier(&self.responder)
            || !(1..=MAX_TIMEOUT_MS).contains(&self.timeout_ms)
        {
            return Err(Error::new("human_wait", "Invalid human approval request"));
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Decision {
    Approve,
    Reject,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct WaitAnswer {
    pub key: String,
    pub responder: String,
    pub decision: Decision,
    pub comment: Option<String>,
}

#[derive(Clone, Copy, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum WaitState {
    Pending,
    Approved,
    Rejected,
    Expired,
    Cancelled,
}

#[derive(Deserialize, Serialize)]
struct Wait {
    id: String,
    job_id: String,
    call_id: String,
    opened_at: i64,
    expires_at: i64,
    resolved_at: Option<i64>,
    state: WaitState,
    request: WaitRequest,
    answer: Option<WaitAnswer>,
}

fn get_wait(c: &Connection, root: &str, id: &str) -> Result<Wait> {
    let lookup = format!(
        "{DESCENDANTS} SELECT payload FROM human_waits JOIN descendants USING(job_id) WHERE id=?2"
    );
    let payload: String = c
        .query_row(&lookup, params![root, id], |row| row.get(0))
        .optional()?
        .ok_or_else(|| Error::new("not_found", "Unknown approval wait for this workflow"))?;
    Ok(serde_json::from_str(&payload)?)
}

impl WaitAnswer {
    fn validate(&self) -> Result<()> {
        if !identifier(&self.key)
            || !identifier(&self.responder)
            || self
                .comment
                .as_ref()
                .is_some_and(|value| value.len() > 2_000)
        {
            return Err(Error::new("human_wait", "Invalid human approval response"));
        }
        Ok(())
    }

    fn matches_receipt(&self, wait: &Wait) -> Result<bool> {
        if wait.request.responder != self.responder {
            return Err(Error::new(
                "responder",
                "This principal cannot answer the workflow wait",
            ));
        }
        match wait.answer.as_ref() {
            Some(existing) if existing != self => Err(Error::new(
                "conflict",
                "A response was already recorded for this workflow wait",
            )),
            existing => Ok(existing.is_some()),
        }
    }
}

fn closed() -> Error {
    Error::new("wait_closed", "The workflow approval is no longer pending")
}

fn retain_resolution(c: &Connection, wait: &Wait, event_kind: &str) -> Result<()> {
    c.execute(
        "UPDATE human_waits SET status=?,payload=? WHERE id=?",
        params![
            json!(wait.state).as_str(),
            serde_json::to_string(wait)?,
            wait.id
        ],
    )?;
    event(
        c,
        &wait.job_id,
        event_kind,
        &json!({"wait_id":wait.id,"call":wait.call_id,"state":wait.state}),
    )?;
    Ok(())
}

fn resolve_if_closed(c: &Connection, wait: &mut Wait, cancelled: bool, at: i64) -> Result<()> {
    if wait.state == WaitState::Pending {
        if at >= wait.expires_at {
            wait.state = WaitState::Expired;
            wait.resolved_at = Some(wait.expires_at);
            retain_resolution(c, wait, "human_wait_expired")?;
        } else if cancelled {
            wait.state = WaitState::Cancelled;
            wait.resolved_at = Some(at);
            retain_resolution(c, wait, "human_wait_cancelled")?;
        }
    }
    Ok(())
}

pub(crate) fn cancel_pending(c: &Connection, job_id: &str, at: i64) -> Result<()> {
    let sql = format!(
        "{DESCENDANTS} SELECT payload FROM human_waits JOIN descendants USING(job_id) WHERE status='pending'"
    );
    let payloads = c
        .prepare(&sql)?
        .query_map([job_id], |row| row.get::<_, String>(0))?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    for payload in payloads {
        let mut wait = serde_json::from_str(&payload)?;
        resolve_if_closed(c, &mut wait, true, at)?;
    }
    Ok(())
}

pub(crate) fn ancestry_active(c: &Connection, job_id: &str) -> Result<bool> {
    Ok(c.query_row(
        "WITH RECURSIVE ancestors(id) AS (SELECT ?1 UNION ALL
            SELECT job_id FROM composition_calls JOIN ancestors ON child_id=ancestors.id)
         SELECT NOT EXISTS(SELECT 1 FROM jobs JOIN ancestors ON jobs.id=ancestors.id
            WHERE jobs.cancel_requested OR jobs.state NOT IN ('queued','running'))",
        [job_id],
        |row| row.get(0),
    )?)
}

impl Store {
    pub fn human_gate(&self, job_id: &str, call: &str, request: &WaitRequest) -> Result<WaitState> {
        let mut c = self.connection()?;
        let tx = c.transaction()?;
        let job = get(&tx, job_id)?;
        let payload: Option<String> = tx
            .query_row(
                "SELECT payload FROM human_waits WHERE job_id=? AND call_id=?",
                params![job_id, call],
                |row| row.get(0),
            )
            .optional()?;
        let active = job.state == JobState::Running && ancestry_active(&tx, job_id)?;
        let state = if let Some(payload) = payload {
            let mut wait: Wait = serde_json::from_str(&payload)?;
            let recovering = !active && crate::composition::recovery_pending(&tx, job_id)?;
            resolve_if_closed(&tx, &mut wait, !active && !recovering, now())?;
            if recovering {
                WaitState::Pending
            } else if active {
                wait.state
            } else {
                WaitState::Cancelled
            }
        } else if !active {
            WaitState::Cancelled
        } else {
            let opened_at = now();
            let wait = Wait {
                id: format!("WAIT-{}", Uuid::new_v4()),
                job_id: job_id.into(),
                call_id: call.into(),
                opened_at,
                expires_at: opened_at + i64::from(request.timeout_ms),
                resolved_at: None,
                state: WaitState::Pending,
                request: request.clone(),
                answer: None,
            };
            tx.execute(
                "INSERT INTO human_waits (id,job_id,call_id,status,payload) VALUES (?,?,?,'pending',?)",
                params![wait.id, wait.job_id, wait.call_id, serde_json::to_string(&wait)?],
            )?;
            event(
                &tx,
                job_id,
                "human_wait_opened",
                &json!({"wait_id":wait.id,"call":call,"expires_at":wait.expires_at}),
            )?;
            WaitState::Pending
        };
        tx.commit()?;
        Ok(state)
    }

    pub fn human_waits(&self, root: &str, after: i64, limit: usize) -> Result<Value> {
        crate::store::page(after, limit)?;
        let c = self.connection()?;
        get(&c, root)?;
        let sql = format!(
            "{DESCENDANTS} SELECT seq,payload FROM human_waits JOIN descendants USING(job_id)
            WHERE seq>?2 ORDER BY seq LIMIT ?3"
        );
        let mut query = c.prepare(&sql)?;
        let mut rows = query.query(params![root, after, (limit + 1) as i64])?;
        let mut waits = Vec::new();
        let mut next = after;
        while waits.len() < limit {
            let Some(row) = rows.next()? else { break };
            next = row.get(0)?;
            let wait: Wait = serde_json::from_str(&row.get::<_, String>(1)?)?;
            waits.push(json!({"sequence":next,"wait":wait}));
        }
        Ok(json!({"waits":waits,"next_after":next,"has_more":rows.next()?.is_some()}))
    }

    pub(crate) fn human_wait_answer_target(
        &self,
        root: &str,
        submission_key: &str,
        id: &str,
        answer: &WaitAnswer,
    ) -> Result<Value> {
        answer.validate()?;
        let mut c = self.connection()?;
        let tx = c.transaction()?;
        if get(&tx, root)?.submission.key != submission_key {
            return Err(Error::new(
                "owner_conflict",
                "Runner workflow binding changed",
            ));
        }
        let wait = get_wait(&tx, root, id)?;
        let applied = answer.matches_receipt(&wait)?;
        if !applied && (wait.state != WaitState::Pending || now() >= wait.expires_at) {
            return Err(closed());
        }
        if !applied && crate::composition::recovery_pending(&tx, &wait.job_id)? {
            return Err(crate::job_budget::recovery_authorization_required());
        }
        if !applied && !ancestry_active(&tx, &wait.job_id)? {
            return Err(closed());
        }
        Ok(json!({
            "job_id":root,"wait_job_id":wait.job_id,"wait_id":wait.id,
            "expires_at":wait.expires_at,"applied":applied,
        }))
    }

    pub fn answer_human_wait(
        &self,
        root: &str,
        id: &str,
        answer: WaitAnswer,
        permit: Option<&AuthorizedControl>,
    ) -> Result<Value> {
        answer.validate()?;
        let mut c = self.connection()?;
        let tx = c.transaction()?;
        if let Some(replay) = workflow_control::check(&tx, permit)? {
            return Ok(replay);
        }
        let mut wait = get_wait(&tx, root, id)?;
        if answer.matches_receipt(&wait)? {
            return Ok(json!(wait));
        }
        let active = ancestry_active(&tx, &wait.job_id)?;
        let recovering = !active && crate::composition::recovery_pending(&tx, &wait.job_id)?;
        let at = now();
        resolve_if_closed(&tx, &mut wait, !active && !recovering, at)?;
        if wait.state != WaitState::Pending {
            tx.commit()?;
            return Err(closed());
        }
        if recovering {
            return Err(crate::job_budget::recovery_authorization_required());
        }
        wait.state = match answer.decision {
            Decision::Approve => WaitState::Approved,
            Decision::Reject => WaitState::Rejected,
        };
        wait.resolved_at = Some(at);
        wait.answer = Some(answer);
        retain_resolution(&tx, &wait, "human_wait_answered")?;
        let receipt = json!(wait);
        workflow_control::record(&tx, permit, &receipt)?;
        tx.commit()?;
        Ok(receipt)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Submission;

    #[test]
    fn a_protected_ancestor_preserves_a_nested_wait_until_recovery() -> Result<()> {
        let home = tempfile::TempDir::new()?;
        let store = Store::open(&home.path().join("jobs.sqlite3"))?;
        let submission = |key: String| Submission {
            key,
            workflow: json!({}),
            inputs: json!({}),
            metadata: json!({}),
        };
        let parent = submission("protected-parent".into());
        let budget = crate::model::ConductorBudgetMetering {
            home: store.budget_home()?,
            submission_digest: parent.digest()?,
            decision_id: "parent-budget".into(),
            token_meter_required: false,
            recovery_authority: None,
            delegated_recovery: true,
        };
        let (parent, _) = store.submit_with_accounting(
            parent,
            "engine",
            None,
            Some(&budget),
            Default::default(),
            false,
        )?;
        assert_eq!(store.claim()?.unwrap().id, parent.id);
        store.park_composition(&parent.id, &json!({}))?;
        let (child_key, _) = store.reserve_composition_call(&parent.id, "child", None)?;
        assert!(store.composition_child(
            &store.waiting_composition(&parent.id)?,
            "child",
            None,
            submission(child_key),
            "engine",
            None,
            None,
            None,
        )?);
        let child = store.claim()?.unwrap();
        store.park_composition(&child.id, &json!({}))?;
        let request = WaitRequest {
            prompt: "Release the next workflow?".into(),
            responder: "operator".into(),
            timeout_ms: 60_000,
        };
        store.human_gate(&child.id, "next", &request)?;
        let page = store.human_waits(&parent.id, 0, 10)?;
        let wait = &page["waits"][0]["wait"];
        let id = wait["id"].as_str().unwrap();
        let answer = || WaitAnswer {
            key: "review-next".into(),
            responder: "operator".into(),
            decision: Decision::Approve,
            comment: None,
        };

        store.recover(|_| true)?;
        assert!(crate::job_budget::waiting_for_recovery(
            &store.get(&parent.id)?
        ));
        assert!(store.waiting_composition(&child.id)?.recovery_pending);
        store.human_gate(&child.id, "next", &request)?;
        assert_eq!(
            store
                .answer_human_wait(&parent.id, id, answer(), None)
                .unwrap_err()
                .code,
            crate::job_budget::RECOVERY_AUTHORIZATION_REQUIRED,
        );
        assert_eq!(store.human_waits(&parent.id, 0, 10)?, page);

        store.resume(&parent.id, None, None)?;
        let receipt = store.answer_human_wait(&parent.id, id, answer(), None)?;
        assert_eq!(receipt["id"], wait["id"]);
        assert_eq!(receipt["expires_at"], wait["expires_at"]);
        assert_eq!(receipt["state"], "approved");
        assert_eq!(
            store.answer_human_wait(&parent.id, id, answer(), None)?,
            receipt
        );
        Ok(())
    }

    #[test]
    fn cancellation_and_expiry_have_one_durable_winner_at_the_deadline() {
        for (offset, expected_state, expected_event) in [
            (-1, "cancelled", "human_wait_cancelled"),
            (0, "expired", "human_wait_expired"),
        ] {
            let home = tempfile::TempDir::new().unwrap();
            let store = Store::open(&home.path().join("jobs.sqlite3")).unwrap();
            let (job, _) = store
                .submit(
                    Submission {
                        key: "approval-deadline".into(),
                        workflow: json!({"ir_version":"0.1","inputs":{},"outputs":{},"body":{"kind":"sequence","steps":[]}}),
                        inputs: json!({}),
                        metadata: json!({}),
                    },
                    "engine",
                )
                .unwrap();
            assert_eq!(store.claim().unwrap().unwrap().id, job.id);
            store.park_composition(&job.id, &json!({})).unwrap();
            store
                .human_gate(
                    &job.id,
                    "next",
                    &WaitRequest {
                        prompt: "Release the child?".into(),
                        responder: "operator".into(),
                        timeout_ms: 60_000,
                    },
                )
                .unwrap();

            let page = store.human_waits(&job.id, 0, 10).unwrap();
            let opened = &page["waits"][0]["wait"];
            let deadline = opened["expires_at"].as_i64().unwrap();
            let at = deadline + offset;
            {
                let mut connection = store.connection().unwrap();
                let transaction = connection.transaction().unwrap();
                cancel_pending(&transaction, &job.id, at).unwrap();
                cancel_pending(&transaction, &job.id, deadline + 1).unwrap();
                transaction.commit().unwrap();
            }
            let approval = store.answer_human_wait(
                &job.id,
                opened["id"].as_str().unwrap(),
                WaitAnswer {
                    key: "late-approval".into(),
                    responder: "operator".into(),
                    decision: Decision::Approve,
                    comment: None,
                },
                None,
            );
            assert_eq!(approval.unwrap_err().code, "wait_closed");
            let closed = store.human_waits(&job.id, 0, 10).unwrap()["waits"][0]["wait"].clone();
            assert_eq!(closed["state"], expected_state);
            assert_eq!(closed["resolved_at"], at);
            assert_eq!(closed["answer"], Value::Null);
            let resolutions: Vec<_> = store
                .events(&job.id, 0, 100)
                .unwrap()
                .events
                .into_iter()
                .map(|e| e.kind)
                .filter(|kind| {
                    matches!(
                        kind.as_str(),
                        "human_wait_cancelled" | "human_wait_expired" | "human_wait_answered"
                    )
                })
                .collect();
            assert_eq!(resolutions, [expected_event]);
        }
    }
}
