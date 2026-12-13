//! Durable approval gates for prepared compositions.
use crate::{
    Error, JobState, Result,
    model::now,
    store::{Store, event, get},
};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

const MAX_TIMEOUT_MS: u32 = 7 * 24 * 60 * 60 * 1000;
const DESCENDANTS: &str = "WITH RECURSIVE descendants(job_id) AS (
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
            resolve_if_closed(&tx, &mut wait, !active, now())?;
            if active {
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

    pub fn answer_human_wait(&self, root: &str, id: &str, answer: WaitAnswer) -> Result<Value> {
        if !identifier(&answer.key)
            || !identifier(&answer.responder)
            || answer
                .comment
                .as_ref()
                .is_some_and(|value| value.len() > 2_000)
        {
            return Err(Error::new("human_wait", "Invalid human approval response"));
        }
        let mut c = self.connection()?;
        let tx = c.transaction()?;
        let lookup = format!(
            "{DESCENDANTS} SELECT payload FROM human_waits JOIN descendants USING(job_id) WHERE id=?2"
        );
        let payload: String = tx
            .query_row(&lookup, params![root, id], |row| row.get::<_, String>(0))
            .optional()?
            .ok_or_else(|| Error::new("not_found", "Unknown approval wait for this workflow"))?;
        let mut wait: Wait = serde_json::from_str(&payload)?;
        if wait.request.responder != answer.responder {
            return Err(Error::new(
                "responder",
                "This principal cannot answer the workflow wait",
            ));
        }
        if let Some(existing) = &wait.answer {
            return if existing == &answer {
                Ok(json!(wait))
            } else {
                Err(Error::new(
                    "conflict",
                    "A response was already recorded for this workflow wait",
                ))
            };
        }
        let active = ancestry_active(&tx, &wait.job_id)?;
        let at = now();
        resolve_if_closed(&tx, &mut wait, !active, at)?;
        if wait.state != WaitState::Pending {
            tx.commit()?;
            return Err(Error::new(
                "wait_closed",
                "The workflow approval is no longer pending",
            ));
        }
        wait.state = match answer.decision {
            Decision::Approve => WaitState::Approved,
            Decision::Reject => WaitState::Rejected,
        };
        wait.resolved_at = Some(at);
        wait.answer = Some(answer);
        retain_resolution(&tx, &wait, "human_wait_answered")?;
        tx.commit()?;
        Ok(json!(wait))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Submission;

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
