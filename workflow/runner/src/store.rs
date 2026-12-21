use crate::workflow_control::{self, AuthorizedControl};
use crate::{Error, Result, model::*};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use std::{
    path::Path,
    sync::{Mutex, MutexGuard},
    time::Duration,
};
use uuid::Uuid;

pub(crate) struct Store {
    pub(crate) connection: Mutex<Connection>,
}

#[expect(
    clippy::large_enum_variant,
    reason = "Keep the owned job or placement inline on the dispatch path"
)]
pub(crate) enum Claim {
    Ready(Job),
    CheckChildBudget { id: String, sequence: i64 },
}

pub(crate) struct DispatchReviewUpdate {
    pub job_id: String,
    pub plan_revision: i64,
    pub dispatch_generation: i64,
    pub settled: bool,
    pub workflow_digest: Option<String>,
}

#[derive(serde::Deserialize, PartialEq, Eq, serde::Serialize)]
pub(crate) struct ContinuationReviewClosure {
    pub parent_job_id: String,
    pub continuation_id: String,
}

impl Store {
    pub fn open(path: &Path) -> Result<Self> {
        let mut c = Connection::open(path)?;
        c.busy_timeout(Duration::from_secs(5))?;
        c.execute_batch(
            "PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON;",
        )?;
        let version: i64 = c.pragma_query_value(None, "user_version", |r| r.get(0))?;
        if version > 26 {
            return Err(Error::new(
                "storage_version",
                "Database was created by a newer Runner",
            ));
        }
        if version == 0 {
            let tx = c.transaction()?;
            tx.execute_batch(
                "CREATE TABLE jobs (
                seq INTEGER PRIMARY KEY AUTOINCREMENT,
                id TEXT NOT NULL UNIQUE, submission_key TEXT NOT NULL UNIQUE,
                request_digest TEXT NOT NULL, state TEXT NOT NULL,
                created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL,
                cancel_requested INTEGER NOT NULL, payload TEXT NOT NULL
            );
            CREATE INDEX jobs_queue ON jobs(state, seq);
            CREATE TABLE events (
                seq INTEGER PRIMARY KEY AUTOINCREMENT,
                job_id TEXT NOT NULL REFERENCES jobs(id),
                recorded_at INTEGER NOT NULL, kind TEXT NOT NULL, data TEXT NOT NULL
            );
            CREATE INDEX events_job ON events(job_id, seq);
            PRAGMA user_version=1;",
            )?;
            tx.commit()?;
        }
        let tx = c.transaction()?;
        tx.execute_batch("CREATE TABLE IF NOT EXISTS checkpoints (job_id TEXT PRIMARY KEY REFERENCES jobs(id), data TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS cancelled_submissions (submission_key TEXT PRIMARY KEY, cancelled_at INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS execution_plans (job_id TEXT PRIMARY KEY REFERENCES jobs(id), revision INTEGER NOT NULL,
                workflow TEXT NOT NULL, authoring TEXT, phase TEXT NOT NULL, held INTEGER NOT NULL, engine_digest TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS plan_revisions (job_id TEXT NOT NULL REFERENCES jobs(id), revision INTEGER NOT NULL,
                amendment_key TEXT NOT NULL, request_digest TEXT NOT NULL, workflow TEXT NOT NULL, authoring TEXT, created_at INTEGER NOT NULL,
                PRIMARY KEY(job_id, revision), UNIQUE(job_id, amendment_key));
            CREATE TABLE IF NOT EXISTS operation_runs (job_id TEXT NOT NULL REFERENCES jobs(id), invocation TEXT NOT NULL,
                group_id TEXT NOT NULL, revision INTEGER NOT NULL, definition TEXT NOT NULL, state TEXT NOT NULL, request TEXT,
                PRIMARY KEY(job_id, invocation));
            CREATE TABLE IF NOT EXISTS runner_chat_dispatches (job_id TEXT NOT NULL, invocation TEXT NOT NULL,
                generation INTEGER, PRIMARY KEY(job_id, invocation),
                FOREIGN KEY(job_id, invocation) REFERENCES operation_runs(job_id, invocation));
            CREATE TABLE IF NOT EXISTS runner_legacy_graph_chat_dispatches (
                job_id TEXT NOT NULL REFERENCES jobs(id), invocation TEXT NOT NULL,
                PRIMARY KEY(job_id, invocation));
            CREATE TABLE IF NOT EXISTS runner_publication_dispatches (
                job_id TEXT PRIMARY KEY REFERENCES jobs(id) NOT NULL, invocation TEXT NOT NULL, generation INTEGER);
            CREATE TABLE IF NOT EXISTS retired_operations (job_id TEXT NOT NULL REFERENCES jobs(id), invocation TEXT NOT NULL,
                PRIMARY KEY(job_id, invocation));
            CREATE TABLE IF NOT EXISTS pending_adoptions (job_id TEXT PRIMARY KEY REFERENCES jobs(id), request TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS continuations (id TEXT PRIMARY KEY, parent_id TEXT NOT NULL REFERENCES jobs(id),
                registration_key TEXT NOT NULL, request_digest TEXT NOT NULL, target TEXT NOT NULL, input_map TEXT NOT NULL,
                engine_digest TEXT NOT NULL, state TEXT NOT NULL, child_id TEXT REFERENCES jobs(id), error TEXT, created_at INTEGER NOT NULL,
                UNIQUE(parent_id, registration_key));
            CREATE TABLE IF NOT EXISTS composition_jobs (job_id TEXT PRIMARY KEY REFERENCES jobs(id),
                body TEXT NOT NULL, next_call INTEGER NOT NULL, aliases TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS composition_calls (job_id TEXT NOT NULL REFERENCES composition_jobs(job_id),
                call_id TEXT NOT NULL, submission_key TEXT NOT NULL UNIQUE,
                child_id TEXT UNIQUE REFERENCES jobs(id), PRIMARY KEY(job_id, call_id));
            CREATE TABLE IF NOT EXISTS composition_iteration_faults (job_id TEXT NOT NULL REFERENCES composition_jobs(job_id),
                call_id TEXT NOT NULL, fault TEXT NOT NULL, PRIMARY KEY(job_id, call_id));
            CREATE TABLE IF NOT EXISTS human_waits (seq INTEGER PRIMARY KEY, id TEXT NOT NULL UNIQUE,
                job_id TEXT NOT NULL REFERENCES composition_jobs(job_id), call_id TEXT NOT NULL,
                status TEXT NOT NULL, payload TEXT NOT NULL, UNIQUE(job_id, call_id));
            CREATE TABLE IF NOT EXISTS job_control_receipts (
                operation_id TEXT PRIMARY KEY, job_id TEXT NOT NULL REFERENCES jobs(id), receipt TEXT NOT NULL);
            CREATE INDEX IF NOT EXISTS job_control_receipts_by_job ON job_control_receipts(job_id);
            CREATE TABLE IF NOT EXISTS runner_admission_policy (
                singleton INTEGER PRIMARY KEY CHECK(singleton=1), identity TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS runner_definition_registry (
                singleton INTEGER PRIMARY KEY CHECK(singleton=1), identity TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS runner_saved_workflow_registry (
                singleton INTEGER PRIMARY KEY CHECK(singleton=1), identity TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS runner_registered_compositions (
                job_id TEXT PRIMARY KEY NOT NULL REFERENCES jobs(id), request_digest TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS runner_admission_approvals (
                identity TEXT PRIMARY KEY NOT NULL, approval_id TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS runner_effect_admissions (
                effect_key TEXT PRIMARY KEY NOT NULL, job_id TEXT NOT NULL REFERENCES jobs(id),
                intent TEXT NOT NULL, decision_id TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS runner_job_budgets (
                job_id TEXT PRIMARY KEY NOT NULL REFERENCES jobs(id), request TEXT NOT NULL,
                inflight TEXT, approval_id TEXT, decision_id TEXT UNIQUE,
                heartbeat_at INTEGER NOT NULL DEFAULT 0, closed INTEGER NOT NULL DEFAULT 0);
            CREATE TABLE IF NOT EXISTS runner_budget_home (
                singleton INTEGER PRIMARY KEY CHECK(singleton=1), id TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS conductor_job_metering (
                job_id TEXT PRIMARY KEY NOT NULL REFERENCES jobs(id),
                decision_id TEXT NOT NULL UNIQUE, binding TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS runner_token_meter_required (
                job_id TEXT PRIMARY KEY NOT NULL REFERENCES jobs(id));
            CREATE TABLE IF NOT EXISTS runner_budget_recovery_required (
                job_id TEXT PRIMARY KEY NOT NULL REFERENCES jobs(id));
            CREATE TABLE IF NOT EXISTS runner_chat_deadlines (
                job_id TEXT PRIMARY KEY NOT NULL REFERENCES jobs(id), deadline_at INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS conductor_chat_budget_authorities (
                job_id TEXT PRIMARY KEY NOT NULL REFERENCES conductor_job_metering(job_id),
                authority TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS conductor_chat_budget_grants (
                job_id TEXT PRIMARY KEY NOT NULL REFERENCES conductor_job_metering(job_id),
                origin TEXT NOT NULL, token TEXT NOT NULL);
            DROP INDEX IF EXISTS runner_legacy_active_root_budgets;
            CREATE INDEX IF NOT EXISTS runner_legacy_active_budgets ON runner_job_budgets(job_id)
                WHERE closed=0 AND decision_id IS NOT NULL
                  AND json_extract(request,'$.operation') IN ('job.run','runner.child.run')
                  AND json_extract(request,'$.context.runner_budget_home') IS NULL;
            CREATE TABLE IF NOT EXISTS runner_workflow_controls (
                control_key TEXT PRIMARY KEY, request_digest TEXT NOT NULL,
                evidence TEXT NOT NULL, receipt TEXT);
            ")?;
        if version < 10 {
            let has_effects: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM pragma_table_info('runner_admission_policy') WHERE name='effects')",
                [], |row| row.get(0),
            )?;
            if !has_effects {
                tx.execute_batch("ALTER TABLE runner_admission_policy ADD COLUMN effects INTEGER NOT NULL DEFAULT 0 CHECK(effects IN (0,1));")?;
            }
        }
        if version < 11 {
            let has_budgets: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM pragma_table_info('runner_admission_policy') WHERE name='child_budgets')",
                [], |row| row.get(0),
            )?;
            if !has_budgets {
                tx.execute_batch("ALTER TABLE runner_admission_policy ADD COLUMN child_budgets INTEGER NOT NULL DEFAULT 0 CHECK(child_budgets IN (0,1));")?;
            }
        }
        if version < 13 {
            let legacy: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='runner_child_budgets' AND type='table')",
                [], |row| row.get(0),
            )?;
            if legacy {
                tx.execute_batch(
                    "INSERT INTO runner_job_budgets(job_id,request,inflight,approval_id,decision_id,heartbeat_at,closed)
                     SELECT job_id,request,inflight,approval_id,decision_id,heartbeat_at,closed FROM runner_child_budgets;
                     DROP TABLE runner_child_budgets;",
                )?;
            }
            let has_root_authority: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM pragma_table_info('runner_admission_policy') WHERE name='root_budget_authority')",
                [], |row| row.get(0),
            )?;
            if !has_root_authority {
                tx.execute_batch(
                    "ALTER TABLE runner_admission_policy ADD COLUMN root_budget_authority TEXT;",
                )?;
            }
            tx.pragma_update(None, "user_version", 13)?;
        }
        if version < 14 {
            let has_controls: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM pragma_table_info('runner_admission_policy') WHERE name='workflow_control_authority')",
                [], |row| row.get(0),
            )?;
            if !has_controls {
                tx.execute_batch("ALTER TABLE runner_admission_policy ADD COLUMN workflow_control_authority TEXT;")?;
            }
            tx.pragma_update(None, "user_version", 14)?;
        }
        if version < 15 {
            tx.execute_batch(
                "CREATE TABLE IF NOT EXISTS runner_workflow_access (
                 singleton INTEGER PRIMARY KEY CHECK(singleton=1),
                 authority TEXT NOT NULL, home TEXT NOT NULL);",
            )?;
            tx.pragma_update(None, "user_version", 15)?;
        }
        if version < 16 {
            let has_queue: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM pragma_table_info('runner_job_budgets') WHERE name='queue_ticket')",
                [], |row| row.get(0),
            )?;
            if !has_queue {
                tx.execute_batch("ALTER TABLE runner_job_budgets ADD COLUMN queue_ticket TEXT;")?;
            }
            tx.pragma_update(None, "user_version", 16)?;
        }
        if version < 17 {
            let has_placement: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM pragma_table_info('runner_admission_policy') WHERE name='placement')",
                [], |row| row.get(0),
            )?;
            if !has_placement {
                tx.execute_batch("ALTER TABLE runner_admission_policy ADD COLUMN placement INTEGER NOT NULL DEFAULT 0 CHECK(placement IN (0,1));")?;
            }
            tx.pragma_update(None, "user_version", 17)?;
        }
        if version < 18 {
            // Reconcile retained Runner budgets before allowing a newly claimed chat effect.
            tx.execute(
                "UPDATE runner_job_budgets SET heartbeat_at=0 WHERE closed=0 AND decision_id IS NOT NULL",
                [],
            )?;
            tx.pragma_update(None, "user_version", 18)?;
        }
        if version < 20 {
            tx.pragma_update(None, "user_version", 20)?;
        }
        if version < 21 {
            tx.execute_batch(
                "CREATE TABLE IF NOT EXISTS runner_dispatch_review_jobs (
                    job_id TEXT PRIMARY KEY NOT NULL REFERENCES jobs(id)
                );",
            )?;
            tx.execute(
                "INSERT OR IGNORE INTO runner_dispatch_review_jobs(job_id)
                 SELECT job_id FROM events WHERE kind='policy_approval_required'
                 AND json_extract(data,'$.operation') IN (?,?,?,?,?,?,?,?)",
                crate::admission::DISPATCH_REVIEW_OPERATIONS,
            )?;
            tx.pragma_update(None, "user_version", 21)?;
        }
        if version < 22 {
            let has_dispatch_floor: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM pragma_table_info('runner_dispatch_review_jobs')
                 WHERE name='reported_revision')",
                [],
                |row| row.get(0),
            )?;
            if !has_dispatch_floor {
                tx.execute_batch(
                    "ALTER TABLE runner_dispatch_review_jobs ADD COLUMN reported_revision INTEGER NOT NULL DEFAULT 1;
                     ALTER TABLE runner_dispatch_review_jobs ADD COLUMN reported_generation INTEGER NOT NULL DEFAULT 0;",
                )?;
            }
            tx.execute_batch(
                "CREATE INDEX IF NOT EXISTS dispatch_hold_events ON events(job_id, seq)
                 WHERE kind='dispatch_held';",
            )?;
            tx.pragma_update(None, "user_version", 22)?;
        }
        if version < 23 {
            tx.execute(
                "UPDATE runner_dispatch_review_jobs SET reported_revision=0",
                [],
            )?;
            tx.pragma_update(None, "user_version", 23)?;
        }
        if version < 24 {
            let has_review_state: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM pragma_table_info('runner_workflow_controls')
                 WHERE name='review_state')",
                [],
                |row| row.get(0),
            )?;
            if !has_review_state {
                tx.execute_batch(
                    "ALTER TABLE runner_workflow_controls ADD COLUMN review_state TEXT NOT NULL
                     DEFAULT 'watching' CHECK(review_state IN ('watching','closing','closed','unmanaged'));",
                )?;
            }
            tx.execute_batch(
                "CREATE INDEX IF NOT EXISTS pending_runner_control_reviews
                 ON runner_workflow_controls(control_key)
                 WHERE receipt IS NULL AND review_state IN ('watching','closing');",
            )?;
            tx.pragma_update(None, "user_version", 24)?;
        }
        if version < 25 {
            tx.execute_batch(
                "CREATE TABLE IF NOT EXISTS runner_continuation_review_jobs (
                    continuation_id TEXT PRIMARY KEY NOT NULL REFERENCES continuations(id)
                 );
                 INSERT OR IGNORE INTO runner_dispatch_review_jobs(job_id,reported_revision)
                 SELECT job_id,0 FROM events WHERE kind='policy_approval_required'
                    AND json_extract(data,'$.operation')='runner.subworkflow.admit';
                 UPDATE runner_dispatch_review_jobs SET reported_generation=0
                 WHERE job_id IN (SELECT job_id FROM events WHERE kind='policy_approval_required'
                    AND json_extract(data,'$.operation')='runner.subworkflow.admit');
                 INSERT OR IGNORE INTO runner_continuation_review_jobs(continuation_id)
                 SELECT c.id FROM continuations c WHERE EXISTS (
                    SELECT 1 FROM events e WHERE e.job_id=c.parent_id AND e.kind='policy_approval_required'
                    AND json_extract(e.data,'$.operation')='runner.continuation.admit'
                    AND json_extract(e.data,'$.submission_key')=json_extract(c.target,'$.key')
                 );",
            )?;
            tx.pragma_update(None, "user_version", 25)?;
        }
        if version < 26 {
            tx.execute_batch(
                "CREATE TABLE IF NOT EXISTS runner_pending_publications (
                job_id TEXT PRIMARY KEY NOT NULL REFERENCES jobs(id), invocation TEXT NOT NULL,
                operation TEXT NOT NULL, request TEXT NOT NULL);",
            )?;
            tx.pragma_update(None, "user_version", 26)?;
        }
        tx.execute_batch(
            "CREATE INDEX IF NOT EXISTS runner_applied_control_requests
             ON runner_workflow_controls(request_digest) WHERE receipt IS NOT NULL;",
        )?;
        tx.commit()?;
        Ok(Self {
            connection: Mutex::new(c),
        })
    }

    pub(crate) fn connection(&self) -> Result<MutexGuard<'_, Connection>> {
        self.connection
            .lock()
            .map_err(|_| Error::new("storage", "Database lock poisoned"))
    }

    pub(crate) fn track_dispatch_reviews(&self, id: &str) -> Result<()> {
        let c = self.connection()?;
        c.execute(
            "INSERT OR IGNORE INTO runner_dispatch_review_jobs(job_id,reported_revision)
             SELECT id,0 FROM jobs WHERE id=? AND state IN ('queued','running','uncertain')",
            [id],
        )?;
        let open = c.query_row(
            "SELECT EXISTS(SELECT 1 FROM jobs WHERE id=? AND state IN ('queued','running','uncertain'))",
            [id],
            |row| row.get::<_, bool>(0),
        )?;
        if !open {
            return Err(Error::new(
                "cancelled",
                "Runner finished the job before dispatch review",
            ));
        }
        Ok(())
    }

    pub(crate) fn track_continuation_review(&self, id: &str) -> Result<()> {
        let c = self.connection()?;
        c.execute(
            "INSERT OR IGNORE INTO runner_continuation_review_jobs(continuation_id)
             SELECT id FROM continuations WHERE id=? AND state='ready'",
            [id],
        )?;
        let ready = c.query_row(
            "SELECT EXISTS(SELECT 1 FROM continuations WHERE id=? AND state='ready')",
            [id],
            |row| row.get::<_, bool>(0),
        )?;
        if !ready {
            return Err(Error::new(
                "cancelled",
                "Runner closed the continuation before review",
            ));
        }
        Ok(())
    }

    pub(crate) fn closed_continuation_reviews(
        &self,
        after: &str,
    ) -> Result<Vec<ContinuationReviewClosure>> {
        let c = self.connection()?;
        let mut statement = c.prepare(
            "SELECT c.parent_id, c.id FROM runner_continuation_review_jobs r
             JOIN continuations c ON c.id=r.continuation_id
             WHERE r.continuation_id>? AND c.state IN ('cancelled','blocked','submitted','skipped')
             ORDER BY r.continuation_id LIMIT 50",
        )?;
        let rows = statement.query_map([after], |row| {
            Ok(ContinuationReviewClosure {
                parent_job_id: row.get(0)?,
                continuation_id: row.get(1)?,
            })
        })?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    pub(crate) fn report_continuation_review_closed(&self, id: &str) -> Result<()> {
        self.connection()?.execute(
            "DELETE FROM runner_continuation_review_jobs WHERE continuation_id=?",
            [id],
        )?;
        Ok(())
    }

    pub(crate) fn dispatch_review_updates(&self, after: &str) -> Result<Vec<DispatchReviewUpdate>> {
        let c = self.connection()?;
        let mut statement = c.prepare(
            "WITH candidates AS (
                SELECT r.job_id, COALESCE(p.revision,0) AS revision,
                       COALESCE((SELECT MAX(seq) FROM events
                                 WHERE job_id=r.job_id AND kind='dispatch_held'),0) AS generation,
                       j.state IN ('completed','failed','cancelled','blocked') AS settled,
                       r.reported_revision, r.reported_generation, p.workflow
                FROM runner_dispatch_review_jobs r JOIN jobs j ON j.id=r.job_id
                LEFT JOIN execution_plans p ON p.job_id=r.job_id
                WHERE r.job_id>?
             )
             SELECT job_id, revision, generation, settled,
                    CASE WHEN NOT settled AND revision>reported_revision THEN workflow END
             FROM candidates
             WHERE settled OR revision>reported_revision OR generation>reported_generation
             ORDER BY job_id LIMIT 50",
        )?;
        let jobs = statement.query_map([after], |row| {
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get::<_, Option<String>>(4)?,
            ))
        })?;
        jobs.map(|row| {
            let (job_id, plan_revision, dispatch_generation, settled, workflow) = row?;
            let workflow_digest = workflow
                .map(|source| digest(&serde_json::from_str::<Value>(&source)?))
                .transpose()?;
            Ok(DispatchReviewUpdate {
                job_id,
                plan_revision,
                dispatch_generation,
                settled,
                workflow_digest,
            })
        })
        .collect()
    }

    pub(crate) fn report_dispatch_review_update(
        &self,
        update: &DispatchReviewUpdate,
    ) -> Result<()> {
        let c = self.connection()?;
        if update.settled {
            c.execute(
                "DELETE FROM runner_dispatch_review_jobs WHERE job_id=?",
                [&update.job_id],
            )?;
        } else {
            c.execute(
                "UPDATE runner_dispatch_review_jobs
                 SET reported_revision=MAX(reported_revision, ?2),
                     reported_generation=MAX(reported_generation, ?3)
                 WHERE job_id=?1",
                params![
                    update.job_id,
                    update.plan_revision,
                    update.dispatch_generation
                ],
            )?;
        }
        Ok(())
    }

    pub(crate) fn admission_lineage(&self, parent: &str) -> Result<Value> {
        let connection = self.connection()?;
        let (root, depth, descendants, active): (String, i64, i64, i64) = connection.query_row(
            "WITH RECURSIVE
                edges(parent, child) AS (
                    SELECT job_id, child_id FROM composition_calls WHERE child_id IS NOT NULL
                    UNION ALL
                    SELECT parent_id, child_id FROM continuations WHERE child_id IS NOT NULL
                ),
                ancestry(id, depth) AS (
                    SELECT ?1, 1
                    UNION ALL
                    SELECT edges.parent, ancestry.depth + 1 FROM edges JOIN ancestry ON edges.child = ancestry.id
                ),
                root AS (SELECT id, depth FROM ancestry ORDER BY depth DESC LIMIT 1),
                descendants(id) AS (
                    SELECT edges.child FROM edges JOIN root ON edges.parent = root.id
                    UNION ALL
                    SELECT edges.child FROM edges JOIN descendants ON edges.parent = descendants.id
                )
            SELECT root.id, root.depth,
                   (SELECT COUNT(*) FROM descendants),
                   (SELECT COUNT(*) FROM descendants JOIN jobs USING (id) WHERE jobs.state IN ('queued','running','uncertain'))
            FROM root",
            [parent],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )?;
        Ok(
            json!({"root_job_id":root,"child_depth":depth,"admitted_descendants":descendants,"active_descendants":active}),
        )
    }

    pub fn existing(&self, key: &str, digest: &str) -> Result<Option<Job>> {
        existing(&*self.connection()?, key, digest)
    }

    pub fn lookup(&self, key: &str) -> Result<Option<Job>> {
        let connection = self.connection()?;
        let id: Option<String> = connection
            .query_row("SELECT id FROM jobs WHERE submission_key=?", [key], |row| {
                row.get(0)
            })
            .optional()?;
        id.map(|id| get(&connection, &id)).transpose()
    }

    #[cfg(test)]
    pub fn submit(&self, submission: Submission, engine_digest: &str) -> Result<(Job, bool)> {
        self.submit_with_budget(submission, engine_digest, None)
    }

    #[cfg(test)]
    pub fn submit_with_budget(
        &self,
        submission: Submission,
        engine_digest: &str,
        budget: Option<&Value>,
    ) -> Result<(Job, bool)> {
        self.submit_with_accounting(
            submission,
            engine_digest,
            budget,
            None,
            Default::default(),
            false,
        )
    }

    pub(crate) fn submit_with_accounting(
        &self,
        submission: Submission,
        engine_digest: &str,
        budget: Option<&Value>,
        metering: Option<&ConductorBudgetMetering>,
        chat_admission: ConductorChatAdmission<'_>,
        registry_checked: bool,
    ) -> Result<(Job, bool)> {
        let request_digest = submission.digest()?;
        let mut c = self.connection()?;
        let tx = c.transaction()?;
        if let Some(job) = existing(&tx, &submission.key, &request_digest)? {
            if let Some(metering) = metering {
                crate::job_budget::verify_conductor_metering(&tx, &job.id, metering)?;
            }
            crate::job_budget::retain_conductor_chat_admission(&tx, &job.id, chat_admission)?;
            tx.commit()?;
            return Ok((job, true));
        }
        let job = insert_job(&tx, submission, &request_digest, engine_digest)?;
        crate::definition_registry::retain_registered_composition(&tx, &job, registry_checked)?;
        if let Some(budget) = budget {
            crate::job_budget::attach(&tx, &job, budget)?;
        }
        if let Some(metering) = metering {
            crate::job_budget::attach_conductor_metering(&tx, &job.id, metering)?;
        }
        crate::job_budget::retain_conductor_chat_admission(&tx, &job.id, chat_admission)?;
        tx.commit()?;
        Ok((job, false))
    }

    pub(crate) fn verify_conductor_metering(
        &self,
        job: &str,
        binding: &ConductorBudgetMetering,
        chat_admission: ConductorChatAdmission<'_>,
    ) -> Result<()> {
        let mut connection = self.connection()?;
        let tx = connection.transaction()?;
        crate::job_budget::verify_conductor_metering(&tx, job, binding)?;
        crate::job_budget::retain_conductor_chat_admission(&tx, job, chat_admission)?;
        tx.commit()?;
        Ok(())
    }

    pub fn get(&self, id: &str) -> Result<Job> {
        get(&*self.connection()?, id)
    }

    pub fn result(&self, id: &str) -> Result<Value> {
        let mut c = self.connection()?;
        let tx = c.transaction()?;
        let job = get(&tx, id)?;
        let sequence: i64 = tx.query_row(
            "SELECT COALESCE(MAX(seq),0) FROM events WHERE job_id=?",
            [id],
            |row| row.get(0),
        )?;
        tx.commit()?;
        let mut result = json!({"id":id,"state":job.state,"result":job.result,"error":job.error,
            "status_sequence":sequence,"attempt_id":job.attempt_id});
        if let Some(sequence) = job.control_sequence {
            result["control_sequence"] = json!(sequence);
        }
        Ok(result)
    }

    pub fn list(&self, after: i64, limit: usize) -> Result<Vec<JobSummary>> {
        page(after, limit)?;
        let c = self.connection()?;
        let mut statement = c.prepare("SELECT seq,id,submission_key,state,created_at,updated_at,cancel_requested FROM jobs WHERE seq>?1 ORDER BY seq LIMIT ?2")?;
        let rows = statement.query_map(params![after, limit as i64], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, i64>(4)?,
                r.get::<_, i64>(5)?,
                r.get::<_, bool>(6)?,
            ))
        })?;
        rows.map(|r| {
            let (sequence, id, key, state, created_at, updated_at, cancel_requested) = r?;
            Ok(JobSummary {
                sequence,
                id,
                key,
                state: serde_json::from_value(json!(state))?,
                created_at,
                updated_at,
                cancel_requested,
            })
        })
        .collect()
    }

    #[cfg(test)]
    pub fn claim(&self) -> Result<Option<Job>> {
        match self.claim_next(0, None, false)? {
            Some(Claim::Ready(job)) => Ok(Some(job)),
            Some(Claim::CheckChildBudget { .. }) => unreachable!(),
            None => Ok(None),
        }
    }

    pub(crate) fn claim_next(
        &self,
        after: i64,
        checked_child: Option<(&str, Option<&Error>)>,
        check_child_budgets: bool,
    ) -> Result<Option<Claim>> {
        let mut c = self.connection()?;
        let tx = c.transaction()?;
        loop {
            let candidate: Option<(String, i64, bool, bool)> = tx
            .query_row(
                "WITH RECURSIVE awaiting_recovery(id) AS (
                 SELECT id FROM jobs WHERE state='uncertain' AND cancel_requested=0
                    AND json_extract(payload,'$.error.code')=?2
                 UNION
                 SELECT child_id FROM composition_calls JOIN awaiting_recovery ON job_id=id
                    WHERE child_id IS NOT NULL
                 )
                 SELECT j.id,j.seq,b.job_id IS NOT NULL,child.child_id IS NOT NULL FROM jobs j
                 LEFT JOIN execution_plans p ON p.job_id=j.id
                 LEFT JOIN runner_job_budgets b ON b.job_id=j.id
                 LEFT JOIN composition_calls child ON child.child_id=j.id
                 WHERE j.state='queued' AND NOT EXISTS(SELECT 1 FROM pending_adoptions a WHERE a.job_id=j.id)
                 AND j.seq>?3 AND (?4 IS NULL OR j.id=?4)
                 AND (b.job_id IS NULL OR (b.decision_id IS NOT NULL AND b.closed=0 AND b.heartbeat_at>?1))
                 AND (j.cancel_requested=1 OR j.id NOT IN (SELECT id FROM awaiting_recovery))
                 AND (COALESCE(p.held,0)=0 OR j.cancel_requested=1 OR json_extract(j.payload,'$.attempt_id') IS NOT NULL) ORDER BY j.seq LIMIT 1",
                params![now(), crate::job_budget::RECOVERY_AUTHORIZATION_REQUIRED, after,
                    checked_child.map(|(id, _)| id)],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .optional()?;
            let Some((id, sequence, budgeted, subworkflow)) = candidate else {
                tx.commit()?;
                return Ok(None);
            };
            let mut job = get(&tx, &id)?;
            if job.attempt_id.is_none() && !job.cancel_requested {
                if (budgeted || subworkflow) && !crate::human::ancestry_active(&tx, &id)? {
                    job.cancel_requested = true;
                    settle(&tx, &mut job, JobState::Cancelled, None, None)?;
                    continue;
                }
                match crate::job_budget::check_workflow_deadline(&tx, &id, "job dispatch") {
                    Ok(()) => (),
                    Err(error) if error.code == crate::job_budget::DEADLINE_EXCEEDED => {
                        settle(&tx, &mut job, JobState::Blocked, None, Some(json!(error)))?;
                        continue;
                    }
                    Err(error) => return Err(error),
                }
                if subworkflow && check_child_budgets {
                    match checked_child {
                        None => {
                            tx.commit()?;
                            return Ok(Some(Claim::CheckChildBudget { id, sequence }));
                        }
                        Some((_, Some(error))) => {
                            settle(&tx, &mut job, JobState::Blocked, None, Some(json!(error)))?;
                            continue;
                        }
                        Some((_, None)) => (),
                    }
                }
            }
            job.state = JobState::Running;
            job.attempt_id = Some(format!("ATT-{}", Uuid::new_v4()));
            job.updated_at = now();
            save(&tx, &job)?;
            event(&tx, &id, "running", &json!({"attempt_id": job.attempt_id}))?;
            tx.commit()?;
            return Ok(Some(Claim::Ready(job)));
        }
    }

    pub fn finish(
        &self,
        id: &str,
        state: JobState,
        result: Option<Value>,
        error: Option<Value>,
    ) -> Result<Job> {
        self.finish_attempt(id, state, result, error, false)
    }

    pub(crate) fn suspend_after_shutdown(&self, id: &str) -> Result<Job> {
        self.finish_attempt(id, JobState::Queued, None, None, true)
    }

    fn finish_attempt(
        &self,
        id: &str,
        state: JobState,
        result: Option<Value>,
        error: Option<Value>,
        interrupted: bool,
    ) -> Result<Job> {
        let mut c = self.connection()?;
        let tx = c.transaction()?;
        let mut job = get(&tx, id)?;
        if job.state != JobState::Running {
            return Err(Error::new("state", "Only a running attempt can finish"));
        }
        let (state, error) = if interrupted
            && !job.cancel_requested
            && crate::job_budget::recovery_required(&tx, id)?
        {
            (
                JobState::Uncertain,
                Some(serde_json::to_value(
                    crate::job_budget::recovery_authorization_required(),
                )?),
            )
        } else {
            (state, error)
        };
        settle(&tx, &mut job, state, result, error)?;
        tx.commit()?;
        Ok(job)
    }

    pub fn cancel(
        &self,
        id: &str,
        resumable: bool,
        permit: Option<&AuthorizedControl>,
    ) -> Result<Job> {
        let mut c = self.connection()?;
        let tx = c.transaction()?;
        if let Some(replay) = workflow_control::check(&tx, permit)? {
            return Ok(replay);
        }
        let job = cancel(&tx, id, resumable)?;
        workflow_control::record(&tx, permit, &job)?;
        tx.commit()?;
        Ok(job)
    }

    /// Serialize cancellation with submission commit, even during asynchronous preflight.
    pub fn cancel_submission(
        &self,
        key: &str,
        resumable: impl Fn(&Job) -> bool,
        permit: Option<&AuthorizedControl>,
    ) -> Result<Option<Job>> {
        if key.trim().is_empty() || key.len() > 256 {
            return Err(Error::new(
                "request",
                "key must contain 1–256 bytes of nonempty text",
            ));
        }
        let mut c = self.connection()?;
        let tx = c.transaction()?;
        if let Some(replay) = workflow_control::check(&tx, permit)? {
            return Ok(replay);
        }
        tx.execute(
            "INSERT OR IGNORE INTO cancelled_submissions VALUES (?,?)",
            params![key, now()],
        )?;
        let id: Option<String> = tx
            .query_row("SELECT id FROM jobs WHERE submission_key=?", [key], |row| {
                row.get(0)
            })
            .optional()?;
        let job = id
            .map(|id| {
                let job = get(&tx, &id)?;
                let mut effective = job.clone();
                effective.submission.workflow = crate::plans::snapshot(&tx, &job)?.workflow;
                cancel(&tx, &id, resumable(&effective))
            })
            .transpose()?;
        workflow_control::record(&tx, permit, &job)?;
        tx.commit()?;
        Ok(job)
    }

    /// Prevent later admission of a failed submission while leaving accepted jobs in place.
    pub fn seal_unsubmitted(&self, key: &str) -> Result<bool> {
        if key.trim().is_empty() || key.len() > 256 {
            return Err(Error::new(
                "request",
                "key must contain 1–256 bytes of nonempty text",
            ));
        }
        let c = self.connection()?;
        let sealed = c.execute(
            "INSERT INTO cancelled_submissions SELECT ?1, ?2
             WHERE NOT EXISTS (SELECT 1 FROM jobs WHERE submission_key = ?1)
             ON CONFLICT(submission_key) DO UPDATE SET submission_key = excluded.submission_key",
            params![key, now()],
        )?;
        Ok(sealed == 1)
    }

    /// Only the exclusive service owner calls this, before starting a worker.
    pub fn recover(&self, resumable: impl Fn(&Job) -> bool) -> Result<usize> {
        let mut c = self.connection()?;
        let tx = c.transaction()?;
        // Earlier versions recorded automatic suspensions as queued. A queued
        // attempt with a later explicit resume or release already has its own check.
        let ids = tx
            .prepare(
                "SELECT id FROM jobs WHERE state='running' OR (
                state='queued' AND json_extract(payload,'$.attempt_id') IS NOT NULL
                AND (SELECT kind FROM events WHERE job_id=jobs.id
                     AND (kind IN ('recovered','finished','reconcile_requested')
                          OR (kind='dispatch_held' AND json_extract(data,'$.held')=0))
                     ORDER BY seq DESC LIMIT 1) IN ('recovered','finished')
            )",
            )?
            .query_map([], |r| r.get::<_, String>(0))?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let mut interrupted = 0;
        for id in &ids {
            let mut job = get(&tx, id)?;
            let protected = !job.cancel_requested && crate::job_budget::recovery_required(&tx, id)?;
            if !protected && (job.state == JobState::Queued || crate::composition::parked(&tx, id)?)
            {
                continue;
            }
            let resume = if protected {
                false
            } else {
                let mut effective = job.clone();
                effective.submission.workflow = crate::plans::snapshot(&tx, &job)?.workflow;
                resumable(&effective)
            };
            job.state = if resume {
                JobState::Queued
            } else {
                JobState::Uncertain
            };
            job.updated_at = now();
            job.error = if protected {
                Some(serde_json::to_value(
                    crate::job_budget::recovery_authorization_required(),
                )?)
            } else if resume {
                None
            } else {
                Some(
                    json!({"code":"service_interrupted","message":"Service stopped before recording an outcome. Inspect existing effects before follow-up work."}),
                )
            };
            save(&tx, &job)?;
            event(
                &tx,
                id,
                if resume { "recovered" } else { "interrupted" },
                &json!({"attempt_id":job.attempt_id,"error":job.error}),
            )?;
            interrupted += 1;
        }
        tx.execute(
            "UPDATE runner_job_budgets SET heartbeat_at=0
            WHERE closed=0 AND job_id IN (SELECT id FROM jobs WHERE state='queued')",
            [],
        )?;
        tx.commit()?;
        Ok(interrupted)
    }

    pub fn checkpoint(&self, id: &str) -> Result<Value> {
        let c = self.connection()?;
        read_checkpoint(&c, id)
    }

    pub fn save_checkpoint(&self, id: &str, value: &Value) -> Result<()> {
        let c = self.connection()?;
        write_checkpoint(&c, id, value)
    }

    pub fn resume(
        &self,
        id: &str,
        expected_revision: Option<&str>,
        permit: Option<&AuthorizedControl>,
    ) -> Result<Job> {
        let mut c = self.connection()?;
        let tx = c.transaction()?;
        if let Some(replay) = workflow_control::check(&tx, permit)? {
            return Ok(replay);
        }
        require_control_revision(&tx, id, expected_revision)?;
        let job = resume_job(&tx, get(&tx, id)?)?;
        workflow_control::record(&tx, permit, &job)?;
        tx.commit()?;
        Ok(job)
    }

    pub fn control_receipt(&self, control: &JobControl) -> Result<Option<JobControlReceipt>> {
        crate::plans::validate_key(&control.operation_id)?;
        control_receipt(&*self.connection()?, control)
    }

    pub fn control_target(&self, id: &str, submission_key: &str) -> Result<Value> {
        let mut connection = self.connection()?;
        let tx = connection.transaction()?;
        let job = get(&tx, id)?;
        require_control_submission(&job, submission_key)?;
        let (revision, previous_control) = control_revision(&tx, id)?;
        Ok(json!({
            "job_id":id,"submission_key":submission_key,
            "revision":revision,"previous_control":previous_control
        }))
    }

    pub fn retain_stale_control(&self, control: &JobControl) -> Result<Option<JobControlReceipt>> {
        if control.expected_control_revision.is_none() {
            return Ok(None);
        }
        crate::plans::validate_key(&control.operation_id)?;
        let mut connection = self.connection()?;
        let tx = connection.transaction()?;
        if let Some(receipt) = control_receipt(&tx, control)? {
            return Ok(receipt.error.is_some().then_some(receipt));
        }
        let job = get(&tx, &control.job_id)?;
        require_control_submission(&job, &control.submission_key)?;
        match check_control_target(&tx, control, &job) {
            Ok(()) => Ok(None),
            Err(error) if stale_target(&error) => {
                let receipt = record_control_result(
                    &tx,
                    control.clone(),
                    &job,
                    Some(serde_json::to_value(error)?),
                    false,
                    None,
                )?;
                tx.commit()?;
                Ok(Some(receipt))
            }
            Err(error) => Err(error),
        }
    }

    pub fn control_job(
        &self,
        control: JobControl,
        resumable: impl Fn(&Submission) -> bool,
        permit: Option<&AuthorizedControl>,
    ) -> Result<JobControlReceipt> {
        crate::plans::validate_key(&control.operation_id)?;
        let mut c = self.connection()?;
        let tx = c.transaction()?;
        if let Some(receipt) = control_receipt(&tx, &control)? {
            return Ok(receipt);
        }
        let job = get(&tx, &control.job_id)?;
        require_control_submission(&job, &control.submission_key)?;
        let target = check_control_target(&tx, &control, &job);
        // A stale conditional request can be recorded without mutating the job,
        // even if native policy evaluated an older generation at the same time.
        if (target.is_ok() || control.expected_control_revision.is_none())
            && let Some(replay) = workflow_control::check(&tx, permit)?
        {
            return Ok(replay);
        }
        let outcome = target.and_then(|()| apply_control(&tx, &control, &job, resumable));
        let (observed, applied, error) = match outcome {
            Ok((job, applied)) => (job, applied, None),
            Err(error) if error.code == "state" || stale_target(&error) => {
                (job, false, Some(serde_json::to_value(error)?))
            }
            Err(error) => return Err(error),
        };
        let receipt = record_control_result(&tx, control, &observed, error, applied, permit)?;
        tx.commit()?;
        Ok(receipt)
    }

    pub fn record_attempt_event(
        &self,
        id: &str,
        data: &Value,
        service_cancelled: bool,
    ) -> Result<()> {
        let mut c = self.connection()?;
        let tx = c.transaction()?;
        let review_operation = match data["event"].as_str() {
            Some("carrier_publication_review") => Some("carrier.message.send"),
            Some("carrier_receipt_review") => data["operation"].as_str().filter(|op| {
                matches!(
                    *op,
                    "carrier.message.delivery_status" | "carrier.message.read_sent_refusal"
                )
            }),
            Some("carrier_acknowledgment_review") => Some("carrier.message.ack"),
            _ => None,
        };
        if let Some(operation) = review_operation {
            let seen: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM events WHERE job_id=? AND kind='policy_approval_required'
                  AND json_extract(data,'$.operation')=? AND json_extract(data,'$.approval_id')=?
                  AND json_extract(data,'$.invocation_id')=?)",
                params![id, operation, data["approval_id"].as_str(), data["invocation_id"].as_str()],
                |row| row.get(0),
            )?;
            if !seen {
                event(&tx, id, "policy_approval_required", data)?;
            }
            tx.commit()?;
            return Ok(());
        }
        event(&tx, id, "ir", data)?;
        let suspended = service_cancelled
            && data["failure"]["code"] == "cancelled"
            && !get(&tx, id)?.cancel_requested;
        if !suspended
            && (data["event"] == "failed"
                || data["event"] == "chat_step" && data["status"] == "failed")
        {
            let uncertain = data["uncertain"] == true
                || matches!(
                    data["failure"]["code"].as_str(),
                    Some("effect_uncertain" | "binding_panic")
                );
            if let Some(invocation) = data["invocation"]
                .as_str()
                .or_else(|| data["failure"]["invocation_id"].as_str())
            {
                tx.execute(
                    "UPDATE operation_runs SET state=? WHERE job_id=? AND invocation=?",
                    params![
                        if uncertain { "uncertain" } else { "failed" },
                        id,
                        invocation
                    ],
                )?;
            }
            if !uncertain {
                tx.execute(
                    "UPDATE execution_plans SET phase='finalizing' WHERE job_id=?",
                    [id],
                )?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    pub fn events(&self, id: &str, after: i64, limit: usize) -> Result<Events> {
        page(after, limit)?;
        let c = self.connection()?;
        let job = get(&c, id)?;
        let mut statement = c.prepare("SELECT seq,recorded_at,kind,data FROM events WHERE job_id=?1 AND seq>?2 ORDER BY seq LIMIT ?3")?;
        let rows = statement.query_map(params![id, after, (limit + 1) as i64], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
            ))
        })?;
        let mut events = Vec::new();
        // Bound pages by bytes as well as rows so large diagnostics remain readable.
        let mut bytes = 0;
        let mut has_more = false;
        for row in rows {
            let (sequence, recorded_at, kind, data) = row?;
            if events.len() == limit
                || (!events.is_empty() && bytes + data.len() > MAX_RESPONSE_BYTES / 2)
            {
                has_more = true;
                break;
            }
            bytes += data.len();
            events.push(Event {
                sequence,
                job_id: id.into(),
                recorded_at,
                kind,
                data: serde_json::from_str(&data)?,
            });
        }
        Ok(Events {
            next_after: events.last().map_or(after, |e| e.sequence),
            events,
            state: job.state,
            has_more,
        })
    }
}

pub(crate) fn read_checkpoint(c: &Connection, id: &str) -> Result<Value> {
    let source: Option<String> = c
        .query_row("SELECT data FROM checkpoints WHERE job_id=?", [id], |row| {
            row.get(0)
        })
        .optional()?;
    Ok(source
        .map(|source| serde_json::from_str(&source))
        .transpose()?
        .unwrap_or(json!({})))
}

pub(crate) fn insert_job(
    c: &Connection,
    submission: Submission,
    request_digest: &str,
    engine_digest: &str,
) -> Result<Job> {
    if c.query_row(
        "SELECT EXISTS(SELECT 1 FROM cancelled_submissions WHERE submission_key=?)",
        [&submission.key],
        |row| row.get::<_, bool>(0),
    )? {
        return Err(Error::new(
            "cancelled",
            "This submission key was cancelled; use a new key for new work",
        ));
    }
    let time = now();
    let mut job = Job {
        sequence: 0,
        id: format!("JOB-{}", Uuid::new_v4()),
        state: JobState::Queued,
        submission,
        request_digest: request_digest.into(),
        engine_digest: engine_digest.into(),
        attempt_id: None,
        created_at: time,
        updated_at: time,
        cancel_requested: false,
        control_sequence: None,
        result: None,
        error: None,
    };
    c.execute("INSERT INTO jobs (id,submission_key,request_digest,state,created_at,updated_at,cancel_requested,payload)
        VALUES (?1,?2,?3,'queued',?4,?4,0,'{}')", params![job.id, job.submission.key, request_digest, time])?;
    job.sequence = c.last_insert_rowid();
    save(c, &job)?;
    crate::plans::initialize(c, &job)?;
    event(
        c,
        &job.id,
        "queued",
        &json!({"request_digest":request_digest,"engine_digest":engine_digest}),
    )?;
    Ok(job)
}

pub(crate) fn settle(
    c: &Connection,
    job: &mut Job,
    state: JobState,
    result: Option<Value>,
    mut error: Option<Value>,
) -> Result<()> {
    // A restart, policy error or shutdown may bypass the normal cancellation
    // path. Never close the budget or release a continuation over a lost send.
    let state = if state.settled()
        && state != JobState::Uncertain
        && c.query_row(
            "SELECT EXISTS(SELECT 1 FROM runner_pending_publications WHERE job_id=?)",
            [&job.id],
            |row| row.get::<_, bool>(0),
        )? {
        error = Some(
            json!({"code":"effect_uncertain","message":"Reconcile the pending workflow publication","cause":error}),
        );
        JobState::Uncertain
    } else {
        state
    };
    job.state = state;
    job.result = if state == JobState::Uncertain {
        None
    } else {
        result
    };
    if let Some(failure) = &mut error {
        crate::failed_effect::retain_publication_refusal(c, job, failure)?;
    }
    job.error = error;
    job.updated_at = now();
    save(c, job)?;
    let id = &job.id;
    event(
        c,
        id,
        "finished",
        &json!({"state":state,"attempt_id":job.attempt_id,"error":job.error}),
    )?;
    if state.settled() && state != JobState::Uncertain {
        c.execute(
            "UPDATE execution_plans SET phase='closed' WHERE job_id=?",
            [id],
        )?;
    }
    if state == JobState::Completed {
        c.execute(
            "UPDATE continuations SET state='ready' WHERE parent_id=? AND state='waiting'",
            [id],
        )?;
    } else if matches!(
        state,
        JobState::Failed | JobState::Cancelled | JobState::Blocked
    ) {
        c.execute(
            "UPDATE continuations SET state='skipped' WHERE parent_id=? AND state='waiting'",
            [id],
        )?;
    }
    Ok(())
}

pub(crate) fn write_checkpoint(c: &Connection, id: &str, value: &Value) -> Result<()> {
    let bytes = serde_json::to_string(value)?;
    if bytes.len() > MAX_RESPONSE_BYTES / 2 {
        return Err(Error::new("checkpoint_limit", "Checkpoint exceeds 8 MiB"));
    }
    c.execute(
        "INSERT INTO checkpoints VALUES (?,?) ON CONFLICT(job_id) DO UPDATE SET data=excluded.data",
        params![id, bytes],
    )?;
    Ok(())
}

fn control_receipt(c: &Connection, control: &JobControl) -> Result<Option<JobControlReceipt>> {
    let saved: Option<String> = c
        .query_row(
            "SELECT receipt FROM job_control_receipts WHERE operation_id=?",
            [&control.operation_id],
            |row| row.get(0),
        )
        .optional()?;
    let receipt: Option<JobControlReceipt> =
        saved.map(|row| serde_json::from_str(&row)).transpose()?;
    if let Some(receipt) = &receipt
        && receipt.control != *control
    {
        return Err(Error::new(
            "conflict",
            "The control key already names a different request",
        ));
    }
    Ok(receipt)
}

fn require_control_submission(job: &Job, key: &str) -> Result<()> {
    if job.submission.key != key {
        return Err(Error::new(
            "conflict",
            "This control names a different submission",
        ));
    }
    Ok(())
}

fn record_control_result(
    c: &Connection,
    control: JobControl,
    job: &Job,
    error: Option<Value>,
    applied: bool,
    permit: Option<&AuthorizedControl>,
) -> Result<JobControlReceipt> {
    event(
        c,
        &job.id,
        "control_recorded",
        &json!({"operation_id":control.operation_id,"action":control.action,"error":error}),
    )?;
    let receipt = JobControlReceipt {
        control,
        state: job.state,
        held: crate::plans::snapshot(c, job)?.held,
        attempt_id: job.attempt_id.clone(),
        cancel_requested: job.cancel_requested,
        status_sequence: c.last_insert_rowid(),
        applied: Some(applied),
        error,
    };
    if applied {
        let mut job = job.clone();
        job.control_sequence = Some(receipt.status_sequence);
        save(c, &job)?;
    }
    c.execute(
        "INSERT INTO job_control_receipts VALUES (?,?,?)",
        params![
            receipt.control.operation_id,
            job.id,
            serde_json::to_string(&receipt)?
        ],
    )?;
    workflow_control::record_with_outcome(c, permit, &receipt, receipt.error.is_none())?;
    Ok(receipt)
}

fn control_revision(c: &Connection, id: &str) -> Result<(String, Value)> {
    let previous: Option<String> = c.query_row(
        "SELECT receipt FROM job_control_receipts WHERE job_id=? AND json_type(receipt,'$.error')='null'
         ORDER BY rowid DESC LIMIT 1",
        [id],
        |row| row.get(0),
    ).optional()?;
    let previous = previous
        .as_deref()
        .map(serde_json::from_str::<JobControlReceipt>)
        .transpose()?;
    let previous_control = previous
        .map(|receipt| {
            json!({
                "operation_id":receipt.control.operation_id,"action":receipt.control.action,
                "status_sequence":receipt.status_sequence
            })
        })
        .unwrap_or(Value::Null);
    let hold_sequence: Option<i64> = c.query_row(
        "SELECT MAX(seq) FROM events WHERE job_id=? AND kind='dispatch_held'",
        [id],
        |row| row.get(0),
    )?;
    let revision = digest(&json!([
        "job-control-target-1",
        workflow_control::job_evidence(c, id)?,
        hold_sequence,
        previous_control
    ]))?;
    Ok((revision, previous_control))
}

fn stale_target(error: &Error) -> bool {
    matches!(error.code.as_str(), "stale_attempt" | "stale_control")
}

pub(crate) fn require_control_revision(
    c: &Connection,
    id: &str,
    expected: Option<&str>,
) -> Result<()> {
    if let Some(expected) = expected
        && control_revision(c, id)?.0 != expected
    {
        return Err(Error::new(
            "stale_control",
            "The workflow control target changed. Review the current owner evidence before submitting a new control.",
        ));
    }
    Ok(())
}

fn check_control_target(c: &Connection, control: &JobControl, job: &Job) -> Result<()> {
    if (control.expected_attempt_id.is_some() || control.action == JobControlAction::Resume)
        && control.expected_attempt_id != job.attempt_id
    {
        return Err(Error::new("stale_attempt", "The workflow attempt changed"));
    }
    require_control_revision(c, &job.id, control.expected_control_revision.as_deref())
}

fn apply_control(
    c: &Connection,
    control: &JobControl,
    job: &Job,
    resumable: impl Fn(&Submission) -> bool,
) -> Result<(Job, bool)> {
    let id = &job.id;
    match control.action {
        JobControlAction::Hold | JobControlAction::Release => {
            let before = crate::plans::snapshot(c, job)?.held;
            let after =
                crate::plans::change_hold(c, job, control.action == JobControlAction::Hold)?;
            Ok((job.clone(), before != after.held))
        }
        JobControlAction::Cancel | JobControlAction::Resume => {
            let mut effective = job.submission.clone();
            effective.workflow = crate::plans::snapshot(c, job)?.workflow;
            if control.action == JobControlAction::Cancel {
                let cancelled = cancel(c, id, resumable(&effective))?;
                if !cancelled.cancel_requested {
                    return Err(Error::new(
                        "state",
                        "This workflow cannot be cancelled in its current state",
                    ));
                }
                return Ok((cancelled, !job.cancel_requested));
            }
            if !crate::composition::parked(c, id)? && !resumable(&effective) {
                return Err(Error::new(
                    "state",
                    "This workflow does not support reconciliation",
                ));
            }
            Ok((resume_job(c, job.clone())?, true))
        }
    }
}

fn resume_job(c: &Connection, mut job: Job) -> Result<Job> {
    if job.state != JobState::Uncertain {
        return Err(Error::new(
            "state",
            "Only an uncertain native workflow can be reconciled",
        ));
    }
    let budget_closed: bool = c.query_row(
        "SELECT EXISTS(SELECT 1 FROM runner_job_budgets WHERE job_id=? AND closed=1)",
        [&job.id],
        |row| row.get(0),
    )?;
    if budget_closed {
        return Err(Error::new(
            "budget_closed",
            "A settled budget cannot authorize another execution",
        ));
    }
    job.state = if crate::composition::parked(c, &job.id)? {
        JobState::Running
    } else {
        JobState::Queued
    };
    job.error = None;
    job.updated_at = now();
    save(c, &job)?;
    if job.state == JobState::Queued {
        c.execute(
            "UPDATE runner_job_budgets SET heartbeat_at=0 WHERE job_id=?",
            [&job.id],
        )?;
    }
    event(c, &job.id, "reconcile_requested", &json!({}))?;
    Ok(job)
}

fn cancel(c: &Connection, id: &str, resumable: bool) -> Result<Job> {
    let mut job = get(c, id)?;
    if (matches!(job.state, JobState::Queued | JobState::Running)
        || resumable && job.state == JobState::Uncertain)
        && !job.cancel_requested
    {
        job.cancel_requested = true;
        job.updated_at = now();
        if job.state == JobState::Uncertain {
            job.state = if crate::composition::parked(c, id)? {
                JobState::Running
            } else {
                JobState::Queued
            };
        } else if job.state == JobState::Queued && !(resumable && job.attempt_id.is_some()) {
            job.state = JobState::Cancelled;
        }
        save(c, &job)?;
        if job.state == JobState::Cancelled {
            c.execute(
                "UPDATE continuations SET state='skipped' WHERE parent_id=? AND state='waiting'",
                [id],
            )?;
            c.execute(
                "UPDATE execution_plans SET phase='closed' WHERE job_id=?",
                [id],
            )?;
        }
        event(c, id, "cancel_requested", &json!({"state":job.state}))?;
        crate::human::cancel_pending(c, id, job.updated_at)?;
    }
    Ok(job)
}

pub(crate) fn page(after: i64, limit: usize) -> Result<()> {
    if after < 0 || !(1..=500).contains(&limit) {
        return Err(Error::new(
            "request",
            "after must be nonnegative; limit must be 1–500",
        ));
    }
    Ok(())
}

fn existing(c: &Connection, key: &str, digest: &str) -> Result<Option<Job>> {
    let payload: Option<String> = c
        .query_row(
            "SELECT payload FROM jobs WHERE submission_key=?1",
            [key],
            |r| r.get(0),
        )
        .optional()?;
    payload
        .map(|p| {
            let job: Job = serde_json::from_str(&p)?;
            if job.request_digest != digest {
                return Err(Error::new(
                    "conflict",
                    "Submission key already identifies different content",
                ));
            }
            Ok(job)
        })
        .transpose()
}

pub(crate) fn get(c: &Connection, id: &str) -> Result<Job> {
    let payload: Option<String> = c
        .query_row("SELECT payload FROM jobs WHERE id=?1", [id], |r| r.get(0))
        .optional()?;
    serde_json::from_str(
        &payload.ok_or_else(|| Error::new("not_found", format!("Unknown job {id}")))?,
    )
    .map_err(Into::into)
}

pub(crate) fn save(c: &Connection, job: &Job) -> Result<()> {
    let state = serde_json::to_value(job.state)?;
    c.execute(
        "UPDATE jobs SET state=?1,updated_at=?2,cancel_requested=?3,payload=?4 WHERE id=?5",
        params![
            state.as_str(),
            job.updated_at,
            job.cancel_requested,
            serde_json::to_string(job)?,
            job.id
        ],
    )?;
    Ok(())
}

pub(crate) fn event(c: &Connection, id: &str, kind: &str, data: &Value) -> Result<()> {
    c.execute(
        "INSERT INTO events (job_id,recorded_at,kind,data) VALUES (?1,?2,?3,?4)",
        params![id, now(), kind, serde_json::to_string(data)?],
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dispatch_review_migration_keeps_uncertain_jobs_open() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("jobs.db");
        let store = Store::open(&path)?;
        let (mut job, _) = store.submit(
            Submission {
                key: "legacy-review".into(),
                workflow: json!({}),
                inputs: json!({}),
                metadata: json!({}),
            },
            "engine",
        )?;
        {
            let connection = store.connection()?;
            job.state = JobState::Uncertain;
            save(&connection, &job)?;
            event(
                &connection,
                &job.id,
                "policy_approval_required",
                &json!({"operation": "runner.chat.start"}),
            )?;
            connection
                .execute_batch("DROP TABLE runner_dispatch_review_jobs; PRAGMA user_version=20;")?;
        }
        drop(store);

        let store = Store::open(&path)?;
        assert!(store.dispatch_review_updates("")?.is_empty());
        {
            let connection = store.connection()?;
            job.state = JobState::Cancelled;
            save(&connection, &job)?;
        }
        let updates = store.dispatch_review_updates("")?;
        assert_eq!(updates.len(), 1);
        assert_eq!(updates[0].job_id, job.id);
        assert!(updates[0].settled);
        assert_eq!(
            store.track_dispatch_reviews(&job.id).unwrap_err().code,
            "cancelled"
        );
        store.report_dispatch_review_update(&updates[0])?;
        drop(store);
        assert!(Store::open(&path)?.dispatch_review_updates("")?.is_empty());
        Ok(())
    }

    #[test]
    fn dispatch_review_update_survives_a_stale_acknowledgment_and_restart() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("jobs.db");
        let store = Store::open(&path)?;
        let (job, _) = store.submit(
            Submission {
                key: "held-review".into(),
                workflow: json!({}),
                inputs: json!({}),
                metadata: json!({}),
            },
            "engine",
        )?;
        store.track_dispatch_reviews(&job.id)?;
        assert!(store.dispatch_review_updates("")?.is_empty());
        {
            let connection = store.connection()?;
            event(&connection, &job.id, "dispatch_held", &json!({"held":true}))?;
        }
        let hold = store.dispatch_review_updates("")?.pop().unwrap();
        {
            let connection = store.connection()?;
            event(
                &connection,
                &job.id,
                "dispatch_held",
                &json!({"held":false}),
            )?;
        }
        store.report_dispatch_review_update(&hold)?;
        drop(store);

        let reopened = Store::open(&path)?;
        let release = reopened.dispatch_review_updates("")?.pop().unwrap();
        assert_eq!(release.job_id, job.id);
        assert!(release.dispatch_generation > hold.dispatch_generation);
        assert!(!release.settled);
        reopened.report_dispatch_review_update(&release)?;
        assert!(reopened.dispatch_review_updates("")?.is_empty());
        Ok(())
    }

    #[test]
    fn an_expired_composition_deadline_stops_new_attempts_but_keeps_reconciliation() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let store = Store::open(&directory.path().join("jobs.db"))?;
        let submission = |key: String| Submission {
            key,
            workflow: json!({}),
            inputs: json!({}),
            metadata: json!({}),
        };
        let (parent, _) = store.submit(submission("parent".into()), "engine")?;
        assert_eq!(store.claim()?.unwrap().id, parent.id);
        store.park_composition(&parent.id, &json!({}))?;
        let mut children = Vec::new();
        for call in ["already-started", "pending"] {
            let (key, _) = store.reserve_composition_call(&parent.id, call, None)?;
            assert!(store.composition_child(
                &store.waiting_composition(&parent.id)?,
                call,
                None,
                submission(key.clone()),
                "engine",
                None,
                None,
                None,
            )?);
            children.push(store.lookup(&key)?.unwrap());
        }
        let [started, pending] = children.as_slice() else {
            unreachable!()
        };
        assert_eq!(store.claim()?.unwrap().id, started.id);
        let checkpoint = json!({"step":{"state":"running","effect_id":"retained"}});
        store.save_checkpoint(&started.id, &checkpoint)?;
        store.finish(&started.id, JobState::Queued, None, None)?;
        {
            let db = store.connection()?;
            crate::job_budget::retain_chat_deadline(&db, &parent.id, Some("2000-01-01T00:00:00Z"))?;
            crate::job_budget::retain_chat_deadline(
                &db,
                &pending.id,
                Some("2999-01-01T00:00:00Z"),
            )?;
        }
        let (unrelated, _) = store.submit(submission("unrelated".into()), "engine")?;
        assert_eq!(store.claim()?.unwrap().id, started.id);
        assert_eq!(store.checkpoint(&started.id)?, checkpoint);
        assert_eq!(store.claim()?.unwrap().id, unrelated.id);
        let blocked = store.get(&pending.id)?;
        assert_eq!(blocked.state, JobState::Blocked);
        assert!(blocked.attempt_id.is_none());
        assert_eq!(
            blocked.error.unwrap()["code"],
            crate::job_budget::DEADLINE_EXCEEDED
        );
        Ok(())
    }

    #[test]
    fn a_restart_fences_protected_work_until_an_explicit_resume() -> Result<()> {
        for (parked, legacy_queue, shutdown, cancelled) in [
            (false, false, false, false),
            (true, false, false, false),
            (false, true, false, false),
            (false, false, true, false),
            (false, false, false, true),
            (true, false, false, true),
        ] {
            let directory = tempfile::tempdir()?;
            let store = Store::open(&directory.path().join("jobs.db"))?;
            let submission = Submission {
                key: "protected".into(),
                workflow: json!({"format":"aixand.chat-workflow"}),
                inputs: json!({}),
                metadata: json!({}),
            };
            let metering = ConductorBudgetMetering {
                home: store.budget_home()?,
                submission_digest: submission.digest()?,
                decision_id: "protected-decision".into(),
                token_meter_required: false,
                recovery_authority: None,
                delegated_recovery: true,
            };
            let (job, _) = store.submit_with_accounting(
                submission,
                "engine",
                None,
                Some(&metering),
                Default::default(),
                false,
            )?;
            let attempt = store.claim()?.unwrap();
            let checkpoint = json!({"steps":{"audit":{"state":"running"}}});
            store.save_checkpoint(&job.id, &checkpoint)?;
            if parked {
                store.park_composition(&job.id, &json!({"retained":true}))?;
            } else if legacy_queue {
                store.finish(&job.id, JobState::Queued, None, None)?;
            } else if shutdown {
                store.suspend_after_shutdown(&job.id)?;
            }
            if cancelled {
                store.cancel(&job.id, true, None)?;
            }
            store.recover(|_| true)?;
            let retained = store.get(&job.id)?;
            assert_eq!(retained.attempt_id, attempt.attempt_id);
            assert_eq!(store.checkpoint(&job.id)?, checkpoint);
            if cancelled {
                assert!(retained.cancel_requested);
                assert_eq!(
                    retained.state,
                    if parked {
                        JobState::Running
                    } else {
                        JobState::Queued
                    }
                );
            } else {
                assert_eq!(retained.state, JobState::Uncertain);
                assert_eq!(
                    retained.error.unwrap()["code"],
                    "budget_recovery_authorization_required"
                );
                assert!(store.claim()?.is_none());
                assert!(store.waiting_compositions()?.is_empty());
                store.resume(&job.id, None, None)?;
                store.recover(|_| true)?;
                if parked {
                    // A resumed composition is running again, so another restart requires review.
                    assert_eq!(store.get(&job.id)?.state, JobState::Uncertain);
                } else {
                    assert_eq!(store.get(&job.id)?.state, JobState::Queued);
                }
            }
        }
        Ok(())
    }

    #[test]
    fn upgrades_the_existing_child_budget_and_keeps_its_inflight_evaluation() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("jobs.db");
        let request =
            json!({"operation":"runner.child.run","parameters":{"intent_digest":"original"}});
        let inflight =
            json!({"evaluation_key":"original-evaluation","approval_id":"original-approval"});
        let store = Store::open(&path)?;
        let (job, _) = store.submit_with_budget(
            Submission {
                key: "existing-child".into(),
                workflow: json!({}),
                inputs: json!({}),
                metadata: json!({}),
            },
            "engine",
            Some(&request),
        )?;
        {
            let connection = store.connection()?;
            connection.execute_batch(
                "ALTER TABLE runner_job_budgets RENAME TO runner_child_budgets;
                 ALTER TABLE runner_admission_policy DROP COLUMN root_budget_authority;
                 PRAGMA user_version=12;",
            )?;
            connection.execute(
                "UPDATE runner_child_budgets SET inflight=?,approval_id=? WHERE job_id=?",
                params![inflight.to_string(), "original-approval", job.id],
            )?;
        }
        drop(store);
        let upgraded = Store::open(&path)?;
        let (persisted, replay, approval): (String, String, String) =
            upgraded.connection()?.query_row(
                "SELECT request,inflight,approval_id FROM runner_job_budgets WHERE job_id=?",
                [&job.id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )?;
        assert_eq!(
            serde_json::from_str::<Value>(&persisted)?["operation"],
            "runner.child.run"
        );
        assert_eq!(serde_json::from_str::<Value>(&replay)?, inflight);
        assert_eq!(approval, "original-approval");
        assert!(upgraded.claim()?.is_none());
        Ok(())
    }

    #[test]
    fn version_one_jobs_survive_the_checkpoint_migration() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("jobs.db");
        let original = Store::open(&path).unwrap();
        let submission = Submission {
            key: "existing".into(),
            workflow: json!({}),
            inputs: json!({}),
            metadata: json!({}),
        };
        let (job, _) = original.submit(submission, "old-engine").unwrap();
        drop(original);
        let connection = Connection::open(&path).unwrap();
        connection
            .execute_batch(
                "DROP TABLE checkpoints; DROP TABLE cancelled_submissions; PRAGMA user_version=1;",
            )
            .unwrap();
        drop(connection);
        let upgraded = Store::open(&path).unwrap();
        assert_eq!(upgraded.lookup("existing").unwrap().unwrap().id, job.id);
        assert_eq!(upgraded.get(&job.id).unwrap().engine_digest, "old-engine");
        upgraded
            .save_checkpoint(&job.id, &json!({"steps":{}}))
            .unwrap();
        assert_eq!(upgraded.checkpoint(&job.id).unwrap(), json!({"steps":{}}));
        assert!(upgraded.lookup("missing").unwrap().is_none());
    }

    #[test]
    fn recovered_native_cancellation_runs_cleanup_instead_of_discarding_the_job() {
        let directory = tempfile::tempdir().unwrap();
        let store = Store::open(&directory.path().join("jobs.db")).unwrap();
        let submission = Submission {
            key: "native".into(),
            workflow: json!({"format":"aixand.chat-workflow"}),
            inputs: json!({}),
            metadata: json!({}),
        };
        let (job, _) = store.submit(submission, "engine").unwrap();
        store.claim().unwrap();
        store
            .save_checkpoint(&job.id, &json!({"steps":{"audit":{"state":"running"}}}))
            .unwrap();
        store.recover(|_| true).unwrap();
        assert_eq!(
            store.cancel(&job.id, true, None).unwrap().state,
            JobState::Queued
        );
        assert!(store.claim().unwrap().unwrap().cancel_requested);
        assert_eq!(
            store.checkpoint(&job.id).unwrap()["steps"]["audit"]["state"],
            "running"
        );
    }
}
