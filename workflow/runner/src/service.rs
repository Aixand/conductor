use crate::{
    Error, Result,
    admission::{self, Admission, AdmissionPolicy, BindingAdmission, JobPolicy},
    definition_registry::{
        self, DefinitionRegistry, SAVED_CONTINUATION, SAVED_WORKFLOW_REF, SavedWorkflowRegistry,
    },
    engine::{Engine, ExecutionJournal, ProviderWorkspace, WorkspacePlacement},
    job_budget,
    model::*,
    store::{Claim, Store},
    workflow_control::{self, AuthorizedControl},
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap},
    fs::{File, OpenOptions},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    sync::{Mutex as AsyncMutex, MutexGuard as AsyncMutexGuard, Notify},
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;

use crate::composition::{
    CHILD_PREFIX, Call, CallProvenance, Composition, CompositionRelease, Iteration, Publication,
    Waiting, composition_key, merge_proofs, publication_conflict,
};
use crate::graph::{self, InputProvenance, ReportProof};
use crate::transport::{Listener, Stream};
use crate::workflow_read::{ProtectedControlReceipt, WorkflowRead};
#[cfg(unix)]
use std::os::unix::fs::{FileTypeExt, PermissionsExt};

pub struct Service {
    home: PathBuf,
    _owner: File,
    store: Arc<Store>,
    engine: Arc<dyn Engine>,
    wake: Notify,
    active: Mutex<HashMap<String, CancellationToken>>,
    workers: usize,
    serving: AtomicBool,
    admission: Option<Arc<AdmissionPolicy>>,
    admission_lock: AsyncMutex<()>,
    budget_reporting: AsyncMutex<()>,
    definitions: Option<DefinitionRegistry>,
    saved_workflows: Option<SavedWorkflowRegistry>,
    root_budget: Option<RootBudgetContract>,
    budget_home: Option<String>,
    metering_home: String,
    workflow_read_home: Option<String>,
}

#[derive(Default)]
struct AdmissionPermit<'a> {
    decision: Option<String>,
    resource_grant: Option<crate::continuation_resources::Grant>,
    budget_request: Option<Value>,
    _guard: Option<AsyncMutexGuard<'a, ()>>,
}

fn output_verification_waits(error: &Error) -> bool {
    admission::retryable(error) || error.code == "suite_unavailable"
}

const CONTINUATION_PREFIX: &str = "runner:continuation:";

fn saved_continuation_intent(
    target: &Submission,
    input_map: &BTreeMap<String, String>,
) -> Result<Option<String>> {
    let Some(marker) = target.metadata.get(SAVED_CONTINUATION) else {
        return Ok(None);
    };
    if marker != &json!(true) || target.metadata.get(SAVED_WORKFLOW_REF).is_none() {
        return Err(definition_registry::saved_executable_mismatch());
    }
    crate::plans::continuation_digest(target, input_map).map(Some)
}

impl Service {
    /// Acquires exclusive ownership before reconciling the previous process's jobs.
    pub fn open(home: impl AsRef<Path>, engine: Arc<dyn Engine>) -> Result<Arc<Self>> {
        Self::open_with_workers(home, engine, 1)
    }

    pub fn open_with_workers(
        home: impl AsRef<Path>,
        engine: Arc<dyn Engine>,
        workers: usize,
    ) -> Result<Arc<Self>> {
        Self::open_with_admission(home, engine, workers, None)
    }

    pub fn open_with_admission(
        home: impl AsRef<Path>,
        engine: Arc<dyn Engine>,
        workers: usize,
        admission: Option<AdmissionPolicy>,
    ) -> Result<Arc<Self>> {
        Self::open_configured(home, engine, workers, admission, None, None)
    }

    pub fn open_with_environment(
        home: impl AsRef<Path>,
        engine: Arc<dyn Engine>,
        workers: usize,
    ) -> Result<Arc<Self>> {
        Self::open_with_policy_requirement(home, engine, workers, false)
    }

    /// Resolve the host policy before acquiring the home or recovering any jobs.
    pub fn open_with_policy_requirement(
        home: impl AsRef<Path>,
        engine: Arc<dyn Engine>,
        workers: usize,
        require_sentinel: bool,
    ) -> Result<Arc<Self>> {
        let admission = AdmissionPolicy::from_environment()?;
        if require_sentinel && admission.is_none() {
            return Err(Error::new(
                "configuration",
                "Sentinel admission is required",
            ));
        }
        Self::open_configured(
            home,
            engine,
            workers,
            admission,
            DefinitionRegistry::from_environment()?,
            SavedWorkflowRegistry::from_environment()?,
        )
    }

    fn open_configured(
        home: impl AsRef<Path>,
        engine: Arc<dyn Engine>,
        workers: usize,
        admission: Option<AdmissionPolicy>,
        definitions: Option<DefinitionRegistry>,
        saved_workflows: Option<SavedWorkflowRegistry>,
    ) -> Result<Arc<Self>> {
        if !(1..=64).contains(&workers) {
            return Err(Error::new(
                "configuration",
                "workers must be between 1 and 64",
            ));
        }
        let effects = admission.as_ref().is_some_and(AdmissionPolicy::effects);
        if effects && !engine.supports_effect_admission() {
            return Err(Error::new(
                "configuration",
                "The Runner engine does not support Sentinel effect admission",
            ));
        }
        let home = home.as_ref();
        #[cfg(unix)]
        if !home.exists() {
            std::fs::create_dir_all(home)?;
            std::fs::set_permissions(home, std::fs::Permissions::from_mode(0o700))?;
        }
        #[cfg(windows)]
        undercurrent_platform_windows::prepare_private_directory(home)?;
        let home = home.canonicalize()?;
        let owner = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(home.join("service.lock"))?;
        fs2::FileExt::try_lock_exclusive(&owner).map_err(|e| {
            Error::new(
                "service_owned",
                format!("Runner home already has an owner or cannot be locked: {e}"),
            )
        })?;
        let store = Arc::new(Store::open(&home.join("jobs.sqlite3"))?);
        #[cfg(unix)]
        std::fs::set_permissions(
            home.join("jobs.sqlite3"),
            std::fs::Permissions::from_mode(0o600),
        )?;
        let root_budget = admission
            .as_ref()
            .map(AdmissionPolicy::root_budget_contract)
            .transpose()?
            .flatten();
        let control_authority = admission
            .as_ref()
            .map(AdmissionPolicy::workflow_control_authority)
            .transpose()?
            .flatten();
        store.bind_admission_policy(
            admission
                .as_ref()
                .map(AdmissionPolicy::identity)
                .transpose()?,
            effects,
            admission
                .as_ref()
                .is_some_and(AdmissionPolicy::child_budgets),
            root_budget
                .as_ref()
                .map(|contract| contract.authority.as_str()),
            control_authority.as_deref(),
            admission
                .as_ref()
                .and_then(AdmissionPolicy::placement)
                .is_some(),
        )?;
        store.bind_definition_registry(definitions.as_ref())?;
        store.bind_saved_workflow_registry(saved_workflows.as_ref())?;
        let read_authority = admission
            .as_ref()
            .map(AdmissionPolicy::workflow_read_authority)
            .transpose()?
            .flatten();
        let workflow_read_home = store.bind_workflow_access(read_authority.as_deref())?;
        let metering_home = store.budget_home()?;
        let budget_home = admission
            .as_ref()
            .is_some_and(AdmissionPolicy::owns_budgets)
            .then(|| metering_home.clone());
        store.recover(|job| engine.resumable(&job.submission))?;
        store.adopt_queued()?;
        Ok(Arc::new(Self {
            home,
            _owner: owner,
            store,
            engine,
            wake: Notify::new(),
            active: Mutex::new(HashMap::new()),
            workers,
            serving: AtomicBool::new(false),
            admission: admission.map(Arc::new),
            admission_lock: AsyncMutex::new(()),
            budget_reporting: AsyncMutex::new(()),
            definitions,
            saved_workflows,
            root_budget,
            budget_home,
            metering_home,
            workflow_read_home,
        }))
    }

    pub fn socket(&self) -> PathBuf {
        self.home.join("runner.sock")
    }

    fn signal_cancellation(&self, job: &Job) -> Result<()> {
        if let Some(token) = self
            .active
            .lock()
            .map_err(|_| Error::new("internal", "Active attempt lock poisoned"))?
            .get(&job.id)
        {
            token.cancel();
        }
        self.wake.notify_one();
        Ok(())
    }

    fn lock_definitions(
        &self,
        submission: &Submission,
        root_budget_home: Option<&str>,
    ) -> Result<definition_registry::RegistryLease> {
        definition_registry::lock_submission(
            self.definitions.as_ref(),
            self.saved_workflows.as_ref(),
            submission,
            root_budget_home,
        )
    }

    fn job_view(&self, job: Job) -> Result<Value> {
        let id = job.id.clone();
        let view = self.job_receipt(job)?;
        self.with_job_budget(view, &id)
    }

    fn with_job_budget(&self, mut view: Value, id: &str) -> Result<Value> {
        if let Some(budget) = self.store.root_budget(id)? {
            view["root_budget"] = budget;
        }
        if let Some(metering) = self.store.conductor_metering(id)? {
            view["conductor_metering"] = json!(metering);
            let grant_version =
                crate::job_budget::incident_grant_version(&*self.store.connection()?, id)?;
            if grant_version >= 2 {
                view["usage_incident_guard"] = json!(true);
            }
            if grant_version >= 3 {
                view["run_incident_guard"] = json!(true);
            }
        }
        Ok(view)
    }

    fn job_receipt(&self, job: Job) -> Result<Value> {
        let mut view = serde_json::to_value(job)?;
        self.restrict_job_result(&mut view);
        Ok(view)
    }

    fn restrict_job_result(&self, view: &mut Value) {
        if self.workflow_read_home.is_some() && view.is_object() {
            view["result"] = Value::Null;
            view["result_payload_withheld"] = json!(true);
            view["error"] = view["error"]
                .get("code")
                .map(|code| json!({"code":code}))
                .unwrap_or(Value::Null);
        }
    }

    async fn submit(&self, submission: Submission, budget: Option<BudgetOwner>) -> Result<Value> {
        submission.validate_envelope()?;
        let digest = submission.digest()?;
        let (metering, chat_admission) = match &budget {
            Some(BudgetOwner::Conductor {
                metering,
                wall_deadline_at,
                dispatch_budget_authority,
                dispatch_budget_grant,
            }) => (
                metering.as_ref(),
                ConductorChatAdmission {
                    deadline: wall_deadline_at.as_deref(),
                    authority: dispatch_budget_authority.as_deref(),
                    grant: dispatch_budget_grant.as_ref(),
                },
            ),
            _ => (None, ConductorChatAdmission::default()),
        };
        if (chat_admission.deadline.is_some()
            || chat_admission.authority.is_some()
            || chat_admission.grant.is_some())
            && metering.is_none()
        {
            return Err(Error::new(
                "budget_metering_conflict",
                "Conductor chat admission requires the exact workflow budget binding",
            ));
        }
        if let Some(grant) = chat_admission.grant
            && (chat_admission.authority.is_some()
                || crate::job_budget::dispatch_grant_client(grant).is_none())
        {
            return Err(Error::new(
                "budget_owner_conflict",
                "Invalid scoped workflow dispatch grant",
            ));
        }
        if let Some(metering) = metering
            && (metering.home != self.metering_home
                || metering.submission_digest != digest
                || !admission::valid_id(&metering.decision_id))
        {
            return Err(Error::new(
                "budget_metering_conflict",
                "Conductor metering requires this Runner home and exact submission",
            ));
        }
        // A lost response can be recovered even when runtime configuration changed.
        if let Some(job) = self.store.existing(&submission.key, &digest)? {
            if let Some(metering) = metering {
                self.store
                    .verify_conductor_metering(&job.id, metering, chat_admission)?;
            }
            return Ok(json!({"job":self.job_view(job)?,"replayed":true}));
        }
        if let Some(authority) = metering.and_then(|binding| binding.recovery_authority.as_ref())
            && self
                .admission
                .as_ref()
                .map(|policy| policy.workflow_control_authority())
                .transpose()?
                .flatten()
                .as_ref()
                != Some(authority)
        {
            return Err(Error::new(
                "budget_owner_conflict",
                "Runner requires matching Sentinel workflow controls for this budget",
            ));
        }
        let delegated_recovery = metering.is_some_and(|binding| binding.delegated_recovery);
        let recovery_grant = chat_admission
            .grant
            .is_some_and(|grant| grant.token.starts_with("sdg4."));
        if delegated_recovery != recovery_grant
            || (delegated_recovery
                && (metering.is_some_and(|binding| binding.recovery_authority.is_some())
                    || self
                        .admission
                        .as_ref()
                        .is_some_and(|policy| policy.workflow_controls())))
        {
            return Err(crate::job_budget::recovery_authorization_required());
        }
        if let Some(authority) = chat_admission.authority
            && self
                .admission
                .as_ref()
                .map(|policy| policy.authority())
                .transpose()?
                .as_deref()
                != Some(authority)
        {
            return Err(Error::new(
                "budget_owner_conflict",
                "Runner requires matching Sentinel reporting authority for chat admission",
            ));
        }
        if submission.key.starts_with(CHILD_PREFIX)
            || submission.key.starts_with(CONTINUATION_PREFIX)
            || submission.metadata.get(SAVED_CONTINUATION).is_some()
        {
            return Err(Error::new(
                "request",
                "Child workflow keys are assigned by Runner",
            ));
        }
        match &budget {
            None => (),
            Some(BudgetOwner::Conductor { .. }) if self.root_budget.is_none() => (),
            Some(BudgetOwner::Runner { contract })
                if self.root_budget.as_ref() == Some(contract) =>
            {
                ()
            }
            _ => {
                return Err(Error::new(
                    "budget_owner_conflict",
                    "Runner's current root budget contract differs from the submitted contract",
                ));
            }
        }
        if let Some(policy) = &self.admission {
            policy.validate_scope(&submission)?;
        }
        let (fingerprint, bounds) = self.prepare_submission(&submission, false).await?;
        let root_budget_home = self
            .root_budget
            .as_ref()
            .map(|_| self.metering_home.as_str());
        let definitions = match self.lock_definitions(&submission, root_budget_home) {
            Ok(guard) => guard,
            Err(error) => {
                if let Some(job) = self.store.existing(&submission.key, &digest)? {
                    if let Some(metering) = metering {
                        self.store
                            .verify_conductor_metering(&job.id, metering, chat_admission)?;
                    }
                    return Ok(json!({"job":self.job_view(job)?,"replayed":true}));
                }
                return Err(error);
            }
        };
        if self.root_budget.is_none()
            && let Some(emergency) = submission.metadata.get(EMERGENCY_CAPACITY_METADATA)
        {
            let (Some(policy), Some(metering)) = (&self.admission, metering) else {
                return Err(Error::new(
                    "budget_owner_conflict",
                    "An emergency workflow requires a live Sentinel budget binding",
                ));
            };
            crate::job_budget::verify_conductor_emergency(policy, metering, &submission, emergency)
                .await?;
        }
        let budget_request = match (&self.root_budget, &self.budget_home, &self.admission) {
            (Some(_), Some(home), Some(policy)) => {
                let mut request = policy.root_budget_request(
                    &submission,
                    &digest,
                    self.definitions.is_some(),
                    self.saved_workflows.is_some(),
                );
                request["context"]["runner_budget_home"] = json!(home);
                request["context"]["workflow_material"] = submission.workflow_material()?;
                request["context"]["composition_bounds"] = bounds.evidence();
                if definitions.saved_executable() {
                    request["context"]["saved_workflow_executable"] =
                        crate::job_budget::saved_executable_evidence(&digest);
                }
                Some(request)
            }
            _ => None,
        };
        let (job, replayed) = self.store.submit_with_accounting(
            submission,
            &fingerprint,
            budget_request.as_ref(),
            metering,
            chat_admission,
            definitions.definition_checked,
        )?;
        self.wake.notify_one();
        Ok(json!({"job":self.job_view(job)?,"replayed":replayed}))
    }

    pub async fn handle(&self, request: Request) -> Result<Value> {
        let (key, request) = match request {
            Request::WorkflowRecoveryControl {
                control,
                decision_id,
                native,
            } => {
                return self
                    .apply_delegated_recovery(control, &decision_id, native)
                    .await;
            }
            Request::WorkflowControl { key, request } => {
                crate::plans::validate_key(&key)?;
                if !workflow_control::is_control(&request) {
                    return Err(Error::new(
                        "request",
                        "Choose a workflow control for this operation key",
                    ));
                }
                (Some(key), *request)
            }
            request => (None, request),
        };
        // Verify before asking for approval or returning a stored control receipt.
        if let Request::CancelBoundContinuation(binding) = &request {
            binding.verify(&*self.store.connection()?)?;
        }
        if let (Some(home), Some(policy)) = (&self.workflow_read_home, &self.admission)
            && let Some(read) = WorkflowRead::describe(&request)?
        {
            let view = self.apply_request(request, None).await;
            return read.release(policy, &self.store, home, view).await;
        }
        let protected_receipt = self
            .workflow_read_home
            .as_ref()
            .and_then(|_| ProtectedControlReceipt::describe(&request));
        let control_receipt = |mut view: Value| -> Result<Value> {
            if let Some(fields) = &protected_receipt {
                fields.restrict(&mut view)?;
            }
            Ok(view)
        };
        let conditional = match &request {
            Request::JobControl { control }
                if key.is_none() && control.expected_control_revision.is_some() =>
            {
                Some(control)
            }
            _ => None,
        };
        let permit = match self
            .admission
            .as_ref()
            .filter(|policy| policy.workflow_controls())
        {
            Some(policy) => {
                if let Some(control) = conditional
                    && let Some(receipt) = self.store.retain_stale_control(control)?
                {
                    return Ok(serde_json::to_value(receipt)?);
                }
                match AuthorizedControl::authorize(policy, &self.store, &request, key.as_deref())
                    .await
                {
                    Ok(permit) => permit,
                    Err(error) => {
                        if let Some(control) = conditional
                            && let Some(receipt) = self.store.retain_stale_control(control)?
                        {
                            return Ok(serde_json::to_value(receipt)?);
                        }
                        return Err(error);
                    }
                }
            }
            None => None,
        };
        if let Some(permit) = &permit
            && let Some(retained) = &permit.receipt
            && !matches!(&request, Request::EnableEdits { .. })
        {
            if permit.cancels_job()
                && (!matches!(
                    &request,
                    Request::JobControl { .. } | Request::JobIncidentControl { .. }
                ) || retained["error"].is_null())
                && let Some(job) = permit.job_id()
            {
                self.signal_cancellation(&self.store.get(job)?)?;
            }
            self.wake.notify_one();
            let mut receipt = retained.clone();
            if matches!(&request, Request::Amend { .. }) {
                receipt["replayed"] = json!(true);
            }
            if matches!(
                &request,
                Request::Cancel { .. } | Request::CancelKey { .. } | Request::Resume { .. }
            ) {
                self.restrict_job_result(&mut receipt);
            }
            let receipt = control_receipt(receipt)?;
            if let Request::Resume { id, .. } = &request {
                return self.with_job_budget(receipt, id);
            }
            return Ok(receipt);
        }
        let recovery_job = match &request {
            Request::Release { id, .. } | Request::Resume { id, .. } => Some(id),
            Request::JobControl { control }
                if matches!(
                    control.action,
                    crate::JobControlAction::Release | crate::JobControlAction::Resume
                ) =>
            {
                Some(&control.job_id)
            }
            _ => None,
        };
        let _reporting = if let Some(id) = recovery_job
            && crate::job_budget::recovery_required(&*self.store.connection()?, id)?
        {
            let lock = self.budget_reporting.lock().await;
            crate::job_budget::verify_recovery(self.admission.as_deref(), &self.store, id).await?;
            Some(lock)
        } else {
            None
        };
        self.apply_request(request, permit.as_ref())
            .await
            .and_then(control_receipt)
            .map_err(|mut error| {
                if let Some(fields) = &protected_receipt {
                    fields.restrict_error(&mut error);
                }
                error
            })
    }

    async fn apply_request(
        &self,
        request: Request,
        permit: Option<&AuthorizedControl>,
    ) -> Result<Value> {
        let replay_only = matches!(&request, Request::ReplayContinuation { .. });
        match request {
            Request::Health => {
                let mut capabilities = self
                    .engine
                    .capabilities()
                    .as_object()
                    .cloned()
                    .unwrap_or_default();
                capabilities.insert("workflow_composition".into(), json!([1, 2, 3]));
                capabilities.insert("workflow_human_wait".into(), json!([1]));
                capabilities.insert("workflow_continuation_read".into(), json!([1]));
                capabilities.insert("workflow_bound_continuation".into(), json!([1]));
                capabilities.insert("workflow_human_wait_answer_target".into(), json!([1]));
                capabilities.insert("job_control_receipts".into(), json!([1]));
                capabilities.insert("failed_chat_effect_receipts".into(), json!([1, 2]));
                capabilities.insert("failed_delivery_effect_receipts".into(), json!([1, 2, 3]));
                capabilities.insert("job_control_target".into(), json!([1]));
                capabilities.insert("job_control_lineage".into(), json!([1]));
                capabilities.insert("seal_unsubmitted".into(), json!([1]));
                capabilities.insert("workflow_budget_ownership".into(), json!([1]));
                capabilities.insert("workflow_budget_metering".into(), json!([1]));
                capabilities.insert("workflow_budget_chat_deadline".into(), json!([1]));
                capabilities.insert("workflow_budget_dispatch_grant".into(), json!([1, 2, 3, 4]));
                capabilities.insert("workflow_emergency_capacity".into(), json!([1]));
                if let Some(policy) = &self.admission {
                    let authority = json!(policy.authority()?);
                    capabilities.insert("workflow_emergency_reporter".into(), authority.clone());
                    capabilities.insert("workflow_budget_dispatch_reporter".into(), authority);
                }
                if self.workflow_read_home.is_some() {
                    capabilities.insert("workflow_read_admission".into(), json!([1]));
                }
                if let Some(policy) = &self.admission
                    && let Some(authority) = policy.workflow_control_authority()?
                {
                    capabilities.insert("workflow_control_admission".into(), json!([1]));
                    capabilities.insert("workflow_budget_recovery".into(), json!(authority));
                    if self.root_budget.is_some() {
                        capabilities.insert("workflow_root_incident_control".into(), json!([1]));
                    }
                    if self.budget_home.is_some() {
                        capabilities
                            .insert("workflow_deadline_incident_control".into(), json!([1]));
                        capabilities.insert("workflow_usage_incident_control".into(), json!([1]));
                    }
                }
                if let Some(contract) = &self.root_budget {
                    capabilities.insert("workflow_root_budget".into(), json!(contract));
                }
                if let (Some(home), Some(policy)) = (&self.budget_home, &self.admission) {
                    if self.root_budget.is_some() {
                        capabilities.insert("workflow_root_budget_home".into(), json!(home));
                    }
                    capabilities.insert(
                        "workflow_budget_incidents".into(),
                        policy.budget_incident_source(home)?,
                    );
                }
                if self.definitions.is_some() {
                    capabilities.insert("workflow_definition_admission".into(), json!([1]));
                }
                if let Some(registry) = &self.saved_workflows {
                    capabilities.insert(
                        "saved_workflow_definition_admission".into(),
                        registry.capability(),
                    );
                    if self.root_budget.is_some() {
                        capabilities.insert("saved_workflow_executable_binding".into(), json!([1]));
                    }
                    if let Ok(home) = self.saved_continuation_home() {
                        capabilities.insert(
                            "saved_workflow_continuation_binding".into(),
                            json!({"version":1,"home":home}),
                        );
                    }
                }
                if self.admission.is_some() {
                    capabilities.insert("workflow_child_policy".into(), json!([1]));
                }
                if self
                    .admission
                    .as_ref()
                    .is_some_and(|policy| policy.child_budgets())
                {
                    capabilities.insert("workflow_child_budgets".into(), json!([1]));
                }
                if self
                    .admission
                    .as_ref()
                    .is_some_and(|policy| policy.effects())
                {
                    capabilities.insert("workflow_effect_policy".into(), json!([1]));
                }
                Ok(
                    json!({"service":"runner","version":env!("CARGO_PKG_VERSION"),"protocol":1,"engine_digest":self.engine.fingerprint(),"workers":self.workers,"capabilities":capabilities}),
                )
            }
            Request::PrepareWorkflowBudgetMetering { submission } => {
                submission.validate_envelope()?;
                let digest = submission.digest()?;
                self.engine
                    .qualify_token_meter(
                        &submission,
                        json!({"schema_version":1, "home":self.metering_home,
                    "submission_digest":digest, "submission_key":submission.key}),
                    )
                    .await;
                Ok(
                    json!({"home":self.metering_home, "submission_digest":digest, "submission_key":submission.key}),
                )
            }
            Request::WorkflowSubmissionFingerprint { submission } => {
                if self.root_budget.is_none() || self.saved_workflows.is_none() {
                    return Err(Error::new(
                        "budget_owner_conflict",
                        "Saved workflow fingerprints require a Runner-owned root budget and registry",
                    ));
                }
                submission.validate_envelope()?;
                Ok(json!({
                    "home":self.metering_home,
                    "submission_digest":submission.digest()?,
                    "submission_key":submission.key,
                }))
            }
            Request::WorkflowContinuationFingerprint {
                id,
                key,
                target,
                input_map,
            } => {
                let home = self.saved_continuation_home()?;
                let target = self.continuation_target(&id, &key, target)?;
                let intent = saved_continuation_intent(&target, &input_map)?
                    .ok_or_else(definition_registry::saved_executable_mismatch)?;
                Ok(json!({
                    "home":home,
                    "submission_digest":intent,
                    "submission_key":target.key,
                }))
            }
            Request::Submit { submission } => self.submit(submission, None).await,
            Request::SubmitWithBudget { submission, budget } => {
                self.submit(submission, Some(budget)).await
            }
            Request::List { after, limit } => Ok(json!({"jobs":self.store.list(after,limit)?})),
            Request::Inspect { id } => self.job_view(self.store.get(&id)?),
            Request::WorkflowDisclosure(disclosure) => {
                let (Some(home), Some(policy)) = (&self.workflow_read_home, &self.admission) else {
                    return Err(Error::new(
                        "policy_unavailable",
                        "Runner workflow read admission is required",
                    ));
                };
                crate::workflow_read::release_disclosure(policy, &self.store, home, disclosure)
                    .await
            }
            Request::FailedChatEffect {
                id,
                submission_key,
                attempt_id,
                invocation_id,
                effect_operation,
            } => self.store.failed_chat_effect(
                &id,
                &submission_key,
                &attempt_id,
                &invocation_id,
                effect_operation.as_deref(),
            ),
            Request::FailedDeliveryEffect {
                id,
                submission_key,
                attempt_id,
                invocation_id,
            } => {
                self.store
                    .failed_delivery_effect(&id, &submission_key, &attempt_id, &invocation_id)
            }
            Request::InspectWorkflowBudgetJob { id, effect } => {
                let mut view = json!(
                    self.store
                        .inspect_workflow_budget_job(&id, effect.as_ref())?
                );
                if !view.is_null() {
                    view["home"] = json!(self.metering_home);
                }
                Ok(view)
            }
            Request::LegacyWorkflowBudgetJobs {
                after,
                limit,
                include_children,
            } => self
                .store
                .legacy_workflow_budget_jobs(after, limit, include_children),
            Request::Lookup { key } => Ok(self
                .store
                .lookup(&key)?
                .map(|job| self.job_view(job))
                .transpose()?
                .unwrap_or(Value::Null)),
            Request::Result { id } => {
                let mut result = self.store.result(&id)?;
                if let Some(budget) = self.store.root_budget(&id)? {
                    result["root_budget"] = budget;
                }
                Ok(result)
            }
            Request::Events { id, after, limit } => {
                let mut events = serde_json::to_value(self.store.events(&id, after, limit)?)?;
                if let Some(budget) = self.store.root_budget(&id)? {
                    events["root_budget"] = budget;
                }
                Ok(events)
            }
            Request::HumanWaits { id, after, limit } => self.store.human_waits(&id, after, limit),
            Request::HumanWaitAnswerTarget {
                id,
                submission_key,
                wait_id,
                answer,
            } => self
                .store
                .human_wait_answer_target(&id, &submission_key, &wait_id, &answer),
            Request::AnswerHumanWait {
                id,
                wait_id,
                answer,
            } => self.store.answer_human_wait(&id, &wait_id, answer, permit),
            Request::Cancel { id } => {
                let resumable = self
                    .engine
                    .resumable(&self.store.effective_submission(&id)?);
                let job = self.store.cancel(&id, resumable, permit)?;
                self.signal_cancellation(&job)?;
                self.job_receipt(job)
            }
            Request::CancelKey { key } => {
                let job = self.store.cancel_submission(
                    &key,
                    |job| self.engine.resumable(&job.submission),
                    permit,
                )?;
                if let Some(job) = &job {
                    self.signal_cancellation(job)?;
                }
                job.map(|job| self.job_receipt(job))
                    .transpose()
                    .map(|job| job.unwrap_or(Value::Null))
            }
            Request::SealUnsubmitted { key } => {
                Ok(json!({"sealed":self.store.seal_unsubmitted(&key)?}))
            }
            Request::Resume {
                id,
                expected_control_revision,
            } => {
                let parked = {
                    let c = self.store.connection()?;
                    crate::composition::parked(&c, &id)?
                };
                if !parked
                    && !self
                        .engine
                        .resumable(&self.store.effective_submission(&id)?)
                {
                    return Err(Error::new(
                        "state",
                        "This workflow does not support reconciliation",
                    ));
                }
                let job = self
                    .store
                    .resume(&id, expected_control_revision.as_deref(), permit)?;
                self.wake.notify_one();
                self.job_view(job)
            }
            Request::JobControl { control } => self.apply_job_control(control, permit),
            Request::JobIncidentControl { control, incident } => {
                let _reporting = self.budget_reporting.lock().await;
                crate::job_budget::verify_incident(
                    self.admission.as_deref(),
                    &self.store,
                    &control,
                    &incident,
                )
                .await?;
                self.apply_job_control(control, permit)
            }
            Request::JobControlReceipt { control } => {
                Ok(serde_json::to_value(self.store.control_receipt(&control)?)?)
            }
            Request::JobControlTarget { id, submission_key } => {
                let mut target = self.store.control_target(&id, &submission_key)?;
                if crate::job_budget::delegated_recovery_required(&*self.store.connection()?, &id)?
                {
                    target["delegated_recovery"] = json!(true);
                }
                Ok(target)
            }
            Request::Plan { id } => Ok(serde_json::to_value(self.store.plan(&id)?)?),
            Request::Amend {
                id,
                key,
                expected_revision,
                workflow,
                authoring,
            } => {
                crate::plans::validate_key(&key)?;
                crate::plans::validate_amendment(&workflow, authoring.as_ref())?;
                let digest = crate::model::digest(
                    &json!({"expected_revision":expected_revision,"workflow":workflow,"authoring":authoring}),
                )?;
                if let Some(replay) = self.store.amendment_replay(&id, &key, &digest)? {
                    return Ok(replay);
                }
                let (candidate, pin) =
                    self.store
                        .amendment_candidate(&id, expected_revision, workflow.clone())?;
                if self.engine.submission_fingerprint(&candidate) != pin {
                    return Err(Error::new(
                        "engine_changed",
                        "The run's pinned execution environment changed",
                    ));
                }
                self.engine.preflight(&candidate).await?;
                self.authorize_placement(
                    &id,
                    expected_revision.saturating_add(1),
                    &candidate,
                    &pin,
                    false,
                )
                .await?;
                self.store.amend(
                    &id,
                    &key,
                    expected_revision,
                    &workflow,
                    authoring.as_ref(),
                    &digest,
                    permit,
                )
            }
            Request::Hold { id } => Ok(serde_json::to_value(
                self.store.hold(&id, true, None, permit)?,
            )?),
            Request::Release {
                id,
                expected_control_revision,
            } => {
                let plan =
                    self.store
                        .hold(&id, false, expected_control_revision.as_deref(), permit)?;
                self.wake.notify_one();
                Ok(serde_json::to_value(plan)?)
            }
            Request::Continue {
                id,
                key,
                target,
                input_map,
            }
            | Request::ReplayContinuation {
                id,
                key,
                target,
                input_map,
            } => {
                let target = self.continuation_target(&id, &key, target)?;
                if let Some(replay) = self
                    .store
                    .continuation_replay(&id, &key, &target, &input_map)?
                {
                    return Ok(serde_json::to_value(replay)?);
                }
                if replay_only {
                    return Ok(Value::Null);
                }
                self.require_child_budget(&id)?;
                if let Some(policy) = &self.admission {
                    policy.validate_scope(&target)?;
                }
                let body = Composition::version(&target.workflow)
                    .map(|_| Composition::parse(&target.workflow)?.body(&target))
                    .transpose()?;
                let workflow = body
                    .as_ref()
                    .map_or(&target.workflow, |body| &body.workflow);
                let inputs = if workflow["format"] == graph::FORMAT {
                    &workflow["workflow"]["inputs"]
                } else {
                    &workflow["inputs"]
                };
                for name in input_map.keys() {
                    if inputs.get(name).is_none() {
                        return Err(Error::new(
                            "input_mapping",
                            "A mapped input must be declared by the child workflow",
                        ));
                    }
                }
                if let Some(declared) = inputs.as_object() {
                    for (name, input) in declared {
                        if !input_map.contains_key(name)
                            && target.inputs.get(name).is_none()
                            && input.get("default").is_none()
                        {
                            return Err(Error::new(
                                "input_mapping",
                                format!("Missing child input {name}"),
                            ));
                        }
                    }
                }
                let (fingerprint, _) = self.prepare_submission(&target, true).await?;
                let saved_intent = saved_continuation_intent(&target, &input_map)?;
                let _definitions = match self.lock_continuation(&target, saved_intent.as_deref()) {
                    Ok(guard) => guard,
                    Err(error) => {
                        if let Some(replay) = self
                            .store
                            .continuation_replay(&id, &key, &target, &input_map)?
                        {
                            return Ok(serde_json::to_value(replay)?);
                        }
                        return Err(error);
                    }
                };
                Ok(serde_json::to_value(self.store.register_continuation(
                    &id,
                    &key,
                    &target,
                    &input_map,
                    &fingerprint,
                    permit,
                )?)?)
            }
            Request::InspectBoundContinuation(binding) => Ok(serde_json::to_value(
                self.store.bound_continuation(&binding)?,
            )?),
            Request::Continuations { id } => {
                Ok(json!({"continuations":self.store.continuations(&id)?}))
            }
            Request::CancelContinuation { id } => Ok(serde_json::to_value(
                self.store.cancel_continuation(&id, None, permit)?,
            )?),
            Request::CancelBoundContinuation(binding) => Ok(serde_json::to_value(
                self.store
                    .cancel_continuation(&binding.id, Some(&binding), permit)?,
            )?),
            Request::Runs { offset, limit } => {
                self.store
                    .workflow_runs(offset, limit, self.workflow_read_home.is_none())
            }
            Request::EnableEdits {
                id,
                key,
                authoring,
                groups,
                identities,
            } => {
                crate::plans::validate_key(&key)?;
                let plan = self.store.plan(&id)?;
                if plan.revision > 0 {
                    return Ok(serde_json::to_value(plan)?);
                }
                let original = self.store.effective_submission(&id)?;
                if plan.engine_digest != self.engine.submission_fingerprint(&original) {
                    return Err(Error::new(
                        "engine_changed",
                        "The legacy execution environment changed",
                    ));
                }
                let mut candidate = original.clone();
                if !matches!(
                    candidate.workflow["format"].as_str(),
                    Some("aixand.chat-workflow" | "aixand.workflow-graph")
                ) {
                    return Err(Error::new(
                        "unsupported",
                        "Only native plans and flat graphs can adopt mutable execution",
                    ));
                }
                candidate.workflow["version"] = json!(2);
                if candidate.workflow["format"] == crate::graph::FORMAT {
                    candidate.workflow["groups"] = if groups.is_empty() {
                        json!(
                            candidate.workflow["workflow"]["body"]["steps"]
                                .as_array()
                                .ok_or_else(|| Error::new("graph", "Missing operations"))?
                                .iter()
                                .map(|step| (
                                    step["id"].as_str().unwrap_or("").to_owned(),
                                    vec![step["id"].as_str().unwrap_or("").to_owned()]
                                ))
                                .collect::<std::collections::BTreeMap<_, _>>()
                        )
                    } else {
                        json!(groups)
                    };
                    if !identities.is_empty() {
                        candidate.workflow["identities"] = json!(identities);
                    }
                    if candidate.workflow["workflow"]["outputs"]
                        .get("result")
                        .is_none()
                    {
                        let steps = candidate.workflow["workflow"]["body"]["steps"]
                            .as_array()
                            .unwrap();
                        let result = steps
                            .iter()
                            .find(|step| step["operation"]["id"] == "carrier.human.deliver")
                            .map(|step| step["inputs"]["value"].clone())
                            .or_else(|| {
                                candidate.workflow["workflow"]["outputs"]["final_reply_text"]
                                    .get("value")
                                    .cloned()
                            })
                            .or_else(|| {
                                candidate.workflow["workflow"]["outputs"]
                                    .as_object()
                                    .and_then(|outputs| outputs.values().next())
                                    .and_then(|output| output.get("value"))
                                    .cloned()
                            });
                        if let Some(result) = result {
                            candidate.workflow["workflow"]["outputs"]["result"] =
                                json!({"type":{"kind":"json"},"value":result});
                        }
                    }
                }
                self.engine.preflight(&candidate).await?;
                let pin = self.engine.submission_fingerprint(&candidate);
                self.authorize_placement(&id, 1, &candidate, pin, false)
                    .await?;
                let request = json!({"key":key,"workflow":candidate.workflow,"authoring":authoring,"engine_digest":pin});
                self.store.request_adoption(
                    &id,
                    &request,
                    self.engine.resumable(&original),
                    permit,
                )?;
                if let Some(token) = self
                    .active
                    .lock()
                    .map_err(|_| Error::new("internal", "Active attempt lock poisoned"))?
                    .get(&id)
                {
                    token.cancel();
                }
                self.wake.notify_one();
                for _ in 0..150 {
                    self.store.adopt_queued()?;
                    let plan = self.store.plan(&id)?;
                    if plan.revision > 0 {
                        return Ok(serde_json::to_value(plan)?);
                    }
                    if !self.store.adoption_pending(&id)? {
                        if self.store.get(&id)?.state == JobState::Uncertain {
                            return Err(Error::new(
                                "effect_uncertain",
                                "Reconcile existing effects before enabling edits",
                            ));
                        }
                        return Err(Error::new(
                            "run_finalizing",
                            "The legacy run completed or began delivery; attach a follow-up",
                        ));
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Err(Error::new(
                    "adoption_pending",
                    "The suspension is still being reconciled. Retry the same request.",
                ))
            }
            Request::WorkflowControl { .. } | Request::WorkflowRecoveryControl { .. } => {
                Err(Error::new(
                    "request",
                    "Nested workflow control envelopes are unsupported",
                ))
            }
        }
    }

    async fn apply_delegated_recovery(
        &self,
        control: crate::JobControl,
        decision: &str,
        native: bool,
    ) -> Result<Value> {
        let id = &control.job_id;
        crate::plans::validate_key(&control.operation_id)?;
        if !admission::valid_id(decision)
            || control.expected_control_revision.is_none()
            || (native && control.expected_attempt_id.is_some())
        {
            return Err(crate::job_budget::recovery_authorization_required());
        }
        let _reporting = self.budget_reporting.lock().await;
        let retained =
            AuthorizedControl::delegated_recovery(&self.store, &control, decision, native, false)?;
        let request = match (&control.action, native) {
            (crate::JobControlAction::Release, true) => Request::Release {
                id: id.clone(),
                expected_control_revision: control.expected_control_revision.clone(),
            },
            (crate::JobControlAction::Resume, true) => Request::Resume {
                id: id.clone(),
                expected_control_revision: control.expected_control_revision.clone(),
            },
            _ => Request::JobControl {
                control: control.clone(),
            },
        };
        let mut view = if let Some(receipt) = retained.and_then(|permit| permit.receipt) {
            if matches!(request, Request::Resume { .. }) {
                self.with_job_budget(receipt, id)?
            } else {
                receipt
            }
        } else {
            if self
                .admission
                .as_ref()
                .is_some_and(|policy| policy.workflow_controls())
            {
                return Err(crate::job_budget::recovery_authorization_required());
            }
            self.store.control_target(id, &control.submission_key)?;
            crate::job_budget::verify_delegated_recovery(&self.store, &control, decision, native)
                .await?;
            let permit = AuthorizedControl::delegated_recovery(
                &self.store,
                &control,
                decision,
                native,
                true,
            )?;
            self.apply_request(request, permit.as_ref()).await?
        };
        if native && control.action == crate::JobControlAction::Resume {
            self.restrict_job_result(&mut view);
        }
        if native && self.workflow_read_home.is_some() {
            let fields = if control.action == crate::JobControlAction::Resume {
                ProtectedControlReceipt::Job
            } else {
                ProtectedControlReceipt::Plan
            };
            fields.restrict(&mut view)?;
        }
        Ok(view)
    }

    fn apply_job_control(
        &self,
        control: crate::JobControl,
        permit: Option<&AuthorizedControl>,
    ) -> Result<Value> {
        let receipt = self.store.control_job(
            control,
            |submission| self.engine.resumable(submission),
            permit,
        )?;
        if receipt.error.is_none() {
            if receipt.control.action == crate::JobControlAction::Cancel {
                self.signal_cancellation(&self.store.get(&receipt.control.job_id)?)?;
            } else {
                self.wake.notify_one();
            }
        }
        Ok(serde_json::to_value(receipt)?)
    }

    pub async fn serve(self: Arc<Self>, shutdown: CancellationToken) -> Result<()> {
        if self.serving.swap(true, Ordering::SeqCst) {
            return Err(Error::new(
                "service_owned",
                "This service has already started",
            ));
        }
        let path = self.socket();
        #[cfg(unix)]
        match std::fs::symlink_metadata(&path) {
            Ok(meta) if meta.file_type().is_socket() => std::fs::remove_file(&path)?,
            Ok(_) => {
                return Err(Error::new(
                    "socket",
                    "Refusing to replace a non-socket file",
                ));
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
            Err(e) => return Err(e.into()),
        }
        #[cfg(unix)]
        let listener = Listener::bind(&path)?;
        #[cfg(windows)]
        let listener = Listener::bind(&path).await?;
        #[cfg(unix)]
        let _socket = SocketFile(path.clone());
        #[cfg(unix)]
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;
        let worker_service = self.clone();
        let worker_stop = shutdown.clone();
        let mut worker = tokio::spawn(async move {
            let mut pool = JoinSet::new();
            let continuations = worker_service.clone();
            let continuation_stop = worker_stop.clone();
            pool.spawn(async move {
                continuations
                    .dispatch_continuations(continuation_stop)
                    .await
            });
            let compositions = worker_service.clone();
            let composition_stop = worker_stop.clone();
            pool.spawn(async move { compositions.dispatch_compositions(composition_stop).await });
            if let Some(policy) = worker_service.admission.clone() {
                let service = worker_service.clone();
                let stop = worker_stop.clone();
                pool.spawn(async move { service.sync_dispatch_reviews(policy, stop).await });
            }
            if let Some(policy) = worker_service
                .admission
                .clone()
                .filter(|policy| policy.workflow_controls())
            {
                let service = worker_service.clone();
                let stop = worker_stop.clone();
                pool.spawn(async move { service.sync_control_reviews(policy, stop).await });
            }
            if let Some(policy) = worker_service
                .admission
                .clone()
                .filter(|policy| policy.owns_budgets())
            {
                let service = worker_service.clone();
                let stop = worker_stop.clone();
                pool.spawn(async move { service.dispatch_job_budgets(policy, stop).await });
            }
            for _ in 0..worker_service.workers {
                let service = worker_service.clone();
                let stop = worker_stop.clone();
                pool.spawn(async move { service.work(stop).await });
            }
            let mut failure = None;
            while let Some(result) = pool.join_next().await {
                let result = result
                    .map_err(|e| Error::new("worker", e.to_string()))
                    .and_then(|r| r);
                if let Err(error) = result {
                    failure.get_or_insert(error);
                    worker_stop.cancel();
                }
            }
            if failure.is_none()
                && let Some(policy) = worker_service
                    .admission
                    .as_ref()
                    .filter(|policy| policy.owns_budgets())
                && let Ok(Err(error)) = tokio::time::timeout(
                    Duration::from_secs(3),
                    worker_service.flush_job_budgets(policy),
                )
                .await
            {
                failure = Some(error);
            }
            failure.map_or(Ok(()), Err)
        });
        let mut clients = JoinSet::new();
        let mut accept_error = None;
        // Windows authenticates the accepted stream inside accept. Keep that
        // future alive when a different client finishes.
        let mut pending_accept = Box::pin(listener.accept());
        let worker_outcome = loop {
            tokio::select! {
                biased;
                _ = shutdown.cancelled() => break None,
                result = &mut worker => break Some(result),
                Some(result) = clients.join_next(), if !clients.is_empty() => {
                    if let Err(e) = result { eprintln!("Client task failed: {e}"); }
                }
                incoming = &mut pending_accept => {
                    match incoming {
                        Ok((stream,_)) => {
                            let service = self.clone();
                            clients.spawn(async move { service.connection(stream).await });
                            pending_accept.set(listener.accept());
                        }
                        Err(e) => { accept_error = Some(Error::from(e)); break None; }
                    }
                }
            }
        };
        drop(pending_accept);
        drop(listener);
        shutdown.cancel();
        let result = match worker_outcome {
            Some(result) => result,
            None => worker.await,
        }
        .map_err(|e| Error::new("worker", e.to_string()))?;
        // Let in-flight submissions persist and replies finish before closing clients.
        if tokio::time::timeout(Duration::from_secs(6), async {
            while clients.join_next().await.is_some() {}
        })
        .await
        .is_err()
        {
            clients.abort_all();
            while clients.join_next().await.is_some() {}
        }
        if let Some(e) = accept_error {
            return Err(e);
        }
        result
    }

    async fn connection(&self, mut stream: Stream) {
        let result = async {
            let bytes = tokio::time::timeout(
                Duration::from_secs(5),
                read_frame(&mut stream, MAX_REQUEST_BYTES),
            )
            .await
            .map_err(|_| Error::new("timeout", "Timed out reading request"))??;
            let source =
                std::str::from_utf8(&bytes).map_err(|e| Error::new("request", e.to_string()))?;
            let value = aixand_ir::parse_json(source)?;
            let request =
                serde_json::from_value(value).map_err(|e| Error::new("request", e.to_string()))?;
            self.handle(request).await
        }
        .await;
        let response = Response::from(result);
        let mut bytes = match serde_json::to_vec(&response) {
            Ok(bytes) => bytes,
            Err(_) => return,
        };
        if bytes.len() > MAX_RESPONSE_BYTES {
            bytes = serde_json::to_vec(&Response::from(Err(Error::new(
                "response_limit",
                "Response exceeds 16 MiB; request a smaller event page",
            ))))
            .unwrap_or_default();
        }
        bytes.push(b'\n');
        let _ = tokio::time::timeout(Duration::from_secs(5), stream.write_all(&bytes)).await;
    }

    fn saved_continuation_home(&self) -> Result<&str> {
        if self.saved_workflows.is_some()
            && self
                .admission
                .as_ref()
                .is_some_and(|policy| policy.child_budgets())
        {
            return Ok(&self.metering_home);
        }
        Err(Error::new(
            "budget_owner_conflict",
            "Saved continuation binding requires Runner child budgets and a saved registry",
        ))
    }

    fn lock_continuation(
        &self,
        target: &Submission,
        saved_intent: Option<&str>,
    ) -> Result<definition_registry::RegistryLease> {
        match saved_intent {
            Some(intent) => definition_registry::lock_saved_continuation(
                self.saved_workflows.as_ref(),
                target,
                self.saved_continuation_home()?,
                intent,
            ),
            None => self.lock_definitions(target, None),
        }
    }

    fn continuation_target(
        &self,
        id: &str,
        key: &str,
        mut target: Submission,
    ) -> Result<Submission> {
        crate::plans::validate_key(key)?;
        let parent = self.store.get(id)?;
        target.validate_envelope()?;
        target.key = format!(
            "{CONTINUATION_PREFIX}{}",
            crate::model::digest(&json!([id, key]))?.trim_start_matches("sha256:")
        );
        if !target.metadata.is_object() {
            return Err(Error::new("request", "Target metadata must be an object"));
        }
        let mut inherited = parent
            .submission
            .metadata
            .get("agent_context")
            .cloned()
            .unwrap_or(json!({}));
        if let Some(labels) = inherited.get_mut("labels").and_then(Value::as_object_mut) {
            for name in [
                "workflow.run_id",
                "workflow.step_id",
                "workflow.name",
                "runner.job_id",
            ] {
                labels.remove(name);
            }
        }
        if let Some(metadata) = inherited.get_mut("metadata").and_then(Value::as_object_mut) {
            for name in [
                "suite.spawn_modes",
                "suite.submission_key",
                "suite.workflow_title",
                "suite.stage_title",
                "suite.input_step_ids",
            ] {
                metadata.remove(name);
            }
        }
        if let Some(context) = target.metadata.get("agent_context") {
            for layer in ["labels", "metadata"] {
                if let Some(values) = context.get(layer).and_then(Value::as_object) {
                    if inherited.get(layer).is_none() {
                        inherited[layer] = json!({});
                    }
                    inherited[layer]
                        .as_object_mut()
                        .ok_or_else(|| Error::new("agent_context", "Invalid inherited context"))?
                        .extend(values.clone());
                }
            }
        }
        if inherited != json!({}) {
            target.metadata["agent_context"] = inherited;
        }
        target.metadata["parent_job_id"] = json!(id);
        target.metadata["root_job_id"] = parent
            .submission
            .metadata
            .get("root_job_id")
            .cloned()
            .unwrap_or(json!(id));
        target.validate_envelope()?;
        Ok(target)
    }

    async fn dispatch_continuations(&self, shutdown: CancellationToken) -> Result<()> {
        let mut cursor = 0;
        loop {
            if shutdown.is_cancelled() {
                return Ok(());
            }
            let pending = self.store.ready_continuations(cursor)?;
            cursor = if pending.len() == 100 {
                pending.last().map_or(0, |(row, _)| *row)
            } else {
                0
            };
            for (_, id) in pending {
                let (record, mut target, input_map, pinned) =
                    self.store.continuation_target(&id)?;
                if record.state != "ready" {
                    continue;
                }
                let parent = self.store.get(&record.parent_id)?;
                let saved_intent = match saved_continuation_intent(&target, &input_map) {
                    Ok(intent) => intent,
                    Err(error) => {
                        self.store.block_continuation(&id, &error)?;
                        continue;
                    }
                };
                let prepare = async {
                    if let Some(intent) = &saved_intent {
                        drop(self.lock_continuation(&target, Some(intent))?);
                    }
                    let result = parent.result.as_ref().ok_or_else(|| {
                        Error::new("input_mapping", "Parent result is unavailable")
                    })?;
                    let source =
                        job_budget::output_source(self.admission.as_deref(), &self.store, &parent)
                            .await?;
                    let mut mapped = serde_json::Map::new();
                    for (name, path) in &input_map {
                        let value = result.pointer(path).ok_or_else(|| {
                            Error::new(
                                "input_mapping",
                                format!("Parent result has no value at {path}"),
                            )
                        })?;
                        target.inputs[name] = value.clone();
                        mapped.insert(name.clone(), value.clone());
                    }
                    let release = self
                        .verify_continuation_output(
                            &parent,
                            &id,
                            result,
                            &input_map,
                            Value::Object(mapped),
                        )
                        .await?;
                    if self.submission_pin(&target)? != pinned {
                        return Err(Error::new(
                            "engine_changed",
                            "Continuation's pinned execution environment changed",
                        ));
                    }
                    let (_, bounds) = self.prepare_submission(&target, false).await?;
                    let mut facts = json!({"continuation_id":id,"parent_state":parent.state,
                                          "composition_bounds":bounds.evidence()});
                    let mut producer = json!(source);
                    producer["kind"] = json!("continuation");
                    producer["binding_digest"] =
                        json!(digest(&json!([&source, &id, &input_map, &target.inputs]))?);
                    facts["producer_output"] = producer.clone();
                    facts["parent_attempt_id"] = json!(source.attempt_id);
                    if let Some(release) = &release {
                        facts["output_release_digest"] = json!(release.binding);
                    }
                    if self.admission.is_some() {
                        self.store.track_continuation_review(&id)?;
                    }
                    let decision = self
                        .authorize_child(
                            "runner.continuation.admit",
                            &parent,
                            &target,
                            &pinned,
                            facts,
                        )
                        .await?;
                    Ok((target, decision, release, source, producer))
                };
                let outcome: Result<_> = tokio::select! { _=shutdown.cancelled()=>return Ok(()), result=prepare=>result };
                match outcome {
                    Ok((target, mut permit, release, source, producer)) => {
                        let admitted = self
                            .lock_continuation(&target, saved_intent.as_deref())
                            .and_then(|definitions| {
                                if definitions.saved_executable() {
                                    let budget = permit.budget_request.as_mut().ok_or_else(
                                        definition_registry::saved_executable_mismatch,
                                    )?;
                                    crate::job_budget::bind_saved_continuation_budget(
                                        budget, &target,
                                    )?;
                                }
                                self.store.materialize_continuation(
                                    &id,
                                    target,
                                    &pinned,
                                    permit.decision.as_deref(),
                                    permit.resource_grant.as_ref(),
                                    permit.budget_request.as_ref(),
                                    definitions.definition_checked,
                                    release.as_ref(),
                                    &source,
                                    &producer,
                                )
                            });
                        match admitted {
                            Ok(Some(_)) => self.wake.notify_one(),
                            Ok(None) => (),
                            Err(error) if error.code == "definition_unavailable" => (),
                            Err(error)
                                if definition_registry::admission_error(&error)
                                    || matches!(error.code.as_str(), "cancelled" | "conflict") =>
                            {
                                self.store.block_continuation(&id, &error)?
                            }
                            Err(error) => return Err(error),
                        }
                    }
                    Err(error)
                        if admission::retryable(&error)
                            || error.code == "definition_unavailable" => {}
                    Err(error)
                        if matches!(
                            error.code.as_str(),
                            "suite_unavailable" | "carrier_unavailable" | "io"
                        ) => {}
                    Err(error) => self.store.block_continuation(&id, &error)?,
                }
            }
            tokio::select! {_=shutdown.cancelled()=>return Ok(()),_=tokio::time::sleep(Duration::from_millis(250))=>()}
        }
    }

    async fn verify_continuation_output(
        &self,
        parent: &Job,
        continuation: &str,
        result: &Value,
        input_map: &std::collections::BTreeMap<String, String>,
        inputs: Value,
    ) -> Result<Option<crate::plans::ContinuationRelease>> {
        if input_map.is_empty() {
            return Ok(None);
        }
        let checkpoint = self.store.checkpoint(&parent.id)?;
        let inherited = graph::input_provenance(&checkpoint)?;
        let (proof, imported, context) = if Composition::version(&parent.submission.workflow)
            .is_some()
        {
            let composition = Composition::parse(&parent.submission.workflow)?;
            if !composition.calls().is_empty() && !checkpoint["published_output_chain"].is_string()
            {
                let state = self.store.waiting_composition(&parent.id)?;
                if state.index != composition.calls().len()
                    || state.parent.state != JobState::Completed
                    || state.parent.attempt_id != parent.attempt_id
                    || result != &json!({"body":state.body,"calls":state.aliases})
                {
                    return Err(publication_conflict());
                }
                self.recover_publications(&state, &composition, &checkpoint)
                    .await?;
            }
            let evidence = composition.provenance(&parent.id, &result["body"], &checkpoint)?;
            let mut ports = InputProvenance::new();
            for (port, pointer) in input_map {
                let output = evidence.result_proof(port, &graph::result_path(result, pointer)?)?;
                if !output.attempts.is_empty() {
                    ports.insert(port.clone(), output);
                }
            }
            (merge_proofs(ports.values().cloned()), ports, Value::Null)
        } else if parent.submission.workflow["format"] == graph::FORMAT {
            let plan = self.store.plan(&parent.id)?;
            let graph = graph::Graph::parse(&plan.workflow)?;
            if graph.context.suite_route.is_none() && inherited.is_empty() {
                return Ok(None);
            }
            let (proof, imported) = graph::continuation_provenance(
                &parent.id,
                &graph.workflow,
                &checkpoint,
                result,
                input_map,
            )?;
            (proof, imported, serde_json::to_value(graph.context)?)
        } else if parent.submission.workflow["format"] == "aixand.chat-workflow" {
            let plan = self.store.plan(&parent.id)?;
            let plan = crate::native::ChatWorkflow::parse(&plan.workflow)?;
            let (proof, imported) = crate::native::continuation_provenance(
                &parent.id,
                &plan,
                &checkpoint,
                result,
                input_map,
            )?;
            (proof, imported, Value::Null)
        } else if !inherited.is_empty() && parent.submission.workflow.get("ir_version").is_some() {
            let workflow = serde_json::from_value(parent.submission.workflow.clone())?;
            let (proof, imported) = graph::continuation_provenance(
                &parent.id,
                &workflow,
                &checkpoint,
                result,
                input_map,
            )?;
            (proof, imported, Value::Null)
        } else {
            return Ok(None);
        };
        if proof.attempts.is_empty() {
            return Ok(None);
        }
        let parent_attempt_id = parent.attempt_id.clone().ok_or_else(|| {
            Error::new(
                "input_mapping",
                "The producing workflow has no retained execution attempt",
            )
        })?;
        let result_digest = digest(result)?;
        let binding = digest(&json!([
            &parent.id,
            &parent_attempt_id,
            continuation,
            &result_digest,
            input_map,
            &inputs,
            &proof,
        ]))?;
        self.engine.verify_output_handoff(json!({
            "job_id": parent.id, "context": context, "inputs": inputs, "proof": proof, "binding": binding,
        })).await?;
        Ok(Some(crate::plans::ContinuationRelease {
            binding,
            imported,
        }))
    }

    fn execution_pin(&self, body: &Submission, composition: Option<u8>) -> Result<String> {
        let pin = self.engine.submission_fingerprint(body);
        if let Some(version) = composition {
            digest(&json!({"composition":version,"engine":pin}))
        } else {
            Ok(pin.into())
        }
    }

    async fn authorize_placement(
        &self,
        id: &str,
        revision: u64,
        submission: &Submission,
        engine_digest: &str,
        bound_by_deadline: bool,
    ) -> Result<Option<(String, Option<ProviderWorkspace>)>> {
        let Some(policy) = &self.admission else {
            return Ok(None);
        };
        let Some(placement) = policy.placement() else {
            return Ok(None);
        };
        let body = Composition::version(&submission.workflow)
            .map(|_| Composition::parse(&submission.workflow)?.body(submission))
            .transpose()?;
        let workspace = self
            .engine
            .provider_workspace(body.as_ref().unwrap_or(submission))
            .await?;
        let mut context = json!({
            "runner_placement": placement,
            "runner_home": self.metering_home,
            "runner_home_digest": digest(&json!(self.home.as_os_str().as_encoded_bytes()))?,
            "runner_platform": std::env::consts::OS,
            "runner_architecture": std::env::consts::ARCH,
            "runner_version": env!("CARGO_PKG_VERSION"),
            "engine_digest": engine_digest,
            "plan_revision": revision,
            "workflow_digest": digest(&submission.workflow)?,
            "submission_digest": submission.digest()?,
        });
        if let Some(workspace) = &workspace {
            context["provider_workspace"] = serde_json::to_value(workspace)?;
            if policy.guards_worker_starts() {
                context["worker_start_protocol"] = json!(1);
            }
        }
        let intent = digest(&context)?;
        policy
            .authorize_placement(
                &self.store,
                Admission {
                    operation: "runner.workflow.place",
                    parent_id: id,
                    key: &format!("placement-{revision}"),
                    intent: &intent,
                    context,
                },
                bound_by_deadline,
            )
            .await
            .map(|decision| Some((decision, workspace)))
    }

    async fn wait_for_placement(
        &self,
        plan: &crate::plans::PlanSnapshot,
        submission: &Submission,
        journal: &ExecutionJournal,
        cancel: &CancellationToken,
        shutdown: &CancellationToken,
        resumable: bool,
    ) -> Result<WorkspacePlacement> {
        let Some(placement) = self
            .admission
            .as_ref()
            .and_then(|policy| policy.placement())
        else {
            return Ok(WorkspacePlacement::Unrestricted);
        };
        let id = &journal.job_id;
        let interrupted_effects = journal.checkpoint != json!({}) || self.store.connection()?.query_row(
            "SELECT EXISTS(SELECT 1 FROM events WHERE job_id=? AND kind='policy_placement_authorized')",
            [id], |row| row.get::<_, bool>(0),
        )?;
        let authorize = async {
            loop {
                let result = self
                    .authorize_placement(
                        id,
                        plan.revision,
                        submission,
                        &plan.engine_digest,
                        !interrupted_effects,
                    )
                    .await;
                if self.store.plan(id)?.revision != plan.revision {
                    return Err(Error::new(
                        "placement_revision_changed",
                        "Workflow revision changed during Runner placement review",
                    ));
                }
                match result {
                    Err(error)
                        if admission::retryable(&error) || error.code == "suite_unavailable" =>
                    {
                        tokio::time::sleep(Duration::from_secs(1)).await;
                    }
                    result => return result,
                }
            }
        };
        let interrupted = async {
            cancel.cancelled().await;
            if !self.store.get(id)?.cancel_requested && resumable {
                return Err(Error::new(
                    "suspended",
                    "Workflow suspended during Runner placement review",
                ));
            }
            if interrupted_effects {
                // User cancellation needs the reviewed Runner to reconcile owner effects.
                shutdown.cancelled().await;
                return Err(Error::new(
                    "effect_uncertain",
                    "Runner stopped before retained effects could be reconciled",
                ));
            }
            Err(Error::new(
                "cancelled",
                "Workflow cancelled during Runner placement review",
            ))
        };
        let decision = tokio::select! {
            biased;
            error = interrupted => error,
            error = job_budget::wait_for_workflow_deadline(&self.store, id, "Runner placement"), if !interrupted_effects => Err(error),
            result = authorize => result,
        };
        let (decision, workspace) = match decision {
            Ok(Some(decision)) => decision,
            Ok(None) => {
                return Err(Error::new(
                    "configuration",
                    "Runner placement review is required",
                ));
            }
            Err(mut error)
                if interrupted_effects
                    && matches!(
                        error.code.as_str(),
                        "policy_denied" | "provider_workspace_changed"
                    ) =>
            {
                error.code = "effect_uncertain".into();
                return Err(error);
            }
            Err(error) => return Err(error),
        };
        let db = self.store.connection()?;
        crate::store::event(
            &db,
            id,
            "policy_placement_authorized",
            &json!({
                "decision_id": decision, "plan_revision": plan.revision,
                "runner_placement": placement, "attempt_id": journal.attempt_id,
                "provider_workspace": workspace,
            }),
        )?;
        Ok(WorkspacePlacement::Reviewed(workspace))
    }

    fn require_child_budget(&self, parent: &str) -> Result<()> {
        if !self
            .admission
            .as_ref()
            .is_some_and(|policy| policy.child_budgets())
        {
            let db = self.store.connection()?;
            if crate::job_budget::token_meter_required(&db, parent)? {
                return Err(Error::new(
                    "budget_token_meter_required",
                    "A child of this workflow requires Runner child budget admission",
                ));
            }
            if crate::job_budget::recovery_required(&db, parent)? {
                return Err(Error::new(
                    "budget_owner_conflict",
                    "A child of this protected workflow requires Runner child budget admission",
                ));
            }
        }
        Ok(())
    }

    fn submission_pin(&self, submission: &Submission) -> Result<String> {
        if let Some(version) = Composition::version(&submission.workflow) {
            let body = Composition::parse(&submission.workflow)?.body(submission)?;
            self.execution_pin(&body, Some(version))
        } else {
            self.execution_pin(submission, None)
        }
    }

    async fn prepare_submission(
        &self,
        input: &Submission,
        template: bool,
    ) -> Result<(String, crate::composition::CompositionBounds)> {
        let version = Composition::version(&input.workflow);
        let composition = version
            .map(|_| Composition::parse(&input.workflow))
            .transpose()?;
        if let Some(composition) = &composition {
            for body in composition.templates(input) {
                self.engine.preflight_template(&body).await?;
            }
        }
        let body = composition
            .as_ref()
            .map(|plan| plan.body(input))
            .transpose()?;
        let submission = body.as_ref().unwrap_or(input);
        if template {
            if composition.is_none() {
                self.engine.preflight_template(submission).await?;
            }
        } else {
            self.engine.preflight(submission).await?;
        }
        let bounds = composition
            .as_ref()
            .map(Composition::bounds)
            .unwrap_or_default();
        Ok((self.execution_pin(submission, version)?, bounds))
    }

    async fn dispatch_compositions(&self, shutdown: CancellationToken) -> Result<()> {
        loop {
            for id in self.store.waiting_compositions()? {
                let state = self.store.waiting_composition(&id)?;
                tokio::select! {
                    _ = shutdown.cancelled() => return Ok(()),
                    result = self.advance_composition(state) => result?,
                }
            }
            tokio::select! {
                _ = shutdown.cancelled() => return Ok(()),
                _ = tokio::time::sleep(Duration::from_millis(100)) => {},
            }
        }
    }

    async fn advance_composition(&self, state: Waiting) -> Result<()> {
        let parent = &state.parent;
        let failure = |outcome, code: &str, message: &str| {
            self.store.settle_composition(
                &state,
                outcome,
                None,
                Some(json!({"code":code,"message":message})),
            )
        };
        if parent.cancel_requested {
            let mut pending = false;
            let mut uncertain = false;
            for id in self.store.stop_composition(&parent.id)? {
                let child = self.store.get(&id)?;
                if child.state.settled() {
                    uncertain |= child.state == JobState::Uncertain;
                    continue;
                }
                let child = self.store.cancel(&id, false, None)?;
                self.signal_cancellation(&child)?;
                pending |= !child.state.settled();
                uncertain |= child.state == JobState::Uncertain;
            }
            if !pending {
                if uncertain {
                    return failure(
                        JobState::Uncertain,
                        "effect_uncertain",
                        "Subworkflow cancellation remains unconfirmed",
                    );
                }
                self.store
                    .settle_composition(&state, JobState::Cancelled, None, None)?;
            }
            return Ok(());
        }
        if state.held || state.recovery_pending {
            return Ok(());
        }

        let composition = Composition::parse(&parent.submission.workflow)?;
        if state.index > 0 {
            let checkpoint = self.store.checkpoint(&parent.id)?;
            if !checkpoint["published_output_chain"].is_string() {
                return match self
                    .recover_publications(&state, &composition, &checkpoint)
                    .await
                {
                    Ok(()) => Ok(()),
                    Err(error) if output_verification_waits(&error) => Ok(()),
                    Err(error) if error.code == "storage" => Err(error),
                    Err(error) => failure(JobState::Blocked, &error.code, &error.message),
                };
            }
        }
        let Some(call) = composition.calls().get(state.index) else {
            let result = json!({"body":state.body,"calls":state.aliases});
            if serde_json::to_vec(&result)?.len() > MAX_RESPONSE_BYTES / 2 {
                return failure(
                    JobState::Failed,
                    "result_limit",
                    "Workflow output exceeds 8 MiB",
                );
            }
            return self
                .store
                .settle_composition(&state, JobState::Completed, Some(result), None);
        };
        if let Some(request) = &call.approval {
            use crate::human::WaitState;
            match self.store.human_gate(&parent.id, &call.id, request)? {
                WaitState::Pending | WaitState::Cancelled => return Ok(()),
                WaitState::Approved => (),
                WaitState::Rejected => {
                    return failure(
                        JobState::Failed,
                        "human_rejected",
                        "Workflow approval was rejected",
                    );
                }
                WaitState::Expired => {
                    return failure(
                        JobState::Failed,
                        "human_wait_expired",
                        "Workflow approval expired",
                    );
                }
            }
        }
        if let Some(iteration) = &call.iteration {
            return self
                .advance_iteration(&state, &composition, call, iteration)
                .await;
        }
        let (key, child) = self
            .store
            .reserve_composition_call(&parent.id, &call.id, None)?;
        if let Some(id) = child {
            let child = self.store.get(&id)?;
            return match child.state {
                JobState::Queued | JobState::Running => Ok(()),
                JobState::Uncertain if crate::job_budget::waiting_for_recovery(&child) => Ok(()),
                JobState::Uncertain => failure(JobState::Uncertain, "subworkflow_uncertain", &id),
                JobState::Blocked => failure(JobState::Blocked, "subworkflow_blocked", &id),
                JobState::Failed | JobState::Cancelled => {
                    failure(JobState::Failed, "subworkflow_failed", &id)
                }
                JobState::Completed => {
                    self.publish_composition_call(&state, &composition, call, vec![id])
                        .await
                }
            };
        }
        if parent.engine_digest != self.submission_pin(&parent.submission)? {
            return failure(
                JobState::Blocked,
                "engine_changed",
                "Composition execution environment changed before child admission",
            );
        }
        let (child, fingerprint, permit, release) = match self
            .prepare_composition_child(&state, &composition, call, key, None, None)
            .await
        {
            Ok(prepared) => prepared,
            Err(error) if output_verification_waits(&error) => return Ok(()),
            Err(error)
                if matches!(
                    error.code.as_str(),
                    "policy_denied"
                        | "policy_scope"
                        | "workflow_token_meter_gap"
                        | job_budget::DEADLINE_EXCEEDED
                        | job_budget::BUDGET_DISPATCH_BLOCKED
                ) =>
            {
                return self.store.settle_composition(
                    &state,
                    JobState::Blocked,
                    None,
                    Some(json!(error)),
                );
            }
            Err(error) => return failure(JobState::Failed, &error.code, &error.message),
        };
        match self.store.composition_child(
            &state,
            &call.id,
            None,
            child,
            &fingerprint,
            permit.decision.as_deref(),
            permit.budget_request.as_ref(),
            release.as_ref(),
        ) {
            Ok(true) => self.wake.notify_one(),
            Ok(false) => (),
            Err(error) if error.code == job_budget::DEADLINE_EXCEEDED => {
                return self.store.settle_composition(
                    &state,
                    JobState::Blocked,
                    None,
                    Some(json!(error)),
                );
            }
            Err(error) if error.code == "cancelled" => {
                return failure(JobState::Failed, &error.code, &error.message);
            }
            Err(error) => return Err(error),
        }
        Ok(())
    }

    async fn verify_composition_handoff(
        &self,
        parent: &Job,
        operation: &Value,
        inputs: &Value,
        proof: &ReportProof,
    ) -> Result<Option<(String, String)>> {
        if proof.attempts.is_empty() {
            return Ok(None);
        }
        let attempt = parent.attempt_id.clone().ok_or_else(|| {
            Error::new("input_mapping", "The composition has no retained attempt")
        })?;
        let binding = digest(&json!([&parent.id, &attempt, operation, inputs, proof]))?;
        self.engine
            .verify_output_handoff(json!({
                "job_id":parent.id, "inputs":inputs, "proof":proof, "binding":binding,
            }))
            .await?;
        Ok(Some((attempt, binding)))
    }

    async fn recover_publications(
        &self,
        state: &Waiting,
        composition: &Composition,
        checkpoint: &Value,
    ) -> Result<()> {
        let calls = composition
            .calls()
            .get(..state.index)
            .ok_or_else(publication_conflict)?;
        if state.aliases.as_object().map(|aliases| aliases.len()) != Some(calls.len())
            || checkpoint.get("published_output_chain").is_some()
        {
            return Err(publication_conflict());
        }
        let mut publications = Vec::new();
        for call in calls {
            let collection = call
                .iteration
                .as_ref()
                .map(|iteration| composition.collection(state, iteration))
                .transpose()?;
            let items = collection.as_ref().and_then(|value| value.as_array());
            let mut ids = Vec::new();
            for index in 0..items.map_or(1, Vec::len) {
                let item = items.map(|values| (index, &values[index]));
                let key = composition_key(&state.parent.id, &call.id, item.map(|(i, _)| i))?;
                let expected = composition.child(state, call, key, item)?;
                let child = self
                    .store
                    .existing(&expected.key, &expected.digest()?)?
                    .ok_or_else(publication_conflict)?;
                if child.submission.digest()? != child.request_digest {
                    return Err(publication_conflict());
                }
                ids.push(child.id);
            }
            let publication = self
                .collect_publication(state, composition, call, ids)
                .await?;
            publications.push((call, publication));
        }
        self.store
            .recover_publications(state, checkpoint, &publications)
    }

    async fn collect_publication(
        &self,
        state: &Waiting,
        composition: &Composition,
        call: &Call,
        ids: Vec<String>,
    ) -> Result<Publication> {
        let mut ports = BTreeMap::new();
        let mut sources = Vec::new();
        for (index, id) in ids.iter().enumerate() {
            let child = self.store.get(id)?;
            sources.push(
                job_budget::output_source(self.admission.as_deref(), &self.store, &child).await?,
            );
            let checkpoint = self.store.checkpoint(id)?;
            let proof = composition.call_provenance(call, &child, &checkpoint)?;
            if !proof.is_empty() {
                ports.insert(index, proof);
            }
        }
        // Stream large mapped children instead of retaining every job in memory.
        let mut children = sources.iter().map(|source| {
            let child = self.store.get(&source.job_id)?;
            source.verify(&child)?;
            Ok(child)
        });
        let (output, provenance) = if let Some(iteration) = &call.iteration {
            let checkpoint = self.store.checkpoint(&state.parent.id)?;
            let evidence = composition.provenance(&state.parent.id, &state.body, &checkpoint)?;
            (
                call.iteration_output(children)?,
                CallProvenance::Mapped {
                    items: ports,
                    collection: evidence.collection_proof(iteration)?,
                },
            )
        } else {
            let child = children.next().ok_or_else(publication_conflict)??;
            (
                call.publish(&child)?,
                CallProvenance::Single(ports.remove(&0).unwrap_or_default()),
            )
        };
        let release = self
            .verify_composition_handoff(
                &state.parent,
                &json!(["call_output", call.id]),
                &output,
                &provenance.fields(),
            )
            .await?
            .map(|(_, binding)| binding);
        Ok(Publication {
            output,
            provenance,
            sources,
            release,
        })
    }

    async fn publish_composition_call(
        &self,
        state: &Waiting,
        composition: &Composition,
        call: &Call,
        ids: Vec<String>,
    ) -> Result<()> {
        let outcome = async {
            let publication = self
                .collect_publication(state, composition, call, ids)
                .await?;
            self.store.publish_call(state, &call.id, publication)
        }
        .await;
        match outcome {
            Err(error) if output_verification_waits(&error) => Ok(()),
            Err(error) if error.code == "workflow_token_meter_gap" => self
                .store
                .settle_composition(state, JobState::Blocked, None, Some(json!(error))),
            Err(error) if error.code != "storage" => {
                self.store
                    .settle_composition(state, JobState::Failed, None, Some(json!(error)))
            }
            outcome => outcome,
        }
    }

    async fn prepare_composition_child(
        &self,
        state: &Waiting,
        composition: &Composition,
        call: &Call,
        key: String,
        item: Option<(usize, &Value)>,
        item_count: Option<usize>,
    ) -> Result<(
        Submission,
        String,
        AdmissionPermit<'_>,
        Option<CompositionRelease>,
    )> {
        job_budget::check_workflow_deadline(
            &*self.store.connection()?,
            &state.parent.id,
            "subworkflow admission",
        )?;
        let child = composition.child(state, call, key, item)?;
        child.validate_envelope()?;
        let mut facts = json!({"call_id":call.id,
            "item_index":item.map_or(-1, |(index, _)| index as i64),
            "item_count":item_count.unwrap_or(1),
            "parallelism":call.iteration.as_ref().map_or(1, |iteration| iteration.parallelism)});
        if state.hold_generation != 0 {
            facts["dispatch_generation"] = json!(state.hold_generation);
        }
        let checkpoint = self.store.checkpoint(&state.parent.id)?;
        let evidence = composition.provenance(&state.parent.id, &state.body, &checkpoint)?;
        let (proof, inputs) = evidence.child_inputs(call, item.map(|(index, _)| index))?;
        let attempt = state
            .parent
            .attempt_id
            .as_ref()
            .ok_or_else(|| Error::new("input_mapping", "Missing composition attempt"))?;
        let chain = &checkpoint["published_output_chain"];
        if state.index != 0 && !chain.is_string() {
            return Err(Error::new(
                "input_mapping",
                "Missing earlier composition output receipts",
            ));
        }
        let producer = json!({
            "kind":"composition", "job_id":state.parent.id, "attempt_id":attempt,
            "result_digest":digest(&state.body)?, "budget_decision_id":null,
            "binding_digest":digest(&json!([&state.parent.id,attempt,chain,&child.key,&child.inputs]))?,
        });
        facts["parent_attempt_id"] = json!(attempt);
        facts["producer_output"] = producer.clone();
        let binding = self
            .verify_composition_handoff(
                &state.parent,
                &json!(["child_input", child.key]),
                &child.inputs,
                &proof,
            )
            .await?
            .map(|(_, binding)| binding);
        if let Some(binding) = &binding {
            facts["output_release_digest"] = json!(binding);
        }
        let release = CompositionRelease {
            binding,
            parent_attempt_id: attempt.clone(),
            inputs,
            producer,
        };
        let (fingerprint, bounds) = self.prepare_submission(&child, false).await?;
        facts["composition_bounds"] = bounds.evidence();
        let permit = self
            .authorize_child(
                "runner.subworkflow.admit",
                &state.parent,
                &child,
                &fingerprint,
                facts,
            )
            .await?;
        job_budget::verify_composition_budgets(
            self.admission.as_deref(),
            &self.store,
            &state.parent.id,
            true,
            "subworkflow admission",
        )
        .await?;
        Ok((child, fingerprint, permit, Some(release)))
    }

    async fn authorize_child(
        &self,
        operation: &'static str,
        parent: &Job,
        child: &Submission,
        fingerprint: &str,
        mut context: Value,
    ) -> Result<AdmissionPermit<'_>> {
        self.require_child_budget(&parent.id)?;
        let emergency = child.metadata.get(EMERGENCY_CAPACITY_METADATA);
        if emergency.is_some()
            && !self
                .admission
                .as_ref()
                .is_some_and(|policy| policy.child_budgets())
        {
            return Err(Error::new(
                "budget_owner_conflict",
                "An emergency continuation requires Runner child budgets",
            ));
        }
        let Some(policy) = &self.admission else {
            return Ok(AdmissionPermit::default());
        };
        policy.validate_scope(child)?;
        let guard = self.admission_lock.lock().await;
        let lineage = self.store.admission_lineage(&parent.id)?;
        context
            .as_object_mut()
            .expect("internal admission facts")
            .extend(
                lineage
                    .as_object()
                    .expect("owner admission lineage")
                    .clone(),
            );
        let root = &child.workflow["root"];
        let prepared = Composition::version(&child.workflow).is_some();
        context["target_format"] = json!(if prepared { "composition" } else { "inline" });
        context["definition_id"] = if prepared {
            root["definitionId"].clone()
        } else {
            json!("")
        };
        context["definition_digest"] = if prepared {
            root["digest"].clone()
        } else {
            json!("")
        };
        let material = child.workflow_material()?;
        context["workflow_digest"] = material["workflow_digest"].clone();
        context["workflow_material"] = material;
        if operation == "runner.continuation.admit" && child.metadata[SAVED_CONTINUATION] == true {
            context["saved_workflow_reference"] = child.metadata[SAVED_WORKFLOW_REF].clone();
        }
        let submission_digest = child.digest()?;
        let intent = digest(&json!([
            submission_digest,
            fingerprint,
            context["producer_output"],
            context["output_release_digest"]
        ]))?;
        // Authorize the parent's disclosure independently of destination
        // admission. Use a stable selection across repeated destination reviews.
        let mut resource_grant = None;
        if operation == "runner.continuation.admit" {
            let plan = self.store.plan(&parent.id)?;
            if let Some(resources) =
                crate::continuation_resources::evidence(&plan.workflow, &child.workflow)?
            {
                let attempt = parent
                    .attempt_id
                    .as_deref()
                    .ok_or_else(|| Error::new("resource_scope", "Missing parent attempt"))?;
                context["parent_attempt_id"] = json!(attempt);
                context["continuation_resources"] = resources.clone();
                let decision = policy
                    .authorize_child(
                        &self.store,
                        Admission {
                            operation: "runner.continuation.share",
                            parent_id: &parent.id,
                            key: &child.key,
                            intent: &intent,
                            context: context.clone(),
                        },
                    )
                    .await?;
                resource_grant = Some(crate::continuation_resources::Grant {
                    decision,
                    resources,
                    attempt: attempt.to_owned(),
                });
            }
        }
        let budget_context = policy.child_budgets().then(|| context.clone());
        let decision = policy
            .authorize_child(
                &self.store,
                Admission {
                    operation,
                    parent_id: &parent.id,
                    key: &child.key,
                    intent: &intent,
                    context,
                },
            )
            .await?;
        let budget_request = budget_context.map(|mut context| {
            context["conductor_operation"] = json!(operation);
            context["parent_job_id"] = json!(parent.id);
            context["child_policy_decision_id"] = json!(decision);
            if let Some(home) = &self.budget_home {
                context["runner_budget_home"] = json!(home);
                context["meter_submission_digest"] = json!(submission_digest);
            }
            if context.get("item_index").is_none() {
                context["item_index"] = json!(-1);
                context["item_count"] = json!(1);
                context["parallelism"] = json!(1);
            }
            policy.child_budget_request(&child.key, &intent, context, emergency)
        });
        Ok(AdmissionPermit {
            decision: Some(decision),
            resource_grant,
            budget_request,
            _guard: Some(guard),
        })
    }

    async fn advance_iteration(
        &self,
        state: &Waiting,
        composition: &Composition,
        call: &Call,
        iteration: &Iteration,
    ) -> Result<()> {
        let parent = &state.parent;
        let settle = |status, error: Error| {
            self.store
                .settle_composition(state, status, None, Some(json!(error)))
        };
        let collection = match composition.collection(state, iteration) {
            Ok(collection) => collection,
            Err(error) => return settle(JobState::Failed, error),
        };
        let items = collection.as_array().expect("validated array");
        let links = self.store.composition_items(&parent.id, &call.id)?;
        let pending = links
            .values()
            .filter(|(_, status)| !status.settled())
            .count();

        // Already admitted siblings settle before the parent exposes its outcome.
        let child_fault = [
            JobState::Uncertain,
            JobState::Blocked,
            JobState::Failed,
            JobState::Cancelled,
        ]
        .into_iter()
        .find_map(|status| links.values().find(|(_, child)| *child == status));
        if let Some((id, status)) = child_fault {
            if *status == JobState::Uncertain
                && crate::job_budget::waiting_for_recovery(&self.store.get(id)?)
            {
                return Ok(());
            }
            let (state, code) = match status {
                JobState::Uncertain => (JobState::Uncertain, "subworkflow_uncertain"),
                JobState::Blocked => (JobState::Blocked, "subworkflow_blocked"),
                _ => (JobState::Failed, "subworkflow_failed"),
            };
            return if pending == 0 {
                settle(state, Error::new(code, id))
            } else {
                Ok(())
            };
        }
        if let Some((status, error)) = self.store.iteration_fault(&parent.id, &call.id)? {
            return if pending == 0 {
                settle(status, error)
            } else {
                Ok(())
            };
        }
        if links.len() == items.len() && pending == 0 {
            let ids = links.into_values().map(|(id, _)| id).collect();
            return self
                .publish_composition_call(state, composition, call, ids)
                .await;
        }
        if links.len() == items.len() || pending >= iteration.parallelism {
            return Ok(());
        }

        let record_fault = |status, error: Error| {
            self.store
                .record_iteration_fault(state, &call.id, status, &error)
        };
        let body = composition.body(&parent.submission)?;
        if parent.engine_digest
            != self.execution_pin(&body, Composition::version(&parent.submission.workflow))?
        {
            return record_fault(
                JobState::Blocked,
                Error::new(
                    "engine_changed",
                    "Composition execution environment changed before item admission",
                ),
            );
        }
        if links.is_empty() {
            for (index, value) in items.iter().enumerate() {
                if let Err(mut error) = iteration.validate_item(value).and_then(|()| {
                    composition
                        .child_inputs(state, call, Some((index, value)))
                        .map(|_| ())
                }) {
                    error.details = Some(json!({"call":call.id,"index":index}));
                    return settle(JobState::Failed, error);
                }
            }
        }
        for (index, value) in items
            .iter()
            .enumerate()
            .filter(|(index, _)| !links.contains_key(index))
            .take(iteration.parallelism.saturating_sub(pending))
        {
            let (key, _) =
                self.store
                    .reserve_composition_call(&parent.id, &call.id, Some(index))?;
            let (child, pin, permit, release) = match self
                .prepare_composition_child(
                    state,
                    composition,
                    call,
                    key,
                    Some((index, value)),
                    Some(items.len()),
                )
                .await
            {
                Ok(prepared) => prepared,
                Err(error) if output_verification_waits(&error) => return Ok(()),
                Err(error)
                    if matches!(
                        error.code.as_str(),
                        "policy_denied"
                            | "policy_scope"
                            | "workflow_token_meter_gap"
                            | job_budget::DEADLINE_EXCEEDED
                            | job_budget::BUDGET_DISPATCH_BLOCKED
                    ) =>
                {
                    return record_fault(JobState::Blocked, error);
                }
                Err(error) => return record_fault(JobState::Failed, error),
            };
            match self.store.composition_child(
                state,
                &call.id,
                Some(index),
                child,
                &pin,
                permit.decision.as_deref(),
                permit.budget_request.as_ref(),
                release.as_ref(),
            ) {
                Ok(true) => self.wake.notify_one(),
                Ok(false) => return Ok(()),
                Err(error) if error.code == job_budget::DEADLINE_EXCEEDED => {
                    return record_fault(JobState::Blocked, error);
                }
                Err(error) if error.code == "cancelled" => {
                    return record_fault(JobState::Failed, error);
                }
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    async fn sync_dispatch_reviews(
        &self,
        policy: Arc<AdmissionPolicy>,
        shutdown: CancellationToken,
    ) -> Result<()> {
        let mut after = String::new();
        let mut after_continuation = String::new();
        loop {
            let pending = self.store.dispatch_review_updates(&after)?;
            if pending.is_empty() {
                after.clear();
            }
            for update in pending {
                let receipt = tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => return Ok(()),
                    receipt = policy.sync_dispatch_reviews(&update) => receipt,
                };
                after.clone_from(&update.job_id);
                // Keep the update queued when Sentinel is unreachable or predates this route.
                if receipt.is_err() {
                    break;
                }
                self.store.report_dispatch_review_update(&update)?;
            }
            let continuations = self
                .store
                .closed_continuation_reviews(&after_continuation)?;
            if continuations.is_empty() {
                after_continuation.clear();
            }
            for target in continuations {
                let receipt = tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => return Ok(()),
                    receipt = policy.close_continuation_review(&target) => receipt,
                };
                after_continuation.clone_from(&target.continuation_id);
                if receipt.is_err() {
                    break;
                }
                self.store
                    .report_continuation_review_closed(&target.continuation_id)?;
            }
            tokio::select! {
                _ = shutdown.cancelled() => return Ok(()),
                _ = tokio::time::sleep(Duration::from_millis(250)) => (),
            }
        }
    }

    async fn sync_control_reviews(
        &self,
        policy: Arc<AdmissionPolicy>,
        shutdown: CancellationToken,
    ) -> Result<()> {
        let mut after = String::new();
        loop {
            let (next, retired) = crate::workflow_control::retired_reviews(&self.store, &after)?;
            after = next;
            for review in retired {
                let receipt = tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => return Ok(()),
                    receipt = policy.close_control_review(&review) => receipt,
                };
                if receipt.is_err() {
                    after.clone_from(&review.operation_key);
                    break;
                }
                crate::workflow_control::record_review_closed(&self.store, &review)?;
            }
            tokio::select! {
                _ = shutdown.cancelled() => return Ok(()),
                _ = tokio::time::sleep(Duration::from_millis(250)) => (),
            }
        }
    }

    async fn dispatch_job_budgets(
        &self,
        policy: Arc<AdmissionPolicy>,
        shutdown: CancellationToken,
    ) -> Result<()> {
        let mut after = 0;
        loop {
            let page = self.store.job_budgets(after, 50, false)?;
            after = if page.len() == 50 {
                page.last().map_or(0, |item| item.seq)
            } else {
                0
            };
            // Release confirmed settlements before reserving capacity for queued jobs.
            for budget in page
                .iter()
                .filter(|item| item.decision_id.is_some())
                .chain(page.iter().filter(|item| item.decision_id.is_none()))
            {
                tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => return Ok(()),
                    result = async {
                        let _reporting = self.budget_reporting.lock().await;
                        budget.reconcile(&policy, &self.store, self.definitions.as_ref(), self.saved_workflows.as_ref(), &self.metering_home, self.engine.as_ref()).await
                    } => match result {
                        Ok(()) => self.wake.notify_one(),
                        Err(error) if admission::retryable(&error) || error.code == "definition_unavailable" => (),
                        Err(error) => return Err(error),
                    },
                }
            }
            tokio::select! {
                _ = shutdown.cancelled() => return Ok(()),
                _ = tokio::time::sleep(Duration::from_millis(250)) => (),
            }
        }
    }

    async fn flush_job_budgets(&self, policy: &AdmissionPolicy) -> Result<()> {
        let mut after = 0;
        loop {
            let page = self.store.job_budgets(after, 50, true)?;
            for budget in &page {
                let _reporting = self.budget_reporting.lock().await;
                match budget
                    .reconcile(
                        policy,
                        &self.store,
                        self.definitions.as_ref(),
                        self.saved_workflows.as_ref(),
                        &self.metering_home,
                        self.engine.as_ref(),
                    )
                    .await
                {
                    Ok(()) => (),
                    Err(error)
                        if admission::retryable(&error)
                            || error.code == "definition_unavailable" =>
                    {
                        ()
                    }
                    Err(error) => return Err(error),
                }
                after = budget.seq;
            }
            if page.len() < 50 {
                return Ok(());
            }
        }
    }

    async fn claim_job(&self, shutdown: &CancellationToken) -> Result<Option<Job>> {
        let mut after = 0;
        while !shutdown.is_cancelled() {
            match self.store.claim_next(after, None, true)? {
                Some(Claim::Ready(job)) => return Ok(Some(job)),
                Some(Claim::CheckChildBudget { id, sequence }) => {
                    after = sequence;
                    let verify = job_budget::verify_composition_budgets(
                        self.admission.as_deref(),
                        &self.store,
                        &id,
                        true,
                        "subworkflow dispatch",
                    );
                    let denial = tokio::select! {
                        _ = shutdown.cancelled() => return Ok(None),
                        status = verify => match status {
                            Ok(()) => None,
                            Err(error) if admission::retryable(&error) => continue,
                            Err(error) if matches!(error.code.as_str(),
                                job_budget::DEADLINE_EXCEEDED | job_budget::BUDGET_DISPATCH_BLOCKED) => Some(error),
                            Err(error) => return Err(error),
                        }
                    };
                    if let Some(Claim::Ready(job)) =
                        self.store
                            .claim_next(0, Some((&id, denial.as_ref())), true)?
                    {
                        return Ok(Some(job));
                    }
                }
                None if after != 0 => {
                    after = 0;
                    tokio::select! {
                        _ = shutdown.cancelled() => return Ok(None),
                        _ = self.wake.notified() => (),
                        _ = tokio::time::sleep(Duration::from_millis(250)) => (),
                    }
                }
                None => {
                    tokio::select! {
                        _ = shutdown.cancelled() => return Ok(None),
                        _ = self.wake.notified() => (),
                    }
                }
            }
        }
        Ok(None)
    }

    async fn work(&self, shutdown: CancellationToken) -> Result<()> {
        loop {
            if shutdown.is_cancelled() {
                return Ok(());
            }
            let Some(job) = self.claim_job(&shutdown).await? else {
                return Ok(());
            };
            let plan = self.store.plan(&job.id)?;
            let mut original = job.submission.clone();
            original.workflow = plan.workflow.clone();
            let composition = Composition::version(&original.workflow);
            let submission = if composition.is_some() {
                Composition::parse(&original.workflow)?.body(&original)?
            } else {
                original.clone()
            };
            if plan.engine_digest != self.execution_pin(&submission, composition)? {
                self.store.finish(&job.id,JobState::Blocked,None,Some(json!({"code":"engine_changed","message":"Pinned runtime configuration or operation contracts changed. Submit reviewed work under a new key."})))?;
                continue;
            }
            let cancel = CancellationToken::new();
            self.active
                .lock()
                .map_err(|_| Error::new("internal", "Active attempt lock poisoned"))?
                .insert(job.id.clone(), cancel.clone());
            self.wake.notify_one();
            // Closes the race between claiming the row and exposing its live token.
            if self.store.get(&job.id)?.cancel_requested || self.store.adoption_pending(&job.id)? {
                cancel.cancel();
            }
            let journal_failed = Arc::new(AtomicBool::new(false));
            let workflow_completed = Arc::new(AtomicBool::new(false));
            let completed = workflow_completed.clone();
            let failed = journal_failed.clone();
            let observer_store = self.store.clone();
            let observer_id = job.id.clone();
            let observer_cancel = cancel.clone();
            let observer = Arc::new(move |event: Value| {
                if event["event"] == "completed" {
                    completed.store(true, Ordering::SeqCst);
                }
                if let Err(error) = observer_store.record_attempt_event(
                    &observer_id,
                    &event,
                    observer_cancel.is_cancelled(),
                ) {
                    eprintln!("Cannot retain job event: {error}");
                    failed.store(true, Ordering::SeqCst);
                    observer_cancel.cancel();
                }
            });
            let checkpoint_store = self.store.clone();
            let checkpoint_id = job.id.clone();
            let cancel_store = self.store.clone();
            let cancel_id = job.id.clone();
            let resumable = self.engine.resumable(&submission);
            let policy = self
                .admission
                .as_ref()
                .filter(|policy| policy.effects() || policy.placement().is_some())
                .map(|policy| {
                    JobPolicy::new(policy.clone(), self.store.clone(), &job, &submission)
                        .map(Arc::new)
                })
                .transpose()?;
            let effect_policy = policy.clone().filter(|_| {
                self.admission
                    .as_ref()
                    .is_some_and(|policy| policy.effects())
            });
            let dispatch_control = Arc::new(
                crate::plans::PlanControl::new(
                    self.store.clone(),
                    job.id.clone(),
                    job.attempt_id.clone(),
                    cancel.clone(),
                )
                .with_budget_policy(self.admission.clone()),
            );
            let plan_control = (plan.revision > 0).then(|| dispatch_control.clone());
            let mut journal = ExecutionJournal {
                job_id: job.id.clone(),
                attempt_id: job.attempt_id.clone(),
                checkpoint: self.store.checkpoint(&job.id)?,
                persist: Arc::new(move |value| {
                    checkpoint_store
                        .save_checkpoint(&checkpoint_id, value)
                        .map_err(|error| {
                            Error::new(
                                "effect_uncertain",
                                format!("Checkpoint persistence failed: {}", error.message),
                            )
                        })
                }),
                cancel_requested: Arc::new(move || {
                    cancel_store
                        .get(&cancel_id)
                        .map_or(true, |job| job.cancel_requested)
                }),
                control: plan_control.clone(),
                legacy_chat_control: Some(dispatch_control),
                placement_policy: policy.clone().filter(|_| {
                    self.admission
                        .as_ref()
                        .is_some_and(|policy| policy.placement().is_some())
                }),
                binding_admission: Some(Arc::new(BindingAdmission {
                    policy: effect_policy.clone(),
                    budget_policy: self.admission.clone(),
                    store: self.store.clone(),
                    job_id: job.id.clone(),
                    attempt: job.attempt_id.clone(),
                    graph: submission.workflow["format"] == crate::graph::FORMAT,
                    control: plan_control,
                })),
                policy: effect_policy,
                workspace_placement: WorkspacePlacement::Unrestricted,
            };
            let execution = async {
                journal.workspace_placement = self
                    .wait_for_placement(&plan, &original, &journal, &cancel, &shutdown, resumable)
                    .await
                    .map_err(admission::effect_failure)?;
                self.engine
                    .execute_journaled(submission, observer, cancel.clone(), journal)
                    .await
            };
            tokio::pin!(execution);
            let outcome = tokio::select! {
                value = &mut execution => Some(value),
                _ = shutdown.cancelled() => {
                    if !resumable { self.store.cancel(&job.id, false, None)?; }
                    cancel.cancel();
                    tokio::time::timeout(Duration::from_secs(10), &mut execution).await.ok()
                }
            };
            let suspended = matches!(&outcome, Some(Err(error)) if error.code == "placement_revision_changed")
                || (resumable
                    && (shutdown.is_cancelled() || self.store.adoption_pending(&job.id)?)
                    && !self.store.get(&job.id)?.cancel_requested
                    && outcome.as_ref().is_none_or(
                        |value| matches!(value, Err(error) if error.code == "suspended"),
                    ));
            if composition.is_some()
                && !journal_failed.load(Ordering::SeqCst)
                && let Some(Ok(body)) = &outcome
                && serde_json::to_vec(body)?.len() <= MAX_RESPONSE_BYTES / 2
            {
                self.store.park_composition(&job.id, body)?;
                self.active
                    .lock()
                    .map_err(|_| Error::new("internal", "Active attempt lock poisoned"))?
                    .remove(&job.id);
                continue;
            }
            let (state, result, error) = if journal_failed.load(Ordering::SeqCst) {
                (
                    JobState::Uncertain,
                    None,
                    Some(
                        json!({"code":"journal_failed","message":"Execution event persistence failed"}),
                    ),
                )
            } else if suspended {
                (JobState::Queued, None, None)
            } else {
                match outcome {
                    Some(Ok(result)) => {
                        if serde_json::to_vec(&result)?.len() > MAX_RESPONSE_BYTES / 2 {
                            (
                                JobState::Failed,
                                None,
                                Some(
                                    json!({"code":"result_limit","message":"Workflow output exceeds 8 MiB; return artifact references"}),
                                ),
                            )
                        } else {
                            (JobState::Completed, Some(result), None)
                        }
                    }
                    Some(Err(error)) => {
                        let state = if workflow_completed.load(Ordering::SeqCst)
                            || !error.cleanup_errors.is_empty()
                            || error.is_uncertain()
                        {
                            JobState::Uncertain
                        } else if error.code == "cancelled" {
                            JobState::Cancelled
                        } else if matches!(
                            error.code.as_str(),
                            "policy_denied"
                                | "policy_scope"
                                | "carrier_publication_denied"
                                | "provider_workspace_changed"
                        ) {
                            JobState::Blocked
                        } else {
                            JobState::Failed
                        };
                        (state, None, Some(serde_json::to_value(error)?))
                    }
                    None => (
                        JobState::Uncertain,
                        None,
                        Some(
                            json!({"code":"shutdown_timeout","message":"Cancellation/cleanup did not finish within 10 seconds; effects require inspection"}),
                        ),
                    ),
                }
            };
            if suspended && shutdown.is_cancelled() && state == JobState::Queued {
                self.store.suspend_after_shutdown(&job.id)?;
            } else {
                self.store.finish(&job.id, state, result, error)?;
            }
            self.active
                .lock()
                .map_err(|_| Error::new("internal", "Active attempt lock poisoned"))?
                .remove(&job.id);
            self.store.adopt_queued()?;
            self.wake.notify_one();
            if journal_failed.load(Ordering::SeqCst) {
                return Err(Error::new(
                    "storage",
                    "Worker stopped after event persistence failed",
                ));
            }
        }
    }
}

struct SocketFile(PathBuf);
impl Drop for SocketFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

pub(crate) async fn read_frame(stream: &mut Stream, max: usize) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    BufReader::new(stream)
        .take((max + 1) as u64)
        .read_until(b'\n', &mut bytes)
        .await?;
    if bytes.len() > max {
        return Err(Error::new(
            "request_limit",
            format!("Frame exceeds {max} bytes"),
        ));
    }
    if bytes.last() != Some(&b'\n') {
        return Err(Error::new(
            "protocol",
            "Expected a newline-terminated JSON frame",
        ));
    }
    Ok(bytes)
}
