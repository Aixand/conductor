use crate::{
    Error, Job, Result, Submission,
    composition::{Composition, Reference},
    model::digest,
    store::Store,
};
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{env, path::PathBuf, time::Duration};

pub(crate) fn admission_error(error: &Error) -> bool {
    matches!(
        error.code.as_str(),
        "definition_scope"
            | "definition_not_found"
            | "definition_digest_mismatch"
            | "definition_retired"
            | "definition_unavailable"
    )
}

pub(crate) struct DefinitionRegistry {
    database: PathBuf,
    scope: String,
}

pub(crate) struct SavedWorkflowRegistry {
    database: PathBuf,
    scope: String,
    identity: String,
}

pub(crate) const SAVED_WORKFLOW_REF: &str = "conductor.saved_workflow_ref";
pub(crate) const SAVED_CONTINUATION: &str = "conductor.saved_workflow_continuation";

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SavedReference {
    schema: String,
    scope: String,
    workflow_id: String,
    revision: i64,
    digest: String,
}

impl SavedWorkflowRegistry {
    pub fn from_environment() -> Result<Option<Self>> {
        let directory = env::var_os("RUNNER_SAVED_WORKFLOWS_HOME");
        let scope = env::var_os("RUNNER_SAVED_WORKFLOWS_SCOPE");
        let (directory, scope) = match (directory, scope) {
            (None, None) => return Ok(None),
            (Some(directory), Some(scope)) => (PathBuf::from(directory), scope.into_string().ok()),
            _ => return Err(saved_configuration()),
        };
        let scope = scope
            .filter(|scope| crate::admission::valid_id(scope))
            .ok_or_else(saved_configuration)?;
        if !directory.is_absolute() {
            return Err(saved_configuration());
        }
        let directory = directory
            .canonicalize()
            .map_err(|_| saved_configuration())?;
        if !directory.is_dir() || directory.to_str().is_none() {
            return Err(saved_configuration());
        }
        let database = directory.join("definitions.sqlite3");
        let connection = open_registry(&database)?;
        let identity = saved_registry_identity(&connection)?;
        Ok(Some(Self {
            database,
            scope,
            identity,
        }))
    }

    pub fn capability(&self) -> Value {
        json!({ "version": 1, "scope": self.scope, "identity": self.identity })
    }

    fn lock(&self) -> Result<Connection> {
        let connection = lock_registry(&self.database)?;
        if saved_registry_identity(&connection)? != self.identity {
            return Err(unavailable());
        }
        Ok(connection)
    }

    fn verify_active(&self, connection: &Connection, tagged: &Value) -> Result<SavedReference> {
        let reference: SavedReference =
            serde_json::from_value(tagged.clone()).map_err(|_| invalid_saved_reference())?;
        if reference.schema != "aixand.saved-workflow-ref/v1"
            || reference.revision < 1
            || uuid::Uuid::parse_str(&reference.workflow_id).is_err()
            || reference.digest.len() != 64
            || !reference
                .digest
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(invalid_saved_reference());
        }
        if reference.scope != self.scope {
            return Err(Error::new(
                "definition_scope",
                "Saved workflow belongs to a different registry scope",
            ));
        }
        let found: Option<Option<i64>> = connection
            .query_row(
                "SELECT retired_at FROM saved_workflow_revisions
                 WHERE scope=? AND id=? AND revision=? AND digest=?",
                params![
                    reference.scope,
                    reference.workflow_id,
                    reference.revision,
                    reference.digest
                ],
                |row| row.get(0),
            )
            .optional()
            .map_err(|_| unavailable())?;
        match found {
            Some(None) => Ok(reference),
            Some(Some(_)) => Err(Error::new(
                "definition_retired",
                "This saved workflow revision has been retired",
            )),
            None => Err(Error::new(
                "definition_not_found",
                "The exact saved workflow revision is unavailable in the registry",
            )),
        }
    }
}

pub(crate) fn saved_executable_mismatch() -> Error {
    Error::new(
        "definition_digest_mismatch",
        "The submission differs from the retained saved workflow executable",
    )
}

#[derive(Debug)]
struct VerifiedSavedStorage {
    #[cfg(windows)]
    _directory: undercurrent_platform_windows::PinnedPath,
    #[cfg(windows)]
    _files: Vec<std::fs::File>,
}

const SAVED_SQLITE_FILES: [&str; 4] = ["", "-wal", "-shm", "-journal"];

#[cfg(unix)]
fn verify_private_saved_registry(database: &std::path::Path) -> Result<VerifiedSavedStorage> {
    use std::os::unix::fs::MetadataExt;

    let owner = rustix::process::geteuid().as_raw();
    let directory = database.parent().ok_or_else(unavailable)?;
    let info = std::fs::symlink_metadata(directory).map_err(|_| unavailable())?;
    if !info.is_dir() || info.uid() != owner || info.mode() & 0o077 != 0 {
        return Err(unavailable());
    }
    // Check past the owned directory too. A writable nonsticky ancestor could
    // allow another account to replace the path that SQLite is about to use.
    for ancestor in directory.ancestors().skip(1) {
        let info = std::fs::symlink_metadata(ancestor).map_err(|_| unavailable())?;
        if !info.is_dir()
            || (info.uid() != 0 && info.uid() != owner)
            || (info.mode() & 0o022 != 0 && info.mode() & 0o1000 == 0)
        {
            return Err(unavailable());
        }
    }
    let filename = database.file_name().ok_or_else(unavailable)?;
    for suffix in SAVED_SQLITE_FILES {
        let mut name = filename.to_os_string();
        name.push(suffix);
        let info = match std::fs::symlink_metadata(directory.join(name)) {
            Ok(info) => info,
            Err(error) if !suffix.is_empty() && error.kind() == std::io::ErrorKind::NotFound => {
                continue;
            }
            Err(_) => return Err(unavailable()),
        };
        if !info.is_file() || info.uid() != owner || info.mode() & 0o077 != 0 || info.nlink() != 1 {
            return Err(unavailable());
        }
    }
    Ok(VerifiedSavedStorage {})
}

#[cfg(windows)]
mod windows;

#[cfg(windows)]
fn verify_private_saved_registry(database: &std::path::Path) -> Result<VerifiedSavedStorage> {
    use undercurrent_platform_windows::PinnedPath;

    let directory = database.parent().ok_or_else(unavailable)?;
    let filename = database.file_name().ok_or_else(unavailable)?;
    let directory_pin = PinnedPath::directory(directory).map_err(|_| unavailable())?;
    windows::verify_access(directory_pin.file()).map_err(|_| unavailable())?;
    let mut files = Vec::new();
    for suffix in SAVED_SQLITE_FILES {
        let mut name = filename.to_os_string();
        name.push(suffix);
        match windows::open_state_file(&directory.join(name)) {
            Ok(file) => {
                windows::verify_access(&file).map_err(|_| unavailable())?;
                files.push(file);
            }
            Err(error) if !suffix.is_empty() && error.kind() == std::io::ErrorKind::NotFound => (),
            Err(_) => return Err(unavailable()),
        }
    }
    Ok(VerifiedSavedStorage {
        _directory: directory_pin,
        _files: files,
    })
}

fn verify_saved_executable(
    connection: &Connection,
    home: &str,
    submission: &Submission,
    reference: Option<&SavedReference>,
    registration_digest: Option<&str>,
) -> Result<bool> {
    let migrated = connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema
             WHERE type='table' AND name='saved_workflow_executables')",
            [],
            |row| row.get::<_, bool>(0),
        )
        .map_err(|_| unavailable())?;
    if !migrated {
        return Ok(false);
    }
    let bound = connection
        .query_row(
            "SELECT scope,workflow_id,revision,revision_digest,submission_digest
             FROM saved_workflow_executables WHERE runner_home=? AND submission_key=?",
            params![home, submission.key],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, String>(4)?,
                ))
            },
        )
        .optional()
        .map_err(|_| unavailable())?;
    let Some((scope, workflow_id, revision, revision_digest, submission_digest)) = bound else {
        return Ok(false);
    };
    let reference = reference.ok_or_else(saved_executable_mismatch)?;
    if reference.scope != scope
        || reference.workflow_id != workflow_id
        || reference.revision != revision
        || reference.digest != revision_digest
        || match registration_digest {
            Some(digest) => digest != submission_digest,
            None => submission.digest()? != submission_digest,
        }
    {
        return Err(saved_executable_mismatch());
    }
    Ok(true)
}

#[derive(Debug, Default)]
pub(crate) struct RegistryLease {
    // Release any filesystem pins before SQLite closes its journal files.
    saved_binding: Option<VerifiedSavedStorage>,
    saved: Option<Connection>,
    _definition: Option<Connection>,
    pub definition_checked: bool,
}

impl RegistryLease {
    pub fn saved_executable(&self) -> bool {
        self.saved_binding.is_some()
    }
}

pub(crate) fn lock_submission(
    definitions: Option<&DefinitionRegistry>,
    saved: Option<&SavedWorkflowRegistry>,
    submission: &Submission,
    root_budget_home: Option<&str>,
) -> Result<RegistryLease> {
    lock_submission_binding(
        definitions,
        saved,
        submission,
        root_budget_home.map(|home| (home, None)),
    )
}

pub(crate) fn lock_saved_continuation(
    saved: Option<&SavedWorkflowRegistry>,
    submission: &Submission,
    home: &str,
    registration_digest: &str,
) -> Result<RegistryLease> {
    let lease = lock_submission_binding(
        None,
        saved,
        submission,
        Some((home, Some(registration_digest))),
    )?;
    if !lease.saved_executable() {
        return Err(saved_executable_mismatch());
    }
    Ok(lease)
}

fn lock_submission_binding(
    definitions: Option<&DefinitionRegistry>,
    saved: Option<&SavedWorkflowRegistry>,
    submission: &Submission,
    binding: Option<(&str, Option<&str>)>,
) -> Result<RegistryLease> {
    let tagged = submission.metadata.get(SAVED_WORKFLOW_REF);
    let checks_definition = submission
        .metadata
        .get("conductor.definition_ref")
        .is_some()
        || Composition::version(&submission.workflow).is_some();
    if tagged.is_some() && checks_definition {
        return Err(invalid_saved_reference());
    }
    if tagged.is_some() && saved.is_none() {
        return Err(unavailable());
    }
    let mut lease = RegistryLease::default();
    if let Some(registry) = saved
        && (tagged.is_some() || binding.is_some())
    {
        // Establish pathname trust before SQLite opens the registry. A
        // legacy revision can still be read when no executable binding exists.
        lease.saved_binding =
            binding.and_then(|_| verify_private_saved_registry(&registry.database).ok());
        let connection = lease.saved.insert(registry.lock()?);
        let reference = tagged
            .map(|reference| registry.verify_active(connection, reference))
            .transpose()?;
        if let Some((home, registration_digest)) = binding
            && verify_saved_executable(
                connection,
                home,
                submission,
                reference.as_ref(),
                registration_digest,
            )?
        {
            if lease.saved_binding.is_none() {
                return Err(unavailable());
            }
        } else {
            lease.saved_binding = None;
        }
    }
    if let Some(registry) = definitions
        && checks_definition
    {
        // A Suite may expose both libraries through the same SQLite file.
        if let (Some(saved), Some(connection)) = (saved, &lease.saved)
            && saved.database == registry.database
        {
            registry.verify_active(connection, submission)?;
        } else {
            let connection = lock_registry(&registry.database)?;
            registry.verify_active(&connection, submission)?;
            lease._definition = Some(connection);
        }
        lease.definition_checked = true;
    }
    Ok(lease)
}

// Persist proof with the exact admitted composition snapshot. Merely enabling the
// registry on a reused Runner home cannot grant proof to jobs already there.
pub(crate) fn retain_registered_composition(
    connection: &Connection,
    job: &Job,
    registry_checked: bool,
) -> Result<()> {
    if registry_checked && Composition::version(&job.submission.workflow).is_some() {
        connection.execute(
            "INSERT INTO runner_registered_compositions(job_id,request_digest) VALUES (?,?)",
            params![job.id, job.request_digest],
        )?;
    }
    Ok(())
}

pub(crate) fn registered_composition(connection: &Connection, job: &Job) -> Result<bool> {
    Ok(connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM runner_registered_compositions WHERE job_id=? AND request_digest=?)",
        params![job.id, job.request_digest],
        |row| row.get(0),
    )?)
}

pub(crate) fn budget_definition(submission: &Submission) -> Option<&Value> {
    if Composition::version(&submission.workflow).is_some() {
        submission.workflow.get("root")
    } else {
        submission.metadata.get("conductor.definition_ref")
    }
}

fn open_registry(path: &PathBuf) -> Result<Connection> {
    let connection = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )
    .map_err(|_| unavailable())?;
    connection
        .busy_timeout(Duration::from_secs(5))
        .map_err(|_| unavailable())?;
    Ok(connection)
}

fn lock_registry(path: &PathBuf) -> Result<Connection> {
    let connection = open_registry(path)?;
    // Serialize registry retirement with Runner admission without modifying the registry.
    connection
        .execute_batch("BEGIN IMMEDIATE")
        .map_err(|_| unavailable())?;
    Ok(connection)
}

fn saved_registry_identity(connection: &Connection) -> Result<String> {
    let identity: String = connection
        .query_row(
            "SELECT identity FROM saved_workflow_registry WHERE singleton=1",
            [],
            |row| row.get(0),
        )
        .map_err(|_| unavailable())?;
    uuid::Uuid::parse_str(&identity).map_err(|_| unavailable())?;
    Ok(identity)
}

impl DefinitionRegistry {
    pub fn from_environment() -> Result<Option<Self>> {
        let directory = env::var_os("RUNNER_WORKFLOW_DEFINITIONS_HOME");
        let scope = env::var_os("RUNNER_WORKFLOW_DEFINITIONS_SCOPE");
        let (directory, scope) = match (directory, scope) {
            (None, None) => return Ok(None),
            (Some(directory), Some(scope)) => (PathBuf::from(directory), scope.into_string().ok()),
            _ => return Err(configuration()),
        };
        let scope = scope
            .filter(|scope| crate::admission::valid_id(scope))
            .ok_or_else(configuration)?;
        if !directory.is_absolute() {
            return Err(configuration());
        }
        let directory = directory.canonicalize().map_err(|_| configuration())?;
        if !directory.is_dir() || directory.to_str().is_none() {
            return Err(configuration());
        }
        Ok(Some(Self {
            database: directory.join("definitions.sqlite3"),
            scope,
        }))
    }

    fn verify_active(&self, connection: &Connection, submission: &Submission) -> Result<()> {
        let tagged = submission.metadata.get("conductor.definition_ref");
        let prepared = Composition::version(&submission.workflow).is_some();
        let mut lookup = connection
            .prepare_cached(
                "SELECT retired_at FROM workflow_definitions
                 WHERE scope=? AND definition_id=? AND digest=?",
            )
            .map_err(|_| unavailable())?;
        let mut verify = |reference: &Value| {
            let reference: Reference = serde_json::from_value(reference.clone()).map_err(|_| {
                Error::new(
                    "definition_digest_mismatch",
                    "Invalid workflow definition reference",
                )
            })?;
            if reference.scope != self.scope {
                return Err(Error::new(
                    "definition_scope",
                    "Workflow definition belongs to another scope",
                ));
            }
            if reference.schema != "aixand.workflow-definition-ref/v1" {
                return Err(Error::new(
                    "definition_digest_mismatch",
                    "Invalid workflow definition reference",
                ));
            }
            let found: Option<Option<i64>> = lookup
                .query_row(
                    params![reference.scope, reference.definition_id, reference.digest],
                    |row| row.get(0),
                )
                .optional()
                .map_err(|_| unavailable())?;
            match found {
                Some(None) => Ok(reference),
                Some(Some(_)) => Err(Error::new(
                    "definition_retired",
                    "This workflow definition revision has been retired",
                )),
                None => Err(Error::new(
                    "definition_not_found",
                    "The exact workflow definition revision is unavailable in the registry",
                )),
            }
        };
        if prepared {
            verify(&submission.workflow["root"])?;
            for definition in submission.workflow["definitions"]
                .as_array()
                .ok_or_else(|| {
                    Error::new(
                        "definition_digest_mismatch",
                        "Invalid prepared workflow definitions",
                    )
                })?
            {
                verify(&definition["reference"])?;
            }
        }
        if let Some(reference) = tagged {
            if prepared {
                return Err(Error::new(
                    "definition_digest_mismatch",
                    "A prepared composition carries its own definition references",
                ));
            }
            let reference = verify(reference)?;
            if digest(&submission.workflow)?.strip_prefix("sha256:")
                != Some(reference.digest.as_str())
            {
                return Err(Error::new(
                    "definition_digest_mismatch",
                    "Workflow does not match the published revision",
                ));
            }
        }
        Ok(())
    }
}

impl Store {
    pub(crate) fn bind_saved_workflow_registry(
        &self,
        registry: Option<&SavedWorkflowRegistry>,
    ) -> Result<()> {
        let identity = registry
            .map(|registry| {
                digest(&json!([
                    registry.database,
                    registry.scope,
                    registry.identity
                ]))
            })
            .transpose()?;
        let mut connection = self.connection()?;
        let transaction = connection.transaction()?;
        let retained: Option<String> = transaction
            .query_row(
                "SELECT identity FROM runner_saved_workflow_registry WHERE singleton=1",
                [],
                |row| row.get(0),
            )
            .optional()?;
        if retained.is_some() && retained != identity {
            return Err(Error::new(
                "configuration",
                "Runner home requires its original saved workflow registry and scope",
            ));
        }
        if let Some(identity) = identity {
            transaction.execute(
                "INSERT INTO runner_saved_workflow_registry(singleton,identity) VALUES (1,?) ON CONFLICT DO NOTHING",
                [identity],
            )?;
        }
        transaction.commit()?;
        Ok(())
    }

    pub(crate) fn bind_definition_registry(
        &self,
        registry: Option<&DefinitionRegistry>,
    ) -> Result<()> {
        let identity = registry
            .map(|registry| digest(&json!([registry.database, registry.scope])))
            .transpose()?;
        let mut connection = self.connection()?;
        let transaction = connection.transaction()?;
        let retained: Option<String> = transaction
            .query_row(
                "SELECT identity FROM runner_definition_registry WHERE singleton=1",
                [],
                |row| row.get(0),
            )
            .optional()?;
        if retained.is_some() && retained != identity {
            return Err(Error::new(
                "configuration",
                "Runner home requires its original workflow definition registry and scope",
            ));
        }
        if let Some(identity) = identity {
            transaction.execute(
                "INSERT INTO runner_definition_registry(singleton,identity) VALUES (1,?) ON CONFLICT DO NOTHING",
                [identity],
            )?;
        }
        transaction.commit()?;
        Ok(())
    }
}

fn configuration() -> Error {
    Error::new(
        "configuration",
        "Set an absolute RUNNER_WORKFLOW_DEFINITIONS_HOME and a valid RUNNER_WORKFLOW_DEFINITIONS_SCOPE",
    )
}

fn saved_configuration() -> Error {
    Error::new(
        "configuration",
        "Set an absolute RUNNER_SAVED_WORKFLOWS_HOME and a valid RUNNER_SAVED_WORKFLOWS_SCOPE",
    )
}

fn invalid_saved_reference() -> Error {
    Error::new(
        "definition_digest_mismatch",
        "Invalid saved workflow revision reference",
    )
}

fn unavailable() -> Error {
    Error::new(
        "definition_unavailable",
        "Runner could not verify the workflow definition registry",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn saved_fixture() -> Result<(
        tempfile::TempDir,
        Connection,
        SavedWorkflowRegistry,
        Submission,
    )> {
        let home = tempfile::tempdir()?;
        // The production registry uses a canonical directory. A temporary
        // directory can have an aliased ancestor or an inherited Windows ACL.
        #[cfg(unix)]
        let database = home.path().canonicalize()?.join("definitions.sqlite3");
        #[cfg(windows)]
        let database = {
            let directory = home.path().join("registry");
            let _pin = undercurrent_platform_windows::prepare_private_directory(&directory)?;
            let path = directory.join("definitions.sqlite3");
            undercurrent_platform_windows::create_private_file(&path)?;
            path
        };
        let publisher = Connection::open(&database)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(home.path(), std::fs::Permissions::from_mode(0o700))?;
            std::fs::set_permissions(&database, std::fs::Permissions::from_mode(0o600))?;
        }
        publisher.execute_batch(
            "CREATE TABLE saved_workflow_registry(singleton INTEGER, identity TEXT);
             CREATE TABLE saved_workflow_revisions(scope TEXT, id TEXT, revision INTEGER, digest TEXT, retired_at INTEGER);",
        )?;
        publisher.busy_timeout(Duration::ZERO)?;
        let identity = uuid::Uuid::new_v4().to_string();
        let workflow_id = uuid::Uuid::new_v4().to_string();
        let pin = "a".repeat(64);
        publisher.execute(
            "INSERT INTO saved_workflow_registry VALUES (1, ?)",
            [&identity],
        )?;
        publisher.execute(
            "INSERT INTO saved_workflow_revisions VALUES ('suite', ?, 2, ?, NULL)",
            params![workflow_id, pin],
        )?;
        let registry = SavedWorkflowRegistry {
            database,
            scope: "suite".into(),
            identity,
        };
        let submission = Submission {
            key: "saved-run".into(),
            workflow: json!({"format":"aixand.workflow-graph"}),
            inputs: json!({}),
            metadata: json!({SAVED_WORKFLOW_REF: {
                "schema":"aixand.saved-workflow-ref/v1","scope":"suite",
                "workflowId":workflow_id,"revision":2,"digest":pin,
            }}),
        };
        Ok((home, publisher, registry, submission))
    }

    #[cfg(windows)]
    #[test]
    fn saved_registry_rejects_links_and_shared_access_without_repairing_it() -> Result<()> {
        let (_home, publisher, registry, _) = saved_fixture()?;
        drop(publisher);
        let database = &registry.database;
        verify_private_saved_registry(database)?;
        let alias = database.with_extension("link");
        std::fs::hard_link(database, &alias)?;
        assert!(verify_private_saved_registry(database).is_err());
        std::fs::remove_file(alias)?;
        verify_private_saved_registry(database)?;
        let icacls =
            undercurrent_platform_windows::windows_directory()?.join("System32/icacls.exe");
        assert!(
            std::process::Command::new(icacls)
                .arg(database)
                .args(["/grant", "*S-1-5-32-545:R"])
                .status()?
                .success()
        );
        for _ in 0..2 {
            assert!(verify_private_saved_registry(database).is_err());
        }
        Ok(())
    }

    #[test]
    fn saved_registry_blocks_retirement_during_admission_and_stays_pinned() -> Result<()> {
        let (home, publisher, registry, submission) = saved_fixture()?;
        assert_eq!(
            lock_submission(None, None, &submission, None)
                .unwrap_err()
                .code,
            "definition_unavailable"
        );
        let lease = lock_submission(None, Some(&registry), &submission, None)?;
        let retire = || publisher.execute("UPDATE saved_workflow_revisions SET retired_at=1", []);
        assert_eq!(
            retire().unwrap_err().sqlite_error_code(),
            Some(rusqlite::ErrorCode::DatabaseBusy),
        );
        drop(lease);
        assert_eq!(retire()?, 1);
        assert_eq!(
            lock_submission(None, Some(&registry), &submission, None)
                .unwrap_err()
                .code,
            "definition_retired"
        );
        let jobs = home.path().join("jobs.sqlite3");
        Store::open(&jobs)?.bind_saved_workflow_registry(Some(&registry))?;
        assert_eq!(
            Store::open(&jobs)?
                .bind_saved_workflow_registry(None)
                .unwrap_err()
                .code,
            "configuration"
        );
        Ok(())
    }

    #[test]
    fn saved_executable_proof_requires_current_exact_home_key_and_submission() -> Result<()> {
        let (_home, publisher, registry, submission) = saved_fixture()?;
        let runner_home = Some("runner-fixture");
        let admit = |submission: &Submission, home: Option<&str>| {
            lock_submission(None, Some(&registry), submission, home)
        };
        // A registry from before executable binding can still admit legacy submissions.
        assert!(!admit(&submission, runner_home)?.saved_executable());
        publisher.execute_batch(
            "CREATE TABLE saved_workflow_executables(
                runner_home TEXT NOT NULL, submission_key TEXT NOT NULL, scope TEXT NOT NULL,
                workflow_id TEXT NOT NULL, revision INTEGER NOT NULL, revision_digest TEXT NOT NULL,
                submission_digest TEXT NOT NULL, PRIMARY KEY(runner_home, submission_key));",
        )?;
        assert!(!admit(&submission, runner_home)?.saved_executable());
        let reference = &submission.metadata[SAVED_WORKFLOW_REF];
        let executable = submission.digest()?;
        publisher.execute(
            "INSERT INTO saved_workflow_executables VALUES (?,?,?,?,?,?,?)",
            params![
                runner_home,
                submission.key,
                reference["scope"].as_str(),
                reference["workflowId"].as_str(),
                reference["revision"].as_i64(),
                reference["digest"].as_str(),
                executable
            ],
        )?;
        let alternate_key = Submission {
            key: "other-key".into(),
            ..submission.clone()
        };
        assert!(admit(&submission, runner_home)?.saved_executable());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&registry.database, std::fs::Permissions::from_mode(0o644))?;
            assert_eq!(
                admit(&submission, runner_home).unwrap_err().code,
                "definition_unavailable"
            );
            assert!(!admit(&submission, None)?.saved_executable());
            assert!(!admit(&alternate_key, runner_home)?.saved_executable());
            std::fs::set_permissions(&registry.database, std::fs::Permissions::from_mode(0o600))?;
        }
        assert!(!admit(&submission, Some("different-home"))?.saved_executable());
        assert!(!admit(&submission, None)?.saved_executable());
        assert!(!admit(&alternate_key, runner_home)?.saved_executable());

        for changed in [
            Submission {
                metadata: json!({}),
                ..submission.clone()
            },
            Submission {
                inputs: json!({"changed":true}),
                ..submission.clone()
            },
            Submission {
                workflow: json!({"name":"different"}),
                ..submission.clone()
            },
        ] {
            assert_eq!(
                admit(&changed, runner_home).unwrap_err().code,
                "definition_digest_mismatch",
            );
        }
        publisher.execute("UPDATE saved_workflow_executables SET revision=3", [])?;
        assert_eq!(
            admit(&submission, runner_home).unwrap_err().code,
            "definition_digest_mismatch",
        );
        publisher.execute("UPDATE saved_workflow_executables SET revision=2", [])?;
        let lease = admit(&submission, runner_home)?;
        assert!(lease.saved_executable());
        let retire = || publisher.execute("UPDATE saved_workflow_revisions SET retired_at=1", []);
        assert_eq!(
            retire().unwrap_err().sqlite_error_code(),
            Some(rusqlite::ErrorCode::DatabaseBusy),
        );
        drop(lease);
        assert_eq!(retire()?, 1);
        assert_eq!(
            admit(&submission, runner_home).unwrap_err().code,
            "definition_retired"
        );
        Ok(())
    }

    #[test]
    fn both_registry_scopes_can_share_one_sqlite_file() -> Result<()> {
        let (_home, publisher, saved, mut submission) = saved_fixture()?;
        publisher.execute_batch(
            "CREATE TABLE workflow_definitions(scope TEXT, definition_id TEXT, digest TEXT, retired_at INTEGER);",
        )?;
        let pin = digest(&submission.workflow)?;
        let pin = pin.strip_prefix("sha256:").unwrap();
        publisher.execute(
            "INSERT INTO workflow_definitions VALUES ('fixture', 'published', ?, NULL)",
            [pin],
        )?;
        let definitions = DefinitionRegistry {
            database: saved.database.clone(),
            scope: "fixture".into(),
        };
        submission.metadata = json!({"conductor.definition_ref":{
            "schema":"aixand.workflow-definition-ref/v1",
            "scope":"fixture","definitionId":"published","digest":pin,
        }});
        let lease = lock_submission(
            Some(&definitions),
            Some(&saved),
            &submission,
            Some("runner-fixture"),
        )?;
        assert!(lease.definition_checked);
        assert!(!lease.saved_executable());
        Ok(())
    }

    #[test]
    fn registry_reservation_serializes_admission_and_retirement() -> Result<()> {
        let home = tempfile::tempdir()?;
        let database = home.path().canonicalize()?.join("definitions.sqlite3");
        let publisher = Connection::open(&database)?;
        publisher.execute_batch(
            "CREATE TABLE workflow_definitions(scope TEXT, definition_id TEXT, digest TEXT, retired_at INTEGER);",
        )?;
        publisher.busy_timeout(Duration::ZERO)?;
        let workflow = json!({"name":"pinned"});
        let pin = digest(&workflow)?;
        let pin = pin.strip_prefix("sha256:").unwrap();
        publisher.execute(
            "INSERT INTO workflow_definitions VALUES ('fixture', 'pinned', ?, NULL)",
            [pin],
        )?;
        let submission = Submission {
            key: "fixture".into(),
            workflow,
            inputs: json!({}),
            metadata: json!({"conductor.definition_ref":{
                "schema":"aixand.workflow-definition-ref/v1",
                "scope":"fixture",
                "definitionId":"pinned",
                "digest":pin,
            }}),
        };
        let registry = DefinitionRegistry {
            database,
            scope: "fixture".into(),
        };
        let lease = lock_submission(Some(&registry), None, &submission, None)?;
        let retire = || publisher.execute("UPDATE workflow_definitions SET retired_at=1", []);
        assert_eq!(
            retire().unwrap_err().sqlite_error_code(),
            Some(rusqlite::ErrorCode::DatabaseBusy),
        );
        drop(lease);
        assert_eq!(retire()?, 1);
        assert_eq!(
            lock_submission(Some(&registry), None, &submission, None)
                .unwrap_err()
                .code,
            "definition_retired"
        );
        Ok(())
    }

    #[test]
    fn reopening_and_replaying_a_job_cannot_add_registry_proof() -> Result<()> {
        let home = tempfile::tempdir()?;
        let database = home.path().join("jobs.sqlite3");
        let submission = Submission {
            key: "existing".into(),
            workflow: json!({"schema":"aixand.workflow-composition-prepared/v1"}),
            inputs: json!({}),
            metadata: json!({}),
        };
        let (existing, _) = Store::open(&database)?.submit(submission.clone(), "fixture")?;
        let store = Store::open(&database)?;
        let (replay, replayed) = store.submit_with_accounting(
            submission.clone(),
            "fixture",
            None,
            None,
            Default::default(),
            true,
        )?;
        assert!(replayed);
        assert_eq!(replay.id, existing.id);

        let (new, replayed) = store.submit_with_accounting(
            Submission {
                key: "new".into(),
                ..submission
            },
            "fixture",
            None,
            None,
            Default::default(),
            true,
        )?;
        assert!(!replayed);
        drop(store);
        let reopened = Store::open(&database)?;
        let database = reopened.connection()?;
        assert!(!registered_composition(&database, &existing)?);
        assert!(registered_composition(&database, &new)?);
        Ok(())
    }

    #[test]
    fn runner_home_keeps_the_original_registry_scope() -> Result<()> {
        let home = tempfile::tempdir()?;
        let path = home.path().join("jobs.sqlite3");
        let mut registry = DefinitionRegistry {
            database: home.path().join("definitions.sqlite3"),
            scope: "fixture".into(),
        };
        Store::open(&path)?.bind_definition_registry(Some(&registry))?;
        let store = Store::open(&path)?;
        assert_eq!(
            store.bind_definition_registry(None).unwrap_err().code,
            "configuration"
        );
        store.bind_definition_registry(Some(&registry))?;
        registry.scope = "different".into();
        assert_eq!(
            store
                .bind_definition_registry(Some(&registry))
                .unwrap_err()
                .code,
            "configuration"
        );
        Ok(())
    }
}
