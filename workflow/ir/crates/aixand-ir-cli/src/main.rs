use aixand_ir::*;
use aixand_ir_runner::*;
use clap::{Parser, Subcommand, ValueEnum};
use std::sync::Arc;
use std::{path::PathBuf, process::ExitCode};
use tokio_util::sync::CancellationToken;

mod budget;
mod journal;

#[derive(Parser)]
#[command(
    version,
    about = "Validate, canonicalize and run Aixand IR v0.1/v0.2 workflows"
)]
struct Args {
    #[command(subcommand)]
    command: Command,
}
#[derive(Subcommand)]
enum Command {
    /// Answer a versioned workflow authoring request from a JSON file.
    #[cfg(feature = "frontend")]
    Author {
        file: PathBuf,
        /// Select trusted catalogs in place of the bundled catalogs.
        #[arg(long)]
        catalog: Vec<PathBuf>,
    },
    /// Lower restricted Python operations and if/elif/else without executing source.
    #[cfg(feature = "frontend")]
    LowerPython {
        file: PathBuf,
        #[arg(long)]
        catalog: Vec<PathBuf>,
        /// Frontend-only API mapping metadata; never runtime implementations.
        #[arg(long)]
        mappings: Option<PathBuf>,
    },
    /// Validate portable document structure and (unless --structural) contracts.
    Validate {
        file: PathBuf,
        #[arg(long)]
        catalog: Vec<PathBuf>,
        #[arg(long)]
        structural: bool,
        #[arg(long)]
        operation_catalog: bool,
    },
    /// Emit RFC 8785 canonical UTF-8 JSON (no semantic normalization).
    Canonicalize { file: PathBuf },
    /// Print a bundled Draft 2020-12 document schema.
    Schema {
        #[arg(value_enum)]
        kind: SchemaKind,
        /// Workflow expression version; operation contracts remain v0.1.
        #[arg(long, default_value = "0.1", value_parser = ["0.1", "0.2"])]
        ir_version: String,
    },
    /// Print a portable built-in operation catalog.
    Catalog {
        #[arg(value_enum)]
        package: PackageKind,
    },
    /// Execute with JSON inputs and outputs; verifier bindings are built in.
    Run {
        file: PathBuf,
        #[arg(long)]
        inputs: Option<PathBuf>,
        #[arg(long)]
        catalog: Vec<PathBuf>,
        #[arg(long)]
        stop_owned: bool,
        /// Create a private run journal for checkpointed approval recovery.
        #[arg(long)]
        state: Option<PathBuf>,
        /// Reopen the same run after reviewing its outstanding Sentinel approval.
        #[arg(long, requires = "state")]
        resume: bool,
        /// Runtime-only SDK configuration; requires building with --features sdk.
        #[arg(long)]
        sdk_config: Option<PathBuf>,
    },
}
#[derive(Clone, ValueEnum)]
enum SchemaKind {
    Workflow,
    Catalog,
    Shared,
    #[cfg(feature = "frontend")]
    Authoring,
}
#[derive(Clone, ValueEnum)]
enum PackageKind {
    Aixand,
    Verifier,
}

fn read(path: &PathBuf) -> Result<String, Failure> {
    std::fs::read_to_string(path)
        .map_err(|e| Failure::new("file", format!("{}: {e}", path.display())))
}
fn catalogs(paths: Vec<PathBuf>) -> Result<CatalogRegistry, Failure> {
    let mut all = vec![
        parse_catalog(AIXAND_CATALOG)?,
        parse_catalog(VERIFIER_CATALOG)?,
    ];
    for path in paths {
        all.push(parse_catalog(&read(&path)?)?);
    }
    Ok(CatalogRegistry::new(all)?)
}

async fn run_workflow(
    workflow: &Workflow,
    inputs: serde_json::Value,
    catalogs: CatalogRegistry,
    sdk_config: Option<serde_json::Value>,
    run_state: Option<&Arc<journal::Journal>>,
    stop_owned: bool,
    cancellation: CancellationToken,
) -> Result<serde_json::Value, Failure> {
    #[cfg(not(feature = "sdk"))]
    let _ = sdk_config;
    let mut bindings = BindingRegistry::default();
    aixand_ir_verifier::register(&mut bindings)?;
    let scope = Scope::new(if stop_owned {
        CleanupPolicy::StopOwned
    } else {
        CleanupPolicy::Detach
    });
    #[cfg(feature = "sdk")]
    if let Some(document) = sdk_config {
        let config: aixand_ir_aixand::Config = serde_json::from_value(document)
            .map_err(|e| Failure::new("sdk_config", e.to_string()))?;
        let execution_id = match run_state {
            Some(state) => state.execution_id.clone(),
            None => format!(
                "ir-{}-{}",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_err(|_| Failure::new("clock", "Execution clock is unavailable"))?
                    .as_nanos()
            ),
        };
        let mut labels = serde_json::json!({"feature":"workflow","orchestrator":"aixand-ir","workflow.run_id":execution_id});
        if config
            .connection
            .get("labels")
            .and_then(|v| v.get("app"))
            .is_none()
        {
            labels["app"] = serde_json::json!("aixand-ir");
        }
        if let Some(name) = &workflow.name
            && name.len() <= 256
            && !name.chars().any(char::is_control)
        {
            labels["workflow.name"] = serde_json::json!(name);
        }
        let config = config.with_context(&serde_json::json!({"labels":labels}))?;
        if let Err(mut error) = aixand_ir_aixand::install(&scope, &mut bindings, config) {
            if let Err(cleanup) = scope.close().await {
                error.cleanup_errors.push(cleanup);
            }
            return Err(error);
        }
    }
    let mut runner = Runner::new(catalogs, bindings);
    if let Some(state) = run_state {
        runner = runner.with_journal(state.clone());
    }
    runner
        .run_scoped_json(workflow, inputs, scope, cancellation)
        .await
}

async fn execute(args: Args) -> Result<(), Failure> {
    match args.command {
        #[cfg(feature = "frontend")]
        Command::Author { file, catalog } => {
            let request = parse_json(&read(&file)?)?;
            let authoring = if catalog.is_empty() {
                aixand_ir_authoring::Authoring::bundled()?
            } else {
                let selected = catalog
                    .iter()
                    .map(|path| Ok(parse_catalog(&read(path)?)?))
                    .collect::<Result<Vec<_>, Failure>>()?;
                aixand_ir_authoring::Authoring::new(selected)?
            };
            println!(
                "{}",
                serde_json::to_string_pretty(&authoring.respond_json(request))
                    .map_err(|e| Failure::new("json", e.to_string()))?
            );
        }
        #[cfg(feature = "frontend")]
        Command::LowerPython {
            file,
            catalog,
            mappings,
        } => {
            let selected = if catalog.is_empty() {
                catalogs(vec![])?
            } else {
                CatalogRegistry::new(
                    catalog
                        .iter()
                        .map(|path| Ok(parse_catalog(&read(path)?)?))
                        .collect::<Result<Vec<_>, Failure>>()?,
                )?
            };
            let mappings = match mappings {
                Some(path) => aixand_ir_frontend::MappingRegistry::from_json(&read(&path)?)?,
                None => aixand_ir_frontend::MappingRegistry::aixand(),
            };
            let workflow = aixand_ir_frontend::compile_python(
                &read(&file)?,
                &file.display().to_string(),
                &selected,
                &mappings,
            )
            .map_err(|error| {
                Failure::new("compiler", error.to_string())
                    .with_details(serde_json::json!({"diagnostics":error.diagnostics}))
            })?;
            println!(
                "{}",
                serde_json::to_string_pretty(&workflow)
                    .map_err(|e| Failure::new("json", e.to_string()))?
            );
        }
        Command::Canonicalize { file } => {
            use std::io::Write;
            let bytes = canonicalize(&parse_json(&read(&file)?)?)?;
            std::io::stdout()
                .write_all(&bytes)
                .map_err(|e| Failure::new("io", e.to_string()))?;
        }
        Command::Schema { kind, ir_version } => print!(
            "{}",
            match kind {
                SchemaKind::Workflow if ir_version == "0.2" => WORKFLOW_V02_SCHEMA,
                SchemaKind::Workflow => WORKFLOW_SCHEMA,
                SchemaKind::Catalog => CATALOG_SCHEMA,
                SchemaKind::Shared if ir_version == "0.2" => SHARED_V02_SCHEMA,
                SchemaKind::Shared => SHARED_SCHEMA,
                #[cfg(feature = "frontend")]
                SchemaKind::Authoring => aixand_ir_authoring::AUTHORING_V1_SCHEMA,
            }
        ),
        Command::Catalog { package } => print!(
            "{}",
            match package {
                PackageKind::Aixand => AIXAND_CATALOG,
                PackageKind::Verifier => VERIFIER_CATALOG,
            }
        ),
        Command::Validate {
            file,
            catalog,
            structural,
            operation_catalog,
        } => {
            let text = read(&file)?;
            if operation_catalog {
                let parsed = parse_catalog(&text)?;
                if !structural {
                    CatalogRegistry::new([parsed])?;
                }
            } else {
                let workflow = parse_workflow(&text)?;
                if !structural {
                    for diagnostic in validate_workflow(&workflow, &catalogs(catalog)?)? {
                        eprintln!("{diagnostic}");
                    }
                }
            }
            println!("Valid");
        }
        Command::Run {
            file,
            inputs,
            catalog,
            stop_owned,
            state,
            resume,
            sdk_config,
        } => {
            let budget = budget::Policy::from_environment()?.map(Arc::new);
            if budget.is_some() && state.is_none() {
                return Err(Failure::new(
                    "configuration",
                    "Use --state with a governed standalone workflow to retain admission, approvals, and settlement",
                ));
            }
            if budget.is_none() && stop_owned && state.is_some() {
                return Err(Failure::new(
                    "configuration",
                    "--stop-owned conflicts with --state outside a governed standalone workflow",
                ));
            }
            let workflow = parse_workflow(&read(&file)?)?;
            let inputs = match inputs {
                Some(path) => parse_json(&read(&path)?)?,
                None => serde_json::json!({}),
            };
            #[cfg(not(feature = "sdk"))]
            if sdk_config.is_some() {
                return Err(Failure::new(
                    "sdk_disabled",
                    "Build aixand-ir-cli with --features sdk to use SDK bindings",
                ));
            }
            let sdk_config = sdk_config
                .as_ref()
                .map(|path| Ok::<_, Failure>(parse_json(&read(path)?)?))
                .transpose()?;
            let (run_state, digest) = state
                .map(|path| {
                    let catalog_documents =
                        catalog.iter().map(read).collect::<Result<Vec<_>, _>>()?;
                    let cwd = std::env::current_dir()
                        .map_err(|e| Failure::new("journal", e.to_string()))?;
                    let policy_scope: Vec<_> = ["URL", "PROJECT", "ACTOR", "OWNER"]
                        .iter()
                        .map(|name| std::env::var(format!("AIXAND_SDK_SENTINEL_{name}")).ok())
                        .collect();
                    let mut intent = serde_json::json!({
                        "workflow": workflow, "inputs": inputs, "catalogs": catalog_documents,
                        "builtin_catalogs": [AIXAND_CATALOG, VERIFIER_CATALOG],
                        "sdk_config": sdk_config, "cwd": cwd, "policy_scope": policy_scope,
                    });
                    if let Some(policy) = &budget {
                        intent["root_budget"] = policy.binding();
                        intent["stop_owned"] = serde_json::json!(stop_owned);
                    }
                    let digest = journal::fingerprint(&intent)?;
                    let journal = journal::Journal::open(&path, &digest, resume)?;
                    Ok::<_, Failure>((Arc::new(journal), digest))
                })
                .transpose()?
                .unzip();
            if let Some(state) = &run_state {
                if let Some(outputs) = state.outputs()? {
                    if let Some(policy) = &budget {
                        policy.settle(state, budget::Outcome::Succeeded).await?;
                    }
                    println!("{outputs:#}");
                    return Ok(());
                }
                if let Some(error) = state.budget()?.failure {
                    if let Some(policy) = &budget {
                        policy.settle(state, budget::Outcome::Failed).await?;
                    }
                    return Err(error);
                }
            }
            let catalogs = catalogs(catalog)?;
            let active_budget =
                if let (Some(policy), Some(state), Some(digest)) = (&budget, &run_state, &digest) {
                    policy.check_placement(state, digest, &workflow).await?;
                    Some(policy.start(state, digest, &workflow.ir_version).await?)
                } else {
                    None
                };
            let cancellation = CancellationToken::new();
            let copy = cancellation.clone();
            let signal = tokio::spawn(async move {
                if tokio::signal::ctrl_c().await.is_ok() {
                    copy.cancel();
                }
            });
            let stop_heartbeat = CancellationToken::new();
            let heartbeat = budget
                .as_ref()
                .zip(active_budget.as_ref())
                .map(|(policy, id)| {
                    Arc::clone(policy).supervise(
                        id.clone(),
                        stop_heartbeat.clone(),
                        cancellation.clone(),
                    )
                });
            let result = run_workflow(
                &workflow,
                inputs,
                catalogs,
                sdk_config,
                run_state.as_ref(),
                stop_owned,
                cancellation,
            )
            .await;
            signal.abort();
            stop_heartbeat.cancel();
            let heartbeat_error = if let Some(heartbeat) = heartbeat {
                match heartbeat.await {
                    Ok(result) => result.err(),
                    Err(_) => Some(Failure::new(
                        "policy_unavailable",
                        "The standalone workflow heartbeat stopped unexpectedly",
                    )),
                }
            } else {
                None
            };
            let result = match result {
                Ok(result) => result,
                Err(mut error) => {
                    if let Some(state) = &run_state {
                        let details = error
                            .details
                            .get_or_insert_with(|| Box::new(serde_json::json!({})));
                        if let Some(details) = details.as_object_mut() {
                            details.insert(
                                "standalone_run_id".into(),
                                serde_json::json!(state.execution_id),
                            );
                            if let Some(id) = &active_budget {
                                details.insert("run_decision_id".into(), serde_json::json!(id));
                            }
                        }
                    }
                    if let Some(heartbeat_error) = heartbeat_error {
                        error.cleanup_errors.push(heartbeat_error);
                    }
                    if let (Some(policy), Some(state)) = (&budget, &run_state)
                        && error.cleanup_errors.is_empty()
                        && !state.needs_reconciliation(&error)?
                        && !matches!(
                            error.code.as_str(),
                            "PolicyError"
                                | "runner_panic"
                                | "runner_task"
                                | "binding_panic"
                                | "effect_uncertain"
                                | "checkpoint_unavailable"
                                | "checkpoint"
                                | "policy_unavailable"
                        )
                    {
                        state.budget_failed(error.clone())?;
                        if let Err(settlement_error) =
                            policy.settle(state, budget::Outcome::Failed).await
                        {
                            error.cleanup_errors.push(settlement_error);
                        }
                    }
                    return Err(error);
                }
            };
            if let Some(state) = &run_state {
                state.complete(result.clone())?;
                if let Some(policy) = &budget {
                    policy.settle(state, budget::Outcome::Succeeded).await?;
                }
            }
            println!(
                "{}",
                serde_json::to_string_pretty(&result)
                    .map_err(|e| Failure::new("json", e.to_string()))?
            );
        }
    }
    Ok(())
}

#[tokio::main]
async fn main() -> ExitCode {
    match execute(Args::parse()).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!(
                "{}",
                serde_json::to_string_pretty(&error).unwrap_or_else(|_| error.to_string())
            );
            ExitCode::FAILURE
        }
    }
}
