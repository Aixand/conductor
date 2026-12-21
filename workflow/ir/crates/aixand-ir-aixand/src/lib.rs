//! Rust operation bindings over the existing Python SDKs using PyO3.
//! SDK imports, credentials, clients and the asyncio loop stay outside portable IR.
mod applications;
mod host;
mod python;
use aixand_ir::*;
use aixand_ir_runner::*;
use async_trait::async_trait;
pub use host::PythonInterpreter;
use pyo3::{prelude::*, types::PyDict};
use python::{PythonLoop, failure};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

/// Runtime-only options. `connection` is passed to aixand.connect; carrier, if
/// present, is a CarrierConfig keyword object. Credential paths never enter IR.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// Trusted host settings only; never accepted from portable workflow inputs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub python_interpreter: Option<PythonInterpreter>,
    #[serde(default)]
    pub python_paths: Vec<String>,
    #[serde(default)]
    pub connection: serde_json::Map<String, serde_json::Value>,
    #[serde(default)]
    pub mailbox_credentials: Named<String>,
    #[serde(default)]
    pub agent_credentials: Named<String>,
    #[serde(default)]
    pub receipt_credentials: Named<String>,
    /// Host-installed async entrypoints. Portable inputs select an allowlisted
    /// name and cannot choose a module, executable, or arbitrary Python code.
    #[serde(default)]
    pub applications: Named<String>,
    /// Optional read-only owner lookups for journaled application effects.
    #[serde(default, skip_serializing_if = "Named::is_empty")]
    pub application_receipts: Named<String>,
}

impl Config {
    /// Call before other Python APIs in an embedded host. One process owns one
    /// interpreter; later scopes may reuse it but cannot select another home.
    pub fn initialize_python(&self) -> Result<(), Failure> {
        host::initialize(self.python_interpreter.as_ref())
    }

    /// Verify and identify the embedded modules before starting a source run.
    pub fn development_python(&self, expected_version: &str) -> Result<serde_json::Value, Failure> {
        host::check_linked_version(expected_version)?;
        self.initialize_python()?;
        Python::attach(|py| -> PyResult<_> {
            let site = py.import("site")?;
            for path in &self.python_paths {
                site.call_method1("addsitedir", (path,))?;
            }
            let mut modules = serde_json::Map::new();
            for name in ["aixand", "agent_manager", "carrier", "undercurrent"] {
                let file: String = py.import(name)?.getattr("__file__")?.extract()?;
                modules.insert(name.to_owned(), serde_json::json!(file));
            }
            let sys = py.import("sys")?;
            let python: String = sys.getattr("executable")?.extract()?;
            let prefix: String = sys.getattr("prefix")?.extract()?;
            Ok(serde_json::json!({
                "python": python, "prefix": prefix, "modules": modules,
                "bridge": self.connection.get("bridge"),
                "home": self.connection.get("runtime_home"),
            }))
        })
        .map_err(|error| Failure::new("python_interpreter", error.to_string()))
    }

    /// Overlay declared agent context without copying unrelated job metadata.
    pub fn with_context(&self, context: &serde_json::Value) -> Result<Self, Failure> {
        let mut config = self.clone();
        let object = context
            .as_object()
            .ok_or_else(|| Failure::new("agent_context", "Agent context must be an object"))?;
        if object
            .keys()
            .any(|key| key != "labels" && key != "metadata")
        {
            return Err(Failure::new(
                "agent_context",
                "Agent context accepts labels and metadata only",
            ));
        }
        for kind in ["labels", "metadata"] {
            let Some(layer) = object.get(kind) else {
                continue;
            };
            let entries: std::collections::BTreeMap<String, String> =
                serde_json::from_value(layer.clone()).map_err(|_| {
                    Failure::new("agent_context", "Agent attributes must be string mappings")
                })?;
            let inherited = config
                .connection
                .entry(kind)
                .or_insert_with(|| serde_json::json!({}));
            let inherited = inherited.as_object_mut().ok_or_else(|| {
                Failure::new(
                    "agent_context",
                    "Connection attributes must be string mappings",
                )
            })?;
            for (key, value) in entries {
                inherited.insert(key, serde_json::Value::String(value));
            }
        }
        Ok(config)
    }
}

fn application<'py>(py: Python<'py>, target: &str) -> PyResult<Bound<'py, PyAny>> {
    let (module, function) = target.split_once(':').ok_or_else(|| {
        pyo3::exceptions::PyValueError::new_err("Application target must be module:function")
    })?;
    let callable = py.import(module)?.getattr(function)?;
    if !py
        .import("inspect")?
        .call_method1("iscoroutinefunction", (&callable,))?
        .extract::<bool>()?
    {
        return Err(pyo3::exceptions::PyTypeError::new_err(
            "Application must be an async function",
        ));
    }
    Ok(callable)
}

struct PythonValue(Py<PyAny>);
struct Runtime {
    loop_: PythonLoop,
    connection: Py<PyAny>,
    config: Config,
    session_observer: Option<AgentSessionObserver>,
    spawn_admission: Option<Arc<dyn SpawnPlacementAdmission>>,
}

/// The embedding host authorizes the resolved SDK workspace before launch.
#[async_trait]
pub trait SpawnPlacementAdmission: Send + Sync {
    async fn authorize_spawn(
        &self,
        context: &InvocationContext,
        inputs: &Named<Value>,
        placement: &serde_json::Value,
    ) -> Result<(), Failure>;
}

/// Public terminal identity only. Credentials and opaque handles stay in scope.
#[derive(Clone, Debug, Serialize)]
pub struct AgentSession {
    pub invocation: String,
    pub run_id: String,
    pub session_id: String,
    pub provider: String,
}
pub type AgentSessionObserver = Arc<dyn Fn(AgentSession) + Send + Sync>;

/// Host-only telemetry for associating a successful spawn with its terminal.
pub fn install_with_session_observer(
    scope: &Scope,
    registry: &mut BindingRegistry,
    config: Config,
    observer: AgentSessionObserver,
) -> Result<(), Failure> {
    install_catalog_observed(
        scope,
        registry,
        config,
        &builtin_catalog()?,
        Some(observer),
        None,
    )
}

pub fn install_with_spawn_admission(
    scope: &Scope,
    registry: &mut BindingRegistry,
    config: Config,
    observer: Option<AgentSessionObserver>,
    admission: Arc<dyn SpawnPlacementAdmission>,
) -> Result<(), Failure> {
    install_catalog_observed(
        scope,
        registry,
        config,
        &builtin_catalog()?,
        observer,
        Some(admission),
    )
}

/// Install into a caller-owned scope before running a workflow. Construction
/// imports SDKs but performs no launch, network call or credential provisioning.
pub fn install(
    scope: &Scope,
    registry: &mut BindingRegistry,
    config: Config,
) -> Result<(), Failure> {
    install_catalog(scope, registry, config, &builtin_catalog()?)
}

/// Install only the selected portable contracts. Every definition must match
/// the adapter's immutable contract exactly; selection never loads code by ID.
/// Rejection happens before Python imports or runtime resource construction.
pub fn install_catalog(
    scope: &Scope,
    registry: &mut BindingRegistry,
    config: Config,
    catalog: &CatalogRegistry,
) -> Result<(), Failure> {
    install_catalog_observed(scope, registry, config, catalog, None, None)
}

fn install_catalog_observed(
    scope: &Scope,
    registry: &mut BindingRegistry,
    config: Config,
    catalog: &CatalogRegistry,
    observer: Option<AgentSessionObserver>,
    spawn_admission: Option<Arc<dyn SpawnPlacementAdmission>>,
) -> Result<(), Failure> {
    check_catalog(catalog)?;
    config.initialize_python()?;
    let connection = Python::attach(|py| -> PyResult<_> {
        for path in &config.python_paths {
            py.import("site")?.call_method1("addsitedir", (path,))?;
        }
        let sdk = py.import("aixand")?;
        for target in config.applications.values() {
            application(py, target)?;
        }
        applications::validate(py, &config)?;
        let kwargs = json_object(py, &serde_json::Value::Object(config.connection.clone()))?;
        if let Some(carrier) = kwargs.get_item("carrier")? {
            let carrier = carrier.cast::<PyDict>()?;
            kwargs.set_item(
                "carrier",
                sdk.getattr("CarrierConfig")?.call((), Some(carrier))?,
            )?;
        }
        Ok(sdk.getattr("connect")?.call((), Some(&kwargs))?.unbind())
    })
    .map_err(failure)?;
    install_connection_catalog_observed(
        scope,
        registry,
        connection,
        config,
        catalog,
        observer,
        spawn_admission,
    )
}

fn builtin_catalog() -> Result<CatalogRegistry, Failure> {
    Ok(CatalogRegistry::new([parse_catalog(AIXAND_CATALOG)?])?)
}

fn check_catalog(catalog: &CatalogRegistry) -> Result<(), Failure> {
    let supported = builtin_catalog()?;
    for definition in catalog.definitions() {
        let identity = definition.identity();
        let known = supported.resolve(&identity).ok_or_else(|| {
            Failure::new(
                "missing_binding",
                format!("No SDK binding for {}@{}", identity.id, identity.version),
            )
        })?;
        if known != definition {
            return Err(Failure::new(
                "incompatible_binding",
                format!(
                    "SDK binding contract differs for {}@{}",
                    identity.id, identity.version
                ),
            ));
        }
    }
    Ok(())
}

/// Integration hook for an existing, not-yet-used SDK connection. This adapter
/// owns its loop and closes the connection using the IR scope cleanup policy.
pub fn install_connection(
    scope: &Scope,
    registry: &mut BindingRegistry,
    connection: Py<PyAny>,
    config: Config,
) -> Result<(), Failure> {
    install_connection_catalog(scope, registry, connection, config, &builtin_catalog()?)
}

/// Selected-contract variant for an existing SDK connection. The scope owns
/// connection cleanup, including cleanup after failed binding registration.
pub fn install_connection_catalog(
    scope: &Scope,
    registry: &mut BindingRegistry,
    connection: Py<PyAny>,
    config: Config,
    catalog: &CatalogRegistry,
) -> Result<(), Failure> {
    install_connection_catalog_observed(scope, registry, connection, config, catalog, None, None)
}

/// Existing-connection variant of the host-only terminal observer.
pub fn install_connection_with_session_observer(
    scope: &Scope,
    registry: &mut BindingRegistry,
    connection: Py<PyAny>,
    config: Config,
    observer: AgentSessionObserver,
) -> Result<(), Failure> {
    install_connection_catalog_observed(
        scope,
        registry,
        connection,
        config,
        &builtin_catalog()?,
        Some(observer),
        None,
    )
}

fn install_connection_catalog_observed(
    scope: &Scope,
    registry: &mut BindingRegistry,
    connection: Py<PyAny>,
    config: Config,
    catalog: &CatalogRegistry,
    observer: Option<AgentSessionObserver>,
    spawn_admission: Option<Arc<dyn SpawnPlacementAdmission>>,
) -> Result<(), Failure> {
    check_catalog(catalog)?;
    config.initialize_python()?;
    let runtime = Arc::new(Runtime {
        loop_: PythonLoop::start()?,
        connection,
        config,
        session_observer: observer,
        spawn_admission,
    });
    scope.register_cleanup(runtime.clone())?;
    let marker = scope.insert("aixand.binding_scope", "1", runtime.clone())?;
    let mut staged = registry.clone();
    for definition in catalog.definitions() {
        staged.register(
            definition.clone(),
            Arc::new(SdkBinding {
                marker: marker.clone(),
            }),
        )?;
    }
    *registry = staged;
    Ok(())
}

#[async_trait]
impl Cleanup for Runtime {
    async fn close(&self, policy: CleanupPolicy) -> Result<(), Failure> {
        let args = Python::attach(|py| -> PyResult<_> {
            let kwargs = PyDict::new(py);
            kwargs.set_item("stop_agents", policy == CleanupPolicy::StopOwned)?;
            Ok((
                self.connection.bind(py).getattr("close")?.unbind(),
                kwargs.unbind(),
            ))
        })
        .map_err(failure);
        let mut result = match args {
            Ok((call, kwargs)) => self.loop_.call(call, kwargs, None).await.map(|_| ()),
            Err(error) => Err(error),
        };
        if let Err(error) = self.loop_.stop().await {
            match &mut result {
                Err(primary) => primary.cleanup_errors.push(error),
                Ok(_) => result = Err(error),
            }
        }
        result
    }
}

fn json_object<'py>(py: Python<'py>, value: &serde_json::Value) -> PyResult<Bound<'py, PyDict>> {
    py.import("json")?
        .call_method1("loads", (value.to_string(),))?
        .cast_into::<PyDict>()
        .map_err(Into::into)
}

fn to_python(py: Python<'_>, scope: &Scope, value: &Value) -> Result<Py<PyAny>, Failure> {
    if let Value::Opaque(atom) = value {
        return Ok(scope.get::<PythonValue>(atom)?.0.clone_ref(py));
    }
    // Catalog operations accept atoms only as whole ports or returned arrays;
    // ordinary arguments remain explicitly validated JSON.
    let json = value.to_json()?;
    py.import("json")
        .and_then(|m| m.call_method1("loads", (json.to_string(),)))
        .map(Bound::unbind)
        .map_err(failure)
}

fn invocation_connection(
    runtime: &Runtime,
    context: &InvocationContext,
) -> Result<Py<PyAny>, Failure> {
    let id = context.operation.id.as_str();
    Python::attach(|py| -> Result<Py<PyAny>, Failure> {
        if matches!(id, "aixand.agents.spawn" | "aixand.application.run") {
            let kwargs = PyDict::new(py);
            let labels = PyDict::new(py);
            labels
                .set_item("workflow.step_id", &context.invocation_id)
                .map_err(failure)?;
            kwargs.set_item("labels", labels).map_err(failure)?;
            Ok(runtime
                .connection
                .bind(py)
                .call_method("with_context", (), Some(&kwargs))
                .map_err(failure)?
                .unbind())
        } else {
            Ok(runtime.connection.clone_ref(py))
        }
    })
}

fn agent_outputs(scope: &Scope, result: Py<PyAny>) -> Result<Named<Value>, Failure> {
    Python::attach(|py| {
        let data = selected(
            result.bind(py),
            &[("run_id", "run_id"), ("address", "address")],
        )?;
        let mut outputs = data.as_object().expect("selected object").clone();
        outputs.insert("agent".into(), atom(scope, "aixand.agent", result)?);
        Ok(outputs)
    })
}

fn external_carrier(runtime: &Runtime) -> bool {
    runtime
        .config
        .connection
        .get("carrier")
        .and_then(|carrier| carrier.get("mode"))
        .and_then(serde_json::Value::as_str)
        != Some("private")
}

fn selected(object: &Bound<'_, PyAny>, names: &[(&str, &str)]) -> Result<Value, Failure> {
    let py = object.py();
    let fields = PyDict::new(py);
    for (output, attribute) in names {
        fields
            .set_item(*output, object.getattr(*attribute).map_err(failure)?)
            .map_err(failure)?;
    }
    let text: String = py
        .import("json")
        .and_then(|m| m.call_method1("dumps", (fields,)))
        .and_then(|v| v.extract())
        .map_err(failure)?;
    Ok(Value::from_json(&parse_json(&text)?)?)
}

fn snapshot(object: &Bound<'_, PyAny>) -> Result<Value, Failure> {
    selected(
        object,
        &[
            ("id", "id"),
            ("sender", "sender"),
            ("recipient", "recipient"),
            ("content", "content"),
            ("created_at", "created_at"),
            ("idempotency_key", "idempotency_key"),
            ("reply_to", "reply_to"),
            ("acknowledged_at", "acknowledged_at"),
        ],
    )
}

fn observation(object: &Bound<'_, PyAny>) -> Result<Value, Failure> {
    selected(
        object,
        &[
            ("session_id", "id"),
            ("name", "name"),
            ("revision", "revision"),
            ("lifecycle", "lifecycle"),
            ("execution", "execution"),
            ("interaction", "interaction"),
            ("constraint", "constraint"),
            ("health", "health"),
        ],
    )
}

fn atom(scope: &Scope, id: &str, value: Py<PyAny>) -> Result<Value, Failure> {
    Ok(Value::Opaque(scope.insert(
        id,
        "1",
        Arc::new(PythonValue(value)),
    )?))
}

fn message_outputs(scope: &Scope, value: Py<PyAny>) -> Result<Named<Value>, Failure> {
    let snapshot = Python::attach(|py| snapshot(value.bind(py)))?;
    Ok(Named::from([
        ("snapshot".into(), snapshot),
        ("message".into(), atom(scope, "carrier.message", value)?),
    ]))
}

struct SdkBinding {
    marker: Opaque,
}
#[async_trait]
impl Binding for SdkBinding {
    async fn invoke(
        &self,
        context: InvocationContext,
        inputs: Named<Value>,
    ) -> Result<Named<Value>, Failure> {
        self.invoke_effect(context, inputs, None).await
    }

    async fn invoke_approved(
        &self,
        context: InvocationContext,
        inputs: Named<Value>,
        approval_id: &str,
    ) -> Result<Named<Value>, Failure> {
        if !matches!(
            context.operation.id.as_str(),
            "aixand.agents.spawn"
                | "aixand.agent.send"
                | "aixand.agent.stop"
                | "carrier.message.send"
                | "carrier.message.reply"
                | "carrier.message.ack"
                | "carrier.mailbox.wait"
                | "carrier.message.wait_for_reply"
        ) {
            return Err(Failure::new(
                "approval_resume",
                "This SDK operation cannot redeem an approval",
            ));
        }
        self.invoke_effect(context, inputs, Some(approval_id)).await
    }

    fn interrupted(
        &self,
        context: &InvocationContext,
        inputs: &Named<Value>,
    ) -> InterruptedInvocation {
        let retry = match context.operation.id.as_str() {
            "aixand.application.run"
                if context.effect_key.is_some()
                    && context
                        .scope
                        .get::<Runtime>(&self.marker)
                        .is_ok_and(|runtime| applications::has_lookup(&runtime.config, inputs)) =>
            {
                return InterruptedInvocation::Reconcile;
            }
            "aixand.agents.spawn"
                if context.effect_key.is_some()
                    && (inputs.get("address").and_then(Value::as_str).is_none()
                        || context
                            .scope
                            .get::<Runtime>(&self.marker)
                            .is_ok_and(|runtime| external_carrier(&runtime))) =>
            {
                return InterruptedInvocation::Reconcile;
            }
            "aixand.agent.send" | "aixand.agent.stop" if context.effect_key.is_some() => {
                return InterruptedInvocation::Reconcile;
            }
            "aixand.messaging.mailbox" => reopenable_mailbox(self, context, inputs),
            "aixand.agents.get"
            | "aixand.agent.wait"
            | "aixand.agent.inspect"
            | "aixand.agent.read_screen"
            | "carrier.message.ack"
            | "carrier.message.wait_for_reply"
            | "carrier.mailbox.wait"
            | "carrier.message.inspect"
            | "carrier.message.decode_json" => true,
            "carrier.message.send" | "carrier.message.reply" => match inputs.get("idempotency_key")
            {
                None | Some(Value::Null) => context.effect_key.is_some(),
                Some(key) => key.as_str().is_some_and(|value| !value.is_empty()),
            },
            _ => false,
        };
        if retry {
            InterruptedInvocation::Retry
        } else {
            InterruptedInvocation::Block
        }
    }

    async fn reconcile(
        &self,
        context: InvocationContext,
        inputs: Named<Value>,
    ) -> Result<Named<Value>, Failure> {
        if context.operation.id == "aixand.application.run" {
            let runtime = context.scope.get::<Runtime>(&self.marker)?;
            return applications::run(&runtime, &context, &inputs, applications::Mode::Inspect)
                .await;
        }
        if context.operation.id == "aixand.agents.spawn" {
            let runtime = context.scope.get::<Runtime>(&self.marker)?;
            let (callable, kwargs, connection) = Python::attach(|py| -> Result<_, Failure> {
                let recover = py
                    .import("aixand.agents")
                    .and_then(|module| module.getattr("_recover_workflow_launch"))
                    .map_err(failure)?;
                let kwargs = PyDict::new(py);
                kwargs
                    .set_item("connection", runtime.connection.bind(py))
                    .map_err(failure)?;
                kwargs
                    .set_item("key", &context.effect_key)
                    .map_err(failure)?;
                for field in ["address", "provider", "instructions"] {
                    if let Some(value) = inputs.get(field) {
                        kwargs
                            .set_item(field, to_python(py, &context.scope, value)?)
                            .map_err(failure)?;
                    }
                }
                Ok((
                    recover.unbind(),
                    kwargs.unbind(),
                    runtime.connection.clone_ref(py),
                ))
            })?;
            let agent = runtime
                .loop_
                .call(callable, kwargs, Some(connection))
                .await?;
            return agent_outputs(&context.scope, agent);
        }
        if context.operation.id == "aixand.agent.stop" {
            return self.restore_stop(context, inputs).await;
        }
        if context.operation.id != "aixand.agent.send" {
            return Err(Failure::new(
                "effect_uncertain",
                "This SDK effect has no reconciliation contract",
            ));
        }
        self.restore_input(context, inputs, None).await
    }

    fn checkpoint(
        &self,
        context: &InvocationContext,
        outputs: &Named<Value>,
    ) -> Option<serde_json::Value> {
        if context.operation.id == "aixand.agent.stop"
            && let Some(key) = &context.effect_key
        {
            return Some(serde_json::json!({"stop_key": key}));
        }
        if let Ok(json) = Value::Object(Arc::new(outputs.clone())).to_json() {
            return Some(json);
        }
        let mut saved: serde_json::Map<String, serde_json::Value> = outputs
            .iter()
            .filter_map(|(key, value)| value.to_json().ok().map(|value| (key.clone(), value)))
            .collect();
        match context.operation.id.as_str() {
            "aixand.messaging.mailbox"
            | "carrier.message.send"
            | "carrier.message.reply"
            | "carrier.message.wait_for_reply"
            | "carrier.mailbox.wait" => {}
            "aixand.agent.send" => {
                let receipt = Python::attach(|py| -> Result<serde_json::Value, Failure> {
                    let receipt = to_python(
                        py,
                        &context.scope,
                        outputs.get("receipt").expect("validated receipt"),
                    )?;
                    let data = py
                        .import("dataclasses")
                        .and_then(|module| module.call_method1("asdict", (receipt.bind(py),)))
                        .map_err(failure)?;
                    let serialized: String = py
                        .import("json")
                        .and_then(|module| module.call_method1("dumps", (data,)))
                        .and_then(|value| value.extract())
                        .map_err(failure)?;
                    parse_json(&serialized).map_err(Into::into)
                })
                .ok()?;
                saved.insert("runtime_receipt".into(), receipt);
            }
            "aixand.agents.spawn" | "aixand.agents.get" => {
                let agent = Python::attach(|py| -> Result<serde_json::Value, Failure> {
                    let agent = to_python(
                        py,
                        &context.scope,
                        outputs.get("agent").expect("validated agent"),
                    )?;
                    let mut identity = selected(
                        agent.bind(py),
                        &[("session_id", "session_id"), ("provider", "provider")],
                    )?
                    .to_json()?;
                    let bound = !matches!(outputs.get("address"), Some(Value::Null));
                    if bound || context.effect_key.is_some() {
                        let (field, checkpoint) = if bound {
                            (
                                "carrier",
                                agent
                                    .bind(py)
                                    .getattr("_binding")
                                    .and_then(|binding| binding.getattr("workflow_checkpoint"))
                                    .map_err(failure)?,
                            )
                        } else {
                            (
                                "launch",
                                agent
                                    .bind(py)
                                    .getattr("_workflow_checkpoint")
                                    .map_err(failure)?,
                            )
                        };
                        let encoded: String = py
                            .import("json")
                            .and_then(|json| json.call_method1("dumps", (checkpoint,)))
                            .and_then(|value| value.extract())
                            .map_err(failure)?;
                        identity[field] = parse_json(&encoded)?;
                        if !identity[field].is_object() {
                            return Err(Failure::new(
                                "checkpoint",
                                "No durable workflow launch identity",
                            ));
                        }
                    }
                    Ok(identity)
                })
                .ok()?;
                saved.insert("runtime_agent".into(), agent);
            }
            _ => return None,
        }
        Some(saved.into())
    }

    async fn restore(
        &self,
        context: InvocationContext,
        inputs: Named<Value>,
        checkpoint: serde_json::Value,
    ) -> Result<Named<Value>, Failure> {
        match context.operation.id.as_str() {
            "aixand.messaging.mailbox" => {
                if !reopenable_mailbox(self, &context, &inputs) {
                    return Err(Failure::new(
                        "checkpoint",
                        "Reopening a mailbox requires host credentials for an external Carrier",
                    ));
                }
                self.invoke_effect(context, inputs, None).await
            }
            "carrier.message.send"
            | "carrier.message.reply"
            | "carrier.message.wait_for_reply"
            | "carrier.mailbox.wait" => self.restore_messages(context, inputs, checkpoint).await,
            "aixand.agents.spawn" | "aixand.agents.get" => {
                self.restore_agent(context, inputs, &checkpoint).await
            }
            "aixand.agent.send" => {
                self.restore_input(context, inputs, Some(&checkpoint["runtime_receipt"]))
                    .await
            }
            "aixand.agent.stop"
                if context.effect_key.is_some() || checkpoint.get("stop_key").is_some() =>
            {
                if context.effect_key.is_none()
                    || checkpoint["stop_key"].as_str() != context.effect_key.as_deref()
                {
                    return Err(Failure::new("checkpoint", "The original stop key changed"));
                }
                self.restore_stop(context, inputs).await
            }
            _ => checkpoint_outputs(&checkpoint),
        }
    }
}

fn checkpoint_outputs(checkpoint: &serde_json::Value) -> Result<Named<Value>, Failure> {
    let Value::Object(values) = Value::from_json(checkpoint)? else {
        return Err(Failure::new("checkpoint", "Invalid saved SDK outputs"));
    };
    Ok(values.as_ref().clone())
}

fn reopenable_mailbox(
    binding: &SdkBinding,
    context: &InvocationContext,
    inputs: &Named<Value>,
) -> bool {
    let Ok(runtime) = context.scope.get::<Runtime>(&binding.marker) else {
        return false;
    };
    let address = inputs.get("address").and_then(Value::as_str);
    let mode = runtime
        .config
        .connection
        .get("carrier")
        .and_then(|config| config.get("mode"))
        .and_then(serde_json::Value::as_str);
    mode != Some("private")
        && address.is_some_and(|address| runtime.config.mailbox_credentials.contains_key(address))
}

impl SdkBinding {
    async fn review_spawn(
        runtime: &Runtime,
        connection: &Py<PyAny>,
        context: &InvocationContext,
        inputs: &Named<Value>,
    ) -> Result<Option<serde_json::Value>, Failure> {
        let Some(admission) = &runtime.spawn_admission else {
            return Ok(None);
        };
        let (prepare, kwargs, view) = Python::attach(|py| -> Result<_, Failure> {
            let callable = py
                .import("aixand.agents")
                .and_then(|module| module.getattr("_prepare_spawn_placement"))
                .map_err(failure)?;
            let kwargs = PyDict::new(py);
            kwargs
                .set_item("connection", connection.bind(py))
                .map_err(failure)?;
            for name in ["provider", "profile", "cwd"] {
                let value = inputs.get(name).unwrap_or(&Value::Null);
                kwargs
                    .set_item(name, to_python(py, &context.scope, value)?)
                    .map_err(failure)?;
            }
            Ok((callable.unbind(), kwargs.unbind(), connection.clone_ref(py)))
        })?;
        let prepared = runtime.loop_.call(prepare, kwargs, Some(view)).await?;
        let placement = Python::attach(|py| -> Result<_, Failure> {
            let json: String = py
                .import("json")
                .and_then(|module| module.call_method1("dumps", (prepared.bind(py),)))
                .and_then(|json| json.extract())
                .map_err(failure)?;
            serde_json::from_str(&json).map_err(|_| {
                Failure::new(
                    "provider_workspace_changed",
                    "The SDK returned malformed provider placement",
                )
            })
        })?;
        admission
            .authorize_spawn(context, inputs, &placement)
            .await?;
        Ok(Some(placement))
    }

    async fn restore_stop(
        &self,
        context: InvocationContext,
        inputs: Named<Value>,
    ) -> Result<Named<Value>, Failure> {
        let runtime = context.scope.get::<Runtime>(&self.marker)?;
        let (callable, kwargs, connection) = Python::attach(|py| -> Result<_, Failure> {
            let agent = to_python(py, &context.scope, &inputs["agent"])?;
            let restore = agent.bind(py).getattr("_recover_stop").map_err(failure)?;
            let kwargs = PyDict::new(py);
            kwargs
                .set_item("key", &context.effect_key)
                .map_err(failure)?;
            if let Some(force) = inputs.get("force") {
                kwargs
                    .set_item("force", to_python(py, &context.scope, force)?)
                    .map_err(failure)?;
            }
            Ok((
                restore.unbind(),
                kwargs.unbind(),
                runtime.connection.clone_ref(py),
            ))
        })?;
        runtime
            .loop_
            .call(callable, kwargs, Some(connection))
            .await?;
        Ok(Named::new())
    }

    async fn restore_input(
        &self,
        context: InvocationContext,
        inputs: Named<Value>,
        saved: Option<&serde_json::Value>,
    ) -> Result<Named<Value>, Failure> {
        let runtime = context.scope.get::<Runtime>(&self.marker)?;
        let delivery_id = context
            .effect_key
            .as_deref()
            .or_else(|| saved.and_then(|data| data["delivery_id"].as_str()))
            .ok_or_else(|| {
                Failure::new(
                    "checkpoint",
                    "The original terminal delivery key is missing",
                )
            })?;
        let (callable, kwargs) = Python::attach(|py| -> Result<_, Failure> {
            let agent = to_python(py, &context.scope, &inputs["agent"])?;
            let restore = agent.bind(py).getattr("recover_input").map_err(failure)?;
            let kwargs = PyDict::new(py);
            kwargs
                .set_item("text", to_python(py, &context.scope, &inputs["text"])?)
                .map_err(failure)?;
            kwargs
                .set_item("delivery_id", delivery_id)
                .map_err(failure)?;
            if let Some(saved) = saved {
                let fields = json_object(py, saved).map_err(failure)?;
                let receipt = py
                    .import("undercurrent")
                    .and_then(|module| module.getattr("InputReceipt"))
                    .and_then(|class| class.call((), Some(&fields)))
                    .map_err(failure)?;
                kwargs.set_item("receipt", receipt).map_err(failure)?;
            }
            Ok((restore.unbind(), kwargs.unbind()))
        })?;
        let connection = Python::attach(|py| runtime.connection.clone_ref(py));
        let receipt = runtime
            .loop_
            .call(callable, kwargs, Some(connection))
            .await?;
        Ok(Named::from([(
            "receipt".into(),
            atom(&context.scope, "aixand.input_receipt", receipt)?,
        )]))
    }

    async fn restore_agent(
        &self,
        mut context: InvocationContext,
        inputs: Named<Value>,
        checkpoint: &serde_json::Value,
    ) -> Result<Named<Value>, Failure> {
        if (context.operation.id == "aixand.agents.spawn"
            && inputs.get("address").and_then(Value::as_str) != checkpoint["address"].as_str())
            || (context.operation.id == "aixand.agents.get"
                && inputs.get("run_id").and_then(Value::as_str) != checkpoint["run_id"].as_str())
            || (checkpoint["address"].is_null()
                && !checkpoint["runtime_agent"]["carrier"].is_null())
        {
            return Err(Failure::new(
                "checkpoint",
                "The saved agent does not match the requested binding",
            ));
        }
        let bound = !checkpoint["address"].is_null();
        if bound || !checkpoint["runtime_agent"]["launch"].is_null() {
            let runtime = context.scope.get::<Runtime>(&self.marker)?;
            let agent = &checkpoint["runtime_agent"];
            let binding = if bound {
                &agent["carrier"]
            } else {
                &agent["launch"]
            };
            if !binding.is_object()
                || (context.operation.id == "aixand.agents.spawn"
                    && (context.effect_key.is_none()
                        || binding.get("attached").is_some()
                        || binding["key"].as_str() != context.effect_key.as_deref()))
            {
                return Err(Failure::new(
                    "checkpoint",
                    "The original workflow launch key is missing or changed",
                ));
            }
            let (callable, kwargs, connection) = Python::attach(|py| -> PyResult<_> {
                let restore = py.import("aixand.agents")?.getattr("_restore_workflow_agent")?;
                let kwargs = json_object(py, &serde_json::json!({
                    "run_id":checkpoint["run_id"], "address":checkpoint["address"],
                    "session_id":agent["session_id"], "provider":agent["provider"], "checkpoint":binding,
                    "_setup": if bound {None} else {inputs.get("instructions").and_then(Value::as_str)},
                }))?;
                kwargs.set_item("connection", runtime.connection.bind(py))?;
                Ok((restore.unbind(), kwargs.unbind(), runtime.connection.clone_ref(py)))
            }).map_err(failure)?;
            let restored = runtime
                .loop_
                .call(callable, kwargs, Some(connection))
                .await?;
            return Ok(Named::from([
                ("run_id".into(), Value::from_json(&checkpoint["run_id"])?),
                ("address".into(), Value::from_json(&checkpoint["address"])?),
                (
                    "agent".into(),
                    atom(&context.scope, "aixand.agent", restored)?,
                ),
            ]));
        }
        if inputs
            .get("instructions")
            .and_then(Value::as_str)
            .is_some_and(|value| !value.is_empty())
        {
            return Err(Failure::new(
                "checkpoint",
                "Restoring an agent after launch setup requires runtime input recovery",
            ));
        }
        let agent = &checkpoint["runtime_agent"];
        let expected_session = agent["session_id"]
            .as_str()
            .ok_or_else(|| Failure::new("checkpoint", "The saved agent session is missing"))?;
        let get = Named::from([
            ("run_id".into(), Value::from_json(&checkpoint["run_id"])?),
            ("provider".into(), Value::from_json(&agent["provider"])?),
        ]);
        // A legacy checkpoint cannot attest to the process start time.
        // Preserve its original session-only restore contract.
        context.effect_key = None;
        context.operation.id = "aixand.agents.get".into();
        let values = self.invoke_effect(context.clone(), get, None).await?;
        Python::attach(|py| -> Result<(), Failure> {
            let restored = to_python(py, &context.scope, &values["agent"])?;
            let session: String = restored
                .bind(py)
                .getattr("session_id")
                .and_then(|v| v.extract())
                .map_err(failure)?;
            if session != expected_session
                || values["run_id"].to_json()? != checkpoint["run_id"]
                || values["address"].to_json()? != checkpoint["address"]
            {
                return Err(Failure::new(
                    "checkpoint",
                    "The original managed session could not be restored",
                ));
            }
            Ok(())
        })?;
        Ok(values)
    }

    async fn restore_messages(
        &self,
        context: InvocationContext,
        inputs: Named<Value>,
        checkpoint: serde_json::Value,
    ) -> Result<Named<Value>, Failure> {
        let runtime = context.scope.get::<Runtime>(&self.marker)?;
        let id = context.operation.id.as_str();
        let mailbox = Python::attach(|py| -> Result<Py<PyAny>, Failure> {
            if id == "carrier.message.reply" {
                let original = to_python(py, &context.scope, &inputs["message"])?;
                return original
                    .bind(py)
                    .getattr("_client")
                    .map(Bound::unbind)
                    .map_err(failure);
            }
            to_python(py, &context.scope, &inputs["mailbox"])
        })?;
        let mut outputs = checkpoint_outputs(&checkpoint)?;
        let sent = matches!(id, "carrier.message.send" | "carrier.message.reply");
        if id == "carrier.mailbox.wait" {
            let saved = checkpoint["snapshots"]
                .as_array()
                .ok_or_else(|| Failure::new("checkpoint", "The saved message list is missing"))?;
            let mut messages = Vec::with_capacity(saved.len());
            for row in saved {
                messages.push(restore_message(&runtime, &context, &mailbox, row, sent).await?);
            }
            outputs.insert("messages".into(), Value::Array(messages.into()));
        } else {
            let message =
                restore_message(&runtime, &context, &mailbox, &checkpoint["snapshot"], sent)
                    .await?;
            outputs.insert("message".into(), message);
        }
        Ok(outputs)
    }

    async fn invoke_effect(
        &self,
        context: InvocationContext,
        inputs: Named<Value>,
        approval_id: Option<&str>,
    ) -> Result<Named<Value>, Failure> {
        let runtime = context.scope.get::<Runtime>(&self.marker)?;
        let id = context.operation.id.as_str();
        if id == "aixand.application.run" {
            return applications::run(&runtime, &context, &inputs, applications::Mode::Dispatch)
                .await;
        }
        let invocation_connection = invocation_connection(&runtime, &context)?;
        if matches!(
            id,
            "carrier.message.inspect" | "carrier.message.decode_json"
        ) {
            return Python::attach(|py| {
                let message = to_python(py, &context.scope, &inputs["message"])?;
                if id.ends_with("inspect") {
                    return Ok(Named::from([(
                        "snapshot".into(),
                        snapshot(message.bind(py))?,
                    )]));
                }
                let content: String = message
                    .bind(py)
                    .getattr("content")
                    .and_then(|v| v.extract())
                    .map_err(failure)?;
                Ok(Named::from([(
                    "data".into(),
                    Value::from_json(&parse_json(&content)?)?,
                )]))
            });
        }
        let placement = if id == "aixand.agents.spawn" {
            Self::review_spawn(&runtime, &invocation_connection, &context, &inputs).await?
        } else {
            None
        };
        let (callable, kwargs) = Python::attach(|py| -> Result<_, Failure> {
            let mut fields = inputs.clone();
            // Receiver dispatch is binding metadata, never inferred from workflow strings.
            let (receiver, method) = match id {
                "aixand.agents.spawn" => (None, "spawn"),
                "aixand.agents.get" => (None, "get"),
                "aixand.messaging.mailbox" => (None, "mailbox"),
                "aixand.agent.send" => (Some("agent"), "send"),
                "aixand.agent.wait" => (Some("agent"), "wait"),
                "aixand.agent.stop" => (Some("agent"), "stop"),
                "aixand.agent.inspect" => (Some("agent"), "inspect"),
                "aixand.agent.read_screen" => (Some("agent"), "read_screen"),
                "carrier.message.send" => (Some("mailbox"), "send"),
                "carrier.message.wait_for_reply" => (Some("mailbox"), "wait_for_reply"),
                "carrier.mailbox.wait" => (Some("mailbox"), "wait"),
                "carrier.message.reply" => (Some("message"), "reply"),
                "carrier.message.ack" => (Some("message"), "ack"),
                _ => return Err(Failure::new("binding", "Unsupported binding operation")),
            };
            let callable = if let Some(receiver) = receiver {
                let value = fields
                    .remove(receiver)
                    .ok_or_else(|| Failure::new("input", "Missing capability"))?;
                to_python(py, &context.scope, &value)?
                    .bind(py)
                    .getattr(method)
                    .map_err(failure)?
                    .unbind()
            } else {
                let sdk = py.import("aixand").map_err(failure)?;
                let namespace = if method == "mailbox" {
                    "messaging"
                } else {
                    "agents"
                };
                sdk.getattr(namespace)
                    .and_then(|v| v.getattr(method))
                    .map_err(failure)?
                    .unbind()
            };
            fields.remove("sender"); // Explicit postcondition on correlated reply.
            let kwargs = PyDict::new(py);
            for (key, value) in &fields {
                kwargs
                    .set_item(key, to_python(py, &context.scope, value)?)
                    .map_err(failure)?;
            }
            if receiver.is_none() {
                kwargs
                    .set_item("connection", invocation_connection.bind(py))
                    .map_err(failure)?;
            }
            if let Some(approval_id) = approval_id {
                kwargs
                    .set_item("approval_id", approval_id)
                    .map_err(failure)?;
            }
            if let Some(placement) = &placement {
                kwargs
                    .set_item(
                        "_placement_review",
                        json_object(py, placement).map_err(failure)?,
                    )
                    .map_err(failure)?;
            }
            if matches!(id, "carrier.message.send" | "carrier.message.reply")
                && matches!(fields.get("idempotency_key"), None | Some(Value::Null))
                && let Some(key) = &context.effect_key
            {
                kwargs
                    .set_item("idempotency_key", format!("ir-{key}"))
                    .map_err(failure)?;
            }
            if id == "aixand.agent.send"
                && let Some(key) = &context.effect_key
            {
                kwargs.set_item("delivery_id", key).map_err(failure)?;
            }
            if id == "aixand.agent.stop"
                && let Some(key) = &context.effect_key
            {
                kwargs.set_item("_workflow_key", key).map_err(failure)?;
            }
            let address = fields.get("address").and_then(Value::as_str);
            if matches!(method, "spawn" | "get")
                && let Some(key) = &context.effect_key
                && (address.is_none() || external_carrier(&runtime))
            {
                kwargs.set_item("_workflow_key", key).map_err(failure)?;
            }
            if let Some(address) = address {
                let credentials = if method == "mailbox" {
                    &runtime.config.mailbox_credentials
                } else {
                    &runtime.config.agent_credentials
                };
                if let Some(path) = credentials.get(address) {
                    kwargs.set_item("credentials", path).map_err(failure)?;
                }
                if method == "spawn"
                    && let Some(path) = runtime.config.receipt_credentials.get(address)
                {
                    kwargs
                        .set_item("receipt_credentials", path)
                        .map_err(failure)?;
                }
            }
            Ok((callable, kwargs.unbind()))
        })?;
        // Wrapping every SDK await observes managed consumer failures even during
        // a Carrier reply wait. The SDK cancels and joins the underlying awaitable.
        let connection = Python::attach(|py| invocation_connection.clone_ref(py));
        let call = runtime.loop_.call(callable, kwargs, Some(connection));
        let result = if matches!(
            id,
            "aixand.agents.spawn"
                | "aixand.agent.send"
                | "aixand.agent.stop"
                | "aixand.messaging.mailbox"
                | "carrier.message.send"
                | "carrier.message.reply"
                | "carrier.message.ack"
        ) {
            context.track_effect(call).await?
        } else {
            call.await?
        };
        if matches!(id, "aixand.agents.spawn" | "aixand.agents.get")
            && let Some(observer) = &runtime.session_observer
        {
            let session = Python::attach(|py| -> PyResult<AgentSession> {
                let agent = result.bind(py);
                Ok(AgentSession {
                    invocation: context.invocation_id.clone(),
                    run_id: agent.getattr("run_id")?.extract()?,
                    session_id: agent.getattr("session_id")?.extract()?,
                    provider: agent.getattr("provider")?.extract()?,
                })
            });
            // Optional telemetry must never turn a successful launch into a failure.
            if let Ok(session) = session {
                observer(session);
            }
        }
        match id {
            "aixand.agents.spawn" | "aixand.agents.get" => agent_outputs(&context.scope, result),
            "aixand.agent.send" => Ok(Named::from([(
                "receipt".into(),
                atom(&context.scope, "aixand.input_receipt", result)?,
            )])),
            "aixand.agent.wait" | "aixand.agent.inspect" => Python::attach(|py| {
                Ok(Named::from([(
                    "observation".into(),
                    observation(result.bind(py))?,
                )]))
            }),
            "aixand.agent.stop" => Ok(Named::new()),
            "aixand.agent.read_screen" => Python::attach(|py| {
                let text: String = result
                    .bind(py)
                    .call_method1("decode", ("utf-8", "replace"))
                    .and_then(|v| v.extract())
                    .map_err(failure)?;
                Ok(Named::from([("text".into(), Value::String(text.into()))]))
            }),
            "aixand.messaging.mailbox" => Python::attach(|py| {
                let address: String = result
                    .bind(py)
                    .getattr("address")
                    .and_then(|v| v.extract())
                    .map_err(failure)?;
                Ok(Named::from([
                    ("address".into(), Value::String(address.into())),
                    (
                        "mailbox".into(),
                        atom(&context.scope, "carrier.mailbox", result)?,
                    ),
                ]))
            }),
            "carrier.message.send" | "carrier.message.reply" => {
                message_outputs(&context.scope, result)
            }
            "carrier.message.wait_for_reply" => {
                if let Some(sender) = inputs.get("sender").and_then(Value::as_str) {
                    let actual = Python::attach(|py| {
                        result
                            .bind(py)
                            .getattr("sender")
                            .and_then(|v| v.extract::<String>())
                    })
                    .map_err(failure)?;
                    if actual != sender {
                        return Err(Failure::new(
                            "reply_sender",
                            format!(
                                "Expected reply from {sender:?}, received {actual:?}; reply remains unacknowledged"
                            ),
                        ));
                    }
                }
                message_outputs(&context.scope, result)
            }
            "carrier.message.ack" => Python::attach(|py| {
                let message = to_python(py, &context.scope, &inputs["message"])?;
                let acknowledgment = selected(
                    message.bind(py),
                    &[("message_id", "id"), ("acknowledged_at", "acknowledged_at")],
                )?;
                Ok(Named::from([("acknowledgment".into(), acknowledgment)]))
            }),
            "carrier.mailbox.wait" => Python::attach(|py| {
                let result = result.bind(py);
                let base = selected(
                    result,
                    &[("status", "status"), ("next_after", "next_after")],
                )?;
                let mut outputs = base.as_object().expect("selected object").clone();
                let mut messages = vec![];
                let mut snapshots = vec![];
                for message in result
                    .getattr("messages")
                    .and_then(|v| v.try_iter())
                    .map_err(failure)?
                {
                    let message = message.map_err(failure)?;
                    snapshots.push(snapshot(&message)?);
                    messages.push(atom(&context.scope, "carrier.message", message.unbind())?);
                }
                outputs.insert("messages".into(), Value::Array(messages.into()));
                outputs.insert("snapshots".into(), Value::Array(snapshots.into()));
                Ok(outputs)
            }),
            _ => Err(Failure::new("binding", "Operation produced no mapping")),
        }
    }
}

async fn restore_message(
    runtime: &Runtime,
    context: &InvocationContext,
    mailbox: &Py<PyAny>,
    saved: &serde_json::Value,
    sent: bool,
) -> Result<Value, Failure> {
    let scope = &context.scope;
    let id = saved["id"]
        .as_i64()
        .filter(|id| *id > 0)
        .ok_or_else(|| Failure::new("checkpoint", "The saved Carrier message ID is invalid"))?;
    let (read, args) = Python::attach(|py| -> PyResult<_> {
        let read = mailbox
            .bind(py)
            .getattr(if sent { "receive_sent" } else { "receive" })?;
        let args = PyDict::new(py);
        args.set_item("after", id - 1)?;
        args.set_item("limit", 1)?;
        if let Some(approval) = context.restore_approvals.get(&id.to_string()) {
            args.set_item("approval_id", approval)?;
        }
        Ok((read.unbind(), args.unbind()))
    })
    .map_err(failure)?;
    let page = runtime
        .loop_
        .call(read, args, None)
        .await
        .map_err(|mut error| {
            if error.code == "PolicyError"
                && let Some(details) = error.details.as_deref_mut()
            {
                details["restore_message_id"] = id.into();
            }
            error
        })?;
    Python::attach(|py| {
        let message = page
            .bind(py)
            .getattr("messages")
            .and_then(|items| items.get_item(0))
            .map_err(|_| Failure::new("checkpoint", "The saved Carrier message is unavailable"))?;
        let mut observed = snapshot(&message)?.to_json()?;
        observed["acknowledged_at"] = saved["acknowledged_at"].clone();
        if &observed != saved {
            return Err(Failure::new(
                "checkpoint",
                "Carrier message identity or content changed",
            ));
        }
        let acknowledgment = to_python(py, scope, &Value::from_json(&saved["acknowledged_at"])?)?;
        message
            .setattr("acknowledged_at", acknowledgment.bind(py))
            .map_err(failure)?;
        atom(scope, "carrier.message", message.unbind())
    })
}
