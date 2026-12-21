//! Application dispatch and optional owner receipts for a journaled invocation.
use super::*;

pub(super) enum Mode {
    Dispatch,
    Inspect,
}

pub(super) fn has_lookup(config: &Config, inputs: &Named<Value>) -> bool {
    inputs
        .get("name")
        .and_then(Value::as_str)
        .is_some_and(|name| config.application_receipts.contains_key(name))
}

pub(super) fn validate(py: Python<'_>, config: &Config) -> PyResult<()> {
    for (name, target) in &config.application_receipts {
        if !config.applications.contains_key(name) {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "Receipt lookup requires an installed application",
            ));
        }
        let lookup = application(py, target)?;
        for dispatch in config.applications.values() {
            if lookup.is(application(py, dispatch)?) {
                return Err(pyo3::exceptions::PyValueError::new_err(
                    "An application entrypoint cannot inspect receipts",
                ));
            }
        }
    }
    Ok(())
}

fn uncertain() -> Failure {
    Failure::new(
        "effect_uncertain",
        "The application owner has not confirmed the original result",
    )
}

pub(super) async fn run(
    runtime: &Runtime,
    context: &InvocationContext,
    inputs: &Named<Value>,
    mode: Mode,
) -> Result<Named<Value>, Failure> {
    let name = inputs["name"]
        .as_str()
        .ok_or_else(|| Failure::new("input", "Missing application name"))?;
    let dispatch = runtime.config.applications.get(name).ok_or_else(|| {
        Failure::new(
            "application_not_installed",
            format!("Host has not installed application {name:?}"),
        )
    })?;
    let lookup = runtime.config.application_receipts.get(name);
    let key = context.effect_key.as_deref().filter(|_| lookup.is_some());
    let target = match mode {
        Mode::Dispatch => dispatch,
        Mode::Inspect => lookup.filter(|_| key.is_some()).ok_or_else(uncertain)?,
    };
    let connection = invocation_connection(runtime, context)?;
    let (callable, kwargs) = Python::attach(|py| -> Result<_, Failure> {
        let callable = application(py, target).map_err(failure)?;
        // Recheck aliases at use, including for already-open embedded connections.
        if matches!(mode, Mode::Inspect) {
            validate(py, &runtime.config).map_err(|_| uncertain())?;
        }
        let kwargs = PyDict::new(py);
        kwargs
            .set_item("connection", connection.bind(py))
            .map_err(failure)?;
        kwargs
            .set_item(
                "arguments",
                to_python(py, &context.scope, &inputs["arguments"])?,
            )
            .map_err(failure)?;
        if let Some(key) = key {
            kwargs.set_item("effect_key", key).map_err(failure)?;
        }
        Ok((callable.unbind(), kwargs.unbind()))
    })?;
    let call = runtime.loop_.call(callable, kwargs, Some(connection));
    let result = match mode {
        Mode::Dispatch => context.track_effect(call).await?,
        Mode::Inspect => call.await.map_err(|_| uncertain())?,
    };
    let json = Python::attach(|py| -> Result<_, Failure> {
        let kwargs = PyDict::new(py);
        kwargs.set_item("allow_nan", false).map_err(failure)?;
        let text: String = py
            .import("json")
            .and_then(|json| json.getattr("dumps"))
            .and_then(|dumps| dumps.call((result.bind(py),), Some(&kwargs)))
            .and_then(|value| value.extract())
            .map_err(failure)?;
        Ok(parse_json(&text)?)
    });
    let output = match mode {
        Mode::Dispatch => json?,
        Mode::Inspect => {
            let mut receipt = json.map_err(|_| uncertain())?;
            if receipt["state"] != "completed" || receipt["effect_key"].as_str() != key {
                return Err(uncertain());
            }
            receipt.get_mut("result").ok_or_else(uncertain)?.take()
        }
    };
    Ok(Named::from([("result".into(), Value::from_json(&output)?)]))
}
