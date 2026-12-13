//! Portable workflow authoring for editors and other clients.
use aixand_ir::{
    AIXAND_CATALOG, Catalog, CatalogRegistry, Type, VERIFIER_CATALOG, ValidationError,
    canonicalize, compatible, parse_catalog, parse_json, parse_workflow, validate_type,
    validate_workflow, visible_operations,
};
use aixand_ir_frontend::{MappingRegistry, compile_python_with_source_map};
use serde::{Deserialize, Serialize};
use serde_json::{Value as Json, json};

pub const AUTHORING_V1_SCHEMA: &str = include_str!("../schemas/authoring-v1.schema.json");

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub enum Schema {
    #[serde(rename = "aixand.workflow-authoring/v1")]
    V1,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub schema: Schema,
    pub operation: Operation,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum Operation {
    Catalogs {},
    Validate {
        source: String,
    },
    References {
        source: String,
        expected: Json,
        before: u64,
        #[serde(default = "body_pointer")]
        sequence: String,
    },
    Example {
        variant: Example,
    },
    Compile {
        language: Language,
        source: String,
        #[serde(default = "source_filename")]
        filename: String,
    },
}

fn body_pointer() -> String {
    "/body".into()
}

fn source_filename() -> String {
    "<workflow>".into()
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Example {
    Hand,
    Python,
    Branch,
    BranchPython,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Language {
    Python,
}

#[derive(Debug, Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum Response {
    Ok {
        schema: Schema,
        result: Json,
    },
    Error {
        schema: Schema,
        error: AuthoringError,
    },
}

#[derive(Debug, Serialize, thiserror::Error)]
#[error("{code}: {message}")]
pub struct AuthoringError {
    pub code: &'static str,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub details: Option<Json>,
}

impl AuthoringError {
    fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            details: None,
        }
    }
}

impl From<ValidationError> for AuthoringError {
    fn from(error: ValidationError) -> Self {
        Self {
            code: "validation",
            message: error.to_string(),
            details: Some(json!({"diagnostics":error.0})),
        }
    }
}

pub struct Authoring {
    catalogs: Vec<Catalog>,
    registry: CatalogRegistry,
}

impl Authoring {
    pub fn new(catalogs: Vec<Catalog>) -> Result<Self, ValidationError> {
        let registry = CatalogRegistry::new(catalogs.clone())?;
        Ok(Self { catalogs, registry })
    }

    pub fn bundled() -> Result<Self, ValidationError> {
        Self::new(vec![
            parse_catalog(AIXAND_CATALOG)?,
            parse_catalog(VERIFIER_CATALOG)?,
        ])
    }

    pub fn registry(&self) -> &CatalogRegistry {
        &self.registry
    }

    /// Decode the public envelope at a transport boundary.
    pub fn respond_json(&self, value: Json) -> Response {
        match serde_json::from_value(value) {
            Ok(request) => self.respond(request),
            Err(error) => Response::Error {
                schema: Schema::V1,
                error: AuthoringError::new("request", error.to_string()),
            },
        }
    }

    pub fn respond(&self, request: Request) -> Response {
        match self.execute(request.operation) {
            Ok(result) => Response::Ok {
                schema: request.schema,
                result,
            },
            Err(error) => Response::Error {
                schema: request.schema,
                error,
            },
        }
    }

    pub fn execute(&self, operation: Operation) -> Result<Json, AuthoringError> {
        match operation {
            Operation::Catalogs {} => Ok(json!({"catalogs":self.catalogs})),
            Operation::Validate { source } => Ok(self.validate(&source)),
            Operation::References {
                source,
                expected,
                before,
                sequence,
            } => self.references(&source, expected, Some(before), &sequence),
            Operation::Example { variant } => {
                let text = match variant {
                    Example::Hand => include_str!("../../../examples/real-agent/workflow.json"),
                    Example::Python => {
                        include_str!("../../../examples/python/managed_codex_two_turns.json")
                    }
                    Example::Branch => include_str!("../../../examples/branching/workflow.json"),
                    Example::BranchPython => {
                        include_str!("../../../examples/branching/generated.json")
                    }
                };
                Ok(json!({"document":parse_json(text)?}))
            }
            Operation::Compile {
                language: Language::Python,
                source,
                filename,
            } => {
                let compiled = compile_python_with_source_map(
                    &source,
                    &filename,
                    &self.registry,
                    &MappingRegistry::aixand(),
                )
                .map_err(|error| AuthoringError {
                    code: "compiler",
                    message: error.to_string(),
                    details: Some(json!({"diagnostics":error.diagnostics})),
                })?;
                let document = json!(compiled.workflow);
                Ok(json!({
                    "language":"python", "ir_version":compiled.workflow.ir_version,
                    "document":document, "canonical":canonical_text(&document)?,
                    "source_map":compiled.source_map,
                }))
            }
        }
    }

    fn validate(&self, source: &str) -> Json {
        let workflow = match parse_workflow(source) {
            Ok(workflow) => workflow,
            Err(error) => return json!({"valid":false,"phase":"structural","diagnostics":error.0}),
        };
        let document = parse_json(source).expect("parsed source");
        match validate_workflow(&workflow, &self.registry) {
            Ok(warnings) => json!({"valid":true,"diagnostics":warnings,"document":document,
                "canonical":canonical_text(&document).expect("validated JSON")}),
            Err(error) => {
                json!({"valid":false,"phase":"semantic","diagnostics":error.0,"document":document})
            }
        }
    }

    /// The optional position allows legacy transports to preserve diagnostic order.
    pub fn references(
        &self,
        source: &str,
        expected: Json,
        before: Option<u64>,
        sequence: &str,
    ) -> Result<Json, AuthoringError> {
        let workflow = parse_workflow(source)?;
        let expected: Type = serde_json::from_value(expected)
            .map_err(|error| AuthoringError::new("type", error.to_string()))?;
        validate_type(&expected, "expected")?;
        let before = before
            .and_then(|value| usize::try_from(value).ok())
            .ok_or_else(|| AuthoringError::new("request", "Expected sequence position"))?;
        let mut candidates = vec![];
        for (name, input) in &workflow.inputs {
            collect_references(
                &input.ty,
                &expected,
                json!({"kind":"ref","source":"input","name":name}),
                format!("workflow.{name}"),
                &mut candidates,
                0,
            );
        }
        for step in visible_operations(&workflow, sequence, before)? {
            if let Some(definition) = self
                .registry
                .resolve(step.identity().expect("visible operation"))
            {
                for (output, port) in &definition.outputs {
                    collect_references(
                        &port.ty,
                        &expected,
                        json!({"kind":"ref","source":"step","step":step.id(),"output":output}),
                        format!("{}.{output}", step.id()),
                        &mut candidates,
                        0,
                    );
                }
            }
        }
        Ok(json!(candidates))
    }
}

fn canonical_text(document: &Json) -> Result<String, ValidationError> {
    Ok(String::from_utf8(canonicalize(document)?).expect("canonical JSON is UTF-8"))
}

fn collect_references(
    ty: &Type,
    expected: &Type,
    reference: Json,
    label: String,
    candidates: &mut Vec<Json>,
    depth: usize,
) {
    if candidates.len() >= 1000 || depth > 12 {
        return;
    }
    if compatible(ty, expected) {
        candidates.push(json!({"label":label,"value":reference,"type":ty}));
    }
    if let Type::Object {
        properties,
        required,
        nullable: false,
        ..
    } = ty
    {
        for (key, child) in properties {
            if !required.contains(key) {
                continue;
            }
            let mut next = reference.clone();
            let mut path = next
                .get("path")
                .and_then(Json::as_array)
                .cloned()
                .unwrap_or_default();
            path.push(json!(key));
            next["path"] = json!(path);
            collect_references(
                child,
                expected,
                next,
                format!("{label}.{key}"),
                candidates,
                depth + 1,
            );
        }
    }
}
