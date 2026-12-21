//! Prepared subworkflow snapshots and durable child admission.
use crate::{
    Error, Job, JobState, Result, Submission,
    graph::{self, InputProvenance, ReportProof},
    human::WaitRequest,
    model::{digest, now},
    store::{Store, event, get, insert_job, read_checkpoint, settle, write_checkpoint},
};
use aixand_ir::{PathSegment, Type, Workflow};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet},
};

const MAX_ITERATION_ITEMS: usize = 100;
const MAX_ITERATION_PARALLELISM: usize = 8;
const CALL_PROVENANCE: &str = "composition_call_provenance";

#[derive(Clone, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Reference {
    pub schema: String,
    pub scope: String,
    pub definition_id: String,
    pub digest: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Definition {
    reference: Reference,
    canonical: String,
    calls: Vec<Call>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Call {
    pub id: String,
    child: Reference,
    arguments: Vec<Argument>,
    results: Vec<Output>,
    #[serde(rename = "forEach")]
    pub iteration: Option<Iteration>,
    #[serde(rename = "humanWait")]
    pub approval: Option<WaitRequest>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Iteration {
    collection: Source,
    item_type: Type,
    max_items: usize,
    pub parallelism: usize,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Argument {
    input: String,
    value: Source,
}

#[derive(Deserialize)]
#[serde(tag = "source", rename_all = "snake_case", deny_unknown_fields)]
enum Source {
    Literal {
        value: Value,
    },
    ParentInput {
        name: String,
        #[serde(default)]
        path: Vec<PathSegment>,
    },
    ParentOutput {
        name: String,
        #[serde(default)]
        path: Vec<PathSegment>,
    },
    CallResult {
        call: String,
        name: String,
        #[serde(default)]
        path: Vec<PathSegment>,
    },
    IterationItem {
        #[serde(default)]
        path: Vec<PathSegment>,
    },
    IterationIndex,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Output {
    output: String,
    #[serde(rename = "as")]
    alias: String,
    #[serde(rename = "type")]
    ty: Type,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Snapshot {
    #[serde(rename = "schema")]
    _schema: String,
    root: Reference,
    definitions: Vec<Definition>,
    diagnostics: Vec<Value>,
}

#[derive(Clone, Copy, Default)]
pub(crate) struct CompositionBounds {
    depth: usize,
    max_items: usize,
    max_parallelism: usize,
    iterations: u64,
    child_runs: u64,
}

impl CompositionBounds {
    pub(crate) fn evidence(self) -> Value {
        json!({
            "schema_version": 1, "depth": self.depth, "max_items": self.max_items,
            "max_parallelism": self.max_parallelism, "iterations": self.iterations,
            "child_runs": self.child_runs,
        })
    }
}

pub(crate) struct Composition {
    version: u8,
    bounds: CompositionBounds,
    root: Reference,
    nodes: BTreeMap<Reference, (Definition, Value, Workflow)>,
}

fn invalid(message: impl Into<String>) -> Error {
    Error::new("composition", message)
}

fn named(name: &str) -> bool {
    let mut bytes = name.bytes();
    bytes
        .next()
        .is_some_and(|first| first.is_ascii_alphabetic() || first == b'_')
        && bytes.all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
}

fn checked_json(value: &Value, ty: &Type, name: &str) -> Result<()> {
    let value = aixand_ir::Value::from_json(value)?;
    aixand_ir::validate_value(&value, ty, name)
        .map_err(|error| Error::new("composition_mapping", error.to_string()))
}

impl Composition {
    pub fn version(value: &Value) -> Option<u8> {
        match value["schema"].as_str()? {
            "aixand.workflow-composition-prepared/v1" => Some(1),
            "aixand.workflow-composition-prepared/v2" => Some(2),
            "aixand.workflow-composition-prepared/v3" => Some(3),
            _ => None,
        }
    }

    pub fn parse(value: &Value) -> Result<Self> {
        let version =
            Self::version(value).ok_or_else(|| invalid("Use a versioned prepared composition"))?;
        let snapshot: Snapshot = serde_json::from_value(value.clone())?;
        if snapshot.definitions.is_empty()
            || snapshot
                .diagnostics
                .iter()
                .any(|d| d["severity"] == "error")
        {
            return Err(invalid("Use a validated prepared composition"));
        }
        let mut nodes = BTreeMap::new();
        for definition in snapshot.definitions {
            let reference = &definition.reference;
            let document = aixand_ir::parse_json(&definition.canonical)?;
            if reference.schema != "aixand.workflow-definition-ref/v1"
                || reference.scope != snapshot.root.scope
                || reference.definition_id.trim().is_empty()
                || definition.canonical.as_bytes() != aixand_ir::canonicalize(&document)?
                || digest(&document)?.strip_prefix("sha256:") != Some(reference.digest.as_str())
            {
                return Err(invalid(
                    "Composition definition does not match its scoped canonical pin",
                ));
            }
            let body = aixand_ir::parse_workflow(&definition.canonical)?;
            if body.inputs.values().any(|input| !input.ty.json_only())
                || body.outputs.values().any(|output| !output.ty.json_only())
            {
                return Err(invalid(
                    "Composition inputs and outputs must carry portable JSON",
                ));
            }
            if nodes
                .insert(reference.clone(), (definition, document, body))
                .is_some()
            {
                return Err(invalid("A composition definition is duplicated"));
            }
        }
        let mut plan = Self {
            version,
            bounds: CompositionBounds::default(),
            root: snapshot.root,
            nodes,
        };
        let mut bounds = BTreeMap::new();
        for reference in plan.nodes.keys() {
            plan.validate_calls(reference)?;
            plan.node_bounds(reference, &mut BTreeSet::new(), &mut bounds)?;
        }
        plan.node(&plan.root)?;
        plan.bounds = bounds[&plan.root];
        Ok(plan)
    }

    pub(crate) fn bounds(&self) -> CompositionBounds {
        self.bounds
    }

    fn node(&self, reference: &Reference) -> Result<&(Definition, Value, Workflow)> {
        self.nodes
            .get(reference)
            .ok_or_else(|| invalid("Composition definition is missing from the snapshot"))
    }

    fn node_bounds<'a>(
        &'a self,
        reference: &'a Reference,
        stack: &mut BTreeSet<&'a Reference>,
        memo: &mut BTreeMap<&'a Reference, CompositionBounds>,
    ) -> Result<CompositionBounds> {
        if let Some(bounds) = memo.get(reference) {
            return Ok(*bounds);
        }
        if stack.len() >= 8 || !stack.insert(reference) {
            return Err(invalid(
                "Composition calls must be acyclic and at most eight definitions deep",
            ));
        }
        let mut bounds = CompositionBounds {
            depth: 1,
            ..Default::default()
        };
        for call in &self.node(reference)?.0.calls {
            let child = self.node_bounds(&call.child, stack, memo)?;
            bounds.depth = bounds.depth.max(1 + child.depth);
            if bounds.depth > 8 {
                return Err(invalid("Composition calls exceed eight definitions"));
            }
            let items = call
                .iteration
                .as_ref()
                .map_or(0, |iteration| iteration.max_items);
            let parallelism = call
                .iteration
                .as_ref()
                .map_or(0, |iteration| iteration.parallelism);
            bounds.max_items = bounds.max_items.max(items).max(child.max_items);
            bounds.max_parallelism = bounds
                .max_parallelism
                .max(parallelism)
                .max(child.max_parallelism);
            // A shared subtree runs again for every call and for every mapped item.
            let copies = items.max(1) as u64;
            let total = bounds
                .child_runs
                .saturating_add(copies.saturating_mul(1 + child.child_runs));
            if total > (1 << 53) - 1 {
                return Err(invalid(
                    "Composition child count exceeds the exact JSON integer range",
                ));
            }
            bounds.child_runs = total;
            bounds.iterations += items as u64 + copies * child.iterations;
        }
        stack.remove(reference);
        memo.insert(reference, bounds);
        Ok(bounds)
    }

    fn validate_calls(&self, reference: &Reference) -> Result<()> {
        let (definition, _, parent) = self.node(reference)?;
        let mut previous: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
        for call in &definition.calls {
            if !named(&call.id) || previous.contains_key(call.id.as_str()) {
                return Err(invalid("Subworkflow call IDs must be distinct names"));
            }
            let child = &self.node(&call.child)?.2;
            let source_valid = |source: &Source, item: bool| match source {
                Source::Literal { .. } => true,
                Source::ParentInput { name, .. } => parent.inputs.contains_key(name),
                Source::ParentOutput { name, .. } => parent.outputs.contains_key(name),
                Source::CallResult { call, name, .. } => previous
                    .get(call.as_str())
                    .is_some_and(|aliases| aliases.contains(name.as_str())),
                Source::IterationItem { .. } | Source::IterationIndex => item,
            };
            if let Some(iteration) = &call.iteration {
                if self.version < 2
                    || !iteration.item_type.json_only()
                    || !(1..=MAX_ITERATION_ITEMS).contains(&iteration.max_items)
                    || !(1..=MAX_ITERATION_PARALLELISM.min(iteration.max_items))
                        .contains(&iteration.parallelism)
                    || !source_valid(&iteration.collection, false)
                {
                    return Err(invalid("Invalid or unsupported collection iteration"));
                }
                aixand_ir::validate_type(&iteration.item_type, "itemType")?;
            }
            if let Some(approval) = &call.approval {
                if self.version < 3 {
                    return Err(invalid("Human waits require composition v3"));
                }
                approval.validate()?;
            }
            let mut mapped = BTreeSet::new();
            for argument in &call.arguments {
                let input = child.inputs.get(&argument.input).ok_or_else(|| {
                    invalid("Subworkflow arguments must name declared child inputs")
                })?;
                if !mapped.insert(argument.input.as_str()) {
                    return Err(invalid("A child input can only be mapped once"));
                }
                if let Source::Literal { value } = &argument.value {
                    checked_json(value, &input.ty, &argument.input)?;
                }
                if !source_valid(&argument.value, call.iteration.is_some()) {
                    return Err(invalid(
                        "Argument source must be a parent port, earlier call alias or current item",
                    ));
                }
            }
            if child
                .inputs
                .iter()
                .any(|(name, input)| input.default.is_none() && !mapped.contains(name.as_str()))
            {
                return Err(invalid("A required subworkflow input is not mapped"));
            }
            let mut aliases = BTreeSet::new();
            for output in &call.results {
                if !child.outputs.contains_key(&output.output)
                    || !named(&output.alias)
                    || !aliases.insert(output.alias.as_str())
                    || !output.ty.json_only()
                {
                    return Err(invalid(
                        "Child outputs need distinct portable result aliases",
                    ));
                }
                aixand_ir::validate_type(&output.ty, &output.alias)?;
            }
            previous.insert(call.id.as_str(), aliases);
        }
        Ok(())
    }

    pub fn body(&self, submission: &Submission) -> Result<Submission> {
        Ok(Submission {
            workflow: self.node(&self.root)?.1.clone(),
            ..submission.clone()
        })
    }

    pub fn templates(&self, submission: &Submission) -> impl Iterator<Item = Submission> + '_ {
        let metadata = submission.metadata.clone();
        self.nodes.values().map(move |(_, document, _)| Submission {
            key: "composition-template".into(),
            workflow: document.clone(),
            inputs: json!({}),
            metadata: metadata.clone(),
        })
    }

    pub fn calls(&self) -> &[Call] {
        &self.nodes[&self.root].0.calls
    }

    pub(crate) fn provenance<'a>(
        &'a self,
        job: &'a str,
        body: &'a Value,
        checkpoint: &'a Value,
    ) -> Result<CompositionProvenance<'a>> {
        Ok(CompositionProvenance {
            job,
            workflow: &self.node(&self.root)?.2,
            body,
            checkpoint,
            inputs: graph::input_provenance(checkpoint)?,
            calls: checkpoint
                .get(CALL_PROVENANCE)
                .cloned()
                .map(serde_json::from_value)
                .transpose()?
                .unwrap_or_default(),
        })
    }

    pub(crate) fn call_provenance(
        &self,
        call: &Call,
        child: &Job,
        checkpoint: &Value,
    ) -> Result<InputProvenance> {
        if call.results.is_empty() || graph::input_provenance(checkpoint)?.is_empty() {
            return Ok(InputProvenance::new());
        }
        let body = child
            .result
            .as_ref()
            .and_then(|result| result.get("body"))
            .ok_or_else(|| invalid("The completed child has no body result"))?;
        let outputs = call
            .results
            .iter()
            .map(|export| {
                (
                    export.alias.clone(),
                    graph::output_pointer(&[PathSegment::Key(export.output.clone())]),
                )
            })
            .collect();
        let (_, ports) = graph::continuation_provenance(
            &child.id,
            &self.node(&call.child)?.2,
            checkpoint,
            body,
            &outputs,
        )?;
        Ok(ports)
    }

    pub fn child(
        &self,
        state: &Waiting,
        call: &Call,
        key: String,
        item: Option<(usize, &Value)>,
    ) -> Result<Submission> {
        let mut workflow = state.parent.submission.workflow.clone();
        workflow["root"] = json!({"schema":call.child.schema,"scope":call.child.scope,
                                 "definitionId":call.child.definition_id,"digest":call.child.digest});
        let inputs = self.child_inputs(state, call, item)?;
        let mut metadata = state.parent.submission.metadata.clone();
        metadata
            .as_object_mut()
            .expect("validated metadata")
            .remove(crate::model::EMERGENCY_CAPACITY_METADATA);
        metadata["parent_job_id"] = json!(state.parent.id);
        metadata["subworkflow_call_id"] = json!(call.id);
        if let Some((index, _)) = item {
            metadata["subworkflow_item_index"] = json!(index);
        } else {
            metadata
                .as_object_mut()
                .expect("validated metadata")
                .remove("subworkflow_item_index");
        }
        Ok(Submission {
            key,
            workflow,
            inputs,
            metadata,
        })
    }

    pub fn child_inputs(
        &self,
        state: &Waiting,
        call: &Call,
        item: Option<(usize, &Value)>,
    ) -> Result<Value> {
        let parent_body = &self.node(&self.root)?.2;
        let child_body = &self.node(&call.child)?.2;
        let mut inputs = serde_json::Map::new();
        for argument in &call.arguments {
            let value = argument
                .value
                .resolve(state, parent_body, item)
                .ok_or_else(|| {
                    Error::new(
                        "composition_mapping",
                        format!("No JSON value for child input {}", argument.input),
                    )
                })?;
            checked_json(
                &value,
                &child_body.inputs[&argument.input].ty,
                &argument.input,
            )?;
            inputs.insert(argument.input.clone(), value.into_owned());
        }
        Ok(Value::Object(inputs))
    }

    pub fn collection<'a>(
        &'a self,
        state: &'a Waiting,
        iteration: &'a Iteration,
    ) -> Result<Cow<'a, Value>> {
        let body = &self.node(&self.root)?.2;
        let value = iteration
            .collection
            .resolve(state, body, None)
            .filter(|value| value.is_array())
            .ok_or_else(|| Error::new("composition_iteration", "Iteration requires an array"))?;
        if value
            .as_array()
            .is_some_and(|items| items.len() > iteration.max_items)
        {
            return Err(Error::new(
                "composition_iteration",
                "Collection exceeds maxItems",
            ));
        }
        Ok(value)
    }
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum CallProvenance {
    Single(InputProvenance),
    Mapped {
        items: BTreeMap<usize, InputProvenance>,
        collection: ReportProof,
    },
}

impl CallProvenance {
    pub(crate) fn fields(&self) -> ReportProof {
        match self {
            Self::Single(outputs) => merge_proofs(outputs.values().cloned()),
            Self::Mapped { items, collection } => merge_proofs(
                std::iter::once(collection.clone()).chain(items.iter().flat_map(
                    |(index, outputs)| {
                        outputs.iter().map(move |(alias, proof)| {
                            proof
                                .clone()
                                .nest(alias, &[PathSegment::Index(*index as u64)])
                        })
                    },
                )),
            ),
        }
    }

    fn select_alias(&self, alias: &str, port: &str, path: &[PathSegment]) -> ReportProof {
        match self {
            Self::Single(outputs) => select_port(outputs, alias, port, path),
            Self::Mapped { items, collection } => match path {
                [PathSegment::Index(index), tail @ ..] => usize::try_from(*index)
                    .ok()
                    .and_then(|index| items.get(&index))
                    .map(|outputs| select_port(outputs, alias, port, tail))
                    .unwrap_or_default(),
                [] => merge_proofs(std::iter::once(collection.clone()).chain(
                    items.iter().filter_map(|(index, outputs)| {
                        Some(
                            outputs
                                .get(alias)?
                                .clone()
                                .nest(port, &[PathSegment::Index(*index as u64)]),
                        )
                    }),
                )),
                _ => ReportProof::default(),
            },
        }
    }

    fn aliases(&self, port: &str) -> ReportProof {
        let outputs = match self {
            Self::Single(outputs) => outputs.keys().collect::<BTreeSet<_>>(),
            Self::Mapped { items, .. } => {
                items.values().flat_map(|outputs| outputs.keys()).collect()
            }
        };
        let mut proof = merge_proofs(outputs.into_iter().map(|alias| {
            self.select_alias(alias, port, &[])
                .nest(port, &[PathSegment::Key(alias.clone())])
        }));
        if let Self::Mapped { collection, .. } = self {
            proof.merge(collection.clone());
        }
        proof
    }
}

pub(crate) fn merge_proofs(proofs: impl IntoIterator<Item = ReportProof>) -> ReportProof {
    let mut merged = ReportProof::default();
    for proof in proofs {
        merged.merge(proof);
    }
    merged
}

fn select_port(
    ports: &InputProvenance,
    name: &str,
    port: &str,
    path: &[PathSegment],
) -> ReportProof {
    ports
        .get(name)
        .map(|proof| proof.select(port, path))
        .unwrap_or_default()
}

pub(crate) struct CompositionProvenance<'a> {
    job: &'a str,
    workflow: &'a Workflow,
    body: &'a Value,
    checkpoint: &'a Value,
    inputs: InputProvenance,
    calls: BTreeMap<String, CallProvenance>,
}

impl CompositionProvenance<'_> {
    pub(crate) fn collection_proof(&self, iteration: &Iteration) -> Result<ReportProof> {
        Ok(self.source(&iteration.collection, "", &[])?.control_only())
    }

    fn body_proof(&self, port: &str, path: &[PathSegment]) -> Result<ReportProof> {
        if self.inputs.is_empty() {
            return Ok(ReportProof::default());
        }
        let map = BTreeMap::from([(port.to_owned(), graph::output_pointer(path))]);
        let (_, mut bound) = graph::continuation_provenance(
            self.job,
            self.workflow,
            self.checkpoint,
            self.body,
            &map,
        )?;
        Ok(bound.remove(port).unwrap_or_default())
    }

    fn call_proof(&self, port: &str, path: &[PathSegment]) -> ReportProof {
        match path {
            [PathSegment::Key(call), PathSegment::Key(alias), tail @ ..] => self
                .calls
                .get(call)
                .map(|proof| proof.select_alias(alias, port, tail))
                .unwrap_or_default(),
            [PathSegment::Key(call)] => self
                .calls
                .get(call)
                .map(|proof| proof.aliases(port))
                .unwrap_or_default(),
            [] => merge_proofs(self.calls.iter().map(|(call, proof)| {
                proof
                    .aliases(port)
                    .nest(port, &[PathSegment::Key(call.clone())])
            })),
            _ => ReportProof::default(),
        }
    }

    pub(crate) fn result_proof(&self, port: &str, path: &[PathSegment]) -> Result<ReportProof> {
        match path {
            [PathSegment::Key(section), tail @ ..] if section == "body" => {
                self.body_proof(port, tail)
            }
            [PathSegment::Key(section), tail @ ..] if section == "calls" => {
                Ok(self.call_proof(port, tail))
            }
            [] => Ok(merge_proofs([
                self.body_proof(port, &[])?
                    .nest(port, &[PathSegment::Key("body".into())]),
                self.call_proof(port, &[])
                    .nest(port, &[PathSegment::Key("calls".into())]),
            ])),
            _ => Ok(ReportProof::default()),
        }
    }

    fn source(&self, source: &Source, port: &str, suffix: &[PathSegment]) -> Result<ReportProof> {
        let full_path =
            |path: &[PathSegment]| path.iter().chain(suffix).cloned().collect::<Vec<_>>();
        match source {
            Source::ParentInput { name, path } => {
                Ok(select_port(&self.inputs, name, port, &full_path(path)))
            }
            Source::ParentOutput { name, path } => self.body_proof(
                port,
                &std::iter::once(PathSegment::Key(name.clone()))
                    .chain(full_path(path))
                    .collect::<Vec<_>>(),
            ),
            Source::CallResult { call, name, path } => Ok(self
                .calls
                .get(call)
                .map(|proof| proof.select_alias(name, port, &full_path(path)))
                .unwrap_or_default()),
            _ => Ok(ReportProof::default()),
        }
    }

    pub(crate) fn child_inputs(
        &self,
        call: &Call,
        item: Option<usize>,
    ) -> Result<(ReportProof, InputProvenance)> {
        let iteration =
            call.iteration.as_ref().zip(item).map(|(iteration, index)| {
                (&iteration.collection, PathSegment::Index(index as u64))
            });
        let mut ports = InputProvenance::new();
        for argument in &call.arguments {
            let port = &argument.input;
            let proof = match (&argument.value, &iteration) {
                (Source::IterationItem { path }, Some((collection, index))) => {
                    let path = std::iter::once(index.clone())
                        .chain(path.iter().cloned())
                        .collect::<Vec<_>>();
                    self.source(collection, port, &path)?
                }
                (Source::IterationIndex, Some((collection, index))) => self
                    .source(collection, port, std::slice::from_ref(index))?
                    .control_only(),
                (source, _) => self.source(source, port, &[])?,
            };
            if !proof.attempts.is_empty() {
                ports.insert(port.clone(), proof);
            }
        }
        let mut proof = merge_proofs(ports.values().cloned());
        if let Some((collection, index)) = iteration {
            proof.merge(self.source(collection, "", &[index])?.control_only());
        }
        Ok((proof, ports))
    }
}

impl Source {
    fn resolve<'a>(
        &'a self,
        state: &'a Waiting,
        parent: &'a Workflow,
        item: Option<(usize, &'a Value)>,
    ) -> Option<Cow<'a, Value>> {
        let value = match self {
            Self::Literal { value } => Some(value),
            Self::ParentInput { name, path } => descend(
                state
                    .parent
                    .submission
                    .inputs
                    .get(name)
                    .or_else(|| parent.inputs.get(name)?.default.as_ref()),
                path,
            ),
            Self::ParentOutput { name, path } => descend(state.body.get(name), path),
            Self::CallResult { call, name, path } => {
                descend(state.aliases.get(call).and_then(|v| v.get(name)), path)
            }
            Self::IterationItem { path } => descend(item.map(|(_, value)| value), path),
            Self::IterationIndex => return item.map(|(index, _)| Cow::Owned(json!(index))),
        };
        value.map(Cow::Borrowed)
    }
}

impl Iteration {
    pub fn validate_item(&self, value: &Value) -> Result<()> {
        checked_json(value, &self.item_type, "itemType")
    }
}

fn descend<'a>(mut value: Option<&'a Value>, path: &[PathSegment]) -> Option<&'a Value> {
    for segment in path {
        value = match segment {
            PathSegment::Key(key) => value?.as_object()?.get(key),
            PathSegment::Index(index) => value?.as_array()?.get(usize::try_from(*index).ok()?),
        };
    }
    value
}

impl Call {
    pub fn iteration_output(&self, children: impl Iterator<Item = Result<Job>>) -> Result<Value> {
        let mut aliases: BTreeMap<&str, Vec<Value>> = self
            .results
            .iter()
            .map(|output| (output.alias.as_str(), Vec::new()))
            .collect();
        let mut bytes = 0;
        for child in children {
            let mut published = self.publish(&child?)?;
            for (name, items) in &mut aliases {
                let value = published
                    .as_object_mut()
                    .and_then(|output| output.remove(*name))
                    .ok_or_else(|| invalid("An iteration result alias is missing"))?;
                bytes += serde_json::to_vec(&value)?.len() + 1;
                if bytes > crate::model::MAX_RESPONSE_BYTES / 2 {
                    return Err(invalid("Collection aliases exceed the result size limit"));
                }
                items.push(value);
            }
        }
        Ok(json!(aliases))
    }

    pub fn publish(&self, child: &Job) -> Result<Value> {
        let body = child
            .result
            .as_ref()
            .and_then(|result| result.get("body"))
            .ok_or_else(|| invalid("The completed child has no body result"))?;
        let mut aliases = serde_json::Map::new();
        for output in &self.results {
            let value = body
                .get(&output.output)
                .ok_or_else(|| invalid("The completed child did not publish a mapped output"))?;
            checked_json(value, &output.ty, &output.alias)?;
            aliases.insert(output.alias.clone(), value.clone());
        }
        Ok(Value::Object(aliases))
    }
}

pub(crate) const CHILD_PREFIX: &str = "runner:subworkflow:";

pub(crate) struct Waiting {
    pub parent: Job,
    pub body: Value,
    pub aliases: Value,
    pub index: usize,
    pub hold_generation: i64,
    pub held: bool,
    pub recovery_pending: bool,
}

impl Waiting {
    fn dispatch_current(&self, db: &Connection) -> Result<bool> {
        let (generation, held) = dispatch_hold(db, &self.parent.id)?;
        Ok(!held && generation == self.hold_generation && !recovery_pending(db, &self.parent.id)?)
    }
}

pub(crate) fn composition_key(parent: &str, call: &str, item: Option<usize>) -> Result<String> {
    let identity = item.map_or_else(
        || json!([1, parent, call]),
        |index| json!([2, parent, call, index]),
    );
    Ok(format!(
        "{CHILD_PREFIX}{}",
        digest(&identity)?.trim_start_matches("sha256:")
    ))
}

pub(crate) struct Publication {
    pub output: Value,
    pub sources: Vec<crate::job_budget::OutputSource>,
    pub provenance: CallProvenance,
    pub release: Option<String>,
}

fn publication_receipt(
    job: &Job,
    call: &str,
    checkpoint: &mut Value,
    publication: &Publication,
) -> Result<Value> {
    let chain = digest(&json!([
        &job.id,
        &job.attempt_id,
        call,
        &checkpoint["published_output_chain"],
        &publication.sources,
        digest(&publication.output)?
    ]))?;
    checkpoint["published_output_chain"] = json!(chain);
    let mut receipt = json!({"call":call,"parent_attempt_id":job.attempt_id,
        "producers":publication.sources,"published_output_chain":chain});
    if let Some(binding) = &publication.release {
        checkpoint[CALL_PROVENANCE][call] = serde_json::to_value(&publication.provenance)?;
        receipt["output_release_digest"] = json!(binding);
    }
    Ok(receipt)
}

pub(crate) fn publication_conflict() -> Error {
    Error::new(
        "output_conflict",
        "Earlier composition output does not match its retained evidence",
    )
}

pub(crate) struct CompositionRelease {
    pub producer: Value,
    pub binding: Option<String>,
    pub parent_attempt_id: String,
    pub inputs: InputProvenance,
}

impl Store {
    pub fn park_composition(&self, job: &str, body: &Value) -> Result<()> {
        let mut c = self.connection()?;
        let tx = c.transaction()?;
        tx.execute(
            "INSERT INTO composition_jobs VALUES (?,?,0,'{}')",
            params![job, serde_json::to_string(body)?],
        )?;
        event(&tx, job, "composition_waiting", &json!({}))?;
        tx.commit()?;
        Ok(())
    }

    pub fn waiting_compositions(&self) -> Result<Vec<String>> {
        let c = self.connection()?;
        Ok(c.prepare("SELECT j.id FROM composition_jobs p JOIN jobs j ON p.job_id=j.id WHERE j.state='running' ORDER BY j.seq")?
            .query_map([], |row| row.get(0))?.collect::<std::result::Result<_, _>>()?)
    }

    pub fn waiting_composition(&self, id: &str) -> Result<Waiting> {
        let c = self.connection()?;
        let (body, index, aliases): (String, u32, String) = c.query_row(
            "SELECT body,next_call,aliases FROM composition_jobs WHERE job_id=?",
            [id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )?;
        let (hold_generation, held) = dispatch_hold(&c, id)?;
        Ok(Waiting {
            parent: get(&c, id)?,
            body: serde_json::from_str(&body)?,
            index: index as usize,
            hold_generation,
            held,
            recovery_pending: recovery_pending(&c, id)?,
            aliases: serde_json::from_str(&aliases)?,
        })
    }

    pub fn reserve_composition_call(
        &self,
        parent: &str,
        call: &str,
        item: Option<usize>,
    ) -> Result<(String, Option<String>)> {
        let mut c = self.connection()?;
        let tx = c.transaction()?;
        let slot = composition_slot(call, item);
        let key = composition_key(parent, call, item)?;
        tx.execute(
            "INSERT OR IGNORE INTO composition_calls VALUES (?,?,?,NULL)",
            params![parent, slot, key],
        )?;
        let row = tx.query_row(
            "SELECT submission_key,child_id FROM composition_calls WHERE job_id=? AND call_id=?",
            params![parent, slot],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        tx.commit()?;
        Ok(row)
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Keep the existing operation signature explicit"
    )]
    pub fn composition_child(
        &self,
        waiting: &Waiting,
        call: &str,
        item: Option<usize>,
        child: Submission,
        engine: &str,
        policy_decision: Option<&str>,
        budget_request: Option<&Value>,
        release: Option<&CompositionRelease>,
    ) -> Result<bool> {
        let mut c = self.connection()?;
        let tx = c.transaction()?;
        let parent = &waiting.parent.id;
        let job = get(&tx, parent)?;
        if job.state != JobState::Running
            || job.cancel_requested
            || !waiting.dispatch_current(&tx)?
        {
            return Ok(false);
        }
        let slot = composition_slot(call, item);
        let linked: Option<String> = tx.query_row("SELECT child_id FROM composition_calls WHERE job_id=? AND call_id=? AND submission_key=?",
            params![parent, slot, child.key], |row| row.get(0))?;
        let sibling_failed = if item.is_some() {
            let prefix = format!("{call}:");
            tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM composition_calls JOIN jobs j ON child_id=j.id
                 WHERE job_id=?1 AND substr(call_id,1,length(?2))=?2
                 AND j.state IN ('failed','blocked','cancelled','uncertain'))",
                params![parent, prefix],
                |row| row.get::<_, bool>(0),
            )?
        } else {
            false
        };
        let admitted =
            linked.is_none() && !sibling_failed && crate::human::ancestry_active(&tx, parent)?;
        if admitted {
            crate::job_budget::check_workflow_deadline(&tx, parent, "subworkflow admission")?;
            if let Some(release) = release
                && job.attempt_id.as_deref() != Some(&release.parent_attempt_id)
            {
                return Err(Error::new(
                    "conflict",
                    "The composition attempt changed before child admission",
                ));
            }
            let request = child.digest()?;
            let admitted = insert_job(&tx, child, &request, engine)?;
            let registry_checked = crate::definition_registry::registered_composition(&tx, &job)?;
            crate::definition_registry::retain_registered_composition(
                &tx,
                &admitted,
                registry_checked,
            )?;
            if let Some(budget) = budget_request {
                crate::job_budget::attach_child_budget(&tx, &admitted, budget, registry_checked)?;
            }
            if let Some(release) = release
                && !release.inputs.is_empty()
            {
                write_checkpoint(
                    &tx,
                    &admitted.id,
                    &graph::provenance_checkpoint(&release.inputs),
                )?;
            }
            tx.execute(
                "UPDATE composition_calls SET child_id=? WHERE job_id=? AND call_id=?",
                params![admitted.id, parent, slot],
            )?;
            let mut receipt = match item {
                Some(index) => json!({"call":call,"index":index,"job_id":admitted.id}),
                None => json!({"call":call,"job_id":admitted.id}),
            };
            if let Some(decision) = policy_decision {
                receipt["policy_decision_id"] = json!(decision);
            }
            if let Some(release) = release {
                receipt["parent_attempt_id"] = json!(release.parent_attempt_id);
                receipt["producer_output"] = release.producer.clone();
                if let Some(binding) = &release.binding {
                    receipt["output_release_digest"] = json!(binding);
                }
            }
            event(&tx, parent, "subworkflow_admitted", &receipt)?;
        }
        tx.commit()?;
        Ok(admitted)
    }

    pub fn composition_items(
        &self,
        parent: &str,
        call: &str,
    ) -> Result<BTreeMap<usize, (String, JobState)>> {
        let prefix = format!("{call}:");
        let c = self.connection()?;
        let mut statement = c.prepare(
            "SELECT substr(call_id,length(?2)+1), j.id, j.state
             FROM composition_calls JOIN jobs j ON child_id=j.id
             WHERE job_id=?1 AND substr(call_id,1,length(?2))=?2",
        )?;
        let rows = statement.query_map(params![parent, prefix], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get(1)?,
                row.get::<_, String>(2)?,
            ))
        })?;
        let mut items = BTreeMap::new();
        for row in rows {
            let (index, id, state) = row?;
            let index = index
                .parse()
                .map_err(|_| invalid("Invalid stored item index"))?;
            items.insert(index, (id, serde_json::from_value(json!(state))?));
        }
        Ok(items)
    }

    pub fn iteration_fault(&self, job: &str, call: &str) -> Result<Option<(JobState, Error)>> {
        let c = self.connection()?;
        let fault: Option<String> = c
            .query_row(
                "SELECT fault FROM composition_iteration_faults WHERE job_id=? AND call_id=?",
                params![job, call],
                |row| row.get(0),
            )
            .optional()?;
        fault
            .map(|fault| serde_json::from_str(&fault).map_err(Error::from))
            .transpose()
    }

    pub fn record_iteration_fault(
        &self,
        waiting: &Waiting,
        call: &str,
        state: JobState,
        error: &Error,
    ) -> Result<()> {
        let c = self.connection()?;
        if waiting.dispatch_current(&c)? {
            c.execute(
                "INSERT OR IGNORE INTO composition_iteration_faults VALUES (?,?,?)",
                params![
                    waiting.parent.id,
                    call,
                    serde_json::to_string(&(state, error))?
                ],
            )?;
        }
        Ok(())
    }

    pub fn publish_call(
        &self,
        waiting: &Waiting,
        call: &str,
        publication: Publication,
    ) -> Result<()> {
        let mut c = self.connection()?;
        let tx = c.transaction()?;
        let parent = &waiting.parent.id;
        let job = get(&tx, parent)?;
        if job.state == JobState::Running
            && !job.cancel_requested
            && waiting.dispatch_current(&tx)?
        {
            let source: String = tx.query_row(
                "SELECT aliases FROM composition_jobs WHERE job_id=?",
                [parent],
                |row| row.get(0),
            )?;
            let mut aliases: Value = serde_json::from_str(&source)?;
            if aliases.get(call).is_some() {
                return Ok(());
            }
            if job.attempt_id != waiting.parent.attempt_id || job.attempt_id.is_none() {
                return Err(Error::new(
                    "conflict",
                    "The composition attempt changed before publication",
                ));
            }
            for source in &publication.sources {
                source.verify(&get(&tx, &source.job_id)?)?;
            }
            let mut checkpoint = read_checkpoint(&tx, parent)?;
            let receipt = publication_receipt(&job, call, &mut checkpoint, &publication)?;
            aliases[call] = publication.output;
            let encoded = serde_json::to_string(&aliases)?;
            if encoded.len() > crate::model::MAX_RESPONSE_BYTES / 2 {
                return Err(invalid("Composition aliases exceed the result size limit"));
            }
            tx.execute(
                "UPDATE composition_jobs SET aliases=?,next_call=next_call+1 WHERE job_id=?",
                params![encoded, parent],
            )?;
            write_checkpoint(&tx, parent, &checkpoint)?;
            event(&tx, parent, "subworkflow_published", &receipt)?;
        }
        tx.commit()?;
        Ok(())
    }

    // Legacy journals only recorded the call name and optional Suite binding.
    // Append receipts for the entire prefix together, preserving the original events.
    pub(crate) fn recover_publications(
        &self,
        state: &Waiting,
        original: &Value,
        publications: &[(&Call, Publication)],
    ) -> Result<()> {
        let mut connection = self.connection()?;
        let tx = connection.transaction()?;
        let id = &state.parent.id;
        let parent = get(&tx, id)?;
        let mut checkpoint = read_checkpoint(&tx, id)?;
        let (body, index, aliases): (String, u32, String) = tx.query_row(
            "SELECT body,next_call,aliases FROM composition_jobs WHERE job_id=?",
            [id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )?;
        if parent.state != state.parent.state
            || parent.attempt_id.is_none()
            || parent.attempt_id != state.parent.attempt_id
            || parent.cancel_requested
            || parent.result != state.parent.result
            || parent.request_digest != parent.submission.digest()?
            || parent.request_digest != state.parent.request_digest
            || checkpoint != *original
            || checkpoint.get("published_output_chain").is_some()
            || !state.dispatch_current(&tx)?
            || index as usize != publications.len()
            || serde_json::from_str::<Value>(&body)? != state.body
            || serde_json::from_str::<Value>(&aliases)? != state.aliases
        {
            return Err(publication_conflict());
        }
        let events = tx
            .prepare(
                "SELECT data FROM events WHERE job_id=? AND kind IN
             ('subworkflow_published','subworkflow_publication_recovered') ORDER BY seq",
            )?
            .query_map([id], |row| row.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        if events.len() != index as usize {
            return Err(publication_conflict());
        }
        for ((call, publication), record) in publications.iter().zip(events) {
            let mut expected = json!({"call":call.id});
            if let Some(binding) = &publication.release {
                expected["output_release_digest"] = json!(binding);
            }
            let proof = publication
                .release
                .as_ref()
                .map(|_| serde_json::to_value(&publication.provenance))
                .transpose()?;
            if serde_json::from_str::<Value>(&record)? != expected
                || checkpoint[CALL_PROVENANCE].get(&call.id) != proof.as_ref()
                || state.aliases.get(&call.id) != Some(&publication.output)
            {
                return Err(publication_conflict());
            }
            for (number, source) in publication.sources.iter().enumerate() {
                let slot = composition_slot(&call.id, call.iteration.as_ref().map(|_| number));
                let child = get(&tx, &source.job_id)?;
                source.verify(&child)?;
                if child.request_digest != child.submission.digest()? || !tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM composition_calls c JOIN events e ON e.job_id=c.child_id
                     WHERE c.job_id=? AND c.call_id=? AND c.submission_key=? AND c.child_id=?
                     AND e.kind='finished' AND json_extract(e.data,'$.state')='completed'
                     AND json_extract(e.data,'$.attempt_id')=?)",
                    params![id,slot,child.submission.key,source.job_id,source.attempt_id],
                    |row| row.get::<_,bool>(0),
                )? {
                    return Err(publication_conflict());
                }
            }
            let receipt = publication_receipt(&parent, &call.id, &mut checkpoint, publication)?;
            event(&tx, id, "subworkflow_publication_recovered", &receipt)?;
        }
        write_checkpoint(&tx, id, &checkpoint)?;
        tx.commit()?;
        Ok(())
    }

    pub fn stop_composition(&self, parent: &str) -> Result<Vec<String>> {
        let mut c = self.connection()?;
        let tx = c.transaction()?;
        let children = tx
            .prepare(
                "SELECT child_id FROM composition_calls WHERE job_id=? AND child_id IS NOT NULL",
            )?
            .query_map([parent], |row| row.get(0))?
            .collect::<std::result::Result<Vec<String>, _>>()?;
        tx.execute("INSERT OR IGNORE INTO cancelled_submissions SELECT submission_key,? FROM composition_calls WHERE job_id=?",
            params![now(), parent])?;
        tx.commit()?;
        Ok(children)
    }

    pub fn settle_composition(
        &self,
        waiting: &Waiting,
        state: JobState,
        result: Option<Value>,
        error: Option<Value>,
    ) -> Result<()> {
        let mut c = self.connection()?;
        let tx = c.transaction()?;
        let mut parent = get(&tx, &waiting.parent.id)?;
        let can_settle = if parent.cancel_requested {
            waiting.parent.cancel_requested
                && matches!(state, JobState::Cancelled | JobState::Uncertain)
        } else {
            waiting.dispatch_current(&tx)?
        };
        if parent.state != JobState::Running || !can_settle {
            return Ok(());
        }
        settle(&tx, &mut parent, state, result, error)?;
        tx.commit()?;
        Ok(())
    }
}

pub(crate) fn dispatch_hold(db: &Connection, id: &str) -> Result<(i64, bool)> {
    Ok(db
        .query_row(
            "SELECT seq,json_extract(data,'$.held') FROM events
             WHERE job_id=? AND kind='dispatch_held' ORDER BY seq DESC LIMIT 1",
            [id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?
        .unwrap_or_default())
}

pub(crate) fn recovery_pending(db: &Connection, job: &str) -> Result<bool> {
    Ok(db.query_row(
        "WITH RECURSIVE ancestors(id) AS (SELECT ?1 UNION ALL
            SELECT job_id FROM composition_calls JOIN ancestors ON child_id=ancestors.id)
         SELECT EXISTS(SELECT 1 FROM jobs JOIN ancestors USING(id)
            WHERE state='uncertain' AND cancel_requested=0 AND json_extract(payload,'$.error.code')=?2)",
        params![job, crate::job_budget::RECOVERY_AUTHORIZATION_REQUIRED],
        |row| row.get(0),
    )?)
}

fn composition_slot(call: &str, item: Option<usize>) -> String {
    item.map_or_else(|| call.to_owned(), |index| format!("{call}:{index}"))
}

pub(crate) fn parked(c: &rusqlite::Connection, id: &str) -> Result<bool> {
    Ok(
        c.query_row("SELECT 1 FROM composition_jobs WHERE job_id=?", [id], |r| {
            r.get::<_, i64>(0)
        })
        .optional()?
        .is_some(),
    )
}
