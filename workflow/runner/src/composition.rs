//! Prepared subworkflow snapshots and durable child admission.
use crate::{
    Error, Job, JobState, Result, Submission,
    human::WaitRequest,
    model::{digest, now},
    store::{Store, event, get, insert_job, settle},
};
use aixand_ir::{PathSegment, Type, Workflow};
use rusqlite::{OptionalExtension, params};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet},
};

const MAX_ITERATION_ITEMS: usize = 100;
const MAX_ITERATION_PARALLELISM: usize = 8;

#[derive(Clone, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Reference {
    schema: String,
    scope: String,
    definition_id: String,
    digest: String,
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

pub(crate) struct Composition {
    version: u8,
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
        let plan = Self {
            version,
            root: snapshot.root,
            nodes,
        };
        let mut depths = BTreeMap::new();
        for reference in plan.nodes.keys() {
            plan.depth(reference, &mut BTreeSet::new(), &mut depths)?;
            plan.validate_calls(reference)?;
        }
        plan.node(&plan.root)?;
        Ok(plan)
    }

    fn node(&self, reference: &Reference) -> Result<&(Definition, Value, Workflow)> {
        self.nodes
            .get(reference)
            .ok_or_else(|| invalid("Composition definition is missing from the snapshot"))
    }

    fn depth<'a>(
        &'a self,
        reference: &'a Reference,
        stack: &mut BTreeSet<&'a Reference>,
        depths: &mut BTreeMap<&'a Reference, usize>,
    ) -> Result<usize> {
        if let Some(depth) = depths.get(reference) {
            return Ok(*depth);
        }
        if stack.len() >= 8 || !stack.insert(reference) {
            return Err(invalid(
                "Composition calls must be acyclic and at most eight definitions deep",
            ));
        }
        let mut depth = 1;
        for call in &self.node(reference)?.0.calls {
            depth = depth.max(1 + self.depth(&call.child, stack, depths)?);
        }
        stack.remove(reference);
        if depth > 8 {
            return Err(invalid("Composition calls exceed eight definitions"));
        }
        depths.insert(reference, depth);
        Ok(depth)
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
        Ok(Waiting {
            parent: get(&c, id)?,
            body: serde_json::from_str(&body)?,
            index: index as usize,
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
        let identity = item.map_or_else(
            || json!([1, parent, call]),
            |index| json!([2, parent, call, index]),
        );
        let slot = composition_slot(call, item);
        let key = format!(
            "{CHILD_PREFIX}{}",
            digest(&identity)?.trim_start_matches("sha256:")
        );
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

    pub fn composition_child(
        &self,
        parent: &str,
        call: &str,
        item: Option<usize>,
        child: Submission,
        engine: &str,
    ) -> Result<()> {
        let mut c = self.connection()?;
        let tx = c.transaction()?;
        let job = get(&tx, parent)?;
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
        if job.state == JobState::Running
            && !job.cancel_requested
            && linked.is_none()
            && !sibling_failed
            && crate::human::ancestry_active(&tx, parent)?
        {
            let request = child.digest()?;
            let admitted = insert_job(&tx, child, &request, engine)?;
            tx.execute(
                "UPDATE composition_calls SET child_id=? WHERE job_id=? AND call_id=?",
                params![admitted.id, parent, slot],
            )?;
            event(
                &tx,
                parent,
                "subworkflow_admitted",
                &match item {
                    Some(index) => json!({"call":call,"index":index,"job_id":admitted.id}),
                    None => json!({"call":call,"job_id":admitted.id}),
                },
            )?;
        }
        tx.commit()?;
        Ok(())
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
        job: &str,
        call: &str,
        state: JobState,
        error: &Error,
    ) -> Result<()> {
        let c = self.connection()?;
        c.execute(
            "INSERT OR IGNORE INTO composition_iteration_faults VALUES (?,?,?)",
            params![job, call, serde_json::to_string(&(state, error))?],
        )?;
        Ok(())
    }

    pub fn publish_call(&self, parent: &str, call: &str, output: Value) -> Result<()> {
        let mut c = self.connection()?;
        let tx = c.transaction()?;
        let job = get(&tx, parent)?;
        if job.state == JobState::Running && !job.cancel_requested {
            let source: String = tx.query_row(
                "SELECT aliases FROM composition_jobs WHERE job_id=?",
                [parent],
                |row| row.get(0),
            )?;
            let mut aliases: Value = serde_json::from_str(&source)?;
            aliases[call] = output;
            let encoded = serde_json::to_string(&aliases)?;
            if encoded.len() > crate::model::MAX_RESPONSE_BYTES / 2 {
                return Err(invalid("Composition aliases exceed the result size limit"));
            }
            tx.execute(
                "UPDATE composition_jobs SET aliases=?,next_call=next_call+1 WHERE job_id=?",
                params![encoded, parent],
            )?;
            event(&tx, parent, "subworkflow_published", &json!({"call":call}))?;
        }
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
        id: &str,
        state: JobState,
        result: Option<Value>,
        error: Option<Value>,
    ) -> Result<()> {
        let mut c = self.connection()?;
        let tx = c.transaction()?;
        let mut parent = get(&tx, id)?;
        if parent.state != JobState::Running
            || parent.cancel_requested
                && !matches!(state, JobState::Cancelled | JobState::Uncertain)
        {
            return Ok(());
        }
        settle(&tx, &mut parent, state, result, error)?;
        tx.commit()?;
        Ok(())
    }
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
