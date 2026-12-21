//! Compare effective stage selections privately. Only digests and counts cross
//! the policy boundary, including when prompt inputs or MCP options are pinned.
use crate::{
    Error, Result, graph,
    model::digest,
    native::ChatWorkflow,
    profiles::{ResourceCapture, captured_resources},
};
use serde_json::{Value, json};
use std::collections::BTreeMap;

pub(crate) struct Grant {
    pub decision: String,
    pub resources: Value,
    pub attempt: String,
}

#[derive(Default)]
struct Selection {
    route: Value,
    stages: BTreeMap<String, Value>,
}

fn changed() -> Error {
    Error::new(
        "resource_scope",
        "Use a pinned subset of one parent stage in the original project and Chat",
    )
}

fn items<'a>(request: &'a Value, kind: &str) -> &'a [Value] {
    request[kind]["add"].as_array().map_or(&[], Vec::as_slice)
}

impl Selection {
    fn insert(
        &mut self,
        id: &str,
        request: Option<&Value>,
        capture: Option<&ResourceCapture>,
    ) -> Result<()> {
        let Some(request) = request else {
            return Ok(());
        };
        if capture != Some(&ResourceCapture::Workflow) || !captured_resources(request) {
            return Err(changed());
        }
        if request["instructions"]["mode"] != "off"
            || !items(request, "skills").is_empty()
            || !items(request, "mcp").is_empty()
        {
            self.stages.insert(id.to_owned(), request.clone());
        }
        Ok(())
    }

    fn read(workflow: &Value) -> Result<Self> {
        let mut selected = Self::default();
        match workflow["format"].as_str() {
            Some("aixand.chat-workflow") => {
                let plan = ChatWorkflow::parse(workflow)?;
                selected.route = json!([
                    plan.project_id,
                    plan.origin_chat_id,
                    plan.provider,
                    plan.backend
                ]);
                for stage in &plan.steps {
                    selected.insert(
                        &stage.id,
                        stage
                            .profile_requirements
                            .as_ref()
                            .or(plan.profile_requirements.as_ref()),
                        plan.resource_capture.as_ref(),
                    )?;
                }
            }
            Some(graph::FORMAT) => {
                let plan = graph::Graph::parse(workflow)?;
                let ctx = &plan.context;
                selected.route = json!([
                    ctx.project_id,
                    ctx.origin_chat_id,
                    ctx.provider,
                    ctx.backend
                ]);
                for step in plan.workflow.body.operations() {
                    if step
                        .identity()
                        .is_some_and(|op| op.id == "aixand.project.chat")
                    {
                        let request = ctx
                            .chat_policies
                            .get(step.id())
                            .and_then(|policy| policy.profile_requirements.as_ref())
                            .or(ctx.profile_requirements.as_ref());
                        selected.insert(step.id(), request, ctx.resource_capture.as_ref())?;
                    }
                }
            }
            _ => (),
        }
        if !selected.stages.is_empty()
            && (0..2).any(|i| selected.route[i].as_str().is_none_or(str::is_empty))
        {
            return Err(changed());
        }
        Ok(selected)
    }

    fn fingerprint(&self) -> Result<String> {
        digest(&json!([self.route, self.stages]))
    }
}

fn subset(source: &Value, target: &Value) -> bool {
    if source["schema"] != target["schema"] {
        return false;
    }
    // Every selected item (including its options and inputs) stays intact.
    // A child may omit items, but cannot reorder or duplicate them.
    let mut narrowed = source.clone();
    if target["instructions"] == json!({"mode":"off"}) {
        narrowed["instructions"] = target["instructions"].clone();
    }
    for kind in ["skills", "mcp"] {
        let mut available = items(source, kind).iter();
        for requested in items(target, kind) {
            if !available.any(|item| item == requested) {
                return false;
            }
        }
        narrowed[kind]["add"] = target[kind]["add"].clone();
    }
    narrowed == *target
}

pub(crate) fn evidence(parent: &Value, child: &Value) -> Result<Option<Value>> {
    let target = Selection::read(child)?;
    if target.stages.is_empty() {
        return Ok(None);
    }
    let source = Selection::read(parent)?;
    if source.route != target.route
        || target.stages.values().any(|request| {
            !source
                .stages
                .values()
                .any(|candidate| subset(candidate, request))
        })
    {
        return Err(changed());
    }
    let count = |kind| {
        target
            .stages
            .values()
            .map(|stage| items(stage, kind).len())
            .sum::<usize>()
    };
    Ok(Some(json!({
        "parent_plan_digest":digest(parent)?,
        "parent_selection_digest":source.fingerprint()?,
        "selection_digest":target.fingerprint()?,
        "stage_count":target.stages.len(),
        "instruction_count":target.stages.values().filter(|stage| stage["instructions"]["mode"]=="replace").count(),
        "skill_count":count("skills"),
        "mcp_count":count("mcp")
    })))
}

// An amendment can edit ordinary instructions but cannot replace a managed
// selection, move it to another stage or add one after child admission.
pub(crate) fn check_amendment(original: &Value, next: &Value) -> Result<()> {
    if Selection::read(original)?.stages != Selection::read(next)?.stages {
        return Err(changed());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn selection(names: &[&str]) -> Value {
        let store = std::env::temp_dir().join("private-library");
        let skills = names
            .iter()
            .map(|name| {
                json!({"required":true, "target":{
                    "kind":"managed","publisher_id":"example","skill_id":name,"store":store,
                    "revision":format!("sha256:{}", "a".repeat(64))
                }})
            })
            .collect::<Vec<_>>();
        json!({"schema":"agent-manager/resource-request-2","inherit_profile":false,
            "instructions":{"mode":"off"},"skills":{"add":skills},"mcp":{"add":[]}})
    }

    fn graph(names: &[&str]) -> Value {
        json!({"format":"aixand.workflow-graph","version":2,
            "context":{"projectId":"project","originChatId":"origin",
                "resourceCapture":"workflow","profileRequirements":selection(names)},
            "groups":{"work":["review"]},"dependencies":{"review":[]},
            "workflow":{"ir_version":"0.1","name":"Review","inputs":{},
                "body":{"kind":"sequence","steps":[{"kind":"operation","id":"review",
                    "operation":{"id":"aixand.project.chat","version":"1.0.0"},"inputs":{}}]},"outputs":{}}})
    }

    #[test]
    fn checks_the_effective_graph_policy_and_keeps_store_paths_private() {
        let source = graph(&["first", "second", "last"]);
        let mut target = graph(&["unselected"]);
        target["context"]["chatPolicies"] = json!({"review":{"permissionMode":"read-only","profileRequirements":selection(&["first","last"])}});
        let facts = evidence(&source, &target).unwrap().unwrap();
        assert_eq!(facts["skill_count"], 2);
        assert!(!facts.to_string().contains("private-library"));
        for names in [&["last", "first"], &["first", "first"], &["first", "other"]] {
            assert_eq!(
                evidence(&source, &graph(names)).unwrap_err().code,
                "resource_scope"
            );
        }
        for (key, value) in [
            ("projectId", json!("other")),
            ("originChatId", json!("other")),
            ("resourceCapture", json!("stage")),
        ] {
            let mut changed = target.clone();
            changed["context"][key] = value;
            assert!(evidence(&source, &changed).is_err());
        }
    }

    #[test]
    fn empty_additions_cannot_hide_profile_bindings() {
        for kind in ["skills", "mcp"] {
            let mut target = graph(&[]);
            let policy = &mut target["context"]["profileRequirements"][kind];
            policy["inherit"] = json!(false);
            policy["exclude"] = json!([]);
            assert!(evidence(&graph(&[]), &target).unwrap().is_none());
            for (field, value) in [
                ("inherit", json!(true)),
                ("inherit", json!("false")),
                ("exclude", json!(["unselected"])),
                ("exclude", json!(null)),
            ] {
                let mut changed = target.clone();
                changed["context"]["profileRequirements"][kind][field] = value;
                assert!(evidence(&graph(&[]), &changed).is_err());
            }
        }
    }

    #[test]
    fn cannot_union_two_parent_stages_or_expand_an_admitted_selection_by_editing_it() {
        let mut source = graph(&["first"]);
        let mut other = source["workflow"]["body"]["steps"][0].clone();
        other["id"] = json!("second");
        source["workflow"]["body"]["steps"]
            .as_array_mut()
            .unwrap()
            .push(other);
        source["dependencies"]["second"] = json!([]);
        source["groups"]["second"] = json!(["second"]);
        source["context"]["chatPolicies"] = json!({"second":{"permissionMode":"read-only","profileRequirements":selection(&["second"])}});
        assert!(evidence(&source, &graph(&["second"])).unwrap().is_some());
        assert!(evidence(&source, &graph(&["first", "second"])).is_err());
        assert!(evidence(&source, &graph(&[])).unwrap().is_none());
        let mut candidate = graph(&["first"]);
        let original = candidate.clone();
        candidate["workflow"]["body"]["steps"][0]["inputs"]["title"] =
            json!({"kind":"literal","value":"changed"});
        check_amendment(&original, &candidate).unwrap();
        candidate["context"]["chatPolicies"] = json!({"review":{"permissionMode":"read-only","profileRequirements":selection(&["second"])}});
        assert!(check_amendment(&original, &candidate).is_err());
        assert!(check_amendment(&graph(&[]), &candidate).is_err());
    }
}
