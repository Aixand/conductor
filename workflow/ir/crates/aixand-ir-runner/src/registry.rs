use crate::{Failure, Scope};
use aixand_ir::{Named, OperationDefinition, OperationIdentity, Value};
use async_trait::async_trait;
use std::{collections::BTreeMap, sync::Arc};
use tokio_util::sync::CancellationToken;

#[derive(Clone)]
pub struct InvocationContext {
    pub scope: Scope,
    pub cancellation: CancellationToken,
    pub invocation_id: String,
    pub operation: OperationIdentity,
    /// Host-assigned identity for the effect in a standalone journal.
    pub effect_key: Option<String>,
    /// Reviews for verifying individual resources in this published checkpoint.
    pub restore_approvals: Named<String>,
}

#[async_trait]
pub trait Binding: Send + Sync {
    async fn invoke(
        &self,
        context: InvocationContext,
        inputs: Named<Value>,
    ) -> Result<Named<Value>, Failure>;

    async fn invoke_approved(
        &self,
        _context: InvocationContext,
        _inputs: Named<Value>,
        _approval_id: &str,
    ) -> Result<Named<Value>, Failure> {
        Err(Failure::new(
            "approval_resume",
            "The binding cannot redeem an approval",
        ))
    }

    fn interrupted(
        &self,
        _context: &InvocationContext,
        _inputs: &Named<Value>,
    ) -> InterruptedInvocation {
        InterruptedInvocation::Block
    }

    async fn reconcile(
        &self,
        _context: InvocationContext,
        _inputs: Named<Value>,
    ) -> Result<Named<Value>, Failure> {
        Err(Failure::new(
            "effect_uncertain",
            "This binding cannot reconcile interrupted effects",
        ))
    }

    fn checkpoint(
        &self,
        _context: &InvocationContext,
        outputs: &Named<Value>,
    ) -> Option<serde_json::Value> {
        Value::Object(Arc::new(outputs.clone())).to_json().ok()
    }

    async fn restore(
        &self,
        _context: InvocationContext,
        _inputs: Named<Value>,
        checkpoint: serde_json::Value,
    ) -> Result<Named<Value>, Failure> {
        match Value::from_json(&checkpoint)? {
            Value::Object(outputs) => Ok(outputs.as_ref().clone()),
            _ => Err(Failure::new("checkpoint", "Invalid saved binding outputs")),
        }
    }
}

pub enum InvocationResume {
    Invoke { approval_id: Option<String> },
    Reconcile,
    Restore(serde_json::Value),
}

pub enum InterruptedInvocation {
    Block,
    Retry,
    Reconcile,
}

/// A local host durably records the invocation before permitting a new effect.
pub trait InvocationJournal: Send + Sync {
    fn effect_key(&self, id: &str) -> Option<String>;
    /// Older journal formats may have supplied keys to only some bindings.
    fn effect_key_for(&self, id: &str, _operation: &OperationIdentity) -> Option<String> {
        self.effect_key(id)
    }
    fn begin(
        &self,
        id: &str,
        interrupted: InterruptedInvocation,
    ) -> Result<InvocationResume, Failure>;
    fn completed(&self, id: &str, checkpoint: Option<serde_json::Value>) -> Result<(), Failure>;
    fn restore_approvals(&self, _id: &str) -> Result<Named<String>, Failure> {
        Ok(Named::new())
    }
    fn restore_failed(
        &self,
        _id: &str,
        _operation: &OperationIdentity,
        _error: &Failure,
    ) -> Result<(), Failure> {
        Ok(())
    }
    fn failed(
        &self,
        id: &str,
        operation: &OperationIdentity,
        error: &Failure,
    ) -> Result<(), Failure>;
}

/// A host checks the resolved invocation before the binding receives its inputs.
#[async_trait]
pub trait InvocationAdmission: Send + Sync {
    async fn authorize(
        &self,
        context: &InvocationContext,
        inputs: &Named<Value>,
    ) -> Result<(), Failure>;
}

#[derive(Clone)]
pub(crate) struct Entry {
    pub definition: Arc<OperationDefinition>,
    pub binding: Arc<dyn Binding>,
}

#[derive(Clone, Default)]
pub struct BindingRegistry {
    entries: BTreeMap<OperationIdentity, Entry>,
}
impl BindingRegistry {
    pub fn register(
        &mut self,
        definition: Arc<OperationDefinition>,
        binding: Arc<dyn Binding>,
    ) -> Result<(), Failure> {
        let identity = definition.identity();
        if self.entries.contains_key(&identity) {
            return Err(Failure::new(
                "binding_conflict",
                format!(
                    "Binding already registered for {}@{}",
                    identity.id, identity.version
                ),
            ));
        }
        self.entries.insert(
            identity,
            Entry {
                definition,
                binding,
            },
        );
        Ok(())
    }
    pub(crate) fn resolve(&self, definition: &OperationDefinition) -> Result<Entry, Failure> {
        let entry = self.entries.get(&definition.identity()).ok_or_else(|| {
            Failure::new(
                "missing_binding",
                format!("No binding for {}@{}", definition.id, definition.version),
            )
        })?;
        if entry.definition.as_ref() != definition {
            return Err(Failure::new(
                "incompatible_binding",
                format!(
                    "Binding contract differs for {}@{}",
                    definition.id, definition.version
                ),
            ));
        }
        Ok(entry.clone())
    }
}
