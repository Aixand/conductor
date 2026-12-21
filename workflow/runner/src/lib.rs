//! Durable local jobs around the existing Aixand IR execution engine.
//! Application semantics stay in IR bindings; local IPC has native OS adapters.
pub mod admission;
pub mod client;
mod composition;
mod continuation_resources;
mod definition_registry;
pub mod engine;
pub mod error;
mod failed_effect;
pub mod graph;
pub mod human;
mod job_budget;
pub mod model;
pub mod native;
pub mod permissions;
pub mod plans;
pub mod profiles;
pub mod service;
mod store;
pub mod transport;
mod workflow_control;
mod workflow_read;

pub use error::{Error, Result};
pub use model::{
    Job, JobControl, JobControlAction, JobControlReceipt, JobState, Request, Submission,
};
pub use service::Service;
