//! E2B management API boundary types and adapters.

mod browser;
mod computer;
mod config;
mod dto;
pub mod http;
pub(crate) mod keys;
mod network;
mod template_api;
mod templates;

pub use config::Config;
pub use dto::{
    ConnectRequest, CreateRequest, ErrorBody, PauseRequest, SnapshotRequest, TimeoutRequest,
    ValidationError,
};
