//! Official Agent gateway recipe composing `data-plane-gateway` with Agent v2 routes and SSH.

mod agent_access;
pub mod agent_api;
mod agent_response;
pub mod agent_service;
pub mod extension;
pub mod ssh;

pub use extension::AgentExtension;

#[cfg(test)]
mod agent_api_tests;

mod affinity_access;
mod service_admin;
