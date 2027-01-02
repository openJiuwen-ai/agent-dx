//! ADX node-local egress enforcement module.
//!
//! sandboxd owns selective delivery;
//! diverted connections are attributed through [`egress_source`],
//! adjudicated against the environment's static HTTP rules
//! ([`egress_engine`], [`egress_manager`]), and forwarded by
//! [`egress_proxy`]. The data plane is assembled by [`egress_service`] and
//! driven by the node control plane over the node-local contract
//! ([`egress_control`]). The module never calls the Coordinator itself.

pub mod egress_control;
pub mod egress_engine;
pub mod egress_manager;
pub mod egress_monitor;
pub mod egress_monitor_chain;
pub mod egress_monitor_grpc;
mod egress_pool;
pub mod egress_proxy;
pub mod egress_service;
pub mod egress_source;
