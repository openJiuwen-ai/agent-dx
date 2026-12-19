//! ADX node-local egress enforcement module (Egress requirement).
//!
//! Bottom-layer, self-contained data-plane module: adjudication
//! ([`egress_engine`], [`egress_outcome`]), the TLS material of the
//! forward plane ([`egress_tls`]), and monitoring and audit
//! ([`egress_monitor`], [`egress_monitor_chain`], [`egress_monitor_grpc`],
//! [`egress_audit`], [`egress_audit_grpc`]). The module lives in the relay
//! (data-plane gateway) domain and depends only on platform infrastructure
//! (core schema, protocol); it references no code of the process that
//! hosts it.
//!
//! The `egress-monitor-plugin` and `egress-audit-collector` binaries are
//! the deployment-owned reference processes for the two external plugin
//! contracts; the node's production path never depends on them.

pub mod egress_audit;
pub mod egress_audit_grpc;
pub mod egress_engine;
pub mod egress_monitor;
pub mod egress_monitor_chain;
pub mod egress_monitor_grpc;
pub mod egress_outcome;
pub mod egress_tls;
