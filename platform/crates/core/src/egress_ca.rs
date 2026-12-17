//! Sandbox-facing Egress CA contract (Egress requirement, design m11).
//!
//! The Egress data plane publishes the public CA material of its TLS
//! interception plane into a node directory, and every access-managed
//! sandbox start mounts that directory read-only at a fixed path. The two
//! sides run in different processes — the data plane publishes, the node
//! control plane assembles the start — so the mount point and the names of
//! the published files are fixed here, in the schema crate both depend on.

/// Read-only mount point of the CA distribution directory inside a sandbox.
pub const SANDBOX_CA_DIR: &str = "/etc/adx";
/// File name of the Egress CA certificate inside the distribution directory.
pub const CA_CERT_FILE: &str = "egress-ca.crt";
/// File name of the Java trust store inside the distribution directory.
pub const JAVA_TRUSTSTORE_FILE: &str = "egress-truststore.p12";
/// Password of the deployment-generated Java trust store, which holds
/// public certificates only.
pub const JAVA_TRUSTSTORE_PASSWORD: &str = "changeit";
