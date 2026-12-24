fn main() -> Result<(), Box<dyn std::error::Error>> {
    if std::env::var_os("PROTOC").is_none() {
        std::env::set_var("PROTOC", protoc_bin_vendored::protoc_bin_path()?);
    }
    // Shared target directories may be reused by different Git worktrees.
    // Resolve and track the actual manifest's protocol inputs, not a previous
    // worktree's build-script working directory.
    println!("cargo:rerun-if-env-changed=CARGO_MANIFEST_DIR");
    let manifest = std::path::PathBuf::from(std::env::var("CARGO_MANIFEST_DIR")?);
    let proto = manifest.join("../../api/proto");
    for file in [
        "environment.proto",
        "environment_types.proto",
        "access_control.proto",
        "egress_control.proto",
        "snapshot.proto",
        "snapshot_preparation.proto",
        "volume.proto",
        "credentials.proto",
        "routes.proto",
    ] {
        println!("cargo:rerun-if-changed={}", proto.join(file).display());
    }
    tonic_build::configure()
        .type_attribute(".adx.control.v1.NodeUpgradeControl", "#[derive(serde::Serialize, serde::Deserialize, Eq)]")
        .type_attribute(".adx.control.v1.NodeUpgradeGrant", "#[derive(serde::Serialize, serde::Deserialize, Eq)]")
        // Optional workload metadata must not inflate every nested RPC future.
        .boxed(".adx.control.v1.ExecutionOptions.readiness_probe")
        .boxed(".adx.control.v1.ExecutionOptions.healthcheck_probe")
        .boxed(".adx.control.v1.EnvironmentRecord.failure")
        .boxed(".adx.control.v1.ExecutionObservation.capture")
        .boxed(".adx.control.v1.ClaimEnvironmentResponse.outcome.owned")
        .boxed(".adx.control.v1.ClaimEnvironmentResponse.outcome.existing")
        .skip_debug(".adx.control.v1.EnvironmentCompatibility")
        .skip_debug(".adx.control.v1.EnvdServiceConfig")
        .skip_debug(".adx.control.v1.SandboxRouteCompatibility")
        .skip_debug(".adx.control.v1.EgressRule")
        .compile_protos(
            &[
                proto.join("environment.proto"),
                proto.join("access_control.proto"),
            ],
            std::slice::from_ref(&proto),
        )?;
    // The egress contract imports `adx.control.v1` messages; compile it into
    // a separate directory so the generated control module from the first
    // pass is not overwritten by the import-only generation, then copy only
    // the egress module into OUT_DIR.
    let out_dir = std::path::PathBuf::from(std::env::var("OUT_DIR")?);
    let egress_out = out_dir.join("egress_control");
    std::fs::create_dir_all(&egress_out)?;
    tonic_build::configure()
        .extern_path(".adx.control.v1", "crate::control")
        .out_dir(&egress_out)
        .compile_protos(
            &[proto.join("egress_control.proto")],
            std::slice::from_ref(&proto),
        )?;
    std::fs::copy(
        egress_out.join("adx.egress.control.v1.rs"),
        out_dir.join("adx.egress.control.v1.rs"),
    )?;
    println!(
        "cargo:rerun-if-changed={}",
        proto.join("node.proto").display()
    );
    tonic_build::configure()
        .compile_protos(&[proto.join("node.proto")], std::slice::from_ref(&proto))?;
    println!(
        "cargo:rerun-if-changed={}",
        proto.join("runtime_control.proto").display()
    );
    tonic_build::configure().compile_protos(
        &[proto.join("runtime_control.proto")],
        std::slice::from_ref(&proto),
    )?;
    Ok(())
}
