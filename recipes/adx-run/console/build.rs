//! Let Make reuse prepared assets, including for direct Cargo builds.
use std::{io, process::Command};

fn main() -> io::Result<()> {
    for input in [
        "frontend/index.html",
        "frontend/package.json",
        "frontend/package-lock.json",
        "frontend/dist",
    ] {
        println!("cargo:rerun-if-changed={input}");
    }
    for entry in std::fs::read_dir("frontend")? {
        let path = entry?.path();
        if matches!(
            path.extension().and_then(|ext| ext.to_str()),
            Some("js" | "css")
        ) {
            println!("cargo:rerun-if-changed={}", path.display());
        }
    }
    // Make owns dependency tracking. Never download packages implicitly from Cargo.
    let status = Command::new("make")
        .args(["-C", "..", "console-frontend"])
        .env("npm_config_offline", "true")
        .status();
    if !status.is_ok_and(|s| s.success()) {
        return Err(io::Error::other("Missing Console assets. Install Node.js 22, npm and Make, then run make -C recipes/adx-run console-frontend to prepare the npm cache and embedded files."));
    }
    Ok(())
}
