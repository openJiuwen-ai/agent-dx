use crate::{
    config::{Deployment, ShutdownMode},
    supervisor::{self, Request},
    Result,
};
use clap::{Parser, Subcommand};
use std::{
    fs::{self, OpenOptions},
    io::Write,
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
};

pub const DEFAULT_CONFIG_PATH: &str = "/opt/adx/config/deployment.yaml";
pub use crate::config::Profile as ConfigProfile;

/// Deploy and supervise ADX control-plane and data-plane services.
#[derive(Debug, Parser, PartialEq, Eq)]
#[command(name = "adxctl", version, about)]
pub struct Cli {
    /// Deployment YAML. ADX_DEPLOYMENT_CONFIG provides the same override.
    #[arg(
        short = 'c',
        long,
        global = true,
        env = "ADX_DEPLOYMENT_CONFIG",
        default_value = DEFAULT_CONFIG_PATH,
        value_name = "FILE"
    )]
    pub config: PathBuf,
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Subcommand, PartialEq, Eq)]
pub enum Command {
    /// Validate the deployment YAML without changing the host.
    Validate,
    /// Render per-service configuration into a new directory.
    Render {
        #[arg(long, value_name = "DIRECTORY")]
        output: PathBuf,
    },
    /// Run and supervise the configured services in the foreground.
    #[command(visible_alias = "start")]
    Run,
    /// Query the running deployment supervisor.
    Status,
    /// Collect unreferenced cached executables through the running supervisor.
    Artifacts {
        #[command(subcommand)]
        command: ArtifactsCommand,
    },
    /// Replace the local standalone adxlet through its running supervisor.
    UpgradeAdxlet {
        #[command(subcommand)]
        command: crate::upgrade_adxlet::Command,
    },
    /// Replace the local standalone Relay through its running supervisor.
    UpgradeRelay {
        #[command(subcommand)]
        command: crate::upgrade_relay::Command,
    },
    /// Stop supervised services using the running supervisor's shutdown mode.
    Stop {
        /// Override the shutdown mode for this stop request only.
        #[arg(long, value_enum)]
        mode: Option<ShutdownMode>,
    },
    /// Inspect or initialize deployment configuration.
    Config {
        #[command(subcommand)]
        command: ConfigCommand,
    },
}

#[derive(Debug, Subcommand, PartialEq, Eq)]
pub enum ConfigCommand {
    /// Create the deployment YAML selected by --config.
    Init {
        /// Topology template to create.
        #[arg(long, value_enum, default_value_t = ConfigProfile::Standalone)]
        profile: ConfigProfile,
        /// Replace an existing file.
        #[arg(long)]
        force: bool,
        /// Write a profile reference instead of the expanded template.
        #[arg(long)]
        compact: bool,
    },
    /// Print a topology template to standard output.
    Template {
        #[arg(long, value_enum, default_value_t = ConfigProfile::Standalone)]
        profile: ConfigProfile,
    },
    /// Print the fully resolved deployment configuration.
    Dump,
}

#[derive(Debug, Subcommand, PartialEq, Eq)]
pub enum ArtifactsCommand {
    Gc {
        #[arg(long)]
        dry_run: bool,
    },
}

impl Cli {
    pub async fn execute(self) -> Result<()> {
        let config_path = self.config;
        match self.command {
            Command::Validate => {
                let deployment = load_deployment(&config_path)?;
                deployment.validate_redis_tls_material()?;
                println!("configuration valid: {}", config_path.display());
            }
            Command::Render { output } => {
                let deployment = load_deployment(&config_path)?;
                let processes = deployment.render(&output)?;
                println!("rendered {} services", processes.len());
            }
            Command::Run => {
                supervisor::run(load_deployment(&config_path)?).await?;
            }
            Command::Status => {
                print_supervisor_response(&config_path, Request::Status).await?;
            }
            Command::Artifacts {
                command: ArtifactsCommand::Gc { dry_run },
            } => {
                let deployment = load_deployment(&config_path)?;
                let response = supervisor::request(
                    &deployment.state_dir,
                    Request::ArtifactsGc { dry_run },
                    std::time::Duration::from_secs(120),
                )
                .await?;
                println!("{response}");
            }
            Command::UpgradeAdxlet { command } => {
                let deployment = load_deployment(&config_path)?;
                let response =
                    crate::upgrade_adxlet::request(&deployment.state_dir, command).await?;
                println!("{response}");
            }
            Command::UpgradeRelay { command } => {
                let deployment = load_deployment(&config_path)?;
                let target = match &command {
                    crate::upgrade_relay::Command::Apply(args) => Some((
                        args.task_id.clone(),
                        args.attempt.clone(),
                        relay_apply_budget(args),
                    )),
                    _ => None,
                };
                let response =
                    crate::upgrade_relay::request(&deployment.state_dir, command).await?;
                complete_relay_upgrade(&deployment.state_dir, response, target).await?;
            }
            Command::Stop { mode } => {
                print_supervisor_response(&config_path, Request::Stop { mode }).await?;
            }
            Command::Config {
                command:
                    ConfigCommand::Init {
                        profile,
                        force,
                        compact,
                    },
            } => {
                write_template(&config_path, profile, force, compact)?;
                println!(
                    "created deployment configuration: {}",
                    config_path.display()
                );
            }
            Command::Config {
                command: ConfigCommand::Template { profile },
            } => print!("{}", profile.template()),
            Command::Config {
                command: ConfigCommand::Dump,
            } => print!("{}", load_deployment(&config_path)?.effective_yaml()?),
        }
        Ok(())
    }
}

pub fn write_template(
    path: &Path,
    profile: ConfigProfile,
    force: bool,
    compact: bool,
) -> Result<()> {
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent)?;

    let mut options = OpenOptions::new();
    options.write(true).mode(0o600);
    if force {
        options.create(true).truncate(true);
    } else {
        options.create_new(true);
    }
    let mut file = options.open(path).map_err(|error| {
        if error.kind() == std::io::ErrorKind::AlreadyExists {
            format!(
                "deployment configuration already exists: {}; use --force to replace it",
                path.display()
            )
            .into()
        } else {
            Box::new(error) as Box<dyn std::error::Error + Send + Sync>
        }
    })?;
    if compact {
        file.write_all(profile.compact_template().as_bytes())?;
    } else {
        file.write_all(profile.template().as_bytes())?;
    }
    file.sync_all()?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
    Ok(())
}

async fn print_supervisor_response(config_path: &Path, request: Request) -> Result<()> {
    let deployment = load_deployment(config_path)?;
    let response = supervisor::request(
        &deployment.state_dir,
        request,
        deployment.supervisor_request_timeout(),
    )
    .await?;
    println!("{response}");
    Ok(())
}

fn load_deployment(path: &Path) -> Result<Deployment> {
    if !path.try_exists()? {
        return Err(format!(
            "deployment configuration not found: {}; create it with `adxctl --config {} config init`",
            path.display(),
            path.display()
        )
        .into());
    }
    Deployment::load(path)
}

// Apply follows its supervisor-owned Relay attempt to a terminal result; query is observational.
async fn complete_relay_upgrade(
    root: &Path,
    mut response: serde_json::Value,
    target: Option<(String, String, std::time::Duration)>,
) -> Result<()> {
    if let Some((task_id, attempt, budget)) = &target {
        let deadline = tokio::time::Instant::now() + *budget;
        while response["status"] == "in_progress"
            && response["attempt"].as_str() == Some(attempt.as_str())
        {
            if tokio::time::Instant::now() >= deadline {
                response["status"] = serde_json::json!("unknown");
                response["error"] = serde_json::json!({"code":"DeadlineExceeded", "message":"apply wait budget exhausted; query the same task and attempt"});
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            response = crate::upgrade_relay::request(
                root,
                crate::upgrade_relay::Command::Query {
                    task_id: Some(task_id.clone()),
                },
            )
            .await?;
        }
        println!("{response}");
        if response["attempt"].as_str() != Some(attempt.as_str()) {
            return Err(format!(
                "upgrade attempt {attempt} superseded by {:?}",
                response["attempt"].as_str()
            )
            .into());
        }
        if response["status"] != "succeeded" {
            return Err(format!("upgrade finished with status {}", response["status"]).into());
        }
        return Ok(());
    }
    println!("{response}");
    Ok(())
}

fn relay_apply_budget(args: &crate::upgrade_relay::Apply) -> std::time::Duration {
    let fetch = if args.binary_url.is_some() {
        crate::artifacts::FETCH_BUDGET_SECS
    } else {
        0
    };
    std::time::Duration::from_secs(
        fetch
            .saturating_add(args.drain_timeout_secs)
            .saturating_add(10)
            .saturating_add(args.ready_timeout_secs.saturating_mul(2))
            .saturating_add(60)
            .max(120),
    )
}

#[cfg(test)]
mod artifact_cli_tests {
    use super::*;
    #[test]
    fn sources_are_exclusive_and_relay_wait_includes_http_budget() {
        for component in ["upgrade-adxlet", "upgrade-relay"] {
            let args = [
                "adxctl",
                component,
                "apply",
                "--task-id",
                "task",
                "--attempt",
                "1",
                "--sha256",
                &"AB".repeat(32),
            ];
            assert!(Cli::try_parse_from(args).is_err());
            let mut http = args.to_vec();
            http.extend(["--binary-url", "http://example.test/artifact"]);
            assert!(Cli::try_parse_from(http.clone()).is_ok());
            http.extend(["--binary", "/tmp/binary"]);
            assert!(Cli::try_parse_from(http).is_err());
        }
        let mut args = crate::upgrade_relay::Apply {
            task_id: "task".into(),
            attempt: "1".into(),
            binary: Some("/tmp/relay".into()),
            binary_url: None,
            sha256: "a".repeat(64),
            drain_timeout_secs: 1,
            ready_timeout_secs: 30,
        };
        assert_eq!(relay_apply_budget(&args).as_secs(), 131);
        args.binary = None;
        args.binary_url = Some("https://example.test/artifact".into());
        assert_eq!(relay_apply_budget(&args).as_secs(), 251);
        assert!(Cli::try_parse_from(["adxctl", "artifacts", "gc", "--dry-run"]).is_ok());
    }
}
