mod artifact_boot;
pub mod artifacts;
pub mod cli;
pub mod config;
mod config_cleanup;
pub mod supervisor;
pub use supervisor::upgrade_adxlet;
pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

pub use adx_observability::capture as logging;
