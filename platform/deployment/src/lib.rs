pub mod artifacts;
pub mod cli;
pub mod config;
pub mod supervisor;
pub use supervisor::{upgrade_adxlet, upgrade_relay};
pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

pub use adx_observability::capture as logging;
