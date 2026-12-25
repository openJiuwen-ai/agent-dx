//! Independent tenant administration console. No Ingress process assembly.
pub mod agent_view;
#[cfg(test)]
mod agent_view_tests;
pub mod audit;
#[cfg(test)]
mod audit_tests;
pub mod authorization;
#[cfg(test)]
mod authorization_tests;
pub mod clients;
pub mod config;
#[cfg(test)]
mod config_tests;
pub mod files;
#[cfg(test)]
mod files_tests;
pub mod routes;
#[cfg(test)]
mod routes_tests;
pub mod session;
#[cfg(test)]
mod session_tests;
pub mod storage_http;
#[cfg(test)]
mod storage_http_tests;
pub mod terminal;
#[cfg(test)]
mod terminal_tests;
#[cfg(test)]
mod test_upstream;
pub mod tls;
#[cfg(test)]
mod tls_tests;

#[cfg(test)]
mod clients_tests;
