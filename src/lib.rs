//! Crest — durable inter-agent coordination layer for Superlogical's Rex.

mod agy;
pub mod cli;
mod cli_help;
mod codex;
pub mod daemon;
pub mod domain;
pub mod envelope;
pub mod name;
pub mod paths;
pub mod peer;
pub mod rex;
pub mod rex_exec;
pub mod service;
pub mod store;
pub mod store_peer;
pub mod store_renew;
pub mod store_waiter;
pub mod test_fault;
pub mod time;
pub(crate) mod wakeup;
pub mod workspace_trust;
