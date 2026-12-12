//! minymaton-server integration tests: the real server binary, driven over
//! real sockets.

mod access;
mod auth;
mod claims;
mod common;
mod description;
mod discovery;
mod follow;
mod live_arrival;
mod oauth_compatibility;
mod oauth_contract;
mod purge;
mod purge_sqlite;
mod push;
mod request_log;
mod storage;
mod sweep_and_cli;
mod tool_set;
mod waiter;
