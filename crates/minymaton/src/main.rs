//! `minymaton`: the minymaton MCP server, installable as `cargo install
//! minymaton`. It takes the same options as `minymaton-server`.

use std::process::ExitCode;

#[tokio::main]
async fn main() -> ExitCode {
    match minymaton_server::run(std::env::args().skip(1)).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(failure) => {
            eprintln!("minymaton: {}", failure.message);
            ExitCode::from(failure.exit_status)
        }
    }
}
