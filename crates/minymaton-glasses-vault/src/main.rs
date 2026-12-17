use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;

use minymaton_glasses_vault::{VaultState, router};
use tokio::net::TcpListener;

const USAGE: &str = "usage: minymaton-glasses-vault --listen 127.0.0.1:PORT --state-dir PATH";

#[tokio::main]
async fn main() -> ExitCode {
    if let Err(msg) = run().await {
        eprintln!("minymaton-glasses-vault: {msg}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

async fn run() -> Result<(), String> {
    let mut listen: Option<SocketAddr> = None;
    let mut state_dir: Option<PathBuf> = None;
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--listen" => {
                let raw = args.next().ok_or("--listen requires an address")?;
                listen = Some(raw.parse().map_err(|e| format!("invalid --listen: {e}"))?);
            }
            "--state-dir" => {
                let raw = args.next().ok_or("--state-dir requires a path")?;
                state_dir = Some(PathBuf::from(raw));
            }
            _ => return Err(format!("unknown argument {arg:?}; {USAGE}")),
        }
    }
    let listen = listen.ok_or_else(|| format!("missing --listen; {USAGE}"))?;
    if !listen.ip().is_loopback() {
        return Err("minymaton-glasses-vault must bind to a loopback address".to_owned());
    }
    let state_dir = state_dir.ok_or_else(|| format!("missing --state-dir; {USAGE}"))?;
    let vault = VaultState::open(state_dir).map_err(|e| format!("cannot open state dir: {e}"))?;
    let listener = TcpListener::bind(listen)
        .await
        .map_err(|e| format!("cannot bind {listen}: {e}"))?;
    let bound = listener
        .local_addr()
        .map_err(|e| format!("cannot read bound address: {e}"))?;
    println!("listening on http://{bound}");
    axum::serve(listener, router(vault))
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await
        .map_err(|e| format!("server failed: {e}"))?;
    Ok(())
}
