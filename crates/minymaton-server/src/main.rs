use std::process::ExitCode;

#[tokio::main]
async fn main() -> ExitCode {
    match minymaton_server::run(std::env::args().skip(1)).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(failure) => {
            eprintln!("minymaton-server: {}", failure.message);
            ExitCode::from(failure.exit_status)
        }
    }
}
