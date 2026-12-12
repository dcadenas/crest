//! `crest` — CLI client for Crest inter-agent coordination over Rex.

use std::env;
use std::io::{self, Write};
use std::process::ExitCode;

use crest::cli::{self, CliError};

fn main() -> ExitCode {
    let action = match cli::parse_args(env::args()) {
        Ok(a) => a,
        Err(err) => {
            eprintln!("crest error: {err}");
            return ExitCode::from(2);
        }
    };

    match cli::execute(action) {
        Ok(out) => {
            let _ = io::stdout().write_all(out.as_bytes());
            ExitCode::SUCCESS
        }
        Err(CliError::RpcResponse(line)) => {
            println!("{line}");
            ExitCode::FAILURE
        }
        Err(err @ CliError::Usage(_)) => {
            eprintln!("crest error: {err}");
            ExitCode::from(2)
        }
        Err(err) => {
            eprintln!("crest error: {err}");
            ExitCode::FAILURE
        }
    }
}
