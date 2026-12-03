mod app;
mod cli;
mod kafka;
mod output;
mod runtime;
mod transform;

use clap::Parser;

fn main() {
    match cli::RawCli::parse().resolve() {
        Err(error) => {
            eprintln!("jkq: {error}");
            std::process::exit(2);
        }
        Ok(config) => {
            if !config.quiet {
                for predicate in config.transform.metadata_only_payload_predicates() {
                    eprintln!(
                        "jkq: warning: {}: this predicate never sees tombstones; use --meta-if",
                        predicate.origin
                    );
                }
            }
            if config.check {
                if let Err(error) = kafka::validate_config(&config) {
                    eprintln!("jkq: {error}");
                    std::process::exit(2);
                }
                return;
            }
            if let Err(error) = app::run(config) {
                if error.is_broken_pipe() {
                    return;
                }
                eprintln!("jkq: {error}");
                std::process::exit(error.exit_code());
            }
        }
    }
}
