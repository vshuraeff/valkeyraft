use std::io::IsTerminal;
use std::path::Path;
use std::time::Duration;

use anyhow::{Context, anyhow};
use clap::Parser;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::filter::Directive;
use valkeyraft_proto::NodeId;
use valkeyraft_server::config::{Cli, Command, Config, LogFormat, Question};
use valkeyraft_server::{Exit, FAILED, OUTCOME, Password, exit, log, shown};

/// a wrong command line or a wrong configuration
const WRONG_CONFIG: u8 = 2;

fn main() -> ! {
    // a panic is an error like another one, also that of a line for a closed pipe
    let code = std::panic::catch_unwind(command).unwrap_or(FAILED);
    OUTCOME.settle(code);
    end(None)
}

fn end(last: Option<String>) -> ! {
    let within = Duration::MAX;
    exit(Exit::Planned { last, within })
}

/// says why the command or the start failed. the exit code comes first, because the line can wait
fn failed(code: u8, error: &anyhow::Error) -> u8 {
    OUTCOME.settle(code);
    eprintln!("Error: {error:?}");
    code
}

/// the exit code of a command that is not the node
#[tokio::main]
async fn command() -> u8 {
    let cli = match Cli::try_parse() {
        Ok(cli) => cli,
        // also the text of --help and of --version
        Err(answer) => {
            let code = if answer.use_stderr() { WRONG_CONFIG } else { 0 };
            OUTCOME.settle(code);
            let _ = answer.print();
            return code;
        }
    };
    let (path, only_check) = match (cli.command, cli.config) {
        (Some(Command::CheckConfig { config }), _) => (config, true),
        (
            Some(Command::Probe {
                question,
                without,
                config,
            }),
            _,
        ) => return probe(question, &without, &config),
        (
            Some(Command::WalInfo {
                wal_dir,
                begin_again,
            }),
            _,
        ) => {
            let (yes, text) = match wal_dir {
                Some(dir) => valkeyraft_server::wal_info(&dir),
                None => valkeyraft_server::begin_again(&begin_again),
            };
            print!("{text}");
            return u8::from(!yes);
        }
        (
            Some(Command::RecoverOne {
                config,
                recovery_id,
                accept_loss,
            }),
            _,
        ) => {
            let config = match Config::load(&config).and_then(Config::of_a_member) {
                Ok(config) => config,
                Err(error) => return failed(WRONG_CONFIG, &error),
            };
            return match valkeyraft_server::recover_one(
                &config,
                &recovery_id,
                accept_loss,
                std::io::stdout().lock(),
            ) {
                Ok(()) => 0,
                Err(error) => failed(FAILED, &anyhow!("{}", shown(format!("{error:#}")))),
            };
        }
        (
            Some(Command::BackupVerify {
                file,
                wal,
                base_dir,
            }),
            _,
        ) => {
            let wal = wal.as_deref().map(|wal| (wal, base_dir.as_deref()));
            let (text, ok) = match file {
                Some(file) => valkeyraft_server::backup_verify(&file, wal),
                None => valkeyraft_server::log_verify(wal.expect("clap demands it")),
            };
            print!("{}", printable(&text));
            return u8::from(!ok);
        }
        (Some(Command::Restore { options }), _) => {
            let config = Config::load(&options.config).and_then(Config::of_a_member);
            let config = match config.and_then(valkeyraft_server::check) {
                Ok(config) => config,
                Err(error) => return failed(WRONG_CONFIG, &error),
            };
            return match valkeyraft_server::restore(config.config(), options).await {
                Ok(text) => {
                    println!("{}", printable(&text));
                    0
                }
                Err(error) => failed(FAILED, &error),
            };
        }
        (
            Some(Command::RecoverAccess {
                config,
                password_file,
                nopass,
            }),
            _,
        ) => return recover_access(&config, password_file.as_deref(), nopass),
        (None, config) => (config.expect("clap demands it"), false),
    };
    // the format of the log is a setting, so an error in the file is plain text
    let checked = Config::load(&path).and_then(valkeyraft_server::check);
    let checked = match checked {
        Ok(checked) => checked,
        Err(error) => return failed(WRONG_CONFIG, &error),
    };
    if only_check {
        for warning in checked.warnings() {
            eprintln!("warning: {warning}");
        }
        println!("{} is valid", path.display());
        return 0;
    }
    let format = checked.config().log_format;
    log_to_stderr(format, log::start());
    let Err(error) = valkeyraft_server::run(checked).await;
    // here, because the end of the runtime can wait for a thread that hangs
    end((format == LogFormat::Text).then(|| format!("Error: {error:?}\n")))
}

/// whoever answers at an address, or wrote a file, does not write to the terminal
fn printable(text: &str) -> String {
    text.replace(|c: char| c.is_control() && c != '\n', "?")
}

/// reads the file and asks. the rest of the checks of a start are for the node
fn probe(question: Question, without: &[NodeId], path: &Path) -> u8 {
    if !without.is_empty() && !matches!(question, Question::Rollout) {
        return failed(WRONG_CONFIG, &anyhow!("--without belongs to rollout"));
    }
    let addr = Config::load(path).and_then(|config| {
        let none = "admin_addr is not set, so the node answers no probe";
        config.admin_addr.context(none)
    });
    let addr = match addr {
        Ok(addr) => addr,
        Err(error) => return failed(WRONG_CONFIG, &error),
    };
    match valkeyraft_server::ask(&addr, question, without) {
        Ok((yes, answer)) => {
            println!("{}", printable(&answer));
            u8::from(!yes)
        }
        Err(error) => failed(FAILED, &error),
    }
}

/// reads the file and the password, and asks the running node
fn recover_access(path: &Path, password_file: Option<&Path>, nopass: bool) -> u8 {
    let wanted = Config::load(path).and_then(Config::of_a_member).and_then(|config| {
        let password = Password::choose(&config, password_file, nopass)?;
        let none = "control_socket is not set, so the node takes no such request: set it in this file and \
                    start this node again";
        Ok((config.control_socket.context(none)?, password))
    });
    let (socket, password) = match wanted {
        Ok(wanted) => wanted,
        Err(error) => return failed(WRONG_CONFIG, &error),
    };
    match valkeyraft_server::recover(&socket, &password) {
        Ok(slot) => {
            println!(
                "the user default has every right again on this node, which has applied the write, slot {slot} \
                 of the log. each other node applies it as it catches up. leave the node files as they are"
            );
            0
        }
        Err(error) => failed(FAILED, &error),
    }
}

fn log_to_stderr(format: LogFormat, output: &'static log::Output) {
    // the lossy parser prints what it refuses, so it gets only what is good
    let directives = std::env::var(EnvFilter::DEFAULT_ENV).unwrap_or_default();
    let (good, bad): (Vec<&str>, Vec<&str>) = directives
        .split(',')
        .filter(|directive| !directive.is_empty())
        .partition(|directive| directive.parse::<Directive>().is_ok());
    let log = tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::builder()
                .with_default_directive(tracing::Level::INFO.into())
                .parse_lossy(good.join(",")),
        )
        .with_writer(output)
        .log_internal_errors(false)
        .with_ansi(std::io::stderr().is_terminal());
    match format {
        LogFormat::Text => log.init(),
        LogFormat::Json => log.json().init(),
    }
    if !bad.is_empty() {
        let ignored = bad.len();
        tracing::warn!(ignored, "RUST_LOG has parts that are not log directives");
    }
}
