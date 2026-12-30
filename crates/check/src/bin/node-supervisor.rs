//! the parent of a node, started by the harness (supervisor.rs)

fn main() -> anyhow::Result<std::process::ExitCode> {
    valkeyraft_check::supervisor::run()
}
