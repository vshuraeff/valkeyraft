//! for tests only: valkey backends in containers that stay on the host, and the cleanup after a test
//! process that is killed, and free ports. docker creates, starts and removes containers for one after the other, which
//! costs a test seconds. a kept container runs valkey-server in a loop instead: the end of the
//! process is a new, empty one some milliseconds later.

mod kept;
mod ports;
mod suite;
mod will;

use anyhow::{Context, ensure};

pub use kept::{IDENTITY, Kept, LABEL, Profile};
pub use ports::{free_addr, free_port};
pub use suite::{ALONE_LOCK, ENV_FILE, HOST_LOCK, LOCK_DIR, Private, lease, profile, valkey_flags};
pub use will::LastWill;

/// a blocking stderr that cannot take even one byte until the test reads
pub fn full_pipe() -> std::io::Result<(std::io::PipeReader, std::io::PipeWriter)> {
    use rustix::fs::{OFlags, fcntl_getfl, fcntl_setfl};
    use std::io::{ErrorKind, Write};

    let (reader, mut writer) = std::io::pipe()?;
    let flags = fcntl_getfl(&writer)?;
    fcntl_setfl(&writer, flags | OFlags::NONBLOCK)?;
    for size in [4096, 1] {
        loop {
            match writer.write(&[0; 4096][..size]) {
                Err(error) if error.kind() == ErrorKind::WouldBlock => break,
                Err(error) if error.kind() == ErrorKind::Interrupted => continue,
                result => assert!(result? > 0),
            }
        }
    }
    fcntl_setfl(&writer, flags)?;
    Ok((reader, writer))
}

/// what a command that succeeds has printed
fn output(command: &mut std::process::Command) -> anyhow::Result<String> {
    let out = command
        .output()
        .with_context(|| format!("run {command:?}"))?;
    ensure!(
        out.status.success(),
        "{} {}: {}",
        command.get_program().display(),
        command.get_args().next().unwrap_or_default().display(),
        String::from_utf8_lossy(&out.stderr).trim()
    );
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}
