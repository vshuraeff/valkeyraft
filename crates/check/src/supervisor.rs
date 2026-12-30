//! a node has a small process as its parent, the binary node-supervisor. it alone signals the node and
//! waits for it: a child keeps its number until its parent has waited for it, so the signal can not
//! reach a process that got the number later. (a shell can not do this: it waits for a child as soon
//! as that ends.) when the harness is gone, killed for example, the supervisor kills the node.
//!
//! supervisor and node hold the locks that the harness gives them, so what these protect is free only
//! when the node is gone, whoever was killed and whenever.

use std::{
    fs::File,
    io::{self, ErrorKind, IoSlice, IoSliceMut, Read, Write},
    mem::MaybeUninit,
    os::{
        fd::{AsFd, BorrowedFd, OwnedFd},
        unix::{
            net::UnixStream,
            process::{CommandExt, ExitStatusExt},
        },
    },
    path::Path,
    process::{Child, Command, ExitCode, ExitStatus, Stdio},
    time::Duration,
};

use anyhow::{Context, Result, ensure};
pub use rustix::process::Signal;
use rustix::{
    io::Errno,
    net::{
        RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags, SendAncillaryBuffer,
        SendAncillaryMessage, SendFlags, recvmsg, sendmsg,
    },
    process::{Pid, kill_process},
};

/// built with the tests of this crate
const BINARY: &str = "node-supervisor";
const MAX_LOCKS: usize = 4;
/// how late a supervisor sees the end of its process
const POLL: Duration = Duration::from_millis(3);

/// a process under a supervisor. ends with this value
pub struct Supervised {
    supervisor: Child,
    /// each byte is a signal for the process, answered by the same byte. its end is SIGKILL
    control: UnixStream,
}

impl Supervised {
    /// for `start`: the caller adds arguments, environment, stdout and stderr of the program
    pub fn command(program: &Path) -> Result<Command> {
        let own = std::env::current_exe().context("the path of this process")?;
        let supervisor = own.ancestors().map(|dir| dir.join(BINARY));
        let supervisor = supervisor
            .into_iter()
            .find(|path| path.is_file())
            .with_context(|| format!("no {BINARY} above {}: cargo builds it", own.display()))?;
        let mut command = Command::new(supervisor);
        command.arg(program);
        Ok(command)
    }

    /// `locks` stay locked until the process and its supervisor are gone
    pub fn start(mut command: Command, locks: &[&File]) -> Result<Supervised> {
        ensure!(locks.len() <= MAX_LOCKS, "{} locks", locks.len());
        let (control, theirs) = UnixStream::pair().context("a socket for a supervisor")?;
        // before the supervisor starts: it needs nothing more of this process, which can be killed at
        // any time. this way and not by inheritance, else what is started meanwhile inherits them too
        let locks: Vec<BorrowedFd> = locks.iter().map(|lock| lock.as_fd()).collect();
        let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(MAX_LOCKS))];
        let mut rights = SendAncillaryBuffer::new(&mut space);
        ensure!(rights.push(SendAncillaryMessage::ScmRights(&locks)));
        let byte = [IoSlice::new(&[0])];
        sendmsg(&control, &byte, &mut rights, SendFlags::empty()).context("send the locks")?;
        let supervisor = command
            .stdin(Stdio::from(OwnedFd::from(theirs)))
            // Ctrl-C and timeout(1) signal the whole group of the test
            .process_group(0)
            .spawn()
            .with_context(|| format!("start {command:?}"))?;
        Ok(Supervised {
            supervisor,
            control,
        })
    }

    /// returns when the signal is sent. fails when the process has ended
    pub fn signal(&self, signal: Signal) -> Result<()> {
        let mut control = &self.control;
        let byte = u8::try_from(signal.as_raw())?;
        control
            .write_all(&[byte])
            .context("the process has ended")?;
        let mut answer = [0];
        control
            .read_exact(&mut answer)
            .context("the process has ended")
    }

    /// what the process holds of the memory of the host, in bytes
    pub fn memory(&self) -> Result<u64> {
        let list = Command::new("ps")
            .args(["-A", "-o", "ppid=,rss="])
            .output()?;
        let list = String::from_utf8(list.stdout)?;
        let children = list.lines().filter_map(|line| {
            let (parent, kib) = line.trim().split_once(' ')?;
            let parent: u32 = parent.parse().ok()?;
            (parent == self.supervisor.id()).then(|| kib.trim().parse::<u64>().ok())?
        });
        let kib = children.max().context("the process has ended")?;
        Ok(kib * 1024)
    }

    /// how the process ended, none while it runs. a signal `n` is the code 128 + n
    pub fn try_wait(&mut self) -> Result<Option<ExitStatus>> {
        self.supervisor.try_wait().context("wait for a supervisor")
    }

    pub fn wait(&mut self) -> Result<ExitStatus> {
        self.supervisor.wait().context("wait for a supervisor")
    }
}

impl Drop for Supervised {
    /// SIGKILL, and returns when the process is gone
    fn drop(&mut self) {
        // best effort: it can have ended. said and not left to the end of the socket, which a process
        // that is being spawned can hold
        let _ = self.signal(Signal::KILL);
        let _ = self.supervisor.wait();
    }
}

/// the supervisor: `node-supervisor <program> [arguments]`, its stdin is the socket
pub fn run() -> Result<ExitCode> {
    let control = UnixStream::from(std::io::stdin().as_fd().try_clone_to_owned()?);
    // the child inherits them: they come without close-on-exec, and nothing else is started here
    let locks = receive_locks(&control)?;
    let mut args = std::env::args_os().skip(1);
    let program = args.next().context("no program")?;
    control.set_read_timeout(Some(POLL))?;
    control.set_write_timeout(Some(POLL))?;
    let child = Command::new(&program)
        .args(args)
        .stdin(Stdio::null())
        .spawn()
        .with_context(|| format!("start {}", program.display()))?;
    let status = Node(child).supervise(control)?;
    drop(locks);
    let code = status.code().or(status.signal().map(|n| 128 + n));
    std::process::exit(code.unwrap_or(1));
}

struct Node(Child);

impl Node {
    fn supervise(mut self, mut control: UnixStream) -> io::Result<ExitStatus> {
        let mut byte = [0];
        loop {
            match self.0.try_wait() {
                Ok(Some(status)) => return Ok(status),
                Ok(None) => {}
                Err(error) if error.kind() == ErrorKind::Interrupted => continue,
                Err(error) => return Err(error),
            }
            match control.read(&mut byte) {
                Ok(1) => {}
                Err(error)
                    if matches!(
                        error.kind(),
                        ErrorKind::Interrupted | ErrorKind::TimedOut | ErrorKind::WouldBlock
                    ) =>
                {
                    continue;
                }
                _ => break,
            }

            // only this loop can reap the child, and its number is still reserved
            let signal = Signal::from_named_raw(byte[0].into()).unwrap_or(Signal::KILL);
            match kill_process(Pid::from_child(&self.0), signal) {
                Ok(()) => {}
                Err(Errno::SRCH) => return self.0.wait(),
                Err(error) => return Err(error.into()),
            }
            if control.write_all(&byte).is_err() {
                break;
            }
        }
        self.kill_and_wait()
    }

    fn kill_and_wait(&mut self) -> io::Result<ExitStatus> {
        match self.0.try_wait() {
            Ok(Some(status)) => return Ok(status),
            // the kernel no longer knows this child, so its number can be in use again
            Err(error) if error.raw_os_error() == Some(Errno::CHILD.raw_os_error()) => {
                return Err(error);
            }
            _ => {}
        }
        // the child may have just exited. wait even if the signal could not be sent
        let _ = self.0.kill();
        self.0.wait()
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        // preserve the original error or panic after trying to reap the child
        let _ = self.kill_and_wait();
    }
}

fn receive_locks(control: &UnixStream) -> Result<Vec<OwnedFd>> {
    let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(MAX_LOCKS))];
    let mut rights = RecvAncillaryBuffer::new(&mut space);
    let mut byte = [0];
    let mut into = [IoSliceMut::new(&mut byte)];
    let got = recvmsg(control, &mut into, &mut rights, RecvFlags::empty())?;
    ensure!(got.bytes == 1, "no locks from the harness");
    let mut locks = Vec::new();
    for message in rights.drain() {
        if let RecvAncillaryMessage::ScmRights(files) = message {
            locks.extend(files);
        }
    }
    Ok(locks)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_lost_stop_reply_kills_and_reaps_the_child() {
        let (mut harness, control) = UnixStream::pair().unwrap();
        harness.write_all(&[Signal::STOP.as_raw() as u8]).unwrap();
        drop(harness);

        let child = Command::new("/bin/sleep").arg("60").spawn().unwrap();
        let status = Node(child).supervise(control).unwrap();
        assert_eq!(status.signal(), Some(Signal::KILL.as_raw()));
    }
}
