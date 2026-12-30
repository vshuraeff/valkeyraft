use std::{
    fs::File,
    io::Write,
    os::{fd::AsFd, unix::process::CommandExt},
    process::{Child, Command, Stdio},
    sync::atomic::{AtomicUsize, Ordering},
    time::SystemTime,
};

use anyhow::{Context, Result, ensure};

use crate::output;

/// keeps the last line it reads, and runs it when nobody can write any more and nobody has said `done`
const SCRIPT: &str = r#"while read -r line; do
    [ "$line" = done ] && exit
    will=$line
done
eval "$will" >/dev/null 2>&1"#;

/// on every container that a will creates, with a value that no other will has
const LABEL: &str = "valkeyraft.last-will";

/// a shell that removes the containers it stands for when this process dies before it has done so, by
/// SIGKILL for example. the shell keeps the locks it is given until it is through, so nobody meets
/// what is left meanwhile
pub struct LastWill {
    shell: Child,
    label: String,
}

impl LastWill {
    pub fn new(locks: [File; 2]) -> Result<LastWill> {
        static SEQ: AtomicUsize = AtomicUsize::new(0);
        let [stdout, stderr] = locks;
        let shell = Command::new("sh")
            .args(["-c", SCRIPT])
            .stdin(Stdio::piped())
            // it writes nothing: these are the two places for a descriptor that a child inherits
            .stdout(stdout)
            .stderr(stderr)
            // Ctrl-C and timeout(1) signal the whole group of the test
            .process_group(0)
            .spawn()
            .context("start the shell of a last will")?;
        let since = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH)?;
        let (pid, n) = (std::process::id(), SEQ.fetch_add(1, Ordering::Relaxed));
        let label = format!("{LABEL}={pid}-{}-{n}", since.as_nanos());
        Ok(LastWill { shell, label })
    }

    /// `docker create` with these arguments: the id of the container, which the shell removes too
    pub fn create(&mut self, args: &[&str]) -> Result<String> {
        // the ids are read by the label, in one call, and not told by this process: that can be gone
        // before docker has answered
        let ids = format!("docker ps -aq --no-trunc --filter label={}", self.label);
        self.write(&format!("docker rm -f -v $({ids})"))?;
        let mut create = Command::new("docker");
        create.args(["create", "--label", &self.label]).args(args);
        let id = output(self.awaited(&mut create)?)?;
        ensure!(!id.trim().is_empty(), "docker create printed no id");
        Ok(id.trim().into())
    }

    /// the command holds the pipe to the shell as its stdin, so the shell reads the end only when the
    /// command has ended too
    fn awaited<'a>(&self, command: &'a mut Command) -> Result<&'a mut Command> {
        let stdin = self.shell.stdin.as_ref();
        let pipe = stdin.context("the shell has no stdin")?.as_fd();
        Ok(command.stdin(pipe.try_clone_to_owned()?))
    }

    /// one line of shell commands, in place of those before
    fn write(&mut self, commands: &str) -> Result<()> {
        ensure!(!commands.contains('\n'), "more than a line: {commands:?}");
        let stdin = self.shell.stdin.as_mut();
        writeln!(stdin.context("the shell has no stdin")?, "{commands}")
            .context("write a last will")
    }
}

impl Drop for LastWill {
    /// this process lives, so it has cleaned up itself. the locks are free afterwards
    fn drop(&mut self) {
        // said and not left to the end of the pipe, which a process that is being spawned can hold
        let _ = self.write("done");
        let _ = self.shell.wait();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn null() -> [File; 2] {
        [(); 2].map(|()| File::options().write(true).open("/dev/null").unwrap())
    }

    #[test]
    fn the_last_line_runs_only_when_the_writer_and_its_commands_are_gone() {
        let dir = std::env::temp_dir().join(format!("vr-testbed-will-{}", std::process::id()));
        std::fs::create_dir(&dir).unwrap();
        let touch = |name: &str| format!("touch '{}'", dir.join(name).display());

        let mut alive = LastWill::new(null()).unwrap();
        alive.write(&touch("alive")).unwrap();
        drop(alive);

        let mut killed = LastWill::new(null()).unwrap();
        killed.write(&touch("first")).unwrap();
        let created = dir.join("created");
        let last = format!("[ -e '{}' ] && {}", created.display(), touch("last"));
        killed.write(&last).unwrap();
        // docker, which goes on when the process that has started it is killed
        let mut create = {
            let mut create = Command::new("sh");
            create.args(["-c", &format!("sleep 0.3; {}", touch("created"))]);
            killed.awaited(&mut create).unwrap().spawn().unwrap()
        };
        // as the end of the process closes it
        drop(killed.shell.stdin.take());
        killed.shell.wait().unwrap();
        create.wait().unwrap();

        let done = std::fs::read_dir(&dir).unwrap();
        let mut done: Vec<_> = done.map(|f| f.unwrap().file_name()).collect();
        done.sort();
        assert_eq!(done, ["created", "last"]);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
