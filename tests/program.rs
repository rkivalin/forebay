//! The program: its signals and its log.
//!
//! It is a test binary of its own. For a moment a process that starts has the
//! files that are open in the test, the lock of a cache directory among them,
//! and another forebay could not start on such a directory just then.

use std::{
    fs,
    io::{BufRead, BufReader},
    net::SocketAddr,
    path::Path,
    process::{Child, Command, Stdio},
    sync::mpsc,
    thread,
    time::Duration,
};

use tempfile::TempDir;

const ROUTE: &str = r#"route = [{ upstream = "192.0.2.10:8080" }]"#;

fn config(listen: SocketAddr, dir: &Path, rest: &str) -> String {
    format!("listen = \"{listen}\"\ncache = {{ dir = {dir:?}, size = \"20MB\" }}\n{rest}\n")
}

/// The program with this configuration file.
fn program(file: &Path) -> Command {
    let mut program = Command::new(env!("CARGO_BIN_EXE_forebay"));
    program.arg("--config").arg(file);
    program
}

/// A program that runs. It is killed when the test is over.
struct Running {
    child: Child,
    lines: mpsc::Receiver<String>,
}

impl Running {
    fn start(file: &Path) -> Self {
        let mut child = program(file).stderr(Stdio::piped()).spawn().unwrap();
        let stderr = BufReader::new(child.stderr.take().unwrap());
        let (sender, lines) = mpsc::channel();
        thread::spawn(move || {
            for line in stderr.lines() {
                let _ = sender.send(line.unwrap());
            }
        });
        let running = Self { child, lines };
        running.check_line("opened the store objects=0 bytes=0 removed=0");
        running
    }

    /// Checks what the next line of the log ends with.
    fn check_line(&self, expected: &str) {
        let line = self.lines.recv_timeout(Duration::from_secs(10));
        let line = line.expect("the program logs a line");
        assert!(line.ends_with(expected), "{expected:?} is not in {line:?}");
    }

    fn signal(&self, name: &str) {
        let kill = format!("kill -{name} {}", self.child.id());
        let status = Command::new("sh").args(["-c", &kill]).status().unwrap();
        assert!(status.success());
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[test]
fn a_hangup_has_the_file_read_again_and_the_log_says_how_that_went() {
    let files = TempDir::new().unwrap();
    let (file, dir) = (
        files.path().join("forebay.toml"),
        files.path().join("cache"),
    );
    let good = config("127.0.0.1:0".parse().unwrap(), &dir, ROUTE);
    fs::write(&file, &good).unwrap();
    let mut forebay = Running::start(&file);
    let name = file.display();
    let took = format!(" INFO forebay: took over {name}");
    let refused = format!(
        "ERROR forebay: the configuration stays as it was: {name}: `[cache]` is not that \
         of the start, and only a restart changes it"
    );
    for (text, expected) in [
        (&good, &took),
        (&good.replace("20MB", "21MB"), &refused),
        (&good, &took),
    ] {
        fs::write(&file, text).unwrap();
        forebay.signal("HUP");
        forebay.check_line(expected);
    }
    forebay.signal("TERM");
    assert!(forebay.child.wait().unwrap().success());
}
