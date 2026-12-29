//! The program: its command line, the socket that it is handed, its signals and
//! its log.
//!
//! It is a test binary of its own. For a moment a process that starts has the
//! files that are open in the test, the lock of a cache directory among them,
//! and another forebay could not start on such a directory just then.

use std::{
    fs,
    io::{BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    os::fd::OwnedFd,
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

fn text(bytes: &[u8]) -> &str {
    str::from_utf8(bytes).unwrap()
}

/// A program that runs. It is killed when the test is over.
struct Running {
    child: Child,
    lines: mpsc::Receiver<String>,
}

impl Running {
    fn start(mut program: Command) -> Self {
        let mut child = program.stderr(Stdio::piped()).spawn().unwrap();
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
fn the_check_says_what_a_start_says_and_opens_nothing() {
    let files = TempDir::new().unwrap();
    let path = |name| files.path().join(name);
    let (file, token, missing) = (path("forebay.toml"), path("token"), path("missing"));
    fs::write(&token, "made-up").unwrap();
    let with_token = |path: &Path| format!("purge = {{ token_file = {path:?} }}\n{ROUTE}");
    // Another forebay has the directory, and another program the address.
    let dir = path("cache");
    let other = path("other.toml");
    fs::write(&other, config("127.0.0.1:0".parse().unwrap(), &dir, ROUTE)).unwrap();
    let _running = Running::start(program(&other));
    let taken = TcpListener::bind("127.0.0.1:0").unwrap();
    let listen = taken.local_addr().unwrap();

    let no_token = format!("cannot use the token file {}: ", missing.display());
    let no_route = format!("{}: TOML parse error at line 1, ", file.display());
    let of_probe = "route = [{ upstream = \"192.0.2.10:8080\", probe = \"/health\" }]";
    let no_host = format!("{}: TOML parse error at line 3, ", file.display());
    let metrics = format!("metrics = {{ listen = \"{listen}\" }}\n{ROUTE}");
    let one_address = format!(
        "{}: `listen` of `[metrics]` is {listen}, which is `listen` of the requests too",
        file.display()
    );
    for (config, expected) in [
        (config(listen, &dir, &with_token(&token)), None),
        (config(listen, &path("new"), ROUTE), None),
        (config(listen, &dir, &with_token(&missing)), Some(no_token)),
        (config(listen, &dir, ""), Some(no_route)),
        (config(listen, &dir, of_probe), Some(no_host)),
        (config(listen, &dir, &metrics), Some(one_address)),
    ] {
        fs::write(&file, &config).unwrap();
        let checked = program(&file).arg("--check").output().unwrap();
        let said = (text(&checked.stdout), text(&checked.stderr));
        let Some(expected) = expected else {
            assert_eq!((checked.status.code(), said), (Some(0), ("", "")));
            continue;
        };
        assert_eq!((checked.status.code(), said.0), (Some(1), ""), "{config}");
        let expected = format!("forebay: {expected}");
        assert!(
            said.1.starts_with(&expected),
            "{expected:?} is not in {said:?}"
        );
        let started = program(&file).output().unwrap();
        assert_eq!(started, checked, "a start says the same");
    }
    assert!(!path("new").exists());
}

#[test]
fn the_program_listens_on_the_socket_that_it_is_handed() {
    let files = TempDir::new().unwrap();
    let (file, dir) = (
        files.path().join("forebay.toml"),
        files.path().join("cache"),
    );
    let route = r#"route = [{ path = "/a", upstream = "192.0.2.10:8080" }]"#;
    let config = format!("cache = {{ dir = {dir:?}, size = \"20MB\" }}\n{route}\n");
    fs::write(&file, config).unwrap();
    let socket = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = socket.local_addr().unwrap();
    // The shell becomes the program, so its number is that of the program. The
    // socket is the descriptor 3 then, and only that.
    let mut shell = Command::new("sh");
    shell
        .arg("-c")
        .arg(r#"LISTEN_PID=$$ LISTEN_FDS=1 exec "$0" --config "$1" 3<&0 </dev/null"#)
        .arg(env!("CARGO_BIN_EXE_forebay"))
        .arg(&file)
        .stdin(OwnedFd::from(socket));
    let _forebay = Running::start(shell);

    let mut client = TcpStream::connect(address).expect("the socket is open");
    let limit = Some(Duration::from_secs(10));
    client.set_read_timeout(limit).unwrap();
    let request = b"GET / HTTP/1.1\r\nHost: www.example.com\r\nConnection: close\r\n\r\n";
    client.write_all(request).unwrap();
    let mut response = String::new();
    let read = client.read_to_string(&mut response);
    read.expect("forebay answers on the socket");
    assert!(response.starts_with("HTTP/1.1 404 "), "{response}");
    assert!(
        response.ends_with("no route takes this request\n"),
        "{response}"
    );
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
    let mut forebay = Running::start(program(&file));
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
