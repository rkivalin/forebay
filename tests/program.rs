//! The program: its command line, the socket that it is handed, its signals, its
//! log and the process that compresses for it.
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
    time::{Duration, Instant},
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
        kill(name, self.child.id());
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Starts the program with this configuration file on a socket that it is handed,
/// and gives the address of that.
fn start_on_socket(file: &Path) -> (Running, SocketAddr) {
    let socket = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = socket.local_addr().unwrap();
    // The shell becomes the program, so its number is that of the program. The
    // socket is the descriptor 3 then, and only that.
    let mut shell = Command::new("sh");
    shell
        .arg("-c")
        .arg(r#"LISTEN_PID=$$ LISTEN_FDS=1 exec "$0" --config "$1" 3<&0 </dev/null"#)
        .arg(env!("CARGO_BIN_EXE_forebay"))
        .arg(file)
        .stdin(OwnedFd::from(socket));
    (Running::start(shell), address)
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
    let of_probe =
        format!("upstream.www = {{ address = \"192.0.2.10:8080\", probe = \"/health\" }}\n{ROUTE}");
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
        (config(listen, &dir, &of_probe), Some(no_host)),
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
    let (_forebay, address) = start_on_socket(&file);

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

/// The length of `/large`. It is compressed for much longer than a test takes.
const LARGE: usize = 1_900_000;

/// The end of the head of a request.
const HEAD_END: &[u8] = b"\r\n\r\n";

/// An origin that answers every request with a text that forebay compresses,
/// which is long for `/large`. It says when it has a request for `/held`, and
/// answers that when the sender is used.
fn origin() -> (SocketAddr, mpsc::Receiver<()>, mpsc::Sender<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let (hold, is_held) = mpsc::channel();
    let (release, released) = mpsc::channel::<()>();
    thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            let mut request = Vec::new();
            while !request.ends_with(HEAD_END) {
                let mut byte = [0];
                stream.read_exact(&mut byte).unwrap();
                request.extend(byte);
            }
            let is_for = |path: &[u8]| request[4..].starts_with(path);
            if is_for(b"/held") {
                let _ = hold.send(());
                let _ = released.recv();
            }
            let length = if is_for(b"/large") { LARGE } else { 2000 };
            let lines = (0_u64..).map(|i| format!("line {i} of {}\n", i * i % 977));
            let body: Vec<u8> = lines.flat_map(String::into_bytes).take(length).collect();
            let head = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/css\r\nCache-Control: max-age=600\r\n\
                 Connection: close\r\nContent-Length: {length}\r\n\r\n"
            );
            stream.write_all(head.as_bytes()).unwrap();
            stream.write_all(&body).unwrap();
        }
    });
    (address, is_held, release)
}

/// A forebay before such an origin.
struct Compressing {
    forebay: Running,
    address: SocketAddr,
    is_held: mpsc::Receiver<()>,
    release: mpsc::Sender<()>,
    _files: TempDir,
}

impl Compressing {
    fn start() -> Self {
        let files = TempDir::new().unwrap();
        let (file, dir) = (
            files.path().join("forebay.toml"),
            files.path().join("cache"),
        );
        let (origin, is_held, release) = origin();
        let route = format!("route = [{{ upstream = \"{origin}\" }}]");
        let config = format!("cache = {{ dir = {dir:?}, size = \"20MB\" }}\n{route}\n");
        fs::write(&file, config).unwrap();
        let (forebay, address) = start_on_socket(&file);
        Self {
            forebay,
            address,
            is_held,
            release,
            _files: files,
        }
    }

    /// Sends a GET, whose response is read later.
    fn send(&self, path: &str) -> TcpStream {
        let mut client = TcpStream::connect(self.address).unwrap();
        client.set_read_timeout(Some(LIMIT)).unwrap();
        let request = format!(
            "GET {path} HTTP/1.1\r\nHost: www.example.com\r\nAccept-Encoding: br\r\n\
             Connection: close\r\n\r\n"
        );
        client.write_all(request.as_bytes()).unwrap();
        client
    }

    /// The head of the response to a GET, in lower case.
    fn get(&self, path: &str) -> String {
        response(self.send(path))
    }

    /// Returns when the object with this path has its Brotli form.
    fn has_brotli_form(&self, path: &str) {
        until("the Brotli form is there", || {
            let is_there = self.get(path).contains("\r\ncontent-encoding: br\r\n");
            is_there.then_some(())
        });
    }

    /// The processes that forebay has started and that are not reaped.
    fn processes(&self) -> Vec<u32> {
        let parent = self.forebay.child.id().to_string();
        let numbers = fs::read_dir("/proc").unwrap().filter_map(|entry| {
            let number = entry.ok()?.file_name().to_str()?.parse().ok()?;
            (stat(number)?[1] == parent).then_some(number)
        });
        numbers.collect()
    }

    /// The process that compresses.
    fn process(&self) -> u32 {
        let processes = self.processes();
        assert_eq!(processes.len(), 1, "{processes:?}");
        processes[0]
    }

    /// Has it compress `/large`, and gives the process that is in the middle of it.
    fn compress_large(&self) -> u32 {
        self.get("/large");
        until("a process compresses", || {
            let processes = self.processes();
            let number = *processes.first()?;
            // It has used the processor for some 100 ms.
            (stat(number)?[11].parse::<u32>().unwrap() > 10).then_some(number)
        })
    }
}

fn response(mut client: TcpStream) -> String {
    let mut response = Vec::new();
    client.read_to_end(&mut response).unwrap();
    let mut windows = response.windows(HEAD_END.len());
    let end = windows.position(|bytes| bytes == HEAD_END).unwrap();
    text(&response[..end + 2]).to_lowercase()
}

/// How long something may take. It is less than the 10 seconds after which forebay
/// ends a process that has nothing to do.
const LIMIT: Duration = Duration::from_secs(8);

/// What `get` gives once it gives something, for which it has the [`LIMIT`].
fn until<T>(what: &str, mut get: impl FnMut() -> Option<T>) -> T {
    let start = Instant::now();
    loop {
        if let Some(given) = get() {
            return given;
        }
        assert!(start.elapsed() < LIMIT, "not yet: {what}");
        thread::sleep(Duration::from_millis(5));
    }
}

/// The fields of `/proc/<number>/stat` from the state on, which is followed by the
/// number of the parent, or `None` when the process is gone.
fn stat(number: u32) -> Option<Vec<String>> {
    let stat = fs::read_to_string(format!("/proc/{number}/stat")).ok()?;
    let (_, fields) = stat.rsplit_once(") ")?;
    Some(fields.split(' ').map(str::to_owned).collect())
}

fn has_ended(number: u32) -> Option<()> {
    // One whose parent is gone may wait for its new parent.
    stat(number).is_none_or(|stat| stat[0] == "Z").then_some(())
}

fn kill(name: &str, number: u32) {
    let kill = format!("kill -{name} {number}");
    let status = Command::new("sh").args(["-c", &kill]).status().unwrap();
    assert!(status.success());
}

#[test]
fn a_process_of_its_own_makes_the_brotli_forms_and_goes_first_when_memory_runs_out() {
    let forebay = Compressing::start();
    assert_eq!(forebay.processes(), [], "one starts without a form");
    forebay.get("/a");
    forebay.has_brotli_form("/a");
    let process = forebay.process();

    let dir = Path::new("/proc").join(process.to_string());
    let read = |name| fs::read_to_string(dir.join(name)).unwrap();
    assert_eq!(read("comm"), "forebay-encoder\n");
    assert_eq!(read("oom_score_adj"), "1000\n");
    assert_eq!(stat(process).unwrap()[16], "19", "its nice value");
    // Among them the socket that forebay was handed would be.
    for file in fs::read_dir(dir.join("fd")).unwrap() {
        let file = fs::read_link(file.unwrap().path()).unwrap();
        assert!(file.to_str().unwrap().starts_with("pipe:"), "{file:?}");
    }

    for name in ["TERM", "INT", "HUP"] {
        kill(name, process);
    }
    forebay.get("/b");
    forebay.has_brotli_form("/b");
    assert_eq!(forebay.process(), process, "a signal has ended it");

    // One that waits for a form is replaced when it ends, and reaped.
    kill("KILL", process);
    until("it is reaped", || {
        forebay.processes().is_empty().then_some(())
    });
    forebay.get("/c");
    forebay.has_brotli_form("/c");
    assert_ne!(forebay.process(), process);
}

#[test]
fn forebay_goes_on_when_the_process_that_compresses_is_killed() {
    let forebay = Compressing::start();
    let process = forebay.compress_large();
    kill("KILL", process);
    until("the failure is logged", || {
        let line = forebay.forebay.lines.recv_timeout(LIMIT).unwrap();
        line.ends_with(
            "cannot make the Brotli form of www.example.com/large: the process that \
             compresses ended: signal: 9 (SIGKILL)",
        )
        .then_some(())
    });
    forebay.get("/a");
    forebay.has_brotli_form("/a");
    assert_ne!(forebay.process(), process, "it is still there");
}

#[test]
fn no_process_is_left_when_forebay_is_killed_in_the_middle_of_a_form() {
    let mut forebay = Compressing::start();
    let process = forebay.compress_large();
    forebay.forebay.child.kill().unwrap();
    forebay.forebay.child.wait().unwrap();
    until("the process ends", || has_ended(process));
}

#[test]
fn a_stop_ends_the_process_at_once_and_the_requests_in_progress_finish() {
    let mut forebay = Compressing::start();
    forebay.compress_large();
    let held = forebay.send("/held");
    forebay.is_held.recv_timeout(LIMIT).unwrap();
    forebay.forebay.signal("TERM");
    until("it is reaped", || {
        forebay.processes().is_empty().then_some(())
    });
    assert!(forebay.forebay.child.try_wait().unwrap().is_none());
    forebay.release.send(()).unwrap();
    assert!(response(held).starts_with("http/1.1 200 ok\r\n"));
    assert!(forebay.forebay.child.wait().unwrap().success());
}
