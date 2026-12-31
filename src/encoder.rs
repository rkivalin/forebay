//! The process that compresses: its start and its end, what it does, and the
//! bytes to it and back.
//!
//! Each end sends frames: a byte that says what it is, the length of what
//! follows in four bytes, little-endian, and that. forebay begins a form with the
//! length of the body. The process asks for each part of the body and for its
//! end, and sends the pieces of the form in between, so neither end waits for the
//! other to read while that waits too.

use std::{
    fs::{self, File},
    future::pending,
    io::{self, PipeReader, PipeWriter, Read, Write},
    os::fd::AsFd,
    panic::{self, AssertUnwindSafe},
    path::PathBuf,
    process::ExitStatus,
    sync::{Arc, mpsc},
    thread,
    time::Duration,
};

use brotli::enc::{
    BrotliEncoderParams, StandardAlloc,
    encode::{BrotliEncoderOperation, BrotliEncoderStateStruct},
};
use hyper::body::Bytes;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::unix::pipe,
    process::{Child, Command},
    runtime::Handle,
    time::{Instant, sleep, sleep_until, timeout},
};

/// The option, without its dashes, that has the program [compress](run).
pub const OPTION: &str = "compress";

/// The highest quality of Brotli, which gives the smallest form.
const QUALITY: i32 = 11;

/// The window of Brotli, 4 MiB.
const WINDOW_BITS: i32 = 22;

/// The most that a frame has after its head.
const MAX_LENGTH: usize = 64 << 10;

/// The length of the head of a frame.
const HEAD_LENGTH: usize = 5;

/// How long the process waits for the next form before it is ended.
const MAX_IDLE: Duration = Duration::from_secs(10);

/// How long none is started after one could not be.
const PAUSE: Duration = Duration::from_secs(10);

/// How long the process has to end by itself.
const MAX_ENDING: Duration = Duration::from_secs(5);

/// The lowest priority of a thread, as a nice value.
#[cfg(target_os = "linux")]
const LOWEST_PRIORITY: libc::c_int = 19;

/// The name that the process and its thread have.
const NAME: &str = "forebay-encoder";

/// The frames that forebay sends.
mod to_encoder {
    /// Begins a form: the length of its body in eight bytes, little-endian.
    pub const START: u8 = b'S';
    /// The next part of the body.
    pub const PART: u8 = b'P';
    /// The body has ended.
    pub const END: u8 = b'E';
}

/// The frames that come back.
mod to_forebay {
    /// Asks for the next part of the body or for its end.
    pub const ASK: u8 = b'A';
    /// The next piece of the form.
    pub const PIECE: u8 = b'P';
    /// The form is made.
    pub const END: u8 = b'E';
    /// There will be no form.
    pub const FAILED: u8 = b'F';
}

/// Starts what [serves](serve) the reader and the writer that it is given, and
/// gives the process, or `None` for a thread. A clone starts the same.
pub type Start = Arc<dyn Fn(PipeReader, PipeWriter) -> io::Result<Option<Child>> + Send + Sync>;

/// Starts a process of this very program that [compresses](run). It has the
/// reader, the writer and the standard error of this one, and no other file.
///
/// It is killed when what this gives is dropped. This needs a tokio runtime.
pub fn start_process(input: PipeReader, output: PipeWriter) -> io::Result<Option<Child>> {
    keep_files();
    let process = Command::new(program()?)
        .arg0(env!("CARGO_PKG_NAME"))
        .arg(format!("--{OPTION}"))
        .stdin(input)
        .stdout(output)
        .kill_on_drop(true)
        .spawn()?;
    Ok(Some(process))
}

/// The path of the program that runs, also after its file was replaced.
fn program() -> io::Result<PathBuf> {
    if cfg!(target_os = "linux") {
        Ok("/proc/self/exe".into())
    } else {
        std::env::current_exe()
    }
}

/// Has no process that starts get a file but its first three. What the standard
/// library opens is so by itself, and what this process was started with is not,
/// such as the socket of systemd.
fn keep_files() {
    #[cfg(target_os = "linux")]
    // SAFETY: the call takes three numbers, and changes no more of the files than
    // whether a program that this process becomes has them.
    unsafe {
        // Linux before 5.11 refuses this, and the process then has a file that it
        // does not use. The crate has the function for glibc alone.
        libc::syscall(
            libc::SYS_close_range,
            3,
            libc::c_uint::MAX,
            libc::CLOSE_RANGE_CLOEXEC,
        );
    }
}

/// All that the program does with the [`OPTION`]: it [serves](serve) its standard
/// input and output. It gives itself the lowest priority, has the kernel take it
/// first when memory runs out, and goes on where it cannot. The signals that a
/// service manager or a terminal sends to all processes do nothing to it.
///
/// The program has to end when this returns, and the form that is made with it.
pub fn run() -> io::Result<()> {
    for signal in [libc::SIGTERM, libc::SIGINT, libc::SIGHUP] {
        // SAFETY: the signal is ignored, so no code runs for it.
        unsafe { libc::signal(signal, libc::SIG_IGN) };
    }
    // The threads that it starts get the same.
    let _ = lower_priority();
    let _ = fs::write("/proc/self/oom_score_adj", "1000");
    // It would be `exe`, by the path that it was started with.
    let _ = fs::write("/proc/self/comm", NAME);
    // Not `Stdout`, which keeps what is written until a line ends.
    let output = File::from(io::stdout().as_fd().try_clone_to_owned()?);
    serve(io::stdin().lock(), output)
}

/// Gives the thread that calls this the lowest priority.
pub(crate) fn lower_priority() -> io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        // SAFETY: the call takes three numbers and no pointer. On Linux 0 means
        // the thread that calls, and not its whole process.
        let result = unsafe { libc::setpriority(libc::PRIO_PROCESS, 0, LOWEST_PRIORITY) };
        if result != 0 {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(())
}

/// Makes the forms that `input` asks for, one after the other, and writes them to
/// `output`. Returns when `input` ends, also while a form is made: the thread that
/// makes it ends when it next needs the other end. It is an error when `input`
/// has what forebay does not send.
pub fn serve(mut input: impl Read, output: impl Write + Send + 'static) -> io::Result<()> {
    // One is enough: each message is the answer to what the thread has sent.
    let (sender, messages) = mpsc::sync_channel(1);
    let thread = thread::Builder::new().name(NAME.to_owned());
    thread.spawn(move || make_forms(&messages, output))?;
    loop {
        let message = match read_message(&mut input) {
            Ok(message) => message,
            Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => return Ok(()),
            Err(error) => return Err(error),
        };
        sender.try_send(message).map_err(|_| is_wrong())?;
    }
}

fn is_wrong() -> io::Error {
    io::Error::other("the standard input is not what forebay sends")
}

fn read_message(input: &mut impl Read) -> io::Result<Message> {
    let mut head = [0; HEAD_LENGTH];
    input.read_exact(&mut head)?;
    let (kind, length) = read_head(head).ok_or_else(is_wrong)?;
    let mut content = vec![0; length];
    input.read_exact(&mut content)?;
    Message::of(kind, content).ok_or_else(is_wrong)
}

fn head_of(kind: u8, content: &[u8]) -> [u8; HEAD_LENGTH] {
    let [a, b, c, d] = (content.len() as u32).to_le_bytes();
    [kind, a, b, c, d]
}

/// What a frame is and how much follows, or `None` when that is too much.
fn read_head([kind, a, b, c, d]: [u8; HEAD_LENGTH]) -> Option<(u8, usize)> {
    let length = u32::from_le_bytes([a, b, c, d]) as usize;
    (length <= MAX_LENGTH).then_some((kind, length))
}

/// What forebay sends.
enum Message {
    Start(u64),
    Part(Vec<u8>),
    End,
}

impl Message {
    fn of(kind: u8, content: Vec<u8>) -> Option<Self> {
        match kind {
            to_encoder::START => {
                let length = content.try_into().ok()?;
                Some(Self::Start(u64::from_le_bytes(length)))
            }
            to_encoder::PART if !content.is_empty() => Some(Self::Part(content)),
            to_encoder::END if content.is_empty() => Some(Self::End),
            _ => None,
        }
    }
}

/// Makes forms until one fails or the messages end.
fn make_forms(messages: &mpsc::Receiver<Message>, output: impl Write) {
    let mut output = Output(output);
    while let Ok(Message::Start(length)) = messages.recv() {
        let compress = AssertUnwindSafe(|| compress(length, messages, &mut output));
        if !matches!(panic::catch_unwind(compress), Ok(Ok(()))) {
            // Where the other end is gone, no one needs to know.
            let _ = output.send(to_forebay::FAILED, &[]);
            return;
        }
        if output.send(to_forebay::END, &[]).is_err() {
            return;
        }
    }
}

struct Output<W>(W);

impl<W: Write> Output<W> {
    fn send(&mut self, kind: u8, content: &[u8]) -> io::Result<()> {
        self.0.write_all(&head_of(kind, content))?;
        self.0.write_all(content)
    }
}

/// Compresses a body of this length with Brotli.
fn compress(
    length: u64,
    messages: &mpsc::Receiver<Message>,
    output: &mut Output<impl Write>,
) -> io::Result<()> {
    let mut state = BrotliEncoderStateStruct::new(StandardAlloc::default());
    state.params = BrotliEncoderParams {
        quality: QUALITY,
        lgwin: WINDOW_BITS,
        size_hint: usize::try_from(length).unwrap_or(usize::MAX),
        ..BrotliEncoderParams::default()
    };
    loop {
        output.send(to_forebay::ASK, &[])?;
        let part = match messages.recv() {
            Ok(Message::Part(part)) => Some(part),
            Ok(Message::End) => None,
            _ => return Err(io::Error::other("the body is not sent to its end")),
        };
        #[cfg(test)]
        assert_ne!(part.as_deref(), Some(tests::PANIC));
        let added = compress_part(&mut state, part.as_deref())?;
        for piece in added.chunks(MAX_LENGTH) {
            output.send(to_forebay::PIECE, piece)?;
        }
        if part.is_none() {
            return Ok(());
        }
    }
}

/// Gives what the next part of the body adds to the form, or the rest of the
/// form for `None`.
fn compress_part(
    state: &mut BrotliEncoderStateStruct<StandardAlloc>,
    part: Option<&[u8]>,
) -> io::Result<Vec<u8>> {
    let operation = match part {
        Some(_) => BrotliEncoderOperation::BROTLI_OPERATION_PROCESS,
        None => BrotliEncoderOperation::BROTLI_OPERATION_FINISH,
    };
    let part = part.unwrap_or_default();
    let (mut left, mut position) = (part.len(), 0);
    let mut added = Vec::new();
    loop {
        // With no room for output it keeps that until it is taken.
        let is_compressed = state.compress_stream(
            operation,
            &mut left,
            part,
            &mut position,
            &mut 0,
            &mut [],
            &mut 0,
            &mut None,
            &mut |_, _, _, _| (),
        );
        if !is_compressed {
            return Err(io::Error::other("the encoder failed"));
        }
        // Zero asks for all of it, and becomes its length.
        let mut length = 0;
        let output = state.take_output(&mut length);
        added.extend_from_slice(&output[..length]);
        if left == 0
            && (operation != BrotliEncoderOperation::BROTLI_OPERATION_FINISH || state.is_finished())
        {
            return Ok(added);
        }
    }
}

/// Has processes make Brotli forms, each one after the other. None runs until the
/// first form is made.
pub(crate) struct Encoders {
    start: Start,
    /// The one that waits for the next form.
    idle: Option<Encoder>,
    /// When one may be started again.
    not_before: Option<Instant>,
}

impl Encoders {
    pub fn new(start: Start) -> Self {
        Self {
            start,
            idle: None,
            not_before: None,
        }
    }

    /// Returns once a process may be started, which takes a while after one could
    /// not be.
    pub async fn may_start(&self) {
        if let Some(time) = self.not_before {
            sleep_until(time).await;
        }
    }

    /// Returns when the process that waits for a form has waited long enough or has
    /// ended, and never when there is none.
    pub async fn is_over(&mut self) {
        match &mut self.idle {
            Some(idle) => tokio::select! {
                () = sleep(MAX_IDLE) => {}
                () = idle.has_ended() => {}
            },
            None => pending().await,
        }
    }

    /// Ends the process that waits for a form.
    pub async fn end_idle(&mut self) {
        if let Some(idle) = self.idle.take() {
            idle.end().await;
        }
    }

    /// Gives the process for the next form, which is started where none waits or
    /// the one that waits has ended.
    pub fn take(&mut self) -> io::Result<Encoder> {
        if let Some(mut idle) = self.idle.take()
            && idle.is_there()
        {
            return Ok(idle);
        }
        Encoder::start(&self.start).map_err(|error| {
            self.pause();
            let why = format!("the process that compresses cannot be started: {error}");
            io::Error::new(error.kind(), why)
        })
    }

    /// Takes a process back that has made its form.
    pub fn keep(&mut self, encoder: Encoder) {
        self.idle = Some(encoder);
    }

    /// Ends a process that has not made its form. Gives the reason, and whether
    /// that is the body, for which the process has asked.
    pub async fn give_up(&mut self, encoder: Encoder, fault: Fault) -> (io::Error, bool) {
        let has_asked = encoder.has_asked;
        let status = encoder.end().await;
        let why = match (fault, status) {
            (Fault::Outside(error), _) => return (error, false),
            (Fault::Failed, _) => "the encoder failed".to_owned(),
            (Fault::Wrong, _) => "the process that compresses sent no valid answer".to_owned(),
            (Fault::Ended, Some(status)) => format!("the process that compresses ended: {status}"),
            (Fault::Ended, None) => "the process that compresses ended".to_owned(),
        };
        if !has_asked {
            self.pause();
        }
        (io::Error::other(why), has_asked)
    }

    fn pause(&mut self) {
        self.not_before = Some(Instant::now() + PAUSE);
    }
}

/// Why an [`Encoder`] makes no form.
pub(crate) enum Fault {
    /// It ended.
    Ended,
    /// It sent what cannot be right.
    Wrong,
    /// It says so.
    Failed,
    /// Its body cannot be read, or the form not be written.
    Outside(io::Error),
}

impl From<io::Error> for Fault {
    fn from(error: io::Error) -> Self {
        Self::Outside(error)
    }
}

/// What an [`Encoder`] says.
pub(crate) enum Reply {
    /// It needs the next part of the body or its end.
    Ask,
    /// The next piece of the form.
    Piece(Bytes),
    /// The form is made.
    End,
}

/// A process, or `None` for a thread in its place. It is killed and reaped when
/// this is dropped.
struct Process(Option<Child>);

impl Drop for Process {
    fn drop(&mut self) {
        let Some(mut process) = self.0.take() else {
            return;
        };
        let _ = process.start_kill();
        // tokio reaps one that is dropped only when something else happens, and
        // nothing may for as long as a stop waits for a request.
        if let Ok(runtime) = Handle::try_current() {
            runtime.spawn(async move { process.wait().await });
        }
    }
}

/// A process that compresses, or a thread in its place. The process is killed when
/// this is dropped.
pub(crate) struct Encoder {
    input: pipe::Sender,
    output: pipe::Receiver,
    process: Process,
    /// Whether it has asked for a part of the body of this form.
    has_asked: bool,
    /// Whether it was given the end of that body.
    has_end: bool,
}

impl Encoder {
    fn start(start: &Start) -> io::Result<Self> {
        let (its_input, input) = io::pipe()?;
        let (output, its_output) = io::pipe()?;
        Ok(Self {
            input: pipe::Sender::from_owned_fd(input.into())?,
            output: pipe::Receiver::from_owned_fd(output.into())?,
            process: Process(start(its_input, its_output)?),
            has_asked: false,
            has_end: false,
        })
    }

    /// Begins a form for a body of this length.
    pub async fn begin(&mut self, length: u64) -> Result<(), Fault> {
        (self.has_asked, self.has_end) = (false, false);
        self.send(to_encoder::START, &length.to_le_bytes()).await
    }

    /// The next thing that it says.
    pub async fn reply(&mut self) -> Result<Reply, Fault> {
        let mut head = [0; HEAD_LENGTH];
        self.read(&mut head).await?;
        let (kind, length) = read_head(head).ok_or(Fault::Wrong)?;
        let mut content = vec![0; length];
        self.read(&mut content).await?;
        match (kind, length) {
            (to_forebay::ASK, 0) if !self.has_end => {
                self.has_asked = true;
                Ok(Reply::Ask)
            }
            (to_forebay::PIECE, 1..) if self.has_asked => Ok(Reply::Piece(content.into())),
            (to_forebay::END, 0) if self.has_end => Ok(Reply::End),
            (to_forebay::FAILED, 0) => Err(Fault::Failed),
            _ => Err(Fault::Wrong),
        }
    }

    /// Gives the next part of the body, or `None` at its end. It is the answer to
    /// an [`Ask`](Reply::Ask).
    pub async fn give(&mut self, part: Option<Bytes>) -> Result<(), Fault> {
        match part {
            Some(part) => self.send(to_encoder::PART, &part).await,
            None => {
                self.has_end = true;
                self.send(to_encoder::END, &[]).await
            }
        }
    }

    async fn read(&mut self, buffer: &mut [u8]) -> Result<(), Fault> {
        let read = self.output.read_exact(buffer).await;
        read.map(drop).map_err(|_| Fault::Ended)
    }

    async fn send(&mut self, kind: u8, content: &[u8]) -> Result<(), Fault> {
        let head = head_of(kind, content);
        for bytes in [&head[..], content] {
            let sent = self.input.write_all(bytes).await;
            sent.map_err(|_| Fault::Ended)?;
        }
        Ok(())
    }

    /// Whether the process has not ended. A thread is not seen to.
    fn is_there(&mut self) -> bool {
        let process = self.process.0.as_mut();
        process.is_none_or(|process| matches!(process.try_wait(), Ok(None)))
    }

    /// Returns when the process ends. A thread is not seen to.
    async fn has_ended(&mut self) {
        match &mut self.process.0 {
            Some(process) => drop(process.wait().await),
            None => pending().await,
        }
    }

    /// Has the process end, and says how it did. One that does not end by itself is
    /// killed.
    async fn end(self) -> Option<ExitStatus> {
        let Self {
            input,
            output,
            mut process,
            ..
        } = self;
        drop((input, output));
        let process = process.0.as_mut()?;
        if timeout(MAX_ENDING, process.wait()).await.is_err() {
            let _ = process.start_kill();
        }
        process.wait().await.ok()
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// A part of a body that has the thread that gets it panic.
    pub const PANIC: &[u8] = b"panic";

    /// Starts a thread that compresses, as a process does.
    pub fn start_thread(input: PipeReader, output: PipeWriter) -> io::Result<Option<Child>> {
        thread::spawn(move || serve(input, output));
        Ok(None)
    }

    /// A frame with these bytes after its head.
    pub fn frame(kind: u8, content: &[u8]) -> Vec<u8> {
        [&head_of(kind, content)[..], content].concat()
    }

    /// The head of a frame of this length, without what follows it.
    fn head(kind: u8, length: u32) -> Vec<u8> {
        [&[kind][..], &length.to_le_bytes()].concat()
    }

    /// Keeps the thread that writes to it until the other end is dropped.
    struct Blocked(mpsc::Receiver<()>);

    impl Write for Blocked {
        fn write(&mut self, _: &[u8]) -> io::Result<usize> {
            let _ = self.0.recv();
            Err(io::ErrorKind::BrokenPipe.into())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn it_ends_with_its_input_also_in_the_middle_of_a_form_or_of_a_frame() {
        let start = frame(to_encoder::START, &1000_u64.to_le_bytes());
        for length in 0..=start.len() {
            // Its thread asks for the body, and nobody takes that.
            let (_release, blocked) = mpsc::channel();
            let (sender, served) = mpsc::channel();
            let input = start[..length].to_vec();
            thread::spawn(move || sender.send(serve(&input[..], Blocked(blocked))));
            let served = served.recv_timeout(Duration::from_secs(10));
            let served = served.expect("it does not wait for its thread");
            assert!(served.is_ok(), "{length}");
        }
    }

    #[tokio::test]
    async fn an_error_of_a_file_is_not_put_on_the_body_nor_on_the_process() {
        let mut encoders = Encoders::new(Arc::new(start_thread));
        let mut encoder = encoders.take().unwrap();
        assert!(encoder.begin(1000).await.is_ok());
        assert!(matches!(encoder.reply().await, Ok(Reply::Ask)));
        let error = io::Error::from(io::ErrorKind::StorageFull);
        let (error, is_of_body) = encoders.give_up(encoder, error.into()).await;
        assert_eq!(error.kind(), io::ErrorKind::StorageFull);
        assert!(!is_of_body);
        assert!(encoders.not_before.is_none());
    }

    #[test]
    fn it_refuses_an_input_that_forebay_does_not_send() {
        let start = frame(to_encoder::START, &1000_u64.to_le_bytes());
        let part = frame(to_encoder::PART, b"text");
        for input in [
            frame(b'X', b""),
            frame(to_encoder::START, &[0; 7]),
            frame(to_encoder::PART, b""),
            frame(to_encoder::END, b"text"),
            head(to_encoder::PART, MAX_LENGTH as u32 + 1),
            head(to_encoder::PART, u32::MAX),
            // More than it asks for.
            [&start[..], &part, &part, &part].concat(),
        ] {
            let (_release, blocked) = mpsc::channel();
            let error = serve(&input[..], Blocked(blocked)).unwrap_err();
            assert_eq!(error.to_string(), is_wrong().to_string(), "{input:?}");
        }
    }
}
