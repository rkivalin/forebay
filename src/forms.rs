//! The forms that the origin did not send, and the job that makes them.

use std::{
    collections::{BTreeMap, HashMap},
    io,
    pin::pin,
    sync::{Arc, Mutex, MutexGuard, PoisonError, mpsc},
    thread,
};

use brotli::enc::{
    BrotliEncoderParams, StandardAlloc,
    encode::{BrotliEncoderOperation, BrotliEncoderStateStruct},
};
use hyper::body::Bytes;
use tokio::{
    sync::{Notify, mpsc as replies},
    task::JoinHandle,
};

use crate::{
    Clock,
    policy::{self, Coding, Form, Key},
    store::{Addition, Head, Store},
};

/// The highest quality of Brotli, which gives the smallest form.
const QUALITY: i32 = 11;

/// The window of Brotli, 4 MiB.
const WINDOW_BITS: i32 = 22;

/// The lowest priority of a thread, as a nice value.
#[cfg(target_os = "linux")]
const LOWEST_PRIORITY: libc::c_int = 19;

/// Whether an object with this head and these forms is to get a Brotli form
/// from forebay.
pub fn is_needed(head: &Head, forms: &[Form]) -> bool {
    policy::decide_next_form(head.status, &head.headers, forms) == Some(Coding::Brotli)
}

/// The keys of the objects that wait for a form. A clone is the same queue.
///
/// Those that a [fetch](Self::add) brings go first, in the order in which they
/// came, and those that a [start](Forms::start) found go after them.
#[derive(Clone, Default)]
pub struct Queue(Arc<Shared>);

#[derive(Default)]
struct Shared {
    waiting: Mutex<Waiting>,
    /// Told of each key that is added.
    added: Notify,
    /// Told when no key waits and no form is made.
    done: Notify,
    #[cfg(test)]
    hold: Mutex<Option<tests::Hold>>,
}

#[derive(Default)]
struct Waiting {
    keys: BTreeMap<Place, Arc<Key>>,
    /// The place of each of them.
    places: HashMap<Arc<Key>, Place>,
    /// The number of the last place that was given.
    last_number: u64,
    /// Whether the job makes a form.
    is_running: bool,
    is_stopped: bool,
}

/// The place of a key in the queue. The least goes first.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Place {
    Fetched(u64),
    Found(u64),
}

impl Waiting {
    /// Adds a key, unless it waits in this place or before it already.
    fn add(&mut self, key: Key, place: impl FnOnce(u64) -> Place) {
        self.last_number += 1;
        let place = place(self.last_number);
        if let Some(&other) = self.places.get(&key) {
            if other < place {
                return;
            }
            self.keys.remove(&other);
        }
        let key = Arc::new(key);
        self.keys.insert(place, key.clone());
        self.places.insert(key, place);
    }

    fn is_done(&self) -> bool {
        self.keys.is_empty() && !self.is_running
    }
}

impl Queue {
    /// Adds the key of an object that a fetch has stored or refreshed, where the
    /// object with this head and these forms [needs](is_needed) one more. One
    /// that waits already is not added again. Once the job is stopped, none is.
    pub fn add(&self, key: &Key, head: &Head, forms: &[Form]) {
        if !is_needed(head, forms) {
            return;
        }
        let mut waiting = self.lock();
        if !waiting.is_stopped {
            waiting.add(key.clone(), Place::Fetched);
            self.0.added.notify_one();
        }
    }

    /// Returns when no object waits for a form and none gets one.
    pub async fn is_done(&self) {
        loop {
            let mut done = pin!(self.0.done.notified());
            // Before the look, so that no notice is missed after it.
            done.as_mut().enable();
            if self.lock().is_done() {
                return;
            }
            done.await;
        }
    }

    /// The next key, whose form is made until this is called again.
    async fn next(&self) -> Arc<Key> {
        loop {
            if let Some(key) = self.take() {
                return key;
            }
            self.0.added.notified().await;
        }
    }

    fn take(&self) -> Option<Arc<Key>> {
        let mut waiting = self.lock();
        let key = waiting.keys.pop_first().map(|(_, key)| key);
        if let Some(key) = &key {
            waiting.places.remove(key);
        }
        waiting.is_running = key.is_some();
        self.tell_if_done(&waiting);
        key
    }

    fn tell_if_done(&self, waiting: &Waiting) {
        if waiting.is_done() {
            self.0.done.notify_waiters();
        }
    }

    fn stop(&self) {
        let mut waiting = self.lock();
        *waiting = Waiting {
            is_stopped: true,
            ..Waiting::default()
        };
        self.tell_if_done(&waiting);
    }

    fn lock(&self) -> MutexGuard<'_, Waiting> {
        let waiting = self.0.waiting.lock();
        waiting.unwrap_or_else(PoisonError::into_inner)
    }
}

/// The job that makes a Brotli form of each object in its queue, one at a time.
/// It is stopped when this is dropped.
pub struct Forms {
    queue: Queue,
    job: JoinHandle<()>,
}

impl Forms {
    /// Starts the job, which adds the forms to the objects of `store`, at the
    /// time that `clock` gives. `found` are the keys of the objects that a start
    /// has found and that need a form. It needs a tokio runtime.
    pub fn start(store: Store, clock: Clock, found: Vec<Key>) -> Self {
        let queue = Queue::default();
        let has_found = !found.is_empty();
        for key in found {
            queue.lock().add(key, Place::Found);
        }
        let job = Job {
            queue: queue.clone(),
            store,
            clock,
        };
        Self {
            queue,
            job: tokio::spawn(job.run(has_found)),
        }
    }

    /// Where a fetch adds what it brings.
    pub fn queue(&self) -> Queue {
        self.queue.clone()
    }

    /// Abandons the form that is made, and makes no other. This does not wait:
    /// the thread that compresses ends when it is through with what it was given.
    /// The files of the form are removed unless the program ends before. Only a
    /// file that is complete may still get the name of its object.
    pub fn stop(&self) {
        self.queue.stop();
        self.job.abort();
    }
}

impl Drop for Forms {
    fn drop(&mut self) {
        self.stop();
    }
}

struct Job {
    queue: Queue,
    store: Store,
    clock: Clock,
}

impl Job {
    /// `has_found` is whether a start has found an object that needs a form.
    async fn run(self, mut has_found: bool) {
        let mut objects = 0_u64;
        loop {
            let key = self.queue.next().await;
            match self.make_form(&key).await {
                Ok(is_added) => objects += u64::from(is_added),
                Err(error) => tracing::warn!(
                    "cannot make the Brotli form of {}: {error}",
                    key.without_query()
                ),
            }
            if has_found && self.queue.lock().keys.is_empty() {
                has_found = false;
                tracing::info!(objects, "made the Brotli forms that were missing");
            }
        }
    }

    /// Adds a Brotli form to the object with this key, if it needs one, and says
    /// whether it got it.
    async fn make_form(&self, key: &Key) -> io::Result<bool> {
        let Some(object) = self.store.read(key).await? else {
            return Ok(false);
        };
        let Some(body) = object.body_number() else {
            return Ok(false);
        };
        if !is_needed(object.head(), &object.forms()) {
            return Ok(false);
        }
        let mut form = self.store.write_form(Coding::Brotli).await?;
        let mut encoder = Encoder::start(object.body_length().unwrap_or_default())?;
        // The first form, which is the identity form.
        let mut identity = object;
        loop {
            let part = identity.part().await?;
            let is_last = part.is_none();
            form.write(encoder.encode(part).await?).await?;
            #[cfg(test)]
            self.queue.wait_while_held().await;
            if is_last {
                break;
            }
        }
        let now = (self.clock)();
        let is_wanted = |head: &Head| policy::compresses(head.status, &head.headers);
        let added = self.store.add_form(key, body, form, now, is_wanted).await?;
        Ok(added == Addition::Added)
    }
}

/// Compresses one body, on a thread of its own that has the lowest priority.
///
/// The thread does nothing else. The work on files is left to the runtime,
/// which starts a thread for it from the one that asks, and that would have the
/// low priority too. Dropped before the end, this has the thread end after the
/// part that it has. A panic there is an error of the next part.
struct Encoder {
    /// The parts of the body, and `None` after the last. Each waits for the
    /// answer to the one before, so there is never more than one.
    parts: mpsc::SyncSender<Option<Bytes>>,
    /// What each of them adds to the form.
    made: replies::Receiver<io::Result<Bytes>>,
}

impl Encoder {
    /// `length` is that of the body.
    fn start(length: u64) -> io::Result<Self> {
        let (parts, given) = mpsc::sync_channel(1);
        let (reply, made) = replies::channel(1);
        let thread = thread::Builder::new().name("forebay-forms".to_owned());
        thread.spawn(move || {
            lower_priority();
            compress(length, &given, &reply);
        })?;
        Ok(Self { parts, made })
    }

    /// Gives what the next part of the body adds to the form, which may be
    /// nothing. `None` is the end of the body, and gives the rest.
    async fn encode(&mut self, part: Option<Bytes>) -> io::Result<Bytes> {
        // When the thread is gone, it does not answer either.
        let _ = self.parts.send(part);
        let made = self.made.recv().await;
        made.unwrap_or_else(|| Err(io::Error::other("the thread that compresses is gone")))
    }
}

fn compress(
    length: u64,
    parts: &mpsc::Receiver<Option<Bytes>>,
    made: &replies::Sender<io::Result<Bytes>>,
) {
    // Its drop frees memory and does nothing else. That of `CompressorWriter`
    // compresses what is left, which would end the process after a panic.
    let mut state = BrotliEncoderStateStruct::new(StandardAlloc::default());
    state.params = BrotliEncoderParams {
        quality: QUALITY,
        lgwin: WINDOW_BITS,
        size_hint: usize::try_from(length).unwrap_or(usize::MAX),
        ..BrotliEncoderParams::default()
    };
    while let Ok(part) = parts.recv() {
        #[cfg(test)]
        assert_ne!(part.as_deref(), Some(tests::PANIC));
        let added = compress_part(&mut state, part.as_deref());
        if made.blocking_send(added).is_err() || part.is_none() {
            return;
        }
    }
}

/// Gives what the next part of the body adds to the form, or the rest of the
/// form for `None`.
fn compress_part(
    state: &mut BrotliEncoderStateStruct<StandardAlloc>,
    part: Option<&[u8]>,
) -> io::Result<Bytes> {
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
            return Ok(added.into());
        }
    }
}

/// Gives this thread the lowest priority.
fn lower_priority() {
    #[cfg(target_os = "linux")]
    {
        // SAFETY: the call takes three numbers and no pointer. On Linux 0 means
        // the thread that calls, and not its whole process.
        let result = unsafe { libc::setpriority(libc::PRIO_PROCESS, 0, LOWEST_PRIORITY) };
        if result != 0 {
            let error = io::Error::last_os_error();
            tracing::warn!("cannot lower the priority of the thread that compresses: {error}");
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::BTreeMap,
        fs,
        io::{Read, Write},
        iter,
        os::unix::fs::MetadataExt,
        path::{Path, PathBuf},
        time::{Duration, SystemTime, UNIX_EPOCH},
    };

    use hyper::{
        HeaderMap, StatusCode,
        header::{CACHE_CONTROL, CONTENT_TYPE, ETAG, HeaderName, HeaderValue},
    };
    use tempfile::TempDir;
    use tokio::{sync::oneshot, task::yield_now, time::timeout};
    use tracing::subscriber;

    use crate::{policy::Times, store::Reader};

    use super::*;

    const NOW: SystemTime = UNIX_EPOCH;

    /// A part of a body that has the thread that compresses panic.
    pub(super) const PANIC: &[u8] = b"panic";

    impl Queue {
        /// The keys that wait, in their order.
        pub fn waiting(&self) -> Vec<Key> {
            let waiting = self.lock();
            waiting.keys.values().map(|key| (**key).clone()).collect()
        }

        /// Called after each part of a body. Returns at once, unless a test
        /// holds the job there.
        pub(super) async fn wait_while_held(&self) {
            let hold = {
                let mut hold = self.0.hold.lock().unwrap();
                if let Some(hold) = &mut *hold {
                    hold.parts -= 1;
                }
                hold.take_if(|hold| hold.parts == 0)
            };
            if let Some(Hold {
                reached, released, ..
            }) = hold
            {
                let _ = reached.send(());
                // Nothing is sent: it returns when the test drops the other end.
                let _ = released.await;
            }
        }

        /// Has the job wait once it has compressed the first part of a body, and
        /// returns when it does, with what holds it until that is dropped.
        async fn hold_job(&self) -> oneshot::Sender<()> {
            self.hold_job_after(1).await
        }

        /// The same after so many parts.
        async fn hold_job_after(&self, parts: usize) -> oneshot::Sender<()> {
            let (reached, is_reached) = oneshot::channel();
            let (release, released) = oneshot::channel();
            *self.0.hold.lock().unwrap() = Some(Hold {
                parts,
                reached,
                released,
            });
            in_time(is_reached).await.unwrap();
            release
        }
    }

    pub(super) struct Hold {
        /// How many parts are still compressed before.
        parts: usize,
        reached: oneshot::Sender<()>,
        released: oneshot::Receiver<()>,
    }

    /// What `future` gives. The test fails when that takes a minute.
    async fn in_time<F: Future>(future: F) -> F::Output {
        let given = timeout(Duration::from_secs(60), future).await;
        given.expect("it comes in time")
    }

    fn open(dir: &TempDir) -> (Store, Vec<Key>) {
        Store::open(
            dir.path(),
            u64::MAX,
            NOW,
            |_| None,
            |_| Some(Coding::Identity),
            is_needed,
        )
        .unwrap()
    }

    fn start(store: &Store, found: Vec<Key>) -> Forms {
        Forms::start(store.clone(), Arc::new(|| NOW), found)
    }

    fn key(path: &str) -> Key {
        Key::new("www.example.com", path)
    }

    /// A text of so many bytes, which is another for another `seed`.
    fn text(length: usize, seed: usize) -> Bytes {
        let lines = (seed..).map(|i| format!("line {i} of {}\n", i * i % 977));
        let text: Vec<u8> = lines.flat_map(String::into_bytes).take(length).collect();
        text.into()
    }

    /// The head of an object that forebay compresses, with one header more.
    fn head_with(name: HeaderName, value: &'static str) -> Head {
        let kept = NOW + Duration::from_secs(60);
        let mut headers =
            HeaderMap::from_iter([(CONTENT_TYPE, HeaderValue::from_static("text/css"))]);
        headers.insert(name, HeaderValue::from_static(value));
        Head {
            times: Times {
                born: NOW,
                fresh: kept,
                while_revalidate: kept,
                if_error: kept,
                keep: kept,
            },
            status: StatusCode::OK,
            headers,
        }
    }

    fn head() -> Head {
        head_with(ETAG, "\"a\"")
    }

    async fn put(store: &Store, key: &Key, head: Head, body: Bytes) {
        let mut writer = store.write(key, head, Coding::Identity).await.unwrap();
        writer.write(body).await.unwrap();
        writer.end(NOW, || 0).await.unwrap();
    }

    /// Stores the object with this key again with another head, as a 304 does.
    async fn refresh(store: &Store, key: &Key, head: Head) {
        let object = read(store, key).await;
        let first = [Coding::Identity];
        let written = store.write_again(key, head, &object, &first).await;
        let (mut writer, mut bodies) = written.unwrap();
        while writer.copy(&mut bodies).await.unwrap() {}
        writer.end(NOW, || 0).await.unwrap();
    }

    /// Adds the object with this key to the queue as a fetch does.
    async fn add(queue: &Queue, store: &Store, key: &Key) {
        let object = read(store, key).await;
        queue.add(key, object.head(), &object.forms());
    }

    async fn read(store: &Store, key: &Key) -> Reader {
        store.read(key).await.unwrap().unwrap()
    }

    async fn body(mut reader: Reader) -> Vec<u8> {
        let mut body = Vec::new();
        while let Some(part) = reader.part().await.unwrap() {
            body.extend(part);
        }
        body
    }

    fn codings(object: &Reader) -> Vec<Coding> {
        object.forms().iter().map(|form| form.coding).collect()
    }

    /// Checks that the object with this key has this head, this body and a
    /// Brotli form of it.
    async fn check_forms(store: &Store, key: &Key, head: &Head, expected: &[u8]) {
        let object = read(store, key).await;
        assert_eq!(object.head(), head);
        assert_eq!(codings(&object), [Coding::Identity, Coding::Brotli]);
        let brotli = body(object.of_form(Coding::Brotli).unwrap()).await;
        assert!(brotli.len() < expected.len() / 2);
        assert_eq!(brotli[0] & 0xf, 0xb, "the window has not 22 bits");
        let mut decoded = Vec::new();
        let mut decoder = brotli::Decompressor::new(&brotli[..], 4096);
        decoder.read_to_end(&mut decoded).unwrap();
        assert!(decoded == expected, "the Brotli form is of another body");
        assert!(body(object).await == expected, "the identity form changed");
    }

    /// How many files are written.
    fn tmp_files(dir: &Path) -> usize {
        fs::read_dir(dir.join("tmp")).unwrap().count()
    }

    #[tokio::test]
    async fn an_object_gets_a_brotli_form_of_its_body() {
        let dir = TempDir::new().unwrap();
        let (store, _) = open(&dir);
        let forms = start(&store, Vec::new());
        // The last has more than two parts.
        for length in [1000, 64 << 10, 150_000] {
            put(&store, &key("/"), head(), text(length, 0)).await;
            add(&forms.queue(), &store, &key("/")).await;
            in_time(forms.queue().is_done()).await;
            check_forms(&store, &key("/"), &head(), &text(length, 0)).await;
            assert_eq!(tmp_files(dir.path()), 0);
        }
    }

    #[tokio::test]
    async fn a_form_that_is_written_before_the_body_ends_is_whole() {
        let dir = TempDir::new().unwrap();
        let (store, _) = open(&dir);
        // 137 parts and a bit.
        let text = Bytes::from(vec![b'a'; 9_000_000]);
        put(&store, &key("/"), head(), text.clone()).await;
        let forms = start(&store, vec![key("/")]);
        let release = forms.queue().hold_job_after(137).await;
        let files = fs::read_dir(dir.path().join("tmp")).unwrap();
        let lengths = files.map(|file| file.unwrap().metadata().unwrap().len());
        assert!(
            lengths.sum::<u64>() > 0,
            "nothing is written before the end"
        );
        drop(release);
        in_time(forms.queue().is_done()).await;
        check_forms(&store, &key("/"), &head(), &text).await;
    }

    #[tokio::test]
    async fn room_for_a_form_is_made_at_the_time_of_the_clock() {
        let dir = TempDir::new().unwrap();
        let (store, _) = open(&dir);
        put(&store, &key("/"), head(), text(100_000, 0)).await;
        // At the time of the clock none is past its keep time, and the one that
        // was used longest ago goes. Later the other would.
        let far = NOW + Duration::from_secs(1 << 33);
        for (path, keep) in [("/old", far), ("/new", head().times.keep)] {
            let mut head = head_with(CONTENT_TYPE, "image/png");
            head.times.keep = keep;
            put(&store, &key(path), head, text(100_000, 0)).await;
        }
        let files = object_files(dir.path()).into_keys();
        let size = files.map(|file| fs::metadata(file).unwrap().len()).sum();
        store.close().await;

        let (store, found) = Store::open(
            dir.path(),
            size,
            NOW,
            |_| None,
            |_| Some(Coding::Identity),
            is_needed,
        )
        .unwrap();
        for (path, used) in [("/old", 1), ("/new", 2), ("/", 3)] {
            store.mark_used(&key(path), NOW + Duration::from_secs(used), 0);
        }
        let forms = start(&store, found);
        in_time(forms.queue().is_done()).await;
        // The room is made after the form is added.
        store.close().await;
        let is_there = |path| store.state(&key(path)).is_some();
        assert_eq!(["/old", "/new", "/"].map(is_there), [false, true, true]);
    }

    /// The files of the objects by their paths, each as its inode.
    fn object_files(dir: &Path) -> BTreeMap<PathBuf, u64> {
        let dirs = fs::read_dir(dir.join("objects")).unwrap();
        let files = dirs.flat_map(|dir| fs::read_dir(dir.unwrap().path()).unwrap());
        let files = files.map(|file| {
            let file = file.unwrap();
            (file.path(), file.metadata().unwrap().ino())
        });
        files.collect()
    }

    #[tokio::test]
    async fn an_object_that_needs_no_form_gets_none_and_is_not_queued() {
        let dir = TempDir::new().unwrap();
        let (store, _) = open(&dir);
        let gone = Head {
            status: StatusCode::NOT_FOUND,
            ..head()
        };
        for (path, head, length) in [
            ("/small", head(), 999),
            ("/image", head_with(CONTENT_TYPE, "image/png"), 1000),
            ("/fixed", head_with(CACHE_CONTROL, "no-transform"), 1000),
            ("/gone", gone, 1000),
            ("/both", head(), 1000),
        ] {
            put(&store, &key(path), head, text(length, 0)).await;
        }
        let forms = start(&store, vec![key("/both")]);
        in_time(forms.queue().is_done()).await;
        check_forms(&store, &key("/both"), &head(), &text(1000, 0)).await;

        let before = object_files(dir.path());
        let paths = ["/small", "/image", "/fixed", "/gone", "/both"];
        for path in paths {
            add(&forms.queue(), &store, &key(path)).await;
            assert_eq!(forms.queue().waiting(), [], "{path}");
        }
        // The job finds out by itself too, and that one has no object.
        let keys = paths.into_iter().chain(["/absent"]).map(key);
        let forms = start(&store, keys.collect());
        in_time(forms.queue().is_done()).await;
        assert_eq!(object_files(dir.path()), before);
        assert_eq!(tmp_files(dir.path()), 0);
    }

    #[tokio::test]
    async fn what_a_fetch_brings_goes_before_what_a_start_found_and_each_key_waits_once() {
        let dir = TempDir::new().unwrap();
        let (store, _) = open(&dir);
        let forms = start(&store, ["/a", "/b", "/c"].map(key).to_vec());
        let queue = forms.queue();
        // The job does not run before this waits for something.
        for path in ["/d", "/b", "/e", "/d", "/b"] {
            queue.add(&key(path), &head(), &[identity(1000)]);
        }
        assert_eq!(queue.waiting(), ["/d", "/b", "/e", "/a", "/c"].map(key));
        let taken: Vec<_> = iter::from_fn(|| queue.take()).collect();
        assert_eq!(taken, ["/d", "/b", "/e", "/a", "/c"].map(key).map(Arc::new));
        queue.add(&key("/d"), &head(), &[identity(1000)]);
        assert_eq!(queue.waiting(), [key("/d")], "it does not wait any more");
    }

    fn identity(length: u64) -> Form {
        Form {
            coding: Coding::Identity,
            length: Some(length),
        }
    }

    #[tokio::test]
    async fn a_response_that_replaces_the_object_meanwhile_gets_a_form_of_its_own() {
        let dir = TempDir::new().unwrap();
        let (store, _) = open(&dir);
        put(&store, &key("/"), head(), text(100_000, 0)).await;
        let forms = start(&store, Vec::new());
        let queue = forms.queue();
        add(&queue, &store, &key("/")).await;
        let release = queue.hold_job().await;
        assert_eq!(queue.waiting(), []);

        let (new, new_text) = (head_with(ETAG, "\"b\""), text(90_000, 5000));
        put(&store, &key("/"), new.clone(), new_text.clone()).await;
        add(&queue, &store, &key("/")).await;
        assert_eq!(queue.waiting(), [key("/")], "it waits again");
        drop(release);
        in_time(queue.is_done()).await;
        check_forms(&store, &key("/"), &new, &new_text).await;
        assert_eq!(tmp_files(dir.path()), 0);
    }

    #[tokio::test]
    async fn an_object_that_is_purged_meanwhile_stays_away() {
        let dir = TempDir::new().unwrap();
        let (store, _) = open(&dir);
        put(&store, &key("/"), head(), text(100_000, 0)).await;
        let forms = start(&store, vec![key("/")]);
        let release = forms.queue().hold_job().await;
        store.remove(&key("/")).await.unwrap();
        drop(release);
        in_time(forms.queue().is_done()).await;
        assert!(store.read(&key("/")).await.unwrap().is_none());
        assert_eq!(object_files(dir.path()), BTreeMap::new());
        assert_eq!(tmp_files(dir.path()), 0);
    }

    #[tokio::test]
    async fn an_object_that_a_304_refreshes_meanwhile_gets_the_form_unless_it_forbids_that() {
        for (new, is_compressed) in [
            (head_with(ETAG, "\"b\""), true),
            (head_with(CACHE_CONTROL, "no-transform"), false),
        ] {
            let dir = TempDir::new().unwrap();
            let (store, _) = open(&dir);
            put(&store, &key("/"), head(), text(100_000, 0)).await;
            let forms = start(&store, vec![key("/")]);
            let release = forms.queue().hold_job().await;
            // Not queued again, so that it is this form that the object gets.
            refresh(&store, &key("/"), new.clone()).await;
            drop(release);
            in_time(forms.queue().is_done()).await;
            if is_compressed {
                check_forms(&store, &key("/"), &new, &text(100_000, 0)).await;
            } else {
                let object = read(&store, &key("/")).await;
                assert_eq!(*object.head(), new);
                assert_eq!(codings(&object), [Coding::Identity]);
                assert!(body(object).await == text(100_000, 0));
            }
            assert_eq!(tmp_files(dir.path()), 0);
        }
    }

    #[tokio::test]
    async fn a_stop_waits_for_no_form_and_the_next_start_finds_the_object_again() {
        let dir = TempDir::new().unwrap();
        let (store, _) = open(&dir);
        put(&store, &key("/"), head(), text(100_000, 0)).await;
        put(&store, &key("/next"), head(), text(1000, 0)).await;
        let before = object_files(dir.path());
        let mut forms = start(&store, vec![key("/"), key("/next")]);
        let queue = forms.queue();
        let release = queue.hold_job().await;
        forms.stop();
        // Nothing of it is waited for: the job is still held.
        in_time(store.close()).await;
        in_time(queue.is_done()).await;
        queue.add(&key("/"), &head(), &[identity(100_000)]);
        assert_eq!(queue.waiting(), [], "none is added after a stop");

        let (store, mut found) = open(&dir);
        found.sort_by(|a, b| a.as_str().cmp(b.as_str()));
        assert_eq!(found, [key("/"), key("/next")]);
        let ended = in_time(&mut forms.job).await;
        assert!(ended.unwrap_err().is_cancelled());
        assert!(release.is_closed(), "the job goes on");
        assert_eq!(object_files(dir.path()), before);
        assert!(body(read(&store, &key("/")).await).await == text(100_000, 0));
    }

    #[tokio::test]
    async fn a_start_gives_exactly_the_objects_that_need_a_form() {
        let dir = TempDir::new().unwrap();
        let (store, _) = open(&dir);
        for (path, head, length) in [
            ("/needed", head(), 1000),
            ("/small", head(), 999),
            ("/image", head_with(CONTENT_TYPE, "image/png"), 1000),
            ("/fixed", head_with(CACHE_CONTROL, "no-transform"), 1000),
            ("/both", head(), 1000),
        ] {
            put(&store, &key(path), head, text(length, 0)).await;
        }
        let forms = start(&store, vec![key("/both")]);
        in_time(forms.queue().is_done()).await;
        drop(forms);
        store.close().await;
        assert_eq!(open(&dir).1, [key("/needed")]);
    }

    /// The name and the nice value of the thread with this directory under
    /// `/proc`, or `None` when it is gone.
    fn thread(dir: &Path) -> Option<(String, i32)> {
        let stat = fs::read_to_string(dir.join("stat")).ok()?;
        let (start, fields) = stat.rsplit_once(") ")?;
        let (_, name) = start.split_once(" (")?;
        Some((name.to_owned(), fields.split(' ').nth(16)?.parse().ok()?))
    }

    /// The nice values of the threads of this process that have this name.
    fn nice_values(name: &str) -> Vec<i32> {
        let dirs = fs::read_dir("/proc/self/task").unwrap();
        let threads = dirs.filter_map(|dir| thread(&dir.ok()?.path()));
        let named = threads.filter(|(other, _)| other == name);
        named.map(|(_, nice)| nice).collect()
    }

    #[tokio::test]
    async fn only_the_thread_that_compresses_has_the_lowest_priority() {
        let dir = TempDir::new().unwrap();
        let (store, _) = open(&dir);
        put(&store, &key("/"), head(), text(100_000, 0)).await;
        let forms = start(&store, vec![key("/")]);
        let release = forms.queue().hold_job().await;
        // That of this test is among them, and has compressed a part. One of
        // another test may have just started, so they are looked at again.
        in_time(async {
            loop {
                let values = nice_values("forebay-forms");
                assert!(!values.is_empty(), "no thread has the name");
                if values.iter().all(|&nice| nice == 19) {
                    break;
                }
                yield_now().await;
            }
        })
        .await;
        drop(release);
        in_time(forms.queue().is_done()).await;
        let (_, own) = thread(Path::new("/proc/thread-self")).unwrap();
        let of_files = nice_values("tokio-rt-worker");
        assert!(!of_files.is_empty(), "the runtime has no thread for files");
        assert!(of_files.iter().all(|&nice| nice == own), "{of_files:?}");
    }

    #[tokio::test]
    async fn a_form_that_cannot_be_made_is_logged_and_the_job_goes_on() {
        let log = Arc::new(Mutex::new(Vec::new()));
        let writer = {
            let log = log.clone();
            move || Log(log.clone())
        };
        let subscriber = tracing_subscriber::fmt().with_writer(writer).finish();
        let _logged = subscriber::set_default(subscriber);
        let dir = TempDir::new().unwrap();
        let (store, _) = open(&dir);
        for path in ["/a?query", "/b", "/c"] {
            put(&store, &key(path), head(), text(1000, 0)).await;
        }
        let (tmp, gone) = (dir.path().join("tmp"), dir.path().join("gone"));
        fs::rename(&tmp, &gone).unwrap();
        let forms = start(&store, vec![key("/a?query")]);
        in_time(forms.queue().is_done()).await;
        fs::rename(&gone, &tmp).unwrap();
        add(&forms.queue(), &store, &key("/b")).await;
        in_time(forms.queue().is_done()).await;
        let object = read(&store, &key("/a?query")).await;
        assert_eq!(codings(&object), [Coding::Identity]);
        check_forms(&store, &key("/b"), &head(), &text(1000, 0)).await;
        let forms = start(&store, vec![key("/a?query"), key("/b"), key("/c")]);
        in_time(forms.queue().is_done()).await;

        // The thread that compresses panics.
        let parts = [&text(64 << 10, 0)[..], PANIC].concat();
        put(&store, &key("/panic"), head(), parts.into()).await;
        put(&store, &key("/d"), head(), text(1000, 0)).await;
        for path in ["/panic", "/d"] {
            add(&forms.queue(), &store, &key(path)).await;
        }
        in_time(forms.queue().is_done()).await;
        let object = read(&store, &key("/panic")).await;
        assert_eq!(codings(&object), [Coding::Identity]);
        check_forms(&store, &key("/d"), &head(), &text(1000, 0)).await;
        assert_eq!(tmp_files(dir.path()), 0);

        let log = String::from_utf8(log.lock().unwrap().clone()).unwrap();
        let lines: Vec<_> = log
            .lines()
            .filter_map(|line| line.split_once("forebay::forms: "))
            .map(|(_, line)| line)
            .collect();
        assert_eq!(
            lines,
            [
                "cannot make the Brotli form of www.example.com/a: No such file or \
                 directory (os error 2)",
                "made the Brotli forms that were missing objects=0",
                "made the Brotli forms that were missing objects=2",
                "cannot make the Brotli form of www.example.com/panic: the thread that \
                 compresses is gone",
            ]
        );
    }

    struct Log(Arc<Mutex<Vec<u8>>>);

    impl Write for Log {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().write(bytes)
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
}
