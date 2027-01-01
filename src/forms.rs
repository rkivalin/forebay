//! The forms that the origin did not send, and the jobs that make them.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque},
    fmt,
    io::{self, BufRead, Read},
    panic::{self, AssertUnwindSafe},
    pin::pin,
    sync::{Arc, Mutex, MutexGuard, PoisonError, mpsc},
    thread,
};

use brotli::{BrotliDecompressStream, BrotliResult, BrotliState, enc::StandardAlloc};
use flate2::bufread::MultiGzDecoder;
use hyper::body::Bytes;
use tokio::{
    sync::{Notify, mpsc as replies},
    task::JoinHandle,
};

use crate::{
    Clock,
    encoder::{self, Encoders, Fault},
    metrics::FormCounts,
    policy::{self, Coding, Form, ObjectId},
    room::is_no_room,
    store::{Addition, FormWriter, Head, Reader, Store, is_logged},
};

/// The most that is decoded before it is handed on.
const MAX_PIECE_LENGTH: u64 = 64 << 10;

/// How many bodies that gave no form are remembered.
const MAX_REMEMBERED: usize = 10_000;

/// Which form an object with this head and these forms gets next from forebay,
/// by its coding, or `None` when it needs none.
pub fn next_form(head: &Head, forms: &[Form]) -> Option<Coding> {
    policy::decide_next_form(head.status, &head.headers, forms)
}

/// The objects that wait for a form. A clone is the same queue. A variant waits
/// apart from the others of its key.
///
/// The objects that lack their identity form and those that lack only the Brotli
/// form wait for a job each. Of each kind, those that a fetch or a request
/// [brings](Self::add) go first, in the order in which they came, and those that
/// a [start](Forms::start) found go after them.
#[derive(Clone, Default)]
pub struct Queue(Arc<Shared>);

#[derive(Default)]
struct Shared {
    waiting: Mutex<Waiting>,
    /// Told of each object that is added to wait for its identity form.
    added_for_identity: Notify,
    /// The same for the Brotli form.
    added_for_brotli: Notify,
    /// Told when no object waits and no form is made.
    done: Notify,
    counts: FormCounts,
    #[cfg(test)]
    holds: Mutex<BTreeMap<Group, tests::Hold>>,
}

#[derive(Default)]
struct Waiting {
    objects: BTreeMap<Place, Arc<ObjectId>>,
    /// The place of each of them.
    places: HashMap<Arc<ObjectId>, Place>,
    /// The number of the last place that was given.
    last_number: u64,
    /// The groups whose job makes a form.
    running: BTreeSet<Group>,
    /// How many forms of each group were made since a start that found some
    /// missing, until none is missing any more.
    made: Option<BTreeMap<Group, u64>>,
    is_stopped: bool,
    failed: Bodies,
}

/// The place of an object in the queue. The least goes first.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Place {
    group: Group,
    side: Side,
    number: u64,
}

/// The objects that get the same form next.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum Group {
    Identity,
    Brotli,
}

impl Group {
    fn of(next: Coding) -> Self {
        match next {
            Coding::Identity => Self::Identity,
            Coding::Gzip | Coding::Brotli => Self::Brotli,
        }
    }
}

impl fmt::Display for Group {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Identity => "identity",
            Self::Brotli => "Brotli",
        })
    }
}

/// Who had an object queued.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Side {
    /// A fetch or a request.
    Brought,
    /// A start.
    Found,
}

impl Waiting {
    /// Adds an object, unless the jobs are stopped. One that waits already moves only
    /// where its group or its side becomes an earlier one.
    fn add(&mut self, new: &ObjectId, mut group: Group, mut side: Side) {
        if self.is_stopped {
            return;
        }
        let old = self.places.get(new).copied();
        if let Some(old) = old {
            group = group.min(old.group);
            side = side.min(old.side);
            if (group, side) == (old.group, old.side) {
                return;
            }
        }
        let object = old.and_then(|old| self.objects.remove(&old));
        let object = object.unwrap_or_else(|| Arc::new(new.clone()));
        self.last_number += 1;
        let place = Place {
            group,
            side,
            number: self.last_number,
        };
        self.places.insert(object.clone(), place);
        self.objects.insert(place, object);
    }

    fn is_done(&self) -> bool {
        self.objects.is_empty() && self.running.is_empty()
    }

    /// The first place of this group.
    fn first(&self, group: Group) -> Option<Place> {
        let least = Place {
            group,
            side: Side::Brought,
            number: 0,
        };
        let (&first, _) = self.objects.range(least..).next()?;
        (first.group == group).then_some(first)
    }
}

/// The numbers of the last bodies that gave no form, each with the group of that
/// form.
struct Bodies {
    numbers: HashSet<(u64, Group)>,
    /// The same, from the oldest on.
    order: VecDeque<(u64, Group)>,
    /// How many are remembered.
    most: usize,
}

impl Default for Bodies {
    fn default() -> Self {
        Self {
            numbers: HashSet::new(),
            order: VecDeque::new(),
            most: MAX_REMEMBERED,
        }
    }
}

impl Bodies {
    fn add(&mut self, number: u64, group: Group) {
        if self.numbers.insert((number, group)) {
            self.order.push_back((number, group));
        }
        if self.order.len() > self.most
            && let Some(oldest) = self.order.pop_front()
        {
            self.numbers.remove(&oldest);
        }
    }

    fn has(&self, number: u64, group: Group) -> bool {
        self.numbers.contains(&(number, group))
    }
}

impl Queue {
    /// Adds an object that lacks a form that it is to have. It is for a fetch that
    /// has stored or refreshed the object, and for a request that no form of it
    /// answers. `object` reads the one that `id` names.
    ///
    /// It reads no file, and does nothing where the object is to have no form
    /// more, where one could not be made of its body before, where it waits already
    /// and once the jobs are stopped. The body is known by its
    /// [number](Reader::body_number). For an object without one, which the writer
    /// of its file gave, the job finds out and does nothing then.
    pub fn add(&self, id: &ObjectId, object: &Reader) {
        let Some(next) = next_form(object.head(), &object.forms()) else {
            return;
        };
        let group = Group::of(next);
        let has_failed = |body| self.lock().failed.has(body, group);
        if object.body_number().is_some_and(has_failed) {
            return;
        }
        self.put(id, group, Side::Brought);
    }

    fn put(&self, id: &ObjectId, group: Group, side: Side) {
        self.lock().add(id, group, side);
        self.added(group).notify_one();
    }

    fn added(&self, group: Group) -> &Notify {
        match group {
            Group::Identity => &self.0.added_for_identity,
            Group::Brotli => &self.0.added_for_brotli,
        }
    }

    /// How many objects wait. One that gets a form now is not among them.
    pub fn count(&self) -> usize {
        self.lock().objects.len()
    }

    /// What the jobs have counted.
    pub fn counts(&self) -> &FormCounts {
        &self.0.counts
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

    /// The next object of a group, and who had it queued. Its form is made until
    /// [`finish`](Self::finish) is called.
    async fn next(&self, group: Group) -> (Side, Arc<ObjectId>) {
        loop {
            if let Some(next) = self.take(group) {
                return next;
            }
            self.added(group).notified().await;
        }
    }

    fn take(&self, group: Group) -> Option<(Side, Arc<ObjectId>)> {
        let mut waiting = self.lock();
        let place = waiting.first(group)?;
        let id = waiting.objects.remove(&place)?;
        waiting.places.remove(&id);
        waiting.running.insert(group);
        Some((place.side, id))
    }

    /// Says that the job of a group is through with the object that it took, and
    /// whether that got the form.
    fn finish(&self, group: Group, is_made: bool) {
        let mut waiting = self.lock();
        waiting.running.remove(&group);
        if is_made && let Some(made) = &mut waiting.made {
            *made.entry(group).or_default() += 1;
        }
        if !waiting.is_done() {
            return;
        }
        let made = waiting.made.take();
        drop(waiting);
        for (group, objects) in made.into_iter().flatten() {
            tracing::info!(objects, "made the {group} forms that were missing");
        }
        self.0.done.notify_waiters();
    }

    fn stop(&self) {
        *self.lock() = Waiting {
            is_stopped: true,
            ..Waiting::default()
        };
        self.0.done.notify_waiters();
    }

    fn lock(&self) -> MutexGuard<'_, Waiting> {
        let waiting = self.0.waiting.lock();
        waiting.unwrap_or_else(PoisonError::into_inner)
    }
}

/// The jobs that make the forms that the objects in the queue lack: one makes the
/// identity forms and one the Brotli forms, each one at a time. They are stopped
/// when this is dropped.
pub struct Forms {
    queue: Queue,
    jobs: [JoinHandle<()>; 2],
}

impl Forms {
    /// Starts the jobs, which add the forms to the objects of `store`, at the
    /// time that `clock` gives. `found` are the objects that a start has found and
    /// that need a form, each with the [next](next_form) one. `encoder` starts what
    /// compresses. It needs a tokio runtime.
    pub fn start(
        store: Store,
        clock: Clock,
        encoder: encoder::Start,
        found: Vec<(ObjectId, Coding)>,
    ) -> Self {
        let queue = Queue::default();
        for (id, next) in found {
            let group = Group::of(next);
            let mut waiting = queue.lock();
            waiting.add(&id, group, Side::Found);
            waiting.made.get_or_insert_default().insert(group, 0);
        }
        let workers = [
            Worker::Decoder(FormsThread::default()),
            Worker::Encoder(Box::new(Encoders::new(encoder))),
        ];
        let jobs = workers.map(|worker| {
            let job = Job {
                worker,
                queue: queue.clone(),
                store: store.clone(),
                clock: clock.clone(),
            };
            tokio::spawn(job.run())
        });
        Self { queue, jobs }
    }

    /// Where a fetch and a request add what they bring.
    pub fn queue(&self) -> Queue {
        self.queue.clone()
    }

    /// Abandons the forms that are made, and makes no other. This does not wait:
    /// the thread that decodes ends when it is through with what it was given, and
    /// the process that compresses is killed. The files of a form are removed
    /// unless the program ends before. Only a file that is complete may still get
    /// the name of its object.
    pub fn stop(&self) {
        self.queue.stop();
        for job in &self.jobs {
            job.abort();
        }
    }
}

impl Drop for Forms {
    fn drop(&mut self) {
        self.stop();
    }
}

/// Makes the forms of one group.
struct Job {
    worker: Worker,
    queue: Queue,
    store: Store,
    clock: Clock,
}

/// What makes the forms of a group.
enum Worker {
    Decoder(FormsThread),
    Encoder(Box<Encoders>),
}

impl Worker {
    fn group(&self) -> Group {
        match self {
            Self::Decoder(_) => Group::Identity,
            Self::Encoder(_) => Group::Brotli,
        }
    }
}

/// Why a form was not made.
struct Failure {
    error: io::Error,
    /// Whether it is the body that gives no form.
    is_of_body: bool,
}

impl From<io::Error> for Failure {
    fn from(error: io::Error) -> Self {
        Self {
            error,
            is_of_body: false,
        }
    }
}

impl Job {
    async fn run(mut self) {
        let group = self.worker.group();
        loop {
            let (side, id) = self.next().await;
            let made = self.make_form(&id, side).await;
            let counts = self.queue.counts();
            match &made {
                Ok(false) => {}
                Ok(true) => match group {
                    Group::Identity => counts.identity.add(1),
                    Group::Brotli => counts.brotli.add(1),
                },
                Err(error) => {
                    counts.failed.add(1);
                    if !is_logged(error) && !is_no_room(error) {
                        tracing::warn!(
                            "cannot make the {group} form of {}: {error}",
                            id.key.without_query()
                        );
                    }
                }
            }
            self.queue.finish(group, made.unwrap_or_default());
        }
    }

    /// The next object for this job. Until there is one it ends a process that has
    /// waited too long.
    async fn next(&mut self) -> (Side, Arc<ObjectId>) {
        let group = self.worker.group();
        let Worker::Encoder(encoders) = &mut self.worker else {
            return self.queue.next(group).await;
        };
        loop {
            encoders.may_start().await;
            tokio::select! {
                next = self.queue.next(group) => return next,
                () = encoders.is_over() => encoders.end_idle().await,
            }
        }
    }

    /// Adds the form of the group to an object, which was taken from this side of
    /// the queue, and says whether the object got it. One that needs another form
    /// by now, or one more, goes back into the queue.
    async fn make_form(&mut self, id: &ObjectId, side: Side) -> io::Result<bool> {
        let Some(object) = self.store.read(id).await? else {
            return Ok(false);
        };
        let Some(body) = object.body_number() else {
            return Ok(false);
        };
        let Some(coding) = next_form(object.head(), &object.forms()) else {
            return Ok(false);
        };
        let group = Group::of(coding);
        if group != self.worker.group() {
            self.queue.put(id, group, side);
            return Ok(false);
        }
        if self.queue.lock().failed.has(body, group) {
            return Ok(false);
        }
        let form = match self.write_form(id, &object, coding).await {
            Ok(form) => form,
            Err(failure) => {
                if failure.is_of_body {
                    self.queue.lock().failed.add(body, group);
                }
                return Err(failure.error);
            }
        };
        let mut forms = object.forms();
        forms.push(Form {
            coding,
            length: Some(form.length()),
        });
        let now = (self.clock)();
        let is_wanted = |head: &Head| policy::may_have_made(head.status, &head.headers, coding);
        let added = self.store.add_form(id, body, form, now, is_wanted).await?;
        if added != Addition::Added {
            return Ok(false);
        }
        if let Some(next) = next_form(object.head(), &forms) {
            self.queue.put(id, Group::of(next), side);
        }
        Ok(true)
    }

    /// Writes the form with this coding: the identity form from the origin's, and
    /// a Brotli form from the identity form.
    async fn write_form(
        &mut self,
        id: &ObjectId,
        object: &Reader,
        coding: Coding,
    ) -> Result<FormWriter, Failure> {
        let is_identity = coding == Coding::Identity;
        let from = match object.forms().first() {
            Some(first) if is_identity => first.coding,
            _ => Coding::Identity,
        };
        let body = object.of_form(from);
        let body = body.ok_or_else(|| io::Error::other("the object lacks its source"))?;
        let length = body.body_length().unwrap_or_default();
        let mut source = Source {
            body,
            #[cfg(test)]
            queue: self.queue.clone(),
            #[cfg(test)]
            group: self.worker.group(),
        };
        let mut form = self.store.write_form(coding, id, object.size()).await?;
        if is_identity && length == 0 {
            return Ok(form);
        }
        match &mut self.worker {
            Worker::Decoder(thread) => {
                let largest_body = policy::largest_body(self.store.size());
                let most = policy::longest_made_identity(largest_body);
                let maker =
                    thread.start("decodes", move |body, form| decode(from, most, body, form))?;
                decode_with(maker, &mut source, &mut form).await?;
            }
            Worker::Encoder(encoders) => {
                compress_with(encoders, length, &mut source, &mut form).await?;
            }
        }
        Ok(form)
    }
}

/// The body that a job makes a form from.
struct Source {
    body: Reader,
    #[cfg(test)]
    queue: Queue,
    #[cfg(test)]
    group: Group,
}

impl Source {
    async fn part(&mut self) -> io::Result<Option<Bytes>> {
        #[cfg(test)]
        self.queue.wait_while_held(self.group).await;
        self.body.part().await
    }
}

/// Writes what a thread decodes the body of `source` to.
async fn decode_with(
    mut maker: Maker,
    source: &mut Source,
    form: &mut FormWriter,
) -> Result<(), Failure> {
    loop {
        match maker.reply().await {
            Ok(Reply::Ask) => maker.give(source.part().await?),
            Ok(Reply::Piece(piece)) => form.write(piece).await?,
            Ok(Reply::End) => return Ok(()),
            Err(error) => {
                return Err(Failure {
                    error,
                    is_of_body: true,
                });
            }
        }
    }
}

/// Writes what a process compresses the body of `source`, which has this length,
/// to. The process stays for the next form only after one that it has made.
async fn compress_with(
    encoders: &mut Encoders,
    length: u64,
    source: &mut Source,
    form: &mut FormWriter,
) -> Result<(), Failure> {
    let mut encoder = encoders.take()?;
    let mut compress = async || -> Result<(), Fault> {
        encoder.begin(length).await?;
        loop {
            match encoder.reply().await? {
                encoder::Reply::Ask => encoder.give(source.part().await?).await?,
                encoder::Reply::Piece(piece) => form.write(piece).await?,
                encoder::Reply::End => return Ok(()),
            }
        }
    };
    let Err(fault) = compress().await else {
        encoders.keep(encoder);
        return Ok(());
    };
    let (error, is_of_body) = encoders.give_up(encoder, fault).await;
    Err(Failure { error, is_of_body })
}

/// The thread that decodes, one form after the other. It does nothing else, and
/// has the lowest priority.
///
/// The work on files is left to the runtime, which starts a thread for it from
/// the one that asks, and that would have the low priority too. The thread
/// starts with the first form. It goes on after a panic, and ends once this is
/// dropped.
///
/// With one thread for all of them, what glibc keeps of the memory that they
/// free is in one of its arenas and not in many, and a form that is abandoned
/// ends before the next one begins.
#[derive(Default)]
struct FormsThread {
    /// Where it takes the next form from, or `None` before it is started.
    forms: Option<mpsc::Sender<Work>>,
}

/// All that a [`FormsThread`] does for one form.
type Work = Box<dyn FnOnce() + Send>;

impl FormsThread {
    /// Has the thread make a form, once it is through with the one before.
    /// `make` reads the body and hands on the pieces of the form. `work` is what
    /// it does, for the error of a panic.
    fn start(
        &mut self,
        work: &'static str,
        make: impl FnOnce(Body, &Pieces) -> io::Result<()> + Send + 'static,
    ) -> io::Result<Maker> {
        let forms = match &self.forms {
            Some(forms) => forms,
            None => self.forms.insert(Self::spawn()?),
        };
        let (parts, given) = mpsc::sync_channel(1);
        let (sender, replies) = replies::channel(1);
        // The thread is there as long as `forms` is.
        let _ = forms.send(Box::new(move || {
            let pieces = Pieces(sender.clone());
            let body = Body {
                asks: sender.clone(),
                given,
                part: Bytes::new(),
                is_ended: false,
            };
            let ended = make(body, &pieces).map(|()| Reply::End);
            let _ = sender.blocking_send(ended);
        }));
        Ok(Maker {
            work,
            parts,
            replies,
        })
    }

    fn spawn() -> io::Result<mpsc::Sender<Work>> {
        let (forms, given) = mpsc::channel::<Work>();
        let thread = thread::Builder::new().name("forebay-forms".to_owned());
        thread.spawn(move || {
            if let Err(error) = encoder::lower_priority() {
                tracing::warn!("cannot lower the priority of the thread that decodes: {error}");
            }
            for make in given {
                // The end of the replies tells of a panic.
                let _ = panic::catch_unwind(AssertUnwindSafe(make));
            }
        })?;
        Ok(forms)
    }
}

/// One form that a [`FormsThread`] makes. Dropped before the end, this has the
/// thread give up the form with the next part or piece. A panic there is an
/// error of the next reply.
struct Maker {
    /// What the thread does, for the error that says that it panicked.
    work: &'static str,
    /// The parts of the body that the form is made from, and `None` after the
    /// last. Each is the answer to an [`Ask`](Reply::Ask), so there is never more
    /// than one.
    parts: mpsc::SyncSender<Option<Bytes>>,
    /// There is room for one, and the thread waits for that.
    replies: replies::Receiver<io::Result<Reply>>,
}

/// What the thread of a [`Maker`] says.
enum Reply {
    /// It needs the next part of the body.
    Ask,
    /// The next piece of the form.
    Piece(Bytes),
    /// The form is made.
    End,
}

impl Maker {
    /// The next thing that the thread says, or why it makes no form.
    async fn reply(&mut self) -> io::Result<Reply> {
        self.replies.recv().await.unwrap_or_else(|| {
            let why = format!("the thread that {} panicked", self.work);
            Err(io::Error::other(why))
        })
    }

    /// Gives the next part of the body, or `None` at its end.
    fn give(&self, part: Option<Bytes>) {
        // When the thread has given the form up, it does not reply either.
        let _ = self.parts.send(part);
    }
}

/// The error of a form that no one waits for any more.
fn is_dropped() -> io::Error {
    io::Error::other("the form is abandoned")
}

/// Takes the pieces of a form, on the thread that makes it.
struct Pieces(replies::Sender<io::Result<Reply>>);

impl Pieces {
    /// Hands on the next piece, and waits until there is room for it.
    fn give(&self, piece: Vec<u8>) -> io::Result<()> {
        let sent = self.0.blocking_send(Ok(Reply::Piece(piece.into())));
        sent.map_err(|_| is_dropped())
    }
}

/// The body that a form is made from, on the thread that makes it.
struct Body {
    asks: replies::Sender<io::Result<Reply>>,
    given: mpsc::Receiver<Option<Bytes>>,
    /// What is left of the last part.
    part: Bytes,
    is_ended: bool,
}

impl Body {
    /// Asks for the next part and waits for it. After the last this is `None`.
    fn next(&mut self) -> io::Result<Option<Bytes>> {
        if self.is_ended {
            return Ok(None);
        }
        let asked = self.asks.blocking_send(Ok(Reply::Ask));
        asked.map_err(|_| is_dropped())?;
        let part = self.given.recv().map_err(|_| is_dropped())?;
        #[cfg(test)]
        assert_ne!(part.as_deref(), Some(tests::PANIC));
        self.is_ended = part.is_none();
        Ok(part)
    }
}

impl BufRead for Body {
    fn fill_buf(&mut self) -> io::Result<&[u8]> {
        while self.part.is_empty()
            && let Some(part) = self.next()?
        {
            self.part = part;
        }
        Ok(&self.part)
    }

    fn consume(&mut self, amount: usize) {
        drop(self.part.split_to(amount));
    }
}

impl Read for Body {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        let length = self.fill_buf()?.read(buffer)?;
        self.consume(length);
        Ok(length)
    }
}

/// Decodes a body with this coding. It is an error when that cannot be decoded
/// to its end, when anything comes after the end, and when it has more than
/// `most` bytes then, of which no more than those are handed on.
fn decode(coding: Coding, most: u64, body: Body, form: &Pieces) -> io::Result<()> {
    // The drop of either frees memory and does nothing else. That of a decoder
    // which is written to decodes on, which would end the process after a panic.
    let (name, mut decoder): (_, Box<dyn Read>) = match coding {
        Coding::Gzip => ("gzip", Box::new(MultiGzDecoder::new(body))),
        Coding::Brotli => ("Brotli", Box::new(BrotliDecoder::new(body))),
        Coding::Identity => ("identity", Box::new(body)),
    };
    let mut left = most;
    loop {
        // When none is left, one byte tells whether there are more.
        let length = left.clamp(1, MAX_PIECE_LENGTH);
        let mut piece = Vec::with_capacity(length as usize);
        let decoded = (&mut decoder).take(length).read_to_end(&mut piece);
        decoded.map_err(|error| {
            io::Error::other(format!("its {name} body cannot be decoded: {error}"))
        })?;
        if piece.is_empty() {
            return Ok(());
        }
        let Some(rest) = left.checked_sub(piece.len() as u64) else {
            return Err(io::Error::other(format!(
                "its {name} body has more than {most} bytes when it is decoded"
            )));
        };
        left = rest;
        form.give(piece)?;
    }
}

/// Reads what a Brotli stream decodes to. It is an error when the stream has a
/// larger window than the 16 MiB of RFC 7932, and when bytes come after its end.
struct BrotliDecoder {
    body: Body,
    state: BrotliState<StandardAlloc, StandardAlloc, StandardAlloc>,
}

impl BrotliDecoder {
    fn new(body: Body) -> Self {
        let alloc = StandardAlloc::default;
        Self {
            body,
            // Any other constructor lets a stream ask for a window of 1 GiB.
            state: BrotliState::new_strict(alloc(), alloc(), alloc()),
        }
    }
}

impl Read for BrotliDecoder {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if buffer.is_empty() {
            return Ok(0);
        }
        loop {
            let part = self.body.fill_buf()?;
            let is_ended = part.is_empty();
            let (mut left, mut position) = (part.len(), 0);
            let (mut room, mut length) = (buffer.len(), 0);
            let result = BrotliDecompressStream(
                &mut left,
                &mut position,
                part,
                &mut room,
                &mut length,
                buffer,
                &mut 0,
                &mut self.state,
            );
            self.body.consume(position);
            if length > 0 {
                return Ok(length);
            }
            return Err(io::Error::other(match result {
                BrotliResult::ResultSuccess if self.body.fill_buf()?.is_empty() => return Ok(0),
                BrotliResult::ResultSuccess => "bytes come after its end",
                BrotliResult::NeedsMoreInput if !is_ended => continue,
                BrotliResult::NeedsMoreInput => "it is cut short",
                BrotliResult::NeedsMoreOutput | BrotliResult::ResultFailure => "it is damaged",
            }));
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::BTreeMap,
        fs,
        io::{PipeReader, PipeWriter, Read, Write},
        iter,
        os::unix::fs::MetadataExt,
        path::{Path, PathBuf},
        sync::atomic::{AtomicUsize, Ordering},
        thread::ThreadId,
        time::{Duration, SystemTime, UNIX_EPOCH},
    };

    use brotli::{CompressorWriter, enc::BrotliEncoderParams};
    use flate2::{Compress, Compression, FlushCompress, GzBuilder};
    use hyper::{
        HeaderMap, StatusCode,
        header::{
            ACCEPT_ENCODING, CACHE_CONTROL, CONTENT_ENCODING, CONTENT_TYPE, ETAG, HeaderName,
            HeaderValue, ORIGIN, VARY,
        },
    };
    use tempfile::TempDir;
    use tokio::{
        process::Child,
        runtime::Handle,
        sync::oneshot,
        task::yield_now,
        time::{self, Instant, timeout},
    };
    use tracing::subscriber::{self, DefaultGuard};

    use crate::{
        encoder::tests::{frame, start_thread},
        fetch::Answering,
        index::QuotaGroup,
        policy::{Key, Names, Times},
        store::Refresh,
    };

    use super::*;

    const NOW: SystemTime = UNIX_EPOCH;

    pub(super) use crate::encoder::tests::PANIC;

    impl Queue {
        /// The objects that wait, in their order.
        pub fn waiting(&self) -> Vec<ObjectId> {
            let waiting = self.lock();
            waiting.objects.values().map(|id| (**id).clone()).collect()
        }

        /// Returns when no object waits for its identity form and none gets it.
        async fn has_identity_forms(&self) {
            let is_done = || {
                let waiting = self.lock();
                let is_running = waiting.running.contains(&Group::Identity);
                !is_running && waiting.first(Group::Identity).is_none()
            };
            while !is_done() {
                yield_now().await;
            }
        }

        /// Called when the job of a group is asked for a part of a body or for its
        /// end. Returns at once, unless a test holds the job there.
        pub(super) async fn wait_while_held(&self, group: Group) {
            let hold = {
                let mut holds = self.0.holds.lock().unwrap();
                match holds.get_mut(&group) {
                    Some(Hold { asks: 1, .. }) => holds.remove(&group),
                    Some(hold) => {
                        hold.asks -= 1;
                        None
                    }
                    None => None,
                }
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

        /// Has the job of a group wait once the first part of a body is compressed
        /// or decoded, and returns when it does, with what holds it until that is
        /// dropped.
        async fn hold_job(&self, group: Group) -> oneshot::Sender<()> {
            self.hold_job_after(1, group).await
        }

        /// The same after so many parts.
        async fn hold_job_after(&self, parts: usize, group: Group) -> oneshot::Sender<()> {
            let (reached, is_reached) = oneshot::channel();
            let (release, released) = oneshot::channel();
            let hold = Hold {
                asks: parts + 1,
                reached,
                released,
            };
            self.0.holds.lock().unwrap().insert(group, hold);
            in_time(is_reached).await.unwrap();
            release
        }
    }

    pub(super) struct Hold {
        /// How often the job is still asked, with the time that is held.
        asks: usize,
        reached: oneshot::Sender<()>,
        released: oneshot::Receiver<()>,
    }

    /// What `future` gives. The test fails when that takes a minute.
    async fn in_time<F: Future>(future: F) -> F::Output {
        let given = timeout(Duration::from_secs(60), future).await;
        given.expect("it comes in time")
    }

    fn open(dir: &TempDir) -> (Store, Vec<(ObjectId, Coding)>) {
        open_sized(dir, u64::MAX)
    }

    fn open_sized(dir: &TempDir, size: u64) -> (Store, Vec<(ObjectId, Coding)>) {
        let coding = |head: &Head| Coding::of_body(&head.headers);
        let opened = Store::open(dir.path(), size, NOW, &[], |_| None, coding, next_form);
        opened.unwrap()
    }

    /// Starts the job with these objects, as if a start had found that they
    /// lack only the Brotli form.
    fn start(store: &Store, found: Vec<ObjectId>) -> Forms {
        let found = found.into_iter().map(|id| (id, Coding::Brotli));
        start_with(store, found.collect())
    }

    fn start_with(store: &Store, found: Vec<(ObjectId, Coding)>) -> Forms {
        Forms::start(
            store.clone(),
            Arc::new(|| NOW),
            Arc::new(start_thread),
            found,
        )
    }

    /// Starts the jobs without an object, and with this in place of the process
    /// that compresses.
    fn start_encoding_with(
        store: &Store,
        encoder: impl Fn(PipeReader, PipeWriter) -> io::Result<Option<Child>> + Send + Sync + 'static,
    ) -> Forms {
        Forms::start(
            store.clone(),
            Arc::new(|| NOW),
            Arc::new(encoder),
            Vec::new(),
        )
    }

    /// The object without names of the key with this path.
    fn id(path: &str) -> ObjectId {
        ObjectId::without_names(Key::new("www.example.com", path))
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

    /// Stores an object. The coding of its body is the one that its head says.
    async fn put(store: &Store, id: &ObjectId, head: Head, body: Bytes) {
        let coding = Coding::of_body(&head.headers).unwrap();
        let mut writer = store.write(id, head, coding).await.unwrap();
        writer.write(body).await.unwrap();
        writer.end(NOW, QuotaGroup::default).await.unwrap();
    }

    /// Gives an object another head, as a 304 does. Gives the reader that its fetch
    /// has.
    async fn refresh(store: &Store, id: &ObjectId, head: Head) -> Reader {
        let object = read(store, id).await;
        refresh_from(store, id, head, &object).await
    }

    /// The same for a fetch that has read the object before.
    async fn refresh_from(store: &Store, id: &ObjectId, head: Head, object: &Reader) -> Reader {
        let kept = |forms: &[Form]| policy::decide_kept_forms(head.status, &head.headers, forms);
        let refreshed = store
            .refresh(id, object, &head, kept, NOW, QuotaGroup::default)
            .await;
        match refreshed.unwrap() {
            Refresh::Done(refreshed) => refreshed,
            Refresh::NeedsCopy(refreshed) => {
                let copied =
                    store.refresh_by_copy(id, object, &head, kept, NOW, QuotaGroup::default);
                copied.await.unwrap();
                refreshed
            }
            Refresh::OtherBody => panic!("the object has another body"),
        }
    }

    /// Adds an object to the queue as a fetch does.
    async fn add(queue: &Queue, store: &Store, id: &ObjectId) {
        queue.add(id, &read(store, id).await);
    }

    async fn read(store: &Store, id: &ObjectId) -> Reader {
        store.read(id).await.unwrap().unwrap()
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

    /// Checks that an object has this head, this body and a
    /// Brotli form of it.
    async fn check_forms(store: &Store, id: &ObjectId, head: &Head, expected: &[u8]) {
        let object = read(store, id).await;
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

    #[tokio::test]
    async fn a_form_that_grows_by_more_than_a_frame_at_once_is_whole() {
        let dir = TempDir::new().unwrap();
        let (store, _) = open(&dir);
        let forms = start(&store, Vec::new());
        let noise = noise(300_000);
        put(&store, &id("/"), head(), noise.clone().into()).await;
        add(&forms.queue(), &store, &id("/")).await;
        in_time(forms.queue().is_done()).await;
        let brotli = form_of(&store, &id("/"), Coding::Brotli).await;
        let mut decoded = Vec::new();
        let mut decoder = brotli::Decompressor::new(&brotli[..], 4096);
        decoder.read_to_end(&mut decoded).unwrap();
        assert!(decoded == noise, "the Brotli form is of another body");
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
            put(&store, &id("/"), head(), text(length, 0)).await;
            add(&forms.queue(), &store, &id("/")).await;
            in_time(forms.queue().is_done()).await;
            check_forms(&store, &id("/"), &head(), &text(length, 0)).await;
            assert_eq!(tmp_files(dir.path()), 0);
        }
    }

    #[tokio::test]
    async fn a_form_that_is_written_before_the_body_ends_is_whole() {
        let dir = TempDir::new().unwrap();
        let (store, _) = open(&dir);
        // 137 parts and a bit.
        let text = Bytes::from(vec![b'a'; 9_000_000]);
        put(&store, &id("/"), head(), text.clone()).await;
        let forms = start(&store, vec![id("/")]);
        let release = forms.queue().hold_job_after(137, Group::Brotli).await;
        let files = fs::read_dir(dir.path().join("tmp")).unwrap();
        let lengths = files.map(|file| file.unwrap().metadata().unwrap().len());
        assert!(
            lengths.sum::<u64>() > 0,
            "nothing is written before the end"
        );
        drop(release);
        in_time(forms.queue().is_done()).await;
        check_forms(&store, &id("/"), &head(), &text).await;
    }

    #[tokio::test]
    async fn room_for_a_form_is_made_at_the_time_of_the_clock() {
        let dir = TempDir::new().unwrap();
        let (store, _) = open(&dir);
        put(&store, &id("/"), head(), text(100_000, 0)).await;
        // At the time of the clock none is past its keep time, and the one that
        // was used longest ago goes. Later the other would.
        let far = NOW + Duration::from_secs(1 << 33);
        for (path, keep) in [("/old", far), ("/new", head().times.keep)] {
            let mut head = head_with(CONTENT_TYPE, "image/png");
            head.times.keep = keep;
            put(&store, &id(path), head, text(100_000, 0)).await;
        }
        let files = object_files(dir.path()).into_keys();
        let size = files.map(|file| fs::metadata(file).unwrap().len()).sum();
        store.close().await;

        let (store, found) = open_sized(&dir, size);
        for (path, used) in [("/old", 1), ("/new", 2), ("/", 3)] {
            store.mark_used(
                &id(path),
                NOW + Duration::from_secs(used),
                QuotaGroup::default(),
            );
        }
        let forms = start_with(&store, found);
        in_time(forms.queue().is_done()).await;
        // The room is made after the form is added.
        store.close().await;
        let is_there = |path| store.state(&id(path)).is_some();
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
            put(&store, &id(path), head, text(length, 0)).await;
        }
        let forms = start(&store, vec![id("/both")]);
        in_time(forms.queue().is_done()).await;
        check_forms(&store, &id("/both"), &head(), &text(1000, 0)).await;

        let before = object_files(dir.path());
        let paths = ["/small", "/image", "/fixed", "/gone", "/both"];
        for path in paths {
            add(&forms.queue(), &store, &id(path)).await;
            assert_eq!(forms.queue().waiting(), [], "{path}");
        }
        // The job finds out by itself too, and that one has no object.
        let found = paths.into_iter().chain(["/absent"]).map(id);
        let forms = start(&store, found.collect());
        in_time(forms.queue().is_done()).await;
        assert_eq!(object_files(dir.path()), before);
        assert_eq!(tmp_files(dir.path()), 0);
    }

    #[tokio::test]
    async fn what_a_fetch_brings_goes_before_what_a_start_found_and_each_key_waits_once() {
        let dir = TempDir::new().unwrap();
        let (store, _) = open(&dir);
        put(&store, &id("/"), head(), text(1000, 0)).await;
        let object = read(&store, &id("/")).await;
        let forms = start(&store, ["/a", "/b", "/c"].map(id).to_vec());
        let queue = forms.queue();
        // The job does not run before this waits for something.
        for path in ["/d", "/b", "/e", "/d", "/b"] {
            queue.add(&id(path), &object);
        }
        assert_eq!(queue.waiting(), ["/d", "/b", "/e", "/a", "/c"].map(id));
        let taken: Vec<_> = iter::from_fn(|| queue.take(Group::Brotli))
            .map(|(_, id)| id)
            .collect();
        assert_eq!(taken, ["/d", "/b", "/e", "/a", "/c"].map(id).map(Arc::new));
        queue.add(&id("/d"), &object);
        assert_eq!(queue.waiting(), [id("/d")], "it does not wait any more");
    }

    /// The variant of the key `/` for this value of `Origin`.
    fn variant(value: &'static str) -> ObjectId {
        let vary = HeaderMap::from_iter([(VARY, HeaderValue::from_static("origin"))]);
        let request = HeaderMap::from_iter([(ORIGIN, HeaderValue::from_static(value))]);
        let names = Names::of_vary(&vary).unwrap();
        ObjectId::of_request(id("/").key, &names, &request)
    }

    #[tokio::test]
    async fn the_variants_of_a_key_wait_side_by_side_and_each_gets_its_forms() {
        let dir = TempDir::new().unwrap();
        let (store, _) = open(&dir);
        let variants = ["https://a.example", "https://b.example"].map(variant);
        let coded = |seed| gzip(&text(1000, seed));
        let queue = Queue::default();
        for (seed, id) in variants.iter().enumerate() {
            put_coded(&store, id, Coding::Gzip, &coded(seed)).await;
            add(&queue, &store, id).await;
        }
        assert_eq!(queue.waiting(), variants);
        store.close().await;

        let (store, found) = open(&dir);
        assert_eq!(found.len(), 2);
        let forms = start_with(&store, found);
        in_time(forms.queue().is_done()).await;
        for (seed, id) in variants.iter().enumerate() {
            let all = [Coding::Gzip, Coding::Identity, Coding::Brotli];
            assert_eq!(codings(&read(&store, id).await), all);
            assert!(form_of(&store, id, Coding::Identity).await == text(1000, seed));
        }
    }

    #[tokio::test]
    async fn a_response_that_replaces_the_object_meanwhile_gets_a_form_of_its_own() {
        let dir = TempDir::new().unwrap();
        let (store, _) = open(&dir);
        put(&store, &id("/"), head(), text(100_000, 0)).await;
        let forms = start(&store, Vec::new());
        let queue = forms.queue();
        add(&queue, &store, &id("/")).await;
        let release = queue.hold_job(Group::Brotli).await;
        assert_eq!(queue.waiting(), []);

        let (new, new_text) = (head_with(ETAG, "\"b\""), text(90_000, 5000));
        put(&store, &id("/"), new.clone(), new_text.clone()).await;
        add(&queue, &store, &id("/")).await;
        assert_eq!(queue.waiting(), [id("/")], "it waits again");
        drop(release);
        in_time(queue.is_done()).await;
        check_forms(&store, &id("/"), &new, &new_text).await;
        assert_eq!(tmp_files(dir.path()), 0);
    }

    #[tokio::test]
    async fn an_object_that_is_purged_meanwhile_stays_away() {
        let dir = TempDir::new().unwrap();
        let (store, _) = open(&dir);
        put(&store, &id("/"), head(), text(100_000, 0)).await;
        let forms = start(&store, vec![id("/")]);
        let release = forms.queue().hold_job(Group::Brotli).await;
        store.remove(&id("/")).await.unwrap();
        drop(release);
        in_time(forms.queue().is_done()).await;
        assert!(store.read(&id("/")).await.unwrap().is_none());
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
            put(&store, &id("/"), head(), text(100_000, 0)).await;
            let forms = start(&store, vec![id("/")]);
            let release = forms.queue().hold_job(Group::Brotli).await;
            // Not queued again, so that it is this form that the object gets.
            refresh(&store, &id("/"), new.clone()).await;
            drop(release);
            in_time(forms.queue().is_done()).await;
            if is_compressed {
                check_forms(&store, &id("/"), &new, &text(100_000, 0)).await;
            } else {
                let object = read(&store, &id("/")).await;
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
        put(&store, &id("/"), head(), text(100_000, 0)).await;
        put(&store, &id("/next"), head(), text(1000, 0)).await;
        let before = object_files(dir.path());
        let mut forms = start(&store, vec![id("/"), id("/next")]);
        let queue = forms.queue();
        let release = queue.hold_job(Group::Brotli).await;
        forms.stop();
        // Nothing of it is waited for: the job is still held.
        in_time(store.close()).await;
        in_time(queue.is_done()).await;
        add(&queue, &store, &id("/")).await;
        assert_eq!(queue.waiting(), [], "none is added after a stop");

        let (store, mut found) = open(&dir);
        found.sort_by(|(a, _), (b, _)| a.key.as_str().cmp(b.key.as_str()));
        assert_eq!(found, ["/", "/next"].map(|path| (id(path), Coding::Brotli)));
        for job in &mut forms.jobs {
            assert!(in_time(job).await.unwrap_err().is_cancelled());
        }
        assert!(release.is_closed(), "the job goes on");
        assert_eq!(object_files(dir.path()), before);
        assert!(body(read(&store, &id("/")).await).await == text(100_000, 0));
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
            put(&store, &id(path), head, text(length, 0)).await;
        }
        let forms = start(&store, vec![id("/both")]);
        in_time(forms.queue().is_done()).await;
        drop(forms);
        store.close().await;
        assert_eq!(open(&dir).1, [(id("/needed"), Coding::Brotli)]);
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
    async fn only_the_thread_that_decodes_has_the_lowest_priority() {
        let dir = TempDir::new().unwrap();
        let (store, _) = open(&dir);
        put_coded(&store, &id("/"), Coding::Gzip, &gzip(&text(1000, 0))).await;
        let forms = start(&store, Vec::new());
        add(&forms.queue(), &store, &id("/")).await;
        let release = forms.queue().hold_job(Group::Identity).await;
        // That of this test is among them, and has decoded a part. One of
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
        let (log, _logged) = log();
        let dir = TempDir::new().unwrap();
        let (store, _) = open(&dir);
        for path in ["/a?query", "/b", "/c"] {
            put(&store, &id(path), head(), text(1000, 0)).await;
        }
        let (tmp, gone) = (dir.path().join("tmp"), dir.path().join("gone"));
        fs::rename(&tmp, &gone).unwrap();
        let forms = start(&store, vec![id("/a?query")]);
        in_time(forms.queue().is_done()).await;
        fs::rename(&gone, &tmp).unwrap();
        add(&forms.queue(), &store, &id("/b")).await;
        in_time(forms.queue().is_done()).await;
        let object = read(&store, &id("/a?query")).await;
        assert_eq!(codings(&object), [Coding::Identity]);
        check_forms(&store, &id("/b"), &head(), &text(1000, 0)).await;
        let forms = start(&store, vec![id("/a?query"), id("/b"), id("/c")]);
        in_time(forms.queue().is_done()).await;

        // What compresses panics.
        let parts = [&text(64 << 10, 0)[..], PANIC].concat();
        put(&store, &id("/panic"), head(), parts.into()).await;
        put(&store, &id("/d"), head(), text(1000, 0)).await;
        for path in ["/panic", "/d"] {
            add(&forms.queue(), &store, &id(path)).await;
        }
        in_time(forms.queue().is_done()).await;
        let object = read(&store, &id("/panic")).await;
        assert_eq!(codings(&object), [Coding::Identity]);
        check_forms(&store, &id("/d"), &head(), &text(1000, 0)).await;
        assert_eq!(tmp_files(dir.path()), 0);

        assert_eq!(
            log.lines(),
            [
                "cannot make the Brotli form of www.example.com/a: No such file or \
                 directory (os error 2)",
                "made the Brotli forms that were missing objects=0",
                "made the Brotli forms that were missing objects=2",
                "cannot make the Brotli form of www.example.com/panic: the encoder failed",
            ]
        );
    }

    #[tokio::test]
    async fn a_read_that_the_store_has_logged_is_not_logged_again() {
        let (log, _logged) = log();
        let dir = TempDir::new().unwrap();
        let (store, _) = open(&dir);
        put(&store, &id("/"), head(), text(1 << 20, 0)).await;
        let forms = start(&store, vec![]);
        let queue = forms.queue();
        let hold = async {
            let held = queue.hold_job(Group::Brotli).await;
            let (file, _) = object_files(dir.path()).pop_first().unwrap();
            let file = fs::File::options().write(true).open(file).unwrap();
            file.set_len(file.metadata().unwrap().len() - 10).unwrap();
            drop(held);
        };
        let id = id("/");
        tokio::join!(hold, add(&queue, &store, &id));
        in_time(queue.is_done()).await;
        assert_eq!(queue.counts().failed.get(), 1);
        assert_eq!(log.lines(), [""; 0]);
    }

    const CODINGS: [Coding; 2] = [Coding::Gzip, Coding::Brotli];

    /// Bytes that no coding makes shorter.
    fn noise(length: usize) -> Vec<u8> {
        let mut state = 0x9e37_79b9_7f4a_7c15_u64;
        let bytes = iter::repeat_with(|| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        });
        bytes.take(length).collect()
    }

    fn gzip(body: &[u8]) -> Vec<u8> {
        gzip_with(GzBuilder::new(), body)
    }

    /// One gzip member with the header of this builder.
    fn gzip_with(header: GzBuilder, body: &[u8]) -> Vec<u8> {
        let mut encoder = header.write(Vec::new(), Compression::fast());
        encoder.write_all(body).unwrap();
        encoder.finish().unwrap()
    }

    fn brotli(body: &[u8]) -> Vec<u8> {
        let mut encoder = CompressorWriter::new(Vec::new(), 4096, 5, 22);
        encoder.write_all(body).unwrap();
        encoder.into_inner()
    }

    fn encode(coding: Coding, body: &[u8]) -> Vec<u8> {
        match coding {
            Coding::Identity => body.to_vec(),
            Coding::Gzip => gzip(body),
            Coding::Brotli => brotli(body),
        }
    }

    /// The same head for a body with this coding.
    fn in_coding(coding: Coding, mut head: Head) -> Head {
        if let Some(name) = coding.name() {
            let name = HeaderValue::from_static(name);
            head.headers.insert(CONTENT_ENCODING, name);
        }
        head
    }

    /// Stores an object of a type that forebay compresses, whose origin's form
    /// has this coding and these bytes.
    async fn put_coded(store: &Store, id: &ObjectId, coding: Coding, body: &[u8]) {
        let head = in_coding(coding, head());
        put(store, id, head, Bytes::copy_from_slice(body)).await;
    }

    /// Adds a form with these bytes to an object.
    async fn add_form(store: &Store, id: &ObjectId, coding: Coding, body: &[u8]) {
        let number = read(store, id).await.body_number().unwrap();
        let mut form = store.write_form(coding, id, 0).await.unwrap();
        form.write(Bytes::copy_from_slice(body)).await.unwrap();
        let added = store.add_form(id, number, form, NOW, |_| true).await;
        assert_eq!(added.unwrap(), Addition::Added);
    }

    /// The bytes of the form with this coding.
    async fn form_of(store: &Store, id: &ObjectId, coding: Coding) -> Vec<u8> {
        let object = read(store, id).await;
        body(object.of_form(coding).unwrap()).await
    }

    /// Returns when nothing is written any more. A file that is given up is
    /// removed in the background.
    async fn tmp_is_empty(dir: &TempDir) {
        in_time(async {
            while tmp_files(dir.path()) > 0 {
                yield_now().await;
            }
        })
        .await;
    }

    fn cannot_make(path: &str, why: &str) -> String {
        format!("cannot make the identity form of www.example.com{path}: {why}")
    }

    #[tokio::test]
    async fn a_body_with_a_coding_gets_its_identity_form_and_then_a_brotli_form() {
        for (coding, expected) in [
            (
                Coding::Gzip,
                &[Coding::Gzip, Coding::Identity, Coding::Brotli][..],
            ),
            (Coding::Brotli, &[Coding::Brotli, Coding::Identity]),
        ] {
            let dir = TempDir::new().unwrap();
            let (store, _) = open(&dir);
            let text = text(100_000, 0);
            let coded = encode(coding, &text);
            put_coded(&store, &id("/"), coding, &coded).await;
            let forms = start(&store, Vec::new());
            add(&forms.queue(), &store, &id("/")).await;
            if coding == Coding::Gzip {
                let release = forms.queue().hold_job(Group::Brotli).await;
                let object = read(&store, &id("/")).await;
                assert_eq!(codings(&object), [Coding::Gzip, Coding::Identity]);
                drop(release);
            }
            in_time(forms.queue().is_done()).await;
            let object = read(&store, &id("/")).await;
            assert_eq!(*object.head(), in_coding(coding, head()));
            assert_eq!(codings(&object), expected);
            assert!(form_of(&store, &id("/"), Coding::Identity).await == text);
            let brotli = form_of(&store, &id("/"), Coding::Brotli).await;
            if coding == Coding::Gzip {
                assert!(form_of(&store, &id("/"), Coding::Gzip).await == coded);
                assert_eq!(brotli[0] & 0xf, 0xb, "the window has not 22 bits");
                let mut decoded = Vec::new();
                let mut decoder = brotli::Decompressor::new(&brotli[..], 4096);
                decoder.read_to_end(&mut decoded).unwrap();
                assert!(decoded == text, "the Brotli form is of another body");
            } else {
                assert!(brotli == coded, "the origin's form changed");
            }
            assert_eq!(tmp_files(dir.path()), 0);
        }
    }

    #[tokio::test]
    async fn an_object_that_is_not_compressed_gets_its_identity_form_alone() {
        let gone = Head {
            status: StatusCode::NOT_FOUND,
            ..head()
        };
        let dir = TempDir::new().unwrap();
        let (store, _) = open(&dir);
        let forms = start(&store, Vec::new());
        for coding in CODINGS {
            for (path, head, length, is_made) in [
                ("/gone", gone.clone(), 1000, true),
                ("/image", head_with(CONTENT_TYPE, "image/png"), 1000, true),
                ("/small", head(), 999, true),
                (
                    "/fixed",
                    head_with(CACHE_CONTROL, "no-transform"),
                    1000,
                    false,
                ),
            ] {
                let coded = encode(coding, &text(length, 0));
                let head = in_coding(coding, head);
                put(&store, &id(path), head, coded.clone().into()).await;
                add(&forms.queue(), &store, &id(path)).await;
                assert_eq!(!forms.queue().waiting().is_empty(), is_made, "{path}");
                in_time(forms.queue().is_done()).await;
                assert!(form_of(&store, &id(path), coding).await == coded);
                let object = read(&store, &id(path)).await;
                if is_made {
                    assert_eq!(codings(&object), [coding, Coding::Identity], "{path}");
                    let identity = form_of(&store, &id(path), Coding::Identity).await;
                    assert!(identity == text(length, 0), "{path}");
                } else {
                    assert_eq!(codings(&object), [coding], "{path}");
                }
            }
        }
    }

    #[tokio::test]
    async fn a_body_is_decoded_to_its_end() {
        let (one, two) = (text(3000, 0), text(200_000, 7));
        let header = GzBuilder::new()
            .filename("name")
            .comment("a comment")
            .extra(vec![b'x'; 40_000]);
        let long = noise(3_000_000);
        let zeros = vec![0; 5_000_000];
        let dir = TempDir::new().unwrap();
        let (store, _) = open(&dir);
        let forms = start(&store, Vec::new());
        for (path, coding, coded, expected) in [
            (
                "/two",
                Coding::Gzip,
                [gzip(&one), gzip(&two)].concat(),
                [&one[..], &two].concat(),
            ),
            (
                "/three",
                Coding::Gzip,
                [gzip(&one), gzip(&two), gzip(&one)].concat(),
                [&one[..], &two, &one].concat(),
            ),
            (
                "/header",
                Coding::Gzip,
                [gzip(&two), gzip_with(header, &one)].concat(),
                [&two[..], &one].concat(),
            ),
            (
                "/empty-member",
                Coding::Gzip,
                [gzip(&one), gzip(b""), gzip(&one)].concat(),
                [&one[..], &one].concat(),
            ),
            ("/empty", Coding::Gzip, gzip(b""), Vec::new()),
            ("/long", Coding::Gzip, gzip(&long), long.clone()),
            ("/zeros", Coding::Gzip, gzip(&zeros), zeros.clone()),
            ("/br", Coding::Brotli, brotli(&two), two.to_vec()),
            ("/br-empty", Coding::Brotli, brotli(b""), Vec::new()),
            ("/br-long", Coding::Brotli, brotli(&long), long),
            ("/br-zeros", Coding::Brotli, brotli(&zeros), zeros),
        ] {
            let mut head = in_coding(coding, head_with(CONTENT_TYPE, "image/png"));
            head.headers.remove(ETAG);
            put(&store, &id(path), head, coded.into()).await;
            add(&forms.queue(), &store, &id(path)).await;
            in_time(forms.queue().is_done()).await;
            let object = read(&store, &id(path)).await;
            assert_eq!(codings(&object), [coding, Coding::Identity], "{path}");
            let identity = form_of(&store, &id(path), Coding::Identity).await;
            assert!(identity == expected, "{path} is decoded to another body");
        }
    }

    #[tokio::test]
    async fn a_body_that_cannot_be_decoded_gives_no_form_and_is_logged_once() {
        const GZIP: &str = "its gzip body cannot be decoded: ";
        const BROTLI: &str = "its Brotli body cannot be decoded: ";
        let changed = |body: &[u8], from_the_end: usize| {
            let mut body = body.to_vec();
            let at = body.len() - from_the_end;
            body[at] ^= 0xff;
            body
        };
        let with = |body: &[u8], more: &[u8]| [body, more].concat();
        // Each has more than one part.
        let text = noise(100_000);
        let (gz, br) = (gzip(&text), brotli(&text));
        let two = with(&gz, &gz);
        let (half, br_half) = (gz.len() / 2, br.len() / 2);
        let cut = "it is cut short";
        let incomplete = "incomplete deflate stream";
        let unexpected = "unexpected end of file";
        let check_sum = "corrupt gzip stream does not have a matching checksum";
        // A changed byte of `text` itself is found by the check sum alone, and one
        // of what describes it, at the start of a block, by the decoder.
        let coded = gzip(&self::text(200_000, 0));
        let br_coded = brotli(&self::text(200_000, 0));
        let bodies = [
            (
                "/no-gzip",
                Coding::Gzip,
                text.clone(),
                "invalid gzip header",
            ),
            ("/gz-1", Coding::Gzip, gz[..1].to_vec(), unexpected),
            ("/gz-9", Coding::Gzip, gz[..9].to_vec(), unexpected),
            ("/gz-10", Coding::Gzip, gz[..10].to_vec(), incomplete),
            ("/gz-half", Coding::Gzip, gz[..half].to_vec(), incomplete),
            (
                "/gz-no-trailer",
                Coding::Gzip,
                gz[..gz.len() - 8].to_vec(),
                unexpected,
            ),
            (
                "/gz-last",
                Coding::Gzip,
                gz[..gz.len() - 1].to_vec(),
                unexpected,
            ),
            (
                "/gz-second",
                Coding::Gzip,
                two[..two.len() - half].to_vec(),
                incomplete,
            ),
            ("/gz-noise", Coding::Gzip, changed(&gz, half), check_sum),
            (
                "/gz-middle",
                Coding::Gzip,
                changed(&coded, coded.len() / 2),
                "",
            ),
            ("/gz-sum", Coding::Gzip, changed(&gz, 8), check_sum),
            ("/gz-length", Coding::Gzip, changed(&gz, 1), check_sum),
            (
                "/gz-first-sum",
                Coding::Gzip,
                changed(&two, gz.len() + 8),
                check_sum,
            ),
            ("/gz-byte", Coding::Gzip, with(&gz, b"\0"), unexpected),
            (
                "/gz-bytes",
                Coding::Gzip,
                with(&gz, &[0; 100_000]),
                "invalid gzip header",
            ),
            ("/br-1", Coding::Brotli, br[..1].to_vec(), cut),
            ("/br-half", Coding::Brotli, br[..br_half].to_vec(), cut),
            ("/br-last", Coding::Brotli, br[..br.len() - 1].to_vec(), cut),
            (
                "/br-middle",
                Coding::Brotli,
                changed(&br_coded, br_coded.len() / 2),
                "",
            ),
            (
                "/br-byte",
                Coding::Brotli,
                with(&br, b"\0"),
                "bytes come after its end",
            ),
            (
                "/br-bytes",
                Coding::Brotli,
                with(&br, &[0; 100_000]),
                "bytes come after its end",
            ),
            (
                "/br-two",
                Coding::Brotli,
                with(&br, &br),
                "bytes come after its end",
            ),
        ];
        let (log, _logged) = log();
        let dir = TempDir::new().unwrap();
        let (store, _) = open(&dir);
        let forms = start(&store, Vec::new());
        for (path, coding, body, why) in bodies {
            put_coded(&store, &id(path), coding, &body).await;
            let before = log.lines().len();
            for _ in 0..2 {
                add(&forms.queue(), &store, &id(path)).await;
                in_time(forms.queue().is_done()).await;
            }
            let lines = log.lines().split_off(before);
            assert_eq!(lines.len(), 1, "{path}: {lines:?}");
            let start = if coding == Coding::Gzip { GZIP } else { BROTLI };
            let expected = cannot_make(path, &format!("{start}{why}"));
            if why.is_empty() {
                assert!(lines[0].starts_with(&expected), "{lines:?}");
            } else {
                assert_eq!(lines, [expected]);
            }
            assert_eq!(codings(&read(&store, &id(path)).await), [coding], "{path}");
            assert!(form_of(&store, &id(path), coding).await == body, "{path}");
            tmp_is_empty(&dir).await;
        }
    }

    #[tokio::test]
    async fn a_brotli_stream_with_a_larger_window_than_that_of_the_rfc_is_refused() {
        let coded = |window_bits, is_large| {
            let params = BrotliEncoderParams {
                quality: 5,
                lgwin: window_bits,
                large_window: is_large,
                ..BrotliEncoderParams::default()
            };
            let mut coded = Vec::new();
            brotli::BrotliCompress(&mut &text(2000, 0)[..], &mut coded, &params).unwrap();
            // The decoder of the crate takes both.
            let mut decoded = Vec::new();
            let mut decoder = brotli::Decompressor::new(&coded[..], 4096);
            decoder.read_to_end(&mut decoded).unwrap();
            assert!(decoded == text(2000, 0));
            coded
        };
        let (log, _logged) = log();
        let dir = TempDir::new().unwrap();
        let (store, _) = open(&dir);
        put_coded(&store, &id("/24"), Coding::Brotli, &coded(24, false)).await;
        put_coded(&store, &id("/25"), Coding::Brotli, &coded(25, true)).await;
        let forms = start(&store, vec![id("/24"), id("/25")]);
        in_time(forms.queue().is_done()).await;
        let object = read(&store, &id("/24")).await;
        assert_eq!(codings(&object), [Coding::Brotli, Coding::Identity]);
        let object = read(&store, &id("/25")).await;
        assert_eq!(codings(&object), [Coding::Brotli]);
        let why = "its Brotli body cannot be decoded: it is damaged";
        assert_eq!(log.lines()[0], cannot_make("/25", why));
    }

    #[tokio::test]
    async fn an_identity_form_is_as_long_as_the_bound_and_no_longer() {
        let (log, _logged) = log();
        for coding in CODINGS {
            for most in [5000, MAX_PIECE_LENGTH as usize, 200_000] {
                let dir = TempDir::new().unwrap();
                // A tenth of it is the largest body.
                let (store, _) = open_sized(&dir, 10 * most as u64 + 9);
                let forms = start(&store, Vec::new());
                let before = log.lines().len();
                for (path, length) in [("/most", most), ("/more", most + 1)] {
                    let coded = encode(coding, &text(length, 0));
                    put_coded(&store, &id(path), coding, &coded).await;
                    add(&forms.queue(), &store, &id(path)).await;
                    in_time(forms.queue().is_done()).await;
                }
                let identity = form_of(&store, &id("/most"), Coding::Identity).await;
                assert!(identity == text(most, 0));
                let more = read(&store, &id("/more")).await;
                assert_eq!(codings(&more), [coding]);
                let name = if coding == Coding::Gzip {
                    "gzip"
                } else {
                    "Brotli"
                };
                let why = format!("its {name} body has more than {most} bytes when it is decoded");
                assert_eq!(log.lines()[before..], [cannot_make("/more", &why)]);
                tmp_is_empty(&dir).await;
            }
        }
    }

    /// The start of a body with this coding that goes on for so many MiB of
    /// zeros, without the end of its stream.
    fn zeros(coding: Coding, count: usize) -> Vec<u8> {
        let zeros = [0; 1 << 20];
        if coding == Coding::Gzip {
            // After a full flush each of these stands for itself.
            let mut one = Vec::with_capacity(1 << 20);
            let mut encoder = Compress::new(Compression::best(), false);
            encoder
                .compress_vec(&zeros, &mut one, FlushCompress::Full)
                .unwrap();
            assert_eq!(encoder.total_in(), 1 << 20);
            let header = &gzip(b"")[..10];
            return [header, &one.repeat(count)].concat();
        }
        let mut encoder = CompressorWriter::new(Vec::new(), 4096, 5, 22);
        let mut ends = Vec::new();
        for _ in 0..4 {
            encoder.write_all(&zeros).unwrap();
            encoder.flush().unwrap();
            ends.push(encoder.get_ref().len());
        }
        let coded = encoder.get_ref();
        let [second, third, fourth] = [1, 2, 3].map(|at| &coded[ends[at - 1]..ends[at]]);
        assert!(
            second == third && third == fourth,
            "they cannot be repeated"
        );
        [&coded[..ends[0]], &second.repeat(count - 1)].concat()
    }

    /// Has the thread decode a body and gives the lengths of the pieces that it
    /// hands on, and why it ends.
    async fn pieces(coding: Coding, most: u64, body: &[u8]) -> (Vec<usize>, io::Result<()>) {
        let mut maker = FormsThread::default()
            .start("decodes", move |body, form| {
                decode(coding, most, body, form)
            })
            .unwrap();
        let mut parts = body.chunks(64 << 10);
        let mut lengths = Vec::new();
        loop {
            match in_time(maker.reply()).await {
                Ok(Reply::Ask) => maker.give(parts.next().map(Bytes::copy_from_slice)),
                Ok(Reply::Piece(piece)) => lengths.push(piece.len()),
                Ok(Reply::End) => return (lengths, Ok(())),
                Err(error) => return (lengths, Err(error)),
            }
        }
    }

    #[tokio::test]
    async fn a_short_body_that_goes_on_for_a_gigabyte_is_given_up_at_the_bound() {
        let (log, _logged) = log();
        for (coding, name, longest) in [
            (Coding::Gzip, "gzip", 2_000_000),
            (Coding::Brotli, "Brotli", 50_000),
        ] {
            // What is repeated is what it says.
            let (lengths, end) = pieces(coding, u64::MAX, &zeros(coding, 5)).await;
            assert_eq!(lengths.iter().sum::<usize>(), 5 << 20, "{name}");
            assert!(end.is_err(), "the stream has no end");

            let body = zeros(coding, 1100);
            assert!(body.len() < longest, "{name}: {}", body.len());
            let most = 3_000_001;
            let (lengths, end) = pieces(coding, most, &body).await;
            let why = format!("its {name} body has more than {most} bytes when it is decoded");
            assert_eq!(end.unwrap_err().to_string(), why);
            assert_eq!(lengths.iter().sum::<usize>(), most as usize, "{name}");
            let longest = lengths.into_iter().max().unwrap();
            assert!(longest as u64 <= MAX_PIECE_LENGTH, "{name}: {longest}");

            let dir = TempDir::new().unwrap();
            let (store, _) = open_sized(&dir, 10 * most);
            put_coded(&store, &id("/"), coding, &body).await;
            let before = log.lines().len();
            let forms = start(&store, Vec::new());
            add(&forms.queue(), &store, &id("/")).await;
            in_time(forms.queue().is_done()).await;
            assert_eq!(log.lines()[before..], [cannot_make("/", &why)]);
            assert_eq!(codings(&read(&store, &id("/")).await), [coding]);
            tmp_is_empty(&dir).await;
        }
    }

    /// The thread that makes a form of this job then.
    async fn thread_of(job: &mut Job) -> ThreadId {
        let (sender, id) = oneshot::channel();
        let started = thread_of_job(job).start("says which it is", |_, _| {
            sender.send(thread::current().id()).unwrap();
            Ok(())
        });
        assert!(matches!(
            in_time(started.unwrap().reply()).await,
            Ok(Reply::End)
        ));
        id.await.unwrap()
    }

    fn thread_of_job(job: &mut Job) -> &mut FormsThread {
        match &mut job.worker {
            Worker::Decoder(thread) => thread,
            Worker::Encoder(_) => panic!("it does not decode"),
        }
    }

    #[tokio::test]
    async fn one_thread_decodes_all_bodies_also_after_a_panic_and_one_that_is_abandoned() {
        let dir = TempDir::new().unwrap();
        let (store, _) = open(&dir);
        let mut job = Job {
            worker: Worker::Decoder(FormsThread::default()),
            queue: Queue::default(),
            store: store.clone(),
            clock: Arc::new(|| NOW),
        };
        let first = thread_of(&mut job).await;
        for path in ["/a", "/b"] {
            put_coded(&store, &id(path), Coding::Gzip, &gzip(&text(1000, 0))).await;
            let made = in_time(job.make_form(&id(path), Side::Brought)).await;
            assert!(made.unwrap());
            assert_eq!(thread_of(&mut job).await, first, "after {path}");
        }

        let started = thread_of_job(&mut job).start("panics", |_, _| panic!());
        let error = in_time(started.unwrap().reply()).await.err().unwrap();
        assert_eq!(error.to_string(), "the thread that panics panicked");
        assert_eq!(thread_of(&mut job).await, first, "after a panic");

        let endless = |_, form: &Pieces| loop {
            form.give(vec![0])?;
        };
        let mut maker = thread_of_job(&mut job).start("goes on", endless).unwrap();
        assert!(matches!(in_time(maker.reply()).await, Ok(Reply::Piece(_))));
        drop(maker);
        assert_eq!(thread_of(&mut job).await, first, "after a drop");
    }

    #[tokio::test]
    async fn the_thread_waits_until_its_pieces_are_taken() {
        let given = Arc::new(AtomicUsize::new(0));
        let count = given.clone();
        let mut maker = FormsThread::default()
            .start("counts", move |_, form| {
                for _ in 0..100 {
                    form.give(vec![0])?;
                    count.fetch_add(1, Ordering::SeqCst);
                }
                Ok(())
            })
            .unwrap();
        for taken in 1..=100 {
            assert!(matches!(in_time(maker.reply()).await, Ok(Reply::Piece(_))));
            let given = given.load(Ordering::SeqCst);
            assert!(given <= taken + 1, "{given} are given and {taken} taken");
        }
        assert!(matches!(in_time(maker.reply()).await, Ok(Reply::End)));
    }

    #[tokio::test]
    async fn an_origins_form_without_a_byte_gives_an_identity_form_without_one() {
        let (log, _logged) = log();
        let dir = TempDir::new().unwrap();
        let (store, _) = open(&dir);
        let forms = start(&store, Vec::new());
        let moved = Head {
            status: StatusCode::MOVED_PERMANENTLY,
            ..head()
        };
        for coding in CODINGS {
            for head in [head(), moved.clone()] {
                put(&store, &id("/"), in_coding(coding, head), Bytes::new()).await;
                add(&forms.queue(), &store, &id("/")).await;
                in_time(forms.queue().is_done()).await;
                let empty = |coding| Form {
                    coding,
                    length: Some(0),
                };
                let object = read(&store, &id("/")).await;
                assert_eq!(object.forms(), [coding, Coding::Identity].map(empty));
                assert_eq!(form_of(&store, &id("/"), Coding::Identity).await, b"");
            }
        }
        assert_eq!(log.lines(), [""; 0]);
    }

    #[tokio::test]
    async fn a_body_that_gave_no_form_is_tried_again_only_when_it_is_forgotten_or_new() {
        let (log, _logged) = log();
        let dir = TempDir::new().unwrap();
        let (store, _) = open(&dir);
        let forms = start(&store, Vec::new());
        let queue = forms.queue();
        assert_eq!(queue.lock().failed.most, 10_000);
        queue.lock().failed.most = 2;
        let why = "its gzip body cannot be decoded: unexpected end of file";
        let bad = &gzip(b"body")[..5];
        let line = |path| cannot_make(path, why);

        put_coded(&store, &id("/a"), Coding::Gzip, bad).await;
        add(&queue, &store, &id("/a")).await;
        assert_eq!(queue.waiting(), [id("/a")]);
        in_time(queue.is_done()).await;
        let mut expected = vec![line("/a")];
        assert_eq!(log.lines(), expected);
        add(&queue, &store, &id("/a")).await;
        assert_eq!(queue.waiting(), [], "it is known when it is added");

        let head = in_coding(Coding::Gzip, head_with(ETAG, "\"b\""));
        let refreshed = refresh(&store, &id("/a"), head).await;
        queue.add(&id("/a"), &refreshed);
        assert_eq!(queue.waiting(), [], "it is known after a 304");

        // The same bytes in a new response.
        put_coded(&store, &id("/a"), Coding::Gzip, bad).await;
        add(&queue, &store, &id("/a")).await;
        in_time(queue.is_done()).await;
        expected.push(line("/a"));
        assert_eq!(log.lines(), expected);

        // Two others, and it is the one that is forgotten.
        for path in ["/b", "/c"] {
            put_coded(&store, &id(path), Coding::Gzip, bad).await;
            add(&queue, &store, &id(path)).await;
            expected.push(line(path));
        }
        in_time(queue.is_done()).await;
        for path in ["/b", "/c", "/a"] {
            add(&queue, &store, &id(path)).await;
        }
        in_time(queue.is_done()).await;
        expected.push(line("/a"));
        assert_eq!(log.lines(), expected);
        let bodies = &queue.lock().failed;
        assert_eq!((bodies.numbers.len(), bodies.order.len()), (2, 2));
    }

    #[tokio::test]
    async fn a_job_that_fails_for_another_reason_is_tried_again() {
        let (log, _logged) = log();
        let dir = TempDir::new().unwrap();
        let (store, _) = open(&dir);
        put_coded(&store, &id("/"), Coding::Gzip, &gzip(b"body")).await;
        let (tmp, gone) = (dir.path().join("tmp"), dir.path().join("gone"));
        fs::rename(&tmp, &gone).unwrap();
        let forms = start(&store, Vec::new());
        add(&forms.queue(), &store, &id("/")).await;
        in_time(forms.queue().is_done()).await;
        fs::rename(&gone, &tmp).unwrap();
        let why = "No such file or directory (os error 2)";
        assert_eq!(log.lines(), [cannot_make("/", why)]);
        add(&forms.queue(), &store, &id("/")).await;
        in_time(forms.queue().is_done()).await;
        assert_eq!(form_of(&store, &id("/"), Coding::Identity).await, b"body");
    }

    #[tokio::test]
    async fn each_job_takes_what_waits_for_its_form_and_what_is_brought_before_the_rest() {
        let dir = TempDir::new().unwrap();
        let (store, _) = open(&dir);
        put_coded(&store, &id("/gz"), Coding::Gzip, &gzip(&text(1000, 0))).await;
        put(&store, &id("/css"), head(), text(1000, 0)).await;
        let coded = read(&store, &id("/gz")).await;
        let identity = read(&store, &id("/css")).await;
        let found = [
            ("/1", Coding::Brotli),
            ("/2", Coding::Identity),
            ("/3", Coding::Brotli),
            ("/4", Coding::Identity),
            ("/5", Coding::Brotli),
        ];
        let found = found.map(|(path, next)| (id(path), next));
        let forms = start_with(&store, found.to_vec());
        let queue = forms.queue();
        // The job does not run before this waits for something.
        queue.add(&id("/6"), &identity);
        queue.add(&id("/7"), &coded);
        queue.add(&id("/8"), &identity);
        queue.add(&id("/9"), &coded);
        let expected = ["/7", "/9", "/2", "/4", "/6", "/8", "/1", "/3", "/5"];
        assert_eq!(queue.waiting(), expected.map(id));
        // Each stays where it is, or moves up.
        queue.add(&id("/7"), &coded);
        queue.add(&id("/7"), &identity);
        queue.add(&id("/4"), &coded);
        queue.add(&id("/5"), &identity);
        queue.add(&id("/6"), &coded);
        let expected = ["/7", "/9", "/4", "/6", "/2", "/8", "/5", "/1", "/3"];
        assert_eq!(queue.waiting(), expected.map(id));

        let waiting = queue.lock();
        assert_eq!(waiting.places.len(), 9);
        for (id, place) in &waiting.places {
            assert!(
                Arc::ptr_eq(id, &waiting.objects[place]),
                "{id:?} is held twice"
            );
            assert_eq!(Arc::strong_count(id), 2);
        }
        drop(waiting);
        for (group, expected) in [
            (Group::Brotli, ["/8", "/5", "/1", "/3"].as_slice()),
            (Group::Identity, &["/7", "/9", "/4", "/6", "/2"]),
        ] {
            let taken = iter::from_fn(|| queue.take(group));
            let taken: Vec<_> = taken.map(|(_, id)| (*id).clone()).collect();
            let expected: Vec<_> = expected.iter().map(|path| id(path)).collect();
            assert_eq!(taken, expected, "{group:?}");
        }
        assert_eq!(queue.lock().places.len(), 0);
    }

    #[test]
    fn a_key_that_is_put_back_as_found_stays_among_those_that_were_brought_meanwhile() {
        let queue = Queue::default();
        for path in ["/a", "/b"] {
            queue.lock().add(&id(path), Group::Identity, Side::Brought);
        }
        // The job made the identity form of `/a`, which a start had found, and
        // a request brought the object before that was done.
        queue.lock().add(&id("/a"), Group::Brotli, Side::Found);
        assert_eq!(queue.waiting(), ["/a", "/b"].map(id));
    }

    #[tokio::test]
    async fn an_object_goes_back_into_the_queue_on_the_side_that_it_came_from() {
        for (is_found, expected) in [
            (true, ["/brought", "/found", "/"]),
            (false, ["/brought", "/", "/found"]),
        ] {
            let dir = TempDir::new().unwrap();
            let (store, _) = open(&dir);
            for path in ["/brought", "/found"] {
                put(&store, &id(path), head(), text(1000, 0)).await;
            }
            put_coded(&store, &id("/"), Coding::Gzip, &gzip(&text(1000, 0))).await;
            let mut found = vec![(id("/found"), Coding::Brotli)];
            if is_found {
                found.push((id("/"), Coding::Identity));
            }
            let brought = read(&store, &id("/brought")).await;
            let object = read(&store, &id("/")).await;
            let forms = start_with(&store, found);
            let queue = forms.queue();
            queue.add(&id("/brought"), &brought);
            if !is_found {
                queue.add(&id("/"), &object);
            }
            // The first of them is compressed until `/` waits with them.
            let release = queue.hold_job(Group::Brotli).await;
            in_time(queue.has_identity_forms()).await;
            assert_eq!(queue.waiting(), [expected[1], expected[2]].map(id));
            let object = read(&store, &id("/")).await;
            assert_eq!(codings(&object), [Coding::Gzip, Coding::Identity]);
            drop(release);
            in_time(queue.is_done()).await;
            let object = read(&store, &id("/")).await;
            assert_eq!(object.forms().len(), 3);
        }
    }

    #[tokio::test]
    async fn a_request_that_no_form_answers_has_its_object_get_the_identity_form_at_once() {
        let dir = TempDir::new().unwrap();
        let (store, _) = open(&dir);
        // It has more than one part, so the job is in the middle of its form.
        put(&store, &id("/large"), head(), text(100_000, 0)).await;
        put(&store, &id("/css"), head(), text(1000, 0)).await;
        put_coded(&store, &id("/gz"), Coding::Gzip, &gzip(&text(1000, 0))).await;
        let forms = start(&store, Vec::new());
        let queue = forms.queue();
        add(&queue, &store, &id("/large")).await;
        let release = queue.hold_job(Group::Brotli).await;
        add(&queue, &store, &id("/css")).await;
        let mut accepts_gzip = HeaderMap::new();
        accepts_gzip.insert(ACCEPT_ENCODING, HeaderValue::from_static("gzip"));
        for (request, waiting) in [
            (accepts_gzip, &["/css"][..]),
            (HeaderMap::new(), &["/gz", "/css"]),
            (HeaderMap::new(), &["/gz", "/css"]),
        ] {
            let object = read(&store, &id("/gz")).await;
            let answering = Answering::of(object, &id("/gz"), &request, &queue);
            assert_eq!(answering.is_some(), waiting == ["/css"]);
            let waiting: Vec<_> = waiting.iter().map(|path| id(path)).collect();
            assert_eq!(queue.waiting(), waiting);
        }
        in_time(queue.has_identity_forms()).await;
        assert_eq!(queue.waiting(), ["/css", "/gz"].map(id));
        let object = read(&store, &id("/gz")).await;
        assert_eq!(codings(&object), [Coding::Gzip, Coding::Identity]);
        for path in ["/large", "/css"] {
            let object = read(&store, &id(path)).await;
            assert_eq!(codings(&object), [Coding::Identity], "{path}");
        }
        drop(release);
        in_time(queue.is_done()).await;
    }

    #[tokio::test]
    async fn an_object_that_waits_in_the_wrong_group_goes_to_the_other() {
        let dir = TempDir::new().unwrap();
        let (store, _) = open(&dir);
        let (gz, css) = (gzip(&text(1000, 0)), text(1000, 0));
        put_coded(&store, &id("/gz"), Coding::Gzip, &gz).await;
        put_coded(&store, &id("/next"), Coding::Gzip, &gz).await;
        put(&store, &id("/css"), head(), css).await;
        let found = [
            (id("/css"), Coding::Identity),
            (id("/next"), Coding::Identity),
            (id("/gz"), Coding::Brotli),
        ];
        let forms = start_with(&store, found.to_vec());
        let queue = forms.queue();
        in_time(queue.is_done()).await;
        for (path, count) in [("/css", 2), ("/next", 3), ("/gz", 3)] {
            assert_eq!(read(&store, &id(path)).await.forms().len(), count, "{path}");
        }
    }

    /// What happens to an object while its identity form is made.
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Event {
        NotModified,
        NoTransform,
        Response,
        Purge,
    }

    impl Event {
        fn head(self) -> Head {
            let head = match self {
                Self::NoTransform => head_with(CACHE_CONTROL, "no-transform"),
                _ => head_with(ETAG, "\"b\""),
            };
            in_coding(Coding::Gzip, head)
        }

        async fn happen(self, store: &Store) {
            match self {
                Self::NotModified | Self::NoTransform => {
                    refresh(store, &id("/"), self.head()).await;
                }
                Self::Response => {
                    let new = gzip(&text(2000, 5000)).into();
                    put(store, &id("/"), self.head(), new).await;
                }
                Self::Purge => store.remove(&id("/")).await.unwrap(),
            }
        }
    }

    #[tokio::test]
    async fn what_happens_while_an_identity_form_is_made_or_added_wins_over_it() {
        let (log, _logged) = log();
        for event in [
            Event::NotModified,
            Event::NoTransform,
            Event::Response,
            Event::Purge,
        ] {
            for is_added in [false, true] {
                let name = format!("{event:?}, while it is added: {is_added}");
                let dir = TempDir::new().unwrap();
                let (store, _) = open(&dir);
                let old = text(100_000, 0);
                put_coded(&store, &id("/"), Coding::Gzip, &gzip(&old)).await;
                let forms = start(&store, Vec::new());
                add(&forms.queue(), &store, &id("/")).await;
                if is_added {
                    let (runtime, own) = (Handle::current(), store.clone());
                    let mut event = Some(event);
                    store.before_change(move || {
                        if let Some(event) = event.take() {
                            runtime.block_on(event.happen(&own));
                        }
                    });
                } else {
                    let release = forms.queue().hold_job(Group::Identity).await;
                    event.happen(&store).await;
                    drop(release);
                }
                // Not queued again, so that it is this form that the object gets.
                in_time(forms.queue().is_done()).await;
                tmp_is_empty(&dir).await;
                store.before_change(|| ());
                let Some(object) = store.read(&id("/")).await.unwrap() else {
                    assert_eq!(event, Event::Purge, "{name}");
                    assert_eq!(object_files(dir.path()), BTreeMap::new(), "{name}");
                    continue;
                };
                assert_ne!(event, Event::Purge, "{name}");
                assert_eq!(*object.head(), event.head(), "{name}");
                if event == Event::NotModified {
                    let all = [Coding::Gzip, Coding::Identity, Coding::Brotli];
                    assert_eq!(codings(&object), all, "{name}");
                    let identity = form_of(&store, &id("/"), Coding::Identity).await;
                    assert!(identity == old, "{name}");
                    continue;
                }
                assert_eq!(codings(&object), [Coding::Gzip], "{name}");
                add(&forms.queue(), &store, &id("/")).await;
                in_time(forms.queue().is_done()).await;
                let object = read(&store, &id("/")).await;
                if event == Event::NoTransform {
                    assert_eq!(codings(&object), [Coding::Gzip], "{name}");
                } else {
                    let identity = form_of(&store, &id("/"), Coding::Identity).await;
                    assert!(identity == text(2000, 5000), "{name}");
                }
            }
        }
        assert_eq!(log.lines(), [""; 0]);
    }

    #[tokio::test]
    async fn a_304_keeps_the_identity_form_that_the_object_got_while_the_fetch_ran() {
        let (log, _logged) = log();
        let dir = TempDir::new().unwrap();
        let (store, _) = open(&dir);
        let text = text(100_000, 0);
        put_coded(&store, &id("/"), Coding::Gzip, &gzip(&text)).await;
        // The fetch reads the object before the job adds the identity form.
        let old = read(&store, &id("/")).await;
        add_form(&store, &id("/"), Coding::Identity, &text).await;
        let forms = start(&store, Vec::new());
        let queue = forms.queue();
        add(&queue, &store, &id("/")).await;
        let release = queue.hold_job(Group::Brotli).await;
        let head = in_coding(Coding::Gzip, head_with(ETAG, "\"b\""));
        let refreshed = refresh_from(&store, &id("/"), head.clone(), &old).await;
        assert_eq!(codings(&refreshed), [Coding::Gzip, Coding::Identity]);
        drop(release);
        in_time(queue.is_done()).await;
        let object = read(&store, &id("/")).await;
        let all = [Coding::Gzip, Coding::Identity, Coding::Brotli];
        assert_eq!(codings(&object), all);
        assert_eq!(*object.head(), head);
        assert_eq!(tmp_files(dir.path()), 0);
        assert_eq!(log.lines(), [""; 0]);
    }

    #[tokio::test]
    async fn a_stop_abandons_an_identity_form() {
        let dir = TempDir::new().unwrap();
        let (store, _) = open(&dir);
        put_coded(&store, &id("/"), Coding::Gzip, &gzip(&noise(300_000))).await;
        let before = object_files(dir.path());
        let mut forms = start(&store, vec![id("/")]);
        let release = forms.queue().hold_job(Group::Identity).await;
        forms.stop();
        in_time(store.close()).await;
        in_time(forms.queue().is_done()).await;
        for job in &mut forms.jobs {
            assert!(in_time(job).await.unwrap_err().is_cancelled());
        }
        assert!(release.is_closed(), "the job goes on");
        assert_eq!(open(&dir).1, [(id("/"), Coding::Identity)]);
        assert_eq!(object_files(dir.path()), before);
    }

    #[tokio::test]
    async fn a_start_says_which_form_each_sequence_gets_next() {
        use Coding::{Brotli, Gzip, Identity};
        let sequences: [(&str, &[Coding], Option<Coding>); 7] = [
            ("/i", &[Identity], Some(Brotli)),
            ("/ib", &[Identity, Brotli], None),
            ("/g", &[Gzip], Some(Identity)),
            ("/gi", &[Gzip, Identity], Some(Brotli)),
            ("/gib", &[Gzip, Identity, Brotli], None),
            ("/b", &[Brotli], Some(Identity)),
            ("/bi", &[Brotli, Identity], None),
        ];
        let dir = TempDir::new().unwrap();
        let (store, _) = open(&dir);
        let text = text(1000, 0);
        for (path, codings, _) in sequences {
            put_coded(&store, &id(path), codings[0], &encode(codings[0], &text)).await;
            for &coding in &codings[1..] {
                add_form(&store, &id(path), coding, &encode(coding, &text)).await;
            }
        }
        store.close().await;
        let (store, mut found) = open(&dir);
        found.sort_by(|(a, _), (b, _)| a.key.as_str().cmp(b.key.as_str()));
        let mut expected: Vec<_> = sequences
            .iter()
            .filter_map(|(path, _, next)| Some((id(path), (*next)?)))
            .collect();
        expected.sort_by(|(a, _), (b, _)| a.key.as_str().cmp(b.key.as_str()));
        assert_eq!(found, expected);

        let (log, _logged) = log();
        let forms = start_with(&store, found);
        let queued = ["/b", "/g", "/gi", "/i"].map(id);
        assert_eq!(forms.queue().waiting(), queued);
        in_time(forms.queue().is_done()).await;
        for (path, codings, _) in sequences {
            let count = if codings[0] == Gzip { 3 } else { 2 };
            let object = read(&store, &id(path)).await;
            assert_eq!(object.forms().len(), count, "{path}");
            assert!(form_of(&store, &id(path), Identity).await == text);
        }
        assert_eq!(
            log.lines(),
            [
                "made the identity forms that were missing objects=2",
                "made the Brotli forms that were missing objects=3",
            ]
        );
    }

    #[tokio::test]
    async fn a_panic_of_the_thread_that_decodes_ends_the_form_alone() {
        let (log, _logged) = log();
        let dir = TempDir::new().unwrap();
        let (store, _) = open(&dir);
        let forms = start(&store, Vec::new());
        for (path, coding) in [("/gz", Coding::Gzip), ("/br", Coding::Brotli)] {
            // Five whole parts come first.
            let whole = encode(coding, &noise(400_000));
            let body = [&whole[..5 * (64 << 10)], PANIC].concat();
            put_coded(&store, &id(path), coding, &body).await;
            let before = log.lines().len();
            for _ in 0..2 {
                add(&forms.queue(), &store, &id(path)).await;
                in_time(forms.queue().is_done()).await;
            }
            let why = "the thread that decodes panicked";
            assert_eq!(log.lines()[before..], [cannot_make(path, why)]);
            assert_eq!(codings(&read(&store, &id(path)).await), [coding]);
            tmp_is_empty(&dir).await;
        }
        put_coded(&store, &id("/"), Coding::Gzip, &gzip(b"body")).await;
        add(&forms.queue(), &store, &id("/")).await;
        in_time(forms.queue().is_done()).await;
        assert_eq!(form_of(&store, &id("/"), Coding::Identity).await, b"body");
    }

    /// Has a thread send these bytes in place of what compresses, take what comes
    /// for them and end.
    fn answer_with(bytes: Vec<u8>, input: PipeReader, mut output: PipeWriter) {
        thread::spawn(move || {
            let _ = output.write_all(&bytes);
            drop(output);
            let _ = io::copy(&mut &input, &mut io::sink());
        });
    }

    #[tokio::test]
    async fn a_body_whose_encoder_ends_or_talks_nonsense_is_not_tried_again() {
        let ask = &frame(b'A', b"")[..];
        let with = |bytes: &[u8]| [ask, bytes].concat();
        let ended = "the process that compresses ended";
        let wrong = "the process that compresses sent no valid answer";
        for (bytes, why) in [
            (ask.to_vec(), ended),
            (with(&frame(b'P', b"piece")), ended),
            // In the middle of a head, and of a piece.
            (with(b"P"), ended),
            (with(&frame(b'P', b"piece")[..7]), ended),
            (with(&frame(b'X', b"")), wrong),
            (with(&frame(b'P', b"")), wrong),
            (with(&frame(b'A', b"piece")), wrong),
            (with(&[b'P', 1, 0, 1, 0]), wrong),
            (with(&[b'P', 0xff, 0xff, 0xff, 0xff]), wrong),
            // Before it was given the end of the body.
            (with(&frame(b'E', b"")), wrong),
            // Another part after the end.
            (with(&[ask, ask].concat()), wrong),
            (with(&frame(b'F', b"")), "the encoder failed"),
        ] {
            let (log, _logged) = log();
            let dir = TempDir::new().unwrap();
            let (store, _) = open(&dir);
            for path in ["/a", "/b"] {
                put(&store, &id(path), head(), text(1000, 0)).await;
            }
            let first = Mutex::new(Some(bytes.clone()));
            let forms = start_encoding_with(&store, move |input, output| {
                match first.lock().unwrap().take() {
                    Some(bytes) => answer_with(bytes, input, output),
                    None => drop(start_thread(input, output)),
                }
                Ok(None)
            });
            let queue = forms.queue();
            for path in ["/a", "/b"] {
                add(&queue, &store, &id(path)).await;
            }
            in_time(queue.is_done()).await;
            let line = format!("cannot make the Brotli form of www.example.com/a: {why}");
            assert_eq!(log.lines(), [line], "{bytes:?}");
            assert_eq!(codings(&read(&store, &id("/a")).await), [Coding::Identity]);
            check_forms(&store, &id("/b"), &head(), &text(1000, 0)).await;
            assert_eq!(queue.counts().failed.get(), 1);
            add(&queue, &store, &id("/a")).await;
            assert_eq!(queue.waiting(), [], "{bytes:?}: it is tried again");
            tmp_is_empty(&dir).await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_encoder_that_does_not_start_is_tried_again_after_ten_seconds_for_any_body() {
        let cannot_start = "the process that compresses cannot be started: entity not found";
        let ended = "the process that compresses ended";
        let wrong = "the process that compresses sent no valid answer";
        for (answer, why) in [
            (None, cannot_start),
            // It ends, or sends a piece, before it asks for the body.
            (Some(Vec::new()), ended),
            (Some(frame(b'P', b"piece")), wrong),
        ] {
            let (log, _logged) = log();
            let dir = TempDir::new().unwrap();
            let (store, _) = open(&dir);
            for path in ["/a", "/b", "/c"] {
                put(&store, &id(path), head(), text(1000, 0)).await;
            }
            let starts = Arc::new(Mutex::new(Vec::new()));
            let seen = starts.clone();
            let forms = start_encoding_with(&store, move |input, output| {
                let mut starts = seen.lock().unwrap();
                starts.push(Instant::now());
                match &answer {
                    _ if starts.len() > 3 => return start_thread(input, output),
                    Some(bytes) => answer_with(bytes.clone(), input, output),
                    None => return Err(io::ErrorKind::NotFound.into()),
                }
                Ok(None)
            });
            let queue = forms.queue();
            for path in ["/a", "/b", "/c"] {
                add(&queue, &store, &id(path)).await;
            }
            // Without a limit of time, which the paused time would come to.
            queue.is_done().await;
            add(&queue, &store, &id("/a")).await;
            assert_eq!(queue.waiting(), [id("/a")], "its body is blamed");
            queue.is_done().await;

            let starts = starts.lock().unwrap().clone();
            let pauses = starts.windows(2).map(|two| (two[1] - two[0]).as_secs());
            assert_eq!(pauses.collect::<Vec<_>>(), [10; 3], "{why}");
            let lines = ["a", "b", "c"].map(|name| {
                format!("cannot make the Brotli form of www.example.com/{name}: {why}")
            });
            assert_eq!(log.lines(), lines);
            check_forms(&store, &id("/a"), &head(), &text(1000, 0)).await;
        }
    }

    #[tokio::test]
    async fn one_encoder_makes_all_forms_until_none_has_waited_for_ten_seconds() {
        let dir = TempDir::new().unwrap();
        let (store, _) = open(&dir);
        for path in ["/a", "/b", "/c"] {
            put(&store, &id(path), head(), text(1000, 0)).await;
        }
        let (sender, mut events) = replies::unbounded_channel();
        let forms = start_encoding_with(&store, move |input, output| {
            let sender = sender.clone();
            sender.send("start").unwrap();
            thread::spawn(move || {
                encoder::serve(input, output).unwrap();
                let _ = sender.send("end");
            });
            Ok(None)
        });
        let queue = forms.queue();
        in_time(queue.is_done()).await;
        assert!(events.try_recv().is_err(), "it starts without a form");
        for path in ["/a", "/b"] {
            add(&queue, &store, &id(path)).await;
            in_time(queue.is_done()).await;
        }
        assert_eq!(events.recv().await, Some("start"));

        // The time goes on by itself to when something is to happen.
        time::pause();
        let before = Instant::now();
        assert_eq!(events.recv().await, Some("end"));
        let waited = before.elapsed().as_secs_f64();
        assert!((9.0..10.1).contains(&waited), "{waited}");
        time::resume();

        add(&queue, &store, &id("/c")).await;
        in_time(queue.is_done()).await;
        assert_eq!(events.recv().await, Some("start"));
        check_forms(&store, &id("/c"), &head(), &text(1000, 0)).await;

        // A stop ends it in the middle of a form too.
        put(&store, &id("/d"), head(), text(1000, 0)).await;
        add(&queue, &store, &id("/d")).await;
        let _held = queue.hold_job(Group::Brotli).await;
        forms.stop();
        assert_eq!(in_time(events.recv()).await, Some("end"));
    }

    #[test]
    fn a_body_that_gave_no_form_is_remembered_for_that_form_alone() {
        let mut bodies = Bodies::default();
        bodies.add(1, Group::Brotli);
        assert!(bodies.has(1, Group::Brotli));
        assert!(!bodies.has(1, Group::Identity));
    }

    /// What is logged on this thread, until the second of the two is dropped.
    fn log() -> (Log, DefaultGuard) {
        let log = Log::default();
        let writer = log.clone();
        let subscriber = tracing_subscriber::fmt().with_writer(move || writer.clone());
        (log, subscriber::set_default(subscriber.finish()))
    }

    #[derive(Clone, Default)]
    struct Log(Arc<Mutex<Vec<u8>>>);

    impl Log {
        /// The lines of this module.
        fn lines(&self) -> Vec<String> {
            let log = String::from_utf8(self.0.lock().unwrap().clone()).unwrap();
            let lines = log
                .lines()
                .filter_map(|line| line.split_once("forebay::forms: "));
            lines.map(|(_, line)| line.to_owned()).collect()
        }
    }

    impl Write for Log {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().write(bytes)
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
}
