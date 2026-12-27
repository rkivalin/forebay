//! The cache directory and the object files in it.

use std::{
    array,
    fs::{self, File, FileType, TryLockError},
    hash::{BuildHasher, RandomState},
    io::{self, Read, Seek, SeekFrom},
    mem,
    ops::Deref,
    os::unix::fs::FileExt,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, MutexGuard, PoisonError, mpsc},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use hyper::{
    HeaderMap, StatusCode,
    body::Bytes,
    header::{HeaderName, HeaderValue},
};
use sha2::{Digest, Sha256};
use tokio::{
    runtime::Handle,
    sync::{self, oneshot, watch},
    task::spawn_blocking,
};

use crate::{
    index::{Index, Object},
    policy::{Key, ObjectState, Part, Times},
};

// The header, with its numbers in little-endian order:
//
//   8 bytes  MAGIC
//   4 bytes  VERSION
//   4 bytes  the length of the meta
//   8 bytes  the length of the body, or UNKNOWN_LENGTH
//
// The meta, where a string is its length in 4 bytes and its bytes, and a time
// is the nanoseconds from 1970 in 16 bytes, below zero before it:
//
//   string    the key
//   5 times   born, fresh, while-revalidate, if-error, keep
//   2 bytes   the status
//   strings   the name and the value of each header, up to the end
const MAGIC: [u8; 8] = *b"forebay\0";
const VERSION: u32 = 1;
const HEADER_LENGTH: usize = 24;
const BODY_LENGTH_AT: u64 = 16;

/// The length of a body that has not ended.
const UNKNOWN_LENGTH: u64 = u64::MAX;

/// The largest meta. One that says it is larger is not read.
const MAX_META_LENGTH: usize = 1 << 20;

/// The most that a reader gives at once.
const MAX_PART_LENGTH: u64 = 64 << 10;

/// The most that a writer copies at once.
const MAX_COPY_LENGTH: u64 = 1 << 20;

/// The file that marks a directory as a cache of forebay. A store holds the
/// lock on it as long as it is open.
const MARK: &str = "forebay_marker";

/// What is written into the mark, for a person who finds it.
const MARK_TEXT: &str =
    "This is a cache of forebay, which removes what it does not know under objects and tmp.\n";

/// What an object is but for its body.
#[derive(Clone, Debug, PartialEq)]
pub struct Head {
    pub times: Times,
    pub status: StatusCode,
    pub headers: HeaderMap,
}

/// The objects in a directory. A clone is the same store.
///
/// Its methods that are `async`, and those of what they give, do their work
/// on files in threads where they may block, and so does the last to be
/// dropped of those who have a file open. They need a tokio runtime.
///
/// It is closed when its last clone is dropped, or by [`close`](Self::close).
/// Until then no other store opens in the directory.
#[derive(Clone)]
pub struct Store {
    files: Arc<Files>,
    _closer: Arc<Closer>,
}

impl Store {
    /// Opens the store in `dir`, and makes the directory if there is none.
    ///
    /// When the sizes of the objects together pass `size` in bytes, the store
    /// removes objects until they are at nine tenths of it: first those past
    /// their keep time, then those with the lowest `eviction_order`, and among
    /// these the ones that were used longest ago. It logs how much it removed.
    /// A file that the system does not let it remove is logged and stays, and
    /// the next object goes in its place.
    ///
    /// Each object that is there gets the `eviction_order` that the function of
    /// that name gives for the text of its key. One for which that is `None`
    /// goes before all others. The files do not have the number.
    ///
    /// The file `forebay_marker` marks the directory. It is written into one
    /// that is empty. One that has anything else and no such file is refused,
    /// with an error, and stays as it was. So is one where another store is
    /// open.
    ///
    /// It reads the head of every object, and removes what an earlier
    /// forebay did not finish, every file that is not an object of this
    /// version of the format, and the objects that are past their keep time
    /// at `now`. A file that the system does not let it read or remove is
    /// logged and left alone, and is not in the store. Then it logs what it
    /// found, and makes room when that passes `size`. It blocks until all of
    /// this is done.
    pub fn open(
        dir: &Path,
        size: u64,
        now: SystemTime,
        eviction_order: impl Fn(&str) -> Option<i32>,
    ) -> io::Result<Self> {
        let lock = lock(dir)?;
        let (changes, changed) = mpsc::channel();
        let files = Files {
            objects: dir.join("objects"),
            tmp: dir.join("tmp"),
            size,
            index: Index::default(),
            names: sync::Mutex::default(),
            eviction: Mutex::default(),
            changes: Mutex::new(Some(changes)),
            lock: Mutex::new(Some((lock, changed))),
        };
        for dir in [&files.objects, &files.tmp] {
            fs::create_dir_all(dir).map_err(|error| about("make", dir, error))?;
        }
        let left_over = files.empty_tmp()?;
        let (objects, removed) = files.fill_index(now, eviction_order)?;
        tracing::info!(
            objects,
            bytes = files.index.size(),
            removed = left_over + removed,
            "opened the store"
        );
        files.evict(now);
        let files = Arc::new(files);
        Ok(Self {
            _closer: Arc::new(Closer(files.clone())),
            files,
        })
    }

    /// Closes the store for all of its clones: when this returns, another can
    /// open in the directory. It waits for the writers that have begun to
    /// [`end`](Writer::end), whose objects are in the store then, for the
    /// removals that make room, and for no other writer and no reader. So does
    /// the drop of the last clone, which blocks for it.
    ///
    /// Readers go on to read. A new writer, one that ends and a removal get
    /// an error from then on, and nothing is made or removed in the directory,
    /// but for the files of writers that did not end. A [`read`](Self::read)
    /// still gives an object whose file is there, which may be one of the next
    /// store, and an error for one whose file is gone.
    pub async fn close(&self) {
        let files = self.files.clone();
        let closed = blocking(move || {
            files.close();
            Ok(())
        });
        let _ = closed.await;
    }

    /// The size in bytes that the objects together may have.
    pub fn size(&self) -> u64 {
        self.files.size
    }

    /// The times of the object with this key and the last failure of a fetch
    /// for it, or `None` when there is none. It reads no file.
    pub fn state(&self, key: &Key) -> Option<ObjectState> {
        let object = self.files.index.get(id(key.as_str().as_bytes()))?;
        Some(object.state)
    }

    /// The `eviction_order` that the object with this key has in the index.
    #[cfg(test)]
    pub fn eviction_order(&self, key: &Key) -> Option<i32> {
        let object = self.files.index.get(id(key.as_str().as_bytes()))?;
        object.eviction_order
    }

    /// Notes that a fetch failed at `now` with the object that has this key,
    /// if there is one. The note goes away when the object is replaced or
    /// removed, and with the store.
    pub fn mark_failed(&self, key: &Key, now: SystemTime) {
        let id = id(key.as_str().as_bytes());
        self.files.index.mark_failed(id, now);
    }

    /// Marks the object with this key, if there is one, as used at `now` by a
    /// request whose route has this `eviction_order`.
    pub fn mark_used(&self, key: &Key, now: SystemTime, eviction_order: i32) {
        let id = id(key.as_str().as_bytes());
        self.files.index.mark_used(id, now, eviction_order);
    }

    /// Gives a reader of the object with this key, or `None` when there is
    /// none. It gives an object that is stale or past its keep time like any
    /// other, and does not mark it as used.
    ///
    /// An object that has times may be absent here: its file is gone, or it
    /// is damaged or the one of another key.
    pub async fn read(&self, key: &Key) -> io::Result<Option<Reader>> {
        let id = id(key.as_str().as_bytes());
        if self.files.index.get(id).is_none() {
            return Ok(None);
        }
        let files = self.files.clone();
        let key = key.clone();
        blocking(move || {
            let object = files.open(id)?;
            Ok(object
                .filter(|object| object.key == key.as_str().as_bytes())
                .map(ObjectFile::reader))
        })
        .await
    }

    /// Starts to write an object, which takes the place of the one with this
    /// key when the writer ends.
    ///
    /// The error is of the kind `InvalidInput` when the key and the headers
    /// are too large to be stored.
    pub async fn write(&self, key: &Key, head: Head) -> io::Result<Writer> {
        let meta = encode_meta(key, &head);
        if meta.len() > MAX_META_LENGTH {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "the key and the headers are too large to be stored",
            ));
        }
        let id = id(key.as_str().as_bytes());
        let files = self.files.clone();
        let file = blocking(move || UnfinishedFile::create(files, id, head, &meta)).await?;
        Ok(Writer {
            file,
            is_broken: false,
        })
    }

    /// Removes the object with this key, if there is one. After an error the
    /// object is still there.
    pub async fn remove(&self, key: &Key) -> io::Result<()> {
        let id = id(key.as_str().as_bytes());
        let files = self.files.clone();
        blocking(move || files.remove(id)).await
    }
}

/// Closes the store when it is dropped.
struct Closer(Arc<Files>);

impl Drop for Closer {
    fn drop(&mut self) {
        self.0.close();
    }
}

/// Writes the body of an object.
///
/// Dropped before [`end`](Self::end) or
/// [`end_without_storing`](Self::end_without_storing), it removes its file, its
/// readers get an error after what was written, and the store stays as it was.
pub struct Writer {
    file: UnfinishedFile,
    /// Whether a part was given and is not written, or may not be.
    is_broken: bool,
}

impl Writer {
    /// What gives readers of this object while it is written.
    pub fn source(&self) -> Source {
        self.file.source.clone()
    }

    /// Writes the next part of the body, and shows it to the readers.
    ///
    /// After an error, or when what this returns is dropped before it is
    /// done, also before it is first polled, the object cannot be completed:
    /// the writer takes nothing more and does not end.
    pub fn write(&mut self, part: Bytes) -> impl Future<Output = io::Result<()>> + Send {
        let checked = self.check();
        self.is_broken = true;
        async move {
            checked?;
            let file = self.file.source.file.clone();
            let written = self.file.progress.borrow().written;
            let position = self.file.source.body_start + written;
            let length = part.len() as u64;
            blocking(move || file.write_all_at(&part, position)).await?;
            self.show(length);
            Ok(())
        }
    }

    /// Copies the next part of what `from` has not given yet, without
    /// reading it into memory where the system can do that, and shows it to
    /// the readers. It gives `false` when `from` is at the end of its body.
    ///
    /// After an error, or when it is dropped in the middle, the object cannot
    /// be completed, as after a part that was not [written](Self::write).
    pub async fn copy(&mut self, from: &mut Reader) -> Result<bool, CopyError> {
        self.check().map_err(CopyError::NotWritten)?;
        self.is_broken = true;
        let length = from
            .next_length(MAX_COPY_LENGTH)
            .await
            .map_err(CopyError::NotRead)?;
        if length > 0 {
            let (source, target) = (from.source.file.clone(), self.file.source.file.clone());
            let start = from.source.body_start + from.position;
            let position = self.file.source.body_start + self.file.progress.borrow().written;
            let copied = blocking(move || Ok(copy(&source, start, &target, position, length)));
            copied.await.map_err(CopyError::NotWritten)??;
            from.position += length;
        }
        self.show(length);
        Ok(length > 0)
    }

    /// Shows the readers a part that is written.
    fn show(&mut self, length: u64) {
        self.is_broken = false;
        self.file.progress.send_modify(|progress| {
            progress.written += length;
        });
    }

    /// Ends the body, and puts the object into the store. The object counts
    /// as last used at `now` by a request whose route has the `eviction_order`
    /// that the function of that name gives. That is called when the file is on
    /// the disk and the object goes into the index, and no use of the object is
    /// marked meanwhile.
    ///
    /// The readers learn first that the body is complete, so an error here
    /// is none to them. After one the store is as it was. Once this has been
    /// polled, it goes on when it is dropped. When the store is closed, it
    /// gives an error.
    ///
    /// When the object makes the store pass its size, room is made at `now`,
    /// in the background: this returns before. Only a [`close`](Store::close)
    /// waits for it.
    pub async fn end(
        self,
        now: SystemTime,
        eviction_order: impl FnOnce() -> i32 + Send + 'static,
    ) -> io::Result<()> {
        self.check()?;
        // Before the readers learn of the end: one who closes the store after
        // that is to find the object in it.
        let change = self.file.files.begin_change();
        self.show_end();
        let change = change?;
        let files = self.file.files.clone();
        let (ended, is_ended) = oneshot::channel();
        spawn_blocking(move || {
            let result = self.file.finish(now, eviction_order);
            let is_stored = result.is_ok();
            let _ = ended.send(result);
            if is_stored {
                files.evict(now);
            }
            drop(change);
        });
        is_ended
            .await
            .unwrap_or_else(|error| Err(io::Error::other(error)))
    }

    /// Ends the body for the readers alone: they get it whole, the file is
    /// removed, and the store stays as it was. The error is that of a body
    /// that is not whole.
    pub fn end_without_storing(self) -> io::Result<()> {
        self.check()?;
        self.show_end();
        Ok(())
    }

    /// Shows the readers that the body is complete.
    fn show_end(&self) {
        self.file.progress.send_modify(|progress| {
            progress.is_complete = true;
        });
    }

    fn check(&self) -> io::Result<()> {
        if self.is_broken {
            return Err(io::Error::other("a part of the body was not written"));
        }
        Ok(())
    }
}

/// Why a part of a body was not copied.
#[derive(Debug)]
pub enum CopyError {
    /// The body that was copied cannot be read.
    NotRead(io::Error),
    /// It can be read, and the copy could not be written.
    NotWritten(io::Error),
}

/// Gives readers of one object while it is written, and after it. A clone
/// gives readers of the same object. It keeps the file open.
#[derive(Clone)]
pub struct Source {
    file: Arc<OpenFile>,
    head: Arc<Head>,
    body_start: u64,
    progress: watch::Receiver<Progress>,
}

impl Source {
    /// A reader that starts at the beginning of the body.
    pub fn reader(&self) -> Reader {
        Reader {
            source: self.clone(),
            position: 0,
            end: u64::MAX,
        }
    }
}

/// A file that is closed in a thread where that may block: when the file is
/// removed, its blocks are freed there.
struct OpenFile {
    file: Option<File>,
    /// Held by the one who copies from the file, which moves its offset.
    /// Everyone else reads and writes by position.
    offset: Mutex<()>,
}

impl OpenFile {
    fn new(file: File) -> Arc<Self> {
        Arc::new(Self {
            file: Some(file),
            offset: Mutex::default(),
        })
    }
}

impl Deref for OpenFile {
    type Target = File;

    fn deref(&self) -> &File {
        self.file.as_ref().expect("only a drop takes the file")
    }
}

impl Drop for OpenFile {
    fn drop(&mut self) {
        let file = self.file.take();
        in_background(move || drop(file));
    }
}

/// How far the body of an object is written. When the sender is gone and the
/// body is not complete, it never will be.
#[derive(Clone, Copy)]
struct Progress {
    written: u64,
    is_complete: bool,
}

/// Reads one object, or a part of it, also after it is replaced or removed.
pub struct Reader {
    source: Source,
    position: u64,
    /// The position after the last byte that it gives, where the body has as
    /// many.
    end: u64,
}

impl Reader {
    pub fn head(&self) -> &Head {
        &self.source.head
    }

    /// A reader of this part of the body alone. The part may begin beyond what
    /// is written.
    pub fn of_part(self, part: Part) -> Self {
        Self {
            position: part.first,
            end: part.last.saturating_add(1),
            ..self
        }
    }

    /// What gives other readers of the same object.
    pub fn source(&self) -> Source {
        self.source.clone()
    }

    /// The length of the whole body, or `None` while it is written.
    pub fn body_length(&self) -> Option<u64> {
        let progress = *self.source.progress.borrow();
        progress.is_complete.then_some(progress.written)
    }

    /// How many bytes of the whole body are written.
    pub fn written(&self) -> u64 {
        self.source.progress.borrow().written
    }

    /// The next bytes of the body, or `None` at its end or at that of the part
    /// that it reads. It waits for bytes that are not written yet, and gives an
    /// error when none will come.
    ///
    /// No part is lost when this is dropped before it is done.
    pub async fn part(&mut self) -> io::Result<Option<Bytes>> {
        let length = self.next_length(MAX_PART_LENGTH).await?;
        if length == 0 {
            return Ok(None);
        }
        let file = self.source.file.clone();
        let start = self.source.body_start + self.position;
        let part = blocking(move || {
            let mut part = vec![0; length as usize];
            file.read_exact_at(&mut part, start)?;
            Ok(Bytes::from(part))
        })
        .await?;
        self.position += length;
        Ok(Some(part))
    }

    /// The length of the next part, which is `most` or less and zero at the
    /// end. It waits for a part that is not written yet, and gives an error
    /// when none will come.
    async fn next_length(&mut self, most: u64) -> io::Result<u64> {
        let position = self.position;
        if position >= self.end {
            return Ok(0);
        }
        let progress = self
            .source
            .progress
            .wait_for(|progress| progress.written > position || progress.is_complete)
            .await
            .map(|progress| *progress);
        let Ok(progress) = progress else {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "the body was not written to its end",
            ));
        };
        let end = progress.written.min(self.end);
        Ok(end.saturating_sub(position).min(most))
    }
}

/// Copies `length` bytes from one position to another, and finds out which
/// side it is when that fails.
fn copy(
    source: &OpenFile,
    start: u64,
    target: &OpenFile,
    position: u64,
    length: u64,
) -> Result<(), CopyError> {
    copy_range(source, start, target, position, length).map_err(|error| {
        let mut part = vec![0; length as usize];
        match source.read_exact_at(&mut part, start) {
            Ok(()) => CopyError::NotWritten(error),
            Err(error) => CopyError::NotRead(error),
        }
    })
}

fn copy_range(
    source: &OpenFile,
    start: u64,
    target: &OpenFile,
    position: u64,
    length: u64,
) -> io::Result<()> {
    let _offset = source.offset.lock().unwrap_or_else(PoisonError::into_inner);
    let (mut source, mut target) = (&**source, &**target);
    source.seek(SeekFrom::Start(start))?;
    target.seek(SeekFrom::Start(position))?;
    // Between two files it is `copy_file_range`, where they allow it.
    let copied = io::copy(&mut source.take(length), &mut target)?;
    if copied < length {
        return Err(io::ErrorKind::UnexpectedEof.into());
    }
    Ok(())
}

/// The files of a store, and the index of those that have their names.
struct Files {
    objects: PathBuf,
    tmp: PathBuf,
    /// What the sizes of the objects together may not pass.
    size: u64,
    index: Index,
    /// Held to give a file its name or to take the name away, and to tell
    /// the index, so that the index always learns of these in their order.
    /// This mutex, unlike that of `std`, serves those who wait in turn, so
    /// that they wait for one object while many are removed to make room.
    names: sync::Mutex<()>,
    eviction: Mutex<Eviction>,
    /// Gives each change its clone, and is `None` once the store is closed.
    changes: Mutex<Option<mpsc::Sender<()>>>,
    /// The lock on the directory, and what tells that every change is over.
    /// `None` once it is given back.
    lock: Mutex<Option<(File, mpsc::Receiver<()>)>>,
}

/// Whether room is made, which one does at a time.
#[derive(Default)]
struct Eviction {
    is_running: bool,
    /// The latest time of those who asked for it and were not seen to yet.
    asked: Option<SystemTime>,
}

/// A change under the directory. The store is not closed before it is dropped.
struct Change(#[expect(dead_code, reason = "its drop is what counts")] mpsc::Sender<()>);

impl Files {
    fn path(&self, id: u128) -> PathBuf {
        let name = format!("{id:032x}");
        self.objects.join(&name[..2]).join(name)
    }

    fn lock_names(&self) -> sync::MutexGuard<'_, ()> {
        let names = self.names.try_lock();
        names.unwrap_or_else(|_| self.names.blocking_lock())
    }

    /// Gives an error when the store is closed.
    fn begin_change(&self) -> io::Result<Change> {
        let changes = self.changes.lock().unwrap_or_else(PoisonError::into_inner);
        let change = changes.clone().map(Change);
        change.ok_or_else(|| io::Error::other("the store is closed"))
    }

    /// Lets no other change begin, waits for those that have, and gives the
    /// lock on the directory back.
    fn close(&self) {
        let changes = self
            .changes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        drop(changes);
        let mut lock = self.lock.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some((_, changed)) = &*lock {
            // Nothing is sent: it returns when the last change is dropped.
            let _ = changed.recv();
        }
        *lock = None;
    }

    /// Gives how many files it removed, where a directory counts as one.
    fn empty_tmp(&self) -> io::Result<u64> {
        let mut count = 0;
        for (path, file_type) in list(&self.tmp)? {
            let removed = if file_type.is_dir() {
                fs::remove_dir_all(&path)
            } else {
                fs::remove_file(&path)
            };
            count += u64::from(log_if_left(&path, removed));
        }
        Ok(count)
    }

    /// Gives how many objects it found and how many files it removed.
    fn fill_index(
        &self,
        now: SystemTime,
        eviction_order: impl Fn(&str) -> Option<i32>,
    ) -> io::Result<(u64, u64)> {
        let (mut objects, mut removed) = (0, 0);
        let mut dirs = vec![self.objects.clone()];
        while let Some(dir) = dirs.pop() {
            for (path, file_type) in list(&dir)? {
                if file_type.is_dir() {
                    dirs.push(path);
                    continue;
                }
                let read = if file_type.is_file() {
                    ObjectFile::open(&path)
                } else {
                    Ok(None)
                };
                match read {
                    Ok(Some(object)) if self.add(&path, &object, now, &eviction_order) => {
                        objects += 1;
                    }
                    Ok(_) => removed += u64::from(log_if_left(&path, fs::remove_file(&path))),
                    Err(error) => tracing::warn!("{}", about("read", &path, error)),
                }
            }
        }
        Ok((objects, removed))
    }

    /// Adds the object in the file at `path` to the index, and says whether
    /// it may stay.
    fn add(
        &self,
        path: &Path,
        object: &ObjectFile,
        now: SystemTime,
        eviction_order: impl Fn(&str) -> Option<i32>,
    ) -> bool {
        let id = id(&object.key);
        let times = object.head.times;
        if path != self.path(id) || times.keep <= now {
            return false;
        }
        self.index.insert(
            id,
            Object {
                size: object.body_start + object.body_length,
                state: ObjectState {
                    times,
                    failed: None,
                },
                last_used: times.born,
                eviction_order: str::from_utf8(&object.key).ok().and_then(eviction_order),
            },
        );
        true
    }

    /// Opens the file of an object. When it is gone, the index forgets it.
    fn open(&self, id: u128) -> io::Result<Option<ObjectFile>> {
        let path = self.path(id);
        let is_gone = |error: &io::Error| error.kind() == io::ErrorKind::NotFound;
        match ObjectFile::open(&path) {
            Err(error) if is_gone(&error) => {}
            opened => return opened,
        }
        // Another object may have got the name since.
        let _change = self.begin_change()?;
        let _names = self.lock_names();
        match ObjectFile::open(&path) {
            Err(error) if is_gone(&error) => {
                self.index.remove(id);
                Ok(None)
            }
            opened => opened,
        }
    }

    fn remove(&self, id: u128) -> io::Result<()> {
        let _change = self.begin_change()?;
        // One that is absent costs no wait for the lock. A file that a start
        // could not read is not in the index, and is removed all the same.
        if self.index.get(id).is_none()
            && fs::symlink_metadata(self.path(id))
                .is_err_and(|error| error.kind() == io::ErrorKind::NotFound)
        {
            return Ok(());
        }
        let _names = self.lock_names();
        self.take_name(id)
    }

    /// Removes an object for one who holds the lock of the names, within a
    /// change.
    fn take_name(&self, id: u128) -> io::Result<()> {
        match fs::remove_file(self.path(id)) {
            Err(error) if error.kind() != io::ErrorKind::NotFound => Err(error),
            _ => {
                self.index.remove(id);
                Ok(())
            }
        }
    }

    /// Makes room when the objects pass the size. When another does so
    /// already, that one goes on until there is room for these too. Whoever
    /// calls this holds a change, once there are any.
    fn evict(&self, now: SystemTime) {
        let mut eviction = self.lock_eviction();
        eviction.asked = eviction.asked.max(Some(now));
        if eviction.is_running {
            return;
        }
        eviction.is_running = true;
        while let Some(now) = eviction.asked.take() {
            drop(eviction);
            self.make_room(now);
            eviction = self.lock_eviction();
        }
        eviction.is_running = false;
    }

    fn lock_eviction(&self) -> MutexGuard<'_, Eviction> {
        self.eviction.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn make_room(&self, now: SystemTime) {
        // A change to the index that waited for the ranks would have every
        // lookup wait behind it.
        let names = self.lock_names();
        if self.index.size() <= self.size {
            return;
        }
        let ranks = self.index.ranks(now);
        drop(names);
        let mut queue = ranks.queue();
        let nine_tenths = self.size - self.size.div_ceil(10);
        let (mut objects, mut bytes) = (0_u64, 0);
        loop {
            let _names = self.lock_names();
            if self.index.size() <= nine_tenths {
                break;
            }
            let Some((id, size)) = queue.pop() else {
                break;
            };
            match self.take_name(id) {
                Ok(()) => {
                    objects += 1;
                    bytes += size;
                }
                Err(error) => tracing::warn!("{}", about("remove", &self.path(id), error)),
            }
        }
        if objects > 0 {
            let left = self.index.size();
            tracing::info!(objects, bytes, left, "made room in the store");
        }
    }
}

/// A file under `tmp/`. It is removed when this is dropped, and the readers
/// learn after it that no more will come.
struct UnfinishedFile {
    files: Arc<Files>,
    id: u128,
    tmp_path: PathBuf,
    /// Whether it has its name in the store, and is no longer under `tmp/`.
    is_named: bool,
    source: Source,
    progress: watch::Sender<Progress>,
}

impl UnfinishedFile {
    fn create(files: Arc<Files>, id: u128, head: Head, meta: &[u8]) -> io::Result<Self> {
        let _change = files.begin_change()?;
        let name = RandomState::new().hash_one(id);
        let tmp_path = files.tmp.join(format!("{name:016x}"));
        let file = File::options()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&tmp_path)?;
        let (progress, receiver) = watch::channel(Progress {
            written: 0,
            is_complete: false,
        });
        let unfinished = Self {
            files,
            id,
            tmp_path,
            is_named: false,
            source: Source {
                file: OpenFile::new(file),
                head: Arc::new(head),
                body_start: (HEADER_LENGTH + meta.len()) as u64,
                progress: receiver,
            },
            progress,
        };
        let start = [&encode_header(meta.len(), UNKNOWN_LENGTH)[..], meta].concat();
        unfinished.source.file.write_all_at(&start, 0)?;
        Ok(unfinished)
    }

    /// Gives the file its name in the store, within a change.
    fn finish(mut self, now: SystemTime, eviction_order: impl FnOnce() -> i32) -> io::Result<()> {
        let Source {
            file,
            head,
            body_start,
            ..
        } = &self.source;
        let body_length = self.progress.borrow().written;
        file.write_all_at(&body_length.to_le_bytes(), BODY_LENGTH_AT)?;
        file.sync_data()?;
        let path = self.files.path(self.id);
        if let Some(dir) = path.parent() {
            fs::create_dir_all(dir)?;
        }
        let _names = self.files.lock_names();
        fs::rename(&self.tmp_path, path)?;
        self.is_named = true;
        self.files.index.insert_with(self.id, || Object {
            size: body_start + body_length,
            state: ObjectState {
                times: head.times,
                failed: None,
            },
            last_used: now,
            eviction_order: Some(eviction_order()),
        });
        Ok(())
    }
}

impl Drop for UnfinishedFile {
    fn drop(&mut self) {
        if self.is_named {
            return;
        }
        let path = mem::take(&mut self.tmp_path);
        let progress = self.progress.clone();
        in_background(move || {
            log_if_left(&path, fs::remove_file(&path));
            drop(progress);
        });
    }
}

/// A file that has ended, open to be read.
struct ObjectFile {
    file: File,
    key: Vec<u8>,
    head: Head,
    body_start: u64,
    body_length: u64,
}

impl ObjectFile {
    /// Opens the file at `path` and reads its head. It gives `None` when the
    /// file is damaged or of another version.
    fn open(path: &Path) -> io::Result<Option<Self>> {
        let file = File::open(path)?;
        let file_length = file.metadata()?.len();
        if file_length < HEADER_LENGTH as u64 {
            return Ok(None);
        }
        let mut header = [0; HEADER_LENGTH];
        file.read_exact_at(&mut header, 0)?;
        let Some((meta_length, body_length)) = decode_header(&header) else {
            return Ok(None);
        };
        let body_start = (HEADER_LENGTH + meta_length) as u64;
        if body_start.checked_add(body_length) != Some(file_length) {
            return Ok(None);
        }
        let mut meta = vec![0; meta_length];
        file.read_exact_at(&mut meta, HEADER_LENGTH as u64)?;
        Ok(decode_meta(&meta).map(|(key, head)| Self {
            file,
            key: key.to_owned(),
            head,
            body_start,
            body_length,
        }))
    }

    fn reader(self) -> Reader {
        let (_, progress) = watch::channel(Progress {
            written: self.body_length,
            is_complete: true,
        });
        Source {
            file: OpenFile::new(self.file),
            head: Arc::new(self.head),
            body_start: self.body_start,
            progress,
        }
        .reader()
    }
}

/// The first 128 bits of the SHA-256 of a key.
fn id(key: &[u8]) -> u128 {
    let hash = Sha256::digest(key);
    u128::from_be_bytes(array::from_fn(|i| hash[i]))
}

fn encode_header(meta_length: usize, body_length: u64) -> Vec<u8> {
    let mut header = MAGIC.to_vec();
    header.extend(VERSION.to_le_bytes());
    header.extend((meta_length as u32).to_le_bytes());
    header.extend(body_length.to_le_bytes());
    header
}

/// The lengths of the meta and of the body, or `None` when the file is of
/// another kind or version or its meta is too large.
fn decode_header(header: &[u8]) -> Option<(usize, u64)> {
    let mut fields = Fields(header);
    if fields.array()? != MAGIC || u32::from_le_bytes(fields.array()?) != VERSION {
        return None;
    }
    let meta_length = u32::from_le_bytes(fields.array()?) as usize;
    let body_length = u64::from_le_bytes(fields.array()?);
    (meta_length <= MAX_META_LENGTH).then_some((meta_length, body_length))
}

fn encode_meta(key: &Key, head: &Head) -> Vec<u8> {
    let mut meta = Vec::new();
    let times = &head.times;
    encode_string(&mut meta, key.as_str().as_bytes());
    for time in [
        times.born,
        times.fresh,
        times.while_revalidate,
        times.if_error,
        times.keep,
    ] {
        meta.extend(nanoseconds(time).to_le_bytes());
    }
    meta.extend(head.status.as_u16().to_le_bytes());
    for (name, value) in &head.headers {
        encode_string(&mut meta, name.as_ref());
        encode_string(&mut meta, value.as_bytes());
    }
    meta
}

/// Adds a string, whose length does not fit only when the meta is too large
/// to be stored.
fn encode_string(meta: &mut Vec<u8>, string: &[u8]) {
    meta.extend((string.len() as u32).to_le_bytes());
    meta.extend(string);
}

/// The key and the head, or `None` when the meta is damaged.
fn decode_meta(meta: &[u8]) -> Option<(&[u8], Head)> {
    let mut fields = Fields(meta);
    let key = fields.string()?;
    let times = Times {
        born: fields.time()?,
        fresh: fields.time()?,
        while_revalidate: fields.time()?,
        if_error: fields.time()?,
        keep: fields.time()?,
    };
    let status = StatusCode::from_u16(u16::from_le_bytes(fields.array()?)).ok()?;
    let mut headers = HeaderMap::new();
    while !fields.0.is_empty() {
        let name = HeaderName::from_bytes(fields.string()?).ok()?;
        let value = HeaderValue::from_bytes(fields.string()?).ok()?;
        headers.try_append(name, value).ok()?;
    }
    let head = Head {
        times,
        status,
        headers,
    };
    Some((key, head))
}

/// What is left to decode.
struct Fields<'a>(&'a [u8]);

impl<'a> Fields<'a> {
    fn array<const N: usize>(&mut self) -> Option<[u8; N]> {
        let (array, rest) = self.0.split_first_chunk()?;
        self.0 = rest;
        Some(*array)
    }

    fn string(&mut self) -> Option<&'a [u8]> {
        let length = u32::from_le_bytes(self.array()?);
        let (string, rest) = self.0.split_at_checked(length as usize)?;
        self.0 = rest;
        Some(string)
    }

    fn time(&mut self) -> Option<SystemTime> {
        time(i128::from_le_bytes(self.array()?))
    }
}

/// The time from 1970, below zero before it.
fn nanoseconds(time: SystemTime) -> i128 {
    match time.duration_since(UNIX_EPOCH) {
        Ok(after) => after.as_nanos() as i128,
        Err(error) => -(error.duration().as_nanos() as i128),
    }
}

/// The time that `nanoseconds` was made from, or `None` when there is none.
fn time(nanoseconds: i128) -> Option<SystemTime> {
    let distance = nanoseconds.unsigned_abs();
    let seconds = u64::try_from(distance / 1_000_000_000).ok()?;
    let distance = Duration::new(seconds, (distance % 1_000_000_000) as u32);
    if nanoseconds < 0 {
        UNIX_EPOCH.checked_sub(distance)
    } else {
        UNIX_EPOCH.checked_add(distance)
    }
}

/// Makes `dir` if there is none, marks it if nothing is in it, and takes the
/// lock on its mark, which is held as long as the file that this gives is
/// open. The error for a directory that has something and no mark says what to
/// do about it.
fn lock(dir: &Path) -> io::Result<File> {
    fs::create_dir_all(dir).map_err(|error| about("make", dir, error))?;
    let mark = dir.join(MARK);
    let entries = list(dir)?;
    if entries.is_empty() {
        fs::write(&mark, MARK_TEXT).map_err(|error| about("write", &mark, error))?;
    } else if !entries
        .iter()
        .any(|(path, file_type)| *path == mark && file_type.is_file())
    {
        let why = "it is not empty and has no file forebay_marker, which marks a cache. \
                   If it is the right directory, write an empty file forebay_marker into it";
        return Err(about("use", dir, io::Error::other(why)));
    }
    let file = File::open(&mark).map_err(|error| about("open", &mark, error))?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(TryLockError::WouldBlock) => {
            let why = io::Error::other("another forebay runs on it");
            Err(about("use", dir, why))
        }
        Err(TryLockError::Error(error)) => Err(about("lock", &mark, error)),
    }
}

fn list(dir: &Path) -> io::Result<Vec<(PathBuf, FileType)>> {
    fs::read_dir(dir)
        .and_then(|entries| {
            entries
                .map(|entry| entry.and_then(|entry| Ok((entry.path(), entry.file_type()?))))
                .collect()
        })
        .map_err(|error| about("list", dir, error))
}

/// The error with what could not be done and where.
fn about(action: &str, path: &Path, error: io::Error) -> io::Error {
    io::Error::new(
        error.kind(),
        format!("cannot {action} {}: {error}", path.display()),
    )
}

/// Says whether a file was removed, and logs why it was not. One that was
/// gone already is not worth a line.
fn log_if_left(path: &Path, removed: io::Result<()>) -> bool {
    match removed {
        Ok(()) => true,
        Err(error) if error.kind() == io::ErrorKind::NotFound => false,
        Err(error) => {
            tracing::warn!("{}", about("remove", path, error));
            false
        }
    }
}

/// Has `work` done in a thread where it may block, and does not wait for it.
/// Outside a runtime it is done at once.
fn in_background(work: impl FnOnce() + Send + 'static) {
    match Handle::try_current() {
        Ok(runtime) => drop(runtime.spawn_blocking(work)),
        Err(_) => work(),
    }
}

/// Does `work` in a thread where it may block.
async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> io::Result<T> + Send + 'static,
) -> io::Result<T> {
    spawn_blocking(work)
        .await
        .unwrap_or_else(|error| Err(io::Error::other(error)))
}

#[cfg(test)]
mod tests {
    use std::{
        collections::{BTreeMap, BTreeSet},
        future::ready,
        os::unix::fs::symlink,
        pin::pin,
        sync::{LazyLock, OnceLock, mpsc},
        thread,
        time::Instant,
    };

    use hyper::header;
    use tempfile::TempDir;
    use tokio::{runtime, sync::Barrier, task::JoinSet, time::timeout};

    use super::*;

    const DAY: Duration = Duration::from_secs(24 * 60 * 60);

    static NOW: LazyLock<SystemTime> =
        LazyLock::new(|| UNIX_EPOCH + Duration::new(1_800_000_000, 123_456_789));

    /// The state of an object that no fetch has failed for.
    fn state(times: Times) -> ObjectState {
        ObjectState {
            times,
            failed: None,
        }
    }

    fn times(born: SystemTime) -> Times {
        Times {
            born,
            fresh: born + DAY,
            while_revalidate: born + 2 * DAY,
            if_error: born + 3 * DAY,
            keep: born + 4 * DAY,
        }
    }

    /// The head of an object that was born an hour ago.
    fn head() -> Head {
        Head {
            times: times(*NOW - Duration::from_secs(3600)),
            status: StatusCode::OK,
            headers: HeaderMap::from_iter([(header::ETAG, HeaderValue::from_static("\"a\""))]),
        }
    }

    fn key(path: &str) -> Key {
        Key::new("www.example.com", path)
    }

    fn open(dir: &TempDir) -> Store {
        Store::open(dir.path(), u64::MAX, *NOW, |_| None).unwrap()
    }

    fn path(store: &Store, key: &Key) -> PathBuf {
        store.files.path(id(key.as_str().as_bytes()))
    }

    /// The paths of the files under `dir`, relative to it, without its mark.
    fn files_in(dir: &Path) -> BTreeSet<String> {
        let mut files = BTreeSet::new();
        let mut dirs = vec![dir.to_owned()];
        while let Some(next) = dirs.pop() {
            for (path, file_type) in list(&next).unwrap() {
                if file_type.is_dir() {
                    dirs.push(path);
                } else if path != dir.join(MARK) {
                    let path = path.strip_prefix(dir).unwrap();
                    files.insert(path.to_str().unwrap().to_owned());
                }
            }
        }
        files
    }

    /// Everything under `dir`: the content of each file, and `None` for a
    /// directory.
    fn tree(dir: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
        let mut tree = BTreeMap::new();
        for (path, file_type) in list(dir).unwrap() {
            if file_type.is_dir() {
                tree.extend(self::tree(&path));
                tree.insert(path, None);
            } else {
                let content = fs::read(&path).unwrap();
                tree.insert(path, Some(content));
            }
        }
        tree
    }

    /// What `future` gives. The test fails when that takes a minute, which
    /// paused time makes no wait at all.
    async fn bounded<F: IntoFuture>(future: F) -> F::Output {
        timeout(Duration::from_secs(60), future)
            .await
            .expect("nothing hangs")
    }

    async fn put(store: &Store, key: &Key, head: Head, parts: &[&[u8]]) {
        let mut writer = store.write(key, head).await.unwrap();
        for part in parts {
            writer.write(Bytes::copy_from_slice(part)).await.unwrap();
        }
        writer.end(*NOW, || 0).await.unwrap();
    }

    /// The next part, or `None` at the end of the body.
    async fn part(reader: &mut Reader) -> Option<Bytes> {
        bounded(reader.part()).await.unwrap()
    }

    /// What is left to read, and how that ends.
    async fn rest(reader: &mut Reader) -> (Vec<u8>, io::Result<()>) {
        let mut rest = Vec::new();
        loop {
            match bounded(reader.part()).await {
                Ok(Some(part)) => {
                    assert!(!part.is_empty(), "a part has something");
                    assert!(part.len() as u64 <= MAX_PART_LENGTH, "a part is bounded");
                    rest.extend(part);
                }
                Ok(None) => return (rest, Ok(())),
                Err(error) => return (rest, Err(error)),
            }
        }
    }

    /// What is left to read of a body that is complete.
    async fn body(mut reader: Reader) -> Vec<u8> {
        let (body, end) = rest(&mut reader).await;
        end.unwrap();
        body
    }

    /// The body of the object with this key, or `None` when there is none.
    async fn stored(store: &Store, key: &Key) -> Option<Vec<u8>> {
        match store.read(key).await.unwrap() {
            Some(reader) => Some(body(reader).await),
            None => None,
        }
    }

    /// Checks that `reader` has nothing to give for now.
    async fn assert_waits(reader: &mut Reader) {
        tokio::select! {
            biased;
            part = reader.part() => panic!("the reader got {part:?}"),
            () = ready(()) => {}
        }
    }

    /// Waits until the file of a writer that is gone is removed.
    async fn assert_given_up(source: &Source) {
        let mut progress = source.progress.clone();
        let never = bounded(progress.wait_for(|_| false)).await;
        assert!(never.is_err());
    }

    #[test]
    fn every_task_can_share_the_store() {
        fn check<T: Send + Sync + Clone + 'static>() {}
        check::<Store>();
        check::<Source>();
    }

    #[test]
    fn a_file_is_named_after_the_hash_of_its_key() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        assert_eq!(
            path(&store, &key("/a?b")),
            dir.path()
                .join("objects/55/5522cc587b9004cb5b6fc6531f07c881")
        );
    }

    #[tokio::test(start_paused = true)]
    async fn an_object_is_read_as_it_was_written() {
        let far = Duration::from_secs(1 << 31);
        let before_1970 = UNIX_EPOCH - Duration::new(1, 1);
        let mut repeated = HeaderMap::new();
        for (name, value) in [
            ("x-b", &b"1"[..]),
            ("link", b"</a>"),
            ("x-a", b""),
            ("link", b"</b>"),
            ("x-latin", b"caf\xe9 \xff"),
            ("link", b"</a>"),
        ] {
            repeated.append(name, HeaderValue::from_bytes(value).unwrap());
        }
        let long = vec![7; 200_001];
        let cases: [(&str, Head, Vec<&[u8]>); 5] = [
            (
                "headers",
                Head {
                    headers: repeated,
                    ..head()
                },
                vec![b"body"],
            ),
            (
                "no headers and no body",
                Head {
                    status: StatusCode::NOT_FOUND,
                    headers: HeaderMap::new(),
                    ..head()
                },
                vec![],
            ),
            ("several parts", head(), vec![b"a", b"", b"bc", b"def"]),
            ("a long part", head(), vec![&long, b"end"]),
            (
                "times",
                Head {
                    times: Times {
                        born: *NOW - far,
                        fresh: before_1970,
                        while_revalidate: UNIX_EPOCH,
                        if_error: *NOW + far + far,
                        keep: *NOW + far + far + 7 * DAY + Duration::from_nanos(1),
                    },
                    ..head()
                },
                vec![b"body"],
            ),
        ];
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        for (name, head, parts) in &cases {
            put(&store, &key(name), head.clone(), parts).await;
        }
        for (when, store) in [("at once", Some(store)), ("after a start", None)] {
            let store = store.unwrap_or_else(|| open(&dir));
            for (name, head, parts) in &cases {
                assert_eq!(
                    store.state(&key(name)),
                    Some(state(head.times)),
                    "{name} {when}"
                );
                let reader = store.read(&key(name)).await.unwrap();
                let reader = reader.unwrap_or_else(|| panic!("{name} is there {when}"));
                assert_eq!(reader.head(), head, "{name} {when}");
                let lines = |head: &Head| -> Vec<_> {
                    let lines = head.headers.iter();
                    lines.map(|(n, v)| (n.clone(), v.clone())).collect()
                };
                assert_eq!(lines(reader.head()), lines(head), "{name} {when}");
                let written = parts.concat();
                assert_eq!(reader.body_length(), Some(written.len() as u64));
                assert!(body(reader).await == written, "{name} {when}");
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_end_is_a_use_and_a_start_counts_the_birth() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        let id = id(key("/").as_str().as_bytes());
        let writer = store.write(&key("/"), head()).await.unwrap();
        writer.end(*NOW, || 7).await.unwrap();
        let object = store.files.index.get(id).unwrap();
        assert_eq!(object.last_used, *NOW);
        assert_eq!(object.eviction_order, Some(7));
        let length = fs::metadata(path(&store, &key("/"))).unwrap().len();
        assert_eq!(object.size, length);

        store.mark_used(&key("/"), *NOW + DAY, -7);
        let used = Object {
            last_used: *NOW + DAY,
            eviction_order: Some(-7),
            ..object
        };
        assert_eq!(store.files.index.get(id), Some(used));
        let born = Object {
            last_used: head().times.born,
            ..object
        };
        drop(store);
        for eviction_order in [Some(3), None] {
            let store = Store::open(dir.path(), u64::MAX, *NOW, |key| {
                assert_eq!(key, "www.example.com/");
                eviction_order
            });
            let expected = Object {
                eviction_order,
                ..born
            };
            let object = store.unwrap().files.index.get(id);
            assert_eq!(object, Some(expected));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_number_of_an_object_is_asked_for_as_it_goes_into_the_index() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        let writer = store.write(&key("/"), head()).await.unwrap();
        let path = path(&store, &key("/"));
        let files = store.files.clone();
        let order = move || {
            assert!(path.exists(), "the file has its name");
            assert!(files.index.is_locked(), "no use can be marked");
            7
        };
        writer.end(*NOW, order).await.unwrap();
        assert_eq!(store.eviction_order(&key("/")), Some(7));
    }

    #[test]
    fn a_key_that_is_no_text_takes_no_route() {
        let dir = TempDir::new().unwrap();
        drop(open(&dir));
        let text = b"www.example.com/a";
        let mut key_bytes = text.to_vec();
        key_bytes[16] = 0xff;
        let mut content = file(&key("/a"), &head());
        let at = content.windows(text.len()).position(|part| part == text);
        content[at.unwrap() + 16] = 0xff;
        let id = id(&key_bytes);
        let name = format!("{id:032x}");
        let objects = dir.path().join("objects").join(&name[..2]);
        fs::create_dir_all(&objects).unwrap();
        fs::write(objects.join(name), content).unwrap();
        let store = Store::open(dir.path(), u64::MAX, *NOW, |_| Some(1)).unwrap();
        assert_eq!(store.files.index.get(id).unwrap().eviction_order, None);
    }

    #[tokio::test(start_paused = true)]
    async fn a_failure_is_noted_until_the_object_is_replaced_or_removed() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        let fine = Some(state(head().times));
        let failed = Some(ObjectState {
            times: head().times,
            failed: Some(*NOW),
        });
        store.mark_failed(&key("/"), *NOW);
        assert_eq!(store.state(&key("/")), None);
        for _ in 0..2 {
            put(&store, &key("/"), head(), &[b"body"]).await;
            assert_eq!(store.state(&key("/")), fine);
            store.mark_failed(&key("/"), *NOW);
            assert_eq!(store.state(&key("/")), failed);
        }
        store.remove(&key("/")).await.unwrap();
        put(&store, &key("/"), head(), &[b"body"]).await;
        assert_eq!(store.state(&key("/")), fine);
        store.mark_failed(&key("/"), *NOW);
        drop(store);
        assert_eq!(open(&dir).state(&key("/")), fine);
    }

    #[tokio::test(start_paused = true)]
    async fn a_reader_follows_the_writer() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        let mut writer = store.write(&key("/"), head()).await.unwrap();
        let mut reader = writer.source().reader();
        assert_eq!(*reader.head(), head());
        for text in ["one", "two"] {
            assert_waits(&mut reader).await;
            assert_eq!(reader.body_length(), None);
            let (part, written) = tokio::join!(part(&mut reader), writer.write(text.into()));
            written.unwrap();
            assert_eq!(part.unwrap(), text);
        }
        assert_waits(&mut reader).await;
        assert_eq!(store.state(&key("/")), None);
        let (end, ended) = tokio::join!(part(&mut reader), writer.end(*NOW, || 0));
        ended.unwrap();
        assert_eq!(end, None);
        assert_eq!(part(&mut reader).await, None, "the end stays the end");
        assert_eq!(reader.body_length(), Some(6));
        assert_eq!(stored(&store, &key("/")).await.unwrap(), b"onetwo");
    }

    #[tokio::test(start_paused = true)]
    async fn a_reader_gives_a_part_of_a_complete_object() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        let long: Vec<u8> = (0..2 * MAX_PART_LENGTH + 5)
            .map(|i| (i % 251) as u8)
            .collect();
        put(&store, &key("/"), head(), &[&long]).await;
        let end = long.len() as u64 - 1;
        for (first, last) in [
            (0, 0),
            (0, end),
            (3, 9),
            (MAX_PART_LENGTH - 1, MAX_PART_LENGTH),
            (1, end - 1),
            (end, end),
        ] {
            let reader = store.read(&key("/")).await.unwrap().unwrap();
            let mut reader = reader.of_part(Part { first, last });
            assert_eq!(reader.written(), long.len() as u64);
            assert_eq!(reader.body_length(), Some(long.len() as u64));
            let (got, ended) = rest(&mut reader).await;
            ended.unwrap();
            let expected = &long[first as usize..=last as usize];
            assert!(got == expected, "{first}-{last} has {} bytes", got.len());
            assert_eq!(part(&mut reader).await, None);
        }
        let reader = store.read(&key("/")).await.unwrap().unwrap();
        let part = Part {
            first: end + 2,
            last: end + 3,
        };
        assert_eq!(body(reader.of_part(part)).await, b"");
    }

    #[tokio::test(start_paused = true)]
    async fn a_reader_of_a_part_waits_for_it_and_ends_before_the_body_does() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        let mut writer = store.write(&key("/"), head()).await.unwrap();
        let (first, last) = (4, 7);
        let mut reader = writer.source().reader().of_part(Part { first, last });
        assert_eq!(reader.written(), 0);
        assert_waits(&mut reader).await;
        for (text, written) in [("on", 2), ("et", 4)] {
            writer.write(text.into()).await.unwrap();
            assert_eq!(reader.written(), written);
            assert_waits(&mut reader).await;
        }
        for text in ["wo", "th"] {
            let (got, written) = tokio::join!(part(&mut reader), writer.write(text.into()));
            written.unwrap();
            assert_eq!(got.unwrap(), text);
        }
        // It waits for nothing after the part, and what becomes of the writer
        // does not matter.
        assert_eq!(part(&mut reader).await, None);
        writer.write("ree".into()).await.unwrap();
        assert_eq!(reader.written(), 11);
        assert_eq!(part(&mut reader).await, None);
        assert_eq!(reader.body_length(), None);
        let source = writer.source();
        drop(writer);
        assert_given_up(&source).await;
        assert_eq!(part(&mut reader).await, None);
        let late = source.reader().of_part(Part { first, last });
        assert_eq!(body(late).await, b"woth");
    }

    #[tokio::test(start_paused = true)]
    async fn a_reader_beyond_what_is_written_learns_that_no_more_will_come() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        let mut writer = store.write(&key("/"), head()).await.unwrap();
        writer.write("one".into()).await.unwrap();
        let source = writer.source();
        let beyond = Part { first: 5, last: 6 };
        let mut waiting = source.reader().of_part(beyond);
        assert_waits(&mut waiting).await;
        drop(writer);
        let mut late = source.reader().of_part(beyond);
        for reader in [&mut waiting, &mut late] {
            let error = bounded(reader.part()).await.unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof);
        }
        // A part that is cut in the middle fails after its beginning.
        let mut cut = source.reader().of_part(Part { first: 1, last: 3 });
        let (got, ended) = rest(&mut cut).await;
        assert_eq!(got, b"ne");
        assert!(ended.is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn readers_in_other_tasks_start_at_the_beginning_at_any_time() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        let mut writer = store.write(&key("/"), head()).await.unwrap();
        let source = writer.source();
        let mut readers = JoinSet::new();
        for text in ["one", "two", "three"] {
            for _ in 0..3 {
                let source = source.clone();
                readers.spawn(async move { body(source.reader()).await });
            }
            writer.write(text.into()).await.unwrap();
        }
        writer.end(*NOW, || 0).await.unwrap();
        readers.spawn(async move { body(source.reader()).await });
        let bodies = readers.join_all().await;
        assert_eq!(bodies.len(), 10);
        for body in bodies {
            assert_eq!(String::from_utf8(body).unwrap(), "onetwothree");
        }
    }

    // Time is not paused: it would stand still while a thread waits for the
    // lock, and a reader that hangs would not be bounded.
    #[tokio::test]
    async fn readers_get_the_end_before_the_file_has_its_name() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        put(&store, &key("/"), head(), &[b"old"]).await;
        let mut writer = store.write(&key("/"), head()).await.unwrap();
        writer.write("new".into()).await.unwrap();
        let source = writer.source();
        let early = source.reader();

        let names = store.files.lock_names();
        let end = tokio::spawn(writer.end(*NOW, || 0));
        assert_eq!(body(early).await, b"new");
        let late = source.reader();
        assert_eq!(late.body_length(), Some(3));
        assert_eq!(body(late).await, b"new");
        assert_eq!(bounded(stored(&store, &key("/"))).await.unwrap(), b"old");
        drop(names);
        bounded(end).await.unwrap().unwrap();
        assert_eq!(stored(&store, &key("/")).await.unwrap(), b"new");
    }

    #[tokio::test(start_paused = true)]
    async fn an_end_goes_on_when_nothing_waits_for_it() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        let writer = store.write(&key("/"), head()).await.unwrap();
        let source = writer.source();
        {
            let mut end = pin!(writer.end(*NOW, || 0));
            tokio::select! {
                biased;
                _ = &mut end => {}
                () = ready(()) => {}
            }
        }
        assert_given_up(&source).await;
        assert_eq!(stored(&store, &key("/")).await.unwrap(), b"");
    }

    #[tokio::test(start_paused = true)]
    async fn a_writer_that_is_dropped_leaves_the_store_as_it_was() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        put(&store, &key("/"), head(), &[b"old"]).await;
        let before = files_in(dir.path());

        let mut writer = store.write(&key("/"), head()).await.unwrap();
        writer.write("new".into()).await.unwrap();
        let source = writer.source();
        let mut reader = source.reader();
        let mut waiting = source.reader();
        assert_eq!(part(&mut waiting).await.unwrap(), "new");
        assert_waits(&mut waiting).await;
        assert_eq!(files_in(dir.path()).len(), before.len() + 1);
        drop(writer);
        assert!(bounded(waiting.part()).await.is_err());
        assert_eq!(files_in(dir.path()), before);
        for reader in [&mut reader, &mut source.reader()] {
            let (body, end) = rest(reader).await;
            assert_eq!(body, b"new");
            assert_eq!(end.unwrap_err().kind(), io::ErrorKind::UnexpectedEof);
            assert_eq!(reader.body_length(), None);
        }
        assert_eq!(stored(&store, &key("/")).await.unwrap(), b"old");
    }

    #[tokio::test(start_paused = true)]
    async fn a_body_is_copied_from_another_object_in_parts() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        let long: Vec<u8> = (0..2 * MAX_COPY_LENGTH + 5)
            .map(|i| (i % 251) as u8)
            .collect();
        put(&store, &key("/"), head(), &[&long]).await;
        let mut old = store.read(&key("/")).await.unwrap().unwrap();
        let mut follower = old.source().reader();
        let start = part(&mut follower).await.unwrap();

        let new_head = Head {
            headers: HeaderMap::new(),
            ..head()
        };
        let mut writer = store.write(&key("/"), new_head.clone()).await.unwrap();
        writer.write("first ".into()).await.unwrap();
        let mut reader = writer.source().reader();
        assert_eq!(part(&mut reader).await.unwrap(), "first ");
        assert_waits(&mut reader).await;
        for part_length in [MAX_COPY_LENGTH, MAX_COPY_LENGTH, 5] {
            assert!(writer.copy(&mut old).await.unwrap());
            let mut copied = 0;
            while copied < part_length {
                copied += part(&mut reader).await.unwrap().len() as u64;
            }
            assert_eq!(copied, part_length);
            assert_waits(&mut reader).await;
        }
        assert!(!writer.copy(&mut old).await.unwrap());
        writer.write(" last".into()).await.unwrap();
        writer.end(*NOW, || 0).await.unwrap();

        assert_eq!(part(&mut reader).await.unwrap(), " last");
        let expected = [b"first ", &long[..], b" last"].concat();
        let new = store.read(&key("/")).await.unwrap().unwrap();
        assert_eq!(*new.head(), new_head);
        assert!(body(new).await == expected, "the copy is another body");
        // One that has begun to read the old object goes on with it.
        let rest = body(follower).await;
        assert!([&start[..], &rest].concat() == long, "the old body changed");
    }

    #[tokio::test(start_paused = true)]
    async fn one_file_is_copied_by_several_at_once() {
        const NAMES: [&str; 4] = ["/a", "/b", "/c", "/d"];
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        let long: Vec<u8> = (0..4 * MAX_COPY_LENGTH).map(|i| (i % 251) as u8).collect();
        put(&store, &key("/"), head(), &[&long]).await;
        let old = store.read(&key("/")).await.unwrap().unwrap();
        let mut copies = JoinSet::new();
        for name in NAMES {
            let mut writer = store.write(&key(name), head()).await.unwrap();
            let mut old = old.source().reader();
            copies.spawn(async move {
                while writer.copy(&mut old).await.unwrap() {}
                writer.end(*NOW, || 0).await.unwrap();
            });
        }
        copies.join_all().await;
        for name in NAMES {
            let copied = stored(&store, &key(name)).await.unwrap();
            assert!(copied == long, "{name} is another body");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_writer_that_could_not_copy_a_part_does_not_end() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        put(&store, &key("/"), head(), &[b"old"]).await;
        let mut old = store.read(&key("/")).await.unwrap().unwrap();
        let file = File::options()
            .write(true)
            .open(path(&store, &key("/")))
            .unwrap();
        file.set_len(file.metadata().unwrap().len() - 1).unwrap();
        let mut writer = store.write(&key("/a"), head()).await.unwrap();
        let mut reader = writer.source().reader();
        let Err(CopyError::NotRead(error)) = writer.copy(&mut old).await else {
            panic!("the old body cannot be read");
        };
        assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof);
        assert!(writer.copy(&mut old).await.is_err());
        assert!(writer.write("more".into()).await.is_err());
        assert!(writer.end(*NOW, || 0).await.is_err());
        assert!(bounded(reader.part()).await.is_err());
        assert_eq!(store.state(&key("/a")), None);
        assert_eq!(files_in(&store.files.tmp), BTreeSet::new());
    }

    #[tokio::test(start_paused = true)]
    async fn a_copy_that_cannot_be_written_is_no_fault_of_the_old_body() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        put(&store, &key("/"), head(), &[b"old"]).await;
        let mut old = store.read(&key("/")).await.unwrap().unwrap();
        let mut writer = store.write(&key("/"), head()).await.unwrap();
        let full = File::options().write(true).open("/dev/full").unwrap();
        writer.file.source.file = OpenFile::new(full);
        let Err(CopyError::NotWritten(error)) = writer.copy(&mut old).await else {
            panic!("the copy cannot be written");
        };
        assert_eq!(error.kind(), io::ErrorKind::StorageFull);
        let again = writer.copy(&mut old).await;
        assert!(matches!(again, Err(CopyError::NotWritten(_))), "{again:?}");
        drop(writer);
        assert_eq!(stored(&store, &key("/")).await.unwrap(), b"old");
    }

    #[test]
    fn a_writer_that_outlives_the_runtime_removes_its_file() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        let runtime = runtime::Runtime::new().unwrap();
        let writer = runtime.block_on(store.write(&key("/"), head())).unwrap();
        drop(runtime);
        assert_eq!(files_in(dir.path()).len(), 1);
        drop(writer);
        assert_eq!(files_in(dir.path()), BTreeSet::new());
    }

    #[tokio::test(start_paused = true)]
    async fn a_writer_that_could_not_write_a_part_does_not_end() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        put(&store, &key("/"), head(), &[b"old"]).await;
        let mut writer = store.write(&key("/"), head()).await.unwrap();
        writer.write("new".into()).await.unwrap();
        let source = writer.source();
        let full = File::options().write(true).open("/dev/full").unwrap();
        writer.file.source.file = OpenFile::new(full);
        let error = writer.write("more".into()).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::StorageFull);
        writer.file.source.file = source.file.clone();
        assert!(writer.write("more".into()).await.is_err());
        assert!(writer.end(*NOW, || 0).await.is_err());
        let (body, end) = rest(&mut source.reader()).await;
        assert_eq!(body, b"new");
        assert!(end.is_err());
        assert_eq!(stored(&store, &key("/")).await.unwrap(), b"old");
        assert_eq!(files_in(&store.files.tmp), BTreeSet::new());
    }

    #[tokio::test(start_paused = true)]
    async fn a_body_that_ends_without_being_stored_is_whole_for_its_readers() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        for before in [None, Some(&b"old"[..])] {
            if let Some(old) = before {
                put(&store, &key("/"), head(), &[old]).await;
            }
            let mut writer = store.write(&key("/"), head()).await.unwrap();
            let source = writer.source();
            let mut reader = source.reader();
            writer.write("one".into()).await.unwrap();
            assert_eq!(part(&mut reader).await.unwrap(), "one");
            writer.write("two".into()).await.unwrap();
            writer.end_without_storing().unwrap();
            assert_eq!(body(reader).await, b"two");
            assert_given_up(&source).await;
            assert_eq!(body(source.reader()).await, b"onetwo");
            assert_eq!(files_in(&store.files.tmp), BTreeSet::new());
            assert_eq!(stored(&store, &key("/")).await.as_deref(), before);
            let is_there = store.state(&key("/")).is_some();
            assert_eq!(is_there, before.is_some());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_body_that_misses_a_part_does_not_end_without_being_stored() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        let mut writer = store.write(&key("/"), head()).await.unwrap();
        let source = writer.source();
        drop(writer.write("text".into()));
        assert!(writer.end_without_storing().is_err());
        assert!(rest(&mut source.reader()).await.1.is_err());
    }

    /// A runtime that does one piece of work on files at a time.
    fn runtime_with_one_thread() -> runtime::Runtime {
        runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_time()
            .build()
            .unwrap()
    }

    /// Drops `future` when its work on files has been handed to the only
    /// thread and has not begun.
    async fn cut_short(future: impl Future) {
        let (release, released) = mpsc::channel::<()>();
        let busy = spawn_blocking(move || released.recv());
        tokio::select! {
            biased;
            _ = future => panic!("the only thread is busy"),
            () = ready(()) => {}
        }
        drop(release);
        assert!(busy.await.unwrap().is_err());
    }

    #[test]
    fn a_part_that_was_not_waited_for_breaks_the_writer() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        runtime_with_one_thread().block_on(async {
            for is_polled in [true, false] {
                let mut writer = store.write(&key("/"), head()).await.unwrap();
                writer.write("one".into()).await.unwrap();
                let write = writer.write("cut".into());
                if is_polled {
                    cut_short(write).await;
                } else {
                    drop(write);
                }
                assert!(writer.write("more".into()).await.is_err());
                assert!(writer.end(*NOW, || 0).await.is_err());
                assert_eq!(store.state(&key("/")), None);
            }
        });
    }

    #[test]
    fn a_part_that_was_not_waited_for_is_read_again() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        runtime_with_one_thread().block_on(async {
            let mut writer = store.write(&key("/"), head()).await.unwrap();
            writer.write("one".into()).await.unwrap();
            let mut reader = writer.source().reader();
            cut_short(reader.part()).await;
            writer.write("two".into()).await.unwrap();
            writer.end(*NOW, || 0).await.unwrap();
            assert_eq!(reader.part().await.unwrap().unwrap(), "onetwo");
            assert_eq!(reader.part().await.unwrap(), None);
        });
    }

    #[tokio::test(start_paused = true)]
    async fn a_file_does_not_say_how_long_its_body_is_before_the_end() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        let mut writer = store.write(&key("/"), head()).await.unwrap();
        writer.write("body".into()).await.unwrap();
        let header = |path: &Path| fs::read(path).unwrap()[..HEADER_LENGTH].to_vec();
        let meta_length = encode_meta(&key("/"), &head()).len();
        assert_eq!(
            header(&writer.file.tmp_path),
            encode_header(meta_length, u64::MAX)
        );
        writer.end(*NOW, || 0).await.unwrap();
        assert_eq!(
            header(&path(&store, &key("/"))),
            encode_header(meta_length, 4)
        );
    }

    #[test]
    fn a_writer_that_was_not_waited_for_leaves_no_file() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        runtime_with_one_thread().block_on(async {
            cut_short(store.write(&key("/"), head())).await;
            // The thread has made the file after the first, and removed it
            // after the second.
            for _ in 0..2 {
                spawn_blocking(|| ()).await.unwrap();
            }
        });
        assert_eq!(files_in(dir.path()), BTreeSet::new());
    }

    /// How many files under `dir` this process has open, without its mark.
    fn open_files(dir: &Path) -> usize {
        list(Path::new("/proc/self/fd"))
            .unwrap()
            .iter()
            .filter(|(fd, _)| {
                fs::read_link(fd).is_ok_and(|file| file.starts_with(dir) && file != dir.join(MARK))
            })
            .count()
    }

    #[test]
    fn a_file_is_closed_in_a_thread_that_may_block() {
        /// Drops the last that has a file under `dir` open.
        async fn check(dir: &TempDir, name: &str, last: impl Sized) {
            spawn_blocking(|| ()).await.unwrap();
            assert_eq!(open_files(dir.path()), 1, "{name}");
            let (release, released) = mpsc::channel::<()>();
            let busy = spawn_blocking(move || released.recv());
            drop(last);
            assert_eq!(open_files(dir.path()), 1, "{name}, with no thread free");
            drop(release);
            assert!(busy.await.unwrap().is_err());
            spawn_blocking(|| ()).await.unwrap();
            assert_eq!(open_files(dir.path()), 0, "{name}, with a thread free");
        }
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        runtime_with_one_thread().block_on(async {
            let writer = store.write(&key("/"), head()).await.unwrap();
            check(&dir, "a writer", writer).await;
            let writer = store.write(&key("/"), head()).await.unwrap();
            let source = writer.source();
            writer.end(*NOW, || 0).await.unwrap();
            check(&dir, "a source", source).await;
            let reader = store.read(&key("/")).await.unwrap().unwrap();
            check(&dir, "a reader", reader).await;
        });
    }

    #[tokio::test(start_paused = true)]
    async fn a_file_that_does_not_get_its_name_is_removed() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        fs::create_dir_all(path(&store, &key("/"))).unwrap();
        let mut writer = store.write(&key("/"), head()).await.unwrap();
        writer.write("new".into()).await.unwrap();
        let source = writer.source();
        assert!(writer.end(*NOW, || 0).await.is_err());
        assert_eq!(body(source.reader()).await, b"new");
        assert_eq!(store.state(&key("/")), None);
        assert_given_up(&source).await;
        assert_eq!(files_in(dir.path()), BTreeSet::new());
    }

    #[tokio::test(start_paused = true)]
    async fn a_reader_reads_to_the_end_what_is_replaced_or_removed() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        let old = vec![1; 200_000];
        put(&store, &key("/"), head(), &[&old]).await;
        let first = store.read(&key("/")).await.unwrap().unwrap();
        let mut second = store.read(&key("/")).await.unwrap().unwrap();
        let begin = part(&mut second).await.unwrap();

        let new_head = Head {
            times: times(*NOW),
            status: StatusCode::GONE,
            headers: HeaderMap::new(),
        };
        put(&store, &key("/"), new_head.clone(), &[b"new"]).await;
        assert_eq!(store.state(&key("/")), Some(state(new_head.times)));
        let new = store.read(&key("/")).await.unwrap().unwrap();
        assert_eq!(*new.head(), new_head);
        store.remove(&key("/")).await.unwrap();
        assert_eq!(store.state(&key("/")), None);
        assert!(store.read(&key("/")).await.unwrap().is_none());
        assert_eq!(files_in(dir.path()), BTreeSet::new());

        assert_eq!(body(new).await, b"new");
        assert_eq!(*first.head(), head());
        assert!(body(first).await == old);
        assert!([&begin[..], &body(second).await].concat() == old);
    }

    #[tokio::test(start_paused = true)]
    async fn an_object_that_is_absent_is_removed_without_an_error() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        store.remove(&key("/")).await.unwrap();
        put(&store, &key("/"), head(), &[]).await;
        fs::remove_file(path(&store, &key("/"))).unwrap();
        store.remove(&key("/")).await.unwrap();
        assert_eq!(store.state(&key("/")), None);
    }

    // Time is not paused, so that a removal that hangs is bounded.
    #[tokio::test]
    async fn the_removal_of_an_absent_object_does_not_wait_for_a_change_of_names() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        put(&store, &key("/"), head(), &[]).await;
        let names = store.files.lock_names();
        let absent = key("/absent");
        let removed = timeout(Duration::from_secs(10), store.remove(&absent)).await;
        removed.expect("nothing is waited for").unwrap();
        drop(names);
        assert!(store.state(&key("/")).is_some());
    }

    #[tokio::test(start_paused = true)]
    async fn a_file_that_the_index_does_not_have_is_removed_too() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        let path = path(&store, &key("/"));
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, file(&key("/"), &head())).unwrap();
        store.remove(&key("/")).await.unwrap();
        assert!(!path.exists());
    }

    #[tokio::test(start_paused = true)]
    async fn an_object_whose_file_is_gone_is_absent_and_forgotten() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        put(&store, &key("/"), head(), &[b"body"]).await;
        fs::remove_file(path(&store, &key("/"))).unwrap();
        assert_eq!(store.state(&key("/")), Some(state(head().times)));
        assert_eq!(stored(&store, &key("/")).await, None);
        assert_eq!(store.state(&key("/")), None);
        assert_eq!(store.files.index.size(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn the_file_of_another_key_is_absent() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        put(&store, &key("/a"), head(), &[b"a"]).await;
        put(&store, &key("/b"), head(), &[b"b"]).await;
        fs::copy(path(&store, &key("/a")), path(&store, &key("/b"))).unwrap();
        let b = id(key("/b").as_str().as_bytes());
        let before = store.files.index.get(b);
        let read = store.read(&key("/b")).await.unwrap();
        assert!(read.is_none());
        assert_eq!(store.files.index.get(b), before, "it is not marked as used");
        assert_eq!(stored(&store, &key("/a")).await.unwrap(), b"a");
        put(&store, &key("/b"), head(), &[b"b"]).await;
        assert_eq!(stored(&store, &key("/b")).await.unwrap(), b"b");
    }

    #[tokio::test(start_paused = true)]
    async fn the_index_describes_the_file_whatever_the_order_of_changes() {
        const CHANGES: usize = 24;
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        let id = id(key("/").as_str().as_bytes());
        for round in 0..200 {
            let mut changes = JoinSet::new();
            let barrier = Arc::new(Barrier::new(CHANGES));
            for change in 0..CHANGES {
                let (store, barrier) = (store.clone(), barrier.clone());
                if change % 4 > 0 {
                    changes.spawn(async move {
                        barrier.wait().await;
                        store.remove(&key("/")).await
                    });
                    continue;
                }
                let mut writer = store.write(&key("/"), head()).await.unwrap();
                writer.write(vec![0; change].into()).await.unwrap();
                changes.spawn(async move {
                    barrier.wait().await;
                    writer.end(*NOW, || 0).await
                });
            }
            for changed in changes.join_all().await {
                changed.unwrap();
            }
            let in_index = store.files.index.get(id).map(|object| object.size);
            let on_disk = fs::metadata(path(&store, &key("/"))).ok();
            let on_disk = on_disk.map(|metadata| metadata.len());
            assert_eq!(in_index, on_disk, "in round {round}");
            assert_eq!(store.files.index.size(), on_disk.unwrap_or(0));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_meta_above_1_mib_is_refused() {
        let with_value = |length| Head {
            headers: HeaderMap::from_iter([(
                header::ETAG,
                HeaderValue::from_bytes(&vec![b'a'; length]).unwrap(),
            )]),
            ..head()
        };
        let most = (1 << 20) - encode_meta(&key("/"), &with_value(0)).len();
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        put(&store, &key("/"), with_value(most), &[b"body"]).await;
        let Err(error) = store.write(&key("/"), with_value(most + 1)).await else {
            panic!("a meta of a byte more is written");
        };
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(files_in(dir.path()).len(), 1);
        drop(store);
        assert_eq!(stored(&open(&dir), &key("/")).await.unwrap(), b"body");
    }

    #[test]
    fn a_start_makes_the_directory_and_fails_when_it_cannot() {
        let dir = TempDir::new().unwrap();
        let cache = dir.path().join("a/cache");
        Store::open(&cache, u64::MAX, *NOW, |_| None).unwrap();
        assert!(cache.join("objects").is_dir() && cache.join("tmp").is_dir());

        fs::remove_dir(cache.join("tmp")).unwrap();
        fs::write(cache.join("tmp"), "").unwrap();
        let Err(error) = Store::open(&cache, u64::MAX, *NOW, |_| None) else {
            panic!("the store opens without its directory");
        };
        let start = format!("cannot make {}: ", cache.join("tmp").display());
        assert!(error.to_string().starts_with(&start), "{error}");
    }

    #[test]
    fn a_start_marks_a_directory_that_it_makes_or_finds_empty() {
        let dir = TempDir::new().unwrap();
        let empty = dir.path().join("empty");
        fs::create_dir(&empty).unwrap();
        for cache in [dir.path().join("a/b"), empty] {
            for _ in 0..2 {
                let store = Store::open(&cache, u64::MAX, *NOW, |_| None).unwrap();
                assert_eq!(store.files.index.size(), 0);
                let expected = BTreeMap::from([
                    (cache.join("forebay_marker"), Some(MARK_TEXT.into())),
                    (cache.join("objects"), None),
                    (cache.join("tmp"), None),
                ]);
                assert_eq!(tree(&cache), expected);
            }
        }
    }

    #[test]
    fn a_directory_with_something_and_no_mark_is_refused_and_stays_as_it_was() {
        let elsewhere = TempDir::new().unwrap();
        let target = elsewhere.path().join("file");
        fs::write(&target, "of somebody else").unwrap();
        for (dirs, file, link) in [
            (vec!["lost+found"], None, None),
            (vec![], Some("file"), None),
            (vec!["objects/00"], Some("objects/00/file"), None),
            (vec!["objects", "tmp"], Some("tmp/file"), None),
            (vec![], Some("forebay"), None),
            (vec!["forebay_marker"], Some("forebay_marker/file"), None),
            (vec![], None, Some("forebay_marker")),
        ] {
            let dir = TempDir::new().unwrap();
            for name in &dirs {
                fs::create_dir_all(dir.path().join(name)).unwrap();
            }
            if let Some(name) = file {
                fs::write(dir.path().join(name), "of somebody else").unwrap();
            }
            if let Some(name) = link {
                symlink(&target, dir.path().join(name)).unwrap();
            }
            let before = tree(dir.path());
            let Err(error) = Store::open(dir.path(), u64::MAX, *NOW, |_| None) else {
                panic!("the store opens with {dirs:?}, {file:?} and a link {link:?}");
            };
            let expected = format!(
                "cannot use {}: it is not empty and has no file forebay_marker, which marks a \
                 cache. If it is the right directory, write an empty file forebay_marker into it",
                dir.path().display()
            );
            assert_eq!(error.to_string(), expected);
            assert_eq!(tree(dir.path()), before);
        }
    }

    #[test]
    fn a_start_takes_a_directory_with_the_mark_whatever_else_is_in_it() {
        let dir = TempDir::new().unwrap();
        let path = |name| dir.path().join(name);
        fs::write(path("forebay_marker"), "").unwrap();
        fs::create_dir(path("lost+found")).unwrap();
        fs::write(path("file"), "of somebody else").unwrap();
        let mut expected = tree(dir.path());
        open(&dir);
        expected.extend([(path("objects"), None), (path("tmp"), None)]);
        assert_eq!(tree(dir.path()), expected);
    }

    /// Checks that no store opens in `dir`, and that the try changes nothing.
    #[track_caller]
    fn assert_taken(dir: &Path) {
        let before = tree(dir);
        let Err(error) = Store::open(dir, u64::MAX, *NOW, |_| None) else {
            panic!("a second store opens");
        };
        let expected = format!("cannot use {}: another forebay runs on it", dir.display());
        assert_eq!(error.to_string(), expected);
        assert_eq!(tree(dir), before);
    }

    #[tokio::test(start_paused = true)]
    async fn a_directory_has_one_store_until_its_last_clone_is_dropped() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        put(&store, &key("/"), head(), &[b"old"]).await;
        let mut writer = store.write(&key("/"), head()).await.unwrap();
        writer.write("new".into()).await.unwrap();
        fs::write(dir.path().join("objects/stray"), "").unwrap();
        assert_eq!(files_in(&store.files.tmp).len(), 1);
        assert_taken(dir.path());

        let clone = store.clone();
        drop(store);
        assert_taken(dir.path());
        drop(clone);
        // The writer is still there.
        let store = open(&dir);
        assert!(writer.end(*NOW, || 0).await.is_err());
        assert_eq!(stored(&store, &key("/")).await.unwrap(), b"old");
    }

    #[tokio::test(start_paused = true)]
    async fn a_store_that_is_closed_leaves_the_directory_to_the_next() {
        let dir = TempDir::new().unwrap();
        let closed = open(&dir);
        for key in [key("/"), key("/gone")] {
            put(&closed, &key, head(), &[b"old"]).await;
        }
        let old = closed.read(&key("/")).await.unwrap().unwrap();
        let mut writers = Vec::new();
        // The directory of the second is not there yet.
        for key in [key("/"), key("/late")] {
            let mut writer = closed.write(&key, head()).await.unwrap();
            writer.write("late".into()).await.unwrap();
            writers.push(writer);
        }
        let late = writers[1].source().reader();
        closed.close().await;

        let store = open(&dir);
        put(&store, &key("/"), head(), &[b"new"]).await;
        store.remove(&key("/gone")).await.unwrap();
        let before = tree(dir.path());
        let read = closed.read(&key("/gone")).await;
        let write = closed.write(&key("/"), head()).await;
        let mut errors = vec![
            closed.remove(&key("/")).await.unwrap_err(),
            write.err().expect("a closed store starts no writer"),
            read.err().expect("the file is gone"),
        ];
        for writer in writers {
            errors.push(writer.end(*NOW, || 0).await.unwrap_err());
        }
        for error in errors {
            assert_eq!(error.to_string(), "the store is closed");
        }
        assert_eq!(tree(dir.path()), before);
        assert_eq!(stored(&closed, &key("/")).await.unwrap(), b"new");
        drop(closed);
        assert_taken(dir.path());
        assert_eq!(stored(&store, &key("/")).await.unwrap(), b"new");
        assert_eq!(body(old).await, b"old");
        assert_eq!(body(late).await, b"late");
    }

    #[test]
    fn a_store_closes_after_a_writer_that_has_begun_to_end() {
        type Close = fn(Store);
        let closes: [(&str, Close); 2] = [
            ("closed", |store| {
                runtime_with_one_thread().block_on(store.close());
            }),
            ("dropped", drop),
        ];
        for (how, close) in closes {
            let dir = TempDir::new().unwrap();
            let store = open(&dir);
            let files = store.files.clone();
            runtime_with_one_thread().block_on(async {
                let mut writer = store.write(&key("/"), head()).await.unwrap();
                writer.write("body".into()).await.unwrap();
                let reader = writer.source().reader();
                // The only thread is busy, so the file does not get its name.
                let (release, released) = mpsc::channel::<()>();
                let busy = spawn_blocking(move || released.recv());
                let mut end = pin!(writer.end(*NOW, || 0));
                tokio::select! {
                    biased;
                    _ = &mut end => panic!("the only thread is busy"),
                    () = ready(()) => {}
                }
                assert_eq!(reader.body_length(), Some(4), "the readers know");
                let closing = thread::spawn(move || close(store));
                while files.begin_change().is_ok() {
                    thread::yield_now();
                }
                assert_taken(dir.path());
                assert!(!closing.is_finished(), "{how}");
                drop(release);
                assert!(busy.await.unwrap().is_err());
                bounded(end).await.unwrap();
                closing.join().unwrap();
            });
            let store = open(&dir);
            let stored = runtime_with_one_thread().block_on(stored(&store, &key("/")));
            assert_eq!(stored.unwrap(), b"body", "{how}");
        }
    }

    #[test]
    fn a_start_empties_tmp() {
        let dir = TempDir::new().unwrap();
        open(&dir);
        let tmp = dir.path().join("tmp");
        fs::write(tmp.join("file"), "left").unwrap();
        fs::create_dir(tmp.join("dir")).unwrap();
        fs::write(tmp.join("dir/file"), "left").unwrap();
        open(&dir);
        assert!(list(&tmp).unwrap().is_empty());
    }

    /// The file of an object with the body `body`.
    fn file(key: &Key, head: &Head) -> Vec<u8> {
        let meta = encode_meta(key, head);
        [&encode_header(meta.len(), 4), &meta[..], b"body"].concat()
    }

    fn keep(keep: SystemTime) -> Head {
        let times = Times {
            keep,
            ..head().times
        };
        Head { times, ..head() }
    }

    #[tokio::test(start_paused = true)]
    async fn a_start_removes_only_the_files_that_are_no_object() {
        fn edit<const N: usize>(at: usize, bytes: [u8; N]) -> impl Fn(&mut Vec<u8>) {
            move |file| file[at..at + N].copy_from_slice(&bytes)
        }
        type Damage<'a> = &'a dyn Fn(&mut Vec<u8>);
        let key_at = HEADER_LENGTH + 4;
        let status_at = key_at + "www.example.com/00".len() + 5 * 16;
        let damages: [(&str, Damage); 17] = [
            ("empty", &|file| file.clear()),
            ("cut short in its header", &|file| file.truncate(23)),
            ("cut short after its header", &|file| file.truncate(24)),
            ("cut short in its meta", &|file| file.truncate(60)),
            ("cut short in its body", &|file| {
                file.pop();
            }),
            ("longer than it says", &|file| file.push(0)),
            ("another magic number", &edit(0, *b"F")),
            ("an older version", &edit(8, 0_u32.to_le_bytes())),
            ("a newer version", &edit(8, 2_u32.to_le_bytes())),
            ("a huge meta", &edit(12, u32::MAX.to_le_bytes())),
            ("a body that has not ended", &edit(16, [0xff; 8])),
            (
                "a body that overflows",
                &edit(16, (u64::MAX - 9).to_le_bytes()),
            ),
            ("a key that is too long", &edit(24, u32::MAX.to_le_bytes())),
            ("another key", &edit(key_at, *b"x")),
            ("no status", &edit(status_at, [0, 0])),
            ("a header without a name", &edit(status_at + 2, [0; 4])),
            (
                "a header that is cut short",
                &edit(status_at + 2 + 4 + 4, [4]),
            ),
        ];
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        let put_file = |key: &Key, bytes: Vec<u8>| {
            let path = path(&store, key);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, bytes).unwrap();
        };

        put_file(&key("/whole"), file(&key("/whole"), &head()));
        let soon = *NOW + Duration::from_nanos(1);
        put_file(&key("/kept"), file(&key("/kept"), &keep(soon)));
        let elsewhere = dir.path().join("elsewhere");
        fs::write(&elsewhere, file(&key("/link"), &head())).unwrap();
        let whole = files_in(dir.path());
        assert_eq!(whole.len(), 3);
        let mut damaged = Vec::new();
        for (number, (name, damage)) in damages.iter().enumerate() {
            let key = key(&format!("/{number:02}"));
            let mut bytes = file(&key, &head());
            damage(&mut bytes);
            put_file(&key, bytes);
            damaged.push((*name, key));
        }
        let large = Head {
            headers: HeaderMap::from_iter([(
                header::ETAG,
                HeaderValue::from_bytes(&[b'a'; 1 << 20]).unwrap(),
            )]),
            ..head()
        };
        for (name, head) in [
            ("past its keep time", keep(*NOW)),
            ("a meta above 1 MiB", large),
        ] {
            put_file(&key(name), file(&key(name), &head));
            damaged.push((name, key(name)));
        }
        let object = file(&key("/whole"), &head());
        fs::write(store.files.objects.join("stray"), &object).unwrap();
        let deeper = path(&store, &key("/whole")).with_file_name("deeper");
        fs::create_dir(&deeper).unwrap();
        fs::write(deeper.join("stray"), &object).unwrap();
        let link = path(&store, &key("/link"));
        fs::create_dir_all(link.parent().unwrap()).unwrap();
        symlink(&elsewhere, &link).unwrap();

        drop(store);
        let store = open(&dir);
        for (name, key) in &damaged {
            assert!(!path(&store, key).exists(), "{name} is removed");
            assert_eq!(store.state(key), None, "{name} is not in the index");
        }
        assert_eq!(files_in(dir.path()), whole);
        assert_eq!(stored(&store, &key("/whole")).await.unwrap(), b"body");
        assert_eq!(store.state(&key("/whole")), Some(state(head().times)));
        assert_eq!(store.state(&key("/kept")), Some(state(keep(soon).times)));
        assert_eq!(
            store.files.index.size(),
            (object.len() + file(&key("/kept"), &keep(soon)).len()) as u64
        );
    }

    /// The objects of the tests of eviction, whose files are all of one size.
    const SMALL: [&str; 11] = [
        "/0", "/1", "/2", "/3", "/4", "/5", "/6", "/7", "/8", "/9", "/a",
    ];

    /// The size of the file of one of `SMALL`.
    fn small_size() -> u64 {
        file(&key(SMALL[0]), &head()).len() as u64
    }

    fn after(seconds: usize) -> SystemTime {
        *NOW + Duration::from_secs(seconds as u64)
    }

    /// Stores one of `SMALL`, whose body ends at `now`.
    async fn put_small(store: &Store, name: &str, head: Head, now: SystemTime) {
        let mut writer = store.write(&key(name), head).await.unwrap();
        writer.write("body".into()).await.unwrap();
        writer.end(now, || 0).await.unwrap();
    }

    /// Which of `SMALL` the store has. Checks that the files are those of the
    /// index, and nothing else. Once a store is closed, no removal runs.
    #[track_caller]
    fn left(store: &Store) -> Vec<&'static str> {
        let is_there = |name: &&str| store.state(&key(name)).is_some();
        let left: Vec<_> = SMALL.into_iter().filter(is_there).collect();
        for name in SMALL {
            let path = path(store, &key(name));
            assert_eq!(path.is_file(), left.contains(&name), "the file of {name}");
        }
        assert_eq!(files_in(&store.files.objects).len(), left.len());
        assert_eq!(files_in(&store.files.tmp), BTreeSet::new());
        assert_eq!(store.files.index.size(), left.len() as u64 * small_size());
        left
    }

    #[tokio::test(start_paused = true)]
    async fn objects_that_pass_the_size_make_room_down_to_nine_tenths_of_it() {
        for (size, most, first_left) in [
            (10 * small_size(), 10, 2),
            (10 * small_size() - 1, 9, 2),
            (2 * small_size(), 2, 2),
        ] {
            let dir = TempDir::new().unwrap();
            let store = Store::open(dir.path(), size, *NOW, |_| None).unwrap();
            for (i, name) in SMALL[..most].iter().enumerate() {
                put_small(&store, name, head(), after(i)).await;
            }
            assert_eq!(left(&store), SMALL[..most], "at or below {size}");
            put_small(&store, SMALL[most], head(), after(most)).await;
            store.close().await;
            assert_eq!(left(&store), SMALL[first_left..=most], "above {size}");
        }
    }

    #[test]
    fn an_object_past_its_keep_time_goes_before_one_used_longer_ago() {
        // With one thread, the room for an object is made before the next one.
        runtime_with_one_thread().block_on(async {
            for (now, expected) in [
                (99, &SMALL[2..]),
                (100, &["/0", "/1", "/2", "/3", "/4", "/5", "/7", "/9", "/a"]),
            ] {
                let dir = TempDir::new().unwrap();
                let store = Store::open(dir.path(), 10 * small_size(), *NOW, |_| None).unwrap();
                for (i, name) in SMALL[..10].iter().enumerate() {
                    let head = match *name {
                        "/6" | "/8" => keep(after(100)),
                        _ => head(),
                    };
                    put_small(&store, name, head, after(i)).await;
                }
                put_small(&store, "/a", head(), after(now)).await;
                store.close().await;
                assert_eq!(left(&store), expected, "after {now} seconds");
            }
        });
    }

    #[tokio::test(start_paused = true)]
    async fn an_object_that_was_used_later_stays_longer() {
        let dir = TempDir::new().unwrap();
        let store = Store::open(dir.path(), 10 * small_size(), *NOW, |_| None).unwrap();
        for (i, name) in SMALL[..10].iter().enumerate() {
            put_small(&store, name, head(), after(i)).await;
        }
        for (name, now) in [("/1", 20), ("/0", 21)] {
            store.mark_used(&key(name), after(now), 0);
        }
        put_small(&store, "/a", head(), after(22)).await;
        store.close().await;
        let expected = ["/0", "/1", "/4", "/5", "/6", "/7", "/8", "/9", "/a"];
        assert_eq!(left(&store), expected);
    }

    #[tokio::test(start_paused = true)]
    async fn a_start_with_a_smaller_size_removes_those_born_first() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        for (i, name) in SMALL.iter().enumerate() {
            let times = times(*NOW - Duration::from_secs(i as u64));
            put_small(&store, name, Head { times, ..head() }, after(i)).await;
        }
        drop(store);
        for (size, expected) in [(11, 11), (10, 9), (9, 9), (5, 4)] {
            let store = Store::open(dir.path(), size * small_size(), after(20), |_| None).unwrap();
            assert_eq!(left(&store), SMALL[..expected], "with room for {size}");
        }
    }

    /// The `eviction_order` of some of `SMALL` in a test.
    fn order_of(name: &str) -> Option<i32> {
        match name {
            "/2" | "/5" => Some(-1),
            "/4" => None,
            "/7" => Some(1),
            _ => Some(0),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn room_is_made_by_the_order_and_then_by_the_use() {
        let dir = TempDir::new().unwrap();
        let store = Store::open(dir.path(), 10 * small_size(), *NOW, |_| None).unwrap();
        for (i, name) in SMALL[..10].iter().enumerate() {
            let mut writer = store.write(&key(name), head()).await.unwrap();
            writer.write("body".into()).await.unwrap();
            let order = order_of(name).unwrap_or(-2);
            writer.end(after(i), move || order).await.unwrap();
        }
        // The last use of one of a low number does not keep it.
        store.mark_used(&key("/2"), after(20), -1);
        put_small(&store, "/a", head(), after(21)).await;
        store.close().await;
        let expected = ["/0", "/1", "/2", "/3", "/6", "/7", "/8", "/9", "/a"];
        assert_eq!(left(&store), expected);
    }

    #[tokio::test(start_paused = true)]
    async fn a_start_makes_room_by_the_order_that_it_is_given() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        for (i, name) in SMALL.iter().enumerate() {
            let times = times(*NOW - Duration::from_secs(i as u64));
            put_small(&store, name, Head { times, ..head() }, after(i)).await;
        }
        drop(store);
        let gone = [
            "/4", "/5", "/2", "/a", "/9", "/8", "/6", "/3", "/1", "/0", "/7",
        ];
        for (size, count) in [(10, 2), (9, 2), (8, 4), (6, 6), (1, 11)] {
            let store = Store::open(dir.path(), size * small_size(), after(20), |key| {
                order_of(key.strip_prefix("www.example.com").unwrap())
            });
            let mut expected = SMALL.to_vec();
            expected.retain(|name| !gone[..count].contains(name));
            assert_eq!(left(&store.unwrap()), expected, "with room for {size}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_object_above_nine_tenths_of_the_size_goes_after_everything_else() {
        let size = 10 * small_size();
        for length in [size * 9 / 10, size, 100_000] {
            let dir = TempDir::new().unwrap();
            let store = Store::open(dir.path(), size, *NOW, |_| None).unwrap();
            for name in &SMALL[..3] {
                put_small(&store, name, head(), *NOW).await;
            }
            let large = vec![7; length as usize];
            let mut writer = store.write(&key("/large"), head()).await.unwrap();
            let reader = writer.source().reader();
            writer.write(large.clone().into()).await.unwrap();
            let source = writer.source();
            writer.end(after(1), || 0).await.unwrap();
            store.close().await;
            assert!(left(&store).is_empty(), "after one of {length} bytes");
            assert_eq!(store.state(&key("/large")), None);
            assert!(body(reader).await == large);
            assert!(body(source.reader()).await == large);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_reader_reads_to_the_end_what_made_room() {
        let dir = TempDir::new().unwrap();
        let store = Store::open(dir.path(), 200_000, *NOW, |_| None).unwrap();
        let old = vec![1; 150_000];
        put(&store, &key("/old"), head(), &[&old]).await;
        let mut reader = store.read(&key("/old")).await.unwrap().unwrap();
        let begin = part(&mut reader).await.unwrap();
        let mut writer = store.write(&key("/new"), head()).await.unwrap();
        writer.write(vec![2; 100_000].into()).await.unwrap();
        writer.end(after(1), || 0).await.unwrap();
        store.close().await;
        assert!(!path(&store, &key("/old")).exists());
        assert!(store.state(&key("/new")).is_some());
        assert!([&begin[..], &body(reader).await].concat() == old);
    }

    /// A thread that a test waits for.
    #[derive(Default)]
    struct Waiter(OnceLock<PathBuf>);

    impl Waiter {
        /// Does `work` in the thread that calls this, which the test sees from
        /// here on.
        fn run<T>(&self, work: impl FnOnce() -> T) -> T {
            let thread = fs::read_link("/proc/thread-self").unwrap();
            self.0.set(Path::new("/proc").join(thread)).unwrap();
            work()
        }

        /// Returns when the thread waits for a lock: it sleeps, and does so
        /// each of many times that it is looked at.
        #[track_caller]
        fn sleeps(&self) {
            let sleeps = || {
                let Some(thread) = self.0.get() else {
                    return false;
                };
                let status = fs::read_to_string(thread.join("status"));
                status.is_ok_and(|status| status.contains("State:\tS"))
            };
            spin_until(|| (0..100).all(|_| sleeps()));
        }
    }

    /// Opens a store with room for so many of `SMALL`, and puts all of them
    /// into it without making room.
    fn open_with_all(dir: &TempDir, room: u64) -> Store {
        let store = Store::open(dir.path(), room * small_size(), *NOW, |_| None).unwrap();
        for (i, name) in SMALL.iter().enumerate() {
            add(&store, name, after(i), 0);
        }
        store
    }

    /// Puts one like those of `SMALL` into the store without making room.
    fn add(store: &Store, name: &str, last_used: SystemTime, eviction_order: i32) {
        let path = path(store, &key(name));
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, file(&key(name), &head())).unwrap();
        let object = Object {
            size: small_size(),
            state: state(head().times),
            last_used,
            eviction_order: Some(eviction_order),
        };
        let id = id(key(name).as_str().as_bytes());
        store.files.index.insert(id, object);
    }

    /// Removes one of `SMALL` for a test that holds the lock on the names.
    fn take(files: &Files, name: &str) {
        files.take_name(id(key(name).as_str().as_bytes())).unwrap();
    }

    #[test]
    fn no_room_is_made_when_a_removal_before_it_was_enough() {
        let dir = TempDir::new().unwrap();
        let store = open_with_all(&dir, 10);
        let files = &store.files;
        let eviction = Waiter::default();
        thread::scope(|scope| {
            let names = files.lock_names();
            scope.spawn(|| eviction.run(|| files.evict(after(11))));
            eviction.sleeps();
            take(files, "/a");
            drop(names);
        });
        assert_eq!(left(&store), SMALL[..10]);
    }

    #[test]
    fn no_more_is_removed_when_another_removal_has_made_the_rest_of_the_room() {
        let dir = TempDir::new().unwrap();
        let store = open_with_all(&dir, 10);
        let files = &store.files;
        let (eviction, other) = (Waiter::default(), Waiter::default());
        thread::scope(|scope| {
            let names = files.lock_names();
            scope.spawn(|| eviction.run(|| files.evict(after(11))));
            eviction.sleeps();
            let waiting = scope.spawn(|| other.run(|| files.lock_names()));
            other.sleeps();
            drop(names);
            // The queue is made, and nothing is removed.
            let names = waiting.join().unwrap();
            eviction.sleeps();
            take(files, "/9");
            take(files, "/a");
            drop(names);
        });
        assert_eq!(left(&store), SMALL[..9]);
    }

    #[test]
    fn an_object_that_is_stored_while_room_is_made_goes_before_those_of_a_higher_number() {
        let dir = TempDir::new().unwrap();
        let store = open_with_all(&dir, 10);
        let files = &store.files;
        let (eviction, other) = (Waiter::default(), Waiter::default());
        thread::scope(|scope| {
            let names = files.lock_names();
            scope.spawn(|| eviction.run(|| files.evict(after(11))));
            eviction.sleeps();
            let waiting = scope.spawn(|| other.run(|| files.lock_names()));
            other.sleeps();
            drop(names);
            // The queue is made, and nothing is removed.
            let names = waiting.join().unwrap();
            eviction.sleeps();
            for name in ["/low/0", "/low/1", "/low/2"] {
                add(&store, name, after(12), -1);
            }
            drop(names);
        });
        // Two make the room that was needed before, and none goes for the three.
        assert_eq!(left(&store), SMALL[2..]);
    }

    #[test]
    fn whoever_waits_for_the_names_gets_a_turn_after_each_object() {
        let dir = TempDir::new().unwrap();
        let store = open_with_all(&dir, 5);
        let files = &store.files;
        let eviction = Waiter::default();
        thread::scope(|scope| {
            let mut names = files.lock_names();
            scope.spawn(|| eviction.run(|| files.evict(after(11))));
            // The first turn of the removal is to read the index.
            for removed in 0..=6 {
                eviction.sleeps();
                let waiter = Arc::new(Waiter::default());
                let waiting = waiter.clone();
                let next = scope.spawn(move || waiting.run(|| files.lock_names()));
                waiter.sleeps();
                drop(names);
                names = next.join().unwrap();
                assert_eq!(left(&store), SMALL[removed..], "in turn {removed}");
            }
        });
        assert_eq!(left(&store), SMALL[7..]);
    }

    #[test]
    fn a_file_that_cannot_be_removed_leaves_its_turn_to_the_next() {
        for (stuck, expected) in [
            (&SMALL[..0], &SMALL[2..]),
            (
                &SMALL[..2],
                &["/0", "/1", "/4", "/5", "/6", "/7", "/8", "/9", "/a"],
            ),
            (&SMALL[..10], &SMALL[..10]),
            (&SMALL[..], &SMALL[..]),
        ] {
            let dir = TempDir::new().unwrap();
            let store = Store::open(dir.path(), 10 * small_size(), *NOW, |_| None).unwrap();
            for (i, name) in SMALL.iter().enumerate() {
                let path = path(&store, &key(name));
                fs::create_dir_all(path.parent().unwrap()).unwrap();
                if stuck.contains(name) {
                    fs::create_dir(&path).unwrap();
                } else {
                    fs::write(&path, file(&key(name), &head())).unwrap();
                }
                let object = Object {
                    size: small_size(),
                    state: state(head().times),
                    last_used: after(i),
                    eviction_order: Some(0),
                };
                store
                    .files
                    .index
                    .insert(id(key(name).as_str().as_bytes()), object);
            }
            let files = store.files.clone();
            let (done, is_done) = mpsc::channel();
            thread::spawn(move || {
                files.evict(after(11));
                let _ = done.send(());
            });
            let ended = is_done.recv_timeout(Duration::from_secs(10));
            ended.expect("the removal comes to an end");
            let is_there = |name: &&str| store.state(&key(name)).is_some();
            let left: Vec<_> = SMALL.into_iter().filter(is_there).collect();
            assert_eq!(left, expected, "with {stuck:?} that cannot be removed");
            for name in SMALL {
                let is_there = path(&store, &key(name)).exists();
                assert_eq!(is_there, left.contains(&name), "the file of {name}");
            }
        }
    }

    /// Returns when another thread has brought `is_so` about. The test fails
    /// when that takes 10 seconds.
    #[track_caller]
    fn spin_until(is_so: impl Fn() -> bool) {
        let start = Instant::now();
        while !is_so() {
            assert!(start.elapsed() < Duration::from_secs(10), "it never is");
            thread::yield_now();
        }
    }

    #[test]
    fn a_store_closes_after_a_removal_that_runs_and_removes_nothing_later() {
        let dir = TempDir::new().unwrap();
        let store = Store::open(dir.path(), 10 * small_size(), *NOW, |_| None).unwrap();
        let files = store.files.clone();
        runtime_with_one_thread().block_on(async {
            for (i, name) in SMALL[..10].iter().enumerate() {
                put_small(&store, name, head(), after(i)).await;
            }
            let late = store.write(&key("/late"), head()).await.unwrap();
            let eviction = files.lock_eviction();
            let ending = store.clone();
            let ending = thread::spawn(move || {
                runtime_with_one_thread().block_on(put_small(&ending, "/a", head(), after(10)));
            });
            spin_until(|| files.index.size() > files.size);
            let closing = thread::spawn(move || {
                runtime_with_one_thread().block_on(store.close());
                store
            });
            spin_until(|| files.begin_change().is_err());
            assert_taken(dir.path());
            assert!(!closing.is_finished());
            assert_eq!(files_in(&files.objects).len(), 11);
            drop(eviction);
            let store = closing.join().unwrap();
            let after_close = tree(&files.objects);
            assert_eq!(after_close.values().flatten().count(), 9);
            ending.join().unwrap();
            assert!(late.end(after(11), || 0).await.is_err());
            assert!(store.remove(&key("/a")).await.is_err());
            assert!(tree(&files.objects) == after_close);
        });
    }

    // Time is not paused: it would stand still while a thread waits for the
    // lock, and an end that hangs would not be bounded.
    #[tokio::test]
    #[expect(
        clippy::await_holding_lock,
        reason = "only another thread waits for it"
    )]
    async fn an_end_does_not_wait_until_there_is_room() {
        let dir = TempDir::new().unwrap();
        let store = Store::open(dir.path(), 10 * small_size(), *NOW, |_| None).unwrap();
        for (i, name) in SMALL[..10].iter().enumerate() {
            put_small(&store, name, head(), after(i)).await;
        }
        let eviction = store.files.lock_eviction();
        let end = put_small(&store, "/a", head(), after(10));
        let ended = timeout(Duration::from_secs(10), end).await;
        ended.expect("an end does not wait for a removal");
        assert_eq!(left(&store), SMALL);
        drop(eviction);
        store.close().await;
        assert_eq!(left(&store), SMALL[2..]);
    }

    #[test]
    fn a_writer_leaves_it_to_the_one_who_makes_room_already() {
        // With one thread, the room for an object is made before the next one.
        runtime_with_one_thread().block_on(async {
            let dir = TempDir::new().unwrap();
            let store = Store::open(dir.path(), 10 * small_size(), *NOW, |_| None).unwrap();
            store.files.lock_eviction().is_running = true;
            for (i, name) in SMALL.iter().enumerate() {
                put_small(&store, name, head(), after(i)).await;
            }
            store.close().await;
            assert_eq!(left(&store), SMALL);
            let mut eviction = store.files.lock_eviction();
            assert_eq!(eviction.asked, Some(after(10)));
            eviction.is_running = false;
            drop(eviction);
            store.files.evict(after(11));
            assert_eq!(left(&store), SMALL[2..]);
        });
    }

    #[test]
    fn room_is_made_at_the_latest_time_of_those_who_asked() {
        // With one thread, each asks for room before the next one.
        runtime_with_one_thread().block_on(async {
            let dir = TempDir::new().unwrap();
            let store = Store::open(dir.path(), 10 * small_size(), *NOW, |_| None).unwrap();
            store.files.lock_eviction().is_running = true;
            for (i, name) in SMALL.iter().enumerate() {
                let (head, now) = match *name {
                    "/6" | "/8" => (keep(after(100)), after(i)),
                    "/a" => (head(), after(100)),
                    _ => (head(), after(i)),
                };
                put_small(&store, name, head, now).await;
            }
            store.close().await;
            assert_eq!(left(&store), SMALL);
            store.files.lock_eviction().is_running = false;
            store.files.evict(after(99));
            let expected = ["/0", "/1", "/2", "/3", "/4", "/5", "/7", "/9", "/a"];
            assert_eq!(left(&store), expected);
        });
    }

    #[tokio::test(start_paused = true)]
    async fn objects_stored_at_once_are_within_the_size_when_all_are_stored() {
        const WRITERS: usize = 32;
        let dir = TempDir::new().unwrap();
        let size = 10 * small_size();
        for round in 0..100 {
            let store = Store::open(dir.path(), size, *NOW, |_| None).unwrap();
            let mut ends = JoinSet::new();
            let barrier = Arc::new(Barrier::new(WRITERS));
            for i in 0..WRITERS {
                let mut writer = store.write(&key(&format!("/{i}")), head()).await.unwrap();
                writer.write("body".into()).await.unwrap();
                let barrier = barrier.clone();
                ends.spawn(async move {
                    barrier.wait().await;
                    writer.end(after(round), || 0).await
                });
            }
            for ended in ends.join_all().await {
                ended.unwrap();
            }
            store.close().await;
            let in_index = store.files.index.size();
            assert!(in_index <= size, "{in_index} bytes in round {round}");
            let files = tree(&store.files.objects);
            let on_disk: usize = files.values().flatten().map(Vec::len).sum();
            assert_eq!(on_disk as u64, in_index, "in round {round}");
        }
    }
}
