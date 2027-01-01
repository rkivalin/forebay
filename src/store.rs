//! The cache directory and the object files in it.

use std::{
    array,
    collections::HashMap,
    error::Error,
    ffi::CStr,
    fmt::{self, Display, Formatter},
    fs::{self, File, FileType, TryLockError},
    hash::{BuildHasher, RandomState},
    io::{self, Seek, SeekFrom},
    mem,
    ops::{Deref, Range},
    os::{fd::AsRawFd, unix::fs::FileExt},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, MutexGuard, OnceLock, PoisonError,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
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
    sync::{self, Semaphore, oneshot, watch},
    task::spawn_blocking,
};

use crate::{
    index::{Index, Object, Place, QuotaGroup, Use, Version},
    metrics::{Counter, StoreCounts},
    policy::{
        self, Coding, Form, Key, MAX_VARIANTS, Names, ObjectId, ObjectState, Part, Times, Variant,
    },
    quota::Quota,
    room::{Lack, Room, Shortage, State, Taken, is_no_room, is_of_a_full_disk},
    trouble::Trouble,
};

// The header, with its numbers in little-endian order:
//
//   8 bytes  MAGIC
//   4 bytes  VERSION
//   4 bytes  the length of the meta
//   1 byte   the number of forms, 1 to MAX_FORMS
//   4 times  the place of a form, all zero beyond the number of forms:
//              1 byte   its coding: 0 identity, 1 gzip, 2 Brotli
//              8 bytes  its length, or UNKNOWN_LENGTH
//   3 bytes  not used, zero
//
// The meta, where a string is its length in 4 bytes and its bytes, and a time
// is the nanoseconds from 1970 in 16 bytes, below zero before it:
//
//   string    the key
//   variant   2 bytes, the number of names, 0 for an object without names, and
//             for each name, in the order of the list:
//               string   the name
//               1 byte   1 when the request had the header, 0 when it had none
//               string   the value, empty where the request had none
//   5 times   born, fresh, while-revalidate, if-error, keep
//   2 bytes   the status
//   strings   the name and the value of each header, up to the end
//
// The forms follow the meta in the order of their places. They are one of the
// sequences that `may_have` lets through, and the first is the one that the
// origin sent.
//
// A 304 leaves all of that as it is and sets the attribute HEAD_ATTRIBUTE of the
// file, whose times and headers count in place of those of the meta:
//
//   1 byte    HEAD_VERSION
//   5 times   as in the meta
//   strings   the name and the value of each header, up to the end
const MAGIC: [u8; 8] = *b"forebay\0";
const VERSION: u32 = 2;
const HEADER_LENGTH: usize = 56;
const FIRST_LENGTH_AT: u64 = 18;
const FORM_LENGTH: usize = 9;
const MAX_FORMS: usize = 4;

/// The attribute of a file that has the times and headers that a 304 gave its
/// object.
const HEAD_ATTRIBUTE: &CStr = c"user.forebay.head";
const HEAD_VERSION: u8 = 1;

/// The largest value that Linux lets an attribute have.
const MAX_ATTRIBUTE_LENGTH: usize = 64 << 10;

/// The room for a value that is read, and what is tried next where it does not
/// fit. The system takes as much memory for itself at each try, so most values fit
/// the first, and so does each that ext4 has.
const ATTRIBUTE_ROOM: [usize; 2] = [4 << 10, MAX_ATTRIBUTE_LENGTH];

/// The length of a form that has not ended.
const UNKNOWN_LENGTH: u64 = u64::MAX;

/// How often it is tried to give an object a form or a head while it changes.
const MAX_TRIES: usize = 3;

/// The largest meta. One that says it is larger is not read.
const MAX_META_LENGTH: usize = 1 << 20;

/// The most that a reader gives at once.
const MAX_PART_LENGTH: u64 = 64 << 10;

/// The most that a writer copies at once.
const MAX_COPY_LENGTH: u64 = 1 << 20;

/// How many files are made at once. It is much less than the threads that tokio has
/// for work that blocks, 512, so that a hit gets one while all of these wait for an
/// eviction.
const MAX_CREATING: usize = 64;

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
/// A key has either one object without names or variants by one list of names, and
/// at most [`MAX_VARIANTS`] of them. An [`ObjectId`] says which object is meant,
/// and an object is another one than that of the same key for other values.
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
    /// When the sizes of the objects together pass the size of `room`, the store
    /// removes objects until they are at nine tenths of it, in the order of
    /// [`Ranks::queue`](crate::index::Ranks::queue). It does so in the same order when
    /// less than the `min_free` of `room` is free on the disk, until there is that
    /// and a hundredth of the objects more. It logs how much it removed.
    /// A file that the system does not let it remove is logged and stays, and
    /// the next object goes in its place.
    ///
    /// The store has these `quotas` until it gets [others](Self::set_quotas). Each
    /// object that is there counts to the one that `quota_of` names for the text of
    /// its key, if any. One for which that gives `None`, as no route takes its key,
    /// goes before all others but those past their keep time. The files do not have
    /// the name.
    ///
    /// `origin_coding` gives the coding that the origin's form of an object has
    /// by its head, or `None` where no object may have it. An object whose first
    /// form has another is removed.
    ///
    /// It gives, too, which objects those are for which `choice` gives something
    /// by their head and their forms, each with what that is, in no order. An
    /// object that is removed is not among them, for whatever reason.
    ///
    /// The file `forebay_marker` marks the directory. It is written into one
    /// that is empty. One that has anything else and no such file is refused,
    /// with an error, and stays as it was. So is one where another store is
    /// open.
    ///
    /// It reads the head of every object, and removes what an earlier
    /// forebay did not finish, every file that is not an object of this
    /// version of the format, and the objects that are past their keep time
    /// at `now`. Where the files of a key that are left do not agree on one list
    /// of names, it keeps those with the list of the one that was born last, and
    /// of more than [`MAX_VARIANTS`] of a key it removes those that were born
    /// first. A file that the system does not let it read or remove is
    /// logged and left alone, and is not in the store. Then it logs what it
    /// found, and makes room when there is too little. It blocks until all of
    /// this is done.
    pub fn open<'a, T>(
        dir: &Path,
        room: impl Into<Room>,
        now: SystemTime,
        quotas: &[Quota],
        quota_of: impl Fn(&str) -> Option<Option<&'a str>>,
        origin_coding: impl Fn(&Head) -> Option<Coding>,
        choice: impl Fn(&Head, &[Form]) -> Option<T>,
    ) -> io::Result<(Self, Vec<(ObjectId, T)>)> {
        let lock = lock(dir)?;
        let (changes, changed) = mpsc::channel();
        let room = Arc::new(room.into().in_dir(dir.to_owned()));
        let files = Files {
            objects: dir.join("objects"),
            tmp: dir.join("tmp"),
            index: Index::new(room.clock()),
            room,
            #[cfg(test)]
            before_opening: Mutex::default(),
            #[cfg(test)]
            before_change: Mutex::default(),
            #[cfg(test)]
            before_added_name: Mutex::default(),
            #[cfg(test)]
            refused_attributes: Mutex::default(),
            #[cfg(test)]
            before_sync: Mutex::default(),
            names: sync::Mutex::default(),
            syncs: AtomicUsize::new(0),
            eviction: Mutex::default(),
            removing: Mutex::default(),
            creating: Arc::new(Semaphore::new(MAX_CREATING)),
            counts: Arc::default(),
            changes: Mutex::new(Some(changes)),
            lock: Mutex::new(Some((lock, changed))),
        };
        for dir in [&files.objects, &files.tmp] {
            fs::create_dir_all(dir).map_err(|error| about("make", dir, error))?;
        }
        files.room.check();
        files.index.set_quotas(quotas);
        let left_over = files.empty_tmp()?;
        let mut chosen = Vec::new();
        let choose = |object: &ObjectFile| {
            if let Some(chosen_for) = choice(&object.head, &object.forms) {
                let key = str::from_utf8(&object.key).ok().and_then(Key::of_text);
                let variant = object.variant.clone();
                chosen.extend(key.map(|key| (ObjectId { key, variant }, chosen_for)));
            }
        };
        let (objects, removed) = files.fill_index(now, quota_of, origin_coding, choose)?;
        tracing::info!(
            objects,
            bytes = files.index.size(),
            removed = left_over + removed,
            "opened the store"
        );
        files.evict(now);
        chosen.retain(|(object, _)| files.index.get(id_of(object)).is_some());
        let files = Arc::new(files);
        let store = Self {
            _closer: Arc::new(Closer(files.clone())),
            files,
        };
        Ok((store, chosen))
    }

    /// Closes the store for all of its clones: when this returns, another can
    /// open in the directory. It waits for the writers that have begun to
    /// [`end`](Writer::end), whose objects are in the store then, for the
    /// removals that make room, for those of objects that could not be read, and
    /// for no other writer and no reader. So does the drop of the last clone, which
    /// blocks for it.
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
        self.files.room.size()
    }

    /// How many objects are there, and the sizes of their files together.
    pub fn count_and_size(&self) -> (usize, u64) {
        self.files.index.count_and_size()
    }

    /// The group of the objects of a route that names this quota or none. It stays
    /// that of the name, whatever quotas the store has.
    pub fn group(&self, quota: Option<&str>) -> QuotaGroup {
        self.files.index.group(quota)
    }

    /// Has these quotas in place of those that it has. An object counts to the one of
    /// the same name as before, if there is one, until the next request for it. This
    /// removes nothing. It may read the whole index, as
    /// [`Index::set_quotas`] says, and no file.
    pub fn set_quotas(&self, quotas: &[Quota]) {
        self.files.index.set_quotas(quotas);
    }

    /// The name of each quota, with the sizes together of the files that count to it
    /// and its own size.
    pub(crate) fn quota_sizes(&self) -> Vec<(String, u64, u64)> {
        self.files.index.quota_sizes()
    }

    /// What has been counted since the store was opened. A failure is counted where
    /// the system did not do what the store asked of it, and not where a response
    /// did not come to its end. Files that no object has, such as one that was not
    /// completed, do not count where they cannot be removed.
    pub(crate) fn counts(&self) -> &StoreCounts {
        &self.files.counts
    }

    /// The list of names by which a key has its variants, which is empty where it
    /// has none, whether or not it has an object without names. It reads no file.
    ///
    /// By this list a request finds its object, as [`ObjectId::of_request`] says,
    /// and [`state`](Self::state) says whether that is there. The list may change
    /// between the two: the object is absent then.
    pub fn names(&self, key: &Key) -> Names {
        self.files.index.names(id_of_key(key))
    }

    /// The times of an object and the last failure of a fetch for it, or `None`
    /// when it is not there. It reads no file.
    pub fn state(&self, id: &ObjectId) -> Option<ObjectState> {
        let object = self.files.index.get(id_of(id))?;
        Some(object.state)
    }

    /// The [number](Reader::body_number) of the body that an object has now, or
    /// `None` when it is not there. It reads no file.
    pub fn body_number(&self, id: &ObjectId) -> Option<u64> {
        let version = self.files.index.version(id_of(id))?;
        Some(version.body)
    }

    /// The group that an object has in the index.
    #[cfg(test)]
    pub fn group_of(&self, id: &ObjectId) -> Option<QuotaGroup> {
        self.files.index.get(id_of(id))?.group
    }

    /// Has `work` done once, just before the file of an object that is read is
    /// opened, in a thread where it may block. What was given before has its turn
    /// first, at an opening of its own.
    #[cfg(test)]
    pub fn before_opening(&self, work: impl FnOnce() + Send + 'static) {
        let mut works = self.files.before_opening.lock().unwrap();
        works.push_back(Box::new(work));
    }

    /// Has `work` done from now on just before each form or head that goes to its
    /// object, which has been read by then, in a thread where it may block. What
    /// goes to an object while it is done has none done.
    #[cfg(test)]
    pub fn before_change(&self, work: impl FnMut() + Send + 'static) {
        *self.files.before_change.lock().unwrap() = Some(Box::new(work));
    }

    /// Has the system refuse every attribute of a file from now on, with this error,
    /// or none any more.
    #[cfg(test)]
    pub fn refuse_attributes(&self, code: Option<i32>) {
        *self.files.refused_attributes.lock().unwrap() = code;
    }

    /// Has `work` done from now on just before each sync of the attribute of a file.
    /// The sync fails with the error that it gives.
    #[cfg(test)]
    pub fn before_sync(&self, work: impl FnMut() -> io::Result<()> + Send + 'static) {
        *self.files.before_sync.lock().unwrap() = Some(Box::new(work));
    }

    /// Notes that a fetch for an object failed at `now`, if the object is there,
    /// for `trouble` where the log has a word for it. The note goes away when the
    /// object is replaced or removed, and with the store.
    pub fn mark_failed(&self, id: &ObjectId, now: SystemTime, trouble: Option<Trouble>) {
        self.files.index.mark_failed(id_of(id), now, trouble);
    }

    /// For what the last fetch for an object failed, as it was
    /// [noted](Self::mark_failed).
    pub fn trouble(&self, id: &ObjectId) -> Option<Trouble> {
        self.files.index.trouble(id_of(id))
    }

    /// Marks an object, if it is there, as used at `now` by a request whose route
    /// has this group.
    pub fn mark_used(&self, id: &ObjectId, now: SystemTime, group: QuotaGroup) {
        self.files.index.mark_used(id_of(id), now, group);
    }

    /// Gives a reader of an object, or `None` when it is not there. It gives an
    /// object that is stale or past its keep time like any other, and does not
    /// mark it as used.
    ///
    /// An object that has times may be absent here: its file is gone, or it
    /// is damaged or the one of another key, or of other names or values. Such a
    /// file is removed. So is one that the system cannot read as it is damaged.
    /// After any other error the object is still there. Why it was not read is
    /// logged.
    ///
    /// When a part of a body cannot be read later, that is logged, too, and the
    /// object is removed in the background, unless another file has taken its
    /// place, or the system lacks the memory to read.
    pub async fn read(&self, id: &ObjectId) -> io::Result<Option<Reader>> {
        let wanted = id.clone();
        let id = id_of(id);
        // Before the file is opened, so that it is not the number of a newer
        // body than the one that is read, and one that is removed before that
        // counts as open.
        let Some((version, in_use)) = self.files.index.version_and_use(id) else {
            return Ok(None);
        };
        let files = self.files.clone();
        blocking(move || {
            #[cfg(test)]
            files.do_before_opening();
            let opened = files.open(id).and_then(|object| match object {
                Some(object) if !object.is(&wanted) => Err(damaged()),
                object => Ok(object),
            });
            let named = NamedFile {
                files,
                key: wanted.key,
                id,
                version,
            };
            match opened {
                Ok(object) => Ok(object.map(|object| object.reader(named, in_use))),
                Err(error) => {
                    named.note(&error);
                    if is_of_a_damaged_file(&error)
                        && let Ok(_change) = named.files.begin_change()
                        && named.remove()
                    {
                        return Ok(None);
                    }
                    Err(logged(error))
                }
            }
        })
        .await
    }

    /// Starts to write an object, which takes its place in the store when the
    /// writer [ends](Writer::end), with all that this means for the others of its
    /// key. It has one form, the origin's, and `coding` is that of the body as it
    /// came. It is not compared with the headers, but the next
    /// [`open`](Self::open) removes an object where the two differ.
    ///
    /// Where the head has a `Content-Length`, the whole file gets its place on the
    /// disk before this returns, and more than so much is not to be written. It may
    /// remove other objects to make room.
    ///
    /// The error is of the kind `InvalidInput` when the key, the names, the values
    /// and the headers are too large to be stored, and is one that
    /// [`is_no_room`] knows where there is no room. That is counted, and the log
    /// has it once for all that is not stored at that time.
    pub async fn write(&self, id: &ObjectId, head: Head, coding: Coding) -> io::Result<Writer> {
        let form = Form {
            coding,
            length: None,
        };
        let length = policy::content_length(&head.headers);
        let writer = self.create(id, head, vec![form], length, None).await;
        if writer.as_ref().is_err_and(is_no_room) {
            self.files.counts.refused.add(1);
        }
        writer
    }

    /// Gives an object another head, as a 304 does, and leaves its bodies as they
    /// are. `object` reads the one that the head was made for, and what the store
    /// has gets it only where that still has the same body. It keeps the forms that
    /// it has by then, among them one that `object` lacks. `kept` says, by their
    /// codings, which of its forms the object may have with the head: the first ones
    /// of it, and the origin's in any case.
    ///
    /// The object counts as last used at `now` by a request whose route has the
    /// group that the function of that name gives, and no fetch for it has failed.
    /// No use of it is marked while that is called.
    ///
    /// Where the object is used for less long with the head than with the one that it
    /// has, the head is on the disk when this is done: a power failure brings the
    /// older one back otherwise. When the system can't say that it is, this is an
    /// error, and the object is removed.
    ///
    /// Where this needs a [copy](Refresh::NeedsCopy), the store is as it was.
    pub async fn refresh(
        &self,
        id: &ObjectId,
        object: &Reader,
        head: &Head,
        kept: impl Fn(&[Form]) -> Vec<Coding>,
        now: SystemTime,
        group: impl FnOnce() -> QuotaGroup + Clone + Send + 'static,
    ) -> io::Result<Refresh> {
        let value: Arc<[u8]> = encode_attribute(head).into();
        let new_head = Arc::new(head.clone());
        for _ in 0..MAX_TRIES {
            // The store has logged an error.
            let current = self.read_body(id, object.body_number()).await;
            let Some((current, version)) = current.unwrap_or_default() else {
                return Ok(Refresh::OtherBody);
            };
            let refreshed = current.with_head(new_head.clone(), &kept)?;
            let keeps_all = refreshed.source.forms.len() == current.source.forms.len();
            let (files, file) = (self.files.clone(), current.source.file.clone());
            let (id, value, times) = (id_of(id), value.clone(), head.times);
            let ends_before = times.end_before(&current.head().times);
            let group = group.clone();
            let is_set = blocking(move || {
                #[cfg(test)]
                files.do_before_change();
                let _change = files.begin_change()?;
                let names = files.lock_names();
                // By its numbers: the file that is open is the one that has the name,
                // and the head that was read is the one that the object has.
                if files.index.version(id) != Some(version) {
                    return Ok(None);
                }
                if !keeps_all || files.set_attribute(&file, &value).is_err() {
                    return Ok(Some(false));
                }
                files.index.refresh(id, times, now, group);
                // While another head is synced, the disk may still have one from
                // before that is used for longer than both.
                let is_synced = ends_before || files.syncs.load(Ordering::Acquire) > 0;
                let sync = is_synced.then(|| Syncing::begin(&files.syncs));
                drop(names);
                if sync.is_some()
                    && let Err(error) = files.sync_attribute(&file)
                {
                    if let Err(error) = files.remove_version(id, version) {
                        tracing::warn!("{}", about("remove", &files.path(id), error));
                    }
                    return Err(error);
                }
                Ok(Some(true))
            });
            match is_set.await? {
                Some(true) => return Ok(Refresh::Done(refreshed)),
                Some(false) => return Ok(Refresh::NeedsCopy(refreshed)),
                None => {}
            }
        }
        Err(changed_too_often())
    }

    /// Does what [`refresh`](Self::refresh) does where that needs a copy: it writes
    /// the object again, with the head and the forms that it keeps. An object that
    /// has another body by the end of that stays as it is, and so does any after an
    /// error. Room is made at `now` as after the [`end`](Writer::end) of a writer.
    pub async fn refresh_by_copy(
        &self,
        id: &ObjectId,
        object: &Reader,
        head: &Head,
        kept: impl Fn(&[Form]) -> Vec<Coding>,
        now: SystemTime,
        group: impl FnOnce() -> QuotaGroup + Clone + Send + 'static,
    ) -> Result<(), CopyError> {
        let new_head = Arc::new(head.clone());
        for _ in 0..MAX_TRIES {
            let current = self.read_body(id, object.body_number()).await;
            let Some((current, version)) = current.map_err(CopyError::NotRead)? else {
                return Ok(());
            };
            let refreshed = current.with_head(new_head.clone(), &kept);
            let refreshed = refreshed.map_err(CopyError::NotWritten)?;
            let forms = refreshed.forms();
            let length = Some(known_length(&forms));
            let copied = Some(id_of(id));
            let writer = self.create(id, head.clone(), forms, length, copied);
            let writer = writer.await;
            let mut writer = writer.map_err(CopyError::NotWritten)?;
            writer.copy_all(&refreshed).await?;
            let (id, times) = (id_of(id), head.times);
            let group = group.clone();
            let finish = move |file: UnfinishedFile| {
                file.finish_copy(version, |index| {
                    index.refresh(id, times, now, group);
                })
            };
            let named = writer.end_with(now, finish).await;
            match named.map_err(CopyError::NotWritten)? {
                Named::Yes | Named::OtherBody => return Ok(()),
                Named::Changed => {}
            }
        }
        Err(CopyError::NotWritten(changed_too_often()))
    }

    /// Reads an object, and gives it with its version where it has the body with
    /// this number.
    async fn read_body(
        &self,
        id: &ObjectId,
        body: Option<u64>,
    ) -> io::Result<Option<(Reader, Version)>> {
        let object = self.read(id).await?;
        Ok(object.and_then(|object| {
            let version = object.source.version;
            let version = version.filter(|version| Some(version.body) == body)?;
            Some((object, version))
        }))
    }

    /// Starts to write a form with this coding, which is no object's yet:
    /// [`add_form`](Self::add_form) adds it to one, of which `size` is the
    /// [size](Reader::size). As that takes at least as much room, this gives the
    /// error of a lack of room where there is not as much.
    pub async fn write_form(
        &self,
        coding: Coding,
        id: &ObjectId,
        size: u64,
    ) -> io::Result<FormWriter> {
        let copied = Some(id_of(id));
        let files = self.files.clone();
        self.creating(move || {
            let _change = files.begin_change()?;
            let (path, file, taken) = files.create_tmp(size, None, copied)?;
            Ok(FormWriter {
                coding,
                path: Some(path),
                file: OpenFile::new(file, &files, Use::default()),
                taken,
                length: 0,
                is_broken: false,
            })
        })
        .await
    }

    /// Adds a form to an object: writes the object as it is now again, with one
    /// form more. `body` is the [number](Reader::body_number) of the body that the
    /// form was made from. `is_wanted` is asked whether an object with this head
    /// is to have the form, and may be asked again when the object changes
    /// meanwhile.
    ///
    /// The object keeps its last use, its group, the note of a
    /// failure and the number of its body. Room is made at `now` as after the
    /// [`end`](Writer::end) of a writer. Unless the form is
    /// [added](Addition::Added), the store stays as it was. The file of the form
    /// is removed in every case. What becomes of another object of the key
    /// meanwhile matters only where that takes this one away.
    ///
    /// An object whose first form has a coding may get the identity form, and
    /// one that has the identity form may get a Brotli form. It
    /// [cannot have](Addition::CannotHave) any other: one that it has already, one
    /// with gzip, and a Brotli form where it has lost its identity form.
    pub async fn add_form(
        &self,
        id: &ObjectId,
        body: u64,
        form: FormWriter,
        now: SystemTime,
        is_wanted: impl Fn(&Head) -> bool + Send,
    ) -> io::Result<Addition> {
        let added = self.try_to_add(id, body, &form, now, is_wanted).await;
        form.remove().await;
        added
    }

    async fn try_to_add(
        &self,
        id: &ObjectId,
        body: u64,
        form: &FormWriter,
        now: SystemTime,
        is_wanted: impl Fn(&Head) -> bool + Send,
    ) -> io::Result<Addition> {
        form.check()?;
        for _ in 0..MAX_TRIES {
            let Some((object, version)) = self.read_body(id, Some(body)).await? else {
                return Ok(Addition::OtherBody);
            };
            if !is_wanted(object.head()) {
                return Ok(Addition::NotWanted);
            }
            let mut forms = object.forms();
            forms.push(Form {
                coding: form.coding,
                length: Some(form.length),
            });
            if !may_have(&forms) {
                return Ok(Addition::CannotHave);
            }
            let head = object.head().clone();
            let length = Some(known_length(&forms));
            let copied = Some(id_of(id));
            let mut writer = self.create(id, head, forms, length, copied).await?;
            writer.copy_all(&object).await?;
            writer.copy_form(form).await?;
            let finish = move |file: UnfinishedFile| file.finish_copy(version, |_| ());
            match writer.end_with(now, finish).await? {
                Named::Yes => return Ok(Addition::Added),
                Named::OtherBody => return Ok(Addition::OtherBody),
                Named::Changed => {}
            }
        }
        Ok(Addition::Refreshed)
    }

    /// Starts to write an object with these forms. Only one that is alone may
    /// have no length yet. `length` is that of all of them together, where it is
    /// known. `copied` is the object that they are copied from, if any.
    async fn create(
        &self,
        id: &ObjectId,
        head: Head,
        forms: Vec<Form>,
        length: Option<u64>,
        copied: Option<u128>,
    ) -> io::Result<Writer> {
        if !may_have(&forms) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "no object may have these forms",
            ));
        }
        let meta = encode_meta(id, &head);
        let Some(meta) = meta.filter(|meta| meta.len() <= MAX_META_LENGTH) else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "the key, the variant and the headers are too large to be stored",
            ));
        };
        let id = id.clone();
        let files = self.files.clone();
        let create = move || UnfinishedFile::create(files, id, head, forms, &meta, length, copied);
        let file = self.creating(create).await?;
        Ok(Writer {
            file,
            is_broken: false,
        })
    }

    /// Does `work`, which makes a file, in a thread where it may block. It may wait
    /// for an eviction there, and only [`MAX_CREATING`] do so at once.
    async fn creating<T: Send + 'static>(
        &self,
        work: impl FnOnce() -> io::Result<T> + Send + 'static,
    ) -> io::Result<T> {
        let creating = self.files.creating.clone().acquire_owned().await;
        let creating = creating.map_err(io::Error::other)?;
        blocking(move || {
            // Until the work is done, also where nobody waits for it any more.
            let _creating = creating;
            work()
        })
        .await
    }

    /// Removes one object, if it is there. Every other object of its key stays.
    /// After an error the object is still there.
    pub async fn remove(&self, id: &ObjectId) -> io::Result<()> {
        let id = id_of(id);
        let files = self.files.clone();
        blocking(move || files.remove(id)).await
    }

    /// Removes one object, if it still has the body with this
    /// [number](Reader::body_number).
    pub async fn remove_body(&self, id: &ObjectId, body: Option<u64>) -> io::Result<()> {
        let id = id_of(id);
        let files = self.files.clone();
        blocking(move || {
            let _change = files.begin_change()?;
            files.remove_if(id, |current| Some(current.body) == body)
        })
        .await
    }

    /// Removes all that a key has at one moment: the object without names, or
    /// every variant. An object whose writer [ends](Writer::end) later is stored
    /// all the same.
    ///
    /// The error is the first of those that came. The objects that could not be
    /// removed are still there, and no other.
    ///
    /// The file of a variant that the store does not know stays, without an error:
    /// one that the start could not read, or one that another object displaced and
    /// that could not be removed then. A later start may bring its object back.
    pub async fn remove_all(&self, key: &Key) -> io::Result<()> {
        let key = id_of_key(key);
        let files = self.files.clone();
        blocking(move || files.remove_all(key)).await
    }
}

/// Closes the store when it is dropped.
struct Closer(Arc<Files>);

impl Drop for Closer {
    fn drop(&mut self) {
        self.0.close();
    }
}

/// Writes the bodies of an object, one form after the other.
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
            blocking(move || file.write_part(&part, position)).await?;
            self.show(length);
            Ok(())
        }
    }

    /// Copies the next part of what `from` has not given yet, without
    /// reading it into memory where the system can do that, and shows it to
    /// the readers. It gives `false` when `from` is at the end of what it
    /// reads.
    ///
    /// After an error, or when it is dropped in the middle, the object cannot
    /// be completed, as after a part that was not [written](Self::write).
    async fn copy(&mut self, from: &mut Reader) -> Result<bool, CopyError> {
        self.check().map_err(CopyError::NotWritten)?;
        self.is_broken = true;
        let length = from
            .next_length(MAX_COPY_LENGTH)
            .await
            .map_err(CopyError::NotRead)?;
        if length > 0 {
            let source = from.source.file.clone();
            self.copy_part(source, from.file_position(), length).await?;
            from.position += length;
        }
        self.show(length);
        Ok(length > 0)
    }

    /// Copies every form of an object that is whole.
    async fn copy_all(&mut self, object: &Reader) -> Result<(), CopyError> {
        let every_form = 0..object.source.forms.len();
        let mut bodies = object.source.reader_of(every_form);
        while self.copy(&mut bodies).await? {}
        Ok(())
    }

    /// Copies a form from its own file.
    async fn copy_form(&mut self, form: &FormWriter) -> Result<(), CopyError> {
        self.is_broken = true;
        let mut start = 0;
        while start < form.length {
            let length = (form.length - start).min(MAX_COPY_LENGTH);
            self.copy_part(form.file.clone(), start, length).await?;
            self.show(length);
            start += length;
        }
        self.is_broken = false;
        Ok(())
    }

    /// Copies `length` bytes of a file, from `start` on, to the end of what is
    /// written, and does not show them yet.
    async fn copy_part(
        &self,
        source: Arc<OpenFile>,
        start: u64,
        length: u64,
    ) -> Result<(), CopyError> {
        let target = self.file.source.file.clone();
        let position = self.file.source.body_start + self.file.progress.borrow().written;
        let copied = blocking(move || Ok(copy(&source, start, &target, position, length)));
        copied.await.map_err(CopyError::NotWritten)?
    }

    /// Shows the readers a part that is written.
    fn show(&mut self, length: u64) {
        self.is_broken = false;
        self.file.progress.send_modify(|progress| {
            progress.written += length;
        });
        let written = self.file.progress.borrow().written;
        self.file
            .taken
            .reaches(self.file.source.body_start + written);
    }

    /// Ends the body, and puts the object into the store, in place of the one
    /// with the same key, names and values. What was stored last decides which
    /// names a key has: all that this one has by another list, or by none where
    /// the object has names, is removed. When the key would have more than
    /// [`MAX_VARIANTS`], the one of the others that was used longest ago is, too.
    /// A file of these that cannot be removed is logged, and its object is not in
    /// the store any more.
    ///
    /// The object counts as last used at `now` by a request whose route has the
    /// group that the function of that name gives. That is called when
    /// the file is on the disk and the object goes into the index, and no use of
    /// the object is marked meanwhile.
    ///
    /// It gives an error when the forms are not as long as the file says, which
    /// it does from the start where they were known.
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
        group: impl FnOnce() -> QuotaGroup + Send + 'static,
    ) -> io::Result<()> {
        self.end_with(now, move |file| file.finish(now, group))
            .await
    }

    /// Ends the bodies, has `finish` complete the file, and has room made at
    /// `now` after that.
    async fn end_with<T: Send + 'static>(
        self,
        now: SystemTime,
        finish: impl FnOnce(UnfinishedFile) -> io::Result<T> + Send + 'static,
    ) -> io::Result<T> {
        self.check_whole()?;
        // Before the readers learn of the end: one who closes the store after
        // that is to find the object in it.
        let change = self.file.files.begin_change();
        self.show_end();
        let change = change?;
        let files = self.file.files.clone();
        let length = self.file.taken.bytes();
        let (ended, is_ended) = oneshot::channel();
        spawn_blocking(move || {
            let result = noted(finish(self.file), &files.counts.not_written);
            match &result {
                Ok(_) => files.room.has_stored(),
                Err(error) if is_of_a_full_disk(error) => {
                    files.room.has_failed(error, Some(length))
                }
                Err(_) => {}
            }
            let is_finished = result.is_ok();
            let _ = ended.send(result);
            if is_finished {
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
        self.check_whole()?;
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

    /// Gives an error, too, when the forms are not as long as the file says.
    fn check_whole(&self) -> io::Result<()> {
        self.check()?;
        let known: Option<u64> = self.file.source.forms.iter().map(|form| form.length).sum();
        let written = self.file.progress.borrow().written;
        if known.is_some_and(|known| known != written) {
            return Err(io::Error::other("a body is not as long as its file says"));
        }
        Ok(())
    }
}

/// Writes a form into a file of its own.
///
/// Dropped before it is [added](Store::add_form) to an object, it removes its
/// file.
pub struct FormWriter {
    coding: Coding,
    /// `None` once the file is removed.
    path: Option<PathBuf>,
    file: Arc<OpenFile>,
    taken: Taken,
    length: u64,
    /// Whether a part was given and is not written, or may not be.
    is_broken: bool,
}

impl FormWriter {
    /// How many bytes of the form are written.
    pub fn length(&self) -> u64 {
        self.length
    }

    /// Writes the next part of the form.
    ///
    /// After an error, or when what this returns is dropped before it is done,
    /// also before it is first polled, the form cannot be completed: the writer
    /// takes nothing more and is not added to an object.
    pub fn write(&mut self, part: Bytes) -> impl Future<Output = io::Result<()>> + Send {
        let checked = self.check();
        self.is_broken = true;
        async move {
            checked?;
            let (file, position) = (self.file.clone(), self.length);
            let length = part.len() as u64;
            blocking(move || file.write_part(&part, position)).await?;
            self.length += length;
            self.taken.reaches(self.length);
            self.is_broken = false;
            Ok(())
        }
    }

    fn check(&self) -> io::Result<()> {
        if self.is_broken {
            return Err(io::Error::other("a part of the form was not written"));
        }
        Ok(())
    }

    async fn remove(mut self) {
        if let Some(path) = self.path.take() {
            let removed = blocking(move || {
                log_if_left(&path, fs::remove_file(&path));
                Ok(())
            });
            let _ = removed.await;
        }
    }
}

impl Drop for FormWriter {
    fn drop(&mut self) {
        if let Some(path) = self.path.take() {
            in_background(move || {
                log_if_left(&path, fs::remove_file(&path));
            });
        }
    }
}

/// What has become of a head that an object was to [get](Store::refresh). A
/// reader gives the object with that head, and the forms that it keeps, from the
/// file that it has at that moment.
pub enum Refresh {
    /// The object has it.
    Done(Reader),
    /// Only a [copy](Store::refresh_by_copy) of the object can have it: the object
    /// loses a form, or the system does not take the head for the file that is
    /// there.
    NeedsCopy(Reader),
    /// The object has another body than the one that the head was made for, or
    /// there is none that can be read.
    OtherBody,
}

/// What has become of a file that was to take the place of the one of an object.
enum Named {
    /// It has the name of the object.
    Yes,
    /// The object has got another file or another head since it was read.
    Changed,
    /// It has another body, or there is none any more.
    OtherBody,
}

/// What has become of a form that was to be [added](Store::add_form) to an
/// object.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Addition {
    /// The object has it.
    Added,
    /// The object has another body than the one that the form was made from, or
    /// there is none any more.
    OtherBody,
    /// The object is not to have the form.
    NotWanted,
    /// No object may have the form next to those that this one has by now.
    CannotHave,
    /// The object was refreshed, or got another form, during each of three
    /// tries.
    Refreshed,
}

/// Why a part of a body was not copied.
#[derive(Debug)]
pub enum CopyError {
    /// The body that was copied cannot be read.
    NotRead(io::Error),
    /// It can be read, and the copy could not be written.
    NotWritten(io::Error),
}

impl From<CopyError> for io::Error {
    fn from(error: CopyError) -> Self {
        match error {
            CopyError::NotRead(error) | CopyError::NotWritten(error) => error,
        }
    }
}

/// Gives readers of one object while it is written, and after it. A clone
/// gives readers of the same object. It keeps the file open.
#[derive(Clone)]
pub struct Source {
    file: Arc<OpenFile>,
    head: Arc<Head>,
    /// Where the first form begins.
    body_start: u64,
    /// As the file has them. Only one that is alone may have no length.
    forms: Arc<[Form]>,
    /// That of the object in the index just before its file was opened, or
    /// `None` when the file was not opened as that of an object.
    version: Option<Version>,
    progress: watch::Receiver<Progress>,
}

impl Source {
    /// A reader that starts at the beginning of the first form.
    pub fn reader(&self) -> Reader {
        self.reader_of(0..1)
    }

    /// A reader of these forms, one after the other.
    fn reader_of(&self, forms: Range<usize>) -> Reader {
        Reader {
            source: self.clone(),
            forms,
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
    /// Those of the store, for what fails here.
    counts: Arc<StoreCounts>,
    room: Arc<Room>,
    in_use: Use,
    /// Which file of an object it is, once it has the name of one.
    named: OnceLock<NamedFile>,
}

impl OpenFile {
    fn new(file: File, files: &Files, in_use: Use) -> Arc<Self> {
        Arc::new(Self {
            file: Some(file),
            offset: Mutex::default(),
            counts: files.counts.clone(),
            room: files.room.clone(),
            in_use,
            named: OnceLock::new(),
        })
    }

    /// Fills `part` from this position on. When that fails, the object that has
    /// the file is removed in the background.
    fn read_part(&self, part: &mut [u8], position: u64) -> io::Result<()> {
        self.read_exact_at(part, position)
            .map_err(|error| match self.named.get() {
                Some(named) => {
                    named.is_not_read(&error);
                    logged(error)
                }
                None => {
                    self.counts.not_read.add(1);
                    error
                }
            })
    }

    /// Writes all of `part` from this position on.
    fn write_part(&self, part: &[u8], position: u64) -> io::Result<()> {
        let written = self.room.disk().write(self, part, position);
        written.inspect_err(|error| self.is_not_written(error, position + part.len() as u64))
    }

    /// Notes that it could not be written up to this length.
    fn is_not_written(&self, error: &io::Error, length: u64) {
        self.counts.not_written.add(1);
        let longest = policy::largest_body(self.room.size()) + MAX_META_LENGTH as u64;
        self.room
            .has_failed(error, (length <= longest).then_some(length));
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
        let (file, in_use) = (self.file.take(), self.in_use.clone());
        in_background(move || {
            drop(file);
            drop(in_use);
        });
    }
}

/// A file that has, or had, the name of an object.
#[derive(Clone)]
struct NamedFile {
    files: Arc<Files>,
    key: Key,
    id: u128,
    /// That of the object with this file. It may be an older one, and then the
    /// file is taken for one that was replaced.
    version: Version,
}

impl NamedFile {
    /// Counts and logs that it cannot be read.
    fn note(&self, error: &io::Error) {
        self.files.counts.not_read.add(1);
        let key = self.key.without_query();
        tracing::warn!("cannot read the object of {key}: {error}");
    }

    /// Notes that a part of a body cannot be read, and has the object removed in
    /// the background. A [`close`](Store::close) after this waits for that.
    fn is_not_read(&self, error: &io::Error) {
        self.note(error);
        if !is_of_an_unreadable_body(error) {
            return;
        }
        let Ok(change) = self.files.begin_change() else {
            return;
        };
        let named = self.clone();
        in_background(move || {
            named.remove();
            drop(change);
        });
    }

    /// Removes the object if it still has this file, within a change, and says
    /// whether it has it no more. An error is logged.
    fn remove(&self) -> bool {
        let removed = self.files.remove_version(self.id, self.version);
        if let Err(error) = &removed {
            let key = self.key.without_query();
            tracing::warn!("cannot remove the object of {key}: {error}");
        }
        removed.is_ok()
    }
}

/// How far the forms of an object are written, as if they were one body. When
/// the sender is gone and that is not complete, it never will be.
#[derive(Clone, Copy)]
struct Progress {
    written: u64,
    is_complete: bool,
}

/// Reads the first form of an object, or another that it was
/// [asked](Self::of_form) for, or a part of it, also after the object is
/// replaced or removed. What it calls the body is that form.
pub struct Reader {
    source: Source,
    /// Which of the forms it reads, one after the other.
    forms: Range<usize>,
    /// From the beginning of the first of these.
    position: u64,
    /// The position after the last byte that it gives, where the body has as
    /// many.
    end: u64,
}

impl Reader {
    pub fn head(&self) -> &Head {
        &self.source.head
    }

    /// The forms of the object. The first is the one that the origin sent.
    pub fn forms(&self) -> Vec<Form> {
        let forms = &self.source.forms;
        let progress = *self.source.progress.borrow();
        let ended = progress.is_complete.then_some(progress.written);
        let forms = forms.iter().map(|form| Form {
            length: form.length.or(ended),
            ..*form
        });
        forms.collect()
    }

    /// How many bytes the file has by now.
    pub fn size(&self) -> u64 {
        self.source.body_start + self.source.progress.borrow().written
    }

    /// The number of the body that the origin sent, of which every form of the
    /// object is one. It is another for every response that is stored, and an
    /// object that is refreshed or gets a form keeps it. It is `None` when the
    /// store did not [give](Store::read) the object.
    ///
    /// It may be that of an older body when the object is replaced just as it is
    /// read, and never that of a newer one.
    pub fn body_number(&self) -> Option<u64> {
        self.source.version.map(|version| version.body)
    }

    /// The object with another head, and with those of its forms alone that `kept`
    /// says. The object is whole. It is an error when those are not the first ones
    /// that it has, or no object may have them.
    fn with_head(
        &self,
        head: Arc<Head>,
        kept: impl Fn(&[Form]) -> Vec<Coding>,
    ) -> io::Result<Self> {
        let mut forms = self.forms();
        let kept = kept(&forms);
        forms.truncate(kept.len());
        let are_named = forms.iter().all(|form| kept.contains(&form.coding));
        if !may_have(&forms) || forms.len() != kept.len() || !are_named {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "the object has no such forms, or its first is left out",
            ));
        }
        let source = Source {
            head,
            progress: whole(known_length(&forms)),
            forms: forms.into(),
            ..self.source.clone()
        };
        Ok(source.reader())
    }

    /// A reader that starts at the beginning of the form with this coding, or
    /// `None` when the object has none.
    pub fn of_form(&self, coding: Coding) -> Option<Self> {
        let forms = &self.source.forms;
        let place = forms.iter().position(|form| form.coding == coding)?;
        Some(self.source.reader_of(place..place + 1))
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
        let progress = self.progress();
        progress.is_complete.then_some(progress.written)
    }

    /// How many bytes of the whole body are written.
    pub fn written(&self) -> u64 {
        self.progress().written
    }

    fn progress(&self) -> Progress {
        self.span().progress(*self.source.progress.borrow())
    }

    /// Where the forms that it reads lie among all.
    fn span(&self) -> Span {
        let forms = &self.source.forms;
        let is_to_the_end = self.forms.end == forms.len();
        Span {
            start: known_length(&forms[..self.forms.start]),
            end: (!is_to_the_end).then(|| known_length(&forms[..self.forms.end])),
        }
    }

    /// Where the next byte that it gives is in the file.
    fn file_position(&self) -> u64 {
        self.source.body_start + self.span().start + self.position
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
        let start = self.file_position();
        let part = blocking(move || {
            let mut part = vec![0; length as usize];
            file.read_part(&mut part, start)?;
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
        let span = self.span();
        let progress = self
            .source
            .progress
            .wait_for(|progress| {
                let progress = span.progress(*progress);
                progress.written > position || progress.is_complete
            })
            .await
            .map(|progress| span.progress(*progress));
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

/// A part of the forms of an object, as if they were one body.
#[derive(Clone, Copy)]
struct Span {
    start: u64,
    /// `None` when it ends with them. Such a part is complete when the writer
    /// says so, and any other when its last byte is written.
    end: Option<u64>,
}

impl Span {
    /// How far this part is written when all of them together are so far.
    fn progress(self, all: Progress) -> Progress {
        let written = self.end.map_or(all.written, |end| all.written.min(end));
        Progress {
            written: written.saturating_sub(self.start),
            is_complete: all.is_complete || self.end.is_some_and(|end| all.written >= end),
        }
    }
}

/// The progress of forms that are written and have this length together.
fn whole(length: u64) -> watch::Receiver<Progress> {
    let (_, progress) = watch::channel(Progress {
        written: length,
        is_complete: true,
    });
    progress
}

/// The length of those forms together that have one.
fn known_length(forms: &[Form]) -> u64 {
    forms.iter().filter_map(|form| form.length).sum()
}

/// Whether an object may have these forms: the origin's first, then the identity
/// form if the first is not it, then a Brotli form if the first is not it. The
/// sequence may end after any of them.
fn may_have(forms: &[Form]) -> bool {
    use Coding::{Brotli, Gzip, Identity};
    let codings: Vec<_> = forms.iter().map(|form| form.coding).collect();
    matches!(
        codings[..],
        [Identity]
            | [Identity, Brotli]
            | [Gzip]
            | [Gzip, Identity]
            | [Gzip, Identity, Brotli]
            | [Brotli]
            | [Brotli, Identity]
    )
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
        match source.read_part(&mut part, start) {
            Ok(()) => {
                target.is_not_written(&error, position + length);
                CopyError::NotWritten(error)
            }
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
    let disk = target.room.disk();
    let (mut source, mut target) = (&**source, &**target);
    source.seek(SeekFrom::Start(start))?;
    target.seek(SeekFrom::Start(position))?;
    let copied = disk.copy(source, target, length)?;
    if copied < length {
        return Err(io::ErrorKind::UnexpectedEof.into());
    }
    Ok(())
}

/// What a test has done once.
#[cfg(test)]
type Once = Box<dyn FnOnce() + Send>;

/// What a test has done before each sync of an attribute.
#[cfg(test)]
type BeforeSync = Box<dyn FnMut() -> io::Result<()> + Send>;

/// The files of a store, and the index of those that have their names.
struct Files {
    objects: PathBuf,
    tmp: PathBuf,
    room: Arc<Room>,
    index: Index,
    /// What a test has done just before the file of an object that is read is
    /// opened, one at each opening.
    #[cfg(test)]
    before_opening: Mutex<std::collections::VecDeque<Once>>,
    /// What a test has done just before a form or a head goes to its object.
    #[cfg(test)]
    before_change: Mutex<Option<Box<dyn FnMut() + Send>>>,
    /// What a test has done once, just before the file with a form more gets the
    /// name of its object, when it is known that it may.
    #[cfg(test)]
    before_added_name: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// The error with which a test has every attribute refused.
    #[cfg(test)]
    refused_attributes: Mutex<Option<i32>>,
    /// What a test has done just before the attribute of a file is synced. Its
    /// error is that of the sync.
    #[cfg(test)]
    before_sync: Mutex<Option<BeforeSync>>,
    /// Held to give a file its name or to take the name away, and to tell
    /// the index, so that the index always learns of these in their order.
    /// This mutex, unlike that of `std`, serves those who wait in turn, so
    /// that they wait for one object while many are removed to make room.
    names: sync::Mutex<()>,
    /// How many files have a new attribute whose sync is not over. It goes up only
    /// while the names are locked.
    syncs: AtomicUsize,
    eviction: Mutex<Eviction>,
    /// Held while objects are removed in their order, which one does at a time.
    removing: Mutex<()>,
    /// A permit for each file that may be made at once.
    creating: Arc<Semaphore>,
    counts: Arc<StoreCounts>,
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

/// A sync of an attribute that is not over before this is dropped.
struct Syncing<'a>(&'a AtomicUsize);

impl<'a> Syncing<'a> {
    fn begin(count: &'a AtomicUsize) -> Self {
        count.fetch_add(1, Ordering::Relaxed);
        Self(count)
    }
}

impl Drop for Syncing<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Release);
    }
}

/// A change under the directory. The store is not closed before it is dropped.
struct Change(#[expect(dead_code, reason = "its drop is what counts")] mpsc::Sender<()>);

impl Files {
    #[cfg(test)]
    fn do_before_opening(&self) {
        let work = self.before_opening.lock().unwrap().pop_front();
        if let Some(work) = work {
            work();
        }
    }

    #[cfg(test)]
    fn do_before_change(&self) {
        // It may change an object itself.
        let work = self.before_change.lock().unwrap().take();
        if let Some(mut work) = work {
            work();
            *self.before_change.lock().unwrap() = Some(work);
        }
    }

    /// Sets the [`HEAD_ATTRIBUTE`] of a file.
    fn set_attribute(&self, file: &File, value: &[u8]) -> io::Result<()> {
        #[cfg(test)]
        if let Some(code) = *self.refused_attributes.lock().unwrap() {
            return Err(io::Error::from_raw_os_error(code));
        }
        set_attribute(file, value)
    }

    /// Has what a file has got since it was made, its attribute too, written to the
    /// disk.
    fn sync_attribute(&self, file: &File) -> io::Result<()> {
        let synced = noted(self.sync_all(file), &self.counts.not_written);
        synced.inspect_err(|error| {
            if is_of_a_full_disk(error) {
                self.room.has_failed(error, Some(0));
            }
        })
    }

    fn sync_all(&self, file: &File) -> io::Result<()> {
        #[cfg(test)]
        if let Some(work) = &mut *self.before_sync.lock().unwrap() {
            work()?;
        }
        file.sync_all()
    }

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

    /// Gives how many objects it found and how many files it removed, and shows
    /// `found` each object that may stay as far as its file says. An object whose
    /// first form has another coding than `origin_coding` gives for its head may
    /// not.
    fn fill_index<'a>(
        &self,
        now: SystemTime,
        quota_of: impl Fn(&str) -> Option<Option<&'a str>>,
        origin_coding: impl Fn(&Head) -> Option<Coding>,
        mut found: impl FnMut(&ObjectFile),
    ) -> io::Result<(u64, u64)> {
        let (mut objects, mut removed) = (0, 0);
        let mut variants = HashMap::<_, Vec<_>>::new();
        let is_as_sent = |object: &ObjectFile| {
            let first = object.forms.first().map(|form| form.coding);
            first == origin_coding(&object.head)
        };
        let mut dirs = vec![self.objects.clone()];
        while let Some(dir) = dirs.pop() {
            for (path, file_type) in list(&dir)? {
                if file_type.is_dir() {
                    dirs.push(path);
                    continue;
                }
                let read = if file_type.is_file() {
                    noted(ObjectFile::open(&path), &self.counts.not_read)
                } else {
                    Ok(None)
                };
                let kept = read.map(|object| {
                    let object = object.filter(is_as_sent)?;
                    let indexed = self.indexed(&path, &object, now, &quota_of)?;
                    Some((object, indexed))
                });
                match kept {
                    Ok(Some((file, (place, object)))) => {
                        objects += 1;
                        found(&file);
                        if place.names.is_empty() {
                            self.index.insert_with(&place, &Use::default(), || object);
                        } else {
                            let of_key = variants.entry(place.key).or_default();
                            of_key.push((place, object));
                        }
                    }
                    Ok(None) => removed += u64::from(log_if_left(&path, fs::remove_file(&path))),
                    Err(error) => tracing::warn!("{}", about("read", &path, error)),
                }
            }
        }
        for (key, found) in variants {
            for id in self.add_variants(key, found) {
                let path = self.path(id);
                objects -= 1;
                removed += u64::from(log_if_left(&path, fs::remove_file(&path)));
            }
        }
        Ok((objects, removed))
    }

    /// What the index has of the object in the file at `path`, or `None` when it
    /// may not stay.
    fn indexed<'a>(
        &self,
        path: &Path,
        file: &ObjectFile,
        now: SystemTime,
        quota_of: impl Fn(&str) -> Option<Option<&'a str>>,
    ) -> Option<(Place, Object)> {
        let place = place(&file.key, &file.variant);
        let times = file.head.times;
        if path != self.path(place.id) || times.keep <= now {
            return None;
        }
        let quota = str::from_utf8(&file.key).ok().and_then(quota_of);
        let object = Object {
            size: file.size,
            state: ObjectState {
                times,
                failed: None,
            },
            last_used: times.born,
            group: quota.map(|name| self.index.group(name)),
        };
        Some((place, object))
    }

    /// Adds the variants of a key that a start has found to the index, next to
    /// which that may have the object without names already. Gives the ids of all
    /// that the key has and that may not stay, which are not in the index: those
    /// by another list of names than the one that was born last, and of those by
    /// this list the ones that were born first, where there are too many.
    fn add_variants(&self, key: u128, mut found: Vec<(Place, Object)>) -> Vec<u128> {
        let born = |object: &Object| object.state.times.born;
        found.sort_by_key(|(_, object)| born(object));
        let without_names = self.index.get(key);
        let names = match found.last() {
            Some((place, last)) if without_names.is_none_or(|it| born(&it) <= born(last)) => {
                place.names.clone()
            }
            _ => Names::default(),
        };
        let is_kept = |(place, _): &(Place, Object)| place.names == names;
        let too_many = found.iter().filter(|it| is_kept(it)).count();
        let mut too_many = too_many.saturating_sub(MAX_VARIANTS);
        let mut lost = Vec::new();
        if without_names.is_some() && !names.is_empty() {
            self.index.remove(key);
            lost.push(key);
        }
        for (place, object) in found {
            if place.names != names {
                lost.push(place.id);
            } else if too_many > 0 {
                too_many -= 1;
                lost.push(place.id);
            } else {
                self.index.insert_with(&place, &Use::default(), || object);
            }
        }
        lost
    }

    /// Makes a file under `tmp/` where there is room for one of `size` bytes, for one
    /// who holds a change. `reserved` is what it has of the disk from then on, if its
    /// length is known. `copied` is an object that makes no room for it, as the file
    /// is for a copy of that. The file is in `tmp/` as long as what this gives of the
    /// room is taken, or longer.
    fn create_tmp(
        self: &Arc<Self>,
        size: u64,
        reserved: Option<u64>,
        copied: Option<u128>,
    ) -> io::Result<(PathBuf, File, Taken)> {
        let mut state = self.room.lock();
        let created = self.try_to_create(&mut state, size, reserved, copied);
        match created {
            Ok(Ok((path, file))) => {
                self.room.goes_on(&mut state);
                let taken = Taken::new(self.room.clone(), reserved.unwrap_or_default());
                Ok((path, file, taken))
            }
            Ok(Err(lack)) => Err(self.room.refuse(&mut state, lack)),
            Err(error) => {
                self.counts.not_written.add(1);
                if !is_of_a_full_disk(&error) {
                    return Err(error);
                }
                drop(state);
                self.room.has_failed(&error, Some(size));
                Err(self.room.refuse(&mut self.room.lock(), Lack::Failed))
            }
        }
    }

    /// The same, or why there is no room for the file.
    fn try_to_create(
        self: &Arc<Self>,
        state: &mut State,
        size: u64,
        reserved: Option<u64>,
        copied: Option<u128>,
    ) -> io::Result<Result<(PathBuf, File), Lack>> {
        if self.room.is_paused(state) {
            return Ok(Err(Lack::Failed));
        }
        if let Some(shortage) = self.room.take_shortage(state) {
            self.evict_for_shortage(shortage, copied);
        }
        let stored = self.index.size();
        if self.room.is_exceeded(stored) {
            // Nothing that ends may be left to have this done.
            if stored > self.room.size() {
                self.evict_in_background();
            }
            return Ok(Err(Lack::Size));
        }
        if !self.has_free(state, size, copied) {
            return Ok(Err(Lack::Free));
        }
        let (path, file) = self.create_file()?;
        let Some(length) = reserved else {
            return Ok(Ok((path, file)));
        };
        let reserved = self.room.disk().reserve(&file, length).or_else(|error| {
            // Such as for a disk quota, which the free space does not show.
            if !is_of_a_full_disk(&error) || self.removable(copied) < length {
                return Err(error);
            }
            let removed = self.evict_for_free(state, length, copied, || false);
            if removed.is_none() {
                return Err(error);
            }
            let reserved = self.room.disk().reserve(&file, length);
            state.has_evicted(reserved.is_ok(), self.room.now());
            reserved
        });
        match reserved {
            Err(error) if error.kind() != io::ErrorKind::Unsupported => {
                log_if_left(&path, fs::remove_file(&path));
                if is_of_a_full_disk(&error) {
                    return Ok(Err(Lack::Free));
                }
                Err(error)
            }
            _ => Ok(Ok((path, file))),
        }
    }

    /// Makes a file under `tmp/`.
    fn create_file(&self) -> io::Result<(PathBuf, File)> {
        let name = RandomState::new().hash_one(());
        let path = self.tmp.join(format!("{name:016x}"));
        let file = self.room.disk().create(&path)?;
        Ok((path, file))
    }

    /// Opens the file of an object, and gives an error when it is damaged. When it
    /// is gone, this gives `None`, and the index forgets it.
    fn open(&self, id: u128) -> io::Result<Option<ObjectFile>> {
        let path = self.path(id);
        let is_gone = |error: &io::Error| error.kind() == io::ErrorKind::NotFound;
        let open = || ObjectFile::open(&path)?.ok_or_else(damaged).map(Some);
        match open() {
            Err(error) if is_gone(&error) => {}
            opened => return opened,
        }
        // Another object may have got the name since.
        let _change = self.begin_change()?;
        let _names = self.lock_names();
        match open() {
            Err(error) if is_gone(&error) => {
                self.index.remove(id);
                Ok(None)
            }
            opened => opened,
        }
    }

    fn remove(&self, id: u128) -> io::Result<()> {
        let _change = self.begin_change()?;
        // One that is absent costs no wait for the lock.
        if self.index.get(id).is_none() && self.has_no_file(id) {
            return Ok(());
        }
        let _names = self.lock_names();
        self.take_name(id)
    }

    /// Removes an object if it still has the file of this version, within a change.
    fn remove_version(&self, id: u128, version: Version) -> io::Result<()> {
        self.remove_if(id, |current| current.file == version.file)
    }

    /// Removes an object if `is_meant` says so of its version, within a change.
    fn remove_if(&self, id: u128, is_meant: impl Fn(Version) -> bool) -> io::Result<()> {
        let _names = self.lock_names();
        if !self.index.version(id).is_some_and(is_meant) {
            return Ok(());
        }
        self.take_name(id)
    }

    /// Removes all objects of a key, which is that of a [`Place`]. After an error
    /// it goes on with the others.
    fn remove_all(&self, key: u128) -> io::Result<()> {
        let _change = self.begin_change()?;
        if self.index.of_key(key).is_empty() && self.has_no_file(key) {
            return Ok(());
        }
        let _names = self.lock_names();
        let mut removed = self.take_name(key);
        for id in self.index.of_key(key) {
            if id != key {
                removed = removed.and(self.take_name(id));
            }
        }
        removed
    }

    /// Whether an object that the index does not have has no file either. One
    /// that a start could not read is not in the index, and is removed all the
    /// same.
    fn has_no_file(&self, id: u128) -> bool {
        fs::symlink_metadata(self.path(id))
            .is_err_and(|error| error.kind() == io::ErrorKind::NotFound)
    }

    /// Removes an object for one who holds the lock of the names, within a
    /// change.
    fn take_name(&self, id: u128) -> io::Result<()> {
        match fs::remove_file(self.path(id)) {
            Err(error) if error.kind() != io::ErrorKind::NotFound => {
                noted(Err(error), &self.counts.not_written)
            }
            _ => {
                self.index.remove(id);
                Ok(())
            }
        }
    }

    /// Makes room when the objects pass the size or too little of the disk is free.
    /// When another does so already, that one goes on until there is room for these
    /// too. Whoever calls this holds a change, once there are any.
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

    /// Has room made for the size without waiting for it.
    fn evict_in_background(self: &Arc<Self>) {
        if let Ok(change) = self.begin_change() {
            let files = self.clone();
            in_background(move || {
                files.evict(files.room.now());
                drop(change);
            });
        }
    }

    fn make_room(&self, now: SystemTime) {
        let size = self.room.size();
        let nine_tenths = size - size.div_ceil(10);
        self.remove_in_order(
            now,
            || self.index.size() > size,
            |_| self.index.size() <= nine_tenths,
            None,
        );
        self.has_free(&mut self.room.lock(), 0, None);
    }

    /// Whether so many bytes more can be used and `min_free` is still free, once
    /// objects are removed where it is not. This removes none where those that were
    /// just removed and are still read will leave enough, and none for the bytes
    /// where all of the objects would not be enough. The one that is `kept` is not
    /// removed. It is so, too, where the system does not say what is free.
    fn has_free(&self, state: &mut State, bytes: u64, kept: Option<u128>) -> bool {
        let min_free = self.room.min_free();
        let needed = min_free.saturating_add(bytes);
        if needed == 0 {
            return true;
        }
        let expected = |free: u64| free.saturating_add(self.index.leaving(self.room.recent()));
        let found = self.room.free();
        if found >= needed {
            return true;
        }
        let stored = self.removable(kept);
        let coming = expected(found);
        let target = if coming.saturating_add(stored) >= needed {
            needed
        } else {
            min_free
        };
        if coming >= target {
            return false;
        }
        // Without it each response would have the whole index read.
        let more = stored / 100;
        let is_enough = || self.room.free() >= target.saturating_add(more);
        let removed = self.evict_for_free(state, target - coming + more, kept, is_enough);
        let Some(removed) = removed else {
            return false;
        };
        let found = self.room.free();
        // Others may have used some of it meanwhile.
        let has_brought = expected(found).saturating_sub(coming) > removed / 4;
        state.has_evicted(has_brought, self.room.now());
        found >= needed
    }

    /// The sum of the sizes of all objects but the one that is `kept`.
    fn removable(&self, kept: Option<u128>) -> u64 {
        let of_kept = kept.and_then(|id| self.index.get(id));
        let of_kept = of_kept.map_or(0, |object| object.size);
        self.index.size().saturating_sub(of_kept)
    }

    /// Removes objects of `bytes` together, or fewer where that `is_enough`, and gives
    /// the sum of their sizes. It does not, and gives `None`, where that was in vain
    /// just before.
    fn evict_for_free(
        &self,
        state: &State,
        bytes: u64,
        kept: Option<u128>,
        is_enough: impl Fn() -> bool,
    ) -> Option<u64> {
        if self.room.was_in_vain(state) {
            return None;
        }
        let is_done = |removed: &Removed| removed.bytes >= bytes || is_enough();
        let removed = self.remove_in_order(self.room.now(), || true, is_done, kept);
        Some(removed.bytes)
    }

    /// Removes objects as the disk was full whatever is free on it: a tenth of them,
    /// by their number and by their sizes, or a hundredth where nothing was stored
    /// since that was last done, and as much as the file was to have in each case.
    fn evict_for_shortage(&self, shortage: Shortage, kept: Option<u128>) {
        let part = if shortage.is_new { 10 } else { 100 };
        let (objects, bytes) = self.index.count_and_size();
        let objects = (objects as u64).div_ceil(part);
        let bytes = shortage.length.max(bytes.div_ceil(part));
        let is_done = |removed: &Removed| removed.objects >= objects && removed.bytes >= bytes;
        self.remove_in_order(self.room.now(), || true, is_done, kept);
    }

    /// Removes objects in the order in which they are to go, where that `is_needed`
    /// and until it `is_done`, which gets what was removed. The one that is `kept`
    /// stays.
    fn remove_in_order(
        &self,
        now: SystemTime,
        is_needed: impl Fn() -> bool,
        is_done: impl Fn(&Removed) -> bool,
        kept: Option<u128>,
    ) -> Removed {
        let removing = self.removing.lock();
        let _removing = removing.unwrap_or_else(PoisonError::into_inner);
        // A change to the index that waited for the ranks would have every
        // lookup wait behind it.
        let names = self.lock_names();
        if !is_needed() {
            return Removed::default();
        }
        let ranks = self.index.ranks(now);
        drop(names);
        let mut queue = ranks.queue();
        let mut removed = Removed::default();
        loop {
            let _names = self.lock_names();
            if is_done(&removed) {
                break;
            }
            let Some((id, size)) = queue.pop() else {
                break;
            };
            if kept == Some(id) {
                continue;
            }
            match self.take_name(id) {
                Ok(()) => {
                    removed.objects += 1;
                    removed.bytes += size;
                }
                Err(error) => tracing::warn!("{}", about("remove", &self.path(id), error)),
            }
        }
        let Removed { objects, bytes } = removed;
        if objects > 0 {
            self.counts.evicted.add(objects);
            let left = self.index.size();
            tracing::info!(objects, bytes, left, "made room in the store");
        }
        removed
    }
}

/// What an eviction has removed: how many objects, and the sum of their sizes.
#[derive(Default)]
struct Removed {
    objects: u64,
    bytes: u64,
}

/// A file under `tmp/`. It is removed when this is dropped, and the readers
/// learn after it that no more will come.
struct UnfinishedFile {
    files: Arc<Files>,
    key: Key,
    place: Place,
    tmp_path: PathBuf,
    /// Whether it is still under `tmp/`: it has not got its name in the store,
    /// and was not removed.
    is_in_tmp: bool,
    source: Source,
    progress: watch::Sender<Progress>,
    taken: Taken,
}

impl UnfinishedFile {
    fn create(
        files: Arc<Files>,
        id: ObjectId,
        head: Head,
        forms: Vec<Form>,
        meta: &[u8],
        length: Option<u64>,
        copied: Option<u128>,
    ) -> io::Result<Self> {
        let _change = files.begin_change()?;
        let start = [&encode_header(meta.len(), &forms)[..], meta].concat();
        let start_length = start.len() as u64;
        let whole = length.map(|length| start_length.saturating_add(length));
        let (tmp_path, file, taken) =
            files.create_tmp(whole.unwrap_or(start_length), whole, copied)?;
        let file = OpenFile::new(file, &files, Use::default());
        let (progress, receiver) = watch::channel(Progress {
            written: 0,
            is_complete: false,
        });
        let unfinished = Self {
            files,
            place: place(id.key.as_str().as_bytes(), &id.variant),
            key: id.key,
            tmp_path,
            is_in_tmp: true,
            source: Source {
                file,
                head: Arc::new(head),
                body_start: start_length,
                forms: forms.into(),
                version: None,
                progress: receiver,
            },
            progress,
            taken,
        };
        let written = unfinished.source.file.write_part(&start, 0);
        match written {
            Err(error) if is_of_a_full_disk(&error) => {
                let room = &unfinished.files.room;
                Err(room.refuse(&mut room.lock(), Lack::Failed))
            }
            written => written.map(|()| unfinished),
        }
    }

    /// Gives the file its name in the store, within a change, and removes what the
    /// key cannot have next to it.
    fn finish(mut self, now: SystemTime, group: impl FnOnce() -> QuotaGroup) -> io::Result<()> {
        let size = self.complete()?;
        let files = self.files.clone();
        let _names = files.lock_names();
        self.rename()?;
        let displaced = files
            .index
            .insert_with(&self.place, &self.source.file.in_use, || Object {
                size,
                state: ObjectState {
                    times: self.source.head.times,
                    failed: None,
                },
                last_used: now,
                group: Some(group()),
            });
        self.note_name();
        for id in displaced {
            let path = files.path(id);
            log_if_left(&path, fs::remove_file(&path));
        }
        Ok(())
    }

    /// Gives the file, which has forms of an object, the name of that, within a
    /// change, and has `note` tell the index what else is new of the object. It does
    /// so only when that is still the one of this version, whose forms were copied,
    /// and removes the file otherwise.
    fn finish_copy(mut self, version: Version, note: impl FnOnce(&Index)) -> io::Result<Named> {
        let size = self.complete()?;
        #[cfg(test)]
        self.files.do_before_change();
        let files = self.files.clone();
        let names = files.lock_names();
        let named = match files.index.version(self.place.id) {
            Some(current) if current == version => {
                #[cfg(test)]
                if let Some(work) = files.before_added_name.lock().unwrap().take() {
                    work();
                }
                self.rename()?;
                let file = &self.source.file.in_use;
                files.index.resize(self.place.id, file, size);
                note(&files.index);
                return Ok(Named::Yes);
            }
            Some(current) if current.body == version.body => Named::Changed,
            _ => Named::OtherBody,
        };
        drop(names);
        log_if_left(&self.tmp_path, fs::remove_file(&self.tmp_path));
        self.is_in_tmp = false;
        Ok(named)
    }

    /// Writes the length that was not known, has the file written to the disk
    /// and makes the directory that it goes to. Gives the size of the file.
    fn complete(&self) -> io::Result<u64> {
        let Source {
            file,
            body_start,
            forms,
            ..
        } = &self.source;
        let written = self.progress.borrow().written;
        if forms[0].length.is_none() {
            file.write_all_at(&written.to_le_bytes(), FIRST_LENGTH_AT)?;
        }
        let size = body_start + written;
        if self.taken.bytes() > size {
            file.set_len(size)?;
        }
        self.files.room.disk().sync(file)?;
        if let Some(dir) = self.files.path(self.place.id).parent() {
            fs::create_dir_all(dir)?;
        }
        Ok(size)
    }

    /// Gives the file its name for one who holds the lock of the names.
    fn rename(&mut self) -> io::Result<()> {
        fs::rename(&self.tmp_path, self.files.path(self.place.id))?;
        self.is_in_tmp = false;
        Ok(())
    }

    /// Has the file know whose it is, for one who holds the lock of the names, once
    /// the index has the object.
    fn note_name(&self) {
        let id = self.place.id;
        if let Some(version) = self.files.index.version(id) {
            let _ = self.source.file.named.set(NamedFile {
                files: self.files.clone(),
                key: self.key.clone(),
                id,
                version,
            });
        }
    }
}

impl Drop for UnfinishedFile {
    fn drop(&mut self) {
        if !self.is_in_tmp {
            return;
        }
        let path = mem::take(&mut self.tmp_path);
        let progress = self.progress.clone();
        let (files, in_use) = (self.files.clone(), self.source.file.in_use.clone());
        let taken = self.taken.take();
        in_background(move || {
            log_if_left(&path, fs::remove_file(&path));
            files.index.leaves(&in_use, taken.bytes());
            drop((progress, taken));
        });
    }
}

/// A file that has ended, open to be read.
struct ObjectFile {
    file: File,
    key: Vec<u8>,
    variant: Variant,
    head: Head,
    body_start: u64,
    forms: Vec<Form>,
    size: u64,
}

impl ObjectFile {
    /// Opens the file at `path` and reads its head. It gives `None` when the
    /// file is damaged, of another version or has what this one does not know,
    /// and an error for a directory.
    fn open(path: &Path) -> io::Result<Option<Self>> {
        let file = File::open(path)?;
        let metadata = file.metadata()?;
        if metadata.is_dir() {
            return Err(io::ErrorKind::IsADirectory.into());
        }
        let size = metadata.len();
        if size < HEADER_LENGTH as u64 {
            return Ok(None);
        }
        let mut header = [0; HEADER_LENGTH];
        file.read_exact_at(&mut header, 0)?;
        let Some((meta_length, forms)) = decode_header(&header) else {
            return Ok(None);
        };
        let body_start = (HEADER_LENGTH + meta_length) as u64;
        let mut lengths = forms.iter().filter_map(|form| form.length);
        if lengths.try_fold(body_start, u64::checked_add) != Some(size) {
            return Ok(None);
        }
        let mut meta = vec![0; meta_length];
        file.read_exact_at(&mut meta, HEADER_LENGTH as u64)?;
        let Some((key, variant, mut head)) = decode_meta(&meta) else {
            return Ok(None);
        };
        if let Some((times, headers)) = attribute(&file).and_then(|it| decode_attribute(&it)) {
            head = Head {
                times,
                headers,
                ..head
            };
        }
        Ok(Some(Self {
            key: key.to_owned(),
            file,
            variant,
            head,
            body_start,
            forms,
            size,
        }))
    }

    /// Whether it is the file of this object.
    fn is(&self, id: &ObjectId) -> bool {
        self.key == id.key.as_str().as_bytes() && self.variant == id.variant
    }

    /// `named` has the version of the object before this was opened, and `in_use` is
    /// that of its file then.
    fn reader(self, named: NamedFile, in_use: Use) -> Reader {
        let progress = whole(self.size - self.body_start);
        let version = named.version;
        let file = OpenFile::new(self.file, &named.files, in_use);
        let _ = file.named.set(named);
        Source {
            file,
            head: Arc::new(self.head),
            body_start: self.body_start,
            forms: self.forms.into(),
            version: Some(version),
            progress,
        }
        .reader()
    }
}

/// The first 128 bits of the SHA-256 of the bytes that an object is named by.
fn id(name: &[u8]) -> u128 {
    let hash = Sha256::digest(name);
    u128::from_be_bytes(array::from_fn(|i| hash[i]))
}

fn id_of(object: &ObjectId) -> u128 {
    let key = object.key.as_str().as_bytes();
    id(&policy::name_bytes(key, &object.variant))
}

/// The id of the object without names of a key, whether there is one or not.
fn id_of_key(key: &Key) -> u128 {
    id(&policy::name_bytes(
        key.as_str().as_bytes(),
        &Variant::default(),
    ))
}

/// The place in the index of an object whose key has this text.
fn place(key: &[u8], variant: &Variant) -> Place {
    Place {
        id: id(&policy::name_bytes(key, variant)),
        key: id(&policy::name_bytes(key, &Variant::default())),
        names: variant.names().clone(),
    }
}

fn encode_header(meta_length: usize, forms: &[Form]) -> Vec<u8> {
    let mut header = MAGIC.to_vec();
    header.extend(VERSION.to_le_bytes());
    header.extend((meta_length as u32).to_le_bytes());
    header.push(forms.len() as u8);
    for form in forms {
        header.push(match form.coding {
            Coding::Identity => 0,
            Coding::Gzip => 1,
            Coding::Brotli => 2,
        });
        header.extend(form.length.unwrap_or(UNKNOWN_LENGTH).to_le_bytes());
    }
    header.resize(HEADER_LENGTH, 0);
    header
}

/// The length of the meta and the forms, or `None` when the file is of another
/// kind or version, its meta is too large or no object may have its forms.
fn decode_header(header: &[u8]) -> Option<(usize, Vec<Form>)> {
    let mut fields = Fields(header);
    if fields.array()? != MAGIC || u32::from_le_bytes(fields.array()?) != VERSION {
        return None;
    }
    let meta_length = u32::from_le_bytes(fields.array()?) as usize;
    let [number] = fields.array()?;
    let mut forms = Vec::new();
    for place in 0..MAX_FORMS {
        let form: [u8; FORM_LENGTH] = fields.array()?;
        if place < number.into() {
            forms.push(decode_form(&form)?);
        } else if form != [0; FORM_LENGTH] {
            return None;
        }
    }
    if fields.array()? != [0; 3] {
        return None;
    }
    (meta_length <= MAX_META_LENGTH && may_have(&forms)).then_some((meta_length, forms))
}

fn decode_form(form: &[u8]) -> Option<Form> {
    let mut fields = Fields(form);
    let coding = match fields.array()? {
        [0] => Coding::Identity,
        [1] => Coding::Gzip,
        [2] => Coding::Brotli,
        _ => return None,
    };
    Some(Form {
        coding,
        length: Some(u64::from_le_bytes(fields.array()?)),
    })
}

/// The meta, or `None` when there are more names than it can count.
fn encode_meta(id: &ObjectId, head: &Head) -> Option<Vec<u8>> {
    let mut meta = Vec::new();
    encode_string(&mut meta, id.key.as_str().as_bytes());
    meta.extend(u16::try_from(id.variant.names().len()).ok()?.to_le_bytes());
    for (name, value) in id.variant.iter() {
        encode_string(&mut meta, name.as_ref());
        meta.push(value.is_some().into());
        encode_string(&mut meta, value.unwrap_or_default());
    }
    encode_times(&mut meta, &head.times);
    meta.extend(head.status.as_u16().to_le_bytes());
    encode_headers(&mut meta, &head.headers);
    Some(meta)
}

/// The value of the [`HEAD_ATTRIBUTE`]. It lacks the status, which a 304 does not
/// change.
fn encode_attribute(head: &Head) -> Vec<u8> {
    let mut value = vec![HEAD_VERSION];
    encode_times(&mut value, &head.times);
    encode_headers(&mut value, &head.headers);
    value
}

fn encode_times(meta: &mut Vec<u8>, times: &Times) {
    for time in [
        times.born,
        times.fresh,
        times.while_revalidate,
        times.if_error,
        times.keep,
    ] {
        meta.extend(nanoseconds(time).to_le_bytes());
    }
}

fn encode_headers(meta: &mut Vec<u8>, headers: &HeaderMap) {
    for (name, value) in headers {
        encode_string(meta, name.as_ref());
        encode_string(meta, value.as_bytes());
    }
}

/// Adds a string, whose length does not fit only when the meta is too large
/// to be stored.
fn encode_string(meta: &mut Vec<u8>, string: &[u8]) {
    meta.extend((string.len() as u32).to_le_bytes());
    meta.extend(string);
}

/// The key, the variant and the head, or `None` when the meta is damaged or has
/// names that are not a list as a `Vary` gives it.
fn decode_meta(meta: &[u8]) -> Option<(&[u8], Variant, Head)> {
    let mut fields = Fields(meta);
    let key = fields.string()?;
    let variant = fields.variant()?;
    let times = fields.times()?;
    let status = StatusCode::from_u16(u16::from_le_bytes(fields.array()?)).ok()?;
    let head = Head {
        times,
        status,
        headers: fields.headers()?,
    };
    Some((key, variant, head))
}

/// The times and headers in the value of the [`HEAD_ATTRIBUTE`], or `None` when it
/// is damaged or of another version.
fn decode_attribute(value: &[u8]) -> Option<(Times, HeaderMap)> {
    let mut fields = Fields(value);
    let [version] = fields.array()?;
    if version != HEAD_VERSION {
        return None;
    }
    Some((fields.times()?, fields.headers()?))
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

    fn variant(&mut self) -> Option<Variant> {
        let mut parts = Vec::new();
        for _ in 0..u16::from_le_bytes(self.array()?) {
            let name = self.string()?;
            let is_there = self.array()?;
            let value = self.string()?;
            parts.push(match (is_there, value) {
                ([1], value) => (name, Some(value)),
                ([0], b"") => (name, None),
                _ => return None,
            });
        }
        Variant::of_parts(&parts)
    }

    fn time(&mut self) -> Option<SystemTime> {
        time(i128::from_le_bytes(self.array()?))
    }

    fn times(&mut self) -> Option<Times> {
        Some(Times {
            born: self.time()?,
            fresh: self.time()?,
            while_revalidate: self.time()?,
            if_error: self.time()?,
            keep: self.time()?,
        })
    }

    /// All that is left, as headers.
    fn headers(&mut self) -> Option<HeaderMap> {
        let mut headers = HeaderMap::new();
        while !self.0.is_empty() {
            let name = HeaderName::from_bytes(self.string()?).ok()?;
            let value = HeaderValue::from_bytes(self.string()?).ok()?;
            headers.try_append(name, value).ok()?;
        }
        Some(headers)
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

/// The value of the [`HEAD_ATTRIBUTE`] of a file, or `None` where it has none or
/// the system does not give it.
fn attribute(file: &File) -> Option<Vec<u8>> {
    attribute_within(file, &ATTRIBUTE_ROOM)
}

/// The same, where the value fits one of these lengths, which are tried in their
/// order.
fn attribute_within(file: &File, room: &[usize]) -> Option<Vec<u8>> {
    for &most in room {
        let mut value = Vec::<u8>::with_capacity(most);
        // SAFETY: the name ends with a zero, and the system writes no more bytes
        // than the vector has room for.
        let length = unsafe {
            libc::fgetxattr(
                file.as_raw_fd(),
                HEAD_ATTRIBUTE.as_ptr(),
                value.as_mut_ptr().cast(),
                value.capacity(),
            )
        };
        if let Ok(length) = usize::try_from(length) {
            // SAFETY: the system has written as many bytes.
            unsafe { value.set_len(length) };
            return Some(value);
        }
        if io::Error::last_os_error().raw_os_error() != Some(libc::ERANGE) {
            return None;
        }
    }
    None
}

/// Sets the [`HEAD_ATTRIBUTE`] of a file, whole or not at all. It needs no file
/// that is open to be written.
fn set_attribute(file: &File, value: &[u8]) -> io::Result<()> {
    // SAFETY: the name ends with a zero, and the system reads as many bytes of the
    // value as it has.
    let result = unsafe {
        libc::fsetxattr(
            file.as_raw_fd(),
            HEAD_ATTRIBUTE.as_ptr(),
            value.as_ptr().cast(),
            value.len(),
            0,
        )
    };
    if result != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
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

/// The error for a head that an object did not get in all tries.
fn changed_too_often() -> io::Error {
    io::Error::other(format!("it changed during each of {MAX_TRIES} tries"))
}

/// The error for a file that is not the one of its object.
fn damaged() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "its file is damaged")
}

/// Whether a file that was not opened as an object is at fault for it, and not
/// the system or whoever set its permissions.
fn is_of_a_damaged_file(error: &io::Error) -> bool {
    use io::ErrorKind::{InvalidData, UnexpectedEof};
    matches!(error.kind(), InvalidData | UnexpectedEof)
        || matches!(
            error.raw_os_error(),
            Some(libc::EIO | libc::EUCLEAN | libc::EBADMSG)
        )
}

/// Whether the object is at fault for a part of its body that was not read. Its
/// file is open, so only a lack of memory says nothing about it.
fn is_of_an_unreadable_body(error: &io::Error) -> bool {
    error.kind() != io::ErrorKind::OutOfMemory
}

/// An error that the store has logged.
#[derive(Debug)]
struct Logged(io::Error);

impl Display for Logged {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl Error for Logged {}

fn logged(error: io::Error) -> io::Error {
    io::Error::new(error.kind(), Logged(error))
}

/// Whether the store has logged this error, so that nobody else has to.
pub fn is_logged(error: &io::Error) -> bool {
    error.get_ref().is_some_and(|error| error.is::<Logged>())
}

/// What `result` is. `failures` counts it where it is an error.
fn noted<T>(result: io::Result<T>, failures: &Counter) -> io::Result<T> {
    if result.is_err() {
        failures.add(1);
    }
    result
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
        os::unix::fs::{MetadataExt, PermissionsExt, symlink},
        pin::{Pin, pin},
        slice,
        sync::{LazyLock, OnceLock, mpsc},
        thread,
        time::Instant,
    };

    use hyper::header;
    use tempfile::TempDir;
    use tokio::{
        runtime,
        sync::Barrier,
        task::{JoinSet, yield_now},
        time::timeout,
    };

    use crate::room::script::Script;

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

    /// The coding of the origin's form, as a store is told here by a head.
    fn coding_by_header(head: &Head) -> Option<Coding> {
        match head.headers.get(header::CONTENT_ENCODING) {
            None => Some(Coding::Identity),
            Some(name) if name == "gzip" => Some(Coding::Gzip),
            Some(name) if name == "br" => Some(Coding::Brotli),
            Some(_) => None,
        }
    }

    /// The object without names whose key has this path.
    fn key(path: &str) -> ObjectId {
        ObjectId::without_names(Key::new("www.example.com", path))
    }

    fn open(dir: &TempDir) -> Store {
        open_sized(dir, u64::MAX)
    }

    fn open_sized(dir: &TempDir, size: u64) -> Store {
        let (store, _) = Store::open(
            dir.path(),
            size,
            *NOW,
            &[],
            |_| None,
            coding_by_header,
            |_, _| None::<()>,
        )
        .unwrap();
        store
    }

    fn path(store: &Store, key: &ObjectId) -> PathBuf {
        store.files.path(id_of(key))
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

    async fn put(store: &Store, key: &ObjectId, head: Head, parts: &[&[u8]]) {
        let mut writer = store.write(key, head, Coding::Identity).await.unwrap();
        for part in parts {
            writer.write(Bytes::copy_from_slice(part)).await.unwrap();
        }
        writer.end(*NOW, QuotaGroup::default).await.unwrap();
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
    async fn stored(store: &Store, key: &ObjectId) -> Option<Vec<u8>> {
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
    async fn a_file_is_only_for_the_user_of_forebay() {
        /// Checks the permission bits of the files under `dir`, which are so many.
        #[track_caller]
        fn check(dir: &Path, count: usize) {
            let files = files_in(dir);
            assert_eq!(files.len(), count, "{files:?}");
            for file in files {
                let mode = fs::metadata(dir.join(&file)).unwrap().permissions().mode();
                assert_eq!(mode & 0o7777, 0o600, "{file} has the mode {mode:o}");
            }
        }
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        let id = by_cookie("/", "session=secret");
        let writer = store.write(&id, head(), Coding::Identity).await.unwrap();
        check(&store.files.tmp, 1);
        let form = store
            .write_form(Coding::Brotli, &key("/"), 0)
            .await
            .unwrap();
        check(&store.files.tmp, 2);
        writer.end(*NOW, QuotaGroup::default).await.unwrap();
        check(&store.files.objects, 1);
        drop(form);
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
        let id = id_of(&key("/"));
        let [a, b] = ["a", "b"].map(|quota| store.group(Some(quota)));
        let writer = store
            .write(&key("/"), head(), Coding::Identity)
            .await
            .unwrap();
        writer.end(*NOW, move || a).await.unwrap();
        let object = store.files.index.get(id).unwrap();
        assert_eq!(object.last_used, *NOW);
        assert_eq!(object.group, Some(a));
        let length = fs::metadata(path(&store, &key("/"))).unwrap().len();
        assert_eq!(object.size, length);

        store.mark_used(&key("/"), *NOW + DAY, b);
        let used = Object {
            last_used: *NOW + DAY,
            group: Some(b),
            ..object
        };
        assert_eq!(store.files.index.get(id), Some(used));
        let born = Object {
            last_used: head().times.born,
            ..object
        };
        drop(store);
        for quota in [Some(Some("c")), Some(None), None] {
            let store = Store::open(
                dir.path(),
                u64::MAX,
                *NOW,
                &[],
                |key| {
                    assert_eq!(key, "www.example.com/");
                    quota
                },
                coding_by_header,
                |_, _| None::<()>,
            );
            let store = store.unwrap().0;
            let expected = Object {
                group: quota.map(|name| store.group(name)),
                ..born
            };
            assert_eq!(store.files.index.get(id), Some(expected));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_group_of_an_object_is_asked_for_as_it_goes_into_the_index() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        let writer = store
            .write(&key("/"), head(), Coding::Identity)
            .await
            .unwrap();
        let path = path(&store, &key("/"));
        let files = store.files.clone();
        let of_quota = store.group(Some("a"));
        let group = move || {
            assert!(path.exists(), "the file has its name");
            assert!(files.index.is_locked(), "no use can be marked");
            of_quota
        };
        writer.end(*NOW, group).await.unwrap();
        assert_eq!(store.group_of(&key("/")), Some(of_quota));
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
        let (store, _) = Store::open(
            dir.path(),
            u64::MAX,
            *NOW,
            &[],
            |_| Some(Some("a")),
            coding_by_header,
            |_, _| None::<()>,
        )
        .unwrap();
        assert_eq!(store.files.index.get(id).unwrap().group, None);
    }

    #[tokio::test(start_paused = true)]
    async fn a_start_gives_the_keys_of_the_chosen_objects_that_it_keeps() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        let gone = Head {
            status: StatusCode::GONE,
            ..head()
        };
        for (path, head) in [
            ("/a?b=c", head()),
            ("/two", head()),
            ("/gone", gone),
            ("/old", keep(*NOW)),
        ] {
            put(&store, &key(path), head, &[b"body"]).await;
        }
        add_brotli(&store, &key("/two"), b"brotli").await;
        let size = file_length(&store, &key("/a?b=c"));
        drop(store);

        let choice = |head: &Head, forms: &[Form]| {
            assert_eq!(forms[0], form(Coding::Identity, 4));
            (forms.len() == 1)
                .then_some(head.status)
                .filter(|status| status.is_success())
        };
        let (store, keys) = Store::open(
            dir.path(),
            u64::MAX,
            *NOW,
            &[],
            |_| None,
            coding_by_header,
            choice,
        )
        .unwrap();
        assert_eq!(keys, [(key("/a?b=c"), StatusCode::OK)]);
        drop(store);
        // With no room for any object.
        let (_, keys) = Store::open(
            dir.path(),
            size - 1,
            *NOW,
            &[],
            |_| None,
            coding_by_header,
            choice,
        )
        .unwrap();
        assert_eq!(keys, []);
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
        store.mark_failed(&key("/"), *NOW, None);
        assert_eq!(store.state(&key("/")), None);
        for _ in 0..2 {
            put(&store, &key("/"), head(), &[b"body"]).await;
            assert_eq!(store.state(&key("/")), fine);
            store.mark_failed(&key("/"), *NOW, None);
            assert_eq!(store.state(&key("/")), failed);
        }
        store.remove(&key("/")).await.unwrap();
        put(&store, &key("/"), head(), &[b"body"]).await;
        assert_eq!(store.state(&key("/")), fine);
        store.mark_failed(&key("/"), *NOW, None);
        drop(store);
        assert_eq!(open(&dir).state(&key("/")), fine);
    }

    #[tokio::test(start_paused = true)]
    async fn a_reader_follows_the_writer() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        let mut writer = store
            .write(&key("/"), head(), Coding::Identity)
            .await
            .unwrap();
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
        let (end, ended) = tokio::join!(part(&mut reader), writer.end(*NOW, QuotaGroup::default));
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
        let mut writer = store
            .write(&key("/"), head(), Coding::Identity)
            .await
            .unwrap();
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
        let mut writer = store
            .write(&key("/"), head(), Coding::Identity)
            .await
            .unwrap();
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
        let mut writer = store
            .write(&key("/"), head(), Coding::Identity)
            .await
            .unwrap();
        let source = writer.source();
        let mut readers = JoinSet::new();
        for text in ["one", "two", "three"] {
            for _ in 0..3 {
                let source = source.clone();
                readers.spawn(async move { body(source.reader()).await });
            }
            writer.write(text.into()).await.unwrap();
        }
        writer.end(*NOW, QuotaGroup::default).await.unwrap();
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
        let mut writer = store
            .write(&key("/"), head(), Coding::Identity)
            .await
            .unwrap();
        writer.write("new".into()).await.unwrap();
        let source = writer.source();
        let early = source.reader();

        let names = store.files.lock_names();
        let end = tokio::spawn(writer.end(*NOW, QuotaGroup::default));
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
        let writer = store
            .write(&key("/"), head(), Coding::Identity)
            .await
            .unwrap();
        let source = writer.source();
        {
            let mut end = pin!(writer.end(*NOW, QuotaGroup::default));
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

        let mut writer = store
            .write(&key("/"), head(), Coding::Identity)
            .await
            .unwrap();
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
        let mut writer = store
            .write(&key("/"), new_head.clone(), Coding::Identity)
            .await
            .unwrap();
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
        writer.end(*NOW, QuotaGroup::default).await.unwrap();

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
            let mut writer = store
                .write(&key(name), head(), Coding::Identity)
                .await
                .unwrap();
            let mut old = old.source().reader();
            copies.spawn(async move {
                while writer.copy(&mut old).await.unwrap() {}
                writer.end(*NOW, QuotaGroup::default).await.unwrap();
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
        let mut writer = store
            .write(&key("/a"), head(), Coding::Identity)
            .await
            .unwrap();
        let mut reader = writer.source().reader();
        let Err(CopyError::NotRead(error)) = writer.copy(&mut old).await else {
            panic!("the old body cannot be read");
        };
        assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof);
        assert!(writer.copy(&mut old).await.is_err());
        assert!(writer.write("more".into()).await.is_err());
        assert!(writer.end(*NOW, QuotaGroup::default).await.is_err());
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
        let mut writer = store
            .write(&key("/"), head(), Coding::Identity)
            .await
            .unwrap();
        let full = File::options().write(true).open("/dev/full").unwrap();
        writer.file.source.file = OpenFile::new(full, &store.files, Use::default());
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
        let writer = runtime
            .block_on(store.write(&key("/"), head(), Coding::Identity))
            .unwrap();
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
        let mut writer = store
            .write(&key("/"), head(), Coding::Identity)
            .await
            .unwrap();
        writer.write("new".into()).await.unwrap();
        let source = writer.source();
        let full = File::options().write(true).open("/dev/full").unwrap();
        writer.file.source.file = OpenFile::new(full, &store.files, Use::default());
        let error = writer.write("more".into()).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::StorageFull);
        writer.file.source.file = source.file.clone();
        assert!(writer.write("more".into()).await.is_err());
        assert!(writer.end(*NOW, QuotaGroup::default).await.is_err());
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
            let mut writer = store
                .write(&key("/"), head(), Coding::Identity)
                .await
                .unwrap();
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
        let mut writer = store
            .write(&key("/"), head(), Coding::Identity)
            .await
            .unwrap();
        let source = writer.source();
        drop(writer.write("text".into()));
        assert!(writer.end_without_storing().is_err());
        assert!(rest(&mut source.reader()).await.1.is_err());
    }

    /// Cuts the last byte off the file of an object.
    fn cut(store: &Store, key: &ObjectId) {
        let file = File::options().write(true).open(path(store, key)).unwrap();
        file.set_len(file.metadata().unwrap().len() - 1).unwrap();
    }

    /// Waits until an object that could not be read is removed.
    async fn assert_removed(store: &Store, key: &ObjectId) {
        let start = Instant::now();
        while store.state(key).is_some() {
            let is_in_time = start.elapsed() < Duration::from_secs(10);
            assert!(is_in_time, "the object of {key:?} stays");
            yield_now().await;
        }
        assert!(!path(store, key).exists());
    }

    /// Reads what an object has to its end, as one who reads all of its forms.
    async fn read_all(store: &Store, key: &ObjectId) -> io::Result<()> {
        let object = store.read(key).await?.unwrap();
        let mut forms = object.source.reader_of(0..object.source.forms.len());
        rest(&mut forms).await.1
    }

    #[tokio::test(start_paused = true)]
    async fn an_object_whose_body_cannot_be_read_is_removed_whoever_reads_it() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        let id = key("/");
        let other = key("/other");
        put(&store, &other, head(), &[b"other"]).await;
        for who in ["a request", "a part", "a follower", "a 304", "a form"] {
            let mut writer = store.write(&id, head(), Coding::Identity).await.unwrap();
            writer.write("text".into()).await.unwrap();
            let mut follower = writer.source().reader();
            writer.end(*NOW, QuotaGroup::default).await.unwrap();
            let mut object = store.read(&id).await.unwrap().unwrap();
            let body = object.body_number().unwrap();
            cut(&store, &id);
            let error = match who {
                "a request" => object.part().await.unwrap_err(),
                "a part" => {
                    let last = Part { first: 3, last: 3 };
                    object.of_part(last).part().await.unwrap_err()
                }
                "a follower" => follower.part().await.unwrap_err(),
                _ => {
                    // The file is whole when the object is looked at.
                    let whole = File::options().write(true).open(path(&store, &id)).unwrap();
                    let length = whole.metadata().unwrap().len() + 1;
                    whole.set_len(length).unwrap();
                    let cut = move || whole.set_len(length - 1).unwrap();
                    if who == "a 304" {
                        let kept = move |_: &[Form]| {
                            cut();
                            vec![Coding::Identity]
                        };
                        let head = head();
                        let copied = store.refresh_by_copy(
                            &id,
                            &object,
                            &head,
                            kept,
                            *NOW,
                            QuotaGroup::default,
                        );
                        copied.await.unwrap_err().into()
                    } else {
                        let form = brotli_form(&store, b"brotli").await;
                        let is_wanted = move |_: &Head| {
                            cut();
                            true
                        };
                        let added = store.add_form(&id, body, form, *NOW, is_wanted).await;
                        added.unwrap_err()
                    }
                }
            };
            assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof, "{who}");
            assert_removed(&store, &id).await;
        }
        assert_eq!(failures(&store), (5, 0));
        assert_eq!(stored(&store, &other).await.unwrap(), b"other");
    }

    #[tokio::test(start_paused = true)]
    async fn an_object_that_got_another_file_stays_when_the_old_one_cannot_be_read() {
        for event in [Event::Response, Event::NotModifiedByCopy] {
            let dir = TempDir::new().unwrap();
            let store = open(&dir);
            let id = key("/");
            put(&store, &id, head(), &[b"old"]).await;
            let mut old = store.read(&id).await.unwrap().unwrap();
            let file = File::options().write(true).open(path(&store, &id)).unwrap();
            event.happen(&store).await;
            file.set_len(0).unwrap();
            old.part().await.unwrap_err();
            assert_eq!(failures(&store), (1, 0));
            // It waits for a removal that has begun.
            store.close().await;
            assert!(store.state(&id).is_some(), "{event:?}");
            read_all(&store, &id).await.unwrap();
        }
    }

    // Time is not paused, so that a reader that waits for the names is bounded.
    #[tokio::test]
    async fn a_close_waits_for_the_removal_of_what_cannot_be_read_and_none_comes_after_it() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        let (a, b) = (key("/a"), key("/b"));
        for id in [&a, &b] {
            put(&store, id, head(), &[b"text"]).await;
        }
        let mut first = store.read(&a).await.unwrap().unwrap();
        let mut second = store.read(&b).await.unwrap().unwrap();
        cut(&store, &a);
        cut(&store, &b);
        let names = store.files.names.lock().await;
        // It does not wait for the names.
        bounded(first.part()).await.unwrap_err();
        let mut closing = pin!(store.close());
        tokio::select! {
            biased;
            () = &mut closing => panic!("the removal is not over"),
            () = yield_now() => {}
        }
        drop(names);
        closing.await;
        assert_eq!(store.state(&a), None);
        assert!(!path(&store, &a).exists());

        second.part().await.unwrap_err();
        assert!(store.read(&b).await.is_err());
        assert!(path(&store, &b).exists(), "it may be one of the next store");
    }

    #[tokio::test(start_paused = true)]
    async fn an_object_whose_file_is_damaged_is_removed_when_it_is_opened() {
        type Damage = fn(&Path);
        let damages: [(&str, Damage); 3] = [
            ("empty", |file| fs::write(file, "").unwrap()),
            ("cut short", |file| {
                let bytes = fs::read(file).unwrap();
                fs::write(file, &bytes[..bytes.len() - 1]).unwrap();
            }),
            ("without a magic number", |file| {
                let mut bytes = fs::read(file).unwrap();
                bytes[0] ^= 1;
                fs::write(file, bytes).unwrap();
            }),
        ];
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        let id = key("/");
        for (count, (name, damage)) in (1..).zip(damages) {
            put(&store, &id, head(), &[b"text"]).await;
            damage(&path(&store, &id));
            assert!(store.read(&id).await.unwrap().is_none(), "{name}");
            assert_eq!(store.state(&id), None, "{name}");
            assert!(!path(&store, &id).exists(), "{name}");
            assert!(store.read(&id).await.unwrap().is_none(), "{name}");
            assert_eq!(failures(&store), (count, 0), "{name}");
        }

        // One that has taken its place just before the file is opened.
        put(&store, &id, head(), &[b"text"]).await;
        let happen = happening(&store);
        let file = path(&store, &id);
        store.before_opening(move || {
            happen(Event::Response);
            fs::write(file, "").unwrap();
        });
        assert!(store.read(&id).await.unwrap().is_none());
        assert!(
            store.state(&id).is_some(),
            "it is not the one that was read"
        );
        assert!(store.read(&id).await.unwrap().is_none());
        assert_eq!(store.state(&id), None);
    }

    #[test]
    fn only_an_error_that_is_about_the_file_says_that_it_is_damaged() {
        for (code, is_damaged) in [
            (libc::EIO, true),
            (libc::EUCLEAN, true),
            (libc::EBADMSG, true),
            (libc::EMFILE, false),
            (libc::ENFILE, false),
            (libc::ENOMEM, false),
            (libc::EACCES, false),
            (libc::EISDIR, false),
        ] {
            let error = io::Error::from_raw_os_error(code);
            assert_eq!(is_of_a_damaged_file(&error), is_damaged, "{error}");
        }
    }

    #[test]
    fn a_body_that_is_not_read_is_unreadable_unless_there_is_no_memory() {
        for (error, is_unreadable) in [
            (io::ErrorKind::UnexpectedEof.into(), true),
            (io::Error::from_raw_os_error(libc::EIO), true),
            (io::Error::from_raw_os_error(libc::ESTALE), true),
            (io::Error::from_raw_os_error(libc::ENOMEM), false),
        ] {
            assert_eq!(is_of_an_unreadable_body(&error), is_unreadable, "{error}");
        }
    }

    /// How often an object was not read, and how often a file was not written.
    fn failures(store: &Store) -> (u64, u64) {
        let counts = store.counts();
        (counts.not_read.get(), counts.not_written.get())
    }

    #[tokio::test]
    async fn what_the_system_refuses_is_counted_once() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        let id = key("/");
        put(&store, &id, head(), &[b"some text"]).await;
        let object = store.read(&id).await.unwrap().unwrap();
        let first = File::options().write(true).open("/dev/full").unwrap();
        let mut writer = store.write(&id, head(), Coding::Identity).await.unwrap();
        writer.file.source.file = OpenFile::new(first, &store.files, Use::default());
        writer.write("more".into()).await.unwrap_err();
        store.files.room.forget();
        // It is not the system that refuses these.
        writer.write("more".into()).await.unwrap_err();
        writer.end(*NOW, QuotaGroup::default).await.unwrap_err();
        let unfinished = store.write(&id, head(), Coding::Identity).await.unwrap();
        let mut follower = unfinished.source().reader();
        drop(unfinished);
        follower.part().await.unwrap_err();
        assert_eq!(failures(&store), (0, 1), "a full disk");

        // A copy that finds out which side it was.
        let full = File::options().write(true).open("/dev/full").unwrap();
        let (mut writer, mut bodies) = copying(&store, &id, head(), &object).await;
        writer.file.source.file = OpenFile::new(full, &store.files, Use::default());
        writer.copy(&mut bodies).await.unwrap_err();
        store.files.room.forget();
        assert_eq!(failures(&store), (0, 2), "a copy to a full disk");
        let (mut writer, mut bodies) = copying(&store, &id, head(), &object).await;
        File::options()
            .write(true)
            .open(path(&store, &id))
            .unwrap()
            .set_len(0)
            .unwrap();
        writer.copy(&mut bodies).await.unwrap_err();
        assert_eq!(failures(&store), (1, 2), "a copy of a file that is cut");
        object.source().reader().part().await.unwrap_err();
        assert_eq!(failures(&store), (2, 2), "a file that is cut");
        assert_removed(&store, &id).await;

        // A directory in the place of the file can be neither read nor removed.
        put(&store, &id, head(), &[b"some text"]).await;
        fs::remove_file(path(&store, &id)).unwrap();
        fs::create_dir(path(&store, &id)).unwrap();
        assert!(store.read(&id).await.is_err());
        assert_eq!(failures(&store), (3, 2), "an object that cannot be read");
        store.remove(&id).await.unwrap_err();
        assert_eq!(failures(&store), (3, 3), "one that cannot be removed");
        let mut writer = store.write(&id, head(), Coding::Identity).await.unwrap();
        writer.write("new".into()).await.unwrap();
        writer.end(*NOW, QuotaGroup::default).await.unwrap_err();
        assert_eq!(failures(&store), (3, 4), "one that does not get its name");

        fs::remove_dir_all(&store.files.tmp).unwrap();
        assert!(store.write(&id, head(), Coding::Identity).await.is_err());
        assert!(
            store
                .write_form(Coding::Brotli, &key("/"), 0)
                .await
                .is_err()
        );
        assert_eq!(failures(&store), (3, 6), "files that cannot be made");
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
                let mut writer = store
                    .write(&key("/"), head(), Coding::Identity)
                    .await
                    .unwrap();
                writer.write("one".into()).await.unwrap();
                let write = writer.write("cut".into());
                if is_polled {
                    cut_short(write).await;
                } else {
                    drop(write);
                }
                assert!(writer.write("more".into()).await.is_err());
                assert!(writer.end(*NOW, QuotaGroup::default).await.is_err());
                assert_eq!(store.state(&key("/")), None);
            }
        });
    }

    #[test]
    fn a_part_that_was_not_waited_for_is_read_again() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        runtime_with_one_thread().block_on(async {
            let mut writer = store
                .write(&key("/"), head(), Coding::Identity)
                .await
                .unwrap();
            writer.write("one".into()).await.unwrap();
            let mut reader = writer.source().reader();
            cut_short(reader.part()).await;
            writer.write("two".into()).await.unwrap();
            writer.end(*NOW, QuotaGroup::default).await.unwrap();
            assert_eq!(reader.part().await.unwrap().unwrap(), "onetwo");
            assert_eq!(reader.part().await.unwrap(), None);
        });
    }

    #[tokio::test(start_paused = true)]
    async fn a_file_does_not_say_how_long_its_body_is_before_the_end() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        let mut writer = store
            .write(&key("/"), head(), Coding::Identity)
            .await
            .unwrap();
        writer.write("body".into()).await.unwrap();
        let header = |path: &Path| fs::read(path).unwrap()[..HEADER_LENGTH].to_vec();
        let meta_length = encode_meta(&key("/"), &head()).unwrap().len();
        assert_eq!(
            header(&writer.file.tmp_path),
            encode_header(meta_length, &[form(Coding::Identity, u64::MAX)])
        );
        writer.end(*NOW, QuotaGroup::default).await.unwrap();
        assert_eq!(
            header(&path(&store, &key("/"))),
            encode_header(meta_length, &[form(Coding::Identity, 4)])
        );
    }

    fn form(coding: Coding, length: u64) -> Form {
        Form {
            coding,
            length: Some(length),
        }
    }

    /// So many bytes, which are others for another `seed`.
    fn bytes(length: u64, seed: u64) -> Vec<u8> {
        (0..length).map(|i| ((i + seed) % 251) as u8).collect()
    }

    /// A Brotli form with this body, which is no object's yet.
    async fn brotli_form(store: &Store, body: &[u8]) -> FormWriter {
        form_in(store, Coding::Brotli, body).await
    }

    /// A form with this coding and this body, which is no object's yet.
    async fn form_in(store: &Store, coding: Coding, body: &[u8]) -> FormWriter {
        let mut form = store.write_form(coding, &key("/"), 0).await.unwrap();
        for part in body.chunks(50_000) {
            form.write(Bytes::copy_from_slice(part)).await.unwrap();
        }
        assert_eq!(form.length(), body.len() as u64);
        form
    }

    /// The codings of the forms of an object, in their order.
    fn codings(object: &Reader) -> Vec<Coding> {
        object.forms().iter().map(|form| form.coding).collect()
    }

    /// The number of the body of the object with this key.
    async fn body_number(store: &Store, key: &ObjectId) -> u64 {
        let object = store.read(key).await.unwrap().unwrap();
        object.body_number().unwrap()
    }

    /// Adds a Brotli form with this body to the object with this key.
    async fn add_brotli(store: &Store, key: &ObjectId, body: &[u8]) {
        let number = body_number(store, key).await;
        let form = brotli_form(store, body).await;
        let added = store.add_form(key, number, form, *NOW, |_| true).await;
        assert_eq!(added.unwrap(), Addition::Added);
    }

    /// The form of the object with this key that has this coding.
    async fn form_of(store: &Store, key: &ObjectId, coding: Coding) -> Reader {
        let object = store.read(key).await.unwrap().unwrap();
        object.of_form(coding).unwrap()
    }

    fn index_entry(store: &Store, key: &ObjectId) -> Object {
        let object = store.files.index.get(id_of(key));
        object.unwrap()
    }

    fn file_length(store: &Store, key: &ObjectId) -> u64 {
        fs::metadata(path(store, key)).unwrap().len()
    }

    #[tokio::test(start_paused = true)]
    async fn a_file_has_the_format_of_version_2() {
        let second = 1_000_000_000_i128;
        let at = |seconds: i64| match u64::try_from(seconds) {
            Ok(after) => UNIX_EPOCH + Duration::from_secs(after),
            Err(_) => UNIX_EPOCH - Duration::from_secs(seconds.unsigned_abs()),
        };
        let head = Head {
            times: Times {
                born: at(-1),
                fresh: at(2),
                while_revalidate: at(3),
                if_error: at(4),
                keep: at(1 << 33),
            },
            status: StatusCode::GONE,
            headers: HeaderMap::from_iter([
                (header::ETAG, HeaderValue::from_static("\"a\"")),
                (header::AGE, HeaderValue::from_static("")),
            ]),
        };
        let meta = [
            &17_u32.to_le_bytes()[..],
            b"www.example.com/a",
            &[0, 0],
            &(-second).to_le_bytes(),
            &(2 * second).to_le_bytes(),
            &(3 * second).to_le_bytes(),
            &(4 * second).to_le_bytes(),
            &((1 << 33) * second).to_le_bytes(),
            &[0x9a, 0x01],
            &[4, 0, 0, 0],
            b"etag",
            &[3, 0, 0, 0],
            b"\"a\"",
            &[3, 0, 0, 0],
            b"age",
            &[0, 0, 0, 0],
        ]
        .concat();
        assert_eq!(meta.len(), 0x83);
        let start = b"forebay\0\x02\0\0\0\x83\0\0\0";
        let identity = [0, 4, 0, 0, 0, 0, 0, 0, 0];

        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        put(&store, &key("/a"), head.clone(), &[b"bo", b"dy"]).await;
        let header = [&start[..], &[1], &identity, &[0; 30]].concat();
        assert_eq!(header.len(), 56);
        let expected = [&header[..], &meta, b"body"].concat();
        assert_eq!(fs::read(path(&store, &key("/a"))).unwrap(), expected);

        add_brotli(&store, &key("/a"), &[7; 0x102]).await;
        let brotli = [2, 2, 1, 0, 0, 0, 0, 0, 0];
        let header = [&start[..], &[2], &identity, &brotli, &[0; 21]].concat();
        assert_eq!(header.len(), 56);
        let expected = [&header[..], &meta, b"body", &[7; 0x102]].concat();
        assert_eq!(fs::read(path(&store, &key("/a"))).unwrap(), expected);

        // The store does not compare the coding with the headers.
        let mut writer = store.write(&key("/a"), head, Coding::Gzip).await.unwrap();
        writer.write("gzip!".into()).await.unwrap();
        writer.end(*NOW, QuotaGroup::default).await.unwrap();
        let number = body_number(&store, &key("/a")).await;
        let form = form_in(&store, Coding::Identity, b"body").await;
        let key_a = key("/a");
        let added = store.add_form(&key_a, number, form, *NOW, |_| true).await;
        assert_eq!(added.unwrap(), Addition::Added);
        add_brotli(&store, &key("/a"), &[7; 0x102]).await;
        let gzip = [1, 5, 0, 0, 0, 0, 0, 0, 0];
        let header = [&start[..], &[3], &gzip, &identity, &brotli, &[0; 12]].concat();
        assert_eq!(header.len(), 56);
        let expected = [&header[..], &meta, b"gzip!body", &[7; 0x102]].concat();
        assert_eq!(fs::read(path(&store, &key("/a"))).unwrap(), expected);
    }

    #[tokio::test(start_paused = true)]
    async fn an_object_that_gets_a_form_is_what_it_was_and_has_both() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        let identity = bytes(MAX_COPY_LENGTH + 5, 0);
        let brotli = bytes(MAX_PART_LENGTH + 7, 100);
        let mut writer = store
            .write(&key("/"), head(), Coding::Identity)
            .await
            .unwrap();
        writer.write(identity.clone().into()).await.unwrap();
        writer.end(*NOW, QuotaGroup::default).await.unwrap();

        let old = store.read(&key("/")).await.unwrap().unwrap();
        let number = old.body_number().unwrap();
        let form = brotli_form(&store, &brotli).await;
        let group = store.group(Some("a"));
        store.mark_used(&key("/"), *NOW + DAY, group);
        store.mark_failed(&key("/"), *NOW, None);
        let before = index_entry(&store, &key("/"));
        let is_wanted = |new: &Head| *new == head();
        let now = *NOW + 2 * DAY;
        let added = store
            .add_form(&key("/"), number, form, now, is_wanted)
            .await;
        assert_eq!(added.unwrap(), Addition::Added);

        let size = file_length(&store, &key("/"));
        assert_eq!(size, before.size + brotli.len() as u64);
        let expected = Object { size, ..before };
        assert_eq!(before.group, Some(group));
        assert_eq!(before.state.failed, Some(*NOW));
        assert_eq!(index_entry(&store, &key("/")), expected);
        assert_eq!(store.files.index.size(), size);
        assert_eq!(files_in(&store.files.tmp), BTreeSet::new());

        let object = store.read(&key("/")).await.unwrap().unwrap();
        assert_eq!(*object.head(), head());
        assert_eq!(object.body_number(), Some(number));
        let forms = [
            self::form(Coding::Identity, identity.len() as u64),
            self::form(Coding::Brotli, brotli.len() as u64),
        ];
        assert_eq!(object.forms(), forms);
        assert!(object.of_form(Coding::Gzip).is_none());
        for (coding, expected) in [(Coding::Identity, &identity), (Coding::Brotli, &brotli)] {
            let length = expected.len() as u64;
            let whole = object.of_form(coding).unwrap();
            assert_eq!(*whole.head(), head());
            assert_eq!(whole.body_length(), Some(length), "{coding:?}");
            assert_eq!(whole.written(), length, "{coding:?}");
            assert!(body(whole).await == *expected, "{coding:?} is another body");
            for (first, last) in [
                (0, 0),
                (3, MAX_PART_LENGTH + 3),
                (length - 1, length - 1),
                (length - 2, length + 9),
                (length, length + 9),
            ] {
                let reader = object.of_form(coding).unwrap();
                let got = body(reader.of_part(Part { first, last })).await;
                let end = (last + 1).min(length) as usize;
                let part = &expected[first as usize..end];
                assert!(got == part, "{first}-{last} of {coding:?}");
            }
        }
        // Without being asked for a form it gives the first.
        assert_eq!(object.body_length(), Some(identity.len() as u64));
        assert_eq!(object.written(), identity.len() as u64);
        assert!(body(object.source().reader()).await == identity);
        assert!(body(object).await == identity);
        assert_eq!(old.forms(), forms[..1]);
        assert!(body(old).await == identity, "the old file changed");
    }

    #[tokio::test(start_paused = true)]
    async fn forms_without_a_byte_are_read_to_their_end() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        for (path, identity, brotli) in [
            ("/first", &b""[..], &b"brotli"[..]),
            ("/last", b"body", b""),
            ("/both", b"", b""),
        ] {
            put(&store, &key(path), head(), &[identity]).await;
            add_brotli(&store, &key(path), brotli).await;
            for (coding, expected) in [(Coding::Identity, identity), (Coding::Brotli, brotli)] {
                let reader = form_of(&store, &key(path), coding).await;
                assert_eq!(body(reader).await, expected, "{coding:?} of {path}");
            }
        }
        for (path, bodies) in [
            ("/origin", [&b""[..], b"body", b"brotli"]),
            ("/middle", [b"gzip", b"", b"brotli"]),
            ("/all", [b"", b"", b""]),
        ] {
            let key = key(path);
            let head = head_in(Coding::Gzip);
            let mut writer = store.write(&key, head, Coding::Gzip).await.unwrap();
            writer.write(bodies[0].into()).await.unwrap();
            writer.end(*NOW, QuotaGroup::default).await.unwrap();
            let number = body_number(&store, &key).await;
            let made = [Coding::Identity, Coding::Brotli];
            for (coding, body) in made.into_iter().zip(&bodies[1..]) {
                let form = form_in(&store, coding, body).await;
                let added = store.add_form(&key, number, form, *NOW, |_| true).await;
                assert_eq!(added.unwrap(), Addition::Added);
            }
            let all = [Coding::Gzip, Coding::Identity, Coding::Brotli];
            for (coding, expected) in all.into_iter().zip(bodies) {
                let reader = form_of(&store, &key, coding).await;
                assert_eq!(body(reader).await, expected, "{coding:?} of {path}");
            }
        }
    }

    /// What happens to the object for `/` while a form is added to it.
    #[derive(Clone, Copy, Debug)]
    enum Event {
        Response,
        /// The file stays.
        NotModified,
        /// The new file has every form.
        NotModifiedByCopy,
        /// The new file has the first form alone.
        NotModifiedWithoutTheMade,
        Purge,
        Eviction,
        Loss,
    }

    /// The head that a 304 gives an object.
    fn refreshed_head() -> Head {
        Head {
            times: times(*NOW),
            headers: HeaderMap::from_iter([(header::ETAG, HeaderValue::from_static("\"b\""))]),
            ..head()
        }
    }

    /// The head that a 304 gives the object with this one, which keeps its
    /// `Content-Encoding`.
    fn refreshed(old: &Head) -> Head {
        let mut head = refreshed_head();
        if let Some(name) = old.headers.get(header::CONTENT_ENCODING) {
            head.headers.insert(header::CONTENT_ENCODING, name.clone());
        }
        head
    }

    impl Event {
        async fn happen(self, store: &Store) {
            let key = key("/");
            match self {
                Self::Response => put(store, &key, head(), &[b"new"]).await,
                Self::NotModified => refresh(store, &key).await,
                Self::NotModifiedByCopy => {
                    let old = store.read(&key).await.unwrap().unwrap();
                    let head = refreshed(old.head());
                    refresh_by_copy(store, &key, head, &old, &codings(&old)).await;
                }
                Self::NotModifiedWithoutTheMade => {
                    let old = store.read(&key).await.unwrap().unwrap();
                    let first = [codings(&old)[0]];
                    refresh_by_copy(store, &key, refreshed(old.head()), &old, &first).await;
                }
                Self::Purge => store.remove(&key).await.unwrap(),
                Self::Eviction => {
                    let _names = store.files.names.lock().await;
                    take(&store.files, "/");
                }
                Self::Loss => {
                    fs::remove_file(path(store, &key)).unwrap();
                    assert!(store.read(&key).await.unwrap().is_none());
                }
            }
        }
    }

    /// Does `work` with a store in a thread where that may block. The store may
    /// have this, as it does not keep the store open.
    fn within<F: Future<Output = ()>>(
        store: &Store,
        work: impl FnOnce(Store) -> F + Send + 'static,
    ) -> impl FnOnce() + Send + 'static {
        let (files, closer) = (Arc::downgrade(&store.files), Arc::downgrade(&store._closer));
        let runtime = Handle::current();
        move || {
            let store = Store {
                files: files.upgrade().unwrap(),
                _closer: closer.upgrade().unwrap(),
            };
            runtime.block_on(work(store));
        }
    }

    /// Has an event happen in a thread where that may block. The store may have
    /// it, as it does not keep the store open.
    fn happening(store: &Store) -> impl Fn(Event) + Send + 'static {
        let (files, closer) = (Arc::downgrade(&store.files), Arc::downgrade(&store._closer));
        let runtime = Handle::current();
        move |event| {
            let store = Store {
                files: files.upgrade().unwrap(),
                _closer: closer.upgrade().unwrap(),
            };
            runtime.block_on(event.happen(&store));
        }
    }

    /// Has each of `events` happen just before the next form or head goes to its object,
    /// and says how many are left.
    fn before_changes(store: &Store, events: &[Event]) -> Arc<Mutex<Vec<Event>>> {
        let left = Arc::new(Mutex::new(events.to_vec()));
        let events = left.clone();
        let happen = happening(store);
        let work = move || {
            let mut events = events.lock().unwrap();
            if !events.is_empty() {
                happen(events.remove(0));
            }
        };
        store.before_change(work);
        left
    }

    #[tokio::test(start_paused = true)]
    async fn a_form_of_a_body_that_is_replaced_or_gone_is_refused() {
        use Event::*;
        for (before, during) in [
            (vec![Response], vec![]),
            (vec![Purge], vec![]),
            (vec![Eviction], vec![]),
            (vec![Loss], vec![]),
            (vec![Purge, Response], vec![]),
            (vec![Response, NotModified], vec![]),
            (vec![Response, NotModifiedByCopy], vec![]),
            (vec![], vec![Response]),
            (vec![], vec![Purge]),
            (vec![], vec![Eviction]),
            (vec![], vec![Loss]),
            (vec![NotModified], vec![NotModifiedByCopy, Response]),
            (vec![], vec![NotModified, NotModified, Purge]),
            (vec![], vec![NotModified, NotModified, Response]),
        ] {
            let name = format!("{before:?} before and {during:?} during the tries");
            let dir = TempDir::new().unwrap();
            let store = open(&dir);
            put(&store, &key("/"), head(), &[b"old"]).await;
            let number = body_number(&store, &key("/")).await;
            let form = brotli_form(&store, b"late").await;
            for event in &before {
                event.happen(&store).await;
            }
            let left = before_changes(&store, &during);
            let added = store
                .add_form(&key("/"), number, form, *NOW, |_| true)
                .await;
            assert_eq!(added.unwrap(), Addition::OtherBody, "{name}");
            assert!(left.lock().unwrap().is_empty(), "{name}");
            assert_eq!(files_in(&store.files.tmp), BTreeSet::new(), "{name}");
            let is_new = matches!(
                before.iter().chain(&during).last(),
                Some(Response | NotModified | NotModifiedByCopy)
            );
            let expected = is_new.then_some(&b"new"[..]);
            let object = store.read(&key("/")).await.unwrap();
            let forms = object.as_ref().map(Reader::forms);
            assert_eq!(
                forms,
                is_new.then(|| vec![self::form(Coding::Identity, 3)]),
                "{name}"
            );
            let stored = stored(&store, &key("/")).await;
            assert_eq!(stored.as_deref(), expected, "{name}");
            let size = if is_new {
                file_length(&store, &key("/"))
            } else {
                0
            };
            assert_eq!(store.files.index.size(), size, "{name}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_reader_never_says_the_number_of_a_newer_body_than_it_reads() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        put(&store, &key("/"), head(), &[b"old"]).await;
        let happen = happening(&store);
        store.before_opening(move || happen(Event::Response));
        let object = store.read(&key("/")).await.unwrap().unwrap();
        assert!(store.files.before_opening.lock().unwrap().is_empty());
        // As if it was made from what the reader gives.
        let form = brotli_form(&store, b"brotli").await;
        let number = object.body_number().unwrap();
        let added = store
            .add_form(&key("/"), number, form, *NOW, |_| true)
            .await;
        assert_eq!(added.unwrap(), Addition::OtherBody);
        assert_eq!(
            stored(&store, &key("/")).await.as_deref(),
            Some(&b"new"[..])
        );
    }

    #[tokio::test(start_paused = true)]
    async fn no_object_changes_between_the_look_at_it_and_the_name_of_its_new_file() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        put(&store, &key("/"), head(), &[b"body"]).await;
        let (say, said) = mpsc::channel();
        let files = Arc::downgrade(&store.files);
        let look = move || {
            let files = files.upgrade().unwrap();
            say.send(files.names.try_lock().is_err()).unwrap();
        };
        *store.files.before_added_name.lock().unwrap() = Some(Box::new(look));
        add_brotli(&store, &key("/"), b"brotli").await;
        assert_eq!(said.try_recv(), Ok(true), "another can change the names");
    }

    #[tokio::test(start_paused = true)]
    async fn a_form_goes_to_the_object_that_a_304_has_refreshed() {
        use Event::{NotModified, NotModifiedByCopy};
        let counts = [(1, 0), (2, 0), (0, 1), (0, 2), (1, 2)];
        let events = [NotModified, NotModifiedByCopy];
        let cases = events.map(|event| counts.map(|(before, during)| (event, before, during)));
        for (event, before, during) in cases.concat() {
            let name = format!("{event:?}, {before} before and {during} during the tries");
            let dir = TempDir::new().unwrap();
            let store = open(&dir);
            put(&store, &key("/"), head(), &[b"body"]).await;
            let number = body_number(&store, &key("/")).await;
            let form = brotli_form(&store, b"brotli").await;
            for _ in 0..before {
                event.happen(&store).await;
            }
            let left = before_changes(&store, &vec![event; during]);
            let added = store
                .add_form(&key("/"), number, form, *NOW, |_| true)
                .await;
            assert_eq!(added.unwrap(), Addition::Added, "{name}");
            assert!(left.lock().unwrap().is_empty(), "{name}");
            assert_eq!(files_in(&store.files.tmp), BTreeSet::new(), "{name}");
            let object = store.read(&key("/")).await.unwrap().unwrap();
            assert_eq!(*object.head(), refreshed_head(), "{name}");
            let file = File::open(path(&store, &key("/"))).unwrap();
            assert_eq!(attribute(&file), None, "{name}: the meta has the head");
            assert_eq!(object.body_number(), Some(number), "{name}");
            let brotli = object.of_form(Coding::Brotli).unwrap();
            assert_eq!(body(brotli).await, b"brotli", "{name}");
            assert_eq!(body(object).await, b"body", "{name}");
            let entry = index_entry(&store, &key("/"));
            assert_eq!(entry.state, state(refreshed_head().times), "{name}");
            assert_eq!(entry.size, file_length(&store, &key("/")), "{name}");
        }
    }

    /// The number of the file of an object, and its bytes.
    fn file_of(store: &Store, id: &ObjectId) -> (u64, Vec<u8>) {
        let path = path(store, id);
        (fs::metadata(&path).unwrap().ino(), fs::read(&path).unwrap())
    }

    /// The attribute of the file of an object that has its head, or `None` where
    /// it has none.
    fn attribute_of(store: &Store, id: &ObjectId) -> Option<Vec<u8>> {
        attribute(&File::open(path(store, id)).unwrap())
    }

    /// Sets that attribute.
    fn give_attribute(store: &Store, id: &ObjectId, value: &[u8]) {
        let file = File::open(path(store, id)).unwrap();
        set_attribute(&file, value).unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn the_attribute_of_a_refreshed_file_has_the_format_of_version_1() {
        let second = 1_000_000_000_i128;
        let at = |seconds: u64| UNIX_EPOCH + Duration::from_secs(seconds);
        let new = Head {
            times: Times {
                born: UNIX_EPOCH - Duration::from_secs(1),
                fresh: at(2),
                while_revalidate: at(3),
                if_error: at(4),
                keep: at(1 << 33),
            },
            headers: HeaderMap::from_iter([
                (header::ETAG, HeaderValue::from_static("\"b\"")),
                (header::AGE, HeaderValue::from_static("")),
            ]),
            ..head()
        };
        let expected = [
            &[1][..],
            &(-second).to_le_bytes(),
            &(2 * second).to_le_bytes(),
            &(3 * second).to_le_bytes(),
            &(4 * second).to_le_bytes(),
            &((1 << 33) * second).to_le_bytes(),
            &[4, 0, 0, 0],
            b"etag",
            &[3, 0, 0, 0],
            b"\"b\"",
            &[3, 0, 0, 0],
            b"age",
            &[0, 0, 0, 0],
        ]
        .concat();
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        put(&store, &key("/"), head(), &[b"body"]).await;
        assert_eq!(attribute_of(&store, &key("/")), None);
        let old = store.read(&key("/")).await.unwrap().unwrap();
        let given = give_head(&store, &key("/"), &new, &old).await;
        assert!(matches!(given, Ok(Refresh::Done(_))));
        assert_eq!(attribute_of(&store, &key("/")), Some(expected));
    }

    #[tokio::test(start_paused = true)]
    async fn an_attribute_that_does_not_fit_the_first_room_is_read_with_the_next() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        put(&store, &key("/"), head(), &[b"body"]).await;
        let file = File::open(path(&store, &key("/"))).unwrap();
        assert_eq!(attribute_within(&file, &[1, 100]), None);
        let value = [7; 100];
        set_attribute(&file, &value).unwrap();
        for (room, is_read) in [
            (&[100][..], true),
            (&[99, 100], true),
            (&[1, 2, 200], true),
            (&[1, 99], false),
        ] {
            let read = attribute_within(&file, room);
            assert_eq!(read.as_deref(), is_read.then_some(&value[..]), "{room:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_object_that_is_refreshed_has_the_head_and_the_file_that_was_there() {
        let dir = TempDir::new().unwrap();
        let mut store = open(&dir);
        let id = key("/");
        put(&store, &id, head(), &[b"body"]).await;
        add_brotli(&store, &id, b"brotli").await;
        let before = file_of(&store, &id);
        let number = body_number(&store, &id).await;
        let mut slow = store.read(&id).await.unwrap().unwrap();
        for (seconds, etag) in [(10, "\"b\""), (20, "\"c\"")] {
            let new = Head {
                times: times(*NOW + Duration::from_secs(seconds)),
                headers: HeaderMap::from_iter([(header::ETAG, etag.parse().unwrap())]),
                ..head()
            };
            store.mark_failed(&id, *NOW, None);
            let old = store.read(&id).await.unwrap().unwrap();
            let every = |forms: &[Form]| forms.iter().map(|form| form.coding).collect();
            let used = *NOW + Duration::from_secs(seconds + 1);
            let group = store.group(Some("a"));
            let given = store
                .refresh(&id, &old, &new, every, used, move || group)
                .await;
            let Ok(Refresh::Done(given)) = given else {
                panic!("the object is not refreshed");
            };
            let entry = Object {
                size: file_length(&store, &id),
                state: state(new.times),
                last_used: used,
                group: Some(group),
            };
            assert_eq!(index_entry(&store, &id), entry);
            let stored = store.read(&id).await.unwrap().unwrap();
            for object in [given, stored] {
                assert_eq!(*object.head(), new);
                assert_eq!(object.body_number(), Some(number));
                assert_eq!(codings(&object), [Coding::Identity, Coding::Brotli]);
                let brotli = object.of_form(Coding::Brotli).unwrap();
                assert_eq!(body(brotli).await, b"brotli");
                assert_eq!(body(object).await, b"body");
            }
            assert!(file_of(&store, &id) == before, "it is another file");
        }
        assert_eq!(*slow.head(), head());
        assert_eq!(part(&mut slow).await.unwrap(), "body");
        let last = store.read(&id).await.unwrap().unwrap().head().clone();
        drop(slow);
        store.close().await;
        drop(store);
        store = open(&dir);
        assert_eq!(*store.read(&id).await.unwrap().unwrap().head(), last);
        assert_eq!(index_entry(&store, &id).state, state(last.times));
        assert!(file_of(&store, &id) == before, "it is another file");
    }

    #[tokio::test(start_paused = true)]
    async fn a_head_that_the_file_does_not_take_needs_a_copy_which_has_it_in_its_meta() {
        let long = Head {
            headers: HeaderMap::from_iter([(
                header::ETAG,
                HeaderValue::from_str(&"a".repeat(MAX_ATTRIBUTE_LENGTH)).unwrap(),
            )]),
            ..refreshed_head()
        };
        for (code, new) in [
            (Some(libc::EOPNOTSUPP), refreshed_head()),
            (Some(libc::ENOSPC), refreshed_head()),
            (Some(libc::EDQUOT), refreshed_head()),
            (Some(libc::EPERM), refreshed_head()),
            // The system itself refuses this one.
            (None, long),
        ] {
            for is_refreshed in [false, true] {
                let name = format!("{code:?}, refreshed before: {is_refreshed}");
                let dir = TempDir::new().unwrap();
                let store = open(&dir);
                let id = key("/");
                put(&store, &id, head(), &[b"body"]).await;
                add_brotli(&store, &id, b"brotli").await;
                if is_refreshed {
                    refresh(&store, &id).await;
                    assert!(attribute_of(&store, &id).is_some());
                }
                let old = store.read(&id).await.unwrap().unwrap();
                let before = file_of(&store, &id);
                let (entry, attribute) = (index_entry(&store, &id), attribute_of(&store, &id));
                store.refuse_attributes(code);
                let given = give_head(&store, &id, &new, &old).await;
                let Ok(Refresh::NeedsCopy(given)) = given else {
                    panic!("{name}: it needs no copy");
                };
                assert_eq!(*given.head(), new, "{name}");
                assert_eq!(body(given).await, b"body", "{name}");
                assert!(file_of(&store, &id) == before, "{name}");
                assert_eq!(attribute_of(&store, &id), attribute, "{name}");
                assert_eq!(index_entry(&store, &id), entry, "{name}");
                assert_eq!(store.counts().not_written.get(), 0, "{name}");

                let number = body_number(&store, &id).await;
                refresh_by_copy(&store, &id, new.clone(), &old, &codings(&old)).await;
                assert_ne!(file_of(&store, &id).0, before.0, "{name}");
                assert_eq!(attribute_of(&store, &id), None, "{name}");
                assert_eq!(body_number(&store, &id).await, number, "{name}");
                store.close().await;
                drop((old, store));
                let object = open(&dir).read(&id).await.unwrap().unwrap();
                assert_eq!(*object.head(), new, "{name}");
                assert_eq!(codings(&object), [Coding::Identity, Coding::Brotli]);
                assert_eq!(body(object).await, b"body", "{name}");
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_object_that_is_used_while_a_304_copies_it_keeps_that_use() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        let id = key("/");
        put(&store, &id, head(), &[b"body"]).await;
        let old = store.read(&id).await.unwrap().unwrap();
        let mut work = Some(within(&store, async |store| {
            store.mark_used(&key("/"), *NOW + DAY, QuotaGroup::default());
        }));
        store.before_change(move || work.take().unwrap()());
        Way::Copy.give(&store, &old).await.unwrap();
        let entry = index_entry(&store, &id);
        assert_eq!(entry.state, state(refreshed_head().times));
        assert_eq!(entry.last_used, *NOW + DAY);
    }

    #[tokio::test(start_paused = true)]
    async fn a_body_is_removed_by_its_number_whatever_file_and_head_it_has() {
        use Event::{NotModified, NotModifiedByCopy, Purge, Response};
        for (events, is_left) in [
            (&[][..], false),
            (&[NotModified], false),
            (&[NotModifiedByCopy], false),
            (&[Response], true),
            (&[Response, NotModified], true),
            (&[Purge, Response], true),
            (&[Purge], false),
        ] {
            let dir = TempDir::new().unwrap();
            let store = open(&dir);
            let id = key("/");
            put(&store, &id, head(), &[b"old"]).await;
            let old = store.read(&id).await.unwrap().unwrap().body_number();
            for event in events {
                event.happen(&store).await;
            }
            store.remove_body(&id, None).await.unwrap();
            store.remove_body(&id, old).await.unwrap();
            let left = stored(&store, &id).await;
            let expected = is_left.then_some(&b"new"[..]);
            assert_eq!(left.as_deref(), expected, "{events:?}");
            let files = files_in(&store.files.objects).len();
            assert_eq!(files, usize::from(is_left), "{events:?}");
        }
    }

    /// Counts the syncs of an attribute from here on.
    fn count_syncs(store: &Store) -> Arc<AtomicUsize> {
        let count = Arc::new(AtomicUsize::new(0));
        let counted = count.clone();
        store.before_sync(move || {
            counted.fetch_add(1, Ordering::Relaxed);
            Ok(())
        });
        count
    }

    /// Those times with each moved by so many seconds: `fresh`, `while_revalidate`,
    /// `if_error` and `keep`.
    fn moved(times: Times, seconds: [i64; 4]) -> Times {
        let by = |time: SystemTime, seconds: i64| {
            let distance = Duration::from_secs(seconds.unsigned_abs());
            if seconds < 0 {
                time - distance
            } else {
                time + distance
            }
        };
        Times {
            born: times.born,
            fresh: by(times.fresh, seconds[0]),
            while_revalidate: by(times.while_revalidate, seconds[1]),
            if_error: by(times.if_error, seconds[2]),
            keep: by(times.keep, seconds[3]),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_head_with_a_time_that_ends_before_the_last_one_is_synced() {
        for (changes, is_synced) in [
            ([0, 0, 0, 0], false),
            ([1, 1, 1, 1], false),
            ([-1, 0, 0, 0], true),
            ([0, -1, 0, 0], true),
            ([0, 0, -1, 0], true),
            ([0, 0, 0, -1], true),
            ([1, -1, 1, 1], true),
        ] {
            let dir = TempDir::new().unwrap();
            let store = open(&dir);
            let id = key("/");
            put(&store, &id, head(), &[b"body"]).await;
            // Each time ends after that of the meta, and only the last one counts.
            refresh(&store, &id).await;
            let count = count_syncs(&store);
            let old = store.read(&id).await.unwrap().unwrap();
            let new = Head {
                times: moved(refreshed_head().times, changes),
                ..refreshed_head()
            };
            let given = give_head(&store, &id, &new, &old).await;
            assert!(matches!(given, Ok(Refresh::Done(_))), "{changes:?}");
            let synced = count.load(Ordering::Relaxed);
            assert_eq!(synced, usize::from(is_synced), "{changes:?}");
            let object = store.read(&id).await.unwrap().unwrap();
            assert_eq!(*object.head(), new, "{changes:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_head_is_compared_with_the_one_that_the_object_has_by_then() {
        // The object gets the times of `refreshed_head` while the head comes, which
        // end after these, and these after the first ones.
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        put(&store, &key("/"), head(), &[b"body"]).await;
        let old = store.read(&key("/")).await.unwrap().unwrap();
        let new = Head {
            times: moved(refreshed_head().times, [-1; 4]),
            ..refreshed_head()
        };
        assert!(!new.times.end_before(&head().times));
        let left = before_changes(&store, &[Event::NotModified]);
        let count = count_syncs(&store);
        let given = give_head(&store, &key("/"), &new, &old).await;
        assert!(matches!(given, Ok(Refresh::Done(_))));
        assert!(left.lock().unwrap().is_empty());
        assert_eq!(count.load(Ordering::Relaxed), 1);
        let object = store.read(&key("/")).await.unwrap().unwrap();
        assert_eq!(*object.head(), new);
    }

    #[tokio::test(start_paused = true)]
    async fn a_head_that_comes_while_another_is_synced_is_synced_too() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        put(&store, &key("/"), head(), &[b"body"]).await;
        let count = count_syncs(&store);
        let other = Syncing::begin(&store.files.syncs);
        refresh(&store, &key("/")).await;
        assert_eq!(count.load(Ordering::Relaxed), 1);
        drop(other);
        refresh(&store, &key("/")).await;
        assert_eq!(count.load(Ordering::Relaxed), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_sync_holds_up_no_other_object_and_an_object_goes_when_it_fails() {
        for is_replaced in [false, true] {
            let dir = TempDir::new().unwrap();
            let store = open(&dir);
            let id = key("/");
            put(&store, &id, refreshed_head(), &[b"old"]).await;
            let old = store.read(&id).await.unwrap().unwrap();
            let files = Arc::downgrade(&store.files);
            let happen = happening(&store);
            store.before_sync(move || {
                let names = files.upgrade().unwrap();
                assert!(names.names.try_lock().is_ok(), "the names are locked");
                let times = names.index.get(id_of(&key("/"))).unwrap().state.times;
                assert_eq!(times, head().times);
                if is_replaced {
                    happen(Event::Response);
                }
                Err(io::Error::from_raw_os_error(libc::EIO))
            });
            let Err(error) = give_head(&store, &id, &head(), &old).await else {
                panic!("the sync has not failed");
            };
            assert_eq!(error.raw_os_error(), Some(libc::EIO));
            assert_eq!(failures(&store), (0, 1));
            assert_eq!(store.files.syncs.load(Ordering::Relaxed), 0);
            let left = stored(&store, &id).await;
            let expected = is_replaced.then_some(&b"new"[..]);
            assert_eq!(left.as_deref(), expected);
            let files = files_in(&store.files.objects).len();
            assert_eq!(files, usize::from(is_replaced));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_attribute_that_cannot_be_read_leaves_the_head_that_the_file_has() {
        let whole = encode_attribute(&refreshed_head());
        let changed = |at: usize, byte: u8| {
            let mut value = whole.clone();
            value[at] = byte;
            value
        };
        let of_times = 1 + 5 * 16;
        for (name, value) in [
            ("empty", Vec::new()),
            ("of version 0", changed(0, 0)),
            ("of version 2", changed(0, 2)),
            ("the version alone", whole[..1].to_vec()),
            ("cut in its times", whole[..of_times - 1].to_vec()),
            ("cut in its headers", whole[..whole.len() - 1].to_vec()),
            ("with more after them", [&whole[..], &[0]].concat()),
            ("with a time that there is none of", changed(16, 0x7f)),
            ("with a name that is too long", changed(of_times, 200)),
            ("with a name that is none", changed(of_times + 4, b' ')),
            ("with a value that is none", changed(whole.len() - 1, b'\n')),
        ] {
            let dir = TempDir::new().unwrap();
            let store = open(&dir);
            let id = key("/");
            put(&store, &id, head(), &[b"body"]).await;
            give_attribute(&store, &id, &value);
            let object = store.read(&id).await.unwrap().unwrap();
            assert_eq!(*object.head(), head(), "{name}");
            store.close().await;
            drop((object, store));

            let store = open(&dir);
            assert_eq!(
                index_entry(&store, &id).state,
                state(head().times),
                "{name}"
            );
            let object = store.read(&id).await.unwrap().unwrap();
            assert_eq!(*object.head(), head(), "{name}");
            assert_eq!(body(object).await, b"body", "{name}");
            // The next 304 sets one that can be read.
            refresh(&store, &id).await;
            let object = store.read(&id).await.unwrap().unwrap();
            assert_eq!(*object.head(), refreshed_head(), "{name}");
        }
    }

    /// The two ways in which an object gets the head of a 304.
    #[derive(Clone, Copy, Debug)]
    enum Way {
        Attribute,
        Copy,
    }

    impl Way {
        /// Has the object for `/` get the head of a 304 to a fetch that has read
        /// `old`, by which it may have every form.
        async fn give(self, store: &Store, old: &Reader) -> io::Result<()> {
            match self {
                Self::Attribute => {
                    give_head(store, &key("/"), &refreshed_head(), old).await?;
                }
                Self::Copy => {
                    let every = |forms: &[Form]| forms.iter().map(|form| form.coding).collect();
                    let head = refreshed_head();
                    let id = key("/");
                    let copied =
                        store.refresh_by_copy(&id, old, &head, every, *NOW, QuotaGroup::default);
                    copied.await?;
                }
            }
            Ok(())
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_form_that_comes_before_a_304_is_kept_by_it() {
        for way in [Way::Attribute, Way::Copy] {
            for is_during in [false, true] {
                let name = format!("{way:?}, during it: {is_during}");
                let dir = TempDir::new().unwrap();
                let store = open(&dir);
                let id = key("/");
                put(&store, &id, head(), &[b"body"]).await;
                let old = store.read(&id).await.unwrap().unwrap();
                if is_during {
                    let mut work = Some(within(&store, async |store| {
                        add_brotli(&store, &key("/"), b"brotli").await;
                    }));
                    store.before_change(move || {
                        if let Some(work) = work.take() {
                            work();
                        }
                    });
                } else {
                    add_brotli(&store, &id, b"brotli").await;
                }
                way.give(&store, &old).await.unwrap();
                assert_eq!(files_in(&store.files.tmp), BTreeSet::new(), "{name}");
                let object = store.read(&id).await.unwrap().unwrap();
                assert_eq!(*object.head(), refreshed_head(), "{name}");
                assert_eq!(object.body_number(), old.body_number(), "{name}");
                let brotli = object.of_form(Coding::Brotli).unwrap();
                assert_eq!(body(brotli).await, b"brotli", "{name}");
                assert_eq!(body(object).await, b"body", "{name}");
                let entry = index_entry(&store, &id);
                assert_eq!(entry.size, file_length(&store, &id), "{name}");
                assert_eq!(entry.state, state(refreshed_head().times), "{name}");
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_304_about_a_body_that_is_replaced_or_gone_changes_nothing() {
        use Event::{Eviction, Loss, Purge, Response};
        for way in [Way::Attribute, Way::Copy] {
            for event in [Response, Purge, Eviction, Loss] {
                for is_during in [false, true] {
                    let name = format!("{way:?}, {event:?}, during it: {is_during}");
                    let dir = TempDir::new().unwrap();
                    let store = open(&dir);
                    let id = key("/");
                    put(&store, &id, head(), &[b"old"]).await;
                    let old = store.read(&id).await.unwrap().unwrap();
                    if is_during {
                        let left = before_changes(&store, &[event]);
                        way.give(&store, &old).await.unwrap();
                        assert!(left.lock().unwrap().is_empty(), "{name}");
                    } else {
                        event.happen(&store).await;
                        way.give(&store, &old).await.unwrap();
                    }
                    assert_eq!(files_in(&store.files.tmp), BTreeSet::new(), "{name}");
                    let object = store.read(&id).await.unwrap();
                    if matches!(event, Response) {
                        let object = object.unwrap();
                        assert_eq!(*object.head(), head(), "{name}");
                        assert_eq!(attribute_of(&store, &id), None, "{name}");
                        assert_eq!(index_entry(&store, &id).state, state(head().times));
                        assert_eq!(body(object).await, b"new", "{name}");
                    } else {
                        assert!(object.is_none(), "{name}");
                        assert_eq!(files_in(&store.files.objects), BTreeSet::new(), "{name}");
                        assert_eq!(store.files.index.size(), 0, "{name}");
                    }
                    assert_eq!(body(old).await, b"old", "{name}");
                }
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_head_is_given_up_when_the_object_gets_another_file_during_three_tries() {
        for way in [Way::Attribute, Way::Copy] {
            let dir = TempDir::new().unwrap();
            let store = open(&dir);
            put(&store, &key("/"), head(), &[b"body"]).await;
            let old = store.read(&key("/")).await.unwrap().unwrap();
            let left = before_changes(&store, &[Event::NotModifiedByCopy; 4]);
            let error = way.give(&store, &old).await.unwrap_err();
            assert_eq!(error.to_string(), "it changed during each of 3 tries");
            assert_eq!(left.lock().unwrap().len(), 1, "{way:?}");
            assert_eq!(files_in(&store.files.tmp), BTreeSet::new(), "{way:?}");
            let stored = stored(&store, &key("/")).await;
            assert_eq!(stored.unwrap(), b"body", "{way:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_object_that_a_304_has_refreshed_is_removed_when_its_body_cannot_be_read() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        let id = key("/");
        put(&store, &id, head(), &[b"body"]).await;
        let mut old = store.read(&id).await.unwrap().unwrap();
        refresh(&store, &id).await;
        cut(&store, &id);
        old.part().await.unwrap_err();
        assert_removed(&store, &id).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_form_is_given_up_when_the_object_is_refreshed_during_three_tries() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        put(&store, &key("/"), head(), &[b"body"]).await;
        let number = body_number(&store, &key("/")).await;
        let form = brotli_form(&store, b"brotli").await;
        let left = before_changes(&store, &[Event::NotModified; 4]);
        let added = store
            .add_form(&key("/"), number, form, *NOW, |_| true)
            .await;
        assert_eq!(added.unwrap(), Addition::Refreshed);
        assert_eq!(left.lock().unwrap().len(), 1, "it was tried three times");
        assert_eq!(files_in(&store.files.tmp), BTreeSet::new());
        let object = store.read(&key("/")).await.unwrap().unwrap();
        assert_eq!(*object.head(), refreshed_head());
        assert_eq!(object.forms(), [self::form(Coding::Identity, 4)]);
        assert_eq!(body(object).await, b"body");
    }

    #[tokio::test(start_paused = true)]
    async fn a_form_that_the_head_does_not_want_any_more_is_refused() {
        for (before, during) in [(1, 0), (0, 1)] {
            let dir = TempDir::new().unwrap();
            let store = open(&dir);
            put(&store, &key("/"), head(), &[b"body"]).await;
            let number = body_number(&store, &key("/")).await;
            let form = brotli_form(&store, b"brotli").await;
            for _ in 0..before {
                Event::NotModified.happen(&store).await;
            }
            before_changes(&store, &vec![Event::NotModified; during]);
            let is_wanted = |new: &Head| *new == head();
            let added = store
                .add_form(&key("/"), number, form, *NOW, is_wanted)
                .await;
            assert_eq!(added.unwrap(), Addition::NotWanted);
            assert_eq!(files_in(&store.files.tmp), BTreeSet::new());
            let object = store.read(&key("/")).await.unwrap().unwrap();
            assert_eq!(*object.head(), refreshed_head());
            assert_eq!(object.forms(), [self::form(Coding::Identity, 4)]);
            let size = file_length(&store, &key("/"));
            assert_eq!(index_entry(&store, &key("/")).size, size);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_number_of_a_body_is_kept_by_its_copies_alone() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        put(&store, &key("/"), head(), &[b"body"]).await;
        let first = body_number(&store, &key("/")).await;
        add_brotli(&store, &key("/"), b"brotli").await;
        assert_eq!(body_number(&store, &key("/")).await, first);
        let old = store.read(&key("/")).await.unwrap().unwrap();
        for forms in [&[Coding::Identity, Coding::Brotli][..], &[Coding::Identity]] {
            refresh_by_copy(&store, &key("/"), head(), &old, forms).await;
            assert_eq!(body_number(&store, &key("/")).await, first);
        }

        let mut old = store.read(&key("/")).await.unwrap().unwrap();
        let writer = store
            .write(&key("/"), head(), Coding::Identity)
            .await
            .unwrap();
        let written = writer.source().reader();
        writer.end(*NOW, QuotaGroup::default).await.unwrap();
        assert_eq!(written.body_number(), None);
        let second = body_number(&store, &key("/")).await;
        assert_ne!(second, first);
        // A reader may say the number of the body before, when that is replaced
        // just as it is read. Its head goes to neither.
        old.source.version = old.source.version.map(|version| Version {
            body: first,
            ..version
        });
        let given = give_head(&store, &key("/"), &refreshed_head(), &old).await;
        assert!(matches!(given, Ok(Refresh::OtherBody)));
        refresh_by_copy(&store, &key("/"), refreshed_head(), &old, &codings(&old)).await;
        assert_eq!(body_number(&store, &key("/")).await, second);
        let object = store.read(&key("/")).await.unwrap().unwrap();
        assert_eq!(*object.head(), head());
    }

    #[tokio::test(start_paused = true)]
    async fn a_form_that_is_given_up_or_misses_a_part_leaves_the_store_as_it_was() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        put(&store, &key("/"), head(), &[b"body"]).await;
        let number = body_number(&store, &key("/")).await;
        let before = tree(dir.path());

        let form = brotli_form(&store, b"brotli").await;
        assert_eq!(files_in(&store.files.tmp).len(), 1);
        drop(form);
        spin_until(|| files_in(&store.files.tmp).is_empty());

        let mut cut = brotli_form(&store, b"brotli").await;
        drop(cut.write("lost".into()));
        assert!(cut.write("more".into()).await.is_err());
        let mut full = brotli_form(&store, b"brotli").await;
        let device = File::options().write(true).open("/dev/full").unwrap();
        full.file = OpenFile::new(device, &store.files, Use::default());
        let error = full.write("more".into()).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::StorageFull);
        for form in [cut, full] {
            let added = store
                .add_form(&key("/"), number, form, *NOW, |_| true)
                .await;
            assert!(added.is_err());
        }
        assert!(tree(dir.path()) == before);
        assert_eq!(body_number(&store, &key("/")).await, number);
    }

    #[test]
    fn a_form_whose_addition_was_not_waited_for_leaves_no_file() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        runtime_with_one_thread().block_on(async {
            put(&store, &key("/"), head(), &[b"body"]).await;
            let number = body_number(&store, &key("/")).await;
            let before = tree(dir.path());
            let form = brotli_form(&store, b"brotli").await;
            cut_short(store.add_form(&key("/"), number, form, *NOW, |_| true)).await;
            for _ in 0..2 {
                spawn_blocking(|| ()).await.unwrap();
            }
            assert!(tree(dir.path()) == before);
        });
    }

    #[tokio::test(start_paused = true)]
    async fn no_form_is_added_in_a_store_that_is_closed() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        put(&store, &key("/"), head(), &[b"body"]).await;
        let number = body_number(&store, &key("/")).await;
        let before = tree(dir.path());
        let form = brotli_form(&store, b"brotli").await;
        store.close().await;
        let added = store
            .add_form(&key("/"), number, form, *NOW, |_| true)
            .await;
        let error = added.unwrap_err();
        assert_eq!(error.to_string(), "the store is closed");
        let written = store.write_form(Coding::Brotli, &key("/"), 0).await;
        assert!(written.is_err());
        assert!(tree(dir.path()) == before);
    }

    #[tokio::test(start_paused = true)]
    async fn a_form_that_passes_the_size_makes_room() {
        let dir = TempDir::new().unwrap();
        let store = open_sized(&dir, 10 * small_size());
        for (i, name) in SMALL[..10].iter().enumerate() {
            put_small(&store, name, head(), after(i)).await;
        }
        add_brotli(&store, &key("/9"), b"b").await;
        store.close().await;
        let is_there = |name: &&str| store.state(&key(name)).is_some();
        let left: Vec<_> = SMALL.into_iter().filter(is_there).collect();
        assert_eq!(left, SMALL[2..10]);
        assert_eq!(store.files.index.size(), 8 * small_size() + 1);
    }

    /// Writes an object again with another head and with these of its forms, where
    /// it still has the body of `object`.
    async fn refresh_by_copy(
        store: &Store,
        key: &ObjectId,
        head: Head,
        object: &Reader,
        codings: &[Coding],
    ) {
        let kept = |_: &[Form]| codings.to_vec();
        let copied = store.refresh_by_copy(key, object, &head, kept, *NOW, QuotaGroup::default);
        copied.await.unwrap();
    }

    /// Refreshes an object, whose file stays.
    async fn refresh(store: &Store, id: &ObjectId) {
        let old = store.read(id).await.unwrap().unwrap();
        let given = give_head(store, id, &refreshed(old.head()), &old).await;
        assert!(matches!(given, Ok(Refresh::Done(_))));
    }

    /// Gives an object another head, with which it may keep every form, where it
    /// still has the body of `object`.
    async fn give_head(
        store: &Store,
        id: &ObjectId,
        head: &Head,
        object: &Reader,
    ) -> io::Result<Refresh> {
        let every = |forms: &[Form]| forms.iter().map(|form| form.coding).collect();
        let given = store.refresh(id, object, head, every, *NOW, QuotaGroup::default);
        given.await
    }

    /// What writes an object with this head and the forms of `object`, and what
    /// reads all of these.
    async fn copying(
        store: &Store,
        key: &ObjectId,
        head: Head,
        object: &Reader,
    ) -> (Writer, Reader) {
        let writer = store
            .create(key, head, object.forms(), None, None)
            .await
            .unwrap();
        (
            writer,
            object.source.reader_of(0..object.source.forms.len()),
        )
    }

    #[tokio::test(start_paused = true)]
    async fn an_object_that_is_written_again_has_every_form() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        // The second part that is copied has the end of one form and the
        // beginning of the other.
        let identity = bytes(MAX_COPY_LENGTH + 5, 0);
        let brotli = bytes(MAX_COPY_LENGTH + 7, 100);
        put(&store, &key("/"), head(), &[&identity]).await;
        add_brotli(&store, &key("/"), &brotli).await;
        let forms = [
            form(Coding::Identity, identity.len() as u64),
            form(Coding::Brotli, brotli.len() as u64),
        ];

        let new_head = Head {
            times: times(*NOW),
            headers: HeaderMap::new(),
            ..head()
        };
        let old = store.read(&key("/")).await.unwrap().unwrap();
        let key = key("/");
        let (mut writer, mut bodies) = copying(&store, &key, new_head.clone(), &old).await;
        let meta_length = encode_meta(&key, &new_head).unwrap().len();
        let header = fs::read(&writer.file.tmp_path).unwrap()[..HEADER_LENGTH].to_vec();
        assert_eq!(header, encode_header(meta_length, &forms));

        let first = writer.source().reader();
        assert_eq!(first.forms(), forms);
        let mut second = first.of_form(Coding::Brotli).unwrap();
        let mut first = first;
        assert_waits(&mut first).await;
        assert_waits(&mut second).await;
        let (mut first_body, mut second_body) = (Vec::new(), Vec::new());

        assert!(writer.copy(&mut bodies).await.unwrap());
        while first_body.len() < MAX_COPY_LENGTH as usize {
            first_body.extend(part(&mut first).await.unwrap());
        }
        assert_waits(&mut first).await;
        assert_waits(&mut second).await;
        assert_eq!((first.written(), second.written()), (MAX_COPY_LENGTH, 0));
        assert_eq!((first.body_length(), second.body_length()), (None, None));

        assert!(writer.copy(&mut bodies).await.unwrap());
        first_body.extend(rest(&mut first).await.0);
        assert!(first_body == identity, "the first form is another body");
        assert_eq!(first.body_length(), Some(identity.len() as u64));
        let beginning = MAX_COPY_LENGTH as usize - 5;
        while second_body.len() < beginning {
            second_body.extend(part(&mut second).await.unwrap());
        }
        assert_eq!(second_body.len(), beginning);
        assert_waits(&mut second).await;
        assert_eq!(second.written(), beginning as u64);
        assert_eq!(second.body_length(), None);

        assert!(writer.copy(&mut bodies).await.unwrap());
        assert!(!writer.copy(&mut bodies).await.unwrap());
        writer.end(*NOW, QuotaGroup::default).await.unwrap();
        let (last, end) = rest(&mut second).await;
        end.unwrap();
        second_body.extend(last);
        assert!(second_body == brotli, "the second form is another body");
        assert_eq!(second.body_length(), Some(brotli.len() as u64));

        let new = store.read(&key).await.unwrap().unwrap();
        assert_eq!(*new.head(), new_head);
        assert_eq!(new.forms(), forms);
        assert!(body(new.of_form(Coding::Brotli).unwrap()).await == brotli);
        assert!(body(new).await == identity);
        let size = file_length(&store, &key);
        assert_eq!(index_entry(&store, &key).size, size);
    }

    #[tokio::test(start_paused = true)]
    async fn an_object_is_written_again_with_its_first_form_alone() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        put(&store, &key("/"), head(), &[b"body"]).await;
        let one = fs::read(path(&store, &key("/"))).unwrap();
        add_brotli(&store, &key("/"), b"brotli").await;
        let old = store.read(&key("/")).await.unwrap().unwrap();
        assert_eq!(old.forms().len(), 2);
        refresh_by_copy(&store, &key("/"), head(), &old, &[Coding::Identity]).await;
        assert!(fs::read(path(&store, &key("/"))).unwrap() == one);
        assert_eq!(index_entry(&store, &key("/")).size, one.len() as u64);
        let object = store.read(&key("/")).await.unwrap().unwrap();
        assert_eq!(object.forms(), [form(Coding::Identity, 4)]);
        assert!(object.of_form(Coding::Brotli).is_none());
        assert_eq!(body(object).await, b"body");
    }

    #[tokio::test(start_paused = true)]
    async fn a_writer_does_not_end_before_every_form_is_copied() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        put(&store, &key("/"), head(), &[b"body"]).await;
        add_brotli(&store, &key("/"), b"brotli").await;
        let before = tree(&store.files.objects);
        let old = store.read(&key("/")).await.unwrap().unwrap();
        for is_stored in [true, false] {
            for more in [None, Some("one byte more than that")] {
                let (mut writer, _) = copying(&store, &key("/"), head(), &old).await;
                let mut first = old.source().reader();
                assert!(writer.copy(&mut first).await.unwrap());
                // The first form is at its end, and nothing of the next is there.
                let copied = body(writer.source().reader()).await;
                assert_eq!(copied, b"body");
                if let Some(more) = more {
                    writer.write(more.into()).await.unwrap();
                }
                let mut brotli = writer.source().reader().of_form(Coding::Brotli).unwrap();
                let ended = if is_stored {
                    writer.end(*NOW, QuotaGroup::default).await
                } else {
                    writer.end_without_storing()
                };
                assert!(ended.is_err(), "stored: {is_stored}, with {more:?}");
                assert!(rest(&mut brotli).await.1.is_err());
            }
        }
        assert!(tree(&store.files.objects) == before);
    }

    #[tokio::test(start_paused = true)]
    async fn a_start_finds_an_object_with_its_forms() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        put(&store, &key("/"), head(), &[b"body"]).await;
        add_brotli(&store, &key("/"), b"brotli").await;
        let size = file_length(&store, &key("/"));
        drop(store);
        let store = open(&dir);
        assert_eq!(index_entry(&store, &key("/")).size, size);
        assert_eq!(store.files.index.size(), size);
        let object = store.read(&key("/")).await.unwrap().unwrap();
        let forms = [form(Coding::Identity, 4), form(Coding::Brotli, 6)];
        assert_eq!(object.forms(), forms);
        let brotli = object.of_form(Coding::Brotli).unwrap();
        assert_eq!(body(brotli).await, b"brotli");
    }

    /// Every sequence of forms that an object may have.
    const SEQUENCES: [&[Coding]; 7] = {
        use Coding::{Brotli, Gzip, Identity};
        [
            &[Identity],
            &[Identity, Brotli],
            &[Gzip],
            &[Gzip, Identity],
            &[Gzip, Identity, Brotli],
            &[Brotli],
            &[Brotli, Identity],
        ]
    };

    const CODINGS: [Coding; 3] = [Coding::Identity, Coding::Gzip, Coding::Brotli];

    /// The head of an object that came with this `Content-Encoding`, if any.
    fn head_with_encoding(name: Option<&'static str>) -> Head {
        let mut head = head();
        if let Some(name) = name {
            let name = HeaderValue::from_static(name);
            head.headers.insert(header::CONTENT_ENCODING, name);
        }
        head
    }

    /// The head of an object whose first form has this coding.
    fn head_in(coding: Coding) -> Head {
        head_with_encoding(coding.name())
    }

    /// The form with this coding in the tests of the sequences. Its length and
    /// its bytes are others than those of the two others.
    fn body_in(coding: Coding) -> Vec<u8> {
        match coding {
            Coding::Identity => bytes(2 * MAX_PART_LENGTH + 3, 0),
            Coding::Gzip => bytes(MAX_PART_LENGTH + 5, 100),
            Coding::Brotli => bytes(7, 200),
        }
    }

    /// Adds the form with this coding to the object with this key.
    async fn add_in(store: &Store, key: &ObjectId, coding: Coding) -> io::Result<Addition> {
        let number = body_number(store, key).await;
        let form = form_in(store, coding, &body_in(coding)).await;
        store.add_form(key, number, form, *NOW, |_| true).await
    }

    /// Stores an object with these forms: the first comes with a response, and
    /// the others are added.
    async fn put_forms(store: &Store, key: &ObjectId, codings: &[Coding]) {
        let first = codings[0];
        let mut writer = store.write(key, head_in(first), first).await.unwrap();
        writer.write(body_in(first).into()).await.unwrap();
        writer.end(*NOW, QuotaGroup::default).await.unwrap();
        for &coding in &codings[1..] {
            let added = add_in(store, key, coding).await;
            assert_eq!(added.unwrap(), Addition::Added, "{coding:?} of {codings:?}");
        }
    }

    /// Checks that the object with this key has these forms and no other, each
    /// with its bytes and its length.
    async fn check_forms(store: &Store, key: &ObjectId, codings: &[Coding]) {
        let object = store.read(key).await.unwrap().unwrap();
        let expected: Vec<_> = codings
            .iter()
            .map(|&coding| form(coding, body_in(coding).len() as u64))
            .collect();
        assert_eq!(object.forms(), expected);
        for coding in CODINGS {
            let reader = object.of_form(coding);
            assert_eq!(reader.is_some(), codings.contains(&coding), "{codings:?}");
            if let Some(reader) = reader {
                let expected = body_in(coding);
                assert_eq!(reader.body_length(), Some(expected.len() as u64));
                let is_whole = body(reader).await == expected;
                assert!(is_whole, "{coding:?} of {codings:?} is another body");
            }
        }
        assert!(body(object).await == body_in(codings[0]), "{codings:?}");
        let size = file_length(store, key);
        assert_eq!(index_entry(store, key).size, size, "{codings:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn every_sequence_of_forms_is_read_as_it_was_written() {
        let dir = TempDir::new().unwrap();
        let mut store = open(&dir);
        let key_of = |codings: &[Coding]| key(&format!("/{codings:?}"));
        for codings in SEQUENCES {
            put_forms(&store, &key_of(codings), codings).await;
        }
        let before = tree(&store.files.objects);
        for _ in 0..2 {
            for codings in SEQUENCES {
                check_forms(&store, &key_of(codings), codings).await;
                let object = store.read(&key_of(codings)).await.unwrap().unwrap();
                assert_eq!(*object.head(), head_in(codings[0]));
            }
            drop(store);
            store = open(&dir);
            assert!(tree(&store.files.objects) == before);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_reader_follows_a_response_with_a_coding() {
        for coding in [Coding::Gzip, Coding::Brotli] {
            let dir = TempDir::new().unwrap();
            let store = open(&dir);
            let head = head_in(coding);
            let mut writer = store.write(&key("/"), head, coding).await.unwrap();
            let mut first = writer.source().reader();
            let unfinished = Form {
                coding,
                length: None,
            };
            assert_eq!(first.forms(), [unfinished]);
            for other in CODINGS.into_iter().filter(|other| *other != coding) {
                assert!(first.of_form(other).is_none(), "{other:?} of {coding:?}");
            }
            assert_waits(&mut first).await;
            writer.write("one".into()).await.unwrap();
            assert_eq!(part(&mut first).await.unwrap(), "one");

            let mut second = first.of_form(coding).unwrap();
            assert_eq!(second.forms(), [unfinished]);
            assert_eq!(part(&mut second).await.unwrap(), "one");
            assert_waits(&mut second).await;
            assert_eq!((second.written(), second.body_length()), (3, None));
            writer.write("two".into()).await.unwrap();
            writer.end(*NOW, QuotaGroup::default).await.unwrap();
            for reader in [first, second] {
                assert_eq!(reader.forms(), [form(coding, 6)]);
                assert_eq!(reader.body_length(), Some(6));
                assert_eq!(body(reader).await, b"two");
            }
            let object = store.read(&key("/")).await.unwrap().unwrap();
            assert_eq!(object.forms(), [form(coding, 6)]);
            assert_eq!(body(object).await, b"onetwo");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_form_is_added_where_a_sequence_goes_on_with_it_and_refused_elsewhere() {
        use Coding::{Brotli, Gzip, Identity};
        let allowed: [(&[Coding], Coding); 4] = [
            (&[Identity], Brotli),
            (&[Gzip], Identity),
            (&[Gzip, Identity], Brotli),
            (&[Brotli], Identity),
        ];
        for codings in SEQUENCES {
            for coding in CODINGS {
                let name = format!("{coding:?} to {codings:?}");
                let dir = TempDir::new().unwrap();
                let store = open(&dir);
                put_forms(&store, &key("/"), codings).await;
                let number = body_number(&store, &key("/")).await;
                let before = tree(dir.path());
                let added = add_in(&store, &key("/"), coding).await;
                if allowed.contains(&(codings, coding)) {
                    assert_eq!(added.unwrap(), Addition::Added, "{name}");
                    let with_it = [codings, &[coding]].concat();
                    check_forms(&store, &key("/"), &with_it).await;
                } else {
                    assert_eq!(added.unwrap(), Addition::CannotHave, "{name}");
                    assert!(tree(dir.path()) == before, "{name}");
                }
                assert_eq!(body_number(&store, &key("/")).await, number, "{name}");
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_gzip_body_gets_two_forms_one_after_the_other_whatever_304_comes() {
        use Event::NotModified;
        for (between, during) in [(0, 0), (1, 0), (0, 1), (1, 2)] {
            let name = format!("{between} between and {during} during the second");
            let dir = TempDir::new().unwrap();
            let store = open(&dir);
            put_forms(&store, &key("/"), &[Coding::Gzip]).await;
            let number = body_number(&store, &key("/")).await;
            let added = add_in(&store, &key("/"), Coding::Identity).await;
            assert_eq!(added.unwrap(), Addition::Added, "{name}");
            let form = form_in(&store, Coding::Brotli, &body_in(Coding::Brotli)).await;
            for _ in 0..between {
                NotModified.happen(&store).await;
            }
            store.mark_used(&key("/"), *NOW + DAY, store.group(Some("a")));
            store.mark_failed(&key("/"), *NOW, None);
            let before = index_entry(&store, &key("/"));
            let left = before_changes(&store, &vec![NotModified; during]);
            let added = store
                .add_form(&key("/"), number, form, *NOW, |_| true)
                .await;
            assert_eq!(added.unwrap(), Addition::Added, "{name}");
            assert!(left.lock().unwrap().is_empty(), "{name}");
            assert_eq!(files_in(&store.files.tmp), BTreeSet::new(), "{name}");
            let all = [Coding::Gzip, Coding::Identity, Coding::Brotli];
            check_forms(&store, &key("/"), &all).await;
            let object = store.read(&key("/")).await.unwrap().unwrap();
            assert_eq!(object.body_number(), Some(number), "{name}");
            let is_refreshed = between + during > 0;
            let head = head_in(Coding::Gzip);
            let expected = if is_refreshed { refreshed(&head) } else { head };
            assert_eq!(*object.head(), expected, "{name}");
            if during == 0 {
                let size = file_length(&store, &key("/"));
                let expected = Object { size, ..before };
                assert_eq!(index_entry(&store, &key("/")), expected, "{name}");
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_brotli_form_is_refused_when_a_304_has_dropped_the_identity_form() {
        use Event::NotModifiedWithoutTheMade;
        for (between, during) in [(1, 0), (0, 1)] {
            let name = format!("{between} between and {during} during the second");
            let dir = TempDir::new().unwrap();
            let store = open(&dir);
            put_forms(&store, &key("/"), &[Coding::Gzip, Coding::Identity]).await;
            let number = body_number(&store, &key("/")).await;
            let form = form_in(&store, Coding::Brotli, &body_in(Coding::Brotli)).await;
            for _ in 0..between {
                NotModifiedWithoutTheMade.happen(&store).await;
            }
            let left = before_changes(&store, &vec![NotModifiedWithoutTheMade; during]);
            let added = store
                .add_form(&key("/"), number, form, *NOW, |_| true)
                .await;
            assert_eq!(added.unwrap(), Addition::CannotHave, "{name}");
            assert!(left.lock().unwrap().is_empty(), "{name}");
            assert_eq!(files_in(&store.files.tmp), BTreeSet::new(), "{name}");
            check_forms(&store, &key("/"), &[Coding::Gzip]).await;
            assert_eq!(body_number(&store, &key("/")).await, number, "{name}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_304_copies_the_forms_that_it_is_told_to() {
        use Coding::{Brotli, Gzip, Identity};
        let allowed: [&[&[Coding]]; 7] = [
            &[&[Identity]],
            &[&[Identity], &[Identity, Brotli]],
            &[&[Gzip]],
            &[&[Gzip], &[Gzip, Identity]],
            &[&[Gzip], &[Gzip, Identity], &[Gzip, Identity, Brotli]],
            &[&[Brotli]],
            &[&[Brotli], &[Brotli, Identity]],
        ];
        for (codings, allowed) in SEQUENCES.into_iter().zip(allowed) {
            for chosen in 0..1 << CODINGS.len() {
                // Not in the order of the file where that begins with a coding.
                let named: Vec<_> = (0..CODINGS.len())
                    .filter(|place| chosen & (1 << place) != 0)
                    .map(|place| CODINGS[place])
                    .collect();
                let name = format!("{named:?} of {codings:?}");
                let dir = TempDir::new().unwrap();
                let store = open(&dir);
                put_forms(&store, &key("/"), codings).await;
                let object = store.read(&key("/")).await.unwrap().unwrap();
                let number = object.body_number();
                // What the reader itself gives does not matter.
                let last = object.of_form(codings[codings.len() - 1]).unwrap();
                let new_head = refreshed(object.head());
                let copied = allowed.iter().find(|allowed| {
                    allowed.len() == named.len() && allowed.iter().all(|it| named.contains(it))
                });
                if let Some(copied) = copied {
                    refresh_by_copy(&store, &key("/"), new_head.clone(), &last, &named).await;
                    check_forms(&store, &key("/"), copied).await;
                    let new = store.read(&key("/")).await.unwrap().unwrap();
                    assert_eq!(*new.head(), new_head, "{name}");
                    assert_eq!(new.body_number(), number, "{name}");
                } else {
                    let before = tree(dir.path());
                    let id = key("/");
                    let kept = |_: &[Form]| named.clone();
                    let given = store
                        .refresh(&id, &last, &new_head, kept, *NOW, QuotaGroup::default)
                        .await;
                    assert!(given.is_err(), "{name} are kept");
                    let copied = store.refresh_by_copy(
                        &id,
                        &last,
                        &new_head,
                        kept,
                        *NOW,
                        QuotaGroup::default,
                    );
                    let error = io::Error::from(copied.await.unwrap_err());
                    assert_eq!(error.kind(), io::ErrorKind::InvalidInput, "{name}");
                    assert!(tree(dir.path()) == before, "{name}");
                }
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn each_of_three_forms_ends_for_its_readers_when_it_is_copied() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        let key = key("/");
        let gzip = bytes(MAX_COPY_LENGTH, 100);
        let identity = bytes(MAX_COPY_LENGTH, 0);
        let head = head_in(Coding::Gzip);
        let mut writer = store.write(&key, head, Coding::Gzip).await.unwrap();
        writer.write(gzip.clone().into()).await.unwrap();
        writer.end(*NOW, QuotaGroup::default).await.unwrap();
        let number = body_number(&store, &key).await;
        for (coding, body) in [
            (Coding::Identity, &identity[..]),
            (Coding::Brotli, b"brotli"),
        ] {
            let form = form_in(&store, coding, body).await;
            let added = store.add_form(&key, number, form, *NOW, |_| true).await;
            assert_eq!(added.unwrap(), Addition::Added);
        }

        let old = store.read(&key).await.unwrap().unwrap();
        let (mut writer, mut bodies) = copying(&store, &key, old.head().clone(), &old).await;
        let object = writer.source().reader();
        assert_eq!(object.forms(), old.forms());
        let readers = [Coding::Gzip, Coding::Identity, Coding::Brotli]
            .map(|coding| object.of_form(coding).unwrap());
        let lengths = || readers.each_ref().map(Reader::body_length);
        let written = || readers.each_ref().map(Reader::written);
        let long = MAX_COPY_LENGTH;
        assert_eq!((lengths(), written()), ([None; 3], [0; 3]));
        assert!(writer.copy(&mut bodies).await.unwrap());
        assert_eq!(
            (lengths(), written()),
            ([Some(long), None, None], [long, 0, 0])
        );
        assert!(writer.copy(&mut bodies).await.unwrap());
        assert_eq!(lengths(), [Some(long), Some(long), None]);
        assert_eq!(written(), [long, long, 0]);
        assert!(writer.copy(&mut bodies).await.unwrap());
        assert_eq!(written(), [long, long, 6]);
        assert!(!writer.copy(&mut bodies).await.unwrap());
        writer.end(*NOW, QuotaGroup::default).await.unwrap();
        assert_eq!(lengths(), [Some(long), Some(long), Some(6)]);
        for (reader, expected) in readers.into_iter().zip([&gzip[..], &identity, b"brotli"]) {
            assert!(body(reader).await == expected);
        }
    }

    /// The file of an object with these forms, each of which is one byte longer
    /// than the one before.
    fn file_with(key: &ObjectId, head: &Head, codings: &[Coding]) -> Vec<u8> {
        let meta = encode_meta(key, head).unwrap();
        let forms: Vec<_> = (1..)
            .zip(codings)
            .map(|(length, &coding)| form(coding, length))
            .collect();
        let bodies = vec![b'x'; known_length(&forms) as usize];
        [encode_header(meta.len(), &forms), meta, bodies].concat()
    }

    #[tokio::test(start_paused = true)]
    async fn a_start_keeps_the_sequences_whose_first_form_is_as_the_head_says() {
        // Each sequence of one to four codings, with each of these lines.
        let mut sequences: Vec<Vec<Coding>> = vec![vec![]];
        let mut files = Vec::new();
        for _ in 0..MAX_FORMS {
            let longer = sequences
                .iter()
                .flat_map(|sequence| CODINGS.map(|coding| [&sequence[..], &[coding]].concat()));
            sequences = longer.collect();
            for sequence in &sequences {
                for encoding in [None, Some("gzip"), Some("br"), Some("zstd")] {
                    let key = key(&format!("/{sequence:?}/{encoding:?}"));
                    let is_kept =
                        SEQUENCES.contains(&&sequence[..]) && encoding == sequence[0].name();
                    let bytes = file_with(&key, &head_with_encoding(encoding), sequence);
                    files.push((key, bytes, is_kept));
                }
            }
        }
        assert_eq!(files.len(), 4 * (3 + 9 + 27 + 81));
        let kept = files.iter().filter(|(_, _, is_kept)| *is_kept).count();
        assert_eq!(kept, SEQUENCES.len());

        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        let put_all = |store: &Store| {
            for (key, bytes, _) in &files {
                let path = path(store, key);
                fs::create_dir_all(path.parent().unwrap()).unwrap();
                fs::write(path, bytes).unwrap();
            }
        };
        put_all(&store);
        drop(store);
        let (store, chosen) = Store::open(
            dir.path(),
            u64::MAX,
            *NOW,
            &[],
            |_| None,
            coding_by_header,
            |_, _| Some(()),
        )
        .unwrap();
        for (key, bytes, is_kept) in &files {
            let file = fs::read(path(&store, key)).ok();
            assert_eq!(file.is_some(), *is_kept, "the file of {key:?}");
            assert!(file.is_none_or(|file| file == *bytes), "{key:?} changed");
            assert_eq!(store.state(key).is_some(), *is_kept, "{key:?}");
            assert_eq!(
                chosen.contains(&(key.clone(), ())),
                *is_kept,
                "{key:?} is chosen"
            );
        }
        put_all(&store);
        let found = store
            .files
            .fill_index(*NOW, |_| None, coding_by_header, |_| ());
        assert_eq!(
            found.unwrap(),
            (7, 473),
            "the objects and the removed files"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_start_reads_what_was_written_without_a_coding_as_it_is() {
        let always_identity = |_: &Head| Some(Coding::Identity);
        for origin_coding in [coding_by_header, always_identity] {
            let dir = TempDir::new().unwrap();
            let store = open(&dir);
            let both = [Coding::Identity, Coding::Brotli];
            let files = [("/one", &both[..1]), ("/two", &both)];
            for (name, codings) in files {
                let path = path(&store, &key(name));
                fs::create_dir_all(path.parent().unwrap()).unwrap();
                fs::write(path, file_with(&key(name), &head(), codings)).unwrap();
            }
            drop(store);
            let before = tree(&dir.path().join("objects"));
            let (store, _) = Store::open(
                dir.path(),
                u64::MAX,
                *NOW,
                &[],
                |_| None,
                origin_coding,
                |_, _| None::<()>,
            )
            .unwrap();
            assert!(tree(&dir.path().join("objects")) == before);
            for (name, codings) in files {
                let object = store.read(&key(name)).await.unwrap().unwrap();
                assert_eq!(*object.head(), head());
                assert_eq!(self::codings(&object), codings);
                for (length, &coding) in (1..).zip(codings) {
                    let form = body(object.of_form(coding).unwrap()).await;
                    assert_eq!(form, vec![b'x'; length], "{coding:?} of {name}");
                }
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_length_of_a_form_is_known_when_its_body_has_ended() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        let mut writer = store
            .write(&key("/"), head(), Coding::Identity)
            .await
            .unwrap();
        let reader = writer.source().reader();
        writer.write("body".into()).await.unwrap();
        let unknown = Form {
            coding: Coding::Identity,
            length: None,
        };
        assert_eq!(reader.forms(), [unknown]);
        writer.end(*NOW, QuotaGroup::default).await.unwrap();
        assert_eq!(reader.forms(), [form(Coding::Identity, 4)]);
    }

    #[test]
    fn a_writer_that_was_not_waited_for_leaves_no_file() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        runtime_with_one_thread().block_on(async {
            cut_short(store.write(&key("/"), head(), Coding::Identity)).await;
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
            let writer = store
                .write(&key("/"), head(), Coding::Identity)
                .await
                .unwrap();
            check(&dir, "a writer", writer).await;
            let writer = store
                .write(&key("/"), head(), Coding::Identity)
                .await
                .unwrap();
            let source = writer.source();
            writer.end(*NOW, QuotaGroup::default).await.unwrap();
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
        let mut writer = store
            .write(&key("/"), head(), Coding::Identity)
            .await
            .unwrap();
        writer.write("new".into()).await.unwrap();
        let source = writer.source();
        assert!(writer.end(*NOW, QuotaGroup::default).await.is_err());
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
    async fn a_directory_in_the_place_of_a_file_cannot_be_read() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        put(&store, &key("/"), head(), &[b"body"]).await;
        let path = path(&store, &key("/"));
        fs::remove_file(&path).unwrap();
        fs::create_dir(&path).unwrap();
        let Err(error) = store.read(&key("/")).await else {
            panic!("a directory is taken for a file");
        };
        assert_eq!(error.kind(), io::ErrorKind::IsADirectory);
    }

    #[tokio::test(start_paused = true)]
    async fn the_file_of_another_key_is_absent() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        put(&store, &key("/a"), head(), &[b"a"]).await;
        put(&store, &key("/b"), head(), &[b"b"]).await;
        fs::copy(path(&store, &key("/a")), path(&store, &key("/b"))).unwrap();
        let read = store.read(&key("/b")).await.unwrap();
        assert!(read.is_none());
        assert_eq!(store.state(&key("/b")), None);
        assert!(!path(&store, &key("/b")).exists());
        assert_eq!(stored(&store, &key("/a")).await.unwrap(), b"a");
        put(&store, &key("/b"), head(), &[b"b"]).await;
        assert_eq!(stored(&store, &key("/b")).await.unwrap(), b"b");
    }

    #[tokio::test(start_paused = true)]
    async fn the_index_describes_the_file_whatever_the_order_of_changes() {
        const CHANGES: usize = 24;
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        let id = id_of(&key("/"));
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
                let mut writer = store
                    .write(&key("/"), head(), Coding::Identity)
                    .await
                    .unwrap();
                writer.write(vec![0; change].into()).await.unwrap();
                changes.spawn(async move {
                    barrier.wait().await;
                    writer.end(*NOW, QuotaGroup::default).await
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
        let most = (1 << 20) - encode_meta(&key("/"), &with_value(0)).unwrap().len();
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        put(&store, &key("/"), with_value(most), &[b"body"]).await;
        let Err(error) = store
            .write(&key("/"), with_value(most + 1), Coding::Identity)
            .await
        else {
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
        drop(
            Store::open(
                &cache,
                u64::MAX,
                *NOW,
                &[],
                |_| None,
                coding_by_header,
                |_, _| None::<()>,
            )
            .unwrap(),
        );
        assert!(cache.join("objects").is_dir() && cache.join("tmp").is_dir());

        fs::remove_dir(cache.join("tmp")).unwrap();
        fs::write(cache.join("tmp"), "").unwrap();
        let Err(error) = Store::open(
            &cache,
            u64::MAX,
            *NOW,
            &[],
            |_| None,
            coding_by_header,
            |_, _| None::<()>,
        ) else {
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
                let (store, _) = Store::open(
                    &cache,
                    u64::MAX,
                    *NOW,
                    &[],
                    |_| None,
                    coding_by_header,
                    |_, _| None::<()>,
                )
                .unwrap();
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
            let Err(error) = Store::open(
                dir.path(),
                u64::MAX,
                *NOW,
                &[],
                |_| None,
                coding_by_header,
                |_, _| None::<()>,
            ) else {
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
        let Err(error) = Store::open(
            dir,
            u64::MAX,
            *NOW,
            &[],
            |_| None,
            coding_by_header,
            |_, _| None::<()>,
        ) else {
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
        let mut writer = store
            .write(&key("/"), head(), Coding::Identity)
            .await
            .unwrap();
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
        assert!(writer.end(*NOW, QuotaGroup::default).await.is_err());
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
            let mut writer = closed.write(&key, head(), Coding::Identity).await.unwrap();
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
        let write = closed.write(&key("/"), head(), Coding::Identity).await;
        let mut errors = vec![
            closed.remove(&key("/")).await.unwrap_err(),
            write.err().expect("a closed store starts no writer"),
            read.err().expect("the file is gone"),
        ];
        for writer in writers {
            errors.push(writer.end(*NOW, QuotaGroup::default).await.unwrap_err());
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
                let mut writer = store
                    .write(&key("/"), head(), Coding::Identity)
                    .await
                    .unwrap();
                writer.write("body".into()).await.unwrap();
                let reader = writer.source().reader();
                // The only thread is busy, so the file does not get its name.
                let (release, released) = mpsc::channel::<()>();
                let busy = spawn_blocking(move || released.recv());
                let mut end = pin!(writer.end(*NOW, QuotaGroup::default));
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
    fn file(key: &ObjectId, head: &Head) -> Vec<u8> {
        let meta = encode_meta(key, head).unwrap();
        let header = encode_header(meta.len(), &[form(Coding::Identity, 4)]);
        [&header, &meta[..], b"body"].concat()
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
        let variant_at = key_at + "www.example.com/00".len();
        let status_at = variant_at + 2 + 5 * 16;
        /// Puts this into the header from the number of forms on, and `more` at
        /// the end.
        fn forms(places: &[(u8, u64)], more: &[u8]) -> impl Fn(&mut Vec<u8>) {
            let mut bytes = vec![places.len() as u8];
            for (coding, length) in places {
                bytes.push(*coding);
                bytes.extend(length.to_le_bytes());
            }
            let more = more.to_vec();
            move |file| {
                file[16..16 + bytes.len()].copy_from_slice(&bytes);
                file.extend(&more);
            }
        }
        // The last does not fit into the header, which has room for four.
        let five = |file: &mut Vec<u8>| {
            forms(&[(0, 4), (2, 0), (2, 0), (2, 0)], b"")(file);
            file[16] = 5;
        };
        let damages: [(&str, Damage); 32] = [
            ("empty", &|file| file.clear()),
            ("cut short in its header", &|file| file.truncate(55)),
            ("cut short after its header", &|file| file.truncate(56)),
            ("cut short in its meta", &|file| file.truncate(92)),
            ("cut short in its body", &|file| {
                file.pop();
            }),
            ("longer than it says", &|file| file.push(0)),
            ("another magic number", &edit(0, *b"F")),
            ("an older version", &edit(8, 1_u32.to_le_bytes())),
            ("a newer version", &edit(8, 3_u32.to_le_bytes())),
            ("a huge meta", &edit(12, u32::MAX.to_le_bytes())),
            ("a body that has not ended", &edit(18, [0xff; 8])),
            (
                "a body that overflows",
                &edit(18, (u64::MAX - 9).to_le_bytes()),
            ),
            ("no form", &edit(16, [0])),
            ("no form, and no place for one", &|file| {
                file[16..53].fill(0);
                file.truncate(file.len() - 4);
            }),
            ("five forms", &five),
            ("255 forms", &edit(16, [255])),
            (
                "a coding that is not known",
                &forms(&[(0, 4), (3, 1)], b"x"),
            ),
            ("a first coding that is not known", &edit(17, [3])),
            ("the identity form twice", &forms(&[(0, 4), (0, 1)], b"x")),
            (
                "the Brotli form twice",
                &forms(&[(0, 4), (2, 1), (2, 1)], b"xx"),
            ),
            ("a coding beyond the forms", &edit(26, [2])),
            ("a length beyond the forms", &edit(45, [1])),
            (
                "a second form that is cut short",
                &forms(&[(0, 4), (2, 2)], b"x"),
            ),
            (
                "forms that overflow together",
                &forms(&[(0, u64::MAX - 60), (2, 66)], b"x"),
            ),
            ("a first byte that is not used", &edit(53, [1])),
            ("a last byte that is not used", &edit(55, [1])),
            ("a variant", &edit(variant_at, [1, 0])),
            ("a key that is too long", &edit(56, u32::MAX.to_le_bytes())),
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
        let put_file = |key: &ObjectId, bytes: Vec<u8>| {
            let path = path(&store, key);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, bytes).unwrap();
        };

        put_file(&key("/whole"), file(&key("/whole"), &head()));
        let soon = *NOW + Duration::from_nanos(1);
        put_file(&key("/kept"), file(&key("/kept"), &keep(soon)));
        let mut two = file(&key("/two"), &head());
        forms(&[(0, 4), (2, 1)], b"x")(&mut two);
        put_file(&key("/two"), two.clone());
        let elsewhere = dir.path().join("elsewhere");
        fs::write(&elsewhere, file(&key("/link"), &head())).unwrap();
        let whole = files_in(dir.path());
        assert_eq!(whole.len(), 4);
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
        // Its header is as version 1 had it, and its meta too.
        let mut meta = encode_meta(&key("/version/1"), &head()).unwrap();
        let variant_at = 4 + "www.example.com/version/1".len();
        meta.drain(variant_at..variant_at + 2);
        let version_1 = [
            b"forebay\0\x01\0\0\0",
            &(meta.len() as u32).to_le_bytes()[..],
            &4_u64.to_le_bytes(),
            &meta,
            b"body",
        ];
        put_file(&key("/version/1"), version_1.concat());
        damaged.push(("a file of version 1", key("/version/1")));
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
            (object.len() + file(&key("/kept"), &keep(soon)).len() + two.len()) as u64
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
        let mut writer = store
            .write(&key(name), head, Coding::Identity)
            .await
            .unwrap();
        writer.write("body".into()).await.unwrap();
        writer.end(now, QuotaGroup::default).await.unwrap();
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
            let store = open_sized(&dir, size);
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
                let store = open_sized(&dir, 10 * small_size());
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
        let store = open_sized(&dir, 10 * small_size());
        for (i, name) in SMALL[..10].iter().enumerate() {
            put_small(&store, name, head(), after(i)).await;
        }
        for (name, now) in [("/1", 20), ("/0", 21)] {
            store.mark_used(&key(name), after(now), QuotaGroup::default());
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
            let (store, _) = Store::open(
                dir.path(),
                size * small_size(),
                after(20),
                &[],
                |_| None,
                coding_by_header,
                |_, _| None::<()>,
            )
            .unwrap();
            assert_eq!(left(&store), SMALL[..expected], "with room for {size}");
        }
    }

    /// A quota with room for so many of `SMALL`.
    fn quota(name: &str, room: u64) -> Quota {
        Quota {
            name: name.to_owned(),
            size: room * small_size(),
            max_object: u64::MAX,
        }
    }

    /// The quota of each of `SMALL` in a test, if its route names one, or `None`
    /// where it has no route.
    fn quota_of(name: &str) -> Option<Option<&'static str>> {
        match name {
            "/2" | "/5" => Some(None),
            "/4" => None,
            "/7" => Some(Some("b")),
            _ => Some(Some("a")),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_quota_that_is_not_passed_keeps_what_was_used_longer_ago() {
        let dir = TempDir::new().unwrap();
        let store = open_sized(&dir, 10 * small_size());
        store.set_quotas(&[quota("a", 8), quota("b", 1)]);
        for (i, name) in SMALL.iter().enumerate() {
            if *name == "/a" {
                // The last use of one without a quota does not keep it.
                store.mark_used(&key("/2"), after(20), QuotaGroup::default());
            }
            let group = store.group(quota_of(name).unwrap_or(Some("a")));
            let mut writer = store
                .write(&key(name), head(), Coding::Identity)
                .await
                .unwrap();
            writer.write("body".into()).await.unwrap();
            writer.end(after(i), move || group).await.unwrap();
        }
        store.close().await;
        let expected = ["/0", "/1", "/3", "/4", "/6", "/7", "/8", "/9", "/a"];
        assert_eq!(left(&store), expected);
        let sizes = [("a", 8, 8), ("b", 1, 1)].map(|(name, count, size)| {
            (name.to_owned(), count * small_size(), size * small_size())
        });
        assert_eq!(store.quota_sizes(), sizes);
    }

    #[tokio::test(start_paused = true)]
    async fn a_start_makes_room_by_the_quotas_that_it_is_given() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        for (i, name) in SMALL.iter().enumerate() {
            let times = times(*NOW - Duration::from_secs(i as u64));
            put_small(&store, name, Head { times, ..head() }, after(i)).await;
        }
        drop(store);
        // Three of the first quota make it small enough. In the end both are full.
        let gone = [
            "/4", "/a", "/9", "/8", "/5", "/2", "/7", "/6", "/3", "/1", "/0",
        ];
        for (size, count) in [(10, 2), (9, 2), (8, 4), (6, 6), (1, 11)] {
            let store = Store::open(
                dir.path(),
                size * small_size(),
                after(20),
                &[quota("a", 4), quota("b", 1)],
                |key| quota_of(key.strip_prefix("www.example.com").unwrap()),
                coding_by_header,
                |_, _| None::<()>,
            );
            let mut expected = SMALL.to_vec();
            expected.retain(|name| !gone[..count].contains(name));
            assert_eq!(left(&store.unwrap().0), expected, "with room for {size}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_object_leaves_its_quota_when_a_form_makes_it_too_large() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        let group = store.group(Some("a"));
        for path in ["/", "/other"] {
            put(&store, &key(path), head(), &[b"body"]).await;
            store.mark_used(&key(path), *NOW, group);
        }
        let (size, other) = (
            file_length(&store, &key("/")),
            file_length(&store, &key("/other")),
        );
        let of_largest = |max_object| {
            store.set_quotas(&[Quota {
                max_object,
                ..quota("a", 9)
            }]);
            store.quota_sizes()[0].1
        };
        assert_eq!(of_largest(size + 6), size + other);
        add_brotli(&store, &key("/"), b"brotli").await;
        assert_eq!(file_length(&store, &key("/")), size + 6);
        assert_eq!(store.quota_sizes()[0].1, size + 6 + other, "it is as large");
        store.remove(&key("/")).await.unwrap();
        assert_eq!(store.quota_sizes()[0].1, other);

        put(&store, &key("/"), head(), &[b"body"]).await;
        store.mark_used(&key("/"), *NOW, group);
        add_brotli(&store, &key("/other"), b"brotli").await;
        assert_eq!(of_largest(size + 5), size);
        add_brotli(&store, &key("/"), b"brotli").await;
        assert_eq!(store.quota_sizes()[0].1, 0, "it is larger");
    }

    #[tokio::test(start_paused = true)]
    async fn an_object_above_nine_tenths_of_the_size_goes_after_everything_else() {
        let size = 10 * small_size();
        for length in [size * 9 / 10, size, 100_000] {
            let dir = TempDir::new().unwrap();
            let store = open_sized(&dir, size);
            for name in &SMALL[..3] {
                put_small(&store, name, head(), *NOW).await;
            }
            let large = vec![7; length as usize];
            let mut writer = store
                .write(&key("/large"), head(), Coding::Identity)
                .await
                .unwrap();
            let reader = writer.source().reader();
            writer.write(large.clone().into()).await.unwrap();
            let source = writer.source();
            writer.end(after(1), QuotaGroup::default).await.unwrap();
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
        let store = open_sized(&dir, 200_000);
        let old = vec![1; 150_000];
        put(&store, &key("/old"), head(), &[&old]).await;
        let mut reader = store.read(&key("/old")).await.unwrap().unwrap();
        let begin = part(&mut reader).await.unwrap();
        let mut writer = store
            .write(&key("/new"), head(), Coding::Identity)
            .await
            .unwrap();
        writer.write(vec![2; 100_000].into()).await.unwrap();
        writer.end(after(1), QuotaGroup::default).await.unwrap();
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

    #[test]
    fn the_removal_of_all_waits_for_a_change_of_names_and_takes_what_that_adds() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        let files = &store.files;
        let ids = ["a", "b"].map(|value| by_cookie("/", value));
        let add = |id: &ObjectId| {
            put_file(&store, id, file(id, &head()));
            let object = Object {
                size: file_length(&store, id),
                state: state(head().times),
                last_used: *NOW,
                group: None,
            };
            let place = place(id.key.as_str().as_bytes(), &id.variant);
            files.index.insert_with(&place, &Use::default(), || object);
        };
        add(&ids[0]);
        let removal = Waiter::default();
        thread::scope(|scope| {
            let names = files.lock_names();
            scope.spawn(|| removal.run(|| files.remove_all(id_of(&key("/"))).unwrap()));
            removal.sleeps();
            add(&ids[1]);
            check_objects(&store, &ids);
            drop(names);
        });
        check_objects(&store, &[]);
    }

    #[tokio::test(start_paused = true)]
    async fn an_object_that_displaces_others_removes_no_file_that_gets_its_name_later() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        let ids: Vec<_> = (0..MAX_VARIANTS)
            .map(|value| by_cookie("/", &value.to_string()))
            .collect();
        for id in &ids {
            put(&store, id, head(), &[b"old"]).await;
        }
        let without_names = key("/");
        let write = |id| store.write(id, head(), Coding::Identity);
        let displacing = write(&without_names).await.unwrap().file;
        // The file of this one is removed after those of all the others.
        let last = ids.last().unwrap();
        let again = write(last).await.unwrap().file;
        let writer = Waiter::default();
        thread::scope(|scope| {
            let write_again = || {
                scope.spawn(|| writer.run(|| again.finish(*NOW, QuotaGroup::default).unwrap()));
                writer.sleeps();
                QuotaGroup::default()
            };
            displacing.finish(*NOW, write_again).unwrap();
        });
        check_objects(&store, slice::from_ref(last));
    }

    /// Opens a store with room for so many of `SMALL`, and puts all of them
    /// into it without making room.
    fn open_with_all(dir: &TempDir, room: u64) -> Store {
        let store = open_sized(dir, room * small_size());
        for (i, name) in SMALL.iter().enumerate() {
            add(&store, name, after(i), QuotaGroup::default());
        }
        store
    }

    /// Puts one like those of `SMALL` into the store without making room.
    fn add(store: &Store, name: &str, last_used: SystemTime, group: QuotaGroup) {
        let path = path(store, &key(name));
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, file(&key(name), &head())).unwrap();
        let object = Object {
            size: small_size(),
            state: state(head().times),
            last_used,
            group: Some(group),
        };
        let id = id_of(&key(name));
        store.files.index.insert(id, object);
    }

    /// Removes one of `SMALL` for a test that holds the lock on the names.
    fn take(files: &Files, name: &str) {
        files.take_name(id_of(&key(name))).unwrap();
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
    fn an_object_that_is_stored_while_room_is_made_goes_before_those_of_a_quota() {
        let dir = TempDir::new().unwrap();
        let store = open_with_all(&dir, 10);
        store.set_quotas(&[quota("a", 11)]);
        for (i, name) in SMALL.iter().enumerate() {
            store.mark_used(&key(name), after(i), store.group(Some("a")));
        }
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
            for name in ["/other/0", "/other/1", "/other/2"] {
                add(&store, name, after(12), QuotaGroup::default());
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
            let store = open_sized(&dir, 10 * small_size());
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
                    group: Some(QuotaGroup::default()),
                };
                store.files.index.insert(id_of(&key(name)), object);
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
        let store = open_sized(&dir, 10 * small_size());
        let files = store.files.clone();
        runtime_with_one_thread().block_on(async {
            for (i, name) in SMALL[..10].iter().enumerate() {
                put_small(&store, name, head(), after(i)).await;
            }
            let late = store
                .write(&key("/late"), head(), Coding::Identity)
                .await
                .unwrap();
            let eviction = files.lock_eviction();
            let ending = store.clone();
            let ending = thread::spawn(move || {
                runtime_with_one_thread().block_on(put_small(&ending, "/a", head(), after(10)));
            });
            spin_until(|| files.index.size() > files.room.size());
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
            assert!(late.end(after(11), QuotaGroup::default).await.is_err());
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
        let store = open_sized(&dir, 10 * small_size());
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
            let store = open_sized(&dir, 10 * small_size());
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
            let store = open_sized(&dir, 10 * small_size());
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
            let store = open_sized(&dir, size);
            let mut writers = Vec::new();
            for i in 0..WRITERS {
                let writer = store
                    .write(&key(&format!("/{i}")), head(), Coding::Identity)
                    .await;
                let Ok(mut writer) = writer else {
                    // Those before it and what is there have taken the room.
                    break;
                };
                writer.write("body".into()).await.unwrap();
                writers.push(writer);
            }
            let barrier = Arc::new(Barrier::new(writers.len()));
            let mut ends = JoinSet::new();
            for writer in writers {
                let barrier = barrier.clone();
                ends.spawn(async move {
                    barrier.wait().await;
                    writer.end(after(round), QuotaGroup::default).await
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

    /// The variant of the key with this path by these names, which are a sorted
    /// list, each with its value.
    fn variant(path: &str, values: &[(&str, Option<&str>)]) -> ObjectId {
        let parts = values.iter().map(|(name, value)| {
            let value = value.map(str::as_bytes);
            (name.as_bytes(), value)
        });
        let variant = Variant::of_parts(&parts.collect::<Vec<_>>());
        ObjectId {
            variant: variant.unwrap(),
            ..key(path)
        }
    }

    /// The variant of the key with this path by `Cookie` alone.
    fn by_cookie(path: &str, value: &str) -> ObjectId {
        variant(path, &[("cookie", Some(value))])
    }

    /// The variant of the key with this path by `Origin` alone.
    fn by_origin(path: &str, value: &str) -> ObjectId {
        variant(path, &[("origin", Some(value))])
    }

    /// Checks that the store has these objects and no other, that its files are
    /// those of its index, and that each key has the names of its objects.
    #[track_caller]
    fn check_objects(store: &Store, expected: &[ObjectId]) {
        let of = |id| {
            let path = path(store, id);
            let path = path.strip_prefix(&store.files.objects).unwrap();
            path.to_str().unwrap().to_owned()
        };
        let paths: BTreeSet<_> = expected.iter().map(of).collect();
        assert_eq!(paths.len(), expected.len());
        assert_eq!(files_in(&store.files.objects), paths);
        assert_eq!(files_in(&store.files.tmp), BTreeSet::new());
        let size: u64 = expected.iter().map(|id| file_length(store, id)).sum();
        assert_eq!(store.files.index.size(), size);
        for id in expected {
            assert!(store.state(id).is_some(), "{id:?}");
            assert_eq!(store.names(&id.key), *id.variant.names(), "{id:?}");
        }
    }

    /// The names of the variants of the key with this path.
    fn names(store: &Store, path: &str) -> Names {
        store.names(&key(path).key)
    }

    /// The head of an object that was born so many seconds before `NOW`.
    fn born(seconds: u64) -> Head {
        let times = times(*NOW - Duration::from_secs(seconds));
        Head { times, ..head() }
    }

    /// Puts bytes in the place of the file of an object.
    fn put_file(store: &Store, id: &ObjectId, bytes: Vec<u8>) {
        let path = path(store, id);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, bytes).unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_file_of_a_variant_has_its_names_and_its_values() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        let id = variant(
            "/a",
            &[("cookie", Some("b=c")), ("origin", None), ("x", Some(""))],
        );
        put(&store, &id, head(), &[b"body"]).await;
        // The first half of the SHA-256 of the bytes that `policy` names it by.
        let name = "objects/33/338a1a9ba25c13aa9f426142b3a01222";
        assert_eq!(path(&store, &id), dir.path().join(name));
        let without_names = file(&key("/a"), &head());
        let variant_at = HEADER_LENGTH + 4 + "www.example.com/a".len();
        let place = [
            &b"\x03\0"[..],
            b"\x06\0\0\0cookie\x01\x03\0\0\0b=c",
            b"\x06\0\0\0origin\0\0\0\0\0",
            b"\x01\0\0\0x\x01\0\0\0\0",
        ]
        .concat();
        let mut expected = without_names.clone();
        expected.splice(variant_at..variant_at + 2, place.iter().copied());
        let meta_length = without_names.len() - HEADER_LENGTH - 4 + place.len() - 2;
        expected[12..16].copy_from_slice(&(meta_length as u32).to_le_bytes());
        assert_eq!(fs::read(path(&store, &id)).unwrap(), expected);
    }

    #[tokio::test(start_paused = true)]
    async fn a_variant_is_found_by_its_names_and_values_at_once_and_after_a_start() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        let both = |cookie, origin| variant("/", &[("cookie", cookie), ("origin", origin)]);
        let stored: [(ObjectId, &[u8]); 6] = [
            (both(None, None), b"1"),
            (both(Some(""), None), b"2"),
            (both(None, Some("")), b"3"),
            (both(Some("a"), None), b"4"),
            (both(Some("A"), None), b"5"),
            (both(Some("a"), Some("b")), b"6"),
        ];
        for (id, body) in &stored {
            put(&store, id, head(), &[body]).await;
        }
        put(&store, &key("/other"), head(), &[b"other"]).await;
        let mut all: Vec<_> = stored.iter().map(|(id, _)| id.clone()).collect();
        all.push(key("/other"));
        for (when, store) in [("at once", Some(store)), ("after a start", None)] {
            let store = store.unwrap_or_else(|| open(&dir));
            check_objects(&store, &all);
            for (id, expected) in &stored {
                let found = self::stored(&store, id).await;
                assert_eq!(found.as_deref(), Some(*expected), "{id:?} {when}");
                assert_eq!(store.state(id), Some(state(head().times)));
            }
            for absent in [
                key("/"),
                by_cookie("/", "a"),
                by_origin("/", "b"),
                both(Some("b"), None),
                both(None, Some("a")),
                variant("/other", &[("cookie", None), ("origin", None)]),
            ] {
                assert_eq!(store.state(&absent), None, "{absent:?} {when}");
                assert!(store.read(&absent).await.unwrap().is_none());
            }
            assert!(names(&store, "/other").is_empty());
            assert!(names(&store, "/absent").is_empty());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn what_was_stored_last_decides_by_which_names_a_key_has_its_objects() {
        let both = variant("/", &[("cookie", Some("a")), ("origin", None)]);
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        let others = [
            key("/other"),
            by_cookie("/others", "a"),
            by_cookie("/others", "b"),
        ];
        for other in &others {
            put(&store, other, head(), &[b"other"]).await;
        }
        let (a, b) = (by_cookie("/", "a"), by_cookie("/", "b"));
        let origin = by_origin("/", "a");
        for (stored, left) in [
            (key("/"), vec![key("/")]),
            (a.clone(), vec![a.clone()]),
            (b.clone(), vec![a.clone(), b.clone()]),
            (a.clone(), vec![a.clone(), b.clone()]),
            (origin.clone(), vec![origin.clone()]),
            (both.clone(), vec![both]),
            (a.clone(), vec![a.clone()]),
            (b.clone(), vec![a, b]),
            (key("/"), vec![key("/")]),
            (key("/"), vec![key("/")]),
            (origin.clone(), vec![origin]),
        ] {
            put(&store, &stored, head(), &[b"body"]).await;
            check_objects(&store, &[&left[..], &others].concat());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_304_that_comes_after_a_response_by_another_list_changes_nothing() {
        let (a, b) = (by_cookie("/", "a"), by_cookie("/", "b"));
        for (refreshed, stored) in [
            (a.clone(), vec![key("/")]),
            (key("/"), vec![a.clone(), b.clone()]),
            (by_origin("/", "a"), vec![a, b]),
        ] {
            let dir = TempDir::new().unwrap();
            let store = open(&dir);
            put(&store, &refreshed, head(), &[b"old"]).await;
            let old = store.read(&refreshed).await.unwrap().unwrap();
            for id in &stored {
                put(&store, id, head(), &[b"new"]).await;
            }
            check_objects(&store, &stored);
            let before = tree(dir.path());
            let given = give_head(&store, &refreshed, &refreshed_head(), &old).await;
            assert!(matches!(given, Ok(Refresh::OtherBody)));
            refresh_by_copy(&store, &refreshed, refreshed_head(), &old, &codings(&old)).await;
            check_objects(&store, &stored);
            assert!(tree(dir.path()) == before);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_304_refreshes_one_variant_and_leaves_the_others() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        let ids = ["a", "b", "c"].map(|value| by_cookie("/", value));
        for id in &ids {
            put(&store, id, head(), &[b"body"]).await;
            add_brotli(&store, id, b"brotli").await;
        }
        let others = || [&ids[0], &ids[2]].map(|id| fs::read(path(&store, id)).unwrap());
        let (before, number) = (others(), body_number(&store, &ids[1]).await);
        refresh(&store, &ids[1]).await;
        check_objects(&store, &ids);
        assert!(others() == before);
        let object = store.read(&ids[1]).await.unwrap().unwrap();
        assert_eq!(*object.head(), refreshed_head());
        assert_eq!(object.body_number(), Some(number));
        assert_eq!(codings(&object), [Coding::Identity, Coding::Brotli]);
        assert_eq!(store.state(&ids[1]), Some(state(refreshed_head().times)));
        assert_eq!(store.state(&ids[0]), Some(state(head().times)));
    }

    #[tokio::test(start_paused = true)]
    async fn one_variant_more_than_32_takes_the_place_of_the_one_used_longest_ago() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        let id = |i: usize| by_cookie("/", &i.to_string());
        let end = async |id: &ObjectId, now, group| {
            let writer = store.write(id, head(), Coding::Identity).await.unwrap();
            writer.end(now, move || group).await.unwrap();
        };
        store.set_quotas(&[quota("a", 100)]);
        let (none, a) = (QuotaGroup::default(), store.group(Some("a")));
        let other = by_cookie("/other", "a");
        end(&other, *NOW - DAY, none).await;
        let mut expected: Vec<_> = (0..32).map(id).collect();
        for (i, id) in expected.iter().enumerate() {
            // What is evicted first does not count, and neither does the time when they
            // were born.
            end(id, after(i), if i % 2 == 0 { none } else { a }).await;
        }
        store.mark_used(&id(0), after(100), none);
        store.mark_used(&id(2), after(99), none);
        // None goes when one of the 32 is stored or refreshed.
        refresh(&store, &id(5)).await;
        end(&id(5), after(101), none).await;
        add_brotli(&store, &id(6), b"brotli").await;
        expected.push(other.clone());
        check_objects(&store, &expected);
        // The one that is stored does not go, whatever its time.
        for (new, now, gone) in [
            (32, *NOW - DAY, 1),
            (33, after(200), 32),
            (34, after(200), 3),
        ] {
            end(&id(new), now, none).await;
            expected.retain(|other| *other != id(gone));
            expected.push(id(new));
            assert_eq!(expected.len(), 33);
            check_objects(&store, &expected);
        }
        // Those by another list all go for one.
        end(&by_origin("/", "a"), *NOW, none).await;
        check_objects(&store, &[other, by_origin("/", "a")]);
    }

    #[tokio::test(start_paused = true)]
    async fn the_removal_of_a_variant_leaves_the_others() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        let (a, b) = (by_cookie("/", "a"), by_cookie("/", "b"));
        put(&store, &a, head(), &[b"a"]).await;
        put(&store, &b, head(), &[b"b"]).await;
        store.remove(&key("/")).await.unwrap();
        store.remove(&by_cookie("/", "c")).await.unwrap();
        store.remove(&by_origin("/", "a")).await.unwrap();
        check_objects(&store, &[a.clone(), b.clone()]);
        store.remove(&a).await.unwrap();
        check_objects(&store, slice::from_ref(&b));
        store.remove(&b).await.unwrap();
        check_objects(&store, &[]);
        assert!(names(&store, "/").is_empty(), "the last one is gone");
    }

    #[tokio::test(start_paused = true)]
    async fn all_that_a_key_has_is_removed_while_one_of_it_is_written() {
        let others = [key("/other"), by_cookie("/others", "a")];
        let variants = ["a", "b", "c"].map(|value| by_cookie("/", value));
        for (stored, written) in [
            (&variants[..], by_cookie("/", "b")),
            (&variants, by_cookie("/", "d")),
            (&variants, key("/")),
            (&[key("/")], key("/")),
            (&[], by_cookie("/", "a")),
        ] {
            let dir = TempDir::new().unwrap();
            let store = open(&dir);
            for id in stored.iter().chain(&others) {
                put(&store, id, head(), &[b"old"]).await;
            }
            let mut writer = store
                .write(&written, head(), Coding::Identity)
                .await
                .unwrap();
            writer.write("ne".into()).await.unwrap();
            store.remove_all(&key("/").key).await.unwrap();
            assert_eq!(store.files.index.of_key(id_of(&key("/"))), []);
            assert!(names(&store, "/").is_empty());
            for id in stored {
                assert_eq!(store.state(id), None);
                assert!(!path(&store, id).exists());
            }
            writer.write("w".into()).await.unwrap();
            writer.end(*NOW, QuotaGroup::default).await.unwrap();
            check_objects(&store, &[slice::from_ref(&written), &others[..]].concat());
            assert_eq!(self::stored(&store, &written).await.unwrap(), b"new");
            store.remove_all(&key("/").key).await.unwrap();
            store.remove_all(&key("/").key).await.unwrap();
            check_objects(&store, &others);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_object_of_a_key_that_cannot_be_removed_does_not_keep_the_others() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        let ids = ["a", "b", "c"].map(|value| by_cookie("/", value));
        for stuck in &ids {
            for id in &ids {
                put(&store, id, head(), &[b"body"]).await;
            }
            fs::remove_file(path(&store, stuck)).unwrap();
            fs::create_dir(path(&store, stuck)).unwrap();
            assert!(store.remove_all(&key("/").key).await.is_err());
            assert_eq!(files_in(&store.files.objects), BTreeSet::new());
            for id in &ids {
                assert_eq!(store.state(id).is_some(), id == stuck, "{id:?}");
            }
            assert_eq!(names(&store, "/"), *stuck.variant.names());
            fs::remove_dir(path(&store, stuck)).unwrap();
            store.remove_all(&key("/").key).await.unwrap();
            check_objects(&store, &[]);
        }
        // One that the index does not have.
        put_file(&store, &key("/"), file(&key("/"), &head()));
        store.remove_all(&key("/").key).await.unwrap();
        check_objects(&store, &[]);
    }

    #[tokio::test(start_paused = true)]
    async fn an_object_by_another_list_that_cannot_be_removed_is_not_in_the_store() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        let stuck = by_cookie("/", "a");
        put(&store, &stuck, head(), &[b"old"]).await;
        fs::remove_file(path(&store, &stuck)).unwrap();
        fs::create_dir(path(&store, &stuck)).unwrap();
        put(&store, &key("/"), head(), &[b"new"]).await;
        assert!(path(&store, &stuck).exists());
        check_objects(&store, &[key("/")]);
        assert_eq!(store.state(&stuck), None);
    }

    #[tokio::test(start_paused = true)]
    async fn the_file_of_another_object_of_the_key_is_absent() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        let wanted = by_cookie("/", "a");
        for other in [
            by_cookie("/", "b"),
            by_origin("/", "a"),
            variant("/", &[("cookie", None)]),
            variant("/", &[("cookie", Some("a")), ("origin", None)]),
            by_cookie("/b", "a"),
            key("/"),
        ] {
            put(&store, &wanted, head(), &[b"body"]).await;
            assert!(store.read(&wanted).await.unwrap().is_some());
            put_file(&store, &wanted, file(&other, &head()));
            let read = store.read(&wanted).await.unwrap();
            assert!(read.is_none(), "{other:?} is taken for it");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_index_describes_the_files_of_a_key_whatever_the_order_of_changes() {
        const CHANGES: usize = 24;
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        let ids = [
            key("/"),
            by_cookie("/", "a"),
            by_cookie("/", "b"),
            by_origin("/", "a"),
        ];
        for round in 0..200 {
            let mut changes = JoinSet::new();
            let barrier = Arc::new(Barrier::new(CHANGES));
            for change in 0..CHANGES {
                let (store, barrier) = (store.clone(), barrier.clone());
                let id = ids[change / 4 % ids.len()].clone();
                match change % 4 {
                    1 | 2 => changes.spawn(async move {
                        barrier.wait().await;
                        store.remove_all(&id.key).await
                    }),
                    3 => changes.spawn(async move {
                        barrier.wait().await;
                        store.remove(&id).await
                    }),
                    _ => {
                        let writer = store.write(&id, head(), Coding::Identity).await;
                        let mut writer = writer.unwrap();
                        writer.write(vec![0; change].into()).await.unwrap();
                        changes.spawn(async move {
                            barrier.wait().await;
                            writer.end(*NOW, QuotaGroup::default).await
                        })
                    }
                };
            }
            for changed in changes.join_all().await {
                changed.unwrap();
            }
            let mut left = ids.to_vec();
            left.retain(|id| store.state(id).is_some());
            assert!(
                left.iter()
                    .all(|id| id.variant.names() == left[0].variant.names()),
                "{left:?} in round {round}"
            );
            check_objects(&store, &left);
            if left.is_empty() {
                assert!(names(&store, "/").is_empty());
            }
        }
    }

    /// Opens a store on the files in `dir`, and gives with it which objects it
    /// has chosen of all.
    fn open_choosing_all(dir: &TempDir) -> (Store, Vec<ObjectId>) {
        let opened = Store::open(
            dir.path(),
            u64::MAX,
            *NOW,
            &[],
            |_| None,
            coding_by_header,
            |_, _| Some(()),
        );
        let (store, chosen) = opened.unwrap();
        (store, chosen.into_iter().map(|(id, ())| id).collect())
    }

    /// Checks that a start gave these objects as those that it has chosen.
    #[track_caller]
    fn check_chosen(chosen: Vec<ObjectId>, expected: &[ObjectId]) {
        assert_eq!(chosen.len(), expected.len(), "{chosen:?}");
        for id in expected {
            assert!(chosen.contains(id), "{id:?} is not in {chosen:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_start_keeps_the_list_of_the_object_of_a_key_that_was_born_last() {
        let (a, b) = (by_cookie("/", "a"), by_cookie("/", "b"));
        let (origin, other) = (by_origin("/", "a"), by_origin("/other", "a"));
        for (files, kept) in [
            // Each with how long ago it was born.
            (vec![(&a, 1), (&b, 9), (&origin, 5)], vec![&a, &b]),
            (vec![(&a, 9), (&b, 1), (&origin, 5)], vec![&a, &b]),
            (vec![(&a, 9), (&b, 5), (&origin, 1)], vec![&origin]),
            (vec![(&key("/"), 1), (&a, 2), (&b, 3)], vec![&key("/")]),
            (vec![(&key("/"), 2), (&a, 1), (&b, 3)], vec![&a, &b]),
            (vec![(&key("/"), 2), (&a, 1), (&origin, 3)], vec![&a]),
            (vec![(&key("/"), 1), (&a, 3), (&origin, 2)], vec![&key("/")]),
            (vec![(&a, 3), (&b, 2)], vec![&a, &b]),
        ] {
            let dir = TempDir::new().unwrap();
            let store = open(&dir);
            put_file(&store, &other, file(&other, &born(10)));
            for (id, seconds) in &files {
                put_file(&store, id, file(id, &born(*seconds)));
            }
            drop(store);
            let (store, chosen) = open_choosing_all(&dir);
            let mut kept: Vec<_> = kept.into_iter().cloned().collect();
            kept.push(other.clone());
            check_objects(&store, &kept);
            check_chosen(chosen, &kept);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_file_that_is_no_object_does_not_decide_which_list_a_start_keeps() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        let (kept, over) = (by_cookie("/", "a"), by_origin("/", "a"));
        put_file(&store, &kept, file(&kept, &born(9)));
        let times = Times {
            keep: *NOW,
            ..born(1).times
        };
        put_file(&store, &over, file(&over, &Head { times, ..head() }));
        let mut cut = file(&key("/"), &born(1));
        cut.pop();
        put_file(&store, &key("/"), cut);
        drop(store);
        check_objects(&open(&dir), &[kept]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_start_keeps_one_list_whole_when_objects_were_born_at_the_same_time() {
        for by_none in [false, true] {
            let cookies = ["a", "b"].map(|value| by_cookie("/", value)).to_vec();
            let others = if by_none {
                vec![key("/")]
            } else {
                ["a", "b", "c"].map(|value| by_origin("/", value)).to_vec()
            };
            let dir = TempDir::new().unwrap();
            let store = open(&dir);
            for id in cookies.iter().chain(&others) {
                put_file(&store, id, file(id, &born(1)));
            }
            drop(store);
            let store = open(&dir);
            if store.state(&cookies[0]).is_some() {
                check_objects(&store, &cookies);
            } else {
                check_objects(&store, &others);
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_start_keeps_the_32_variants_of_a_key_that_were_born_last() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        let id = |i: u64| by_cookie("/", &i.to_string());
        for i in 0..40 {
            // In another order than that of their values.
            put_file(&store, &id(i), file(&id(i), &born(i * 7 % 40)));
        }
        let other = by_cookie("/other", "a");
        put_file(&store, &other, file(&other, &born(99)));
        drop(store);
        for _ in 0..2 {
            let (store, chosen) = open_choosing_all(&dir);
            let mut kept: Vec<_> = (0..40).filter(|i| i * 7 % 40 < 32).map(id).collect();
            assert_eq!(kept.len(), 32);
            kept.push(other.clone());
            check_objects(&store, &kept);
            check_chosen(chosen, &kept);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_start_tells_how_many_objects_and_removed_files_it_has_found() {
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        for i in 0..35 {
            let id = by_cookie("/", &i.to_string());
            put_file(&store, &id, file(&id, &born(i)));
        }
        put_file(&store, &key("/"), file(&key("/"), &born(1)));
        put_file(
            &store,
            &by_origin("/", "a"),
            file(&by_origin("/", "a"), &born(2)),
        );
        put_file(&store, &key("/other"), file(&key("/other"), &born(1)));
        let found = store
            .files
            .fill_index(*NOW, |_| None, coding_by_header, |_| ());
        assert_eq!(found.unwrap(), (33, 5));
    }

    /// The names of a variant as its file has them: each with the byte that says
    /// whether the request had the header, and its value.
    type Raw<'a> = [(&'a str, u8, &'a str)];

    /// The file of an object with these names, whatever they are, and the name
    /// that it has by them.
    fn raw(path: &str, count: u16, names: &Raw) -> (u128, Vec<u8>) {
        let id = key(path);
        let key = id.key.as_str().as_bytes();
        let mut place = count.to_le_bytes().to_vec();
        let mut named_by = [&[0xff], &(key.len() as u64).to_le_bytes()[..], key].concat();
        for (name, is_there, value) in names {
            encode_string(&mut place, name.as_bytes());
            place.push(*is_there);
            encode_string(&mut place, value.as_bytes());
            named_by.extend((name.len() as u64).to_le_bytes());
            named_by.extend(name.as_bytes());
            named_by.push(*is_there);
            named_by.extend((value.len() as u64).to_le_bytes());
            named_by.extend(value.as_bytes());
        }
        let mut meta = encode_meta(&id, &head()).unwrap();
        let variant_at = 4 + key.len();
        meta.splice(variant_at..variant_at + 2, place);
        let header = encode_header(meta.len(), &[form(Coding::Identity, 4)]);
        (self::id(&named_by), [&header, &meta[..], b"body"].concat())
    }

    #[tokio::test(start_paused = true)]
    async fn a_start_removes_a_variant_whose_names_are_no_list() {
        let cookie = ("cookie", 1, "a");
        let damaged: [(&str, u16, &Raw); 17] = [
            ("not sorted", 2, &[("origin", 1, "a"), cookie]),
            ("twice", 2, &[cookie, cookie]),
            ("in upper case", 1, &[("Cookie", 1, "a")]),
            ("a host", 1, &[("host", 1, "a")]),
            (
                "an accept-encoding",
                2,
                &[("accept-encoding", 1, "gzip"), cookie],
            ),
            ("a star", 1, &[("*", 0, "")]),
            ("a range", 2, &[cookie, ("range", 0, "")]),
            ("an if-none-match", 1, &[("if-none-match", 0, "")]),
            ("a header of the connection", 1, &[("te", 0, "")]),
            ("no name", 1, &[("", 1, "a")]),
            ("a name with a space", 1, &[("a b", 1, "a")]),
            ("neither there nor absent", 1, &[("cookie", 2, "a")]),
            ("absent with a value", 1, &[("cookie", 0, "a")]),
            (
                "fewer names than there are",
                1,
                &[cookie, ("origin", 1, "a")],
            ),
            ("more names than there are", 2, &[cookie]),
            ("no names, and one is there", 0, &[cookie]),
            ("many more names than there are", u16::MAX, &[cookie]),
        ];
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        let kept = variant("/", &[("cookie", Some("a")), ("origin", None)]);
        let (id, bytes) = raw("/", 2, &[cookie, ("origin", 0, "")]);
        assert_eq!(store.files.path(id), path(&store, &kept));
        assert_eq!(bytes, file(&kept, &head()));
        put_file(&store, &kept, bytes);
        let mut paths = Vec::new();
        for (name, count, names) in damaged {
            let (id, bytes) = raw(&format!("/{name}"), count, names);
            let path = store.files.path(id);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(&path, bytes).unwrap();
            // Whatever name it has.
            let opened = store.files.open(id).map(|_| ()).unwrap_err();
            assert_eq!(opened.kind(), io::ErrorKind::InvalidData, "{name}");
            paths.push((name, path));
        }
        // Whole files, in the place of another.
        for (place, other) in [
            (by_cookie("/value", "a"), by_cookie("/value", "b")),
            (by_cookie("/list", "a"), by_origin("/list", "a")),
            (by_cookie("/none", "a"), key("/none")),
            (key("/variant"), by_cookie("/variant", "a")),
            (by_cookie("/key", "a"), by_cookie("/other", "a")),
        ] {
            put_file(&store, &place, file(&other, &head()));
        }
        drop(store);
        let (store, chosen) = open_choosing_all(&dir);
        for (name, path) in paths {
            assert!(!path.exists(), "{name} is removed");
        }
        check_objects(&store, slice::from_ref(&kept));
        check_chosen(chosen, &[kept]);
    }

    #[test]
    fn a_start_reads_the_files_of_milestone_10_as_they_are() {
        // Not from the functions of this module, which may change.
        const TIMES: &[u8; 80] = b"\
            \x15\x2d\x57\x6a\x30\xdf\xfa\x18\0\0\0\0\0\0\0\0\
            \x15\x2d\xa6\xfb\xc4\x2d\xfb\x18\0\0\0\0\0\0\0\0\
            \x15\x2d\xf5\x8c\x59\x7c\xfb\x18\0\0\0\0\0\0\0\0\
            \x15\x2d\x44\x1e\xee\xca\xfb\x18\0\0\0\0\0\0\0\0\
            \x15\x2d\x93\xaf\x82\x19\xfc\x18\0\0\0\0\0\0\0\0";
        let files: [(&str, &str, Vec<u8>); 4] = [
            (
                "/a",
                "26/2680d284a82a0108d470e2bff2b0ea52",
                [
                    &b"forebay\0\x02\0\0\0\x78\0\0\0\x01\0\x04\0\0\0\0\0\0\0"[..],
                    &[0; 30],
                    b"\x11\0\0\0www.example.com/a\0\0",
                    TIMES,
                    b"\xc8\0\x04\0\0\0etag\x03\0\0\0\"a\"body",
                ]
                .concat(),
            ),
            (
                "/a?b",
                "55/5522cc587b9004cb5b6fc6531f07c881",
                [
                    &b"forebay\0\x02\0\0\0\x6b\0\0\0\x01\0\0\0\0\0\0\0\0\0"[..],
                    &[0; 30],
                    b"\x13\0\0\0www.example.com/a?b\0\0",
                    TIMES,
                    b"\x94\x01",
                ]
                .concat(),
            ),
            (
                "/gz",
                "cb/cb3b151c7241f35fb8e105f0a1174081",
                [
                    &b"forebay\0\x02\0\0\0\x95\0\0\0\x03"[..],
                    b"\x01\x05\0\0\0\0\0\0\0",
                    b"\0\x04\0\0\0\0\0\0\0",
                    b"\x02\x02\0\0\0\0\0\0\0",
                    &[0; 12],
                    b"\x12\0\0\0www.example.com/gz\0\0",
                    TIMES,
                    b"\xc8\0\x04\0\0\0etag\x03\0\0\0\"a\"",
                    b"\x10\0\0\0content-encoding\x04\0\0\0gzip",
                    b"gzip!bodybr",
                ]
                .concat(),
            ),
            (
                "/v",
                "de/deb2bee142fa03b902e1735fa7a08242",
                [
                    &b"forebay\0\x02\0\0\0\x84\0\0\0\x01\0\x04\0\0\0\0\0\0\0"[..],
                    &[0; 30],
                    b"\x11\0\0\0www.example.com/v\0\0",
                    TIMES,
                    b"\xc8\0\x04\0\0\0vary\x0f\0\0\0Accept-Encodingtext",
                ]
                .concat(),
            ),
        ];
        let dir = TempDir::new().unwrap();
        drop(open(&dir));
        let objects = dir.path().join("objects");
        for (_, name, bytes) in &files {
            let path = objects.join(name);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, bytes).unwrap();
        }
        let before = tree(&objects);
        let store = open(&dir);
        check_objects(&store, &files.each_ref().map(|(path, ..)| key(path)));
        assert!(tree(&objects) == before);
        runtime_with_one_thread().block_on(async {
            for (path, expected) in [
                ("/a", &b"body"[..]),
                ("/a?b", b""),
                ("/gz", b"gzip!"),
                ("/v", b"text"),
            ] {
                assert_eq!(stored(&store, &key(path)).await.unwrap(), expected);
            }
            for (coding, expected) in [(Coding::Identity, "body"), (Coding::Brotli, "br")] {
                let form = form_of(&store, &key("/gz"), coding).await;
                assert_eq!(body(form).await, expected.as_bytes());
            }
            let object = store.read(&key("/a")).await.unwrap().unwrap();
            assert_eq!(*object.head(), head());
        });
        assert!(tree(&objects) == before);
    }

    #[test]
    fn a_variant_goes_for_room_and_the_others_of_its_key_stay() {
        // With one thread, the room for an object is made before the next one.
        runtime_with_one_thread().block_on(async {
            let size = file(&by_cookie("/a", "0"), &head()).len() as u64;
            let dir = TempDir::new().unwrap();
            let store = open_sized(&dir, 10 * size);
            let id = |path, i: usize| by_cookie(path, &i.to_string());
            let end = async |id: &ObjectId, now| {
                let mut writer = store.write(id, head(), Coding::Identity).await.unwrap();
                writer.write("body".into()).await.unwrap();
                writer.end(after(now), QuotaGroup::default).await.unwrap();
                spawn_blocking(|| ()).await.unwrap();
            };
            let of_a: Vec<_> = (0..4).map(|i| id("/a", i)).collect();
            let of_b: Vec<_> = (0..9).map(|i| id("/b", i)).collect();
            for (now, id) in of_a.iter().chain(&of_b[..6]).enumerate() {
                end(id, now).await;
            }
            check_objects(&store, &[&of_a, &of_b[..6]].concat());
            // Some of `/a`.
            end(&of_b[6], 10).await;
            check_objects(&store, &[&of_a[2..], &of_b[..7]].concat());
            store.mark_used(&of_b[0], after(11), QuotaGroup::default());
            end(&of_b[7], 12).await;
            // The rest of `/a`.
            end(&of_b[8], 13).await;
            check_objects(&store, &of_b);
            assert!(names(&store, "/a").is_empty());
            // The key takes any object after that.
            end(&by_origin("/a", "0"), 14).await;
            let left = [&of_b[..], &[by_origin("/a", "0")]].concat();
            check_objects(&store, &left);
        });
    }

    #[tokio::test(start_paused = true)]
    async fn a_form_goes_to_one_variant_while_another_of_its_key_changes() {
        let (id, other) = (by_cookie("/", "a"), by_cookie("/", "b"));
        type Change = fn(Store, ObjectId) -> Pin<Box<dyn Future<Output = ()>>>;
        let changes: [(&str, Change, bool); 4] = [
            (
                "a response",
                |store, other| {
                    Box::pin(async move { put(&store, &other, head(), &[b"new"]).await })
                },
                true,
            ),
            (
                "a 304",
                |store, other| Box::pin(async move { refresh(&store, &other).await }),
                true,
            ),
            (
                "a removal",
                |store, other| Box::pin(async move { store.remove(&other).await.unwrap() }),
                false,
            ),
            (
                "a loss",
                |store, other| {
                    Box::pin(async move {
                        fs::remove_file(path(&store, &other)).unwrap();
                        assert!(store.read(&other).await.unwrap().is_none());
                    })
                },
                false,
            ),
        ];
        for (name, change, is_left) in changes {
            let dir = TempDir::new().unwrap();
            let store = open(&dir);
            put(&store, &id, head(), &[b"a"]).await;
            put(&store, &other, head(), &[b"b"]).await;
            let number = body_number(&store, &id).await;
            let form = brotli_form(&store, b"of a").await;
            let changed = other.clone();
            let mut work = Some(within(&store, move |store| change(store, changed)));
            store.before_change(move || {
                work.take().unwrap()();
            });
            let added = store.add_form(&id, number, form, *NOW, |_| true).await;
            assert_eq!(added.unwrap(), Addition::Added, "{name}");
            let left = [id.clone(), other.clone()];
            check_objects(&store, &left[..1 + usize::from(is_left)]);
            assert_eq!(body_number(&store, &id).await, number, "{name}");
            let form = form_of(&store, &id, Coding::Brotli).await;
            assert_eq!(body(form).await, b"of a", "{name}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_form_is_refused_when_the_key_gets_its_objects_by_another_list() {
        for new in [key("/"), by_origin("/", "a")] {
            let id = by_cookie("/", "a");
            let dir = TempDir::new().unwrap();
            let store = open(&dir);
            put(&store, &id, head(), &[b"old"]).await;
            let number = body_number(&store, &id).await;
            let form = brotli_form(&store, b"brotli").await;
            let stored = new.clone();
            let mut work = Some(within(&store, async move |store| {
                put(&store, &stored, head(), &[b"new"]).await;
            }));
            store.before_change(move || work.take().unwrap()());
            let added = store.add_form(&id, number, form, *NOW, |_| true).await;
            assert_eq!(added.unwrap(), Addition::OtherBody);
            check_objects(&store, &[new]);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_variant_with_too_many_names_or_too_long_values_is_refused() {
        let of = |count: u32| {
            let names: Vec<_> = (0..count).map(|i| format!("{i:x}")).collect();
            let vary = HeaderValue::from_str(&names.join(",")).unwrap();
            let names = Names::of_vary(&HeaderMap::from_iter([(header::VARY, vary)]));
            let request = HeaderMap::new();
            ObjectId::of_request(key("/").key, &names.unwrap(), &request)
        };
        let dir = TempDir::new().unwrap();
        let store = open(&dir);
        let most = of(u16::MAX.into());
        put(&store, &most, head(), &[b"body"]).await;
        assert_eq!(stored(&store, &most).await.unwrap(), b"body");
        let empty = encode_meta(&by_cookie("/", ""), &head()).unwrap().len();
        let long = "a".repeat(MAX_META_LENGTH + 1 - empty);
        for refused in [of(u32::from(u16::MAX) + 1), by_cookie("/", &long)] {
            let Err(error) = store.write(&refused, head(), Coding::Identity).await else {
                panic!("a variant that is too large is written");
            };
            assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        }
        check_objects(&store, &[most]);
        let fits = by_cookie("/", &long[1..]);
        put(&store, &fits, head(), &[b"body"]).await;
        drop(store);
        check_objects(&open(&dir), &[fits]);
    }

    /// A store on a disk that is scripted, with a clock that stands still.
    struct Scripted {
        store: Store,
        disk: Arc<Script>,
        clock: Arc<Mutex<SystemTime>>,
        _dir: TempDir,
    }

    /// The length of the body of one that `Scripted` puts.
    const LENGTH: u64 = 1000;

    /// The head of an object with a body of this length.
    fn sized(length: u64) -> Head {
        let mut head = head();
        head.headers.insert(header::CONTENT_LENGTH, length.into());
        head
    }

    /// The size of the file of one that `Scripted` puts.
    fn unit() -> u64 {
        let meta = encode_meta(&key(SMALL[0]), &sized(LENGTH)).unwrap();
        (HEADER_LENGTH + meta.len()) as u64 + LENGTH
    }

    impl Scripted {
        /// The numbers are of files that `put` stores. The first `there` of `SMALL`
        /// are stored.
        async fn new(size: u64, min_free: u64, place: u64, there: usize) -> Self {
            let dir = TempDir::new().unwrap();
            let disk = Script::new(place * unit());
            let clock = Arc::new(Mutex::new(after(100)));
            let time = clock.clone();
            let room = Room::new(
                size * unit(),
                min_free * unit(),
                Arc::new(move || *time.lock().unwrap()),
                disk.clone(),
            );
            let (store, _) = Store::open(
                dir.path(),
                room,
                *NOW,
                &[],
                |_| None,
                coding_by_header,
                |_, _| None::<()>,
            )
            .unwrap();
            let scripted = Self {
                store,
                disk,
                clock,
                _dir: dir,
            };
            for i in 0..there {
                scripted.put(i).await.unwrap();
            }
            assert_eq!(scripted.left(), SMALL[..there]);
            scripted
        }

        /// Stores the one of `SMALL` with this number, used later than those before.
        async fn put(&self, i: usize) -> io::Result<()> {
            let holders = || Arc::strong_count(&self.store.files);
            let before = holders();
            let mut writer = self.start(i).await?;
            writer.write(vec![b'a'; LENGTH as usize].into()).await?;
            writer.end(after(i), QuotaGroup::default).await?;
            // The eviction begins only after the end is told.
            spin_until(|| holders() <= before);
            Ok(())
        }

        async fn start(&self, i: usize) -> io::Result<Writer> {
            self.start_with(SMALL[i], sized(LENGTH)).await
        }

        async fn start_with(&self, name: &str, head: Head) -> io::Result<Writer> {
            let id = key(name);
            self.store.write(&id, head, Coding::Identity).await
        }

        fn advance(&self, seconds: u64) {
            *self.clock.lock().unwrap() += Duration::from_secs(seconds);
        }

        fn left(&self) -> Vec<&'static str> {
            let is_there = |name: &&str| self.store.state(&key(name)).is_some();
            let left: Vec<_> = SMALL.into_iter().filter(is_there).collect();
            assert_eq!(files_in(&self.store.files.objects).len(), left.len());
            left
        }

        /// The same for the one with this number, while what was removed has its place.
        async fn is_refused_while_read(&self, i: usize, left: &[&str]) {
            self.disk.lock().keeps_removed = true;
            let result = self.put(i).await;
            self.disk.lock().keeps_removed = false;
            self.is_refused(result, left);
        }

        /// Checks that the next is not stored for lack of room, and that these are left.
        #[track_caller]
        fn is_refused(&self, result: io::Result<()>, left: &[&str]) {
            assert!(is_no_room(&result.unwrap_err()));
            assert_eq!(self.left(), left);
        }
    }

    #[tokio::test]
    async fn the_floor_is_kept_by_a_removal_in_the_usual_order() {
        let full = Scripted::new(100, 3, 10, 7).await;
        full.store
            .mark_used(&key(SMALL[0]), after(20), QuotaGroup::default());
        full.put(7).await.unwrap();
        // One for its place, and one so that the next needs no removal.
        assert_eq!(full.left(), ["/0", "/3", "/4", "/5", "/6", "/7"]);
        full.put(8).await.unwrap();
        assert_eq!(full.left(), ["/0", "/3", "/4", "/5", "/6", "/7", "/8"]);
        assert_eq!(full.store.counts().evicted.get(), 2);
        assert_eq!(full.store.counts().refused.get(), 0);
    }

    #[tokio::test]
    async fn a_short_disk_takes_the_fullest_quota_when_none_is_passed() {
        for is_full in [false, true] {
            let full = Scripted::new(100, 3, 12, 7).await;
            let of = |name, room| Quota {
                size: room * unit(),
                ..quota(name, 0)
            };
            full.store
                .set_quotas(&[of("a", 10), of("b", 5), of("c", 5)]);
            let used = [("a", &SMALL[..3]), ("b", &SMALL[3..6]), ("c", &SMALL[6..7])];
            for (name, paths) in used {
                let group = full.store.group(Some(name));
                for path in paths {
                    let i = SMALL.iter().position(|small| small == path).unwrap();
                    full.store.mark_used(&key(path), after(i), group);
                }
            }
            if is_full {
                full.disk.lock().place = 100 * unit();
                full.store.files.evict_for_shortage(
                    Shortage {
                        is_new: true,
                        length: 2 * unit(),
                    },
                    None,
                );
            } else {
                full.disk.lock().place = 9 * unit();
                full.store.files.evict(after(20));
            }
            // 3 of 5, then 2 of 5, before 3 of 10 that were used longer ago.
            assert_eq!(full.left(), ["/0", "/1", "/2", "/5", "/6"], "{is_full}");
        }
    }

    #[tokio::test]
    async fn nothing_is_removed_for_a_body_that_could_not_have_its_place_then_either() {
        let full = Scripted::new(100, 3, 10, 5).await;
        let write = |length| full.start_with("/large", sized(length));
        let refused = write(7 * unit()).await.map(drop);
        full.is_refused(refused, &SMALL[..5]);
        assert_eq!(full.store.counts().refused.get(), 1);
        drop(write(6 * unit()).await.unwrap());
        assert_eq!(full.left(), [] as [&str; 0]);
    }

    #[tokio::test]
    async fn the_store_shrinks_to_what_others_leave_and_grows_again() {
        let full = Scripted::new(100, 3, 100, 7).await;
        full.disk.lock().place = 7 * unit();
        full.put(7).await.unwrap();
        assert_eq!(full.left(), ["/5", "/6", "/7"]);
        // Not even the floor is there.
        full.disk.lock().place = 2 * unit();
        full.is_refused(full.put(8).await, &[]);
        let evicted = full.store.counts().evicted.get();
        full.disk.lock().asked = 0;
        for _ in 0..5 {
            full.advance(10);
            full.is_refused(full.put(8).await, &[]);
        }
        assert!(full.disk.lock().asked <= 15, "it does not spin");
        assert_eq!(full.store.counts().evicted.get(), evicted);
        full.disk.lock().place = 4 * unit();
        full.put(8).await.unwrap();
        assert_eq!(full.left(), ["/8"]);
    }

    #[tokio::test]
    async fn no_more_is_removed_for_a_while_when_the_disk_does_not_show_it() {
        let full = Scripted::new(100, 3, 10, 7).await;
        full.disk.lock().keeps_removed = true;
        for _ in 0..3 {
            full.is_refused(full.put(7).await, &SMALL[2..7]);
        }
        full.advance(9);
        full.is_refused(full.put(7).await, &SMALL[2..7]);
        full.advance(1);
        full.is_refused(full.put(7).await, &SMALL[4..7]);
        full.disk.lock().keeps_removed = false;
        full.put(7).await.unwrap();
        assert_eq!(full.left(), SMALL[4..8]);
    }

    #[tokio::test]
    async fn others_who_use_some_of_what_was_removed_stop_no_removal() {
        let full = Scripted::new(100, 3, 10, 7).await;
        full.disk.lock().shrinks = 3 * unit() / 10;
        full.is_refused(full.put(7).await, &SMALL[2..7]);
        full.disk.lock().shrinks = 0;
        full.put(7).await.unwrap();
        assert_eq!(full.left(), SMALL[3..8]);
    }

    #[tokio::test]
    async fn no_more_is_removed_while_readers_have_what_was() {
        let full = Scripted::new(100, 3, 10, 7).await;
        let mut readers = Vec::new();
        for name in &SMALL[..2] {
            readers.push(full.store.read(&key(name)).await.unwrap().unwrap());
        }
        full.disk.lock().keeps_removed = true;
        for _ in 0..5 {
            full.is_refused(full.put(7).await, &SMALL[2..7]);
            full.advance(1);
        }
        drop(readers);
        spin_until(|| full.store.files.index.leaving(|_| true) == 0);
        full.is_refused(full.put(7).await, &SMALL[4..7]);
    }

    #[tokio::test]
    async fn a_file_that_is_read_for_long_after_its_removal_costs_its_size_once() {
        let full = Scripted::new(100, 3, 10, 7).await;
        let mut readers = Vec::new();
        for name in &SMALL[..2] {
            readers.push(full.store.read(&key(name)).await.unwrap().unwrap());
        }
        // What is removed and read has its place on the disk as long as it is read.
        full.is_refused_while_read(7, &SMALL[2..7]).await;
        full.advance(9);
        full.is_refused_while_read(7, &SMALL[2..7]).await;
        full.advance(1);
        full.disk.lock().place -= 2 * unit();
        for i in 7..11 {
            full.put(i).await.unwrap();
            full.advance(10);
        }
        assert_eq!(full.left(), SMALL[6..11], "no more than what is read");
    }

    #[tokio::test]
    async fn a_file_without_a_name_that_is_read_is_about_to_leave_its_place() {
        let full = Scripted::new(100, 0, 100, 0).await;
        let writer = full.start(0).await.unwrap();
        let reader = writer.source().reader();
        drop(writer);
        let index = &full.store.files.index;
        spin_until(|| index.leaving(|_| true) == unit());
        assert!(!full.store.files.room.is_exceeded(110 * unit()));
        drop(reader);
        spin_until(|| index.leaving(|_| true) == 0);
    }

    #[tokio::test]
    async fn a_body_has_its_place_before_it_is_written_and_gives_back_the_rest() {
        let full = Scripted::new(100, 0, 100, 0).await;
        let mut writer = full.start(0).await.unwrap();
        assert_eq!(full.disk.lock().reserved, BTreeSet::from([unit()]));
        writer.write("short".into()).await.unwrap();
        writer.end(after(0), QuotaGroup::default).await.unwrap();
        assert_eq!(full.store.files.index.size(), unit() - LENGTH + 5);
        assert_eq!(stored(&full.store, &key("/0")).await.unwrap(), b"short");

        drop(full.start_with("/1", head()).await.unwrap());
        assert_eq!(full.disk.lock().reserved.len(), 1);
    }

    #[tokio::test]
    async fn what_the_disk_does_not_reserve_is_not_stored() {
        let full = Scripted::new(100, 0, 100, 7).await;
        full.disk.lock().reserving = Some(libc::EIO);
        assert!(!is_no_room(&full.put(7).await.unwrap_err()));
        full.disk.lock().reserving = Some(libc::EOPNOTSUPP);
        full.put(7).await.unwrap();

        // Whatever is removed is no help, so that is not done each time.
        full.disk.lock().reserving = Some(libc::ENOSPC);
        for _ in 0..3 {
            full.is_refused(full.put(8).await, &SMALL[1..8]);
        }
        full.advance(10);
        full.is_refused(full.put(8).await, &SMALL[2..8]);
        assert_eq!(files_in(&full.store.files.tmp), BTreeSet::new());

        // Here it is.
        full.advance(10);
        full.disk.lock().reserving = None;
        full.disk.lock().quota = Some(6 * unit());
        full.put(8).await.unwrap();
        full.put(9).await.unwrap();
        assert_eq!(full.left(), SMALL[4..10]);
    }

    #[tokio::test]
    async fn what_is_refused_after_an_eviction_does_not_put_off_the_next() {
        let full = Scripted::new(100, 0, 1000, 10).await;
        // An eviction takes as much as one needs, and four are missing.
        full.disk.lock().quota = Some(7 * unit());
        for first in 1..4 {
            for _ in 0..10 {
                full.is_refused(full.put(10).await, &SMALL[first..10]);
                full.advance(1);
            }
        }
        full.put(10).await.unwrap();
        assert_eq!(full.left(), SMALL[4..11]);
    }

    #[tokio::test]
    async fn nothing_is_removed_for_a_file_that_does_not_fit_where_all_is_removed() {
        let full = Scripted::new(1000, 0, 1000, 5).await;
        full.disk.lock().quota = Some(5 * unit());
        let large = full.start_with("/large", sized(6 * unit())).await;
        full.is_refused(large.map(drop), &SMALL[..5]);

        // The object that is copied is none that can be removed.
        let copied = key(SMALL[0]);
        let files = &full.store.files;
        assert_eq!(files.removable(Some(id_of(&copied))), 4 * unit());
        full.disk.lock().quota = None;
        full.disk.lock().place = 5 * unit();
        let form = full.store.write_form(Coding::Brotli, &copied, 5 * unit());
        full.is_refused(form.await.map(drop), &SMALL[..5]);
    }

    #[test]
    #[expect(clippy::await_holding_lock, reason = "it is what the files wait for")]
    fn an_object_is_read_while_many_files_wait_for_an_eviction() {
        let mut runtime = runtime::Builder::new_current_thread();
        let runtime = runtime.max_blocking_threads(MAX_CREATING + 1).enable_time();
        runtime.build().unwrap().block_on(async {
            let full = Scripted::new(100, 0, 100, 1).await;
            // An eviction holds this to its end.
            let room = full.store.files.room.clone();
            let evicting = room.lock();
            let writes = (0..2 * MAX_CREATING).map(|_| Box::pin(full.start(1)));
            let mut writes: Vec<_> = writes.collect();
            for write in &mut writes {
                tokio::select! {
                    biased;
                    _ = write => panic!("it does not wait"),
                    () = ready(()) => {}
                }
            }
            let there = key(SMALL[0]);
            let read = full.store.read(&there);
            let read = timeout(Duration::from_secs(10), read).await;
            drop(evicting);
            assert!(read.expect("it waits").unwrap().is_some());
            for write in writes {
                write.await.unwrap();
            }
        });
    }

    #[tokio::test]
    async fn nothing_is_stored_for_ten_seconds_after_a_write_that_failed() {
        for (what, writing, syncing, is_paused) in [
            ("a full disk", Some(libc::ENOSPC), None, true),
            ("a disk that is damaged", Some(libc::EIO), None, true),
            ("a sync to a full disk", None, Some(libc::ENOSPC), true),
            ("a sync that fails", None, Some(libc::EIO), false),
        ] {
            let full = Scripted::new(100, 0, 100, 2).await;
            let mut writer = full.start(2).await.unwrap();
            full.disk.lock().writing = writing;
            full.disk.lock().syncing = syncing;
            let written = writer.write("body".into()).await;
            assert_eq!(written.is_err(), writing.is_some(), "{what}");
            assert!(
                writer.end(after(2), QuotaGroup::default).await.is_err(),
                "{what}"
            );
            full.disk.lock().writing = None;
            full.disk.lock().syncing = None;
            if is_paused {
                full.is_refused(full.put(3).await, &SMALL[..2]);
                let form = full.store.write_form(Coding::Brotli, &key("/"), 0).await;
                assert!(form.is_err_and(|error| is_no_room(&error)), "{what}");
                full.advance(9);
                full.is_refused(full.put(3).await, &SMALL[..2]);
                full.advance(1);
            }
            full.put(3).await.unwrap();
        }
    }

    #[tokio::test]
    async fn a_full_disk_has_a_tenth_removed_whatever_is_free_on_it() {
        let full = Scripted::new(100, 0, 100, 10).await;
        full.disk.lock().writing = Some(libc::ENOSPC);
        full.is_refused(full.put(10).await, &SMALL[..10]);
        full.is_refused(full.put(10).await, &SMALL[..10]);
        full.advance(10);
        full.is_refused(full.put(10).await, &SMALL[1..10]);
        full.disk.lock().writing = None;
        full.advance(10);
        full.put(10).await.unwrap();
        full.put(0).await.unwrap();
        assert_eq!(full.left(), [&SMALL[..1], &SMALL[2..11]].concat(), "once");
    }

    #[tokio::test]
    async fn less_is_removed_while_that_is_no_help() {
        let full = Scripted::new(1000, 0, 1000, 0).await;
        for i in 0..30 {
            let writer = full.start_with(&format!("/{i:02}"), head()).await.unwrap();
            writer.end(after(i), QuotaGroup::default).await.unwrap();
        }
        let refuse = async |left| {
            full.disk.lock().writing = Some(libc::ENOSPC);
            assert!(full.start_with("/no", head()).await.is_err());
            assert_eq!(full.store.files.index.count_and_size().0, left);
            full.disk.lock().writing = None;
            full.advance(10);
        };
        // A tenth of them, and then a hundredth.
        for left in [30, 27, 26, 25] {
            refuse(left).await;
        }
        full.put(0).await.unwrap();
        refuse(25).await;
        refuse(22).await;
    }

    #[tokio::test]
    async fn a_tenth_of_the_files_goes_where_one_has_a_tenth_of_the_bytes() {
        let full = Scripted::new(1000, 0, 1000, 0).await;
        let large = full.start_with("/large", sized(20 * LENGTH));
        let mut large = large.await.unwrap();
        large.write(vec![b'a'; 20_000].into()).await.unwrap();
        let before = *NOW - Duration::from_secs(1);
        large.end(before, QuotaGroup::default).await.unwrap();
        for i in 0..10 {
            full.put(i).await.unwrap();
        }
        full.disk.lock().files = Some(11);
        full.start(10).await.map(drop).unwrap_err();
        full.advance(10);
        full.put(10).await.unwrap();
        assert_eq!(full.left(), SMALL[1..]);
    }

    #[tokio::test]
    async fn as_much_is_removed_as_a_body_was_to_have_that_a_full_disk_did_not_take() {
        for (parts, error, left) in [
            (3, libc::ENOSPC, 3..8),
            (3, libc::EDQUOT, 3..8),
            (3, libc::EIO, 0..8),
            // It is no longer to be stored.
            (12, libc::ENOSPC, 0..8),
        ] {
            let full = Scripted::new(1000, 0, 1000, 8).await;
            let holders = || Arc::strong_count(&full.store.files);
            let before = holders();
            let mut writer = full.start_with("/long", head()).await.unwrap();
            let part = |length| Bytes::from(vec![b'a'; length as usize]);
            let length = if parts == 12 { 2_000_000 } else { 2 * unit() };
            writer.write(part(length)).await.unwrap();
            full.disk.lock().writing = Some(error);
            writer.write(part(unit() / 2)).await.unwrap_err();
            drop(writer);
            spin_until(|| holders() <= before);
            full.disk.lock().writing = None;
            full.advance(10);
            full.put(8).await.unwrap();
            let left = [&SMALL[left], &SMALL[8..9]].concat();
            assert_eq!(full.left(), left, "{parts} {error}");
        }
    }

    #[tokio::test]
    async fn too_many_files_have_some_removed() {
        let full = Scripted::new(100, 0, 100, 10).await;
        full.disk.lock().files = Some(10);
        full.is_refused(full.put(10).await, &SMALL[..10]);
        full.advance(10);
        full.put(10).await.unwrap();
        assert_eq!(full.left(), SMALL[1..11]);
        // It is no less when small ones go and the number is what counts.
        full.is_refused(full.put(0).await, &SMALL[1..11]);
        full.advance(10);
        full.put(0).await.unwrap();
        assert_eq!(full.store.files.index.count_and_size().0, 10);
    }

    #[tokio::test]
    async fn a_copy_that_a_full_disk_does_not_take_is_a_write_that_failed() {
        let full = Scripted::new(100, 0, 100, 1).await;
        let id = key(SMALL[0]);
        let object = full.store.read(&id).await.unwrap().unwrap();
        full.disk.lock().copying = Some(libc::ENOSPC);
        let kept = |_: &[Form]| vec![Coding::Identity];
        let new = head();
        let copied =
            full.store
                .refresh_by_copy(&id, &object, &new, kept, *NOW, QuotaGroup::default);
        let Err(CopyError::NotWritten(error)) = copied.await else {
            panic!("the disk is full");
        };
        assert_eq!(error.raw_os_error(), Some(libc::ENOSPC));
        full.disk.lock().copying = None;
        full.is_refused(full.put(1).await, &SMALL[..1]);
        full.advance(10);
        full.put(1).await.unwrap();
    }

    #[tokio::test]
    async fn nothing_is_stored_after_a_full_disk_has_not_synced_an_attribute() {
        for (code, is_paused) in [(libc::ENOSPC, true), (libc::EIO, false)] {
            let full = Scripted::new(100, 0, 100, 1).await;
            let id = key(SMALL[0]);
            let object = full.store.read(&id).await.unwrap().unwrap();
            let mut new = object.head().clone();
            new.times.keep -= Duration::from_secs(1);
            let refuse = move || Err(io::Error::from_raw_os_error(code));
            full.store.before_sync(refuse);
            assert!(give_head(&full.store, &id, &new, &object).await.is_err());
            assert_eq!(full.left(), [""; 0]);
            if is_paused {
                full.is_refused(full.put(1).await, &[]);
                full.advance(10);
            }
            full.put(1).await.unwrap();
        }
    }

    #[tokio::test]
    async fn a_head_that_a_full_disk_does_not_take_is_a_lack_of_room() {
        let full = Scripted::new(100, 0, 100, 1).await;
        full.disk.lock().writing = Some(libc::ENOSPC);
        full.is_refused(full.put(1).await, &SMALL[..1]);
        full.disk.lock().writing = None;
        full.is_refused(full.put(1).await, &SMALL[..1]);
        full.advance(10);
        full.put(1).await.unwrap();
    }

    #[tokio::test]
    async fn a_copy_without_room_leaves_the_object_as_it_is() {
        let full = Scripted::new(100, 0, 100, 1).await;
        let id = key(SMALL[0]);
        let object = full.store.read(&id).await.unwrap().unwrap();
        let number = object.body_number().unwrap();
        let mut form = full
            .store
            .write_form(Coding::Brotli, &key("/"), 0)
            .await
            .unwrap();
        form.write("brotli".into()).await.unwrap();
        let before = tree(&full.store.files.objects);
        full.disk.lock().reserving = Some(libc::ENOSPC);

        let added = full.store.add_form(&id, number, form, *NOW, |_| true).await;
        assert!(is_no_room(&added.unwrap_err()));
        full.advance(10);
        let kept = |_: &[Form]| vec![Coding::Identity];
        let store = &full.store;
        let head = head();
        let copied = store.refresh_by_copy(&id, &object, &head, kept, *NOW, QuotaGroup::default);
        let Err(CopyError::NotWritten(error)) = copied.await else {
            panic!("there is no room for the copy");
        };
        assert!(is_no_room(&error));
        assert!(tree(&full.store.files.objects) == before);
        assert_eq!(full.store.counts().refused.get(), 0, "it is no response");
    }

    #[tokio::test]
    async fn an_object_makes_no_room_for_its_own_copy() {
        let full = Scripted::new(100, 1, 3, 2).await;
        let id = key(SMALL[0]);
        let number = full.store.read(&id).await.unwrap().unwrap();
        let number = number.body_number().unwrap();
        let form = full.store.write_form(Coding::Brotli, &id, unit()).await;
        let mut form = form.unwrap();
        assert_eq!(full.left(), SMALL[..1], "it would be the first to go");
        form.write("br".into()).await.unwrap();
        full.disk.lock().place = 2 * unit();
        full.advance(10);
        let added = full.store.add_form(&id, number, form, *NOW, |_| true).await;
        assert!(is_no_room(&added.unwrap_err()));
        assert_eq!(full.left(), SMALL[..1]);
    }

    #[tokio::test]
    async fn a_form_is_not_begun_where_there_is_no_room_for_its_object_again() {
        let full = Scripted::new(100, 1, 10, 0).await;
        let form = full
            .store
            .write_form(Coding::Brotli, &key("/"), 9 * unit())
            .await;
        drop(form.unwrap());
        let form = full
            .store
            .write_form(Coding::Brotli, &key("/"), 9 * unit() + 1)
            .await;
        assert!(form.is_err_and(|error| is_no_room(&error)));
    }

    #[tokio::test]
    async fn the_floor_is_there_again_after_a_body_without_a_length() {
        let full = Scripted::new(100, 3, 10, 6).await;
        let mut writer = full.start_with(SMALL[6], head()).await.unwrap();
        let body = vec![b'a'; 2 * unit() as usize];
        writer.write(body.into()).await.unwrap();
        assert_eq!(full.left(), SMALL[..6]);
        writer.end(after(6), QuotaGroup::default).await.unwrap();
        full.store.close().await;
        assert_eq!(full.left(), SMALL[2..7]);
    }

    #[tokio::test]
    async fn nothing_is_stored_while_the_files_are_a_tenth_above_the_size() {
        let full = Scripted::new(10, 0, 100, 10).await;
        // Nothing makes room meanwhile.
        full.store.files.lock_eviction().is_running = true;
        let first = full.start(10).await.unwrap();
        // The files are a tenth above it now, and not more.
        let second = full.start(10).await.unwrap();
        full.is_refused(full.start(10).await.map(drop), &SMALL[..10]);
        drop(second);
        let writing = || full.store.files.room.is_exceeded(10 * unit() - 1);
        spin_until(|| !writing());
        drop(full.start(10).await.unwrap());
        drop(first);
        spin_until(|| !writing());

        // Without a length, a body and a form count as they grow.
        let mut writer = full.start_with(SMALL[10], head()).await.unwrap();
        let part = Bytes::from(vec![b'a'; unit() as usize]);
        writer.write(part.clone()).await.unwrap();
        full.is_refused(full.start(10).await.map(drop), &SMALL[..10]);
        drop(writer);
        spin_until(|| !writing());
        let id = key(SMALL[0]);
        let form = full.store.write_form(Coding::Brotli, &id, 0);
        let mut form = form.await.unwrap();
        form.write(part.clone()).await.unwrap();
        form.write(part).await.unwrap();
        full.is_refused(full.start(10).await.map(drop), &SMALL[..10]);
        drop(form);
        spin_until(|| !writing());

        // Those that are there are too many by themselves, and nothing else ends
        // that would have some removed.
        let index = &full.store.files.index;
        index.insert(
            1,
            Object {
                size: 2 * unit(),
                ..index.get(id_of(&key(SMALL[9]))).unwrap()
            },
        );
        full.is_refused(full.start(10).await.map(drop), &SMALL[..10]);
        full.store.files.lock_eviction().is_running = false;
        assert!(full.start(10).await.is_err());
        spin_until(|| index.size() <= 9 * unit());
        full.put(10).await.unwrap();
    }
}
