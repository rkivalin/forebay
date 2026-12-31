//! Whether there is room for what is stored: on the disk and next to `size`.

use std::{
    error::Error,
    ffi::CString,
    fmt::{self, Display, Formatter},
    fs::File,
    io::{self, Read},
    mem,
    os::{
        fd::AsRawFd,
        unix::{
            ffi::OsStrExt,
            fs::{FileExt, OpenOptionsExt},
        },
    },
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, SystemTime},
};

use crate::Clock;

/// How long nothing is stored after a write that failed, how long nothing was
/// refused before the log says that storing goes on, how long no more is evicted
/// for free space that an eviction did not bring, and how long the room of a file
/// that was removed and is still open counts as room that comes back.
const PAUSE: Duration = Duration::from_secs(10);

/// What the store asks of the file system that has its directory.
pub trait Disk: Send + Sync {
    /// How many bytes a process without privileges may still use on the file
    /// system that has `dir`.
    fn free(&self, dir: &Path) -> io::Result<u64>;

    /// How many bytes the whole of that file system has.
    fn capacity(&self, dir: &Path) -> io::Result<u64>;

    /// Makes a file that only the user of this process can read and write.
    fn create(&self, path: &Path) -> io::Result<File>;

    /// Gives a file blocks of its own for its first `length` bytes, and makes it at
    /// least as long. The error is of the kind `Unsupported` where the file system
    /// has no call for that, and the file is as it was then.
    fn reserve(&self, file: &File, length: u64) -> io::Result<()>;

    /// Writes all of `part` to a file from this position on.
    fn write(&self, file: &File, part: &[u8], position: u64) -> io::Result<()>;

    /// Copies `length` bytes, or as many as there are, from the offset of one file to
    /// that of another, and gives their number.
    fn copy(&self, source: &File, target: &File, length: u64) -> io::Result<u64>;

    /// Has what was written to a file, and its length, on the disk.
    fn sync(&self, file: &File) -> io::Result<()>;
}

/// The disk as the system has it.
pub struct SystemDisk;

fn statvfs(dir: &Path) -> io::Result<libc::statvfs> {
    let dir = CString::new(dir.as_os_str().as_bytes())?;
    // SAFETY: a `statvfs` of zeros is valid, the path ends with a zero, and the
    // system writes to nothing but the `statvfs`.
    let (result, found) = unsafe {
        let mut found: libc::statvfs = mem::zeroed();
        (libc::statvfs(dir.as_ptr(), &mut found), found)
    };
    if result != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(found)
}

impl Disk for SystemDisk {
    fn free(&self, dir: &Path) -> io::Result<u64> {
        let found = statvfs(dir)?;
        Ok(found.f_bavail.saturating_mul(found.f_frsize))
    }

    fn capacity(&self, dir: &Path) -> io::Result<u64> {
        let found = statvfs(dir)?;
        Ok(found.f_blocks.saturating_mul(found.f_frsize))
    }

    fn create(&self, path: &Path) -> io::Result<File> {
        let mut options = File::options();
        options.read(true).write(true).create_new(true).mode(0o600);
        options.open(path)
    }

    fn reserve(&self, file: &File, length: u64) -> io::Result<()> {
        let length = length.try_into().map_err(io::Error::other)?;
        loop {
            // SAFETY: the call takes four numbers and no pointer, and the first is a
            // file that is open.
            let result = unsafe { libc::fallocate(file.as_raw_fd(), 0, 0, length) };
            if result == 0 {
                return Ok(());
            }
            let error = io::Error::last_os_error();
            match error.raw_os_error() {
                Some(libc::EINTR) => {}
                Some(libc::EOPNOTSUPP | libc::ENOSYS) => {
                    return Err(io::ErrorKind::Unsupported.into());
                }
                _ => return Err(error),
            }
        }
    }

    fn write(&self, file: &File, part: &[u8], position: u64) -> io::Result<()> {
        file.write_all_at(part, position)
    }

    fn copy(&self, source: &File, mut target: &File, length: u64) -> io::Result<u64> {
        // Between two files it is `copy_file_range`, where they allow it.
        io::copy(&mut source.take(length), &mut target)
    }

    fn sync(&self, file: &File) -> io::Result<()> {
        file.sync_data()
    }
}

/// How much a store may have, and what it knows of the room that there is.
pub struct Room {
    dir: PathBuf,
    size: u64,
    min_free: u64,
    clock: Clock,
    disk: Arc<dyn Disk>,
    /// How many bytes the files have, or have reserved, that are being written.
    writing: AtomicU64,
    /// Whether a file has got its name since objects were last removed for a
    /// [`Shortage`].
    has_stored: AtomicBool,
    state: Mutex<State>,
}

/// What the system refused as the disk was full. The free space may not show why,
/// as when there are too many files.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Shortage {
    /// How long the file was to be that was refused more.
    pub length: u64,
    /// Whether a file has been stored since the last one.
    pub is_new: bool,
}

/// What came of asking for room. Whoever holds the lock on it is the only one who
/// looks for room and takes it.
#[derive(Default)]
pub struct State {
    /// When a write last failed.
    failed: Option<SystemTime>,
    /// What nothing was removed for yet.
    shortage: Option<Shortage>,
    /// When something was last not stored for lack of room, since the log has said
    /// that this began. `None` once it has said that storing goes on.
    refused: Option<SystemTime>,
    /// When an eviction for free space brought little of what it had removed.
    in_vain: Option<SystemTime>,
}

/// Why there is no room.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lack {
    /// Less than `min_free` would be left free, or the disk has too little.
    Free,
    /// The files are a tenth above `size`.
    Size,
    /// A write has just failed.
    Failed,
}

impl Display for Lack {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Free => "less than `min_free` would be free on the disk",
            Self::Size => "the files are more than a tenth above `size`",
            Self::Failed => "a write failed, and nothing is stored for 10 seconds",
        })
    }
}

/// A room of this size on the disk of the system, without a floor of free space.
impl From<u64> for Room {
    fn from(size: u64) -> Self {
        Self::new(size, 0, Arc::new(SystemTime::now), Arc::new(SystemDisk))
    }
}

impl Room {
    /// The files may have `size` bytes, and `min_free` are to be left free on the
    /// disk, which is known once the room is that of a directory.
    pub fn new(size: u64, min_free: u64, clock: Clock, disk: Arc<dyn Disk>) -> Self {
        Self {
            dir: PathBuf::new(),
            size,
            min_free,
            clock,
            disk,
            writing: AtomicU64::default(),
            has_stored: AtomicBool::new(true),
            state: Mutex::default(),
        }
    }

    /// The same room for this directory, which has to be there when anything is asked.
    pub fn in_dir(self, dir: PathBuf) -> Self {
        Self { dir, ..self }
    }

    pub fn size(&self) -> u64 {
        self.size
    }

    pub fn min_free(&self) -> u64 {
        self.min_free
    }

    pub fn now(&self) -> SystemTime {
        (self.clock)()
    }

    pub fn clock(&self) -> Clock {
        self.clock.clone()
    }

    /// Logs it where a floor is asked for that can never be free, or where the system
    /// does not say what is.
    pub fn check(&self) {
        let min_free = self.min_free;
        if min_free == 0 {
            return;
        }
        let dir = self.dir.display();
        match self.disk.capacity(&self.dir) {
            Ok(capacity) if min_free >= capacity => tracing::warn!(
                "nothing can be stored in {dir}: `min_free` is {min_free} bytes, and the \
                 whole file system has {capacity}"
            ),
            Ok(_) => {}
            Err(error) => tracing::warn!(
                "`min_free` is not kept, as nothing says what is free at {dir}: {error}"
            ),
        }
    }

    /// How many bytes are free on the disk, or as many as there can be where the
    /// system does not say.
    pub fn free(&self) -> u64 {
        self.disk.free(&self.dir).unwrap_or(u64::MAX)
    }

    pub fn disk(&self) -> &dyn Disk {
        &*self.disk
    }

    pub fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether these bytes of files that are objects, with what is being written,
    /// are more than a tenth above `size`.
    pub fn is_exceeded(&self, stored: u64) -> bool {
        let all = stored.saturating_add(self.writing.load(Ordering::Relaxed));
        all > self.size.saturating_add(self.size / 10)
    }

    /// Notes that a file could not be written that was to have this length: nothing
    /// is stored for a while. Where the disk is full, there is a [`Shortage`] from then
    /// on. `None` is a file that is too long to be stored, for which there is none.
    pub fn has_failed(&self, error: &io::Error, length: Option<u64>) {
        let now = self.now();
        let mut state = self.lock();
        state.failed = Some(now);
        if let Some(length) = length
            && is_of_a_full_disk(error)
        {
            let last = state.shortage;
            state.shortage = Some(Shortage {
                length: length.max(last.map_or(0, |last| last.length)),
                is_new: self.has_stored.load(Ordering::Relaxed),
            });
        }
        self.has_refused(&mut state, format_args!("{}: {error}", Lack::Failed), now);
    }

    /// Notes that a file has got its name.
    pub fn has_stored(&self) {
        self.has_stored.store(true, Ordering::Relaxed);
    }

    /// What objects are to be removed for now, once.
    pub fn take_shortage(&self, state: &mut State) -> Option<Shortage> {
        let shortage = state.shortage.take()?;
        self.has_stored.store(false, Ordering::Relaxed);
        Some(shortage)
    }

    /// Notes that something is not stored, and gives the error that says so.
    pub fn refuse(&self, state: &mut State, lack: Lack) -> io::Error {
        // The time counts from the write that failed.
        if lack != Lack::Failed || state.refused.is_none() {
            self.has_refused(state, format_args!("{lack}"), self.now());
        }
        io::Error::new(io::ErrorKind::StorageFull, NoRoom(lack))
    }

    /// Whether a write has just failed.
    pub fn is_paused(&self, state: &State) -> bool {
        self.is_recent(state.failed)
    }

    /// Whether an eviction has just brought no free space.
    pub fn was_in_vain(&self, state: &State) -> bool {
        self.is_recent(state.in_vain)
    }

    fn is_recent(&self, time: Option<SystemTime>) -> bool {
        // No time is asked for where nothing has happened.
        time.is_some_and(|time| self.recent()(time))
    }

    /// Says of a time whether it is less than 10 seconds ago. One that is still to
    /// come is not, as after the clock was set back.
    pub fn recent(&self) -> impl Fn(SystemTime) -> bool + use<> {
        let now = self.now();
        move |time| now.duration_since(time).is_ok_and(|since| since < PAUSE)
    }

    /// Logs the first time.
    fn has_refused(&self, state: &mut State, why: fmt::Arguments, now: SystemTime) {
        if state.refused.replace(now).is_none() {
            let dir = self.dir.display();
            tracing::warn!("there is no room to store in {dir}: {why}");
        }
    }

    /// Forgets all that has failed.
    #[cfg(test)]
    pub fn forget(&self) {
        *self.lock() = State::default();
    }

    /// Notes that something is stored.
    pub fn goes_on(&self, state: &mut State) {
        if state.refused.is_some() && !self.is_recent(state.refused) {
            state.refused = None;
            tracing::info!("there is room to store in {} again", self.dir.display());
        }
    }
}

impl State {
    /// Notes whether an eviction at `now` has brought free space.
    pub fn has_evicted(&mut self, has_brought: bool, now: SystemTime) {
        self.in_vain = (!has_brought).then_some(now);
    }
}

/// What a file that is being written takes of the room, until this is dropped.
pub struct Taken {
    room: Arc<Room>,
    bytes: u64,
}

impl Taken {
    pub fn new(room: Arc<Room>, bytes: u64) -> Self {
        room.writing.fetch_add(bytes, Ordering::Relaxed);
        Self { room, bytes }
    }

    /// Notes that the file has this length now, which may have been reserved.
    pub fn reaches(&mut self, length: u64) {
        if let Some(more) = length.checked_sub(self.bytes) {
            self.room.writing.fetch_add(more, Ordering::Relaxed);
            self.bytes = length;
        }
    }

    /// Hands on what this has, and has nothing from then on.
    pub fn take(&mut self) -> Self {
        let rest = Self::new(self.room.clone(), 0);
        mem::replace(self, rest)
    }

    /// How many bytes the file has, or has reserved.
    pub fn bytes(&self) -> u64 {
        self.bytes
    }
}

impl Drop for Taken {
    fn drop(&mut self) {
        self.room.writing.fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

/// The error of what is not stored for lack of room. The log has it already, for
/// all that is not stored at that time.
#[derive(Debug)]
struct NoRoom(Lack);

impl Display for NoRoom {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "there is no room: {}", self.0)
    }
}

impl Error for NoRoom {}

/// Whether something was not stored for lack of room.
pub fn is_no_room(error: &io::Error) -> bool {
    lack(error).is_some()
}

fn lack(error: &io::Error) -> Option<Lack> {
    let NoRoom(lack) = error.get_ref()?.downcast_ref()?;
    Some(*lack)
}

/// Whether the system refused something as the disk is full, or as the user may
/// have no more of it.
pub fn is_of_a_full_disk(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded
    )
}

/// A disk that a unit test scripts.
#[cfg(test)]
pub mod script {
    use std::{collections::BTreeSet, fs};

    use super::*;

    /// A disk on which the files of a cache have a place of their own. What it
    /// refuses is an error of the system.
    pub struct Script(Mutex<Disk>);

    #[derive(Default)]
    pub struct Disk {
        /// How many bytes the files under the directory of the cache may have.
        pub place: u64,
        /// How much less the place is each time that it is asked what is free.
        pub shrinks: u64,
        /// Whether the place of a file that is removed is not free again.
        pub keeps_removed: bool,
        /// The most that the files had since.
        most: u64,
        /// How many bytes the user may have.
        pub quota: Option<u64>,
        /// That of the cache, once it was asked what is free.
        dir: PathBuf,
        /// How often it was asked what is free.
        pub asked: usize,
        /// How many files there may be.
        pub files: Option<usize>,
        pub reserving: Option<i32>,
        pub copying: Option<i32>,
        pub writing: Option<i32>,
        pub syncing: Option<i32>,
        /// The lengths that were reserved.
        pub reserved: BTreeSet<u64>,
    }

    impl Script {
        pub fn new(place: u64) -> Arc<Self> {
            Arc::new(Self(Mutex::new(Disk {
                place,
                ..Disk::default()
            })))
        }

        pub fn lock(&self) -> MutexGuard<'_, Disk> {
            self.0.lock().unwrap()
        }
    }

    /// The sizes of the files under `dir` together. One may go meanwhile.
    fn used(dir: &Path) -> u64 {
        let entries = fs::read_dir(dir).into_iter().flatten().flatten();
        let files = entries.filter(|entry| entry.file_name() != "forebay_marker");
        let sizes = files.map(|entry| match entry.metadata() {
            Ok(metadata) if metadata.is_dir() => used(&entry.path()),
            Ok(metadata) => metadata.len(),
            Err(_) => 0,
        });
        sizes.sum()
    }

    fn count(dir: &Path) -> usize {
        let entries = fs::read_dir(dir).into_iter().flatten().flatten();
        let counts = entries.map(|entry| match entry.metadata() {
            Ok(metadata) if metadata.is_dir() => count(&entry.path()),
            _ => 1,
        });
        counts.sum()
    }

    fn refused(code: Option<i32>) -> io::Result<()> {
        code.map_or(Ok(()), |code| Err(io::Error::from_raw_os_error(code)))
    }

    impl super::Disk for Script {
        fn free(&self, dir: &Path) -> io::Result<u64> {
            let used = used(dir);
            let mut disk = self.lock();
            disk.asked += 1;
            disk.place -= disk.shrinks;
            disk.dir = dir.to_owned();
            disk.most = if disk.keeps_removed {
                disk.most.max(used)
            } else {
                used
            };
            Ok(disk.place.saturating_sub(disk.most))
        }

        fn capacity(&self, _: &Path) -> io::Result<u64> {
            Ok(self.lock().place)
        }

        fn create(&self, path: &Path) -> io::Result<File> {
            // The marker is one that does not count.
            let dir = path.ancestors().nth(2).unwrap();
            if self.lock().files.is_some_and(|most| count(dir) > most) {
                refused(Some(libc::ENOSPC))?;
            }
            SystemDisk.create(path)
        }

        fn copy(&self, source: &File, target: &File, length: u64) -> io::Result<u64> {
            refused(self.lock().copying)?;
            SystemDisk.copy(source, target, length)
        }

        fn reserve(&self, file: &File, length: u64) -> io::Result<()> {
            let mut disk = self.lock();
            match disk.reserving {
                Some(libc::EOPNOTSUPP) => return Err(io::ErrorKind::Unsupported.into()),
                code => refused(code)?,
            }
            if disk
                .quota
                .is_some_and(|quota| used(&disk.dir) + length > quota)
            {
                return refused(Some(libc::EDQUOT));
            }
            disk.reserved.insert(length);
            file.set_len(length)
        }

        fn write(&self, file: &File, part: &[u8], position: u64) -> io::Result<()> {
            refused(self.lock().writing)?;
            SystemDisk.write(file, part, position)
        }

        fn sync(&self, _: &File) -> io::Result<()> {
            refused(self.lock().syncing)
        }
    }
}

#[cfg(test)]
mod tests {
    use tempfile::{TempDir, tempfile};

    use super::*;

    #[test]
    fn a_file_has_what_is_reserved_unless_the_file_system_cannot() {
        let file = tempfile().unwrap();
        match SystemDisk.reserve(&file, 1_000_000) {
            Ok(()) => assert_eq!(file.metadata().unwrap().len(), 1_000_000),
            Err(error) => assert_eq!(error.kind(), io::ErrorKind::Unsupported),
        }
        let error = SystemDisk.reserve(&file, i64::MAX as u64).unwrap_err();
        assert!(!is_no_room(&error));
    }

    #[test]
    fn what_is_free_is_asked_of_the_directory() {
        assert!(SystemDisk.free(Path::new("/proc")).is_ok());
        let dir = TempDir::new().unwrap();
        let capacity = SystemDisk.capacity(dir.path()).unwrap();
        assert!(SystemDisk.free(dir.path()).unwrap() <= capacity);
        let error = SystemDisk.free(Path::new("/not-there")).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::NotFound);
    }

    #[test]
    fn a_failure_counts_for_ten_seconds_and_not_when_it_is_still_to_come() {
        let time = Arc::new(Mutex::new(SystemTime::UNIX_EPOCH + 100 * PAUSE));
        let now = time.clone();
        let clock = Arc::new(move || *now.lock().unwrap());
        let room = Room::new(100, 0, clock, Arc::new(SystemDisk));
        let failed = *time.lock().unwrap();
        room.has_failed(&io::Error::other("a reason"), None);
        let second = Duration::from_secs(1);
        for (now, expected) in [
            (failed, true),
            (failed + PAUSE - second, true),
            (failed + PAUSE, false),
            (failed - second, false),
        ] {
            *time.lock().unwrap() = now;
            assert_eq!(room.is_paused(&room.lock()), expected);
        }
    }

    #[test]
    fn less_is_to_be_removed_until_something_is_stored() {
        let room = Room::from(100);
        let full = io::Error::from_raw_os_error(libc::ENOSPC);
        for (length, is_new) in [(Some(5), true), (Some(6), false), (None, false)] {
            let expected = length.map(|length| Shortage { length, is_new });
            room.has_failed(&full, length);
            assert_eq!(room.take_shortage(&mut room.lock()), expected);
            assert_eq!(room.take_shortage(&mut room.lock()), None);
        }
        room.has_stored();
        room.has_failed(&full, Some(8));
        room.has_failed(&full, Some(7));
        let expected = Shortage {
            length: 8,
            is_new: true,
        };
        assert_eq!(room.take_shortage(&mut room.lock()), Some(expected));
    }

    #[test]
    fn a_full_disk_and_a_quota_that_is_used_up_are_a_lack_of_room() {
        for (code, expected) in [
            (libc::ENOSPC, true),
            (libc::EDQUOT, true),
            (libc::EIO, false),
            (libc::EFBIG, false),
        ] {
            let error = io::Error::from_raw_os_error(code);
            assert_eq!(is_of_a_full_disk(&error), expected, "{error}");
        }
    }

    #[test]
    fn a_file_takes_what_is_reserved_or_written_until_it_is_dropped() {
        let room = Arc::new(Room::from(100));
        let writing = || room.writing.load(Ordering::Relaxed);
        let mut reserved = Taken::new(room.clone(), 60);
        let mut grows = Taken::new(room.clone(), 0);
        reserved.reaches(50);
        assert_eq!(writing(), 60);
        reserved.reaches(70);
        grows.reaches(10);
        grows.reaches(30);
        assert_eq!(writing(), 100);
        assert!(!room.is_exceeded(10));
        assert!(room.is_exceeded(11));
        let rest = reserved.take();
        drop(reserved);
        assert_eq!(writing(), 100);
        drop((rest, grows));
        assert_eq!(writing(), 0);
    }
}
