//! What is stored, in memory.

use std::{
    cmp::Reverse,
    collections::{BinaryHeap, HashMap},
    mem,
    sync::{
        Arc, Mutex, MutexGuard, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard, Weak,
        atomic::{AtomicI64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use crate::{
    Clock,
    policy::{MAX_VARIANTS, Names, ObjectState, Times},
    trouble::Trouble,
};

/// What is known of an object without reading its file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Object {
    /// The size of its file in bytes.
    pub size: u64,
    /// The index holds the time of a failure as it does that of a use.
    pub state: ObjectState,
    /// When it was last used. The index holds the years 1678 to 2261, and
    /// counts a time outside them as the nearest that it holds.
    pub last_used: SystemTime,
    /// That of the route of the last request for it, or `None` when no route
    /// takes its key.
    pub eviction_order: Option<i32>,
}

/// Which file, which head and which body an object has. All these numbers are
/// different, so that an object that has changed is known by them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Version {
    /// Another one whenever the object has got another file.
    pub file: u64,
    /// Another one whenever the object has got another head without a new body.
    pub head: u64,
    /// That of the body that the origin sent. A copy of the object keeps it.
    pub body: u64,
}

/// What everyone who has a file open holds, and the index as long as the file is
/// that of an object. A clone is of the same file.
#[derive(Clone, Default)]
pub struct Use(Arc<()>);

/// Which object of which key an object is, by ids. An id is 128 bits of the hash
/// of what an object is named by.
#[derive(Clone, Debug)]
pub struct Place {
    pub id: u128,
    /// The id that the object without names of its key has, whether that is there
    /// or not. For that object it is `id`.
    pub key: u128,
    /// Those of a variant. They are empty for an object without names.
    pub names: Names,
}

#[cfg(test)]
impl Place {
    /// That of the object without names that has this id.
    fn without_names(id: u128) -> Self {
        let names = Names::default();
        Self { id, key: id, names }
    }
}

/// The objects by their ids, the sum of their sizes, and which of them are the
/// variants of a key.
///
/// A key has either an object without names or variants by one list of names, and
/// no more than [`MAX_VARIANTS`].
pub struct Index {
    /// Says when a file was removed.
    clock: Clock,
    objects: RwLock<Objects>,
    /// The objects whose turn may have come to be before the one that they
    /// have in the queue, since that was last asked. `None` while there is no
    /// queue.
    moved_up: Mutex<Option<Vec<u128>>>,
}

/// A file that has no name any more and was open when it lost that.
struct Leaving {
    file: Weak<()>,
    size: u64,
    since: SystemTime,
}

impl Leaving {
    fn is_open(&self) -> bool {
        self.file.strong_count() > 0
    }
}

#[derive(Default)]
struct Objects {
    entries: HashMap<u128, Entry>,
    /// By the key of their [`Place`]. Only keys that have variants are here.
    variants: HashMap<u128, Variants>,
    size: u64,
    leaving: Vec<Leaving>,
    /// The last number that a file, a head or a body got.
    last_number: u64,
}

/// The variants of a key, of which there is at least one.
struct Variants {
    names: Names,
    ids: Vec<u128>,
}

impl Objects {
    /// `file` is the last use of the file but for those of who has it open.
    fn leaves(&mut self, file: &Use, size: u64, clock: &Clock) {
        self.leaving.retain(Leaving::is_open);
        if Arc::strong_count(&file.0) > 1 {
            self.leaving.push(Leaving {
                file: Arc::downgrade(&file.0),
                size,
                since: clock(),
            });
        }
    }

    fn next_number(&mut self) -> u64 {
        self.last_number += 1;
        self.last_number
    }

    /// The objects that cannot stay next to one with this place: all that its key
    /// has by another list of names, or by none where this one has names, and
    /// those of its other variants that are too many, which are the ones that
    /// were used longest ago.
    fn displaced_by(&self, place: &Place) -> Vec<u128> {
        let variants = self.variants.get(&place.key);
        if let Some(variants) = variants
            && variants.names == place.names
        {
            let last_used = |id: &u128| {
                let entry = self.entries.get(id);
                entry.map(|entry| entry.last_used.load(Ordering::Relaxed))
            };
            let mut others = variants.ids.clone();
            others.retain(|id| *id != place.id);
            others.sort_by_key(last_used);
            others.truncate((others.len() + 1).saturating_sub(MAX_VARIANTS));
            return others;
        }
        let mut all = self.of_key(place.key);
        all.retain(|id| *id != place.id);
        all
    }

    fn of_key(&self, key: u128) -> Vec<u128> {
        let variants = self.variants.get(&key);
        let mut all = variants.map_or_else(Vec::new, |variants| variants.ids.clone());
        if self.entries.contains_key(&key) {
            all.push(key);
        }
        all
    }

    fn remove(&mut self, id: u128, clock: &Clock) {
        let Some(removed) = self.entries.remove(&id) else {
            return;
        };
        self.size -= removed.size;
        self.leaves(&removed.in_use, removed.size, clock);
        if let Some(variants) = self.variants.get_mut(&removed.key) {
            variants.ids.retain(|other| *other != id);
            if variants.ids.is_empty() {
                self.variants.remove(&removed.key);
            }
        }
    }
}

/// The time of the last failure where there was none.
const NEVER: i64 = i64::MIN;

/// The `eviction_order` where there is no route. It is below every other.
const NO_ROUTE: i64 = i64::MIN;

struct Entry {
    /// That of its [`Place`].
    key: u128,
    size: u64,
    in_use: Use,
    version: Version,
    times: Times,
    /// In nanoseconds from 1970, or `NEVER`.
    failed: AtomicI64,
    /// How the last fetch failed, where the log has a word for it.
    trouble: Mutex<Option<Trouble>>,
    /// In nanoseconds from 1970.
    last_used: AtomicI64,
    /// An `i32`, or `NO_ROUTE`.
    eviction_order: AtomicI64,
}

impl Entry {
    fn object(&self) -> Object {
        let failed = self.failed.load(Ordering::Relaxed);
        Object {
            size: self.size,
            state: ObjectState {
                times: self.times,
                failed: (failed != NEVER).then(|| time(failed)),
            },
            last_used: time(self.last_used.load(Ordering::Relaxed)),
            eviction_order: self.eviction_order.load(Ordering::Relaxed).try_into().ok(),
        }
    }

    fn rank(&self, id: u128, now: SystemTime) -> Rank {
        Rank {
            is_kept: self.times.keep > now,
            eviction_order: self.eviction_order.load(Ordering::Relaxed),
            last_used: self.last_used.load(Ordering::Relaxed),
            id,
        }
    }
}

#[cfg(test)]
impl Default for Index {
    fn default() -> Self {
        Self::new(Arc::new(SystemTime::now))
    }
}

impl Index {
    pub fn new(clock: Clock) -> Self {
        Self {
            clock,
            objects: RwLock::default(),
            moved_up: Mutex::default(),
        }
    }

    pub fn get(&self, id: u128) -> Option<Object> {
        let objects = self.read();
        objects.entries.get(&id).map(Entry::object)
    }

    /// The numbers of the object that `id` has.
    pub fn version(&self, id: u128) -> Option<Version> {
        self.read().entries.get(&id).map(|entry| entry.version)
    }

    /// The same with the use of its file, which whoever opens that is to hold.
    pub fn version_and_use(&self, id: u128) -> Option<(Version, Use)> {
        let objects = self.read();
        let entry = objects.entries.get(&id)?;
        Some((entry.version, entry.in_use.clone()))
    }

    /// The list of names that a key has its variants by, which is empty where it
    /// has none. `key` is that of a [`Place`].
    pub fn names(&self, key: u128) -> Names {
        let objects = self.read();
        let variants = objects.variants.get(&key);
        variants.map_or_else(Names::default, |variants| variants.names.clone())
    }

    /// The ids of all objects that a key has. `key` is that of a [`Place`].
    pub fn of_key(&self, key: u128) -> Vec<u128> {
        self.read().of_key(key)
    }

    /// Adds an object without names, in place of the one that `id` has.
    #[cfg(test)]
    pub fn insert(&self, id: u128, object: Object) {
        self.insert_with(&Place::without_names(id), &Use::default(), || object);
    }

    /// Adds the object that `object` gives, whose file is this one, in place of the
    /// one that has its id, and forgets, at the same moment, what the key cannot have
    /// next to it: all that it has by another list of names, or by none where this
    /// object has names, and the variant that was used longest ago of the others when
    /// there would be more than [`MAX_VARIANTS`]. It gives the ids of those, whose
    /// files are to be removed.
    ///
    /// No use is marked while `object` is called. So it sees what was written
    /// before a use was marked, or that use is marked on the new object.
    pub fn insert_with(
        &self,
        place: &Place,
        file: &Use,
        object: impl FnOnce() -> Object,
    ) -> Vec<u128> {
        let id = place.id;
        let mut objects = self.write();
        let version = Version {
            file: objects.next_number(),
            head: objects.next_number(),
            body: objects.next_number(),
        };
        let object = object();
        let displaced = objects.displaced_by(place);
        for id in &displaced {
            objects.remove(*id, &self.clock);
        }
        let entry = Entry {
            key: place.key,
            size: object.size,
            in_use: file.clone(),
            version,
            times: object.state.times,
            failed: object.state.failed.map_or(NEVER, failure).into(),
            trouble: Mutex::default(),
            last_used: nanoseconds(object.last_used).into(),
            eviction_order: object.eviction_order.map_or(NO_ROUTE, i64::from).into(),
        };
        objects.size += object.size;
        if let Some(replaced) = objects.entries.insert(id, entry) {
            objects.size -= replaced.size;
            objects.leaves(&replaced.in_use, replaced.size, &self.clock);
        }
        if !place.names.is_empty() {
            let variants = objects.variants.entry(place.key);
            let variants = variants.or_insert_with(|| Variants {
                names: place.names.clone(),
                ids: Vec::new(),
            });
            if !variants.ids.contains(&id) {
                variants.ids.push(id);
            }
        }
        self.move_up(id);
        displaced
    }

    /// Gives the object that `id` has, if it has one, another file of `size`
    /// bytes. Everything else that is known of the object stays.
    pub fn resize(&self, id: u128, file: &Use, size: u64) {
        let mut objects = self.write();
        let number = objects.next_number();
        if let Some(entry) = objects.entries.get_mut(&id) {
            let replaced = mem::replace(&mut entry.size, size);
            let old_file = mem::replace(&mut entry.in_use, file.clone());
            entry.version.file = number;
            objects.size = objects.size - replaced + size;
            objects.leaves(&old_file, replaced, &self.clock);
        }
    }

    /// Notes that a file of `size` bytes is removed that no object has. `file` is a
    /// use of its own next to those of who has it open.
    pub fn leaves(&self, file: &Use, size: u64) {
        self.write().leaves(file, size, &self.clock);
    }

    /// The sum of the sizes of the files that are still open and were removed at a
    /// time that `is_recent`. The disk has their room again when they are closed.
    pub fn leaving(&self, is_recent: impl Fn(SystemTime) -> bool) -> u64 {
        let objects = self.read();
        let open = objects.leaving.iter().filter(|file| file.is_open());
        let coming = open.filter(|file| is_recent(file.since));
        coming.map(|file| file.size).sum()
    }

    /// Gives the object that `id` has, if it has one, another head, which has these
    /// times. It counts as last used at `now`, or later where it was, by a request
    /// whose route has the `eviction_order` that the function of that name gives,
    /// and no fetch for it has failed. No use is marked while that is called. Its
    /// file and its body stay.
    pub fn refresh(
        &self,
        id: u128,
        times: Times,
        now: SystemTime,
        eviction_order: impl FnOnce() -> i32,
    ) {
        let mut objects = self.write();
        let head = objects.next_number();
        if let Some(entry) = objects.entries.get_mut(&id) {
            entry.version.head = head;
            entry.times = times;
            entry.failed = NEVER.into();
            entry.trouble = Mutex::default();
            entry
                .last_used
                .fetch_max(nanoseconds(now), Ordering::Relaxed);
            entry.eviction_order = i64::from(eviction_order()).into();
            self.move_up(id);
        }
    }

    /// Forgets the object that `id` has, if it has one.
    pub fn remove(&self, id: u128) {
        self.write().remove(id, &self.clock);
    }

    /// Marks the object that `id` has, if it has one, as used at `now` by a
    /// request whose route has this `eviction_order`. Any number of threads can
    /// do so at once, and next to a lookup.
    pub fn mark_used(&self, id: u128, now: SystemTime, eviction_order: i32) {
        if let Some(entry) = self.read().entries.get(&id) {
            let order = eviction_order.into();
            entry.last_used.store(nanoseconds(now), Ordering::Relaxed);
            // Nearly every use is by the same route as the last, and is to
            // wait for no other.
            if entry.eviction_order.load(Ordering::Relaxed) != order
                && entry.eviction_order.swap(order, Ordering::Relaxed) > order
            {
                self.move_up(id);
            }
        }
    }

    /// Marks the object that `id` has, if it has one: a fetch for it failed
    /// at `now`, for `trouble` where the log has a word for it. Like a use, that
    /// can be marked next to a lookup.
    pub fn mark_failed(&self, id: u128, now: SystemTime, trouble: Option<Trouble>) {
        if let Some(entry) = self.read().entries.get(&id) {
            entry.failed.store(failure(now), Ordering::Relaxed);
            *entry.trouble.lock().unwrap_or_else(PoisonError::into_inner) = trouble;
        }
    }

    /// For what the last fetch for the object that `id` has failed, as it was
    /// [marked](Self::mark_failed).
    pub fn trouble(&self, id: u128) -> Option<Trouble> {
        let objects = self.read();
        let trouble = &objects.entries.get(&id)?.trouble;
        *trouble.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// How many objects there are, and the sum of their sizes.
    pub fn count_and_size(&self) -> (usize, u64) {
        let objects = self.read();
        (objects.entries.len(), objects.size)
    }

    /// The sum of the sizes of all objects.
    pub fn size(&self) -> u64 {
        self.read().size
    }

    /// The objects that are there, with what decides which of them is to go
    /// first when room is needed at `now`.
    ///
    /// It reads the whole index. A lookup does not wait for it, unless a
    /// change to the index does: whoever calls this holds those back. What
    /// the last call gave has to be dropped before.
    pub fn ranks(&self, now: SystemTime) -> Ranks<'_> {
        let objects = self.read();
        // Before the entries are read, so that no change is missed.
        *self.moved_up() = Some(Vec::new());
        let entries = objects.entries.iter();
        let ranks = entries.map(|(&id, entry)| Reverse(entry.rank(id, now)));
        Ranks {
            ranks: ranks.collect(),
            now,
            following: Following(self),
        }
    }

    /// Has the queue, if there is one, look at an object again.
    fn move_up(&self, id: u128) {
        if let Some(moved_up) = &mut *self.moved_up() {
            moved_up.push(id);
        }
    }

    fn moved_up(&self) -> MutexGuard<'_, Option<Vec<u128>>> {
        self.moved_up.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether nobody can look anything up now.
    #[cfg(test)]
    pub fn is_locked(&self) -> bool {
        matches!(
            self.objects.try_read(),
            Err(std::sync::TryLockError::WouldBlock)
        )
    }

    fn read(&self) -> RwLockReadGuard<'_, Objects> {
        self.objects.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn write(&self) -> RwLockWriteGuard<'_, Objects> {
        self.objects.write().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The time of a failure in nanoseconds, which is not `NEVER`.
fn failure(time: SystemTime) -> i64 {
    nanoseconds(time).max(NEVER + 1)
}

/// An index that says which objects move up in the queue until this is dropped.
struct Following<'a>(&'a Index);

impl Drop for Following<'_> {
    fn drop(&mut self) {
        *self.0.moved_up() = None;
    }
}

/// The objects of an index at one moment, in no order.
pub struct Ranks<'a> {
    ranks: Vec<Reverse<Rank>>,
    now: SystemTime,
    following: Following<'a>,
}

impl<'a> Ranks<'a> {
    /// Puts the objects in the order in which they are to be removed: first
    /// those past their keep time, then those that no route takes, then those
    /// with the lowest `eviction_order`, and among these the ones that were used
    /// longest ago.
    pub fn queue(self) -> Queue<'a> {
        Queue {
            ranks: self.ranks.into(),
            now: self.now,
            following: self.following,
        }
    }
}

/// The objects of an index in the order in which they are to be removed.
pub struct Queue<'a> {
    /// Has each object at the turn that it has now or an earlier one, but for
    /// those that have moved up, and for one that a use has given an earlier
    /// time.
    ranks: BinaryHeap<Reverse<Rank>>,
    now: SystemTime,
    following: Following<'a>,
}

impl Queue<'_> {
    /// Takes the object that is the next to go, with its id and its size. An
    /// object that was used, stored or replaced since the queue was made has
    /// the turn that it has now, and one that was removed has none. Only one
    /// that a use has given an earlier time, and no other number, may keep its
    /// later turn. One that was given and is still there may be given again
    /// when it was used or replaced.
    pub fn pop(&mut self) -> Option<(u128, u64)> {
        let index = self.following.0;
        let moved_up = index.moved_up().as_mut().map(mem::take);
        {
            let objects = index.read();
            for id in moved_up.into_iter().flatten() {
                if let Some(entry) = objects.entries.get(&id) {
                    self.ranks.push(Reverse(entry.rank(id, self.now)));
                }
            }
        }
        while let Some(Reverse(rank)) = self.ranks.pop() {
            let objects = index.read();
            let Some(entry) = objects.entries.get(&rank.id) else {
                continue;
            };
            let current = entry.rank(rank.id, self.now);
            if current == rank {
                return Some((rank.id, entry.size));
            }
            self.ranks.push(Reverse(current));
        }
        None
    }
}

/// When it is the turn of an object to go: the least is the first.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct Rank {
    is_kept: bool,
    eviction_order: i64,
    last_used: i64,
    id: u128,
}

fn nanoseconds(time: SystemTime) -> i64 {
    match time.duration_since(UNIX_EPOCH) {
        Ok(after) => i64::try_from(after.as_nanos()).unwrap_or(i64::MAX),
        Err(error) => i64::try_from(error.duration().as_nanos()).map_or(i64::MIN, |before| -before),
    }
}

fn time(nanoseconds: i64) -> SystemTime {
    let distance = Duration::from_nanos(nanoseconds.unsigned_abs());
    if nanoseconds < 0 {
        UNIX_EPOCH - distance
    } else {
        UNIX_EPOCH + distance
    }
}

#[cfg(test)]
mod tests {
    use std::{iter, sync::mpsc, thread};

    use hyper::{
        HeaderMap,
        header::{self, HeaderValue},
    };

    use super::*;

    /// An object that was last used `seconds` after 1970.
    fn object(size: u64, seconds: u64) -> Object {
        let last_used = UNIX_EPOCH + Duration::from_secs(seconds);
        Object {
            size,
            state: ObjectState {
                times: Times {
                    born: last_used,
                    fresh: last_used + Duration::from_secs(1),
                    while_revalidate: last_used + Duration::from_secs(2),
                    if_error: last_used + Duration::from_secs(3),
                    keep: last_used + Duration::from_secs(4),
                },
                failed: None,
            },
            last_used,
            eviction_order: Some(0),
        }
    }

    #[test]
    fn an_object_is_found_until_it_is_replaced_or_removed() {
        let index = Index::default();
        assert_eq!(index.get(1), None);
        index.insert(1, object(10, 100));
        index.insert(2, object(20, 200));
        assert_eq!(index.get(1), Some(object(10, 100)));
        assert_eq!(index.get(2), Some(object(20, 200)));
        index.insert(1, object(30, 300));
        assert_eq!(index.get(1), Some(object(30, 300)));
        index.remove(1);
        assert_eq!(index.get(1), None);
        assert_eq!(index.get(2), Some(object(20, 200)));
    }

    #[test]
    fn no_use_is_marked_while_an_object_is_made() {
        let index = Index::default();
        index.insert_with(&Place::without_names(1), &Use::default(), || {
            assert!(index.is_locked());
            object(10, 100)
        });
        assert_eq!(index.get(1), Some(object(10, 100)));
    }

    #[test]
    fn the_size_is_the_sum_of_what_is_there() {
        let index = Index::default();
        assert_eq!(index.size(), 0);
        index.insert(1, object(10, 0));
        index.insert(2, object(200, 0));
        assert_eq!(index.size(), 210);
        index.insert(1, object(3000, 0));
        assert_eq!(index.size(), 3200, "after a replacement by a larger one");
        index.insert(1, object(4, 0));
        assert_eq!(index.size(), 204, "after a replacement by a smaller one");
        index.remove(2);
        assert_eq!(index.size(), 4);
        index.remove(2);
        assert_eq!(index.size(), 4, "after a removal of nothing");
        index.remove(1);
        assert_eq!(index.size(), 0);
    }

    #[test]
    fn an_object_with_another_file_changes_its_size_alone() {
        let index = Index::default();
        index.insert(1, object(10, 100));
        index.insert(2, object(20, 200));
        index.mark_used(1, UNIX_EPOCH, -7);
        index.mark_failed(1, UNIX_EPOCH, None);
        let before = index.get(1).unwrap();
        for size in [3000, 4] {
            index.resize(1, &Use::default(), size);
            assert_eq!(index.get(1), Some(Object { size, ..before }));
            assert_eq!(index.size(), size + 20);
        }
        index.resize(3, &Use::default(), 5);
        assert_eq!(index.get(3), None);
        assert_eq!(index.get(2), Some(object(20, 200)));
        assert_eq!(index.size(), 24);
    }

    #[test]
    fn each_change_of_an_object_gives_it_another_number_for_what_is_new() {
        let index = Index::default();
        assert_eq!(index.version(1), None);
        index.insert(1, object(10, 100));
        index.insert(2, object(10, 100));
        let of_other = index.version(2).unwrap();
        let numbers = |of: Version| [of.file, of.head, of.body];
        let mut last = numbers(index.version(1).unwrap());
        let mut seen = [last, numbers(of_other)].concat();
        let times = object(10, 100).state.times;
        type Change<'a> = &'a dyn Fn();
        let changes: [(Change, [bool; 3]); 6] = [
            (&|| index.insert(1, object(10, 100)), [true; 3]),
            (
                &|| index.resize(1, &Use::default(), 20),
                [true, false, false],
            ),
            (
                &|| index.refresh(1, times, UNIX_EPOCH, || 0),
                [false, true, false],
            ),
            (&|| index.mark_used(1, UNIX_EPOCH, 1), [false; 3]),
            (&|| index.mark_failed(1, UNIX_EPOCH, None), [false; 3]),
            (
                &|| {
                    index.remove(1);
                    assert_eq!(index.version(1), None);
                    index.insert(1, object(10, 100));
                },
                [true; 3],
            ),
        ];
        for (at, (change, is_new)) in changes.into_iter().enumerate() {
            change();
            let now = numbers(index.version(1).unwrap());
            for place in 0..3 {
                assert_eq!(now[place] != last[place], is_new[place], "{at}, {place}");
                if is_new[place] {
                    assert!(!seen.contains(&now[place]), "{at}, {place}");
                    seen.push(now[place]);
                }
            }
            last = now;
        }
        assert_eq!(index.version(2), Some(of_other));
    }

    #[test]
    fn an_object_that_is_refreshed_has_its_times_and_the_turn_that_these_give() {
        let index = Index::default();
        index.insert(1, object(10, 100));
        index.insert(2, object(20, 200));
        index.mark_failed(2, UNIX_EPOCH, None);
        let ranks = index.ranks(UNIX_EPOCH);
        let mut queue = ranks.queue();
        // One that is past its keep time goes first.
        let times = Times {
            keep: UNIX_EPOCH,
            ..object(20, 200).state.times
        };
        let now = UNIX_EPOCH + Duration::from_secs(300);
        index.refresh(2, times, now, || 7);
        let expected = Object {
            size: 20,
            state: ObjectState {
                times,
                failed: None,
            },
            last_used: now,
            eviction_order: Some(7),
        };
        assert_eq!(index.get(2), Some(expected));
        assert_eq!(index.get(1), Some(object(10, 100)));
        assert_eq!(queue.pop(), Some((2, 20)));
        // A use after the time at which the refresh began stays the last.
        index.mark_used(2, now + Duration::from_secs(1), 7);
        index.refresh(2, times, now, || 7);
        let last_used = now + Duration::from_secs(1);
        assert_eq!(index.get(2).unwrap().last_used, last_used);
        index.refresh(3, times, now, || 7);
        assert_eq!(index.get(3), None);
        assert_eq!(index.size(), 30);
    }

    /// The list of names that `Vary` gives with this value.
    fn names(vary: &'static str) -> Names {
        let headers = HeaderMap::from_iter([(header::VARY, HeaderValue::from_static(vary))]);
        Names::of_vary(&headers).unwrap()
    }

    /// The place of a variant by the list that `Vary` gives with this value.
    fn place(id: u128, key: u128, vary: &'static str) -> Place {
        let names = names(vary);
        Place { id, key, names }
    }

    fn sorted(mut ids: Vec<u128>) -> Vec<u128> {
        ids.sort_unstable();
        ids
    }

    #[test]
    fn a_key_has_an_object_without_names_or_variants_by_one_list() {
        let index = Index::default();
        let others = [Place::without_names(200), place(301, 300, "cookie")];
        for other in &others {
            index.insert_with(other, &Use::default(), || object(1000, 1));
        }
        let of_100 = |id| place(id, 100, "cookie");
        for (place, displaced, left) in [
            (Place::without_names(100), vec![], vec![100]),
            (Place::without_names(100), vec![], vec![100]),
            (of_100(101), vec![100], vec![101]),
            (of_100(102), vec![], vec![101, 102]),
            (of_100(101), vec![], vec![101, 102]),
            (place(103, 100, "cookie, origin"), vec![101, 102], vec![103]),
            (place(104, 100, "origin"), vec![103], vec![104]),
            (place(105, 100, "Origin, Host"), vec![], vec![104, 105]),
            (Place::without_names(100), vec![104, 105], vec![100]),
        ] {
            let gone = index.insert_with(&place, &Use::default(), || object(10, 100));
            assert_eq!(sorted(gone), displaced, "{place:?}");
            assert_eq!(sorted(index.of_key(100)), left, "{place:?}");
            assert_eq!(index.names(100), place.names);
            assert_eq!(index.size(), 2000 + 10 * left.len() as u64);
            for id in 100..=105 {
                assert_eq!(index.get(id).is_some(), left.contains(&id));
            }
        }
        for other in others {
            assert_eq!(index.of_key(other.key), [other.id]);
            assert_eq!(index.names(other.key), other.names);
        }
        assert_eq!(index.of_key(400), []);
        assert!(index.names(400).is_empty());
    }

    #[test]
    fn a_key_whose_variants_are_all_removed_has_no_names() {
        let index = Index::default();
        for id in 101..=103 {
            index.insert_with(&place(id, 100, "cookie"), &Use::default(), || {
                object(10, 100)
            });
        }
        index.remove(100);
        index.remove(104);
        for (id, left) in [(102, vec![101, 103]), (101, vec![103]), (103, vec![])] {
            assert_eq!(index.names(100), names("cookie"));
            index.remove(id);
            index.remove(id);
            assert_eq!(sorted(index.of_key(100)), left);
            assert_eq!(index.size(), 10 * left.len() as u64);
        }
        assert!(index.names(100).is_empty());
        assert!(index.read().variants.is_empty(), "nothing is kept of a key");
        let origin = place(104, 100, "origin");
        assert_eq!(
            index.insert_with(&origin, &Use::default(), || object(10, 100)),
            []
        );
        assert_eq!(index.names(100), origin.names);
    }

    #[test]
    fn a_key_has_no_more_variants_than_the_bound() {
        let index = Index::default();
        let most = MAX_VARIANTS as u128;
        let insert = |id, seconds| {
            index.insert_with(&place(id, 100, "cookie"), &Use::default(), || {
                object(10, seconds)
            })
        };
        index.insert_with(&place(1, 0, "cookie"), &Use::default(), || object(10, 0));
        for id in 0..most {
            assert_eq!(insert(200 + id, 1000 - id as u64), []);
        }
        // One that is there takes no more room, and counts as used now.
        assert_eq!(insert(200 + most - 1, 2000), []);
        let later = UNIX_EPOCH + Duration::from_secs(2000);
        index.mark_used(200 + most - 2, later, -9);
        assert_eq!(index.of_key(100).len(), MAX_VARIANTS);
        assert_eq!(insert(300, 1), [200 + most - 3]);
        assert_eq!(insert(301, 3000), [300]);
        assert_eq!(insert(302, 3000), [200 + most - 4]);
        assert_eq!(index.of_key(100).len(), MAX_VARIANTS);
        assert_eq!(index.of_key(0), [1]);
    }

    #[test]
    fn a_use_is_marked_on_one_object() {
        let index = Index::default();
        index.insert(1, object(10, 100));
        index.insert(2, object(20, 200));
        for now in [
            UNIX_EPOCH + Duration::new(1_800_000_000, 123_456_789),
            UNIX_EPOCH - Duration::new(1, 1),
        ] {
            index.mark_used(1, now, -7);
            let used = Object {
                last_used: now,
                eviction_order: Some(-7),
                ..object(10, 100)
            };
            assert_eq!(index.get(1), Some(used));
        }
        assert_eq!(index.get(2), Some(object(20, 200)));
        index.mark_used(3, UNIX_EPOCH, 0);
        assert_eq!(index.get(3), None);
        assert_eq!(index.size(), 30);
    }

    #[test]
    fn a_failure_is_marked_on_one_object_until_that_is_replaced() {
        let index = Index::default();
        index.insert(1, object(10, 100));
        index.insert(2, object(20, 200));
        for seconds in [300, 400] {
            let now = UNIX_EPOCH + Duration::from_secs(seconds);
            index.mark_failed(1, now, None);
            assert_eq!(index.get(1).unwrap().state.failed, Some(now));
        }
        assert_eq!(index.get(2), Some(object(20, 200)));
        index.insert(1, object(10, 100));
        assert_eq!(index.get(1), Some(object(10, 100)));
        index.mark_failed(3, UNIX_EPOCH, None);
        assert_eq!(index.get(3), None);
    }

    #[test]
    fn a_use_and_a_failure_are_marked_while_others_read() {
        let index = &Index::default();
        index.insert(1, object(10, 100));
        thread::scope(|scope| {
            let reading = index.read();
            let (done, is_done) = mpsc::channel();
            scope.spawn(move || {
                index.mark_used(1, UNIX_EPOCH, 0);
                index.mark_failed(1, UNIX_EPOCH, None);
                done.send(())
            });
            let marked = is_done.recv_timeout(Duration::from_secs(10));
            drop(reading);
            marked.expect("the mark does not wait for the one that reads");
        });
        let object = index.get(1).unwrap();
        assert_eq!(object.last_used, UNIX_EPOCH);
        assert_eq!(object.state.failed, Some(UNIX_EPOCH));
    }

    #[test]
    fn a_use_that_changes_no_number_does_not_wait_for_a_queue() {
        let index = &Index::default();
        index.insert(1, object(10, 100));
        let ranks = index.ranks(UNIX_EPOCH);
        thread::scope(|scope| {
            let moved_up = index.moved_up();
            let (done, is_done) = mpsc::channel();
            scope.spawn(move || {
                index.mark_used(1, UNIX_EPOCH, 0);
                done.send(())
            });
            let marked = is_done.recv_timeout(Duration::from_secs(10));
            drop(moved_up);
            marked.expect("the mark does not wait for the list of a queue");
        });
        drop(ranks);
        assert_eq!(index.get(1).unwrap().last_used, UNIX_EPOCH);
    }

    #[test]
    fn a_use_beyond_what_the_index_holds_counts_as_the_nearest() {
        let index = Index::default();
        index.insert(1, object(10, 100));
        let far = Duration::from_secs(1 << 40);
        let limit = Duration::from_nanos(1 << 63);
        index.mark_used(1, UNIX_EPOCH + far, 0);
        let nearest = UNIX_EPOCH + (limit - Duration::from_nanos(1));
        assert_eq!(index.get(1).unwrap().last_used, nearest);
        index.mark_used(1, UNIX_EPOCH - far, 0);
        assert_eq!(index.get(1).unwrap().last_used, UNIX_EPOCH - limit);
        index.mark_failed(1, UNIX_EPOCH - far, None);
        let nearest = UNIX_EPOCH - (limit - Duration::from_nanos(1));
        assert_eq!(index.get(1).unwrap().state.failed, Some(nearest));
    }

    /// The ids of the objects, in the order in which they go at `now`.
    fn order(index: &Index, now: SystemTime) -> Vec<u128> {
        let mut queue = index.ranks(now).queue();
        iter::from_fn(|| queue.pop()).map(|(id, _)| id).collect()
    }

    #[test]
    fn those_past_their_keep_time_go_first_and_then_those_used_longest_ago() {
        let now = UNIX_EPOCH + Duration::from_secs(1000);
        let index = Index::default();
        for (id, used, keep) in [
            (1, 900, 1001),
            (2, 100, 5000),
            (3, 999, 1000),
            (4, 500, 2000),
            (5, 950, 10),
        ] {
            let mut object = object(10, used);
            object.state.times.keep = UNIX_EPOCH + Duration::from_secs(keep);
            index.insert(id, object);
        }
        assert_eq!(order(&index, now), [5, 3, 2, 4, 1]);
        index.mark_used(2, now, 0);
        assert_eq!(order(&index, now), [5, 3, 4, 1, 2]);
        assert_eq!(index.size(), 50, "a queue removes nothing");
    }

    #[test]
    fn those_of_no_route_and_of_the_lowest_number_go_before_one_used_longer_ago() {
        let now = UNIX_EPOCH + Duration::from_secs(1000);
        let index = Index::default();
        for (id, order, used, keep) in [
            (1, Some(i32::MAX), 100, 5000),
            (2, Some(0), 900, 5000),
            (3, Some(0), 200, 5000),
            (4, Some(-1), 910, 5000),
            (5, Some(i32::MIN), 920, 5000),
            (6, None, 930, 5000),
            (7, Some(i32::MAX), 940, 1000),
        ] {
            let mut object = object(10, used);
            object.eviction_order = order;
            object.state.times.keep = UNIX_EPOCH + Duration::from_secs(keep);
            index.insert(id, object);
            assert_eq!(index.get(id), Some(object));
        }
        assert_eq!(order(&index, now), [7, 6, 5, 4, 3, 2, 1]);
        index.mark_used(6, now, 1);
        index.mark_used(1, now, -2);
        assert_eq!(order(&index, now), [7, 5, 1, 4, 3, 2, 6]);
    }

    /// Takes the next object of a queue and removes it.
    fn take(queue: &mut Queue, index: &Index) -> Option<u128> {
        let (id, size) = queue.pop()?;
        assert_eq!(index.get(id).unwrap().size, size);
        index.remove(id);
        Some(id)
    }

    #[test]
    fn a_queue_knows_what_has_changed_since_it_was_made() {
        let now = UNIX_EPOCH;
        let index = Index::default();
        for id in 1..=5 {
            index.insert(id, object(10, 100 * id as u64));
        }
        let mut queue = index.ranks(now).queue();
        assert_eq!(take(&mut queue, &index), Some(1));
        index.mark_used(2, UNIX_EPOCH + Duration::from_secs(450), 0);
        index.insert(3, object(30, 600));
        index.remove(4);
        index.insert(6, object(10, 550));
        let rest: Vec<_> = iter::from_fn(|| take(&mut queue, &index)).collect();
        assert_eq!(rest, [2, 5, 6, 3]);
    }

    #[test]
    fn an_object_that_is_stored_or_gets_another_number_takes_its_turn_in_the_queue() {
        let now = UNIX_EPOCH + Duration::from_secs(1000);
        let index = Index::default();
        let object = |order, used| {
            let mut object = object(10, used);
            object.eviction_order = Some(order);
            object.state.times.keep = UNIX_EPOCH + Duration::from_secs(5000);
            object
        };
        for (id, order, used) in [
            (1, 0, 100),
            (2, 0, 200),
            (3, 1, 300),
            (4, 1, 400),
            (5, 1, 500),
        ] {
            index.insert(id, object(order, used));
        }
        let ranks = index.ranks(now);
        index.mark_used(5, now, -1);
        let mut queue = ranks.queue();
        assert_eq!(take(&mut queue, &index), Some(5), "marked before the queue");
        assert_eq!(take(&mut queue, &index), Some(1));
        index.insert(6, object(-1, 900));
        assert_eq!(take(&mut queue, &index), Some(6), "stored");
        index.mark_used(4, now, -1);
        index.insert(3, object(-2, 900));
        index.mark_used(2, now, 2);
        let rest: Vec<_> = iter::from_fn(|| take(&mut queue, &index)).collect();
        assert_eq!(rest, [3, 4, 2], "replaced, lowered and raised");
    }

    #[test]
    fn nothing_is_kept_for_a_queue_when_there_is_none() {
        let index = Index::default();
        let change = |id| {
            index.insert(id, object(10, 100));
            index.mark_used(id, UNIX_EPOCH, -1);
        };
        let kept = || index.moved_up().as_ref().map(Vec::len);
        change(1);
        assert_eq!(kept(), None, "before the first");
        let ranks = index.ranks(UNIX_EPOCH);
        change(2);
        assert_eq!(kept(), Some(2));
        let mut queue = ranks.queue();
        assert!(queue.pop().is_some());
        assert_eq!(kept(), Some(0), "the queue has them");
        index.mark_used(1, UNIX_EPOCH, -1);
        index.mark_used(1, UNIX_EPOCH, 1);
        assert_eq!(kept(), Some(0), "after uses that move nothing up");
        drop(queue);
        change(3);
        assert_eq!(kept(), None, "after a queue");
        drop(index.ranks(UNIX_EPOCH));
        change(4);
        assert_eq!(kept(), None, "after ranks alone");
    }

    #[test]
    fn a_file_that_is_removed_counts_as_leaving_until_nobody_has_it() {
        let index = Index::default();
        let [removed, replaced, resized, unfinished] = [10, 20, 30, 40].map(|size| {
            let file = Use::default();
            if size < 40 {
                let place = Place::without_names(size.into());
                index.insert_with(&place, &file, || object(size, 1));
            }
            file
        });
        assert_eq!(index.leaving(|_| true), 0, "they have their names");
        index.remove(10);
        index.insert(20, object(5, 1));
        index.resize(30, &Use::default(), 5);
        index.leaves(&unfinished.clone(), 40);
        assert_eq!(index.leaving(|_| true), 100);
        index.remove(20);
        index.remove(30);
        assert_eq!(index.leaving(|_| true), 100, "nobody else has these");
        let reader = replaced.clone();
        drop((removed, replaced));
        assert_eq!(index.leaving(|_| true), 90);
        assert_eq!(index.leaving(|_| false), 0, "it was long ago");
        drop((reader, resized));
        assert_eq!(index.leaving(|_| true), 40);
        drop(unfinished);
        assert_eq!(index.leaving(|_| true), 0);
    }
}
