//! What is stored, in memory.

use std::{
    cmp::{self, Reverse},
    collections::{BinaryHeap, HashMap, binary_heap::PeekMut},
    mem,
    sync::{
        Arc, Mutex, MutexGuard, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard, Weak,
        atomic::{AtomicI64, AtomicU32, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use crate::{
    Clock,
    policy::{MAX_VARIANTS, Names, ObjectState, Times},
    quota::Quota,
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
    pub group: Option<QuotaGroup>,
}

/// The objects whose route names one quota, or none, as by default. An
/// [`Index`] gives each name of a quota a [group](Index::group) and no other name
/// the same one, also when its quotas change: so that of a request from before
/// is never that of another quota.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct QuotaGroup(u32);

impl QuotaGroup {
    /// The position of its quota in the index, if it has one.
    fn quota(self) -> Option<usize> {
        (self.0 as usize).checked_sub(1)
    }
}

/// A [`QuotaGroup`] that any number of threads can read and set at once.
#[derive(Default)]
pub struct AtomicQuotaGroup(AtomicU32);

impl AtomicQuotaGroup {
    pub fn load(&self) -> QuotaGroup {
        QuotaGroup(self.0.load(Ordering::Relaxed))
    }

    pub fn store(&self, group: QuotaGroup) {
        self.0.store(group.0, Ordering::Relaxed);
    }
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

/// The objects by their ids, the sum of their sizes, which of them are the
/// variants of a key, and which count to a quota.
///
/// A key has either an object without names or variants by one list of names, and
/// no more than [`MAX_VARIANTS`].
pub struct Index {
    /// Says when a file was removed.
    clock: Clock,
    objects: RwLock<Objects>,
    /// Locked only by one who has locked `objects` already or doesn't. The group
    /// of an object that is there changes only while both are.
    quotas: Mutex<Quotas>,
}

/// The quotas of which there is or was one, and what counts to each. The groups
/// have their positions.
#[derive(Default)]
struct Quotas {
    names: Vec<String>,
    limits: Limits,
    /// The sizes together of the objects that count to each.
    bytes: Vec<u64>,
    /// The objects that may have a place in the order since it was last asked that
    /// the queue doesn't know: in another class, or an earlier one in theirs.
    /// `None` while there is no queue.
    moved: Option<Vec<u128>>,
}

/// What each of the quotas may have. It is `None` for one that there is no more,
/// whose objects are in the remainder.
#[derive(Clone, Default)]
struct Limits(Vec<Option<Limit>>);

#[derive(Clone, Copy)]
struct Limit {
    size: u64,
    max_object: u64,
}

impl Limits {
    /// The position of the quota to which an object of a group counts that has this
    /// size, or `None` where it is in the remainder.
    fn counts_to(&self, group: Option<QuotaGroup>, size: u64) -> Option<usize> {
        let at = group?.quota()?;
        // A name may be newer than a copy of this.
        let limit = self.0.get(at).copied().flatten()?;
        (size <= limit.max_object).then_some(at)
    }

    /// The bounds that say what counts to each quota.
    fn max_objects(&self) -> impl Iterator<Item = Option<u64>> {
        self.0.iter().map(|limit| Some(limit.as_ref()?.max_object))
    }
}

impl Quotas {
    fn group(&mut self, name: &str) -> QuotaGroup {
        let at = self.names.iter().position(|known| known == name);
        let at = at.unwrap_or_else(|| {
            self.names.push(name.to_owned());
            self.limits.0.push(None);
            self.bytes.push(0);
            self.names.len() - 1
        });
        QuotaGroup(u32::try_from(at + 1).expect("nobody writes so many quotas"))
    }

    fn add(&mut self, group: Option<QuotaGroup>, size: u64) {
        if let Some(at) = self.limits.counts_to(group, size) {
            self.bytes[at] += size;
        }
    }

    fn subtract(&mut self, group: Option<QuotaGroup>, size: u64) {
        if let Some(at) = self.limits.counts_to(group, size) {
            self.bytes[at] -= size;
        }
    }

    /// Gives an object that is there another group.
    fn move_to(&mut self, group: QuotaGroup, entry: &Entry) {
        self.subtract(entry.group(), entry.size);
        entry.group.store(group.0, Ordering::Relaxed);
        self.add(Some(group), entry.size);
    }

    /// Has the queue, if there is one, look at an object again.
    fn has_moved(&mut self, id: u128) {
        if let Some(moved) = &mut self.moved {
            moved.push(id);
        }
    }

    /// Whether what counts to a quota is larger than that.
    fn is_passed(&self, at: usize) -> bool {
        self.limits.0[at].is_some_and(|limit| self.bytes[at] > limit.size)
    }

    /// Which of two quotas is fuller in proportion to its size.
    fn compare_fullness(&self, one: usize, other: usize) -> cmp::Ordering {
        let size = |at: usize| u128::from(self.limits.0[at].map_or(0, |limit| limit.size));
        let bytes = |at: usize| u128::from(self.bytes[at]);
        (bytes(one) * size(other)).cmp(&(bytes(other) * size(one)))
    }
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

    fn remove(&mut self, id: u128, quotas: &mut Quotas, clock: &Clock) {
        let Some(removed) = self.entries.remove(&id) else {
            return;
        };
        self.size -= removed.size;
        quotas.subtract(removed.group(), removed.size);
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

/// The number in place of that of a group where there is no route.
const NO_ROUTE: u32 = u32::MAX;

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
    /// The number of a [`QuotaGroup`], or `NO_ROUTE`.
    group: AtomicU32,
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
            group: self.group(),
        }
    }

    fn group(&self) -> Option<QuotaGroup> {
        let number = self.group.load(Ordering::Relaxed);
        (number != NO_ROUTE).then_some(QuotaGroup(number))
    }

    fn turn(&self, id: u128, limits: &Limits, now: SystemTime) -> (Class, Rank) {
        let group = self.group();
        let class = if self.times.keep <= now {
            Class::PastKeepTime
        } else if group.is_none() {
            Class::WithoutRoute
        } else {
            let quota = limits.counts_to(group, self.size);
            quota.map_or(Class::Remainder, Class::Quota)
        };
        let last_used = self.last_used.load(Ordering::Relaxed);
        (class, Rank { last_used, id })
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
            quotas: Mutex::default(),
        }
    }

    /// The group of the objects whose route names this quota, whether there is such
    /// a quota or not, or of those whose route names none.
    pub fn group(&self, quota: Option<&str>) -> QuotaGroup {
        quota.map_or_else(QuotaGroup::default, |name| self.quotas().group(name))
    }

    /// Has these quotas from now on, and no others. Each object stays in its group,
    /// and counts to the quota of that name if there is one.
    ///
    /// Where that changes what counts to one, this reads the whole index. A lookup
    /// does not wait for it, unless a change to the index does. A use that changes
    /// the group of an object waits for it.
    pub fn set_quotas(&self, quotas: &[Quota]) {
        let objects = self.read();
        let mut state = self.quotas();
        let groups: Vec<_> = quotas
            .iter()
            .map(|quota| state.group(&quota.name))
            .collect();
        let mut limits = Limits(vec![None; state.names.len()]);
        for (group, quota) in groups.iter().zip(quotas) {
            limits.0[group.0 as usize - 1] = Some(Limit {
                size: quota.size,
                max_object: quota.max_object,
            });
        }
        let before = mem::replace(&mut state.limits, limits);
        if before.max_objects().eq(state.limits.max_objects()) {
            return;
        }
        state.bytes.fill(0);
        for (&id, entry) in &objects.entries {
            let (group, size) = (entry.group(), entry.size);
            state.add(group, size);
            if before.counts_to(group, size) != state.limits.counts_to(group, size) {
                state.has_moved(id);
            }
        }
    }

    /// The name of each quota that there is, with the sizes of the objects that
    /// count to it together and its own size. It reads no object.
    pub fn quota_sizes(&self) -> Vec<(String, u64, u64)> {
        let quotas = self.quotas();
        let all = quotas.names.iter().zip(&quotas.bytes).zip(&quotas.limits.0);
        all.filter_map(|((name, &bytes), limit)| Some((name.clone(), bytes, limit.as_ref()?.size)))
            .collect()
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
        let mut quotas = self.quotas();
        let displaced = objects.displaced_by(place);
        for id in &displaced {
            objects.remove(*id, &mut quotas, &self.clock);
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
            group: object.group.map_or(NO_ROUTE, |group| group.0).into(),
        };
        objects.size += object.size;
        quotas.add(object.group, object.size);
        if let Some(replaced) = objects.entries.insert(id, entry) {
            objects.size -= replaced.size;
            quotas.subtract(replaced.group(), replaced.size);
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
        quotas.has_moved(id);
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
            let mut quotas = self.quotas();
            quotas.subtract(entry.group(), replaced);
            quotas.add(entry.group(), size);
            quotas.has_moved(id);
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
    /// whose route has the group that the function of that name gives, and no fetch
    /// for it has failed. No use is marked while that is called. Its file and its
    /// body stay.
    pub fn refresh(
        &self,
        id: u128,
        times: Times,
        now: SystemTime,
        group: impl FnOnce() -> QuotaGroup,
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
            let group = group();
            let mut quotas = self.quotas();
            quotas.move_to(group, entry);
            quotas.has_moved(id);
        }
    }

    /// Forgets the object that `id` has, if it has one.
    pub fn remove(&self, id: u128) {
        let mut objects = self.write();
        objects.remove(id, &mut self.quotas(), &self.clock);
    }

    /// Marks the object that `id` has, if it has one, as used at `now` by a
    /// request whose route has this group. Any number of threads can do so at once,
    /// and next to a lookup.
    pub fn mark_used(&self, id: u128, now: SystemTime, group: QuotaGroup) {
        if let Some(entry) = self.read().entries.get(&id) {
            entry.last_used.store(nanoseconds(now), Ordering::Relaxed);
            // Nearly every use is by the same route as the last, and is to
            // wait for no other.
            if entry.group() != Some(group) {
                let mut quotas = self.quotas();
                quotas.move_to(group, entry);
                quotas.has_moved(id);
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
        let limits = {
            let mut quotas = self.quotas();
            // Before the entries are read, so that no change is missed.
            quotas.moved = Some(Vec::new());
            quotas.limits.clone()
        };
        let mut ranks = Ranks {
            classes: Vec::new(),
            now,
            following: Following(self),
        };
        for (&id, entry) in &objects.entries {
            let (class, rank) = entry.turn(id, &limits, now);
            class.of(&mut ranks.classes).push(Reverse(rank));
        }
        ranks
    }

    fn quotas(&self) -> MutexGuard<'_, Quotas> {
        self.quotas.lock().unwrap_or_else(PoisonError::into_inner)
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

/// An index that says which objects have moved in the queue until this is dropped.
struct Following<'a>(&'a Index);

impl Drop for Following<'_> {
    fn drop(&mut self) {
        self.0.quotas().moved = None;
    }
}

/// The objects of an index at one moment, in no order.
pub struct Ranks<'a> {
    /// By the position of their [`Class`].
    classes: Vec<Vec<Reverse<Rank>>>,
    now: SystemTime,
    following: Following<'a>,
}

impl<'a> Ranks<'a> {
    /// Puts the objects in the order in which they are to be removed. The next is
    /// always the first of these, as they are by then:
    ///
    /// 1. One past its keep time.
    /// 2. One whose key no route takes.
    /// 3. The one used longest ago of the remainder and of all quotas that are
    ///    smaller than what counts to them, taken together.
    /// 4. The one used longest ago of the quota that is fullest in proportion to its
    ///    size.
    pub fn queue(self) -> Queue<'a> {
        Queue {
            classes: self.classes.into_iter().map(BinaryHeap::from).collect(),
            now: self.now,
            following: self.following,
        }
    }
}

/// The objects of an index in the order in which they are to be removed.
pub struct Queue<'a> {
    /// By the position of their [`Class`]. Has each object in the class that it has
    /// now, at the turn that it has there now or an earlier one, but for those that
    /// have moved, and for one that a use has given an earlier time. It may be in
    /// others too.
    classes: Vec<BinaryHeap<Reverse<Rank>>>,
    now: SystemTime,
    following: Following<'a>,
}

impl Queue<'_> {
    /// Takes the object that is the next to go, with its id and its size. An
    /// object that was used, stored or replaced since the queue was made has
    /// the turn that it has now, and one that was removed has none. Only one
    /// that a use has given an earlier time, in the same group, may keep its
    /// later turn. One that was given and is still there may be given again
    /// when it was used or replaced. It counts to its quota as long as it is there.
    ///
    /// Whoever calls this holds back those who change the index, as for
    /// [`ranks`](Index::ranks).
    pub fn pop(&mut self) -> Option<(u128, u64)> {
        let index = self.following.0;
        let objects = index.read();
        let quotas = &mut *index.quotas();
        for id in quotas.moved.as_mut().map(mem::take).into_iter().flatten() {
            if let Some(entry) = objects.entries.get(&id) {
                let (class, rank) = entry.turn(id, &quotas.limits, self.now);
                class.of(&mut self.classes).push(Reverse(rank));
            }
        }
        for at in 0..self.classes.len() {
            self.settle(at, &objects, &quotas.limits);
        }
        let at = self.next_class(quotas)?;
        let Reverse(rank) = self.classes[at].pop()?;
        Some((rank.id, objects.entries.get(&rank.id)?.size))
    }

    /// Has the first object of a class, if it has one, be the one whose turn it is
    /// there now.
    fn settle(&mut self, at: usize, objects: &Objects, limits: &Limits) {
        while let Some(mut first) = self.classes[at].peek_mut() {
            let id = first.0.id;
            let entry = objects.entries.get(&id);
            let turn = entry.map(|entry| entry.turn(id, limits, self.now));
            match turn {
                Some((class, rank)) if class.position() == at => {
                    if first.0 == rank {
                        return;
                    }
                    first.0 = rank;
                }
                // One that is there has moved, and its new class has it.
                _ => {
                    PeekMut::pop(first);
                }
            }
        }
    }

    /// The position of the class whose first object is the next to go.
    fn next_class(&self, quotas: &Quotas) -> Option<usize> {
        let first = |at: usize| {
            let Reverse(rank) = self.classes.get(at)?.peek()?;
            Some((rank, at))
        };
        let in_full = [Class::PastKeepTime, Class::WithoutRoute];
        let in_full = in_full.map(Class::position).into_iter().find_map(first);
        if let Some((_, at)) = in_full {
            return Some(at);
        }
        let of_quotas = (0..quotas.names.len()).filter_map(|quota| {
            let (rank, at) = first(Class::Quota(quota).position())?;
            Some((rank, at, quota))
        });
        let passed = of_quotas
            .clone()
            .filter(|(.., quota)| quotas.is_passed(*quota));
        let passed = passed.map(|(rank, at, _)| (rank, at));
        let oldest = passed.chain(first(Class::Remainder.position())).min();
        if let Some((_, at)) = oldest {
            return Some(at);
        }
        let fullest = of_quotas.max_by(|(rank, _, quota), (other_rank, _, other)| {
            let by_fullness = quotas.compare_fullness(*quota, *other);
            by_fullness.then(other_rank.cmp(rank))
        });
        fullest.map(|(_, at, _)| at)
    }
}

/// What decides, before its last use, when an object is to go.
#[derive(Clone, Copy)]
enum Class {
    PastKeepTime,
    /// No route takes its key.
    WithoutRoute,
    /// It counts to no quota.
    Remainder,
    /// It counts to the quota at this position.
    Quota(usize),
}

impl Class {
    fn position(self) -> usize {
        match self {
            Self::PastKeepTime => 0,
            Self::WithoutRoute => 1,
            Self::Remainder => 2,
            Self::Quota(at) => 3 + at,
        }
    }

    /// What `classes` has for this one. It gets what it lacks.
    fn of<T: Default>(self, classes: &mut Vec<T>) -> &mut T {
        let at = self.position();
        if classes.len() <= at {
            classes.resize_with(at + 1, T::default);
        }
        &mut classes[at]
    }
}

/// When it is the turn of an object in its class: the least is the first.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Rank {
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

    /// The groups of the objects of routes without a quota and with one.
    const NONE: QuotaGroup = QuotaGroup(0);
    const A: QuotaGroup = QuotaGroup(1);
    const B: QuotaGroup = QuotaGroup(2);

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
            group: Some(NONE),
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
        index.mark_used(1, UNIX_EPOCH, A);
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
                &|| index.refresh(1, times, UNIX_EPOCH, || NONE),
                [false, true, false],
            ),
            (&|| index.mark_used(1, UNIX_EPOCH, A), [false; 3]),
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
        index.refresh(2, times, now, || A);
        let expected = Object {
            size: 20,
            state: ObjectState {
                times,
                failed: None,
            },
            last_used: now,
            group: Some(A),
        };
        assert_eq!(index.get(2), Some(expected));
        assert_eq!(index.get(1), Some(object(10, 100)));
        assert_eq!(queue.pop(), Some((2, 20)));
        // A use after the time at which the refresh began stays the last.
        index.mark_used(2, now + Duration::from_secs(1), A);
        index.refresh(2, times, now, || A);
        let last_used = now + Duration::from_secs(1);
        assert_eq!(index.get(2).unwrap().last_used, last_used);
        index.refresh(3, times, now, || A);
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
        index.mark_used(200 + most - 2, later, B);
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
            index.mark_used(1, now, B);
            let used = Object {
                last_used: now,
                group: Some(B),
                ..object(10, 100)
            };
            assert_eq!(index.get(1), Some(used));
        }
        assert_eq!(index.get(2), Some(object(20, 200)));
        index.mark_used(3, UNIX_EPOCH, NONE);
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
                index.mark_used(1, UNIX_EPOCH, NONE);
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
    fn a_use_that_changes_no_group_does_not_wait_for_the_quotas() {
        let index = &Index::default();
        index.insert(1, object(10, 100));
        let ranks = index.ranks(UNIX_EPOCH);
        thread::scope(|scope| {
            let quotas = index.quotas();
            let (done, is_done) = mpsc::channel();
            scope.spawn(move || {
                index.mark_used(1, UNIX_EPOCH, NONE);
                done.send(())
            });
            let marked = is_done.recv_timeout(Duration::from_secs(10));
            drop(quotas);
            marked.expect("the mark does not wait for them");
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
        index.mark_used(1, UNIX_EPOCH + far, NONE);
        let nearest = UNIX_EPOCH + (limit - Duration::from_nanos(1));
        assert_eq!(index.get(1).unwrap().last_used, nearest);
        index.mark_used(1, UNIX_EPOCH - far, NONE);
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
        index.mark_used(2, now, NONE);
        assert_eq!(order(&index, now), [5, 3, 4, 1, 2]);
        assert_eq!(index.size(), 50, "a queue removes nothing");
    }

    /// Has quotas with these sizes and largest objects, of which the first has the
    /// group `A` and the second `B`.
    fn set_quotas(index: &Index, quotas: &[(u64, u64)]) {
        let named = ["a", "b", "c"].into_iter().zip(quotas);
        let quotas: Vec<_> = named
            .map(|(name, &(size, max_object))| quota(name, size, max_object))
            .collect();
        index.set_quotas(&quotas);
    }

    fn quota(name: &str, size: u64, max_object: u64) -> Quota {
        Quota {
            name: name.to_owned(),
            size,
            max_object,
        }
    }

    /// An object that was last used `seconds` after 1970 and is kept for long.
    fn kept(group: impl Into<Option<QuotaGroup>>, size: u64, seconds: u64) -> Object {
        let mut object = object(size, seconds);
        object.group = group.into();
        object.state.times.keep = UNIX_EPOCH + Duration::from_secs(1_000_000);
        object
    }

    /// What counts to each quota, by the name of that. Checks it against the
    /// objects.
    #[track_caller]
    fn counted(index: &Index) -> Vec<(String, u64)> {
        let objects = index.read();
        let quotas = index.quotas();
        for (at, limit) in quotas.limits.0.iter().enumerate() {
            let counts = |object: &Object| {
                let max_object = limit.map(|limit| limit.max_object);
                object.group.and_then(QuotaGroup::quota) == Some(at)
                    && max_object.is_some_and(|max_object| object.size <= max_object)
            };
            let objects = objects.entries.values().map(Entry::object);
            let sum: u64 = objects.filter(counts).map(|object| object.size).sum();
            assert_eq!(quotas.bytes[at], sum, "{}", quotas.names[at]);
        }
        drop(quotas);
        let sizes = index.quota_sizes().into_iter();
        sizes.map(|(name, bytes, _)| (name, bytes)).collect()
    }

    fn named(counted: &[(&str, u64)]) -> Vec<(String, u64)> {
        let counted = counted.iter();
        counted
            .map(|&(name, bytes)| (name.to_owned(), bytes))
            .collect()
    }

    /// The ids of the objects, in the order in which they go when each is removed
    /// before the next is asked for.
    fn order_of_removal(index: &Index, now: SystemTime) -> Vec<u128> {
        let mut queue = index.ranks(now).queue();
        iter::from_fn(|| take(&mut queue, index)).collect()
    }

    #[test]
    fn a_name_has_a_group_of_its_own_forever() {
        let index = Index::default();
        assert_eq!(index.group(None), NONE);
        assert_eq!(index.group(Some("a")), A);
        set_quotas(&index, &[(10, 10), (10, 10)]);
        assert_eq!(index.group(Some("b")), B);
        index.set_quotas(&[quota("c", 10, 10), quota("b", 10, 10)]);
        let groups = ["a", "b", "c"].map(|name| index.group(Some(name)));
        assert_eq!(groups, [A, B, QuotaGroup(3)]);
        let sizes: Vec<_> = index.quota_sizes();
        let expected = ["b", "c"].map(|name| (name.to_owned(), 0, 10));
        assert_eq!(sizes, expected, "only those that there are");
        let before = Limits::default();
        assert_eq!(before.counts_to(Some(B), 1), None, "it had no name then");
    }

    #[test]
    fn the_four_cases_have_their_order() {
        let now = UNIX_EPOCH + Duration::from_secs(1000);
        let index = Index::default();
        // The third passes its size by one of its objects, the others do not.
        set_quotas(&index, &[(100, 50), (100, 50), (20, 50)]);
        let c = QuotaGroup(3);
        let past = |group, seconds| {
            let mut object = kept(group, 10, seconds);
            object.state.times.keep = now;
            object
        };
        for (id, object) in [
            (1, kept(A, 10, 100)),
            (2, kept(A, 10, 200)),
            (3, kept(B, 30, 300)),
            (4, kept(B, 10, 400)),
            (5, kept(c, 10, 350)),
            (6, kept(c, 10, 360)),
            (7, kept(c, 10, 370)),
            (8, kept(NONE, 10, 340)),
            (9, kept(NONE, 10, 500)),
            // Larger than what counts.
            (10, kept(A, 51, 345)),
            (11, kept(None, 10, 950)),
            (12, kept(None, 10, 940)),
            (13, past(Some(A), 990)),
            (14, past(None, 980)),
        ] {
            index.insert(id, object);
            assert_eq!(index.get(id), Some(object));
        }
        let found = order_of_removal(&index, now);
        assert_eq!(found[..4], [14, 13, 12, 11]);
        // Of the remainder, and of the third until that is at its size.
        assert_eq!(found[4..8], [8, 10, 5, 9]);
        // The third has 20 of 20, the second 40 of 100 and the first 20 of 100. At
        // the end two are as full.
        assert_eq!(found[8..], [6, 7, 3, 1, 2, 4]);
        assert_eq!(counted(&index), named(&[("a", 0), ("b", 0), ("c", 0)]));
    }

    #[test]
    fn the_remainder_and_the_passed_quotas_go_by_their_last_use_together() {
        let index = Index::default();
        set_quotas(&index, &[(25, 100), (35, 100)]);
        for (id, group, seconds) in [
            (1, B, 1),
            (2, A, 2),
            (3, NONE, 3),
            (4, B, 4),
            (5, A, 5),
            (6, B, 6),
            (7, B, 7),
            (8, NONE, 8),
            (9, A, 9),
        ] {
            index.insert(id, kept(group, 10, seconds));
        }
        // The first two make their groups small enough, and 8 is the last of the
        // remainder. Then the first has 20 of 25 and the second 30 of 35.
        let found = order_of_removal(&index, UNIX_EPOCH);
        assert_eq!(found, [1, 2, 3, 8, 4, 5, 6, 9, 7]);
    }

    #[test]
    fn a_quota_is_passed_only_above_its_size() {
        for (size, expected) in [(20, [3, 1, 2]), (19, [1, 3, 2])] {
            let index = Index::default();
            set_quotas(&index, &[(size, 100)]);
            for (id, group, seconds) in [(1, A, 1), (2, A, 2), (3, NONE, 3)] {
                index.insert(id, kept(group, 10, seconds));
            }
            assert_eq!(order_of_removal(&index, UNIX_EPOCH), expected);
        }
    }

    #[test]
    fn the_fullest_quota_is_that_in_proportion_also_for_the_largest_sizes() {
        let most = u64::MAX / 2;
        for (sizes, bytes, expected) in [
            ((100, 1000), (50, 400), 1),
            ((100, 1000), (40, 500), 2),
            ((most, most / 2), (most / 2, most / 2 - 1), 2),
            ((most, most - 2), (most - 1, most - 4), 1),
            // As full as the other: then by the last use.
            ((100, 200), (50, 100), 2),
        ] {
            let index = Index::default();
            set_quotas(&index, &[(sizes.0, most), (sizes.1, most)]);
            index.insert(1, kept(A, bytes.0, 20));
            index.insert(2, kept(B, bytes.1, 10));
            let mut queue = index.ranks(UNIX_EPOCH).queue();
            let first = queue.pop().map(|(id, _)| id);
            assert_eq!(first, Some(expected), "{bytes:?} of {sizes:?}");
        }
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
        index.mark_used(2, UNIX_EPOCH + Duration::from_secs(450), NONE);
        index.insert(3, object(30, 600));
        index.remove(4);
        index.insert(6, object(10, 550));
        let rest: Vec<_> = iter::from_fn(|| take(&mut queue, &index)).collect();
        assert_eq!(rest, [2, 5, 6, 3]);
    }

    #[test]
    fn an_object_takes_its_turn_in_the_class_that_it_gets_during_a_run() {
        let index = Index::default();
        set_quotas(&index, &[(1000, 50), (10, 50)]);
        for (id, group, size) in [
            (1, NONE, 10),
            (2, A, 10),
            (3, A, 10),
            (4, A, 50),
            (5, B, 10),
        ] {
            index.insert(id, kept(group, size, 100 * id as u64));
        }
        let used = |seconds| UNIX_EPOCH + Duration::from_secs(seconds);
        let ranks = index.ranks(UNIX_EPOCH);
        index.mark_used(3, used(50), NONE);
        let mut queue = ranks.queue();
        assert_eq!(take(&mut queue, &index), Some(3), "used before the queue");
        assert_eq!(take(&mut queue, &index), Some(1));
        index.insert(6, kept(NONE, 10, 900));
        assert_eq!(take(&mut queue, &index), Some(6), "stored");
        // The quota of 5 is passed with this one.
        index.insert(7, kept(B, 5, 900));
        assert_eq!(take(&mut queue, &index), Some(5), "its quota is passed");
        index.resize(4, &Use::default(), 51);
        assert_eq!(take(&mut queue, &index), Some(4), "a form is added");
        index.insert(8, kept(A, 51, 800));
        index.resize(8, &Use::default(), 50);
        index.mark_used(7, used(950), NONE);
        index.refresh(2, kept(A, 10, 0).state.times, used(960), || NONE);
        assert_eq!(take(&mut queue, &index), Some(7), "used by another route");
        assert_eq!(
            take(&mut queue, &index),
            Some(2),
            "refreshed by another route"
        );
        let mut past = kept(A, 10, 0).state.times;
        past.keep = UNIX_EPOCH;
        index.insert(9, kept(NONE, 10, 1));
        index.refresh(8, past, used(970), || A);
        assert_eq!(take(&mut queue, &index), Some(8), "past its keep time");
        // In and out of a group, twice.
        for group in [A, NONE, A, NONE] {
            index.mark_used(9, used(10), group);
        }
        assert_eq!(take(&mut queue, &index), Some(9));
        assert_eq!(take(&mut queue, &index), None);
    }

    #[test]
    fn a_change_of_the_quotas_sorts_the_objects_again_and_removes_none() {
        let objects = [
            (1, A, 10, 100),
            (2, A, 30, 200),
            (3, B, 10, 300),
            (4, B, 10, 400),
            (5, NONE, 10, 500),
        ];
        let (a, b) = (quota("a", 100, 50), quota("b", 50, 50));
        for (what, quotas, sums, expected) in [
            (
                "stays",
                vec![a.clone(), b.clone()],
                &[("a", 40), ("b", 20)][..],
                // 40 of 100 and 20 of 50 are as much.
                [5, 1, 3, 2, 4],
            ),
            (
                "is resized",
                vec![quota("a", 35, 50), b.clone()],
                &[("a", 40), ("b", 20)],
                [1, 5, 2, 3, 4],
            ),
            (
                "has another largest object",
                vec![quota("a", 100, 29), b.clone()],
                &[("a", 10), ("b", 20)],
                [2, 5, 3, 4, 1],
            ),
            ("is removed", vec![b.clone()], &[("b", 20)], [1, 2, 5, 3, 4]),
            (
                "is renamed",
                vec![quota("c", 100, 50), b],
                &[("b", 20), ("c", 0)],
                [1, 2, 5, 3, 4],
            ),
        ] {
            for is_during_a_run in [false, true] {
                let index = Index::default();
                set_quotas(&index, &[(100, 50), (50, 50)]);
                for (id, group, size, seconds) in objects {
                    index.insert(id, kept(group, size, seconds));
                }
                let set = || {
                    index.set_quotas(&quotas);
                    assert_eq!(index.count_and_size(), (5, 70));
                    assert_eq!(counted(&index), named(sums), "a quota {what}");
                };
                let found: Vec<_> = if is_during_a_run {
                    let mut queue = index.ranks(UNIX_EPOCH).queue();
                    set();
                    iter::from_fn(|| take(&mut queue, &index)).collect()
                } else {
                    set();
                    order_of_removal(&index, UNIX_EPOCH)
                };
                let when = if is_during_a_run {
                    ", during a run"
                } else {
                    ""
                };
                assert_eq!(found, expected, "a quota {what}{when}");
            }
        }
    }

    #[test]
    fn a_group_counts_to_its_quota_again_when_that_comes_back() {
        let index = Index::default();
        set_quotas(&index, &[(100, 50)]);
        index.insert(1, kept(A, 10, 100));
        index.set_quotas(&[quota("b", 100, 50)]);
        // By a request from before, whose route has the group still.
        index.mark_used(1, UNIX_EPOCH, A);
        index.insert(2, kept(A, 20, 200));
        assert_eq!(counted(&index), named(&[("b", 0)]));
        index.set_quotas(&[quota("b", 100, 50), quota("a", 100, 50)]);
        assert_eq!(counted(&index), named(&[("a", 30), ("b", 0)]));
    }

    /// Numbers that look random, and are the same in every run.
    struct Random(u64);

    impl Random {
        fn below(&mut self, bound: u64) -> u64 {
            self.0 = self
                .0
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1);
            (self.0 >> 33) % bound
        }
    }

    #[test]
    fn the_sums_and_the_queue_are_right_after_any_changes() {
        let names = ["a", "b", "c", "d"];
        for seed in 0..300 {
            let mut random = Random(seed);
            let index = Index::default();
            let groups = names.map(|name| index.group(Some(name)));
            let mut queue = None;
            for step in 0..200 {
                let id = u128::from(random.below(30));
                let group = |random: &mut Random| {
                    let at = random.below(5) as usize;
                    groups.get(at).copied().unwrap_or_default()
                };
                let seconds = 1000 + step;
                let now = UNIX_EPOCH + Duration::from_secs(seconds);
                let size = 1 + random.below(60);
                match random.below(12) {
                    0..3 => {
                        let mut object = kept(group(&mut random), size, seconds);
                        if random.below(10) == 0 {
                            object.group = None;
                        }
                        if random.below(4) == 0 {
                            let names = ["cookie", "origin"][random.below(2) as usize];
                            let place = place(100 + id, id / 10, names);
                            index.insert_with(&place, &Use::default(), || object);
                        } else {
                            index.insert(id, object);
                        }
                    }
                    3 => index.remove(id),
                    4 => index.resize(id, &Use::default(), size),
                    5 => {
                        let mut times = kept(NONE, 1, 0).state.times;
                        if random.below(4) == 0 {
                            times.keep = UNIX_EPOCH;
                        }
                        let group = group(&mut random);
                        index.refresh(id, times, now, || group);
                    }
                    6 | 7 => index.mark_used(id, now, group(&mut random)),
                    8 => {
                        let mut quotas = Vec::new();
                        for name in names {
                            if random.below(4) > 0 {
                                let (size, max) = (random.below(200), 1 + random.below(60));
                                quotas.push(quota(name, size, max));
                            }
                        }
                        index.set_quotas(&quotas);
                    }
                    9 => {
                        queue = None;
                        queue.replace(index.ranks(UNIX_EPOCH).queue());
                    }
                    _ => {
                        if let Some(queue) = &mut queue {
                            let expected = first_to_go(&index);
                            let found = queue.pop().map(|(id, _)| id);
                            assert_eq!(found, expected, "seed {seed}, step {step}");
                            found.into_iter().for_each(|id| index.remove(id));
                        }
                    }
                }
                counted(&index);
            }
        }
    }

    /// The object that is the next to go in 1970, found by a look at all of them.
    fn first_to_go(index: &Index) -> Option<u128> {
        let objects = index.read();
        let quotas = index.quotas();
        let turn = |(&id, entry): (&u128, &Entry)| {
            let Object {
                size,
                last_used,
                state,
                group,
            } = entry.object();
            let quota = group.and_then(QuotaGroup::quota);
            let limit = quota.and_then(|at| quotas.limits.0[at]);
            let counts = limit.filter(|limit| size <= limit.max_object);
            let (class, fullness) = match (group, quota, counts) {
                _ if state.times.keep <= UNIX_EPOCH => (1, 0.0),
                (None, ..) => (2, 0.0),
                (_, Some(at), Some(limit)) if quotas.bytes[at] <= limit.size => {
                    (4, quotas.bytes[at] as f64 / limit.size as f64)
                }
                _ => (3, 0.0),
            };
            (class, -fullness, last_used, id)
        };
        let turns = objects.entries.iter().map(turn);
        let first = turns.min_by(|one, other| one.partial_cmp(other).unwrap());
        first.map(|(.., id)| id)
    }

    #[test]
    fn the_sums_are_right_after_uses_at_once_that_change_the_quota() {
        let index = &Index::default();
        set_quotas(index, &[(100, 50), (100, 50)]);
        for id in 0..4 {
            index.insert(id, kept(A, 10 + id as u64, 100));
        }
        thread::scope(|scope| {
            for seed in 0..4 {
                scope.spawn(move || {
                    let mut random = Random(seed);
                    for _ in 0..20_000 {
                        let group = [NONE, A, B][random.below(3) as usize];
                        index.mark_used(random.below(4).into(), UNIX_EPOCH, group);
                    }
                });
            }
            for _ in 0..1000 {
                let sizes = index.quota_sizes();
                let sum: u64 = sizes.iter().map(|(_, bytes, _)| bytes).sum();
                assert!(sum <= 46, "{sizes:?}");
            }
        });
        counted(index);
    }

    #[test]
    fn nothing_is_kept_for_a_queue_when_there_is_none() {
        let index = Index::default();
        let change = |id| {
            index.insert(id, object(10, 100));
            index.mark_used(id, UNIX_EPOCH, A);
        };
        let kept = || index.quotas().moved.as_ref().map(Vec::len);
        change(1);
        assert_eq!(kept(), None, "before the first");
        let ranks = index.ranks(UNIX_EPOCH);
        change(2);
        assert_eq!(kept(), Some(2));
        let mut queue = ranks.queue();
        assert!(queue.pop().is_some());
        assert_eq!(kept(), Some(0), "the queue has them");
        index.mark_used(1, UNIX_EPOCH, A);
        assert_eq!(kept(), Some(0), "after a use that changes no group");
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
