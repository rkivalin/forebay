//! What is stored, in memory.

use std::{
    cmp::Reverse,
    collections::{BinaryHeap, HashMap},
    sync::{
        PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard,
        atomic::{AtomicI64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use crate::policy::{ObjectState, Times};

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
}

/// The objects by 128 bits of the hash of their keys, and the sum of their
/// sizes.
#[derive(Default)]
pub struct Index {
    objects: RwLock<Objects>,
}

#[derive(Default)]
struct Objects {
    entries: HashMap<u128, Entry>,
    size: u64,
}

/// The time of the last failure where there was none.
const NEVER: i64 = i64::MIN;

struct Entry {
    size: u64,
    times: Times,
    /// In nanoseconds from 1970, or `NEVER`.
    failed: AtomicI64,
    /// In nanoseconds from 1970.
    last_used: AtomicI64,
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
        }
    }

    fn rank(&self, id: u128, now: SystemTime) -> Rank {
        Rank {
            is_kept: self.times.keep > now,
            last_used: self.last_used.load(Ordering::Relaxed),
            id,
        }
    }
}

impl Index {
    pub fn get(&self, id: u128) -> Option<Object> {
        let objects = self.read();
        objects.entries.get(&id).map(Entry::object)
    }

    /// Adds an object, in place of the one that `id` has.
    pub fn insert(&self, id: u128, object: Object) {
        let entry = Entry {
            size: object.size,
            times: object.state.times,
            failed: object.state.failed.map_or(NEVER, failure).into(),
            last_used: nanoseconds(object.last_used).into(),
        };
        let mut objects = self.write();
        objects.size += object.size;
        if let Some(replaced) = objects.entries.insert(id, entry) {
            objects.size -= replaced.size;
        }
    }

    /// Forgets the object that `id` has, if it has one.
    pub fn remove(&self, id: u128) {
        let mut objects = self.write();
        if let Some(removed) = objects.entries.remove(&id) {
            objects.size -= removed.size;
        }
    }

    /// Marks the object that `id` has, if it has one, as used at `now`. Any
    /// number of threads can do so at once, and next to a lookup.
    pub fn mark_used(&self, id: u128, now: SystemTime) {
        if let Some(entry) = self.read().entries.get(&id) {
            entry.last_used.store(nanoseconds(now), Ordering::Relaxed);
        }
    }

    /// Marks the object that `id` has, if it has one: a fetch for it failed
    /// at `now`. Like a use, that can be marked next to a lookup.
    pub fn mark_failed(&self, id: u128, now: SystemTime) {
        if let Some(entry) = self.read().entries.get(&id) {
            entry.failed.store(failure(now), Ordering::Relaxed);
        }
    }

    /// The sum of the sizes of all objects.
    pub fn size(&self) -> u64 {
        self.read().size
    }

    /// The objects that are there, with what decides which of them is to go
    /// first when room is needed at `now`.
    ///
    /// It reads the whole index. A lookup does not wait for it, unless a
    /// change to the index does: whoever calls this holds those back.
    pub fn ranks(&self, now: SystemTime) -> Ranks {
        let objects = self.read();
        let entries = objects.entries.iter();
        let ranks = entries.map(|(&id, entry)| Reverse(entry.rank(id, now)));
        Ranks {
            ranks: ranks.collect(),
            now,
        }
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

/// The objects of an index at one moment, in no order.
pub struct Ranks {
    ranks: Vec<Reverse<Rank>>,
    now: SystemTime,
}

impl Ranks {
    /// Puts the objects in the order in which they are to be removed: first
    /// those past their keep time, then the ones that were used longest ago.
    pub fn queue(self) -> Queue {
        Queue {
            ranks: self.ranks.into(),
            now: self.now,
        }
    }
}

/// The objects of an index in the order in which they are to be removed.
pub struct Queue {
    ranks: BinaryHeap<Reverse<Rank>>,
    now: SystemTime,
}

impl Queue {
    /// Takes the object that is the next to go, with its id and its size,
    /// where `index` is the one that the queue was made from. It passes over
    /// those that `index` has no more, and one that was used or replaced since
    /// then gets the turn that it has now. One that is new is not in the
    /// queue.
    pub fn next(&mut self, index: &Index) -> Option<(u128, u64)> {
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
    fn a_use_is_marked_on_one_object() {
        let index = Index::default();
        index.insert(1, object(10, 100));
        index.insert(2, object(20, 200));
        for now in [
            UNIX_EPOCH + Duration::new(1_800_000_000, 123_456_789),
            UNIX_EPOCH - Duration::new(1, 1),
        ] {
            index.mark_used(1, now);
            let used = Object {
                last_used: now,
                ..object(10, 100)
            };
            assert_eq!(index.get(1), Some(used));
        }
        assert_eq!(index.get(2), Some(object(20, 200)));
        index.mark_used(3, UNIX_EPOCH);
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
            index.mark_failed(1, now);
            assert_eq!(index.get(1).unwrap().state.failed, Some(now));
        }
        assert_eq!(index.get(2), Some(object(20, 200)));
        index.insert(1, object(10, 100));
        assert_eq!(index.get(1), Some(object(10, 100)));
        index.mark_failed(3, UNIX_EPOCH);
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
                index.mark_used(1, UNIX_EPOCH);
                index.mark_failed(1, UNIX_EPOCH);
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
    fn a_use_beyond_what_the_index_holds_counts_as_the_nearest() {
        let index = Index::default();
        index.insert(1, object(10, 100));
        let far = Duration::from_secs(1 << 40);
        let limit = Duration::from_nanos(1 << 63);
        index.mark_used(1, UNIX_EPOCH + far);
        let nearest = UNIX_EPOCH + (limit - Duration::from_nanos(1));
        assert_eq!(index.get(1).unwrap().last_used, nearest);
        index.mark_used(1, UNIX_EPOCH - far);
        assert_eq!(index.get(1).unwrap().last_used, UNIX_EPOCH - limit);
        index.mark_failed(1, UNIX_EPOCH - far);
        let nearest = UNIX_EPOCH - (limit - Duration::from_nanos(1));
        assert_eq!(index.get(1).unwrap().state.failed, Some(nearest));
    }

    /// The ids of what is left in `queue`, in its order.
    fn rest(mut queue: Queue, index: &Index) -> Vec<u128> {
        iter::from_fn(|| queue.next(index))
            .map(|(id, _)| id)
            .collect()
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
        assert_eq!(rest(index.ranks(now).queue(), &index), [5, 3, 2, 4, 1]);
        index.mark_used(2, now);
        assert_eq!(rest(index.ranks(now).queue(), &index), [5, 3, 4, 1, 2]);
        assert_eq!(index.size(), 50, "a queue removes nothing");
    }

    #[test]
    fn a_queue_knows_what_has_changed_since_it_was_made() {
        let now = UNIX_EPOCH;
        let index = Index::default();
        for id in 1..=5 {
            index.insert(id, object(10, 100 * id as u64));
        }
        let mut queue = index.ranks(now).queue();
        assert_eq!(queue.next(&index), Some((1, 10)));
        index.mark_used(2, UNIX_EPOCH + Duration::from_secs(450));
        index.insert(3, object(30, 600));
        index.remove(4);
        index.insert(6, object(10, 0));
        assert_eq!(queue.next(&index), Some((2, 10)));
        assert_eq!(queue.next(&index), Some((5, 10)));
        assert_eq!(queue.next(&index), Some((3, 30)));
        assert_eq!(queue.next(&index), None);
    }
}
