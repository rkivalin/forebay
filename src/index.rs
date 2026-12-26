//! What is stored, in memory.

use std::{
    collections::HashMap,
    sync::{
        PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard,
        atomic::{AtomicI64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use crate::policy::ObjectState;

/// What is known of an object without reading its file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Object {
    /// The size of its file in bytes.
    pub size: u64,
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

struct Entry {
    size: u64,
    state: ObjectState,
    /// In nanoseconds from 1970.
    last_used: AtomicI64,
}

impl Index {
    pub fn get(&self, id: u128) -> Option<Object> {
        let objects = self.read();
        let entry = objects.entries.get(&id)?;
        Some(Object {
            size: entry.size,
            state: entry.state,
            last_used: time(entry.last_used.load(Ordering::Relaxed)),
        })
    }

    /// Adds an object, in place of the one that `id` has.
    pub fn insert(&self, id: u128, object: Object) {
        let entry = Entry {
            size: object.size,
            state: object.state,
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
    /// at `now`.
    pub fn mark_failed(&self, id: u128, now: SystemTime) {
        if let Some(entry) = self.write().entries.get_mut(&id) {
            entry.state.failed = Some(now);
        }
    }

    /// The sum of the sizes of all objects.
    pub fn size(&self) -> u64 {
        self.read().size
    }

    fn read(&self) -> RwLockReadGuard<'_, Objects> {
        self.objects.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn write(&self) -> RwLockWriteGuard<'_, Objects> {
        self.objects.write().unwrap_or_else(PoisonError::into_inner)
    }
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
    use std::{sync::mpsc, thread};

    use super::*;
    use crate::policy::Times;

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
    fn a_use_is_marked_while_others_read() {
        let index = &Index::default();
        index.insert(1, object(10, 100));
        thread::scope(|scope| {
            let reading = index.read();
            let (done, is_done) = mpsc::channel();
            scope.spawn(move || {
                index.mark_used(1, UNIX_EPOCH);
                done.send(())
            });
            let marked = is_done.recv_timeout(Duration::from_secs(10));
            drop(reading);
            marked.expect("the mark does not wait for the one that reads");
        });
        assert_eq!(index.get(1).unwrap().last_used, UNIX_EPOCH);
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
    }
}
