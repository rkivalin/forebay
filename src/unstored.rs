//! The memory of what was not stored: which requests had a response that may not
//! be stored.

use std::{
    collections::{BTreeMap, HashMap},
    hash::{BuildHasher, RandomState},
    ops::RangeInclusive,
    time::SystemTime,
};

use hyper::HeaderMap;

use crate::policy::{Key, Names, Variant};

/// How many responses are remembered.
const MAX_REMEMBERED: usize = 10_000;

/// How many lists of names a key has here. A request is compared by each.
const MAX_LISTS: usize = 8;

/// What the responses that were not stored were for: each for a key and for the
/// values that a request had for a list of names. It holds a number for each of
/// these and not the text, so what a client sends takes no room, and its size
/// follows how many it remembers. By default it is empty.
///
/// It knows no time that is over, and forgets the oldest when it has too many.
#[derive(Default)]
pub struct Unstored {
    /// Its numbers are of this memory alone, so that nobody can choose what gets
    /// the same one. Two that do have a request passed that could have waited.
    hasher: RandomState,
    entries: BTreeMap<Place, Entry>,
    /// The lists of names of each key by its number, from the one whose last
    /// response is the oldest on. Each has an entry.
    lists: HashMap<u64, Vec<Names>>,
    /// The place of each entry, from the oldest on.
    by_age: BTreeMap<u64, Place>,
    /// The last age that was given.
    last: u64,
}

/// Where an entry is: next to the others of its key, and among these next to
/// those by the same list. All three are numbers of the hasher.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Place {
    key: u64,
    names: u64,
    variant: u64,
}

struct Entry {
    since: SystemTime,
    /// The greater, the younger.
    age: u64,
}

/// What is remembered of the key and the values of a request. That is more than
/// one response where they had different names in their `Vary`.
pub struct Recalled {
    places: Vec<Place>,
    /// When the last of the responses came.
    pub since: SystemTime,
}

impl Recalled {
    /// Whether this and what is remembered of another request have a response in
    /// common.
    pub fn shares_one_with(&self, other: &Self) -> bool {
        self.places.iter().any(|place| other.places.contains(place))
    }
}

impl Unstored {
    /// Gives what is remembered of a request for `key` with these headers, as the
    /// client sent them, or `None` when that is nothing.
    pub fn recall(&self, key: &Key, request: &HeaderMap) -> Option<Recalled> {
        if self.entries.is_empty() {
            return None;
        }
        let key = self.hasher.hash_one(key);
        let mut places = Vec::new();
        let mut since = None;
        for names in self.lists.get(&key)? {
            let place = self.place(key, &Variant::of_request(names, request));
            if let Some(entry) = self.entries.get(&place) {
                places.push(place);
                since = since.max(Some(entry.since));
            }
        }
        Some(Recalled {
            places,
            since: since?,
        })
    }

    /// How many responses are remembered.
    pub fn count(&self) -> usize {
        self.entries.len()
    }

    /// Remembers that a response for this variant of `key` was not stored at
    /// `now`.
    pub fn remember(&mut self, key: &Key, variant: &Variant, now: SystemTime) {
        let key = self.hasher.hash_one(key);
        let place = self.place(key, variant);
        if let Some(old) = self.entries.remove(&place) {
            self.by_age.remove(&old.age);
        }
        self.last += 1;
        let entry = Entry {
            since: now,
            age: self.last,
        };
        self.entries.insert(place, entry);
        self.by_age.insert(self.last, place);

        let lists = self.lists.entry(key).or_default();
        lists.retain(|names| names != variant.names());
        lists.push(variant.names().clone());
        if lists.len() > MAX_LISTS {
            let oldest = self.hasher.hash_one(lists.remove(0));
            self.remove_all(key, oldest..=oldest);
        }
        if self.entries.len() > MAX_REMEMBERED
            && let Some((_, &oldest)) = self.by_age.first_key_value()
        {
            self.remove(oldest);
        }
    }

    pub fn forget(&mut self, recalled: &Recalled) {
        for &place in &recalled.places {
            self.remove(place);
        }
    }

    /// Forgets all that is remembered of `key`.
    pub fn forget_key(&mut self, key: &Key) {
        let key = self.hasher.hash_one(key);
        if self.lists.remove(&key).is_some() {
            self.remove_all(key, 0..=u64::MAX);
        }
    }

    fn place(&self, key: u64, variant: &Variant) -> Place {
        Place {
            key,
            names: self.hasher.hash_one(variant.names()),
            variant: self.hasher.hash_one(variant),
        }
    }

    /// Removes an entry, and its list of names where it was the last by that.
    fn remove(&mut self, place: Place) {
        let Some(entry) = self.entries.remove(&place) else {
            return;
        };
        self.by_age.remove(&entry.age);
        let Place { key, names, .. } = place;
        let own = places(key, names..=names);
        if self.entries.range(own).next().is_some() {
            return;
        }
        if let Some(lists) = self.lists.get_mut(&key) {
            lists.retain(|list| self.hasher.hash_one(list) != names);
            if lists.is_empty() {
                self.lists.remove(&key);
            }
        }
    }

    /// Removes the entries of a key by these lists, but not the lists.
    fn remove_all(&mut self, key: u64, names: RangeInclusive<u64>) {
        for (_, entry) in self.entries.extract_if(places(key, names), |_, _| true) {
            self.by_age.remove(&entry.age);
        }
    }
}

/// The places of the entries of a key by these lists.
fn places(key: u64, names: RangeInclusive<u64>) -> RangeInclusive<Place> {
    let place = |names, variant| Place {
        key,
        names,
        variant,
    };
    place(*names.start(), 0)..=place(*names.end(), u64::MAX)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use hyper::header::{COOKIE, HeaderName, HeaderValue};

    use super::*;

    const START: SystemTime = SystemTime::UNIX_EPOCH;

    fn key(path: &str) -> Key {
        Key::new("www.example.com", path)
    }

    fn headers(lines: &[(&'static str, &'static str)]) -> HeaderMap {
        let line = |&(name, value)| {
            let name = HeaderName::from_static(name);
            (name, HeaderValue::from_static(value))
        };
        lines.iter().map(line).collect()
    }

    /// The variant by the names of this `Vary` for a request with these headers.
    fn variant(vary: &'static str, request: &[(&'static str, &'static str)]) -> Variant {
        let names = Names::of_vary(&headers(&[("vary", vary)])).unwrap();
        Variant::of_request(&names, &headers(request))
    }

    #[test]
    fn a_request_is_recalled_by_its_key_and_its_values_for_each_list_of_names() {
        let mut unstored = Unstored::default();
        let a = &[("cookie", "a")];
        unstored.remember(&key("/"), &variant("cookie", a), START);
        let later = START + Duration::from_secs(1);
        let by_two = &[("cookie", "b"), ("origin", "o")];
        unstored.remember(&key("/"), &variant("cookie, origin", by_two), later);
        unstored.remember(&key("/all"), &Variant::default(), START);
        for (path, request, expected) in [
            ("/", &[("cookie", "a")][..], Some(START)),
            ("/", &[("cookie", "a"), ("origin", "o")], Some(START)),
            ("/", &[("cookie", "b"), ("origin", "o")], Some(later)),
            ("/", &[("cookie", "b")], None),
            ("/", &[("cookie", "")], None),
            ("/", &[], None),
            ("/?", &[("cookie", "a")], None),
            ("/all", &[], Some(START)),
            ("/all", &[("cookie", "a")], Some(START)),
        ] {
            let recalled = unstored.recall(&key(path), &headers(request));
            let since = recalled.map(|recalled| recalled.since);
            assert_eq!(since, expected, "{path} {request:?}");
        }
    }

    #[test]
    fn a_request_recalls_the_last_of_several_and_forgets_them_all() {
        let mut unstored = Unstored::default();
        let request = &[("cookie", "a"), ("origin", "o")];
        let later = START + Duration::from_secs(1);
        unstored.remember(&key("/"), &variant("cookie", request), later);
        unstored.remember(&key("/"), &variant("origin", request), START);
        unstored.remember(&key("/"), &variant("cookie", &[]), START);
        let recall = |unstored: &Unstored, request| unstored.recall(&key("/"), &headers(request));
        let both = recall(&unstored, request).unwrap();
        assert_eq!(both.since, later);
        let one = recall(&unstored, &[("origin", "o"), ("cookie", "b")]).unwrap();
        let other = recall(&unstored, &[]).unwrap();
        assert!(both.shares_one_with(&one) && one.shares_one_with(&both));
        assert!(!both.shares_one_with(&other));

        unstored.forget(&both);
        assert!(recall(&unstored, request).is_none());
        assert!(recall(&unstored, &[]).is_some(), "it is of other values");
        unstored.forget(&other);
        check_size(&unstored, 0, 0);
    }

    #[test]
    fn a_key_is_forgotten_with_all_its_values() {
        let mut unstored = Unstored::default();
        for value in ["a", "b"] {
            let of_cookie = variant("cookie", &[("cookie", value)]);
            unstored.remember(&key("/"), &of_cookie, START);
        }
        unstored.remember(&key("/"), &Variant::default(), START);
        unstored.remember(&key("/other"), &Variant::default(), START);
        unstored.forget_key(&key("/"));
        let recall = |path| unstored.recall(&key(path), &headers(&[("cookie", "a")]));
        assert!(recall("/").is_none());
        assert!(recall("/other").is_some());
        check_size(&unstored, 1, 1);
    }

    #[test]
    fn the_oldest_of_more_than_10000_goes_first() {
        let mut unstored = Unstored::default();
        let path = |number: usize| key(&format!("/{number}"));
        let none = Variant::default();
        for number in 0..10_000 {
            unstored.remember(&path(number), &none, START);
        }
        // It is not the oldest any more.
        unstored.remember(&path(0), &none, START);
        let has = |unstored: &Unstored, number| {
            let recalled = unstored.recall(&path(number), &HeaderMap::new());
            recalled.is_some()
        };
        assert!((0..10_000).all(|number| has(&unstored, number)));
        for number in 10_000..10_002 {
            unstored.remember(&path(number), &none, START);
        }
        for (number, expected) in [
            (0, true),
            (1, false),
            (2, false),
            (3, true),
            (9_999, true),
            (10_001, true),
        ] {
            assert_eq!(has(&unstored, number), expected, "{number}");
        }
        check_size(&unstored, 10_000, 10_000);
    }

    /// Checks how many responses are remembered and for how many keys, and that
    /// what is kept is no more than these need. A tree has no room to spare.
    #[track_caller]
    fn check_size(unstored: &Unstored, count: usize, keys: usize) {
        assert_eq!(unstored.entries.len(), count);
        assert_eq!(unstored.by_age.len(), count);
        assert_eq!(unstored.lists.len(), keys);
        assert!(unstored.lists.capacity() <= 4 * MAX_REMEMBERED);
        for (&key, lists) in &unstored.lists {
            assert!(lists.capacity() <= 2 * MAX_LISTS);
            for names in lists {
                let names = unstored.hasher.hash_one(names);
                let mut entries = unstored.entries.range(places(key, names..=names));
                assert!(entries.next().is_some(), "a list has no entry");
            }
        }
    }

    #[test]
    fn keys_that_had_many_values_take_no_more_room_than_what_is_left_of_them() {
        let mut unstored = Unstored::default();
        let names = Names::of_vary(&headers(&[("vary", "cookie")])).unwrap();
        let of = |value: usize| {
            let value = HeaderValue::from_str(&value.to_string()).unwrap();
            Variant::of_request(&names, &[(COOKIE, value)].into_iter().collect())
        };
        for round in 0..5 {
            for value in 0..10_000 {
                unstored.remember(&key(&format!("/{round}")), &of(value), START);
            }
            for earlier in 0..round {
                unstored.remember(&key(&format!("/{earlier}")), &of(0), START);
            }
            check_size(&unstored, 10_000, round + 1);
        }
        for round in 0..5 {
            unstored.forget_key(&key(&format!("/{round}")));
        }
        check_size(&unstored, 0, 0);
    }

    #[test]
    fn a_key_has_8_lists_of_names_and_the_oldest_goes_with_its_entries() {
        let mut unstored = Unstored::default();
        let request: Vec<_> = [
            "x-0", "x-1", "x-2", "x-3", "x-4", "x-5", "x-6", "x-7", "x-8",
        ]
        .map(|name| (name, "a"))
        .into();
        let mut remember = |name: &'static str, request: &[(&'static str, &'static str)]| {
            unstored.remember(&key("/"), &variant(name, request), START);
        };
        for &(name, _) in &request[..8] {
            remember(name, &request);
            remember(name, &[(name, "b")]);
        }
        // It is not the oldest any more.
        remember("x-0", &request);
        remember("x-8", &request);
        for &(name, _) in &request {
            for value in ["a", "b"] {
                let expected = name != "x-1" && (name, value) != ("x-8", "b");
                let asked = headers(&[(name, value)]);
                let is_known = unstored.recall(&key("/"), &asked).is_some();
                assert_eq!(is_known, expected, "{name}: {value}");
            }
        }
        check_size(&unstored, 15, 1);
    }
}
