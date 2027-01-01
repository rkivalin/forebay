//! The quotas that the routes name, and how large each of them may be.

use crate::config::Config;

/// How many hundredths of the size of the cache the quotas together get at most.
/// It is less than an eviction for the size leaves.
const MOST_PERCENT: u128 = 80;

/// Space of the cache that the objects of some routes are sure of.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Quota {
    pub name: String,
    /// In bytes.
    pub size: u64,
    /// The size of the largest file that counts to it.
    pub max_object: u64,
}

/// The quotas of `config` that a route names, by their names. Where they are
/// together larger than the cache has for them, each is scaled down by the same
/// factor, and that is logged.
pub fn of_routes(config: &Config) -> Vec<Quota> {
    let is_named = |name: &String| {
        let mut routes = config.routes.iter();
        routes.any(|route| route.quota.as_ref() == Some(name))
    };
    let named = config.quotas.iter().filter(|(name, _)| is_named(name));
    let mut quotas: Vec<_> = named
        .map(|(name, quota)| Quota {
            name: name.clone(),
            size: quota.size,
            max_object: quota.max_object.unwrap_or(u64::MAX),
        })
        .collect();
    let most = u128::from(config.cache.size) * MOST_PERCENT / 100;
    let sum: u128 = quotas.iter().map(|quota| u128::from(quota.size)).sum();
    if sum > most {
        for quota in &mut quotas {
            let scaled = u128::from(quota.size) * most / sum;
            quota.size = u64::try_from(scaled).expect("it is smaller than before");
        }
        tracing::warn!(
            sum,
            most,
            "the quotas are together larger than 80% of the cache, and each is scaled down"
        );
    }
    quotas
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The names and the sizes of the quotas of a cache of `size`, each with its
    /// `size` in the file. A route names each but the last, which is `unnamed`.
    fn sizes(size: &str, quotas: &[(&str, &str)]) -> Vec<(String, u64)> {
        let mut text = format!("cache = {{ dir = \"/a\", size = \"{size}\" }}\n");
        for (name, size) in quotas {
            text += &format!("[quota.{name}]\nsize = \"{size}\"\n");
        }
        for (name, _) in quotas.iter().filter(|(name, _)| *name != "unnamed") {
            text += &format!("[[route]]\nupstream = \"a:1\"\nquota = \"{name}\"\n");
        }
        let quotas = of_routes(&text.parse().unwrap());
        let quotas = quotas.into_iter();
        quotas.map(|quota| (quota.name, quota.size)).collect()
    }

    #[test]
    fn the_quotas_together_get_no_more_than_80_percent_of_the_cache() {
        for (size, quotas, expected) in [
            (
                "1MB",
                &[("b", "500kB"), ("a", "300kB")][..],
                &[300_000, 500_000][..],
            ),
            ("1MB", &[("a", "1MB"), ("b", "3MB")], &[200_000, 600_000]),
            ("1MB", &[("a", "801kB")], &[800_000]),
            ("1MB", &[("a", "2kB"), ("b", "799kB")], &[1997, 798_002]),
            (
                "10000000TB",
                &[("a", "18000000TB"), ("b", "18000000TB")],
                &[4_000_000_000_000_000_000; 2],
            ),
            ("1MB", &[("a", "700kB"), ("unnamed", "9GB")], &[700_000]),
        ] {
            let found = sizes(size, quotas);
            let of_all: Vec<_> = found.iter().map(|(_, size)| *size).collect();
            assert_eq!(of_all, expected, "{quotas:?} of {size}");
            assert!(found.is_sorted(), "{found:?}");
        }
    }

    #[test]
    fn a_quota_has_the_largest_object_that_the_file_says_or_none() {
        let text = r#"
            cache = { dir = "/a", size = "1GB" }
            quota = { a = { size = "1MB", max_object = "5kB" }, b = { size = "1MB" } }
            route = [{ upstream = "a:1", quota = "a" }, { upstream = "a:1", quota = "b" }]
        "#;
        let largest = of_routes(&text.parse().unwrap()).into_iter();
        let largest: Vec<_> = largest.map(|quota| quota.max_object).collect();
        assert_eq!(largest, [5000, u64::MAX]);
    }
}
