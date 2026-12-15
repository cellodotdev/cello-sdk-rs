//! Environment access. All environment reads go through [`EnvLookup`] so tests can inject
//! values: `std::env::set_var` is unsafe in edition 2024 and this crate forbids unsafe code.

use std::sync::Arc;

/// Looks up an environment variable; an empty value counts as unset.
pub(crate) type EnvLookup = Arc<dyn Fn(&str) -> Option<String> + Send + Sync>;

/// The lookup that reads the process environment.
pub(crate) fn process_env() -> EnvLookup {
    Arc::new(|key| std::env::var(key).ok().filter(|v| !v.is_empty()))
}

/// A lookup over a fixed map, for tests.
#[cfg(any(test, feature = "testkit"))]
pub(crate) fn map_env(map: std::collections::HashMap<&str, &str>) -> EnvLookup {
    let map: std::collections::HashMap<String, String> = map
        .into_iter()
        .map(|(k, v)| (k.to_owned(), v.to_owned()))
        .collect();
    Arc::new(move |key| map.get(key).cloned().filter(|v| !v.is_empty()))
}
