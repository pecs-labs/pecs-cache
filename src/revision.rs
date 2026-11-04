//! Backend revision snapshots and shared in-memory invalidation bookkeeping.
use std::collections::HashMap;

/// Opaque snapshot of one cache namespace. `None` from CacheStore means unsupported.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CacheRevision {
    pub scope: String,
    pub token: String,
}

/// Preserve existing data keys while grouping detail/page invalidations by business.
pub fn revision_scope(key: &str) -> String {
    let end = [":detail:", ":page:"]
        .iter()
        .filter_map(|marker| key.find(marker))
        .min();
    end.map_or_else(
        || "raw".to_owned(),
        |end| format!("business:{}", &key[..end]),
    )
}

/// Prefixes above the business boundary conservatively invalidate all namespaces.
pub fn invalidation_scope(key: &str, prefix: bool) -> Option<String> {
    if prefix && !key.contains(":detail:") && !key.contains(":page:") {
        None
    } else {
        Some(revision_scope(key))
    }
}

/// Hold an outer write lock through deletion, and a read lock through conditional set.
#[derive(Default)]
pub struct RevisionClock {
    global: u64,
    scopes: HashMap<String, u64>,
}
impl RevisionClock {
    pub fn snapshot(&self, key: &str) -> CacheRevision {
        let scope = revision_scope(key);
        let token = format!(
            "{}:{}",
            self.global,
            self.scopes.get(&scope).copied().unwrap_or(0)
        );
        CacheRevision { scope, token }
    }
    pub fn invalidate(&mut self, key: &str, prefix: bool) {
        if let Some(scope) = invalidation_scope(key, prefix) {
            let value = self.scopes.entry(scope).or_default();
            *value = value.wrapping_add(1);
        } else {
            self.global = self.global.wrapping_add(1);
            self.scopes.clear();
        }
    }
}
