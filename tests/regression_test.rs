use pecs_cache::{
    cache_policy, cacheable, CacheConfig, CacheEntryConfig, CacheOpts, CacheStore, DynamicCache,
    LocalMemoryStore, Singleflight,
};
use serde::{Deserialize, Serialize};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use tokio::sync::{oneshot, Notify};

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct Record(u32);
cache_policy!(Record, biz = "regression", strategy = Shared, ttl = 300);
struct Tenant;
cache_policy!(Tenant, biz = "tenant", strategy = Tenant);
struct Subject;
cache_policy!(Subject, biz = "subject", strategy = Subject);

#[tokio::test]
async fn cancelled_singleflight_does_not_retain_completed_result() {
    let sf = Singleflight::new();
    let (started_tx, started_rx) = oneshot::channel();
    let leader_sf = sf.clone();
    let leader = tokio::spawn(async move {
        leader_sf
            .execute("key", || async {
                started_tx.send(()).unwrap();
                std::future::pending().await
            })
            .await
    });
    started_rx.await.unwrap();
    let follower_sf = sf.clone();
    let follower = tokio::spawn(async move {
        follower_sf
            .execute("key", || async { Some("first".into()) })
            .await
    });
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while sf.coalesced_calls() == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    leader.abort();
    assert!(leader.await.unwrap_err().is_cancelled());
    assert_eq!(follower.await.unwrap().as_deref(), Some("first"));
    assert_eq!(
        sf.execute("key", || async { Some("second".into()) })
            .await
            .as_deref(),
        Some("second")
    );
}

#[tokio::test]
async fn stale_item_and_null_loads_cannot_refill_after_eviction() {
    for singleflight in [true, false] {
        for old in [Some(Record(1)), None] {
            let store = Arc::new(LocalMemoryStore::new());
            let config = CacheConfig {
                singleflight,
                ..Default::default()
            };
            // Independent engines sharing a backend must also observe invalidation.
            let reader = Arc::new(DynamicCache::new(store.clone(), config.clone()));
            let writer = DynamicCache::new(store.clone(), config);
            let (started_tx, started_rx) = oneshot::channel();
            let (resume_tx, resume_rx) = oneshot::channel();
            let task = tokio::spawn(async move {
                reader
                    .get_or_load_with_ctx::<Record, _, _, ()>("1", &(), || async {
                        started_tx.send(()).unwrap();
                        resume_rx.await.unwrap();
                        Ok(old)
                    })
                    .await
                    .unwrap()
            });
            started_rx.await.unwrap();
            writer.evict::<Record>("1").await.unwrap();
            resume_tx.send(()).unwrap();
            task.await.unwrap();
            assert_eq!(
                store
                    .get(&writer.build_key("regression", "shared", "1"))
                    .await
                    .unwrap(),
                None
            );
            assert_eq!(
                writer
                    .get_or_load::<Record, _, _, ()>("1", || async { Ok(Some(Record(2))) })
                    .await
                    .unwrap(),
                Some(Record(2))
            );
        }
    }
}

#[tokio::test]
async fn stale_page_load_cannot_refill_after_eviction() {
    for singleflight in [true, false] {
        let store = Arc::new(LocalMemoryStore::new());
        let cache = Arc::new(DynamicCache::new(
            store.clone(),
            CacheConfig {
                singleflight,
                ..Default::default()
            },
        ));
        let (started_tx, started_rx) = oneshot::channel();
        let (resume_tx, resume_rx) = oneshot::channel();
        let reader = cache.clone();
        let task = tokio::spawn(async move {
            reader
                .get_or_load_page::<Record, _, _, _, _, _, ()>(&1, &(), || async {
                    started_tx.send(()).unwrap();
                    resume_rx.await.unwrap();
                    Ok(vec![1])
                })
                .await
                .unwrap()
        });
        started_rx.await.unwrap();
        cache.evict_page::<Record>(&()).await.unwrap();
        resume_tx.send(()).unwrap();
        task.await.unwrap();
        assert!(store.is_empty().await);
    }
}

#[tokio::test]
async fn tenant_write_invalidates_privileged_page_but_preserves_other_tenant() {
    let store = Arc::new(LocalMemoryStore::new());
    let cache = DynamicCache::new(store.clone(), CacheConfig::default());
    for ctx in [
        CacheOpts::privileged(),
        CacheOpts::tenant("a"),
        CacheOpts::tenant("b"),
    ] {
        cache
            .get_or_load_page::<Tenant, _, _, _, _, _, ()>(&1, &ctx, || async { Ok(vec![1]) })
            .await
            .unwrap();
    }
    cache
        .evict_page::<Tenant>(&CacheOpts::tenant("a"))
        .await
        .unwrap();
    assert_eq!(store.len().await, 1);
    let key = cache.build_page_key(
        "tenant",
        "tenant:b",
        &pecs_cache::query_fingerprint(&1).unwrap(),
    );
    assert!(store.exists(&key).await.unwrap());
}

#[tokio::test]
async fn subject_eviction_does_not_match_other_subject_prefixes() {
    let store = Arc::new(LocalMemoryStore::new());
    let cache = DynamicCache::new(store.clone(), CacheConfig::default());
    for sub in ["1", "10"] {
        cache
            .get_or_load_page::<Subject, _, _, _, _, _, ()>(
                &1,
                &CacheOpts::subject(sub),
                || async { Ok(vec![1]) },
            )
            .await
            .unwrap();
    }
    cache
        .evict_page::<Subject>(&CacheOpts::subject("1"))
        .await
        .unwrap();
    assert_eq!(store.len().await, 1);
}

struct BadQuery;
impl Serialize for BadQuery {
    fn serialize<S: serde::Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
        Err(serde::ser::Error::custom("deliberate failure"))
    }
}
#[tokio::test]
async fn unserializable_queries_bypass_cache() {
    let store = Arc::new(LocalMemoryStore::new());
    let cache = DynamicCache::new(store.clone(), CacheConfig::default());
    assert!(pecs_cache::query_fingerprint(&BadQuery).is_err());
    for value in [1, 2] {
        let result = cache
            .get_or_load_page::<Record, _, _, _, _, _, ()>(&BadQuery, &(), || async { Ok(value) })
            .await
            .unwrap();
        assert_eq!(result, value);
    }
    assert!(store.is_empty().await);
}

struct Service {
    cache: DynamicCache,
    calls: AtomicUsize,
    entered: Notify,
    release: Notify,
}
impl Service {
    #[cacheable(Record)]
    async fn read(&self, id: u64) -> Result<Record, ()> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.entered.notify_one();
        self.release.notified().await;
        Ok(Record(id as u32))
    }
}
#[tokio::test]
async fn macro_coalesces_concurrent_loads() {
    let service = Arc::new(Service {
        cache: DynamicCache::new(Arc::new(LocalMemoryStore::new()), CacheConfig::default()),
        calls: AtomicUsize::new(0),
        entered: Notify::new(),
        release: Notify::new(),
    });
    let first = service.clone();
    let first = tokio::spawn(async move { first.read(1).await });
    service.entered.notified().await;
    let second = service.clone();
    let second = tokio::spawn(async move { second.read(1).await });
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while service.cache.coalesced_calls() == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    service.release.notify_one();
    assert_eq!(first.await.unwrap(), Ok(Record(1)));
    assert_eq!(second.await.unwrap(), Ok(Record(1)));
    assert_eq!(service.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn expired_counter_restarts_and_capacity_is_enforced() {
    let store = LocalMemoryStore::with_capacity(16);
    store.set("counter", "10", Some(0)).await.unwrap();
    assert_eq!(store.incr_by("counter", 1).await.unwrap(), 1);
    assert_eq!(store.get("counter").await.unwrap().as_deref(), Some("1"));
    for i in 0..100 {
        store.incr_by(&i.to_string(), 1).await.unwrap();
    }
    assert!(store.len().await <= 16);
}

#[test]
fn entry_defaults_match_deserialization() {
    assert_eq!(
        CacheEntryConfig::default(),
        serde_json::from_str::<CacheEntryConfig>("{}").unwrap()
    );
}

struct MinimalStore;
#[async_trait::async_trait]
impl CacheStore for MinimalStore {
    async fn get(&self, _: &str) -> pecs_cache::CacheResult<Option<String>> {
        Ok(None)
    }
    async fn set(&self, _: &str, _: &str, _: Option<u64>) -> pecs_cache::CacheResult<()> {
        Ok(())
    }
    async fn del(&self, _: &str) -> pecs_cache::CacheResult<()> {
        Ok(())
    }
    async fn exists(&self, _: &str) -> pecs_cache::CacheResult<bool> {
        Ok(false)
    }
}
#[tokio::test]
async fn unsupported_prefix_eviction_returns_error() {
    assert!(MinimalStore.del_prefix("scope").await.is_err());
}

#[tokio::test]
async fn post_eviction_reader_does_not_join_old_flight() {
    let cache = Arc::new(DynamicCache::new(
        Arc::new(LocalMemoryStore::new()),
        CacheConfig::default(),
    ));
    let reader = cache.clone();
    let (started_tx, started_rx) = oneshot::channel();
    let (resume_tx, resume_rx) = oneshot::channel();
    let task = tokio::spawn(async move {
        reader
            .get_or_load::<Record, _, _, ()>("1", || async {
                started_tx.send(()).unwrap();
                resume_rx.await.unwrap();
                Ok(Some(Record(1)))
            })
            .await
            .unwrap()
    });
    started_rx.await.unwrap();
    cache.evict::<Record>("1").await.unwrap();
    let fresh = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        cache.get_or_load::<Record, _, _, ()>("1", || async { Ok(Some(Record(2))) }),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(fresh, Some(Record(2)));
    resume_tx.send(()).unwrap();
    task.await.unwrap();
    let cached = cache
        .get_or_load::<Record, _, _, ()>("1", || async { panic!("fresh value must stay cached") })
        .await
        .unwrap();
    assert_eq!(cached, Some(Record(2)));
}

#[tokio::test]
async fn required_value_ignores_negative_cache_entry() {
    let cache = DynamicCache::new(Arc::new(LocalMemoryStore::new()), CacheConfig::default());
    cache.set_null_with_ctx::<Record>("1", &()).await.unwrap();
    let value = cache
        .get_or_load_value_with_ctx::<Record, _, _, ()>("1", &(), || async { Ok(Record(2)) })
        .await
        .unwrap();
    assert_eq!(value, Record(2));
}

struct UnavailableRevision {
    unsupported: bool,
    writes: AtomicUsize,
}
#[async_trait::async_trait]
impl CacheStore for UnavailableRevision {
    async fn revision(
        &self,
        _: &str,
    ) -> pecs_cache::CacheResult<Option<pecs_cache::CacheRevision>> {
        if self.unsupported {
            Ok(None)
        } else {
            Err(pecs_cache::CacheError::backend("offline"))
        }
    }
    async fn get(&self, _: &str) -> pecs_cache::CacheResult<Option<String>> {
        Err(pecs_cache::CacheError::backend("offline"))
    }
    async fn set(&self, _: &str, _: &str, _: Option<u64>) -> pecs_cache::CacheResult<()> {
        self.writes.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
    async fn del(&self, _: &str) -> pecs_cache::CacheResult<()> {
        Ok(())
    }
    async fn exists(&self, _: &str) -> pecs_cache::CacheResult<bool> {
        Ok(false)
    }
}

#[tokio::test]
async fn unavailable_revision_coalesces_detail_and_page_without_writing() {
    for unsupported in [true, false] {
        for page in [true, false] {
            let store = Arc::new(UnavailableRevision {
                unsupported,
                writes: AtomicUsize::new(0),
            });
            let cache = Arc::new(DynamicCache::new(store.clone(), CacheConfig::default()));
            let calls = Arc::new(AtomicUsize::new(0));
            let release = Arc::new(Notify::new());
            let mut tasks = Vec::new();
            for _ in 0..16 {
                let (cache, calls, release) = (cache.clone(), calls.clone(), release.clone());
                tasks.push(tokio::spawn(async move {
                    if page {
                        cache
                            .get_or_load_page::<Record, _, _, _, _, _, ()>(&1, &(), || async {
                                calls.fetch_add(1, Ordering::SeqCst);
                                release.notified().await;
                                Ok(Record(7))
                            })
                            .await
                            .unwrap()
                    } else {
                        cache
                            .get_or_load_value_with_ctx::<Record, _, _, ()>("1", &(), || async {
                                calls.fetch_add(1, Ordering::SeqCst);
                                release.notified().await;
                                Ok(Record(7))
                            })
                            .await
                            .unwrap()
                    }
                }));
            }
            tokio::time::timeout(std::time::Duration::from_secs(3), async {
                while cache.coalesced_calls() < 15 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            assert_eq!(calls.load(Ordering::SeqCst), 1);
            release.notify_one();
            for task in tasks {
                assert_eq!(task.await.unwrap(), Record(7));
            }
            assert_eq!(store.writes.load(Ordering::SeqCst), 0);
        }
    }
}

#[tokio::test]
async fn unrelated_business_eviction_preserves_flight_and_writeback() {
    let store = Arc::new(LocalMemoryStore::new());
    let cache = Arc::new(DynamicCache::new(store.clone(), CacheConfig::default()));
    let (started_tx, started_rx) = oneshot::channel();
    let (resume_tx, resume_rx) = oneshot::channel();
    let first = cache.clone();
    let first = tokio::spawn(async move {
        first
            .get_or_load::<Record, _, _, ()>("1", || async {
                started_tx.send(()).unwrap();
                resume_rx.await.unwrap();
                Ok(Some(Record(7)))
            })
            .await
            .unwrap()
    });
    started_rx.await.unwrap();
    for _ in 0..20 {
        cache
            .evict_page::<Tenant>(&CacheOpts::tenant("a"))
            .await
            .unwrap();
    }
    let second = cache.clone();
    let second = tokio::spawn(async move {
        second
            .get_or_load::<Record, _, _, ()>("1", || async { panic!("must join existing flight") })
            .await
            .unwrap()
    });
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        while cache.coalesced_calls() == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    resume_tx.send(()).unwrap();
    assert_eq!(first.await.unwrap(), Some(Record(7)));
    assert_eq!(second.await.unwrap(), Some(Record(7)));
    assert!(store
        .exists(&cache.build_key("regression", "shared", "1"))
        .await
        .unwrap());
    cache.del_prefix("").await.unwrap();
    assert!(!store
        .exists(&cache.build_key("regression", "shared", "1"))
        .await
        .unwrap());
}
