use pecs_cache::{
    cache_policy, CacheConfig, CacheEngine, CacheResult, CacheRevision, CacheStore, DynamicCache,
    LocalMemoryStore, SimpleContext,
};
use serde::{Deserialize, Serialize};
use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc,
};
use tokio::sync::Notify;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Record {
    title: String,
}
cache_policy!(Record, biz = "engine_record", strategy = Subject, ttl = 60);

fn record(title: &str) -> Record {
    Record { title: title.to_owned() }
}

fn engine() -> CacheEngine {
    CacheEngine::new(Arc::new(DynamicCache::new(
        Arc::new(LocalMemoryStore::new()),
        CacheConfig::default(),
    )))
}

#[tokio::test]
async fn committed_snapshot_is_read_without_db_and_other_scopes_are_evicted() {
    let engine = engine();
    let a = SimpleContext::new().with_user_id("a");
    let b = SimpleContext::new().with_user_id("b");
    for ctx in [&a, &b] {
        engine.get_or_load("one", ctx, || async {
            Ok::<_, String>(Some(record("old")))
        }).await.unwrap();
        engine.get_or_load_page::<Record, _, _, _, _, _, _>(&1_u32, ctx, || async {
            Ok::<_, String>(vec![record("old")])
        }).await.unwrap();
    }
    assert!(engine.publish_committed("one", &record("new"), &a, true).await.unwrap());
    let hit = engine.get_or_load::<Record, _, _, String>("one", &a, || async {
        panic!("committed data must hit cache")
    }).await.unwrap();
    assert_eq!(hit, Some(record("new")));
    let other = engine.get_or_load::<Record, _, _, String>("one", &b, || async {
        Ok(None)
    }).await.unwrap();
    assert_eq!(other, None);
    for ctx in [&a, &b] {
        let page = engine.get_or_load_page::<Record, _, _, _, _, _, _>(&1_u32, ctx, || async {
            Ok::<_, String>(vec![record("fresh page")])
        }).await.unwrap();
        assert_eq!(page, vec![record("fresh page")]);
    }
}

#[tokio::test]
async fn old_loader_cannot_overwrite_committed_snapshot() {
    let engine = engine();
    let started = Arc::new(Notify::new());
    let resume = Arc::new(Notify::new());
    let reader = {
        let engine = engine.clone();
        let started = started.clone();
        let resume = resume.clone();
        tokio::spawn(async move {
            let ctx = SimpleContext::new().with_user_id("a");
            engine.get_or_load("one", &ctx, || async {
                started.notify_one();
                resume.notified().await;
                Ok::<_, String>(Some(record("old")))
            }).await.unwrap()
        })
    };
    started.notified().await;
    let ctx = SimpleContext::new().with_user_id("a");
    assert!(engine.publish_committed("one", &record("new"), &ctx, false).await.unwrap());
    resume.notify_one();
    assert_eq!(reader.await.unwrap(), Some(record("old")));
    let latest = engine.get_or_load::<Record, _, _, String>("one", &ctx, || async {
        panic!("old loader must not overwrite new cache")
    }).await.unwrap();
    assert_eq!(latest, Some(record("new")));
    engine.invalidate_committed::<Record>("one", &ctx, true).await.unwrap();
    assert_eq!(engine.get_or_load::<Record, _, _, String>("one", &ctx, || async {
        Ok(None)
    }).await.unwrap(), None);
}

#[tokio::test]
async fn cache_disabled_or_missing_subject_bypasses_publication() {
    let ctx = SimpleContext::new().with_user_id("a");
    let anonymous = SimpleContext::new();
    let engine = engine();
    assert!(!engine.publish_committed("one", &record("private"), &anonymous, false).await.unwrap());
    assert_eq!(engine.get_or_load::<Record, _, _, String>("one", &ctx, || async {
        Ok(None)
    }).await.unwrap(), None);
    let mut config = CacheConfig::default();
    config.enable = false;
    let disabled = CacheEngine::new(Arc::new(DynamicCache::new(
        Arc::new(LocalMemoryStore::new()), config,
    )));
    assert!(!disabled.publish_committed("one", &record("private"), &ctx, false).await.unwrap());
    assert_eq!(disabled.get_or_load("one", &ctx, || async {
        Ok::<_, String>(Some(record("db")))
    }).await.unwrap(), Some(record("db")));
}

struct CountingStore {
    inner: LocalMemoryStore,
    reads: AtomicUsize,
    revisions: AtomicUsize,
    unavailable: AtomicBool,
}

#[async_trait::async_trait]
impl CacheStore for CountingStore {
    async fn get(&self, key: &str) -> CacheResult<Option<String>> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        if self.unavailable.load(Ordering::SeqCst) {
            return Err(pecs_cache::CacheError::backend("cache unavailable"));
        }
        CacheStore::get(&self.inner, key).await
    }
    async fn revision(&self, key: &str) -> CacheResult<Option<CacheRevision>> {
        self.revisions.fetch_add(1, Ordering::SeqCst);
        if self.unavailable.load(Ordering::SeqCst) {
            return Err(pecs_cache::CacheError::backend("cache unavailable"));
        }
        CacheStore::revision(&self.inner, key).await
    }
    async fn set_if_revision(&self, key: &str, value: &str, ttl: Option<u64>, revision: &CacheRevision) -> CacheResult<bool> {
        CacheStore::set_if_revision(&self.inner, key, value, ttl, revision).await
    }
    async fn set(&self, key: &str, value: &str, ttl: Option<u64>) -> CacheResult<()> {
        CacheStore::set(&self.inner, key, value, ttl).await
    }
    async fn del(&self, key: &str) -> CacheResult<()> {
        CacheStore::del(&self.inner, key).await
    }
    async fn exists(&self, key: &str) -> CacheResult<bool> {
        CacheStore::exists(&self.inner, key).await
    }
    async fn del_prefix(&self, prefix: &str) -> CacheResult<usize> {
        CacheStore::del_prefix(&self.inner, prefix).await
    }
}

#[tokio::test]
async fn hot_detail_and_page_hits_use_one_get_and_no_revision() {
    let store = Arc::new(CountingStore {
        inner: LocalMemoryStore::new(),
        reads: AtomicUsize::new(0),
        revisions: AtomicUsize::new(0),
        unavailable: AtomicBool::new(false),
    });
    let engine = CacheEngine::new(Arc::new(DynamicCache::new(store.clone(), CacheConfig::default())));
    let ctx = SimpleContext::new().with_user_id("a");
    engine.get_or_load("one", &ctx, || async {
        Ok::<_, String>(Some(record("one")))
    }).await.unwrap();
    engine.get_or_load_page::<Record, _, _, _, _, _, _>(&1_u32, &ctx, || async {
        Ok::<_, String>(vec![record("page")])
    }).await.unwrap();
    store.reads.store(0, Ordering::SeqCst);
    store.revisions.store(0, Ordering::SeqCst);
    engine.get_or_load::<Record, _, _, String>("one", &ctx, || async {
        panic!("must hit")
    }).await.unwrap();
    engine.get_or_load_page::<Record, _, _, Vec<Record>, _, _, String>(&1_u32, &ctx, || async {
        panic!("must hit")
    }).await.unwrap();
    assert_eq!(store.reads.load(Ordering::SeqCst), 2);
    assert_eq!(store.revisions.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn distinct_key_loaders_share_bounded_concurrency() {
    let engine = engine();
    let active = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let mut jobs = Vec::new();
    for i in 0..48 {
        let engine = engine.clone();
        let active = active.clone();
        let peak = peak.clone();
        jobs.push(tokio::spawn(async move {
            let ctx = SimpleContext::new().with_user_id("a");
            engine.get_or_load(i.to_string(), &ctx, || async {
                let n = active.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(n, Ordering::SeqCst);
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                active.fetch_sub(1, Ordering::SeqCst);
                Ok::<_, String>(Some(record("loaded")))
            }).await.unwrap()
        }));
    }
    for job in jobs {
        assert_eq!(job.await.unwrap(), Some(record("loaded")));
    }
    assert_eq!(active.load(Ordering::SeqCst), 0);
    assert!(peak.load(Ordering::SeqCst) <= 16);
}

#[tokio::test]
async fn unavailable_cache_falls_back_without_unfenced_backfill() {
    let store = Arc::new(CountingStore {
        inner: LocalMemoryStore::new(),
        reads: AtomicUsize::new(0),
        revisions: AtomicUsize::new(0),
        unavailable: AtomicBool::new(true),
    });
    let engine = CacheEngine::new(Arc::new(DynamicCache::new(store.clone(), CacheConfig::default())));
    let ctx = SimpleContext::new().with_user_id("a");
    let result = engine.get_or_load("one", &ctx, || async {
        Ok::<_, String>(Some(record("during outage")))
    }).await.unwrap();
    assert_eq!(result, Some(record("during outage")));
    store.unavailable.store(false, Ordering::SeqCst);
    let fresh = engine.get_or_load("one", &ctx, || async {
        Ok::<_, String>(Some(record("after outage")))
    }).await.unwrap();
    assert_eq!(fresh, Some(record("after outage")));
}
