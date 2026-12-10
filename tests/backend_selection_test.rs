//! 后端选择：模式 × Redis 可用性 × 降级策略

use pecs_cache::{
    select_kv_store, BackendMode, CacheConfig, CacheError, KvStore, RedisUnavailablePolicy,
};
use std::sync::atomic::{AtomicBool, Ordering};

use BackendMode::*;
use RedisUnavailablePolicy::*;

/// 模拟 Redis：成功时返回一个打了标记的存储，便于断言确实选中了它
async fn fake_redis_ok() -> pecs_cache::CacheResult<KvStore> {
    let kv = KvStore::new_memory();
    kv.set("__marker", "redis").await?;
    Ok(kv)
}

async fn fake_redis_down() -> pecs_cache::CacheResult<KvStore> {
    Err(CacheError::backend("connection refused"))
}

async fn picked_redis(kv: &KvStore) -> bool {
    kv.get("__marker").await.unwrap().as_deref() == Some("redis")
}

#[tokio::test]
async fn memory_mode_never_connects_even_if_redis_enabled() {
    let called = AtomicBool::new(false);
    let kv = select_kv_store(Memory, Fail, true, None, || async {
        called.store(true, Ordering::SeqCst);
        fake_redis_ok().await
    })
    .await
    .unwrap();
    assert!(!called.load(Ordering::SeqCst));
    assert!(!picked_redis(&kv).await);
}

#[tokio::test]
async fn auto_mode_uses_memory_when_redis_disabled() {
    let called = AtomicBool::new(false);
    let kv = select_kv_store(Auto, Fail, false, None, || async {
        called.store(true, Ordering::SeqCst);
        fake_redis_ok().await
    })
    .await
    .unwrap();
    assert!(!called.load(Ordering::SeqCst));
    assert!(!picked_redis(&kv).await);
}

#[tokio::test]
async fn auto_and_redis_modes_pick_redis_when_reachable() {
    for mode in [Auto, Redis] {
        let kv = select_kv_store(mode, Fail, true, None, fake_redis_ok)
            .await
            .unwrap();
        assert!(picked_redis(&kv).await, "mode={mode}");
    }
}

#[tokio::test]
async fn fallback_policy_degrades_to_memory() {
    for (mode, enabled) in [(Redis, true), (Redis, false), (Auto, true)] {
        let kv = select_kv_store(mode, Fallback, enabled, Some(10), fake_redis_down)
            .await
            .unwrap();
        assert!(kv.is_memory() && !picked_redis(&kv).await, "mode={mode}");
    }
}

#[tokio::test]
async fn fail_policy_errors_when_redis_unavailable() {
    for (mode, enabled) in [(Redis, true), (Redis, false), (Auto, true)] {
        let res = select_kv_store(mode, Fail, enabled, None, fake_redis_down).await;
        assert!(res.is_err(), "mode={mode} enabled={enabled}");
    }
}

#[test]
fn config_parsing_is_tolerant_but_rejects_typos() {
    let cfg: CacheConfig = serde_json::from_str(r#"{"backend":" Redis "}"#).unwrap();
    assert_eq!(cfg.backend, Redis);
    assert_eq!(cfg.on_redis_unavailable, Fallback);

    let cfg: CacheConfig =
        serde_json::from_str(r#"{"backend":"","on_redis_unavailable":"fail"}"#).unwrap();
    assert_eq!(cfg.backend, Auto);
    assert_eq!(cfg.on_redis_unavailable, Fail);

    assert_eq!(CacheConfig::default().backend, Auto);
    assert!(serde_json::from_str::<CacheConfig>(r#"{"backend":"redsi"}"#).is_err());
    assert!(serde_json::from_str::<CacheConfig>(r#"{"on_redis_unavailable":"x"}"#).is_err());
}

#[test]
fn optional_override_treats_empty_as_inherit() {
    #[derive(serde::Deserialize)]
    struct Kv {
        #[serde(default, deserialize_with = "pecs_cache::deserialize_opt_backend_mode")]
        backend: Option<BackendMode>,
    }
    let parse = |s: &str| serde_json::from_str::<Kv>(s).unwrap().backend;
    assert_eq!(parse(r#"{}"#), None);
    assert_eq!(parse(r#"{"backend":""}"#), None);
    assert_eq!(parse(r#"{"backend":"memory"}"#), Some(Memory));
}
