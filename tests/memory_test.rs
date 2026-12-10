use pecs_cache::{CacheExt, LocalMemoryStore};
use serde::{Deserialize, Serialize};
use std::time::Duration;
use tokio::time::sleep;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct DemoItem {
    id: u64,
    name: String,
}

#[tokio::test]
async fn test_memory_basic_and_json() {
    let store = LocalMemoryStore::new();

    // 基础字符串读写
    store.set("test:k1", "val1", None).await.unwrap();
    assert_eq!(
        store.get("test:k1").await.unwrap(),
        Some("val1".to_string())
    );
    assert!(store.exists("test:k1").await.unwrap());

    // 删除
    store.del("test:k1").await.unwrap();
    assert_eq!(store.get("test:k1").await.unwrap(), None);
    assert!(!store.exists("test:k1").await.unwrap());

    // JSON 读写
    let item = DemoItem {
        id: 42,
        name: "Alice".to_string(),
    };
    store.set_json("test:item:42", &item, None).await.unwrap();
    let loaded: Option<DemoItem> = store.get_json("test:item:42").await.unwrap();
    assert_eq!(loaded, Some(item));
}

#[tokio::test]
async fn test_memory_ttl_expiration() {
    let store = LocalMemoryStore::new();

    // 设置 1 秒过期
    store.set("temp_key", "temporary", Some(1)).await.unwrap();
    assert_eq!(
        store.get("temp_key").await.unwrap(),
        Some("temporary".to_string())
    );

    // 等待 1.1 秒
    sleep(Duration::from_millis(1100)).await;
    assert_eq!(store.get("temp_key").await.unwrap(), None);
    assert!(!store.exists("temp_key").await.unwrap());
}

#[tokio::test]
async fn test_memory_del_prefix() {
    let store = LocalMemoryStore::new();

    store.set("order:page:1", "p1", None).await.unwrap();
    store.set("order:page:2", "p2", None).await.unwrap();
    store.set("order:detail:1", "d1", None).await.unwrap();
    store.set("user:profile:1", "u1", None).await.unwrap();

    // 批量删除前缀 "order:page:"
    let deleted = store.del_prefix("order:page:").await.unwrap();
    assert_eq!(deleted, 2);

    assert_eq!(store.get("order:page:1").await.unwrap(), None);
    assert_eq!(store.get("order:page:2").await.unwrap(), None);
    assert_eq!(
        store.get("order:detail:1").await.unwrap(),
        Some("d1".to_string())
    );
    assert_eq!(
        store.get("user:profile:1").await.unwrap(),
        Some("u1".to_string())
    );
}

#[tokio::test]
async fn test_memory_incr_by() {
    let store = LocalMemoryStore::new();

    assert_eq!(store.incr_by("counter", 1).await.unwrap(), 1);
    assert_eq!(store.incr_by("counter", 5).await.unwrap(), 6);
    assert_eq!(store.incr_by("counter", -2).await.unwrap(), 4);
}

#[tokio::test]
async fn test_kv_store_and_rich_data_structures() {
    let kv = pecs_cache::KvStore::new_memory();
    assert!(kv.is_memory());

    // String & Batch
    assert!(kv.set_nx("nx_key", "v1", Some(60)).await.unwrap());
    assert!(!kv.set_nx("nx_key", "v2", None).await.unwrap());
    assert_eq!(
        kv.getset("nx_key", "v3").await.unwrap().as_deref(),
        Some("v1")
    );
    kv.mset(&[("mk1", "mv1"), ("mk2", "mv2")]).await.unwrap();
    assert_eq!(
        kv.mget(&["mk1", "mk2", "missing"]).await.unwrap(),
        vec![Some("mv1".into()), Some("mv2".into()), None]
    );
    assert_eq!(kv.del_many(&["mk1", "mk2", "missing"]).await.unwrap(), 2);

    // Hash
    assert!(kv.hset("h:1", "f1", "val1").await.unwrap());
    assert!(!kv.hset("h:1", "f1", "val2").await.unwrap());
    assert_eq!(kv.hget("h:1", "f1").await.unwrap().as_deref(), Some("val2"));
    assert!(kv.hexists("h:1", "f1").await.unwrap());
    assert_eq!(kv.hlen("h:1").await.unwrap(), 1);
    assert!(kv.hdel("h:1", "f1").await.unwrap());

    // List
    assert_eq!(kv.rpush("l:1", "a").await.unwrap(), 1);
    assert_eq!(kv.rpush("l:1", "b").await.unwrap(), 2);
    assert_eq!(kv.lpush("l:1", "z").await.unwrap(), 3);
    assert_eq!(kv.lrange("l:1", 0, -1).await.unwrap(), vec!["z", "a", "b"]);
    assert_eq!(kv.lpop("l:1").await.unwrap().as_deref(), Some("z"));
    assert_eq!(kv.rpop("l:1").await.unwrap().as_deref(), Some("b"));

    // Set
    assert!(kv.sadd("s:1", "m1").await.unwrap());
    assert!(!kv.sadd("s:1", "m1").await.unwrap());
    assert!(kv.sismember("s:1", "m1").await.unwrap());
    assert_eq!(kv.scard("s:1").await.unwrap(), 1);
    assert!(kv.srem("s:1", "m1").await.unwrap());

    // Wrongtype check
    kv.hset("wrong:key", "f", "v").await.unwrap();
    assert!(kv.get("wrong:key").await.is_err());
}

#[tokio::test]
async fn atomic_counter_keeps_original_expiry_and_reclaims_memory() {
    let store = pecs_cache::KvStore::new_memory();
    let mut tasks = tokio::task::JoinSet::new();
    for _ in 0..32 {
        let store = store.clone();
        tasks.spawn(async move { store.incr_with_ttl("budget", 1, 1).await.unwrap() });
    }
    let mut counts = Vec::new();
    while let Some(result) = tasks.join_next().await {
        counts.push(result.unwrap());
    }
    counts.sort_unstable();
    assert_eq!(counts, (1..=32).collect::<Vec<_>>());
    assert_eq!(store.incr_with_ttl("budget", 1, 30).await.unwrap(), 33);
    assert!(store.ttl("budget").await.unwrap().unwrap() <= 1);
    sleep(Duration::from_millis(1100)).await;
    assert_eq!(store.cleanup_expired().await, 1);
    assert_eq!(store.incr_with_ttl("budget", 1, 30).await.unwrap(), 1);
}
