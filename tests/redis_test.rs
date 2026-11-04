#![cfg(feature = "redis")]
use pecs_cache::{CacheStore, RedisStore};

/// Run against a disposable Redis: PECS_CACHE_TEST_REDIS_URL=redis://127.0.0.1:6379/0
#[tokio::test]
#[ignore = "requires PECS_CACHE_TEST_REDIS_URL pointing to a disposable Redis"]
async fn redis_revision_fencing_and_literal_prefix() {
    let url = std::env::var("PECS_CACHE_TEST_REDIS_URL").expect("provide disposable Redis URL");
    let reader = RedisStore::connect(&url).await.unwrap();
    let writer = RedisStore::connect(&url).await.unwrap();
    let prefix = format!("pecs-regression:{}:", uuid::Uuid::new_v4());
    let key = format!("{prefix}[literal]*?\\:1");
    let neighbor = format!("{prefix}other:1");
    let revision = reader.revision(&key).await.unwrap().unwrap();
    assert!(reader
        .set_if_revision(&key, "old", Some(60), &revision)
        .await
        .unwrap());
    writer.del(&key).await.unwrap();
    assert!(!reader
        .set_if_revision(&key, "stale", Some(60), &revision)
        .await
        .unwrap());
    assert_eq!(reader.get(&key).await.unwrap(), None);
    let revision = reader.revision(&key).await.unwrap().unwrap();
    writer.set(&key, "value", Some(60)).await.unwrap();
    writer.set(&neighbor, "neighbor", Some(60)).await.unwrap();
    assert_eq!(
        writer
            .del_prefix(&format!("{prefix}[literal]*?\\:"))
            .await
            .unwrap(),
        1
    );
    assert!(!reader
        .set_if_revision(&key, "stale", Some(60), &revision)
        .await
        .unwrap());
    assert_eq!(
        reader.get(&neighbor).await.unwrap().as_deref(),
        Some("neighbor")
    );
    let item = format!("{prefix}a:detail:id:1:shared");
    let other_page = format!("{prefix}b:page:");
    let revision = reader.revision(&item).await.unwrap().unwrap();
    writer.del_prefix(&other_page).await.unwrap();
    assert!(reader
        .set_if_revision(&item, "fresh", Some(60), &revision)
        .await
        .unwrap());
    writer
        .del_prefix(&format!("{prefix}a:detail:id:1:"))
        .await
        .unwrap();
    assert!(!reader
        .set_if_revision(&item, "stale", Some(60), &revision)
        .await
        .unwrap());
    let revision = reader.revision(&item).await.unwrap().unwrap();
    writer.del_prefix(&prefix).await.unwrap();
    assert!(!reader
        .set_if_revision(&item, "stale", Some(60), &revision)
        .await
        .unwrap());
}
