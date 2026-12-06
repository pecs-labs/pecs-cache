//! 便捷工厂与管理器构建器

use crate::config::CacheConfig;
use crate::dynamic::DynamicCache;
use crate::error::CacheResult;
use crate::kv::KvStore;
use crate::selection::select_kv_store;
use crate::traits::CacheStore;
use std::sync::Arc;

/// 快速根据配置初始化 DynamicCache 实例
///
/// 后端由 `config.backend`（auto | memory | redis）决定，Redis 连接参数取自 `config.redis_url`；
/// 期望 Redis 但不可用时按 `config.on_redis_unavailable`（fallback | fail）处理。
pub async fn create_dynamic_cache(config: CacheConfig) -> CacheResult<Arc<DynamicCache>> {
    let redis_url = config
        .redis_url
        .as_deref()
        .map(str::trim)
        .filter(|u| !u.is_empty())
        .map(str::to_string);

    let kv = select_kv_store(
        config.backend,
        config.on_redis_unavailable,
        redis_url.is_some(),
        config.max_capacity,
        || connect_redis(redis_url.unwrap_or_default()),
    )
    .await?;

    let store: Arc<dyn CacheStore> = Arc::new(kv);
    Ok(Arc::new(DynamicCache::new(store, config)))
}

#[cfg(feature = "redis")]
async fn connect_redis(url: String) -> CacheResult<KvStore> {
    KvStore::connect_redis(&url).await
}

#[cfg(not(feature = "redis"))]
async fn connect_redis(_url: String) -> CacheResult<KvStore> {
    Err(crate::error::CacheError::config(
        "当前编译未开启 `redis` feature，无法使用 Redis 缓存后端",
    ))
}
