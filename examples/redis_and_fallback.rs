//! 示例 3：Redis 模式与本地内存平滑降级 + 共享底层 KvStore
//!
//! 演示：
//! 1. 优先尝试连接 Redis (`REDIS_URL` 环境变量)，不可达时自动平滑降级为 `LocalMemoryStore`；
//! 2. `DynamicCache` 与业务层 `KvStore` 共享同一个底层存储实例；
//! 3. 非阻塞 `SCAN` 模式匹配 (`keys`) 与版本栅栏保护。
//!
//! 运行方式：
//! ```bash
//! cargo run -p pecs-cache --features redis --example redis_and_fallback
//! ```

use pecs_cache::{cache_policy, CacheConfig, DynamicCache, KvStore};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct SystemDict {
    code: String,
    value: String,
}

cache_policy!(SystemDict, biz = "sys_dict", strategy = Shared, ttl = 600);

async fn init_shared_kv_and_cache() -> (KvStore, Arc<DynamicCache>) {
    let mut cfg = CacheConfig::memory("pecs_demo_");
    cfg.max_capacity = Some(50_000);

    #[cfg(feature = "redis")]
    if let Ok(url) = std::env::var("REDIS_URL") {
        match KvStore::connect_redis(&url).await {
            Ok(kv) => {
                println!("✅ 成功连接 Redis 后端: {url}");
                let cache = Arc::new(DynamicCache::new(Arc::new(kv.clone()), cfg));
                return (kv, cache);
            }
            Err(err) => println!("⚠️ Redis 连接失败 ({err})，自动平滑降级为 LocalMemoryStore"),
        }
    }

    let kv = KvStore::with_memory_capacity(cfg.max_capacity.unwrap_or(100_000));
    let cache = Arc::new(DynamicCache::new(Arc::new(kv.clone()), cfg));
    (kv, cache)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let (kv, cache) = init_shared_kv_and_cache().await;
    println!("🔧 当前运行驱动模式: {:?}", kv.kind());

    // 1. 通过 DynamicCache 加载并缓存公共字典
    let dict = cache
        .get_or_load::<SystemDict, _, _, String>("site_title", || async {
            Ok(Some(SystemDict {
                code: "site_title".into(),
                value: "PECS Microservices".into(),
            }))
        })
        .await?;
    println!("📖 DynamicCache 讀取字典: {dict:?}");

    // 2. 通过共享的 KvStore 执行非阻塞模式扫描与业务计数器操作
    kv.incr("metrics:dict_views", 1).await?;
    let cached_keys = kv.keys(Some("pecs_demo_*")).await?;
    println!("🔍 底层存储中匹配的缓存 Key 列表: {cached_keys:?}");

    // 3. 淘汰缓存并验证底层 Key 已清理
    cache.evict::<SystemDict>("site_title").await?;
    let after_evict = kv.keys(Some("pecs_demo_*")).await?;
    println!("🧹 广播淘汰后剩余缓存 Key: {after_evict:?}");

    Ok(())
}
