//! 示例 2：声明式策略缓存 (DynamicCache) 与 AOP 切面属性宏
//!
//! 演示：
//! 1. `cache_policy!` 绑定实体隔离策略（Shared 共享 / Subject 用户隔离）；
//! 2. `#[cacheable]`、`#[cache_page]`、`#[cache_evict]` 零样板切面；
//! 3. 管理员特权代操作 (`with_owner`) 跨隔离域精准淘汰；
//! 4. 防穿透空值哨兵与统计指标可观测性。
//!
//! 运行方式：
//! ```bash
//! cargo run -p pecs-cache --example declarative_cache
//! ```

use pecs_cache::{
    cache_evict, cache_page, cache_policy, cacheable, CacheConfig, CacheOpts, DynamicCache, KvStore,
};
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct UserOrder {
    pub id: u64,
    pub owner_uid: String,
    pub amount_cents: u64,
}

// 声明订单实体采用 Subject（用户级私有）隔离策略，默认 TTL 300 秒
cache_policy!(UserOrder, biz = "user_order", strategy = Subject, ttl = 300);

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderQuery {
    pub page: u32,
    pub status: String,
}

pub struct OrderService {
    pub cache: Arc<DynamicCache>,
    pub db_hits: Arc<AtomicUsize>,
}

impl OrderService {
    /// 查询单条订单详情（支持 Option 返回值与防穿透空值占位缓存）
    #[cacheable(UserOrder, id = id, optional)]
    pub async fn get_order(&self, id: u64, ctx: &CacheOpts) -> Result<Option<UserOrder>, String> {
        self.db_hits.fetch_add(1, Ordering::SeqCst);
        if id == 404 {
            return Ok(None);
        }
        Ok(Some(UserOrder {
            id,
            owner_uid: ctx.subject.clone().unwrap_or_default(),
            amount_cents: 9900,
        }))
    }

    /// 分页查询当前用户订单列表
    #[cache_page(UserOrder)]
    pub async fn list_orders(
        &self,
        query: OrderQuery,
        ctx: &CacheOpts,
    ) -> Result<Vec<UserOrder>, String> {
        self.db_hits.fetch_add(1, Ordering::SeqCst);
        Ok(vec![UserOrder {
            id: 1,
            owner_uid: ctx.subject.clone().unwrap_or_default(),
            amount_cents: 9900,
        }])
    }

    /// 管理员后台代客修改订单：自动广播清空该 ID 所有 Scope 详情，并精准失效真实属主分页
    #[cache_evict(UserOrder, id = id, all, owner = owner_uid)]
    pub async fn admin_update_order(&self, id: u64, owner_uid: &str) -> Result<(), String> {
        Ok(())
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let kv = Arc::new(KvStore::new_memory());
    let cache = Arc::new(DynamicCache::new(kv, CacheConfig::memory("demo_")));
    let svc = OrderService {
        cache: cache.clone(),
        db_hits: Arc::new(AtomicUsize::new(0)),
    };

    let alice_ctx = CacheOpts::uid("alice");

    // 1. 首次查询查库，二次查询直接命中 Subject 隔离缓存
    let o1 = svc.get_order(1, &alice_ctx).await?;
    let o2 = svc.get_order(1, &alice_ctx).await?;
    assert_eq!(o1, o2);
    println!(
        "✅ 详情查询 2 次后实际 DB 回源次数: {}",
        svc.db_hits.load(Ordering::SeqCst)
    );

    // 2. 查询不存在的记录 (id=404)，触发防穿透空值占位缓存
    let _ = svc.get_order(404, &alice_ctx).await?;
    let _ = svc.get_order(404, &alice_ctx).await?;
    println!("🛡️ 防穿透查询后统计快照: {:?}", cache.stats());

    // 3. 分页缓存与管理员代客操作精准淘汰
    let q = OrderQuery {
        page: 1,
        status: "paid".into(),
    };
    let _ = svc.list_orders(q.clone(), &alice_ctx).await?;
    svc.admin_update_order(1, "alice").await?;
    let _ = svc.list_orders(q, &alice_ctx).await?;
    println!("🧹 管理员代客更新后最终统计快照: {:?}", cache.stats());

    Ok(())
}
