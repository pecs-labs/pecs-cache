//! 缓存优先读写入口：复用 DynamicCache 的策略、作用域、版本与 Singleflight。
//! 不接管数据库事务，不创建连接池、分布式锁或可靠队列。
use crate::{CacheContext, CachePolicy, CacheResult, CacheStatsSummary, CacheStrategy, DynamicCache};
use serde::{de::DeserializeOwned, Serialize};
use std::{future::Future, sync::Arc};
use tokio::sync::Semaphore;

/// 默认每个共享 Engine 最多 16 个真实回源操作同时执行。
/// Cache HIT 和等待 Singleflight 的请求不占用名额。
const DEFAULT_LOAD_CONCURRENCY: usize = 16;

/// 每个服务/数据库池初始化一个实例并共享 clone。
/// 仅适用于业务明确允许缓存的读模型；鉴权、资金、执行权等权威读取仍由业务负责。
#[derive(Clone)]
pub struct CacheEngine {
    cache: Arc<DynamicCache>,
    loads: Arc<Semaphore>,
}

impl CacheEngine {
    pub fn new(cache: Arc<DynamicCache>) -> Self {
        Self {
            cache,
            loads: Arc::new(Semaphore::new(DEFAULT_LOAD_CONCURRENCY)),
        }
    }

    pub fn stats(&self) -> CacheStatsSummary {
        self.cache.stats()
    }

    pub fn coalesced_calls(&self) -> u64 {
        self.cache.coalesced_calls()
    }

    /// 读取可缺失记录；命中直接返回，未命中按现有策略合并回源及版本化回填。
    pub async fn get_or_load<T, F, Fut, E>(
        &self,
        id: impl AsRef<str>,
        ctx: &impl CacheContext,
        loader: F,
    ) -> Result<Option<T>, E>
    where
        T: CachePolicy + Serialize + DeserializeOwned + Send + Sync,
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<Option<T>, E>>,
    {
        self.cache
            .get_or_load_with_ctx(id, ctx, || async {
                let _permit = self.loads.acquire().await.expect("engine semaphore is never closed");
                loader().await
            })
            .await
    }

    /// 读取必有值的投影；业务错误原样返回，不将错误作为缓存值。
    pub async fn get_or_load_value<T, F, Fut, E>(
        &self,
        id: impl AsRef<str>,
        ctx: &impl CacheContext,
        loader: F,
    ) -> Result<T, E>
    where
        T: CachePolicy + Serialize + DeserializeOwned + Send + Sync,
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<T, E>>,
    {
        self.cache
            .get_or_load_value_with_ctx(id, ctx, || async {
                let _permit = self.loads.acquire().await.expect("engine semaphore is never closed");
                loader().await
            })
            .await
    }

    /// 分页回源也共享同一并发上限，作用域和查询指纹沿用 DynamicCache。
    pub async fn get_or_load_page<T, C, Q, P, F, Fut, E>(
        &self,
        query: &Q,
        ctx: &C,
        loader: F,
    ) -> Result<P, E>
    where
        T: CachePolicy,
        C: CacheContext,
        Q: Serialize + Send + Sync,
        P: Serialize + DeserializeOwned + Send + Sync,
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<P, E>>,
    {
        self.cache
            .get_or_load_page::<T, _, _, _, _, _, _>(query, ctx, || async {
                let _permit = self.loads.acquire().await.expect("engine semaphore is never closed");
                loader().await
            })
            .await
    }

    /// 提交后失效：删除、局部更新、无法确定完整读模型、不能保证发布顺序时使用。
    /// pages_changed=true 保守淘汰该业务所有分页，覆盖管理员、不同 scope 和过滤条件。
    /// 缓存失败不表示 DB 事务失败，调用者应记录并按业务需要补偿失效。
    pub async fn invalidate_committed<T: CachePolicy>(
        &self,
        id: &str,
        ctx: &impl CacheContext,
        pages_changed: bool,
    ) -> CacheResult<()> {
        let detail = self.cache.evict_with_ctx::<T>(id, ctx).await;
        // 即使详情淘汰失败，仍尝试分页淘汰，避免扩大故障影响。
        let pages = if pages_changed {
            self.cache.evict_all_pages::<T>().await.map(|_| ())
        } else {
            Ok(())
        };
        detail.and(pages)
    }

    /// DB 已提交后主动发布完整读模型，避免下一次查询重新查库。
    ///
    /// 调用约束：
    /// - 新建不可复用 ID，或业务已保证同一实体的 DB 提交与发布/删除顺序串行
    ///   （例如现有 etcd 项目锁持有至发布完成）。revision 不是数据库版本；
    ///   不具备该约束时只能 invalidate_committed，不可发布旧快照。
    /// - ctx 必须是该完整投影的真实、已认证读取作用域，不能用不可信请求字段或管理员
    ///   身份代替属主。跨作用域权限变更必须由业务即时校验并失效，不依赖缓存授权。
    /// - 先全作用域失效与必要分页失效，再带 revision 回填唯一目标 scope。
    ///   旧回源不能越过失效版本，后续失效也可阻止本次回填。
    ///
    /// Ok(true) 已预热；Ok(false) 安全跳过（禁用/缺作用域/无版本支持/并发失效）。
    /// Err 表示缓存维护失败，不应重试已提交的 DB 写入。
    pub async fn publish_committed<T>(
        &self,
        id: &str,
        value: &T,
        ctx: &impl CacheContext,
        pages_changed: bool,
    ) -> CacheResult<bool>
    where
        T: CachePolicy + Serialize + Send + Sync,
    {
        self.invalidate_committed::<T>(id, ctx, pages_changed).await?;
        let (enabled, strategy, ttl) = self.cache.resolve_policy::<T>();
        if !enabled || strategy == CacheStrategy::None {
            return Ok(false);
        }
        let scope = self.cache.resolve_scope::<T>(ctx);
        if scope == "none" || scope == "anon" {
            return Ok(false);
        }
        let key = self.cache.build_key(T::BIZ, &scope, id);
        let store = self.cache.store();
        let Some(revision) = store.revision(&key).await? else {
            return Ok(false);
        };
        let raw = serde_json::to_string(value)?;
        let ttl = (ttl > 0).then_some(ttl);
        store.set_if_revision(&key, &raw, ttl, &revision).await
    }
}
