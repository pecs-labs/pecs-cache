//! 动态插拔与策略路由缓存编排层 (DynamicCache)

use crate::config::CacheConfig;
use crate::error::CacheResult;
use crate::policy::{CachePolicy, CacheStrategy};
use crate::singleflight::Singleflight;
use crate::stats::{CacheStats, CacheStatsSummary};
use crate::traits::{CacheContext, CacheExt, CacheStore};
use serde::de::DeserializeOwned;
use serde::Serialize;
use std::future::Future;
use std::sync::Arc;

/// 防穿透空值占位哨兵
pub const NULL_CACHE_SENTINEL: &str = "__PECS_CACHE_NULL__";

/// 计算稳定查询指纹（FNV-1a 64-bit 确定性哈希，跨节点与跨重启稳定）
#[inline]
pub fn query_fingerprint<Q: Serialize>(query: &Q) -> CacheResult<String> {
    let json_bytes = serde_json::to_vec(query)?;
    let mut hash = 0xcbf29ce484222325u64;
    for &b in &json_bytes {
        hash ^= b as u64;
        hash = hash.wrapping_mul(0x100000001b3);
    }
    Ok(format!("{:016x}", hash))
}

/// A per-load snapshot: all writes are conditional on the backend revision.
struct FencedStore {
    store: Arc<dyn CacheStore>,
    revision: Option<crate::CacheRevision>,
}

#[async_trait::async_trait]
impl CacheStore for FencedStore {
    async fn get(&self, key: &str) -> CacheResult<Option<String>> {
        self.store.get(key).await
    }
    async fn set(&self, key: &str, value: &str, ttl: Option<u64>) -> CacheResult<()> {
        if let Some(revision) = &self.revision {
            self.store
                .set_if_revision(key, value, ttl, revision)
                .await?;
        }
        Ok(())
    }
    async fn del(&self, key: &str) -> CacheResult<()> {
        self.store.del(key).await
    }
    async fn exists(&self, key: &str) -> CacheResult<bool> {
        self.store.exists(key).await
    }
}

/// 动态插拔式缓存编排器 (DynamicCache)
///
/// 具备能力：
/// 1. **声明式策略路由**：根据 `CachePolicy` 自动推导业务命名空间、安全策略与 TTL；
/// 2. **三防机制支持**：
///    - **防击穿 (Single-flight)**：并发相同 Key 自动合并为一个回源任务，彻底杜绝缓存击穿；
///    - **防穿透 (Null Caching)**：对不存在的空记录执行可配置的短 TTL 占位缓存；
///    - **防雪崩 (TTL Jitter)**：支持 TTL 随机抖动避免集中失效；
/// 3. **防数据泄漏作用域隔离**：Subject (sub:{sub}), Tenant (tenant:{tenant}), Origin (origin:{origin}), Privileged, Shared；
/// 4. **特权代操作与真实属主淘汰**：支持显式指定操作目标真实属主 (`target_subject` / `owner`) 进行跨隔离域精准清理；
/// 5. **可观测性指标**：自动统计命中率、未命中率、空值命中与失效次数。
#[derive(Clone)]
pub struct DynamicCache {
    store: Arc<dyn CacheStore>,
    config: CacheConfig,
    singleflight: Singleflight,
    stats: CacheStats,
}

/// 缓存查询结果枚举（区分命中具体值、防穿透空值命中、未命中）
#[derive(Debug, Clone, PartialEq)]
pub enum CacheLookup<T> {
    /// 命中真实业务缓存
    Hit(T),
    /// 命中防穿透空值占位（代表 DB 中该 ID 确系不存在，无需查库）
    NullHit,
    /// 缓存未命中（需回源查库）
    Miss,
}

impl DynamicCache {
    /// Unsupported/unavailable revision metadata still permits request coalescing,
    /// but never writes results back without a valid snapshot.
    async fn load_context(&self, key: &str, mode: &str) -> (String, Arc<dyn CacheStore>) {
        let revision = match self.store.revision(key).await {
            Ok(Some(revision)) => Some(revision),
            Ok(None) => {
                tracing::warn!(
                    key,
                    "cache backend does not support revision fencing; writeback disabled"
                );
                None
            }
            Err(error) => {
                tracing::warn!(key, %error, "cache revision unavailable; coalescing without writeback");
                None
            }
        };
        let token = revision
            .as_ref()
            .map(|r| r.token.as_str())
            .unwrap_or("unavailable");
        let flight_key = format!("{token}:{mode}:{key}");
        (
            flight_key,
            Arc::new(FencedStore {
                store: self.store.clone(),
                revision,
            }),
        )
    }

    /// 构造新的 DynamicCache 实例（支持 CacheConfig, &CacheConfig, Arc<CacheConfig> 等任意可转换类型）
    pub fn new(store: Arc<dyn CacheStore>, config: impl Into<CacheConfig>) -> Self {
        Self {
            store,
            config: config.into(),
            singleflight: Singleflight::new(),
            stats: CacheStats::new(),
        }
    }

    /// 统一细粒度查询接口（区分正常命中、防穿透空值命中、未命中）
    pub async fn lookup_with_ctx<T>(&self, id: &str, ctx: &impl CacheContext) -> CacheLookup<T>
    where
        T: CachePolicy + DeserializeOwned + Send + Sync,
    {
        let (enabled, strategy, _) = self.resolve_policy::<T>();
        if !enabled || strategy == CacheStrategy::None {
            return CacheLookup::Miss;
        }

        let scope = self.resolve_scope::<T>(ctx);
        if scope == "none" || scope == "anon" {
            return CacheLookup::Miss;
        }

        let key = self.build_key(T::BIZ, &scope, id);
        match self.store.get(&key).await {
            Ok(Some(raw)) => {
                if raw == NULL_CACHE_SENTINEL {
                    self.stats.record_null_hit();
                    tracing::debug!(biz = %T::BIZ, key = %key, "⚡ [Cache HIT: NULL_SENTINEL]");
                    CacheLookup::NullHit
                } else if let Ok(val) = serde_json::from_str::<T>(&raw) {
                    self.stats.record_hit();
                    tracing::debug!(biz = %T::BIZ, key = %key, "⚡ [Cache HIT]");
                    CacheLookup::Hit(val)
                } else {
                    self.stats.record_miss();
                    CacheLookup::Miss
                }
            }
            _ => {
                self.stats.record_miss();
                CacheLookup::Miss
            }
        }
    }

    /// 获取底层存储后端引用
    pub fn store(&self) -> &Arc<dyn CacheStore> {
        &self.store
    }

    /// 获取当前生效的配置引用
    pub fn config(&self) -> &CacheConfig {
        &self.config
    }

    /// 获取缓存运行期统计指标快照
    pub fn stats(&self) -> CacheStatsSummary {
        self.stats.summary()
    }

    /// 重置统计指标
    pub fn reset_stats(&self) {
        self.stats.reset();
    }

    /// 获取 Single-flight 并发合并省去的查库调用总数
    pub fn coalesced_calls(&self) -> u64 {
        self.singleflight.coalesced_calls()
    }

    /// 构建标准详情缓存 Key：`{prefix}{biz}:detail:id:{id}:{scope}`
    pub fn build_key(&self, biz: &str, scope: &str, id: &str) -> String {
        format!("{}{}:detail:id:{}:{}", self.config.prefix, biz, id, scope)
    }

    /// 构建该实体单条记录在所有 Scope 下详情缓存的通用前缀：`{prefix}{biz}:detail:id:{id}:`
    #[inline]
    pub fn build_item_prefix(&self, biz: &str, id: &str) -> String {
        format!("{}{}:detail:id:{}:", self.config.prefix, biz, id)
    }

    /// 构建标准分页缓存前缀：`{prefix}{biz}:page:{scope}:`
    pub fn build_page_prefix(&self, biz: &str, scope: &str) -> String {
        format!("{}{}:page:{}:", self.config.prefix, biz, scope)
    }

    /// 构建该业务下所有分页缓存的通用前缀：`{prefix}{biz}:page:`
    #[inline]
    pub fn build_all_pages_prefix(&self, biz: &str) -> String {
        format!("{}{}:page:", self.config.prefix, biz)
    }

    /// 构建标准分页缓存 Key：`{prefix}{biz}:page:{scope}:q:{query_fingerprint}`
    pub fn build_page_key(&self, biz: &str, scope: &str, fingerprint: &str) -> String {
        format!("{}q:{}", self.build_page_prefix(biz, scope), fingerprint)
    }

    /// 解析当前实体绑定的最终有效策略（配置文件配置优先于代码静态默认值）
    pub fn resolve_policy<T: CachePolicy>(&self) -> (bool, CacheStrategy, u64) {
        self.config.resolve::<T>()
    }

    /// 基于 `CacheContext` 与 `CachePolicy` 动态推导单记录作用域 (Scope)
    pub fn resolve_scope<T: CachePolicy>(&self, ctx: &impl CacheContext) -> String {
        let (_, strategy, _) = self.resolve_policy::<T>();
        let opts = ctx.to_cache_opts();

        // Shared 实体的数据在所有身份间完全一致，必须先归一化，不能被特权身份或
        // 显式 scope 拆分成不同详情副本。
        if strategy == CacheStrategy::Shared {
            return "shared".to_string();
        }

        // 其他策略允许调用方显式指定 Scope。
        if let Some(ref explicit) = opts.explicit_scope {
            if !explicit.trim().is_empty() {
                return explicit.clone();
            }
        }

        // 3. 特权操作（管理员、特权模式、系统提权）拥有跨隔离域全局视图
        if opts.is_privileged {
            return "privileged".to_string();
        }

        // 4. 依据策略推导
        match strategy {
            CacheStrategy::Shared => "shared".to_string(),
            CacheStrategy::Tenant => {
                if let Some(ref tenant) = opts.tenant {
                    if !tenant.trim().is_empty() {
                        return format!("tenant:{tenant}");
                    }
                }
                "none".to_string()
            }
            CacheStrategy::Subject => {
                if let Some(ref sub) = opts.subject {
                    if !sub.trim().is_empty() {
                        return format!("sub:{sub}");
                    }
                }
                "none".to_string()
            }
            CacheStrategy::Origin => {
                if let Some(ref origin) = opts.origin {
                    if !origin.trim().is_empty() {
                        return format!("origin:{origin}");
                    }
                }
                "none".to_string()
            }
            CacheStrategy::Cascading => {
                if let Some(ref sub) = opts.subject {
                    if !sub.trim().is_empty() {
                        return format!("sub:{sub}");
                    }
                }
                if let Some(ref origin) = opts.origin {
                    if !origin.trim().is_empty() {
                        return format!("origin:{origin}");
                    }
                }
                "none".to_string()
            }
            CacheStrategy::None => "none".to_string(),
        }
    }

    /// 基于 `CacheContext` 与 `CachePolicy` 动态推导分页作用域 (Scope)
    pub fn resolve_page_scope<T: CachePolicy>(&self, ctx: &impl CacheContext) -> String {
        let (_, strategy, _) = self.resolve_policy::<T>();
        let opts = ctx.to_cache_opts();

        if let Some(ref explicit) = opts.explicit_scope {
            if !explicit.trim().is_empty() {
                return explicit.clone();
            }
        }

        if opts.is_privileged {
            return "privileged".to_string();
        }

        match strategy {
            CacheStrategy::Shared => {
                // 仅当实体显式声明了 ISOLATE_PAGE，或者请求上下文显式指定了 isolate_page 时，才按 subject 隔离
                let isolate_page = self
                    .config
                    .entries
                    .get(T::BIZ)
                    .and_then(|e| e.isolate_page)
                    .unwrap_or(T::ISOLATE_PAGE)
                    || opts.isolate_page;

                if isolate_page {
                    if let Some(ref sub) = opts.subject {
                        if !sub.trim().is_empty() {
                            return format!("sub:{sub}");
                        }
                    }
                }
                "shared".to_string()
            }
            CacheStrategy::Tenant => {
                if let Some(ref tenant) = opts.tenant {
                    if !tenant.trim().is_empty() {
                        return format!("tenant:{tenant}");
                    }
                }
                "none".to_string()
            }
            CacheStrategy::Subject => {
                if let Some(ref sub) = opts.subject {
                    if !sub.trim().is_empty() {
                        return format!("sub:{sub}");
                    }
                }
                "none".to_string()
            }
            CacheStrategy::Origin => {
                if let Some(ref origin) = opts.origin {
                    if !origin.trim().is_empty() {
                        return format!("origin:{origin}");
                    }
                }
                "none".to_string()
            }
            CacheStrategy::Cascading => {
                if let Some(ref sub) = opts.subject {
                    if !sub.trim().is_empty() {
                        return format!("sub:{sub}");
                    }
                }
                if let Some(ref origin) = opts.origin {
                    if !origin.trim().is_empty() {
                        return format!("origin:{origin}");
                    }
                }
                "none".to_string()
            }
            CacheStrategy::None => "none".to_string(),
        }
    }

    /// 针对 `#[cacheable]` 宏设计的快速读接口：若命中返回 Some(val)，否则返回 None
    pub async fn get_with_ctx<T>(&self, id: &str, ctx: &impl CacheContext) -> Option<T>
    where
        T: CachePolicy + DeserializeOwned + Send + Sync,
    {
        match self.lookup_with_ctx::<T>(id, ctx).await {
            CacheLookup::Hit(val) => Some(val),
            _ => None,
        }
    }

    /// 针对 `#[cacheable]` 宏设计的快速写回接口
    pub async fn set_with_ctx<T>(
        &self,
        id: &str,
        val: &T,
        ctx: &impl CacheContext,
    ) -> CacheResult<()>
    where
        T: CachePolicy + Serialize + Send + Sync,
    {
        let (enabled, strategy, ttl) = self.resolve_policy::<T>();
        if !enabled || strategy == CacheStrategy::None {
            return Ok(());
        }

        let scope = self.resolve_scope::<T>(ctx);
        if scope == "none" || scope == "anon" {
            return Ok(());
        }

        let key = self.build_key(T::BIZ, &scope, id);
        let ttl_opt = if ttl > 0 { Some(ttl) } else { None };
        self.store.set_json(&key, val, ttl_opt).await
    }

    /// 写入防穿透空值占位符
    pub async fn set_null_with_ctx<T: CachePolicy>(
        &self,
        id: &str,
        ctx: &impl CacheContext,
    ) -> CacheResult<()> {
        let (enabled, strategy, _) = self.resolve_policy::<T>();
        if !enabled || strategy == CacheStrategy::None {
            return Ok(());
        }
        let (null_enabled, null_ttl) = self.config.resolve_null_cache::<T>();
        if !null_enabled {
            return Ok(());
        }

        let scope = self.resolve_scope::<T>(ctx);
        if scope == "none" || scope == "anon" {
            return Ok(());
        }

        let key = self.build_key(T::BIZ, &scope, id);
        self.store
            .set(&key, NULL_CACHE_SENTINEL, Some(null_ttl))
            .await
    }

    /// 记忆化读取单记录（Cache-Aside，带上下文，内置 Single-flight 与防穿透空值缓存）
    pub async fn get_or_load_with_ctx<T, F, Fut, E>(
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
        self.load_with_ctx(id, ctx, loader, true).await
    }

    /// Required-value variant used by cacheable; negative entries are ignored.
    pub async fn get_or_load_value_with_ctx<T, F, Fut, E>(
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
        self.load_with_ctx(id, ctx, || async { loader().await.map(Some) }, false)
            .await
            .map(|value| value.expect("required-value loader always returns Some"))
    }

    async fn load_with_ctx<T, F, Fut, E>(
        &self,
        id: impl AsRef<str>,
        ctx: &impl CacheContext,
        loader: F,
        allow_null: bool,
    ) -> Result<Option<T>, E>
    where
        T: CachePolicy + Serialize + DeserializeOwned + Send + Sync,
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<Option<T>, E>>,
    {
        let id_str = id.as_ref();
        let (enabled, strategy, ttl) = self.resolve_policy::<T>();
        if !enabled || strategy == CacheStrategy::None {
            return loader().await;
        }

        let scope = self.resolve_scope::<T>(ctx);
        if scope == "none" || scope == "anon" {
            return loader().await;
        }

        let key = self.build_key(T::BIZ, &scope, id_str);

        // 正常命中只需要一次 GET；revision 仅保护未命中后的回填。
        if let Ok(Some(raw)) = self.store.get(&key).await {
            if allow_null && raw == NULL_CACHE_SENTINEL {
                self.stats.record_null_hit();
                tracing::debug!(biz = %T::BIZ, key = %key, "⚡ [Cache HIT: NULL_SENTINEL] 防穿透命中");
                return Ok(None);
            }
            if let Ok(cached) = serde_json::from_str::<T>(&raw) {
                self.stats.record_hit();
                tracing::debug!(biz = %T::BIZ, key = %key, "⚡ [Cache HIT]");
                return Ok(Some(cached));
            }
        }

        self.stats.record_miss();
        tracing::debug!(biz = %T::BIZ, key = %key, "💨 [Cache MISS] 执行回源查库");

        let (flight_key, store) = self
            .load_context(&key, if allow_null { "optional" } else { "required" })
            .await;
        let use_singleflight = self.config.resolve_singleflight::<T>();
        let (null_enabled, null_ttl) = self.config.resolve_null_cache::<T>();
        let null_enabled = null_enabled && allow_null;

        if use_singleflight {
            let flight_store = store.clone();
            let key_clone = key.clone();
            let loader_cell = Arc::new(tokio::sync::Mutex::new(Some(loader)));
            let loader_cell_clone = loader_cell.clone();
            let my_res = Arc::new(tokio::sync::Mutex::new(None));
            let my_res_clone = my_res.clone();

            let sf_res = self
                .singleflight
                .execute(&flight_key, || async move {
                    if let Ok(Some(raw)) = flight_store.get(&key_clone).await {
                        if raw != NULL_CACHE_SENTINEL || allow_null {
                            return Some(raw);
                        }
                    }

                    let loader_opt = loader_cell_clone.lock().await.take();
                    if let Some(l) = loader_opt {
                        let loaded = l().await;
                        let to_broadcast = match &loaded {
                            Ok(Some(val)) => {
                                if let Ok(serialized) = serde_json::to_string(val) {
                                    let ttl_opt = if ttl > 0 { Some(ttl) } else { None };
                                    let _ =
                                        flight_store.set(&key_clone, &serialized, ttl_opt).await;
                                    Some(serialized)
                                } else {
                                    None
                                }
                            }
                            Ok(None) => {
                                if null_enabled {
                                    let _ = flight_store
                                        .set(&key_clone, NULL_CACHE_SENTINEL, Some(null_ttl))
                                        .await;
                                    Some(NULL_CACHE_SENTINEL.to_string())
                                } else {
                                    None
                                }
                            }
                            Err(_) => None,
                        };
                        *my_res_clone.lock().await = Some(loaded);
                        to_broadcast
                    } else {
                        None
                    }
                })
                .await;

            // 若当前协程是 Leader，直接提取真实执行结果
            if let Some(res) = my_res.lock().await.take() {
                return res;
            }

            // 若当前协程是 Follower，消费 Leader 广播的成功数据
            if let Some(raw) = sf_res {
                if allow_null && raw == NULL_CACHE_SENTINEL {
                    self.stats.record_null_hit();
                    return Ok(None);
                }
                if let Ok(val) = serde_json::from_str::<T>(&raw) {
                    return Ok(Some(val));
                }
            }

            let l = loader_cell
                .lock()
                .await
                .take()
                .expect("loader must be present");
            let loaded = l().await?;
            if let Some(ref val) = loaded {
                let ttl_opt = if ttl > 0 { Some(ttl) } else { None };
                let _ = store.set_json(&key, val, ttl_opt).await;
            } else if null_enabled {
                let _ = store.set(&key, NULL_CACHE_SENTINEL, Some(null_ttl)).await;
            }
            Ok(loaded)
        } else {
            let loaded = loader().await?;
            if let Some(ref val) = loaded {
                let ttl_opt = if ttl > 0 { Some(ttl) } else { None };
                let _ = store.set_json(&key, val, ttl_opt).await;
            } else if null_enabled {
                let _ = store.set(&key, NULL_CACHE_SENTINEL, Some(null_ttl)).await;
            }
            Ok(loaded)
        }
    }

    /// 记忆化读取单记录（无上下文，仅适用于 Shared 策略实体）
    pub async fn get_or_load<T, F, Fut, E>(
        &self,
        id: impl AsRef<str>,
        loader: F,
    ) -> Result<Option<T>, E>
    where
        T: CachePolicy + Serialize + DeserializeOwned + Send + Sync,
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<Option<T>, E>>,
    {
        let (enabled, strategy, _) = self.resolve_policy::<T>();
        if !enabled || strategy != CacheStrategy::Shared {
            return loader().await;
        }
        self.get_or_load_with_ctx(id, &(), loader).await
    }

    /// 记忆化分页/列表查询（支持泛型 Page 类型，防未登录串线，内置 Single-flight）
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
        let (enabled, strategy, ttl) = self.resolve_policy::<T>();
        if !enabled || strategy == CacheStrategy::None {
            return loader().await;
        }

        let scope = self.resolve_page_scope::<T>(ctx);
        if scope == "none" || scope == "anon" {
            return loader().await;
        }

        let Ok(fingerprint) = query_fingerprint(query) else {
            return loader().await;
        };
        let key = self.build_page_key(T::BIZ, &scope, &fingerprint);

        // 分页命中也不需要访问 revision。
        if let Ok(Some(cached_page)) = self.store.get_json::<P>(&key).await {
            self.stats.record_hit();
            tracing::debug!(biz = %T::BIZ, key = %key, "⚡ [Cache HIT] 命中分页缓存");
            return Ok(cached_page);
        }

        self.stats.record_miss();
        tracing::debug!(biz = %T::BIZ, key = %key, "💨 [Cache MISS] 执行分页查库");

        let (flight_key, store) = self.load_context(&key, "page").await;
        let use_singleflight = self.config.resolve_singleflight::<T>();

        if use_singleflight {
            let flight_store = store.clone();
            let key_clone = key.clone();
            let loader_cell = Arc::new(tokio::sync::Mutex::new(Some(loader)));
            let loader_cell_clone = loader_cell.clone();
            let my_res = Arc::new(tokio::sync::Mutex::new(None));
            let my_res_clone = my_res.clone();

            let sf_res = self
                .singleflight
                .execute(&flight_key, || async move {
                    if let Ok(Some(raw)) = flight_store.get(&key_clone).await {
                        return Some(raw);
                    }
                    if let Some(l) = loader_cell_clone.lock().await.take() {
                        let page_res = l().await;
                        let to_broadcast = match &page_res {
                            Ok(page_data) => {
                                if let Ok(serialized) = serde_json::to_string(page_data) {
                                    let ttl_opt = if ttl > 0 { Some(ttl) } else { None };
                                    let _ =
                                        flight_store.set(&key_clone, &serialized, ttl_opt).await;
                                    Some(serialized)
                                } else {
                                    None
                                }
                            }
                            Err(_) => None,
                        };
                        *my_res_clone.lock().await = Some(page_res);
                        to_broadcast
                    } else {
                        None
                    }
                })
                .await;

            if let Some(res) = my_res.lock().await.take() {
                return res;
            }

            if let Some(raw) = sf_res {
                if let Ok(page) = serde_json::from_str::<P>(&raw) {
                    return Ok(page);
                }
            }

            let l = loader_cell
                .lock()
                .await
                .take()
                .expect("loader must be present");
            let page_data = l().await?;
            let ttl_opt = if ttl > 0 { Some(ttl) } else { None };
            let _ = store.set_json(&key, &page_data, ttl_opt).await;
            Ok(page_data)
        } else {
            let page_data = loader().await?;
            let ttl_opt = if ttl > 0 { Some(ttl) } else { None };
            let _ = store.set_json(&key, &page_data, ttl_opt).await;
            Ok(page_data)
        }
    }

    /// 针对指定实体类型的单条记录缓存操作代理句柄
    pub fn item<T: CachePolicy>(&self) -> DynamicCacheItem<'_, T> {
        DynamicCacheItem {
            cache: self,
            _marker: std::marker::PhantomData,
        }
    }

    /// 针对指定实体类型的分页缓存操作代理句柄
    pub fn page<T: CachePolicy>(&self) -> DynamicCachePage<'_, T> {
        DynamicCachePage {
            cache: self,
            _marker: std::marker::PhantomData,
        }
    }

    /// Evict exactly the current detail key (no prefix scan or legacy keys).
    /// Use only when the writer knows the complete canonical cache identity.
    /// The backend DEL still advances its revision fence against old loaders.
    pub async fn evict_exact_with_ctx<T: CachePolicy>(
        &self,
        id: &str,
        ctx: &impl CacheContext,
    ) -> CacheResult<()> {
        let (enabled, strategy, _) = self.resolve_policy::<T>();
        if !enabled || strategy == CacheStrategy::None {
            return Ok(());
        }
        let scope = self.resolve_scope::<T>(ctx);
        if scope == "none" || scope == "anon" {
            return Ok(());
        }
        let key = self.build_key(T::BIZ, &scope, id);
        tokio::time::timeout(std::time::Duration::from_secs(2), self.store.del(&key))
            .await
            .map_err(|_| crate::CacheError::backend("Scoped cache eviction timed out"))??;
        self.stats.record_eviction(1);
        Ok(())
    }

    /// 主动失效特定 Scope 下的单条详情缓存
    pub async fn evict_scoped<T: CachePolicy>(&self, scope: &str, id: &str) -> CacheResult<()> {
        let key = self.build_key(T::BIZ, scope, id);
        self.stats.record_eviction(1);
        self.store.del(&key).await?;

        // 兼容旧版 key 格式：{prefix}{biz}:detail:{scope}:id:{id}
        let legacy_key = format!(
            "{}{}:detail:{}:id:{}",
            self.config.prefix,
            T::BIZ,
            scope,
            id
        );
        let _ = self.store.del(&legacy_key).await;
        Ok(())
    }

    /// 主动失效单条详情缓存（带上下文推导）
    ///
    /// 设计原则：
    /// 1. 采用 `{prefix}{biz}:detail:id:{id}:{scope}` 的层次结构。
    /// 2. 当单条数据被修改或删除时，该记录已在持久层发生改变。直接通过通用前缀
    ///    `{prefix}{biz}:detail:id:{id}:` 广播清空该记录在所有 Scope（包含公开 shared、特权 privileged、
    ///    各来源 IP origin、各访客 subject）下的全部详情缓存，杜绝公开数据或共享数据被所有者更新后，
    ///    其他端/访客依然读取到旧详情的脏读问题。
    /// 3. 若当前操作者具有特权模式 (`is_privileged`)，且明确指定了目标属主 (`target_subject` / `owner`)，
    ///    联动精准淘汰真实属主的主体私有域与分页，彻底杜绝代客操作时的脏读与越权风险。
    pub async fn evict_with_ctx<T: CachePolicy>(
        &self,
        id: impl AsRef<str>,
        ctx: &impl CacheContext,
    ) -> CacheResult<()> {
        let id_str = id.as_ref();
        let (enabled, strategy, _) = self.resolve_policy::<T>();
        if !enabled || strategy == CacheStrategy::None {
            return Ok(());
        }

        // 1. 广播清理该 ID 在所有作用域下的详情缓存
        let item_prefix = self.build_item_prefix(T::BIZ, id_str);
        let count = self.store.del_prefix(&item_prefix).await?;
        self.stats.record_eviction(count as u64);
        tracing::debug!(
            biz = %T::BIZ,
            id = %id_str,
            cleared_prefix = %item_prefix,
            deleted_keys = %count,
            "🧹 [Cache Evict] 已全量清空该 ID 下所有 Scope 的详情缓存"
        );

        // 2. 兼容清理旧格式 Key
        let scope = self.resolve_scope::<T>(ctx);
        let legacy_key = format!(
            "{}{}:detail:{}:id:{}",
            self.config.prefix,
            T::BIZ,
            scope,
            id_str
        );
        let _ = self.store.del(&legacy_key).await;
        let legacy_shared = format!(
            "{}{}:detail:shared:id:{}",
            self.config.prefix,
            T::BIZ,
            id_str
        );
        let _ = self.store.del(&legacy_shared).await;
        let legacy_priv = format!(
            "{}{}:detail:privileged:id:{}",
            self.config.prefix,
            T::BIZ,
            id_str
        );
        let _ = self.store.del(&legacy_priv).await;

        // 3. 针对特权代操作场景：联动清理目标属主的分页缓存
        let opts = ctx.to_cache_opts();
        if (strategy == CacheStrategy::Subject || strategy == CacheStrategy::Cascading)
            && opts.is_privileged
        {
            if let Some(target_sub) = opts
                .target_subject
                .as_deref()
                .filter(|s| !s.trim().is_empty())
            {
                let target_subject_scope = format!("sub:{target_sub}");
                let page_prefix = self.build_page_prefix(T::BIZ, &target_subject_scope);
                self.store.del_prefix(&page_prefix).await?;
            }
        }
        Ok(())
    }

    /// 主动失效分页/列表缓存
    ///
    /// 设计原则：
    /// 1. 针对公开共享数据（Shared）、来源隔离数据（Origin）与私有级联数据（Cascading）：
    ///    当实体发生写入/变更时，全表排序与条目发生全局变化，广播全量清空该业务下的所有分页缓存（`{prefix}{biz}:page:`）；
    /// 2. 针对多租户隔离数据（Tenant）：
    ///    清空该租户下的全部分页缓存；
    /// 3. 针对纯个人私有数据（Subject）：
    ///    精准清空所属主体的分页，并级联清理管理端特权视图。
    pub async fn evict_page<T: CachePolicy>(&self, ctx: &impl CacheContext) -> CacheResult<()> {
        let (_, strategy, _) = self.resolve_policy::<T>();

        match strategy {
            CacheStrategy::Shared | CacheStrategy::Cascading | CacheStrategy::Origin => {
                let all_page_prefix = self.build_all_pages_prefix(T::BIZ);
                let count = self.store.del_prefix(&all_page_prefix).await?;
                self.stats.record_eviction(count as u64);
                tracing::debug!(
                    biz = %T::BIZ,
                    cleared_prefix = %all_page_prefix,
                    deleted_keys = %count,
                    "🧹 [Cache Evict] 已全量清空该业务实体下的所有分页缓存"
                );
            }
            CacheStrategy::Tenant => {
                let opts = ctx.to_cache_opts();
                if let Some(tenant) = opts.tenant.as_deref().filter(|t| !t.trim().is_empty()) {
                    let tenant_page_prefix =
                        format!("{}{}:page:tenant:{}:", self.config.prefix, T::BIZ, tenant);
                    let count = self.store.del_prefix(&tenant_page_prefix).await?;
                    self.stats.record_eviction(count as u64);
                } else {
                    let all_page_prefix = self.build_all_pages_prefix(T::BIZ);
                    let count = self.store.del_prefix(&all_page_prefix).await?;
                    self.stats.record_eviction(count as u64);
                }
                let privileged = self.build_page_prefix(T::BIZ, "privileged");
                let count = self.store.del_prefix(&privileged).await?;
                self.stats.record_eviction(count as u64);
            }
            CacheStrategy::Subject => {
                let opts = ctx.to_cache_opts();
                if let Some(target_sub) = opts
                    .target_subject
                    .as_deref()
                    .filter(|s| !s.trim().is_empty())
                {
                    let target_scope = format!("sub:{target_sub}");
                    let target_prefix = self.build_page_prefix(T::BIZ, &target_scope);
                    let count = self.store.del_prefix(&target_prefix).await?;
                    self.stats.record_eviction(count as u64);
                } else {
                    let scope = self.resolve_page_scope::<T>(ctx);
                    if scope != "none" {
                        let prefix = self.build_page_prefix(T::BIZ, &scope);
                        let count = self.store.del_prefix(&prefix).await?;
                        self.stats.record_eviction(count as u64);
                    }
                }

                // 级联清理管理端特权视图的分页
                let privileged_prefix = self.build_page_prefix(T::BIZ, "privileged");
                let c2 = self.store.del_prefix(&privileged_prefix).await?;
                self.stats.record_eviction(c2 as u64);
            }
            CacheStrategy::None => {}
        }
        Ok(())
    }

    /// 主动全量清空指定业务实体的全部列表/分页缓存
    pub async fn evict_all_pages<T: CachePolicy>(&self) -> CacheResult<usize> {
        let all_page_prefix = self.build_all_pages_prefix(T::BIZ);
        let count = self.store.del_prefix(&all_page_prefix).await?;
        self.stats.record_eviction(count as u64);
        Ok(count)
    }

    /// 智能全量淘汰（同时淘汰详情与关联的分页列表）
    pub async fn evict_all_smart<T: CachePolicy>(
        &self,
        id: Option<impl AsRef<str>>,
        ctx: &impl CacheContext,
    ) -> CacheResult<()> {
        if let Some(id) = id {
            self.evict_with_ctx::<T>(id, ctx).await?;
        }
        self.evict_page::<T>(ctx).await
    }

    /// 明确根据目标所属真实主体淘汰私有缓存（详情与分页）
    pub async fn evict_subject<T: CachePolicy>(
        &self,
        subject: impl AsRef<str>,
        id: Option<impl AsRef<str>>,
    ) -> CacheResult<()> {
        let sub = subject.as_ref();
        let scope = format!("sub:{sub}");

        if let Some(id_ref) = id {
            let id_str = id_ref.as_ref();
            // 广播清理该 ID 在所有作用域下的详情缓存
            let item_prefix = self.build_item_prefix(T::BIZ, id_str);
            let count = self.store.del_prefix(&item_prefix).await?;
            self.stats.record_eviction(count as u64);

            let legacy_key = format!(
                "{}{}:detail:{}:id:{}",
                self.config.prefix,
                T::BIZ,
                scope,
                id_str
            );
            let _ = self.store.del(&legacy_key).await;
        }

        let page_prefix = self.build_page_prefix(T::BIZ, &scope);
        let count = self.store.del_prefix(&page_prefix).await?;
        self.stats.record_eviction(count as u64);
        let privileged = self.build_page_prefix(T::BIZ, "privileged");
        let count = self.store.del_prefix(&privileged).await?;
        self.stats.record_eviction(count as u64);
        Ok(())
    }

    /// 显式按目标属主淘汰（`evict_subject` 的直观别名，极其推荐在代客操作中使用）
    #[inline]
    pub async fn evict_with_owner<T: CachePolicy>(
        &self,
        owner_subject: impl AsRef<str>,
        id: Option<impl AsRef<str>>,
    ) -> CacheResult<()> {
        self.evict_subject::<T>(owner_subject, id).await
    }

    /// 兼容老命名的别名方法（淘汰用户维度私有缓存）
    #[inline]
    pub async fn evict_user<T: CachePolicy>(
        &self,
        user_id: impl AsRef<str>,
        id: Option<impl AsRef<str>>,
    ) -> CacheResult<()> {
        self.evict_subject::<T>(user_id, id).await
    }

    /// 无上下文淘汰单条详情（广播清空该 ID 在所有作用域下的缓存副本）
    pub async fn evict<T: CachePolicy>(&self, id: impl AsRef<str>) -> CacheResult<()> {
        let id_str = id.as_ref();
        let item_prefix = self.build_item_prefix(T::BIZ, id_str);
        let count = self.store.del_prefix(&item_prefix).await?;
        self.stats.record_eviction(count as u64);

        // 兼容清理旧格式 Key
        let legacy_shared = format!(
            "{}{}:detail:shared:id:{}",
            self.config.prefix,
            T::BIZ,
            id_str
        );
        let _ = self.store.del(&legacy_shared).await;
        let legacy_priv = format!(
            "{}{}:detail:privileged:id:{}",
            self.config.prefix,
            T::BIZ,
            id_str
        );
        let _ = self.store.del(&legacy_priv).await;

        Ok(())
    }

    /// 兼容旧命名的全量淘汰接口（同时淘汰详情与分页）
    #[inline]
    pub async fn evict_all<T: CachePolicy>(
        &self,
        id: impl AsRef<str>,
        ctx: &impl CacheContext,
    ) -> CacheResult<()> {
        self.evict_all_smart::<T>(Some(id), ctx).await
    }

    /// 获取底层存储中的原始字符串值
    #[inline]
    pub async fn get(&self, key: &str) -> CacheResult<Option<String>> {
        self.store.get(key).await
    }

    /// 设置原始字符串键值对与过期时间（秒，None 为不过期）
    #[inline]
    pub async fn set(&self, key: &str, value: &str, ttl_secs: Option<u64>) -> CacheResult<()> {
        self.store.set(key, value, ttl_secs).await
    }

    /// 删除指定缓存键
    #[inline]
    pub async fn del(&self, key: &str) -> CacheResult<()> {
        self.stats.record_eviction(1);
        self.store.del(key).await
    }

    /// 判断键是否存在且未过期
    #[inline]
    pub async fn exists(&self, key: &str) -> CacheResult<bool> {
        self.store.exists(key).await
    }

    /// 按前缀批量删除键，返回删除成功的数量
    #[inline]
    pub async fn del_prefix(&self, prefix: &str) -> CacheResult<usize> {
        let count = self.store.del_prefix(prefix).await?;
        self.stats.record_eviction(count as u64);
        Ok(count)
    }

    /// 主动巡检并清理已过期的缓存键（内存模式下释放过期条目并计入淘汰指标）
    #[inline]
    pub async fn purge_expired(&self) -> CacheResult<usize> {
        let count = self.store.purge_expired().await?;
        if count > 0 {
            self.stats.record_eviction(count as u64);
        }
        Ok(count)
    }

    /// 获取并自动反序列化为 JSON 泛型对象
    #[inline]
    pub async fn get_json<V: DeserializeOwned>(&self, key: &str) -> CacheResult<Option<V>> {
        self.store.get_json::<V>(key).await
    }

    /// 序列化泛型对象并写入底层存储
    #[inline]
    pub async fn set_json<V: Serialize + Send + Sync>(
        &self,
        key: &str,
        value: &V,
        ttl_secs: Option<u64>,
    ) -> CacheResult<()> {
        self.store.set_json(key, value, ttl_secs).await
    }
}

impl std::ops::Deref for DynamicCache {
    type Target = Arc<dyn CacheStore>;
    #[inline]
    fn deref(&self) -> &Self::Target {
        &self.store
    }
}

/// 分页缓存操作代理结构体
pub struct DynamicCachePage<'a, T: CachePolicy> {
    cache: &'a DynamicCache,
    _marker: std::marker::PhantomData<T>,
}

impl<'a, T: CachePolicy> DynamicCachePage<'a, T> {
    /// 记忆化分页/列表查询
    pub async fn load<Q, P, F, Fut, E>(
        &self,
        query: &Q,
        ctx: &impl CacheContext,
        loader: F,
    ) -> Result<P, E>
    where
        Q: Serialize + Send + Sync,
        P: Serialize + DeserializeOwned + Send + Sync,
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<P, E>>,
    {
        self.cache
            .get_or_load_page::<T, _, Q, P, F, Fut, E>(query, ctx, loader)
            .await
    }
}

/// 单记录缓存操作代理结构体
pub struct DynamicCacheItem<'a, T: CachePolicy> {
    cache: &'a DynamicCache,
    _marker: std::marker::PhantomData<T>,
}

impl<'a, T: CachePolicy> DynamicCacheItem<'a, T> {
    /// 记忆化单记录查询
    pub async fn load<F, Fut, E>(
        &self,
        id: impl AsRef<str>,
        ctx: &impl CacheContext,
        loader: F,
    ) -> Result<Option<T>, E>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<Option<T>, E>>,
    {
        self.cache
            .get_or_load_with_ctx::<T, F, Fut, E>(id, ctx, loader)
            .await
    }
}
