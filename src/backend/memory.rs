//! 本地并发安全内存缓存后端实现 (LocalMemoryStore)
//!
//! 纯 Rust 原生实现，零外部网络与存储依赖，提供毫秒/微秒级低延迟响应。
//! 具备分段读写锁 (Sharded Locks) 降低并发竞争、容量上限与淘汰保护、统计指标可观测性。

use crate::error::{CacheError, CacheResult};
use crate::stats::{CacheStats, CacheStatsSummary};
use crate::traits::CacheStore;
use async_trait::async_trait;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::RwLock;

const DEFAULT_SHARD_COUNT: usize = 16;
const DEFAULT_CAPACITY: usize = 100_000;
pub const WRONGTYPE_ERR: &str =
    "WRONGTYPE Operation against a key holding the wrong kind of value";

/// 存储在 LocalMemoryStore 中的具体数据类型（对齐 Redis 核心数据模型）
#[derive(Clone, Debug)]
pub(crate) enum MemoryValue {
    String(String),
    Hash(HashMap<String, String>),
    List(VecDeque<String>),
    Set(HashSet<String>),
}

/// 内部存储条目实体
#[derive(Clone, Debug)]
pub(crate) struct MemoryEntry {
    pub(crate) value: MemoryValue,
    pub(crate) expires_at: Option<Instant>,
}

impl MemoryEntry {
    #[inline]
    pub(crate) fn is_expired(&self) -> bool {
        if let Some(exp) = self.expires_at {
            Instant::now() >= exp
        } else {
            false
        }
    }

    #[inline]
    pub(crate) fn remaining_ttl_secs(&self) -> Option<i64> {
        match self.expires_at {
            Some(exp) => {
                let now = Instant::now();
                if now >= exp {
                    None
                } else {
                    Some((exp - now).as_secs() as i64)
                }
            }
            None => Some(-1),
        }
    }
}

/// 快速计算分片索引 (FNV-1a 64-bit)
#[inline]
fn shard_idx(key: &str, shard_count: usize) -> usize {
    let mut hash = 0xcbf29ce484222325u64;
    for &b in key.as_bytes() {
        hash ^= b as u64;
        hash = hash.wrapping_mul(0x100000001b3);
    }
    (hash as usize) % shard_count
}

/// 本地高性能并发安全分段内存缓存存储 (LocalMemoryStore)
///
/// 具备能力：
/// 1. 纯 Rust 原生实现，无需 Redis，开箱即用；
/// 2. 16 分段锁 (Sharded Locks)，将并发锁竞争降低 16 倍；
/// 3. 容量上限与防 OOM 保护：默认最大 100,000 条目，支持自定义容量；
/// 4. 内置指标统计：自动记录命中、未命中、失效淘汰次数；
/// 5. 天然实现 `CacheStore`，支持 TTL、前缀批量删除 (`del_prefix`) 与计数器。
#[derive(Clone)]
pub struct LocalMemoryStore {
    pub(crate) shards: Arc<Vec<RwLock<HashMap<String, MemoryEntry>>>>,
    pub(crate) max_capacity_per_shard: usize,
    pub(crate) revision: Arc<RwLock<crate::revision::RevisionClock>>,
    pub(crate) stats: CacheStats,
}

pub type LocalMemoryManager = LocalMemoryStore;
pub type LocalMemory = LocalMemoryStore;

/// 便捷工厂函数
pub fn create_local_memory_manager() -> LocalMemoryStore {
    LocalMemoryStore::new()
}

impl Default for LocalMemoryStore {
    fn default() -> Self {
        Self::with_capacity(DEFAULT_CAPACITY)
    }
}

impl LocalMemoryStore {
    /// 创建一个新的本地内存缓存实例（默认容量 100,000）
    pub fn new() -> Self {
        Self::default()
    }

    /// 创建具有指定最大条目容量的内存缓存实例
    pub fn with_capacity(max_capacity: usize) -> Self {
        let max_per_shard = (max_capacity / DEFAULT_SHARD_COUNT).max(1);
        let mut shards = Vec::with_capacity(DEFAULT_SHARD_COUNT);
        for _ in 0..DEFAULT_SHARD_COUNT {
            shards.push(RwLock::new(HashMap::new()));
        }

        Self {
            shards: Arc::new(shards),
            max_capacity_per_shard: max_per_shard,
            revision: Arc::new(RwLock::new(crate::revision::RevisionClock::default())),
            stats: CacheStats::new(),
        }
    }

    /// 获取缓存统计快照
    pub fn stats(&self) -> CacheStatsSummary {
        self.stats.summary()
    }

    /// 重置缓存统计计数
    pub fn reset_stats(&self) {
        self.stats.reset();
    }

    #[inline]
    pub(crate) fn get_shard(&self, key: &str) -> &RwLock<HashMap<String, MemoryEntry>> {
        let idx = shard_idx(key, self.shards.len());
        &self.shards[idx]
    }

    /// 分片容量上限与淘汰保护：先淘汰过期 Key，若仍满淘汰最接近过期或首个 Key
    pub(crate) fn ensure_shard_capacity(
        &self,
        map: &mut HashMap<String, MemoryEntry>,
        key: &str,
    ) {
        if map.len() >= self.max_capacity_per_shard && !map.contains_key(key) {
            let now = Instant::now();
            let before = map.len();
            map.retain(|_, v| match v.expires_at {
                Some(exp) => exp > now,
                None => true,
            });
            let purged = before - map.len();
            if purged > 0 {
                self.stats.record_eviction(purged as u64);
            }

            if map.len() >= self.max_capacity_per_shard {
                let candidate = map
                    .iter()
                    .filter_map(|(k, v)| v.expires_at.map(|exp| (k.clone(), exp)))
                    .min_by_key(|(_, exp)| *exp)
                    .map(|(k, _)| k);

                if let Some(k) = candidate {
                    map.remove(&k);
                    self.stats.record_eviction(1);
                } else if let Some(k) = map.keys().next().cloned() {
                    map.remove(&k);
                    self.stats.record_eviction(1);
                }
            }
        }
    }

    /// 获取原始字符串值
    pub async fn get(&self, key: &str) -> CacheResult<Option<String>> {
        let shard = self.get_shard(key);
        let map = shard.read().await;
        if let Some(entry) = map.get(key) {
            if !entry.is_expired() {
                return match &entry.value {
                    MemoryValue::String(val) => {
                        self.stats.record_hit();
                        Ok(Some(val.clone()))
                    }
                    _ => Err(CacheError::type_mismatch(WRONGTYPE_ERR)),
                };
            }
        }
        self.stats.record_miss();
        Ok(None)
    }

    /// 设置键值并指定过期时间（秒，None 为永不过期）
    pub async fn set(&self, key: &str, value: &str, ttl_secs: Option<u64>) -> CacheResult<()> {
        let expires_at = ttl_secs.map(|ttl| Instant::now() + Duration::from_secs(ttl));
        let shard = self.get_shard(key);
        let mut map = shard.write().await;
        self.ensure_shard_capacity(&mut map, key);
        map.insert(
            key.to_string(),
            MemoryEntry {
                value: MemoryValue::String(value.to_string()),
                expires_at,
            },
        );
        Ok(())
    }

    /// 设置键值对并附带生存时间秒数 (SETEX key seconds value)
    pub async fn set_ex(&self, key: &str, value: &str, ttl_secs: u64) -> CacheResult<()> {
        self.set(key, value, Some(ttl_secs)).await
    }

    /// 删除指定键，若存在且未过期返回 true
    pub async fn del(&self, key: &str) -> CacheResult<bool> {
        let mut revision = self.revision.write().await;
        revision.invalidate(key, false);
        let shard = self.get_shard(key);
        let mut map = shard.write().await;
        let removed = map.remove(key).is_some_and(|entry| !entry.is_expired());
        if removed {
            self.stats.record_eviction(1);
        }
        Ok(removed)
    }

    /// 批量删除指定 key，返回实际删除未过期 key 的数量
    pub async fn del_many(&self, keys: &[&str]) -> CacheResult<usize> {
        if keys.is_empty() {
            return Ok(0);
        }
        let mut revision = self.revision.write().await;
        for key in keys {
            revision.invalidate(key, false);
        }
        let mut count = 0;
        for key in keys {
            let shard = self.get_shard(key);
            let mut map = shard.write().await;
            if map.remove(*key).is_some_and(|entry| !entry.is_expired()) {
                count += 1;
            }
        }
        if count > 0 {
            self.stats.record_eviction(count as u64);
        }
        Ok(count)
    }

    /// 判断键是否存在且未过期
    pub async fn exists(&self, key: &str) -> CacheResult<bool> {
        let shard = self.get_shard(key);
        let map = shard.read().await;
        if let Some(entry) = map.get(key) {
            return Ok(!entry.is_expired());
        }
        Ok(false)
    }

    /// 为指定 key 设置生存时间秒数 (EXPIRE key seconds)
    pub async fn expire(&self, key: &str, ttl_secs: u64) -> CacheResult<bool> {
        if ttl_secs == 0 {
            return self.del(key).await;
        }
        let shard = self.get_shard(key);
        let mut map = shard.write().await;
        if let Some(entry) = map.get_mut(key) {
            if !entry.is_expired() {
                entry.expires_at = Some(Instant::now() + Duration::from_secs(ttl_secs));
                return Ok(true);
            } else {
                map.remove(key);
            }
        }
        Ok(false)
    }

    /// 查询剩余 TTL 秒数
    pub async fn ttl(&self, key: &str) -> CacheResult<Option<i64>> {
        let shard = self.get_shard(key);
        let map = shard.read().await;
        if let Some(entry) = map.get(key) {
            return Ok(entry.remaining_ttl_secs());
        }
        Ok(None)
    }

    /// 移除 key 的过期时间，使其持久化 (PERSIST key)
    pub async fn persist(&self, key: &str) -> CacheResult<bool> {
        let shard = self.get_shard(key);
        let mut map = shard.write().await;
        if let Some(entry) = map.get_mut(key) {
            if !entry.is_expired() && entry.expires_at.is_some() {
                entry.expires_at = None;
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// 删除指定前缀的所有未过期键
    pub async fn del_prefix(&self, prefix: &str) -> CacheResult<usize> {
        let mut revision = self.revision.write().await;
        revision.invalidate(prefix, true);
        let mut total_deleted = 0;
        for shard in self.shards.iter() {
            let mut map = shard.write().await;
            map.retain(|k, entry| {
                if k.starts_with(prefix) {
                    if !entry.is_expired() {
                        total_deleted += 1;
                    }
                    false
                } else {
                    true
                }
            });
        }
        if total_deleted > 0 {
            self.stats.record_eviction(total_deleted as u64);
        }
        Ok(total_deleted)
    }

    /// 原子自增 (INCRBY)
    pub async fn incr_by(&self, key: &str, delta: i64) -> CacheResult<i64> {
        self.incr_with_ttl(key, delta, None).await
    }

    pub(crate) async fn incr_with_ttl(
        &self,
        key: &str,
        delta: i64,
        ttl: Option<Duration>,
    ) -> CacheResult<i64> {
        let shard = self.get_shard(key);
        let mut map = shard.write().await;
        let mut expires_at = None;
        let current_val = if let Some(entry) = map.get(key) {
            if entry.is_expired() {
                0
            } else {
                expires_at = entry.expires_at;
                match &entry.value {
                    MemoryValue::String(s) => s.parse::<i64>().map_err(|_| {
                        CacheError::type_mismatch("value is not an integer or out of range")
                    })?,
                    _ => return Err(CacheError::type_mismatch(WRONGTYPE_ERR)),
                }
            }
        } else {
            0
        };

        if let (None, Some(ttl)) = (expires_at, ttl) {
            expires_at = Some(
                Instant::now()
                    .checked_add(ttl)
                    .ok_or_else(|| CacheError::backend("counter TTL out of range"))?,
            );
        }
        let new_val = current_val
            .checked_add(delta)
            .ok_or_else(|| CacheError::backend("increment or decrement would overflow"))?;
        self.ensure_shard_capacity(&mut map, key);
        map.insert(
            key.to_string(),
            MemoryEntry {
                value: MemoryValue::String(new_val.to_string()),
                expires_at,
            },
        );
        Ok(new_val)
    }

    /// 原子自增别名 (INCR / INCRBY)
    #[inline]
    pub async fn incr(&self, key: &str, delta: i64) -> CacheResult<i64> {
        self.incr_by(key, delta).await
    }

    /// 原子自减别名 (DECR / DECRBY)
    #[inline]
    pub async fn decr(&self, key: &str, delta: i64) -> CacheResult<i64> {
        self.incr_by(key, -delta).await
    }

    /// 清空所有数据
    pub async fn clear(&self) {
        let mut revision = self.revision.write().await;
        revision.invalidate("", true);
        let mut total_cleared = 0;
        for shard in self.shards.iter() {
            let mut map = shard.write().await;
            total_cleared += map.len();
            map.clear();
        }
        if total_cleared > 0 {
            self.stats.record_eviction(total_cleared as u64);
        }
    }

    /// 主动清理所有已过期条目
    pub async fn purge_expired(&self) -> usize {
        let now = Instant::now();
        let mut total_purged = 0;
        for shard in self.shards.iter() {
            let mut map = shard.write().await;
            let before = map.len();
            map.retain(|_, entry| match entry.expires_at {
                Some(exp) => exp > now,
                None => true,
            });
            total_purged += before - map.len();
        }
        if total_purged > 0 {
            self.stats.record_eviction(total_purged as u64);
        }
        total_purged
    }

    /// 当前有效数据量
    pub async fn len(&self) -> usize {
        let now = Instant::now();
        let mut count = 0;
        for shard in self.shards.iter() {
            let map = shard.read().await;
            count += map
                .values()
                .filter(|e| match e.expires_at {
                    Some(exp) => exp > now,
                    None => true,
                })
                .count();
        }
        count
    }

    /// 当前是否为空
    pub async fn is_empty(&self) -> bool {
        self.len().await == 0
    }

    /// 返回当前未过期键的数量 (DBSIZE)
    #[inline]
    pub async fn dbsize(&self) -> usize {
        self.len().await
    }

    /// 清空当前内存数据库的所有数据 (FLUSHDB)
    #[inline]
    pub async fn flushdb(&self) -> CacheResult<()> {
        self.clear().await;
        Ok(())
    }

    /// 主动扫描并清理所有已过期的 key，返回实际清理的数量 (Reaper / Eviction)
    #[inline]
    pub async fn cleanup_expired(&self) -> usize {
        self.purge_expired().await
    }
}

#[async_trait]
impl CacheStore for LocalMemoryStore {
    async fn revision(&self, key: &str) -> CacheResult<Option<crate::CacheRevision>> {
        Ok(Some(self.revision.read().await.snapshot(key)))
    }

    async fn set_if_revision(
        &self,
        key: &str,
        value: &str,
        ttl_secs: Option<u64>,
        expected: &crate::CacheRevision,
    ) -> CacheResult<bool> {
        let revision = self.revision.read().await;
        if &revision.snapshot(key) != expected {
            return Ok(false);
        }
        self.set(key, value, ttl_secs).await?;
        Ok(true)
    }

    async fn get(&self, key: &str) -> CacheResult<Option<String>> {
        self.get(key).await
    }

    async fn set(&self, key: &str, value: &str, ttl_secs: Option<u64>) -> CacheResult<()> {
        self.set(key, value, ttl_secs).await
    }

    async fn del(&self, key: &str) -> CacheResult<()> {
        let _ = self.del(key).await?;
        Ok(())
    }

    async fn exists(&self, key: &str) -> CacheResult<bool> {
        self.exists(key).await
    }

    async fn del_prefix(&self, prefix: &str) -> CacheResult<usize> {
        self.del_prefix(prefix).await
    }

    async fn purge_expired(&self) -> CacheResult<usize> {
        Ok(self.purge_expired().await)
    }
}
