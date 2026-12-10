//! 统一 KV 存储门面 (KvStore)
//!
//! 抹平 Redis 与 LocalMemoryStore 的差异，提供高内聚、零心智负担的统一异步 KV 存储入口：
//! 1. 统一支持 String / TTL / Counter / Hash / List / Set / Pattern Keys / JSON 序列化；
//! 2. 天然实现 `CacheStore`，可直接作为 `DynamicCache` 的底层存储驱动；
//! 3. 支持 Redis 与 LocalMemoryStore 透明切换与故障平滑降级。

use crate::backend::LocalMemoryStore;
#[cfg(feature = "redis")]
use crate::backend::RedisStore;
use crate::error::CacheResult;
use crate::traits::CacheStore;
use async_trait::async_trait;
#[cfg(feature = "redis")]
use redis::aio::ConnectionManager;
#[cfg(feature = "redis")]
use redis::AsyncCommands;
use serde::de::DeserializeOwned;
use serde::Serialize;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

/// 底层存储后端枚举类型
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KvBackendKind {
    Redis,
    Memory,
}

/// 底层驱动引擎枚举
#[derive(Clone)]
pub enum KvBackend {
    #[cfg(feature = "redis")]
    Redis(ConnectionManager),
    Memory(LocalMemoryStore),
}

/// 统一 KV 数据库门面 (KvStore)
#[derive(Clone)]
pub struct KvStore {
    backend: Arc<KvBackend>,
}

impl Default for KvStore {
    fn default() -> Self {
        Self::new_memory()
    }
}

impl KvStore {
    /// 创建基于默认内存驱动 (16 分片 + 100,000 容量上限) 的 KvStore
    pub fn new_memory() -> Self {
        Self {
            backend: Arc::new(KvBackend::Memory(LocalMemoryStore::new())),
        }
    }

    /// 创建指定容量上限的内存驱动 KvStore
    pub fn with_memory_capacity(max_capacity: usize) -> Self {
        Self {
            backend: Arc::new(KvBackend::Memory(LocalMemoryStore::with_capacity(
                max_capacity,
            ))),
        }
    }

    /// 创建基于已有内存管理器的 KvStore
    pub fn from_memory(memory: LocalMemoryStore) -> Self {
        Self {
            backend: Arc::new(KvBackend::Memory(memory)),
        }
    }

    /// 创建基于 Redis 连接管理器的 KvStore
    #[cfg(feature = "redis")]
    pub fn new_redis(manager: ConnectionManager) -> Self {
        Self {
            backend: Arc::new(KvBackend::Redis(manager)),
        }
    }

    /// 通过 Redis URL 连接创建 KvStore（连接失败返回错误）
    #[cfg(feature = "redis")]
    pub async fn connect_redis(url: &str) -> CacheResult<Self> {
        let store = RedisStore::connect(url).await?;
        Ok(Self::new_redis(store.connection_manager()))
    }

    /// 获取当前生效的后端驱动类型
    pub fn kind(&self) -> KvBackendKind {
        match self.backend.as_ref() {
            #[cfg(feature = "redis")]
            KvBackend::Redis(_) => KvBackendKind::Redis,
            KvBackend::Memory(_) => KvBackendKind::Memory,
        }
    }

    /// 当前是否运行在 Redis 驱动下
    pub fn is_redis(&self) -> bool {
        self.kind() == KvBackendKind::Redis
    }

    /// 当前是否运行在 LocalMemory 驱动下
    pub fn is_memory(&self) -> bool {
        self.kind() == KvBackendKind::Memory
    }

    /// 获取底层驱动枚举引用
    pub fn backend(&self) -> &KvBackend {
        self.backend.as_ref()
    }

    /// 获取指定 key 的字符串值 (GET key)
    pub async fn get(&self, key: &str) -> CacheResult<Option<String>> {
        match self.backend.as_ref() {
            #[cfg(feature = "redis")]
            KvBackend::Redis(mgr) => {
                let mut conn = mgr.clone();
                Ok(conn.get(key).await?)
            }
            KvBackend::Memory(mem) => mem.get(key).await,
        }
    }

    /// 设置键值对，永久有效 (SET key value)
    pub async fn set(&self, key: &str, value: &str) -> CacheResult<()> {
        match self.backend.as_ref() {
            #[cfg(feature = "redis")]
            KvBackend::Redis(mgr) => {
                let mut conn = mgr.clone();
                let _: () = conn.set(key, value).await?;
                Ok(())
            }
            KvBackend::Memory(mem) => mem.set(key, value, None).await,
        }
    }

    /// 设置键值对并附带生存时间秒数 (SETEX key seconds value)
    pub async fn set_ex(&self, key: &str, value: &str, ttl_secs: u64) -> CacheResult<()> {
        match self.backend.as_ref() {
            #[cfg(feature = "redis")]
            KvBackend::Redis(mgr) => {
                CacheStore::set(
                    &RedisStore::from_manager(mgr.clone()),
                    key,
                    value,
                    Some(ttl_secs),
                )
                .await
            }
            KvBackend::Memory(mem) => mem.set_ex(key, value, ttl_secs).await,
        }
    }

    /// 仅当 key 不存在时设置，成功返回 true (SETNX key value)
    pub async fn set_nx(&self, key: &str, value: &str, ttl_secs: Option<u64>) -> CacheResult<bool> {
        match self.backend.as_ref() {
            #[cfg(feature = "redis")]
            KvBackend::Redis(mgr) => {
                let mut conn = mgr.clone();
                match ttl_secs {
                    Some(0) => Ok(false),
                    Some(ttl) => {
                        let res: Option<String> = redis::cmd("SET")
                            .arg(key)
                            .arg(value)
                            .arg("EX")
                            .arg(ttl)
                            .arg("NX")
                            .query_async(&mut conn)
                            .await?;
                        Ok(res.is_some())
                    }
                    None => Ok(conn.set_nx(key, value).await?),
                }
            }
            KvBackend::Memory(mem) => mem.set_nx(key, value, ttl_secs).await,
        }
    }

    /// 设置新值并返回旧值 (GETSET key value)
    pub async fn getset(&self, key: &str, value: &str) -> CacheResult<Option<String>> {
        match self.backend.as_ref() {
            #[cfg(feature = "redis")]
            KvBackend::Redis(mgr) => {
                let mut conn = mgr.clone();
                Ok(conn.getset(key, value).await?)
            }
            KvBackend::Memory(mem) => mem.getset(key, value).await,
        }
    }

    /// 批量获取多个 key 的值 (MGET)
    pub async fn mget(&self, keys: &[&str]) -> CacheResult<Vec<Option<String>>> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        match self.backend.as_ref() {
            #[cfg(feature = "redis")]
            KvBackend::Redis(mgr) => {
                let mut conn = mgr.clone();
                Ok(redis::cmd("MGET").arg(keys).query_async(&mut conn).await?)
            }
            KvBackend::Memory(mem) => mem.mget(keys).await,
        }
    }

    /// 批量设置多个键值对 (MSET)
    pub async fn mset(&self, pairs: &[(&str, &str)]) -> CacheResult<()> {
        if pairs.is_empty() {
            return Ok(());
        }
        match self.backend.as_ref() {
            #[cfg(feature = "redis")]
            KvBackend::Redis(mgr) => {
                let mut conn = mgr.clone();
                let _: () = conn.mset(pairs).await?;
                Ok(())
            }
            KvBackend::Memory(mem) => mem.mset(pairs).await,
        }
    }

    /// 删除指定 key，若存在并删除成功返回 true (DEL key)
    pub async fn del(&self, key: &str) -> CacheResult<bool> {
        match self.backend.as_ref() {
            #[cfg(feature = "redis")]
            KvBackend::Redis(mgr) => {
                let count = RedisStore::from_manager(mgr.clone()).delete(key).await?;
                Ok(count > 0)
            }
            KvBackend::Memory(mem) => mem.del(key).await,
        }
    }

    /// 批量删除指定 key，返回实际删除数量
    pub async fn del_many(&self, keys: &[&str]) -> CacheResult<usize> {
        if keys.is_empty() {
            return Ok(0);
        }
        match self.backend.as_ref() {
            #[cfg(feature = "redis")]
            KvBackend::Redis(mgr) => {
                RedisStore::from_manager(mgr.clone())
                    .delete_many(keys)
                    .await
            }
            KvBackend::Memory(mem) => mem.del_many(keys).await,
        }
    }

    /// 根据前缀批量删除 key，返回实际删除数量
    pub async fn del_prefix(&self, prefix: &str) -> CacheResult<usize> {
        match self.backend.as_ref() {
            #[cfg(feature = "redis")]
            KvBackend::Redis(mgr) => {
                CacheStore::del_prefix(&RedisStore::from_manager(mgr.clone()), prefix).await
            }
            KvBackend::Memory(mem) => mem.del_prefix(prefix).await,
        }
    }

    /// 判断指定 key 是否存在且未过期 (EXISTS key)
    pub async fn exists(&self, key: &str) -> CacheResult<bool> {
        match self.backend.as_ref() {
            #[cfg(feature = "redis")]
            KvBackend::Redis(mgr) => {
                let mut conn = mgr.clone();
                Ok(conn.exists(key).await?)
            }
            KvBackend::Memory(mem) => mem.exists(key).await,
        }
    }

    /// 为指定 key 设置生存时间秒数 (EXPIRE key seconds)
    pub async fn expire(&self, key: &str, ttl_secs: u64) -> CacheResult<bool> {
        if ttl_secs == 0 {
            return self.del(key).await;
        }
        match self.backend.as_ref() {
            #[cfg(feature = "redis")]
            KvBackend::Redis(mgr) => {
                let mut conn = mgr.clone();
                Ok(conn.expire(key, ttl_secs as i64).await?)
            }
            KvBackend::Memory(mem) => mem.expire(key, ttl_secs).await,
        }
    }

    /// 获取 key 的剩余生存时间（秒） (TTL key)
    pub async fn ttl(&self, key: &str) -> CacheResult<Option<i64>> {
        match self.backend.as_ref() {
            #[cfg(feature = "redis")]
            KvBackend::Redis(mgr) => {
                let mut conn = mgr.clone();
                let res: i64 = conn.ttl(key).await?;
                if res == -2 {
                    Ok(None)
                } else {
                    Ok(Some(res))
                }
            }
            KvBackend::Memory(mem) => mem.ttl(key).await,
        }
    }

    /// 移除 key 的过期时间，使其持久化 (PERSIST key)
    pub async fn persist(&self, key: &str) -> CacheResult<bool> {
        match self.backend.as_ref() {
            #[cfg(feature = "redis")]
            KvBackend::Redis(mgr) => {
                let mut conn = mgr.clone();
                Ok(conn.persist(key).await?)
            }
            KvBackend::Memory(mem) => mem.persist(key).await,
        }
    }

    /// 将 key 储存的数字值按 delta 递增 (INCR / INCRBY)
    pub async fn incr(&self, key: &str, delta: i64) -> CacheResult<i64> {
        match self.backend.as_ref() {
            #[cfg(feature = "redis")]
            KvBackend::Redis(mgr) => {
                let mut conn = mgr.clone();
                Ok(conn.incr(key, delta).await?)
            }
            KvBackend::Memory(mem) => mem.incr(key, delta).await,
        }
    }

    /// Increment atomically and set a TTL if the counter has none.
    /// An existing expiration keeps its original deadline.
    pub async fn incr_with_ttl(&self, key: &str, delta: i64, ttl_secs: u64) -> CacheResult<i64> {
        // Redis represents expiry timestamps as signed milliseconds.
        let ttl_secs = ttl_secs.max(1);
        if ttl_secs > i64::MAX as u64 / 2_000 {
            return Err(crate::error::CacheError::backend(
                "counter TTL out of range",
            ));
        }
        match self.backend.as_ref() {
            #[cfg(feature = "redis")]
            KvBackend::Redis(mgr) => {
                let mut conn = mgr.clone();
                let result: String = redis::Script::new(
                    "redis.call('INCRBY', KEYS[1], ARGV[1]);
                     if redis.call('PTTL', KEYS[1]) == -1 then
                         redis.call('EXPIRE', KEYS[1], ARGV[2]);
                     end;
                     return redis.call('GET', KEYS[1])",
                )
                .key(key)
                .arg(delta)
                .arg(ttl_secs)
                .invoke_async(&mut conn)
                .await?;
                result
                    .parse()
                    .map_err(|_| crate::error::CacheError::backend("invalid counter"))
            }
            KvBackend::Memory(mem) => {
                mem.incr_with_ttl(key, delta, Some(std::time::Duration::from_secs(ttl_secs)))
                    .await
            }
        }
    }

    /// 将 key 储存的数字值按 delta 递减 (DECR / DECRBY)
    pub async fn decr(&self, key: &str, delta: i64) -> CacheResult<i64> {
        self.incr(key, -delta).await
    }

    /// 获取哈希表中指定字段的值 (HGET key field)
    pub async fn hget(&self, key: &str, field: &str) -> CacheResult<Option<String>> {
        match self.backend.as_ref() {
            #[cfg(feature = "redis")]
            KvBackend::Redis(mgr) => {
                let mut conn = mgr.clone();
                Ok(conn.hget(key, field).await?)
            }
            KvBackend::Memory(mem) => mem.hget(key, field).await,
        }
    }

    /// 设置哈希表字段的值，如果是新建字段返回 true (HSET key field value)
    pub async fn hset(&self, key: &str, field: &str, value: &str) -> CacheResult<bool> {
        match self.backend.as_ref() {
            #[cfg(feature = "redis")]
            KvBackend::Redis(mgr) => {
                let mut conn = mgr.clone();
                Ok(conn.hset(key, field, value).await?)
            }
            KvBackend::Memory(mem) => mem.hset(key, field, value).await,
        }
    }

    /// 删除哈希表中的指定字段 (HDEL key field)
    pub async fn hdel(&self, key: &str, field: &str) -> CacheResult<bool> {
        match self.backend.as_ref() {
            #[cfg(feature = "redis")]
            KvBackend::Redis(mgr) => {
                let mut conn = mgr.clone();
                let count: usize = conn.hdel(key, field).await?;
                Ok(count > 0)
            }
            KvBackend::Memory(mem) => mem.hdel(key, field).await,
        }
    }

    /// 获取哈希表中所有的键值对 (HGETALL key)
    pub async fn hgetall(&self, key: &str) -> CacheResult<HashMap<String, String>> {
        match self.backend.as_ref() {
            #[cfg(feature = "redis")]
            KvBackend::Redis(mgr) => {
                let mut conn = mgr.clone();
                Ok(conn.hgetall(key).await?)
            }
            KvBackend::Memory(mem) => mem.hgetall(key).await,
        }
    }

    /// 查看哈希表中指定字段是否存在 (HEXISTS key field)
    pub async fn hexists(&self, key: &str, field: &str) -> CacheResult<bool> {
        match self.backend.as_ref() {
            #[cfg(feature = "redis")]
            KvBackend::Redis(mgr) => {
                let mut conn = mgr.clone();
                Ok(conn.hexists(key, field).await?)
            }
            KvBackend::Memory(mem) => mem.hexists(key, field).await,
        }
    }

    /// 获取哈希表中字段的数量 (HLEN key)
    pub async fn hlen(&self, key: &str) -> CacheResult<usize> {
        match self.backend.as_ref() {
            #[cfg(feature = "redis")]
            KvBackend::Redis(mgr) => {
                let mut conn = mgr.clone();
                Ok(conn.hlen(key).await?)
            }
            KvBackend::Memory(mem) => mem.hlen(key).await,
        }
    }

    /// 获取哈希表中的所有字段名 (HKEYS key)
    pub async fn hkeys(&self, key: &str) -> CacheResult<Vec<String>> {
        match self.backend.as_ref() {
            #[cfg(feature = "redis")]
            KvBackend::Redis(mgr) => {
                let mut conn = mgr.clone();
                Ok(conn.hkeys(key).await?)
            }
            KvBackend::Memory(mem) => mem.hkeys(key).await,
        }
    }

    /// 将元素插入到列表头部 (LPUSH key value)
    pub async fn lpush(&self, key: &str, value: &str) -> CacheResult<usize> {
        match self.backend.as_ref() {
            #[cfg(feature = "redis")]
            KvBackend::Redis(mgr) => {
                let mut conn = mgr.clone();
                Ok(conn.lpush(key, value).await?)
            }
            KvBackend::Memory(mem) => mem.lpush(key, value).await,
        }
    }

    /// 将元素插入到列表尾部 (RPUSH key value)
    pub async fn rpush(&self, key: &str, value: &str) -> CacheResult<usize> {
        match self.backend.as_ref() {
            #[cfg(feature = "redis")]
            KvBackend::Redis(mgr) => {
                let mut conn = mgr.clone();
                Ok(conn.rpush(key, value).await?)
            }
            KvBackend::Memory(mem) => mem.rpush(key, value).await,
        }
    }

    /// 移出并获取列表的第一个元素 (LPOP key)
    pub async fn lpop(&self, key: &str) -> CacheResult<Option<String>> {
        match self.backend.as_ref() {
            #[cfg(feature = "redis")]
            KvBackend::Redis(mgr) => {
                let mut conn = mgr.clone();
                Ok(conn.lpop(key, None).await?)
            }
            KvBackend::Memory(mem) => mem.lpop(key).await,
        }
    }

    /// 移出并获取列表的最后一个元素 (RPOP key)
    pub async fn rpop(&self, key: &str) -> CacheResult<Option<String>> {
        match self.backend.as_ref() {
            #[cfg(feature = "redis")]
            KvBackend::Redis(mgr) => {
                let mut conn = mgr.clone();
                Ok(conn.rpop(key, None).await?)
            }
            KvBackend::Memory(mem) => mem.rpop(key).await,
        }
    }

    /// 获取列表的长度 (LLEN key)
    pub async fn llen(&self, key: &str) -> CacheResult<usize> {
        match self.backend.as_ref() {
            #[cfg(feature = "redis")]
            KvBackend::Redis(mgr) => {
                let mut conn = mgr.clone();
                Ok(conn.llen(key).await?)
            }
            KvBackend::Memory(mem) => mem.llen(key).await,
        }
    }

    /// 获取列表中指定区间内的元素 (LRANGE key start stop)
    pub async fn lrange(&self, key: &str, start: isize, stop: isize) -> CacheResult<Vec<String>> {
        match self.backend.as_ref() {
            #[cfg(feature = "redis")]
            KvBackend::Redis(mgr) => {
                let mut conn = mgr.clone();
                Ok(conn.lrange(key, start, stop).await?)
            }
            KvBackend::Memory(mem) => mem.lrange(key, start, stop).await,
        }
    }

    /// 向集合添加一个成员 (SADD key member)
    pub async fn sadd(&self, key: &str, member: &str) -> CacheResult<bool> {
        match self.backend.as_ref() {
            #[cfg(feature = "redis")]
            KvBackend::Redis(mgr) => {
                let mut conn = mgr.clone();
                let count: usize = conn.sadd(key, member).await?;
                Ok(count > 0)
            }
            KvBackend::Memory(mem) => mem.sadd(key, member).await,
        }
    }

    /// 从集合中移除一个成员 (SREM key member)
    pub async fn srem(&self, key: &str, member: &str) -> CacheResult<bool> {
        match self.backend.as_ref() {
            #[cfg(feature = "redis")]
            KvBackend::Redis(mgr) => {
                let mut conn = mgr.clone();
                let count: usize = conn.srem(key, member).await?;
                Ok(count > 0)
            }
            KvBackend::Memory(mem) => mem.srem(key, member).await,
        }
    }

    /// 获取集合中的所有成员 (SMEMBERS key)
    pub async fn smembers(&self, key: &str) -> CacheResult<HashSet<String>> {
        match self.backend.as_ref() {
            #[cfg(feature = "redis")]
            KvBackend::Redis(mgr) => {
                let mut conn = mgr.clone();
                Ok(conn.smembers(key).await?)
            }
            KvBackend::Memory(mem) => mem.smembers(key).await,
        }
    }

    /// 判断 member 元素是否是集合 key 的成员 (SISMEMBER key member)
    pub async fn sismember(&self, key: &str, member: &str) -> CacheResult<bool> {
        match self.backend.as_ref() {
            #[cfg(feature = "redis")]
            KvBackend::Redis(mgr) => {
                let mut conn = mgr.clone();
                Ok(conn.sismember(key, member).await?)
            }
            KvBackend::Memory(mem) => mem.sismember(key, member).await,
        }
    }

    /// 获取集合中元素的数量 (SCARD key)
    pub async fn scard(&self, key: &str) -> CacheResult<usize> {
        match self.backend.as_ref() {
            #[cfg(feature = "redis")]
            KvBackend::Redis(mgr) => {
                let mut conn = mgr.clone();
                Ok(conn.scard(key).await?)
            }
            KvBackend::Memory(mem) => mem.scard(key).await,
        }
    }

    /// 查找所有符合模式的 key（Redis 下使用非阻塞 SCAN 替代阻塞式 KEYS）
    pub async fn keys(&self, pattern: Option<&str>) -> CacheResult<Vec<String>> {
        match self.backend.as_ref() {
            #[cfg(feature = "redis")]
            KvBackend::Redis(mgr) => {
                RedisStore::from_manager(mgr.clone())
                    .scan_keys(pattern)
                    .await
            }
            KvBackend::Memory(mem) => mem.keys(pattern).await,
        }
    }

    /// 返回当前数据库未过期键的数量 (DBSIZE)
    pub async fn dbsize(&self) -> usize {
        match self.backend.as_ref() {
            #[cfg(feature = "redis")]
            KvBackend::Redis(mgr) => {
                let mut conn = mgr.clone();
                redis::cmd("DBSIZE")
                    .query_async(&mut conn)
                    .await
                    .unwrap_or(0)
            }
            KvBackend::Memory(mem) => mem.dbsize().await,
        }
    }

    /// 清空当前数据库的所有数据 (FLUSHDB)
    pub async fn flushdb(&self) -> CacheResult<()> {
        match self.backend.as_ref() {
            #[cfg(feature = "redis")]
            KvBackend::Redis(mgr) => {
                let mut conn = mgr.clone();
                let _: () = redis::cmd("FLUSHDB").query_async(&mut conn).await?;
                Ok(())
            }
            KvBackend::Memory(mem) => mem.flushdb().await,
        }
    }

    /// 主动清理已过期条目（内存模式下释放过期条目，Redis 模式下返回 0）
    pub async fn cleanup_expired(&self) -> usize {
        match self.backend.as_ref() {
            #[cfg(feature = "redis")]
            KvBackend::Redis(_) => 0,
            KvBackend::Memory(mem) => mem.cleanup_expired().await,
        }
    }

    /// 获取 JSON 反序列化对象（严格模式：JSON 格式损坏返回 Err）
    pub async fn get_json<T: DeserializeOwned>(&self, key: &str) -> CacheResult<Option<T>> {
        if let Some(s) = self.get(key).await? {
            let obj = serde_json::from_str::<T>(&s)?;
            return Ok(Some(obj));
        }
        Ok(None)
    }

    /// 存储 JSON 序列化对象
    pub async fn set_json<T: Serialize + Send + Sync>(
        &self,
        key: &str,
        value: &T,
        ttl_secs: Option<u64>,
    ) -> CacheResult<()> {
        let json_str = serde_json::to_string(value)?;
        if let Some(ttl) = ttl_secs {
            self.set_ex(key, &json_str, ttl).await
        } else {
            self.set(key, &json_str).await
        }
    }
}

#[async_trait]
impl CacheStore for KvStore {
    async fn revision(&self, key: &str) -> CacheResult<Option<crate::CacheRevision>> {
        match self.backend.as_ref() {
            #[cfg(feature = "redis")]
            KvBackend::Redis(manager) => {
                CacheStore::revision(&RedisStore::from_manager(manager.clone()), key).await
            }
            KvBackend::Memory(memory) => CacheStore::revision(memory, key).await,
        }
    }

    async fn set_if_revision(
        &self,
        key: &str,
        value: &str,
        ttl: Option<u64>,
        revision: &crate::CacheRevision,
    ) -> CacheResult<bool> {
        match self.backend.as_ref() {
            #[cfg(feature = "redis")]
            KvBackend::Redis(manager) => {
                CacheStore::set_if_revision(
                    &RedisStore::from_manager(manager.clone()),
                    key,
                    value,
                    ttl,
                    revision,
                )
                .await
            }
            KvBackend::Memory(memory) => {
                CacheStore::set_if_revision(memory, key, value, ttl, revision).await
            }
        }
    }

    async fn get(&self, key: &str) -> CacheResult<Option<String>> {
        self.get(key).await
    }

    async fn set(&self, key: &str, value: &str, ttl_secs: Option<u64>) -> CacheResult<()> {
        if let Some(ttl) = ttl_secs {
            self.set_ex(key, value, ttl).await
        } else {
            self.set(key, value).await
        }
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
        Ok(self.cleanup_expired().await)
    }
}
