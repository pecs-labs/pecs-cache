//! Redis 异步存储后端实现 (RedisStore)
//!
//! 基于 `redis-rs` 官方提供的 `ConnectionManager`，具备自动重连、克隆开销低、完全非阻塞等特性。

use crate::error::{CacheError, CacheResult};
use crate::traits::CacheStore;
use async_trait::async_trait;
use redis::aio::ConnectionManager;
use redis::{AsyncCommands, Client};

const REVISION_KEY: &str = "__pecs_cache_revision_v2__";

/// 高性能 Redis 异步缓存存储后端
#[derive(Clone)]
pub struct RedisStore {
    manager: ConnectionManager,
}

impl RedisStore {
    /// 基于外部微服务已存在的 `ConnectionManager` 创建存储适配器
    ///
    /// 极其推荐在微服务中使用此方式：微服务自身管理连接池，与分布式锁、队列等共享同一连接。
    pub fn from_manager(manager: ConnectionManager) -> Self {
        Self { manager }
    }

    /// 通过 Redis URL 直接建立异步连接（新项目极简开箱即用）
    ///
    /// 支持 URL 格式：`redis://:password@127.0.0.1:6379/0`
    pub async fn connect(url: &str) -> CacheResult<Self> {
        let client = Client::open(url)
            .map_err(|e| CacheError::backend(format!("无法解析 Redis URL: {e}")))?;
        let manager = client
            .get_connection_manager()
            .await
            .map_err(|e| CacheError::backend(format!("建立 Redis 连接管理器失败: {e}")))?;

        Ok(Self { manager })
    }

    /// Delete through the same revision protocol while preserving DEL's count.
    pub async fn delete(&self, key: &str) -> CacheResult<usize> {
        let mut conn = self.manager.clone();
        Ok(redis::Script::new(
            "redis.call('HSET', KEYS[1], ARGV[1], ARGV[2]); return redis.call('DEL', KEYS[2])",
        )
        .key(REVISION_KEY)
        .key(key)
        .arg(crate::revision::revision_scope(key))
        .arg(uuid::Uuid::new_v4().to_string())
        .invoke_async(&mut conn)
        .await?)
    }

    /// Batch invalidation and deletion in one Redis transaction/round trip.
    pub async fn delete_many(&self, keys: &[&str]) -> CacheResult<usize> {
        if keys.is_empty() {
            return Ok(0);
        }
        let mut conn = self.manager.clone();
        let mut pipe = redis::pipe();
        pipe.atomic();
        let scopes: std::collections::HashSet<_> = keys
            .iter()
            .map(|key| crate::revision::revision_scope(key))
            .collect();
        for scope in scopes {
            pipe.cmd("HSET")
                .arg(REVISION_KEY)
                .arg(scope)
                .arg(uuid::Uuid::new_v4().to_string())
                .ignore();
        }
        pipe.cmd("DEL").arg(keys);
        let (deleted,): (usize,) = pipe.query_async(&mut conn).await?;
        Ok(deleted)
    }

    /// 获取底层的 `ConnectionManager` 引用副本，供外部微服务复用执行其他原生 Redis 命令
    pub fn connection_manager(&self) -> ConnectionManager {
        self.manager.clone()
    }

    /// 生产安全的模式键扫描（使用非阻塞 SCAN 替代 KEYS，并自动排除内部版本元数据键）
    pub async fn scan_keys(&self, pattern: Option<&str>) -> CacheResult<Vec<String>> {
        let mut conn = self.manager.clone();
        let pat = pattern.unwrap_or("*");
        let mut cursor: u64 = 0;
        let mut matched = Vec::new();
        let mut seen = std::collections::HashSet::new();

        loop {
            let (next_cursor, keys): (u64, Vec<String>) = redis::cmd("SCAN")
                .arg(cursor)
                .arg("MATCH")
                .arg(pat)
                .arg("COUNT")
                .arg(100)
                .query_async(&mut conn)
                .await
                .map_err(|e| CacheError::backend(format!("Redis SCAN 失败: {e}")))?;

            for k in keys {
                if k != REVISION_KEY && seen.insert(k.clone()) {
                    matched.push(k);
                }
            }

            cursor = next_cursor;
            if cursor == 0 {
                break;
            }
        }
        Ok(matched)
    }
}

#[async_trait]
impl CacheStore for RedisStore {
    async fn revision(&self, key: &str) -> CacheResult<Option<crate::CacheRevision>> {
        let mut conn = self.manager.clone();
        let scope = crate::revision::revision_scope(key);
        let token: String = redis::Script::new(
            r#"
            local global = redis.call('HGET', KEYS[1], '*')
            if not global then
                global = ARGV[2]
                redis.call('HSET', KEYS[1], '*', global)
            end
            return global .. ':' .. (redis.call('HGET', KEYS[1], ARGV[1]) or '0')
        "#,
        )
        .key(REVISION_KEY)
        .arg(&scope)
        .arg(uuid::Uuid::new_v4().to_string())
        .invoke_async(&mut conn)
        .await?;
        Ok(Some(crate::CacheRevision { scope, token }))
    }

    async fn set_if_revision(
        &self,
        key: &str,
        value: &str,
        ttl_secs: Option<u64>,
        revision: &crate::CacheRevision,
    ) -> CacheResult<bool> {
        if revision.scope != crate::revision::revision_scope(key) {
            return Ok(false);
        }
        let mut conn = self.manager.clone();
        let result: i64 = redis::Script::new(
            r#"
            local global = redis.call('HGET', KEYS[1], '*')
            if not global then return 0 end
            local current = global .. ':' .. (redis.call('HGET', KEYS[1], ARGV[4]) or '0')
            if current ~= ARGV[1] then return 0 end
            if ARGV[3] == '' then
                redis.call('SET', KEYS[2], ARGV[2])
            elseif ARGV[3] == '0' then
                redis.call('DEL', KEYS[2])
            else
                redis.call('SET', KEYS[2], ARGV[2], 'EX', ARGV[3])
            end
            return 1
        "#,
        )
        .key(REVISION_KEY)
        .key(key)
        .arg(&revision.token)
        .arg(value)
        .arg(ttl_secs.map(|ttl| ttl.to_string()).unwrap_or_default())
        .arg(&revision.scope)
        .invoke_async(&mut conn)
        .await?;
        Ok(result == 1)
    }

    async fn get(&self, key: &str) -> CacheResult<Option<String>> {
        let mut conn = self.manager.clone();
        Ok(conn.get(key).await?)
    }

    async fn set(&self, key: &str, value: &str, ttl_secs: Option<u64>) -> CacheResult<()> {
        let mut conn = self.manager.clone();
        match ttl_secs {
            Some(0) => {
                let _: usize = conn.del(key).await?;
            }
            Some(ttl) => {
                let _: () = conn.set_ex(key, value, ttl).await?;
            }
            None => {
                let _: () = conn.set(key, value).await?;
            }
        }
        Ok(())
    }

    async fn del(&self, key: &str) -> CacheResult<()> {
        self.delete(key).await?;
        Ok(())
    }

    async fn exists(&self, key: &str) -> CacheResult<bool> {
        let mut conn = self.manager.clone();
        Ok(conn.exists(key).await?)
    }

    /// 生产安全的前缀扫描批量淘汰（使用 SCAN 替代阻塞性的 KEYS）
    async fn del_prefix(&self, prefix: &str) -> CacheResult<usize> {
        let mut conn = self.manager.clone();
        // Invalidate in-flight loaders before beginning the non-atomic scan.
        let field = crate::revision::invalidation_scope(prefix, true).unwrap_or_else(|| "*".into());
        let _: usize = conn
            .hset(REVISION_KEY, &field, uuid::Uuid::new_v4().to_string())
            .await?;
        let escaped: String = prefix
            .chars()
            .flat_map(|c| {
                if matches!(c, '*' | '?' | '[' | ']' | '\\') {
                    vec!['\\', c]
                } else {
                    vec![c]
                }
            })
            .collect();
        let pattern = format!("{escaped}*");
        let mut cursor: u64 = 0;
        let mut total_deleted: usize = 0;

        loop {
            // SCAN cursor MATCH pattern COUNT 100
            let (next_cursor, mut keys): (u64, Vec<String>) = redis::cmd("SCAN")
                .arg(cursor)
                .arg("MATCH")
                .arg(&pattern)
                .arg("COUNT")
                .arg(100)
                .query_async(&mut conn)
                .await
                .map_err(|e| CacheError::backend(format!("Redis SCAN 失败: {e}")))?;

            // The revision is internal metadata and must never be prefix-evicted.
            keys.retain(|key| key != REVISION_KEY);
            if !keys.is_empty() {
                let deleted: usize = conn
                    .del(&keys)
                    .await
                    .map_err(|e| CacheError::backend(format!("Redis 批量 DEL 失败: {e}")))?;
                total_deleted += deleted;
            }

            cursor = next_cursor;
            if cursor == 0 {
                break;
            }
        }

        // Post-fence: invalidate any loader that started during the non-atomic SCAN loop.
        if total_deleted > 0 {
            let _: usize = conn
                .hset(REVISION_KEY, &field, uuid::Uuid::new_v4().to_string())
                .await?;
        }

        Ok(total_deleted)
    }
}
