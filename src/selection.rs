//! 缓存后端选择：显式模式 + Redis 不可用时的处理策略
//!
//! - `BackendMode`：`auto` | `memory` | `redis`，决定"想用哪个"；
//! - `RedisUnavailablePolicy`：`fallback` | `fail`，决定"想用 Redis 但用不了时怎么办"；
//! - `select_kv_store`：唯一的决策入口，启动时打印一行最终结论日志。

use crate::error::{CacheError, CacheResult};
use crate::kv::KvStore;
use serde::{Deserialize, Deserializer, Serialize};
use std::fmt;
use std::future::Future;
use std::str::FromStr;

/// 缓存后端模式
#[derive(Debug, Clone, Copy, Default, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum BackendMode {
    /// Redis 已启用且可连通则用 Redis，否则用本地内存
    #[default]
    Auto,
    /// 始终使用本地内存，即使已配置 Redis 也不连接
    Memory,
    /// 必须使用 Redis；不可用时按 `RedisUnavailablePolicy` 处理
    Redis,
}

impl FromStr for BackendMode {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "" | "auto" => Ok(Self::Auto),
            "memory" | "mem" | "local" | "localmemory" => Ok(Self::Memory),
            "redis" => Ok(Self::Redis),
            other => Err(format!(
                "未知的缓存后端 `{other}`，可选值: auto | memory | redis"
            )),
        }
    }
}

impl fmt::Display for BackendMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Auto => "auto",
            Self::Memory => "memory",
            Self::Redis => "redis",
        })
    }
}

impl<'de> Deserialize<'de> for BackendMode {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let raw = String::deserialize(d)?;
        raw.parse().map_err(serde::de::Error::custom)
    }
}

/// 反序列化可选的后端模式：缺省或空字符串视为 `None`（沿用上层配置）
pub fn deserialize_opt_backend_mode<'de, D: Deserializer<'de>>(
    d: D,
) -> Result<Option<BackendMode>, D::Error> {
    let raw = Option::<String>::deserialize(d)?;
    match raw.as_deref().map(str::trim) {
        None | Some("") => Ok(None),
        Some(s) => s.parse().map(Some).map_err(serde::de::Error::custom),
    }
}

/// Redis 不可用时的处理策略
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum RedisUnavailablePolicy {
    /// 降级为本地内存并打印告警（开发/过渡期）
    #[default]
    #[serde(alias = "memory")]
    Fallback,
    /// 启动失败（生产严格模式）
    Fail,
}

/// 根据模式与策略选出最终的 KV 存储，并打印一行结论日志
///
/// - `redis_enabled`：Redis 是否已启用且具备连接参数；
/// - `connect_redis`：仅在需要时才会被调用的 Redis 连接工厂。
pub async fn select_kv_store<F, Fut>(
    mode: BackendMode,
    policy: RedisUnavailablePolicy,
    redis_enabled: bool,
    memory_capacity: Option<usize>,
    connect_redis: F,
) -> CacheResult<KvStore>
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = CacheResult<KvStore>>,
{
    let memory = || match memory_capacity {
        Some(cap) => KvStore::with_memory_capacity(cap),
        None => KvStore::new_memory(),
    };

    let reason = match (mode, redis_enabled) {
        (BackendMode::Memory, _) => {
            tracing::info!("🗄️ 缓存后端: LocalMemory（mode=memory，显式指定，不连接 Redis）");
            return Ok(memory());
        }
        (BackendMode::Auto, false) => {
            tracing::info!("🗄️ 缓存后端: LocalMemory（mode=auto，Redis 未启用）");
            return Ok(memory());
        }
        (BackendMode::Redis, false) => "Redis 未启用或未配置连接地址".to_string(),
        (_, true) => match connect_redis().await {
            Ok(store) => {
                tracing::info!("🗄️ 缓存后端: Redis（mode={mode}，连接成功）");
                return Ok(store);
            }
            Err(e) => format!("Redis 连接失败: {e}"),
        },
    };

    match policy {
        RedisUnavailablePolicy::Fallback => {
            tracing::warn!(
                "⚠️ 缓存后端: LocalMemory（mode={mode}，已降级：{reason}）。\
                 本地缓存仅在当前进程生效，多实例部署时广播淘汰不会跨实例"
            );
            Ok(memory())
        }
        RedisUnavailablePolicy::Fail => {
            tracing::error!(
                "❌ 缓存后端初始化失败（mode={mode}，on_redis_unavailable=fail）：{reason}"
            );
            Err(CacheError::config(format!(
                "缓存后端要求 Redis 但不可用（on_redis_unavailable=fail）：{reason}"
            )))
        }
    }
}
