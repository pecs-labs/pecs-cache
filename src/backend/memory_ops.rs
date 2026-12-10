//! LocalMemoryStore 丰富数据结构扩展实现（String 批量 / Hash / List / Set / Pattern Keys）
//!
//! 基于 16 分片锁 (Sharded RwLock) 与容量淘汰保护，提供与 Redis 语义对齐的高并发本地内存数据结构操作。

use crate::backend::memory::{LocalMemoryStore, MemoryEntry, MemoryValue, WRONGTYPE_ERR};
use crate::error::{CacheError, CacheResult};
use serde::de::DeserializeOwned;
use serde::Serialize;
use std::collections::{HashMap, HashSet, VecDeque};
use std::time::{Duration, Instant};

impl LocalMemoryStore {
    /// 仅当 key 不存在（或已过期）时设置，成功返回 true (SETNX key value)
    pub async fn set_nx(&self, key: &str, value: &str, ttl_secs: Option<u64>) -> CacheResult<bool> {
        let shard = self.get_shard(key);
        let mut map = shard.write().await;
        if let Some(entry) = map.get(key) {
            if !entry.is_expired() {
                return Ok(false);
            }
        }
        let expires_at = ttl_secs.map(|s| Instant::now() + Duration::from_secs(s));
        self.ensure_shard_capacity(&mut map, key);
        map.insert(
            key.to_string(),
            MemoryEntry {
                value: MemoryValue::String(value.to_string()),
                expires_at,
            },
        );
        Ok(true)
    }

    /// 设置新值并返回旧值 (GETSET key value)
    pub async fn getset(&self, key: &str, value: &str) -> CacheResult<Option<String>> {
        let shard = self.get_shard(key);
        let mut map = shard.write().await;
        let old_val = if let Some(entry) = map.get(key) {
            if !entry.is_expired() {
                match &entry.value {
                    MemoryValue::String(val) => Some(val.clone()),
                    _ => return Err(CacheError::type_mismatch(WRONGTYPE_ERR)),
                }
            } else {
                None
            }
        } else {
            None
        };
        self.ensure_shard_capacity(&mut map, key);
        map.insert(
            key.to_string(),
            MemoryEntry {
                value: MemoryValue::String(value.to_string()),
                expires_at: None,
            },
        );
        Ok(old_val)
    }

    /// 批量获取多个 key 的值 (MGET key [key ...])
    pub async fn mget(&self, keys: &[&str]) -> CacheResult<Vec<Option<String>>> {
        let mut result = Vec::with_capacity(keys.len());
        for key in keys {
            let shard = self.get_shard(key);
            let map = shard.read().await;
            let val = map.get(*key).and_then(|entry| {
                if !entry.is_expired() {
                    match &entry.value {
                        MemoryValue::String(s) => Some(s.clone()),
                        _ => None,
                    }
                } else {
                    None
                }
            });
            result.push(val);
        }
        Ok(result)
    }

    /// 批量设置多个键值对 (MSET key value [key value ...])
    pub async fn mset(&self, pairs: &[(&str, &str)]) -> CacheResult<()> {
        for (k, v) in pairs {
            let shard = self.get_shard(k);
            let mut map = shard.write().await;
            self.ensure_shard_capacity(&mut map, k);
            map.insert(
                (*k).to_string(),
                MemoryEntry {
                    value: MemoryValue::String((*v).to_string()),
                    expires_at: None,
                },
            );
        }
        Ok(())
    }

    /// 获取哈希表中指定字段的值 (HGET key field)
    pub async fn hget(&self, key: &str, field: &str) -> CacheResult<Option<String>> {
        let shard = self.get_shard(key);
        let map = shard.read().await;
        if let Some(entry) = map.get(key) {
            if !entry.is_expired() {
                return match &entry.value {
                    MemoryValue::Hash(h) => Ok(h.get(field).cloned()),
                    _ => Err(CacheError::type_mismatch(WRONGTYPE_ERR)),
                };
            }
        }
        Ok(None)
    }

    /// 设置哈希表字段的值，如果是新建字段返回 true (HSET key field value)
    pub async fn hset(&self, key: &str, field: &str, value: &str) -> CacheResult<bool> {
        let shard = self.get_shard(key);
        let mut map = shard.write().await;
        if let Some(entry) = map.get_mut(key) {
            if entry.is_expired() {
                let mut h = HashMap::new();
                h.insert(field.to_string(), value.to_string());
                *entry = MemoryEntry {
                    value: MemoryValue::Hash(h),
                    expires_at: None,
                };
                return Ok(true);
            }
            return match &mut entry.value {
                MemoryValue::Hash(h) => {
                    Ok(h.insert(field.to_string(), value.to_string()).is_none())
                }
                _ => Err(CacheError::type_mismatch(WRONGTYPE_ERR)),
            };
        }
        self.ensure_shard_capacity(&mut map, key);
        let mut h = HashMap::new();
        h.insert(field.to_string(), value.to_string());
        map.insert(
            key.to_string(),
            MemoryEntry {
                value: MemoryValue::Hash(h),
                expires_at: None,
            },
        );
        Ok(true)
    }

    /// 删除哈希表中的指定字段 (HDEL key field)
    pub async fn hdel(&self, key: &str, field: &str) -> CacheResult<bool> {
        let shard = self.get_shard(key);
        let mut map = shard.write().await;
        if let Some(entry) = map.get_mut(key) {
            if !entry.is_expired() {
                return match &mut entry.value {
                    MemoryValue::Hash(h) => Ok(h.remove(field).is_some()),
                    _ => Err(CacheError::type_mismatch(WRONGTYPE_ERR)),
                };
            }
        }
        Ok(false)
    }

    /// 获取哈希表中所有的键值对 (HGETALL key)
    pub async fn hgetall(&self, key: &str) -> CacheResult<HashMap<String, String>> {
        let shard = self.get_shard(key);
        let map = shard.read().await;
        if let Some(entry) = map.get(key) {
            if !entry.is_expired() {
                return match &entry.value {
                    MemoryValue::Hash(h) => Ok(h.clone()),
                    _ => Err(CacheError::type_mismatch(WRONGTYPE_ERR)),
                };
            }
        }
        Ok(HashMap::new())
    }

    /// 查看哈希表中指定字段是否存在 (HEXISTS key field)
    pub async fn hexists(&self, key: &str, field: &str) -> CacheResult<bool> {
        let shard = self.get_shard(key);
        let map = shard.read().await;
        if let Some(entry) = map.get(key) {
            if !entry.is_expired() {
                return match &entry.value {
                    MemoryValue::Hash(h) => Ok(h.contains_key(field)),
                    _ => Err(CacheError::type_mismatch(WRONGTYPE_ERR)),
                };
            }
        }
        Ok(false)
    }

    /// 获取哈希表中字段的数量 (HLEN key)
    pub async fn hlen(&self, key: &str) -> CacheResult<usize> {
        let shard = self.get_shard(key);
        let map = shard.read().await;
        if let Some(entry) = map.get(key) {
            if !entry.is_expired() {
                return match &entry.value {
                    MemoryValue::Hash(h) => Ok(h.len()),
                    _ => Err(CacheError::type_mismatch(WRONGTYPE_ERR)),
                };
            }
        }
        Ok(0)
    }

    /// 获取哈希表中的所有字段名 (HKEYS key)
    pub async fn hkeys(&self, key: &str) -> CacheResult<Vec<String>> {
        let shard = self.get_shard(key);
        let map = shard.read().await;
        if let Some(entry) = map.get(key) {
            if !entry.is_expired() {
                return match &entry.value {
                    MemoryValue::Hash(h) => Ok(h.keys().cloned().collect()),
                    _ => Err(CacheError::type_mismatch(WRONGTYPE_ERR)),
                };
            }
        }
        Ok(Vec::new())
    }

    /// 将元素插入到列表头部，返回插入后列表长度 (LPUSH key value)
    pub async fn lpush(&self, key: &str, value: &str) -> CacheResult<usize> {
        let shard = self.get_shard(key);
        let mut map = shard.write().await;
        if let Some(entry) = map.get_mut(key) {
            if entry.is_expired() {
                let mut list = VecDeque::new();
                list.push_front(value.to_string());
                *entry = MemoryEntry {
                    value: MemoryValue::List(list),
                    expires_at: None,
                };
                return Ok(1);
            }
            return match &mut entry.value {
                MemoryValue::List(list) => {
                    list.push_front(value.to_string());
                    Ok(list.len())
                }
                _ => Err(CacheError::type_mismatch(WRONGTYPE_ERR)),
            };
        }
        self.ensure_shard_capacity(&mut map, key);
        let mut list = VecDeque::new();
        list.push_front(value.to_string());
        map.insert(
            key.to_string(),
            MemoryEntry {
                value: MemoryValue::List(list),
                expires_at: None,
            },
        );
        Ok(1)
    }

    /// 将元素插入到列表尾部，返回插入后列表长度 (RPUSH key value)
    pub async fn rpush(&self, key: &str, value: &str) -> CacheResult<usize> {
        let shard = self.get_shard(key);
        let mut map = shard.write().await;
        if let Some(entry) = map.get_mut(key) {
            if entry.is_expired() {
                let mut list = VecDeque::new();
                list.push_back(value.to_string());
                *entry = MemoryEntry {
                    value: MemoryValue::List(list),
                    expires_at: None,
                };
                return Ok(1);
            }
            return match &mut entry.value {
                MemoryValue::List(list) => {
                    list.push_back(value.to_string());
                    Ok(list.len())
                }
                _ => Err(CacheError::type_mismatch(WRONGTYPE_ERR)),
            };
        }
        self.ensure_shard_capacity(&mut map, key);
        let mut list = VecDeque::new();
        list.push_back(value.to_string());
        map.insert(
            key.to_string(),
            MemoryEntry {
                value: MemoryValue::List(list),
                expires_at: None,
            },
        );
        Ok(1)
    }

    /// 移出并获取列表的第一个元素 (LPOP key)
    pub async fn lpop(&self, key: &str) -> CacheResult<Option<String>> {
        let shard = self.get_shard(key);
        let mut map = shard.write().await;
        if let Some(entry) = map.get_mut(key) {
            if !entry.is_expired() {
                return match &mut entry.value {
                    MemoryValue::List(list) => Ok(list.pop_front()),
                    _ => Err(CacheError::type_mismatch(WRONGTYPE_ERR)),
                };
            }
        }
        Ok(None)
    }

    /// 移出并获取列表的最后一个元素 (RPOP key)
    pub async fn rpop(&self, key: &str) -> CacheResult<Option<String>> {
        let shard = self.get_shard(key);
        let mut map = shard.write().await;
        if let Some(entry) = map.get_mut(key) {
            if !entry.is_expired() {
                return match &mut entry.value {
                    MemoryValue::List(list) => Ok(list.pop_back()),
                    _ => Err(CacheError::type_mismatch(WRONGTYPE_ERR)),
                };
            }
        }
        Ok(None)
    }

    /// 获取列表的长度 (LLEN key)
    pub async fn llen(&self, key: &str) -> CacheResult<usize> {
        let shard = self.get_shard(key);
        let map = shard.read().await;
        if let Some(entry) = map.get(key) {
            if !entry.is_expired() {
                return match &entry.value {
                    MemoryValue::List(list) => Ok(list.len()),
                    _ => Err(CacheError::type_mismatch(WRONGTYPE_ERR)),
                };
            }
        }
        Ok(0)
    }

    /// 获取列表中指定区间内的元素，支持负数下标 (LRANGE key start stop)
    pub async fn lrange(&self, key: &str, start: isize, stop: isize) -> CacheResult<Vec<String>> {
        let shard = self.get_shard(key);
        let map = shard.read().await;
        if let Some(entry) = map.get(key) {
            if !entry.is_expired() {
                match &entry.value {
                    MemoryValue::List(list) => {
                        let len = list.len() as isize;
                        if len == 0 {
                            return Ok(Vec::new());
                        }
                        let norm_start = if start < 0 {
                            (len + start).max(0)
                        } else {
                            start
                        };
                        let norm_stop = if stop < 0 { len + stop } else { stop };
                        if norm_start >= len || norm_start > norm_stop || norm_stop < 0 {
                            return Ok(Vec::new());
                        }
                        let actual_stop = norm_stop.min(len - 1);
                        let result: Vec<String> = (norm_start..=actual_stop)
                            .filter_map(|i| list.get(i as usize).cloned())
                            .collect();
                        return Ok(result);
                    }
                    _ => return Err(CacheError::type_mismatch(WRONGTYPE_ERR)),
                }
            }
        }
        Ok(Vec::new())
    }

    /// 向集合添加一个成员，若成员原本不存在返回 true (SADD key member)
    pub async fn sadd(&self, key: &str, member: &str) -> CacheResult<bool> {
        let shard = self.get_shard(key);
        let mut map = shard.write().await;
        if let Some(entry) = map.get_mut(key) {
            if entry.is_expired() {
                let mut set = HashSet::new();
                set.insert(member.to_string());
                *entry = MemoryEntry {
                    value: MemoryValue::Set(set),
                    expires_at: None,
                };
                return Ok(true);
            }
            return match &mut entry.value {
                MemoryValue::Set(set) => Ok(set.insert(member.to_string())),
                _ => Err(CacheError::type_mismatch(WRONGTYPE_ERR)),
            };
        }
        self.ensure_shard_capacity(&mut map, key);
        let mut set = HashSet::new();
        set.insert(member.to_string());
        map.insert(
            key.to_string(),
            MemoryEntry {
                value: MemoryValue::Set(set),
                expires_at: None,
            },
        );
        Ok(true)
    }

    /// 从集合中移除一个成员，若移除成功返回 true (SREM key member)
    pub async fn srem(&self, key: &str, member: &str) -> CacheResult<bool> {
        let shard = self.get_shard(key);
        let mut map = shard.write().await;
        if let Some(entry) = map.get_mut(key) {
            if !entry.is_expired() {
                return match &mut entry.value {
                    MemoryValue::Set(set) => Ok(set.remove(member)),
                    _ => Err(CacheError::type_mismatch(WRONGTYPE_ERR)),
                };
            }
        }
        Ok(false)
    }

    /// 获取集合中的所有成员 (SMEMBERS key)
    pub async fn smembers(&self, key: &str) -> CacheResult<HashSet<String>> {
        let shard = self.get_shard(key);
        let map = shard.read().await;
        if let Some(entry) = map.get(key) {
            if !entry.is_expired() {
                return match &entry.value {
                    MemoryValue::Set(set) => Ok(set.clone()),
                    _ => Err(CacheError::type_mismatch(WRONGTYPE_ERR)),
                };
            }
        }
        Ok(HashSet::new())
    }

    /// 判断 member 元素是否是集合 key 的成员 (SISMEMBER key member)
    pub async fn sismember(&self, key: &str, member: &str) -> CacheResult<bool> {
        let shard = self.get_shard(key);
        let map = shard.read().await;
        if let Some(entry) = map.get(key) {
            if !entry.is_expired() {
                return match &entry.value {
                    MemoryValue::Set(set) => Ok(set.contains(member)),
                    _ => Err(CacheError::type_mismatch(WRONGTYPE_ERR)),
                };
            }
        }
        Ok(false)
    }

    /// 获取集合中元素的数量 (SCARD key)
    pub async fn scard(&self, key: &str) -> CacheResult<usize> {
        let shard = self.get_shard(key);
        let map = shard.read().await;
        if let Some(entry) = map.get(key) {
            if !entry.is_expired() {
                return match &entry.value {
                    MemoryValue::Set(set) => Ok(set.len()),
                    _ => Err(CacheError::type_mismatch(WRONGTYPE_ERR)),
                };
            }
        }
        Ok(0)
    }

    /// 查找所有符合模式的未过期 key (KEYS pattern)
    pub async fn keys(&self, pattern: Option<&str>) -> CacheResult<Vec<String>> {
        let mut matched = Vec::new();
        for shard in self.shards.iter() {
            let map = shard.read().await;
            for (k, entry) in map.iter() {
                if entry.is_expired() {
                    continue;
                }
                let is_match = match pattern {
                    None | Some("*") => true,
                    Some(p) if p.starts_with('*') && p.ends_with('*') && p.len() > 2 => {
                        k.contains(&p[1..p.len() - 1])
                    }
                    Some(p) if p.ends_with('*') => k.starts_with(&p[..p.len() - 1]),
                    Some(p) if p.starts_with('*') => k.ends_with(&p[1..]),
                    Some(p) => k == p,
                };
                if is_match {
                    matched.push(k.clone());
                }
            }
        }
        Ok(matched)
    }

    /// 获取 JSON 反序列化对象（严格模式：反序列化失败返回 Err）
    pub async fn get_json_strict<T: DeserializeOwned>(&self, key: &str) -> CacheResult<Option<T>> {
        if let Some(s) = self.get(key).await? {
            let obj = serde_json::from_str::<T>(&s)?;
            return Ok(Some(obj));
        }
        Ok(None)
    }

    /// 存储 JSON 序列化对象
    pub async fn set_json_strict<T: Serialize + Send + Sync>(
        &self,
        key: &str,
        value: &T,
        ttl_secs: Option<u64>,
    ) -> CacheResult<()> {
        let json_str = serde_json::to_string(value)?;
        self.set(key, &json_str, ttl_secs).await
    }
}
