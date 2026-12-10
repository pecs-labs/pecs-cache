//! 示例 1：本地内存模式 (LocalMemoryStore) 与统一 KV 存储 (KvStore)
//!
//! 运行方式：
//! ```bash
//! cargo run -p pecs-cache --example local_and_kv
//! ```

use pecs_cache::KvStore;
use serde::{Deserialize, Serialize};
use std::time::Duration;

#[derive(Debug, Serialize, Deserialize, PartialEq)]
struct SessionPayload {
    uid: u64,
    role: String,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // 1. 创建带容量上限保护的本地内存 KvStore（底层采用 16 分片 RwLock）
    let kv = KvStore::with_memory_capacity(10_000);
    println!("🚀 KvStore 初始化完成，当前后端: {:?}", kv.kind());

    // 2. 基础 String、SETNX 分布式锁模拟与 JSON 存取
    kv.set_ex("token:user:1001", "jwt_xyz", 60).await?;
    let acquired = kv.set_nx("lock:order:88", "node_1", Some(5)).await?;
    println!("🔒 首次获取锁 lock:order:88: {acquired}");

    let session = SessionPayload {
        uid: 1001,
        role: "admin".into(),
    };
    kv.set_json("session:1001", &session, Some(120)).await?;
    let loaded: Option<SessionPayload> = kv.get_json("session:1001").await?;
    println!("📦 读取 JSON 会话: {loaded:?}");

    // 3. 原子计数器（常用于网关 IP 限流、点赞数累加）
    let qps = kv.incr("ratelimit:127.0.0.1:sec_1", 1).await?;
    kv.expire("ratelimit:127.0.0.1:sec_1", 2).await?;
    println!("⚡ 当前秒级请求计数: {qps}");

    // 4. Hash 操作（如设备状态、用户在线属性）
    kv.hset("device:esp32_01", "status", "online").await?;
    kv.hset("device:esp32_01", "rssi", "-52dBm").await?;
    let attrs = kv.hgetall("device:esp32_01").await?;
    println!("📡 设备 Hash 属性: {attrs:?}");

    // 5. List 队列与 Set 集合操作
    kv.rpush("mq:events", "user_login").await?;
    kv.rpush("mq:events", "order_paid").await?;
    println!(
        "📬 队列当前事件: {:?}",
        kv.lrange("mq:events", 0, -1).await?
    );

    kv.sadd("online:users", "1001").await?;
    kv.sadd("online:users", "1002").await?;
    println!("👥 在线用户数: {}", kv.scard("online:users").await?);

    // 6. 过期键主动巡检回收 (Reaper)
    kv.set_ex("temp:ephemeral", "gone_soon", 1).await?;
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let purged = kv.cleanup_expired().await;
    println!(
        "🧹 Reaper 主动回收过期键数量: {purged}, 当前有效键总数: {}",
        kv.dbsize().await
    );

    Ok(())
}
