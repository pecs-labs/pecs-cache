# pecs-cache: 通用声明式多级策略缓存框架

[![Rust Version](https://img.shields.io/badge/rustc-1.75+-blue.svg)](https://blog.rust-lang.org/)
[![License](https://img.shields.io/badge/license-MIT%2FApache--2.0-blue.svg)](LICENSE)

专为 Rust 高性能后端服务与微服务量身打造的通用缓存编排与存储框架。

---

## 🌟 核心特性

- 🛡️ **缓存保护机制**：
  - **防击穿 (Single-flight)**：同一引擎内相同 Key 与版本的并发加载共享成功结果，降低回源压力；加载失败时等待者独立回源；
  - **防穿透 (Null Caching)**：针对不存在的记录自动设置短 TTL 占位缓存（`__PECS_CACHE_NULL__`），减少对重复不存在 ID 的回源查询；
  - **防雪崩 (TTL Jitter)**：支持 TTL 随机抖动打散（默认 ±5%），降低批量 Key 集中失效概率；
- 🛡️ **声明式策略与作用域路由 (`CacheStrategy`)**：通过 `Shared`, `Subject`, `Tenant`, `Origin`, `Cascading`, `None` 严格划分数据安全边界，默认安全；
- 🚀 **AOP 切面属性宏 (`#[cacheable]` / `#[cache_evict]`)**：透明实现 Cache-Aside 自动回填，不仅支持标准 `Result<T, E>`，更无缝原生支持数据库常见的 `Result<Option<T>, E>` 包装与空值缓存；
- 🔌 **双存储驱动支持**：
  - **`LocalMemoryStore`**：纯 Rust 16 分段锁并发安全内存实现，按条目数量限制容量，优先淘汰过期及最早到期条目；
  - **`RedisStore`**：基于 `redis-rs` 官方异步 `ConnectionManager`，支持外部服务共享已有连接，避免连接池翻倍；
- 👥 **真实属主精准淘汰 (`owner` 机制)**：支持管理员代客操作及异步任务按真实属主清理缓存；
- 🔍 **确定性哈希查询指纹**：对分页与多条件复杂查询自动生成 64 位 FNV-1a 确定性指纹，配合 `ISOLATE_PAGE` 兼顾高命中率与行级隔离；
- 📊 **可观测性统计 (`CacheStats`)**：开箱即用获取命中率、未命中率、空值命中率及 Single-flight 节省调用数。

---

## CacheEngine：缓存优先的数据访问入口

在已有 `Arc<DynamicCache>` 上构造并共享一个 `CacheEngine`，支持缓存优先读取、分页查询、合并回源、提交后主动预热及失效。正常缓存命中只执行一次 GET；真正回源默认最多 16 个并发（每个共享 Engine，非全局数据库连接上限）。不增加环境变量或依赖。

完整用法与一致性边界见 [Cache Engine 设计](docs/CACHE_ENGINE.md)。不提供透明 SQL 拦截，不接管数据库事务，不使用 Redis 锁。

---

## 📦 安装与特性 (Features)

在你的 `Cargo.toml` 中引入：

```toml
[dependencies]
# 默认开启内存缓存与过程宏支持 (零外部 C/Redis 依赖)
pecs-cache = { git = "https://github.com/pecs-labs/pecs-cache.git" }

# 如果需要使用 Redis 支持：
# pecs-cache = { git = "https://github.com/pecs-labs/pecs-cache.git", features = ["redis"] }
```

### Feature Flags

| Feature | 描述 | 默认开启 |
| :--- | :--- | :---: |
| `memory` | 本地并发内存缓存后端 (`LocalMemoryStore`) | ✅ |
| `macros` | 声明式切面过程宏 (`#[cacheable]`, `#[cache_evict]`) | ✅ |
| `redis` | 高性能 Redis 异步后端 (`RedisStore`) | ❌ |
| `serde_yaml`| 支持从 YAML 字符串反序列化 `CacheConfig` | ❌ |

---

## ⚡ 3 分钟快速上手

### 场景一：零依赖本地内存模式（推荐新项目/测试/CLI）

无需安装 Redis，开箱即用：

```rust
use pecs_cache::{
    cache_policy, cacheable, cache_evict, CacheConfig, CacheStrategy,
    DynamicCache, LocalMemoryStore, SimpleContext,
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

// 1. 定义数据对象并声明缓存策略（User 策略：严格用户隔离，默认 300 秒）
#[derive(Clone, Serialize, Deserialize)]
pub struct UserProfile {
    pub id: u64,
    pub nickname: String,
}
cache_policy!(UserProfile, biz = "user_profile", strategy = User, ttl = 300);

// 2. 业务服务结构体
pub struct UserService {
    pub cache: Arc<DynamicCache>,
}

impl UserService {
    // 读操作：透明 Cache-Aside，命中直接返回，未命中查库并回填
    #[cacheable(UserProfile, id = id)]
    pub async fn get_profile(&self, id: u64, ctx: &SimpleContext) -> Result<UserProfile, String> {
        println!("==> 穿透查库: id={id}");
        Ok(UserProfile { id, nickname: format!("User_{id}") })
    }

    // 写操作：执行成功后，自动淘汰当前用户详情与分页缓存
    #[cache_evict(UserProfile, id = profile.id, all)]
    pub async fn update_profile(&self, profile: &UserProfile, ctx: &SimpleContext) -> Result<(), String> {
        println!("==> 执行数据库更新: id={}", profile.id);
        Ok(())
    }
}

#[tokio::main]
async fn main() {
    // 3. 初始化内存缓存后端
    let store = Arc::new(LocalMemoryStore::new());
    let cache = Arc::new(DynamicCache::new(store, CacheConfig::default()));
    let svc = UserService { cache };

    // 4. 模拟登录用户上下文
    let ctx = SimpleContext::new().with_user_id("100");

    // 第一次调用：穿透查库
    let p1 = svc.get_profile(100, &ctx).await.unwrap();
    // 第二次调用：命中缓存，不再打印 "穿透查库"
    let p2 = svc.get_profile(100, &ctx).await.unwrap();

    // 更新资料：自动失效缓存
    svc.update_profile(&p1, &ctx).await.unwrap();
    // 再次查询：重新穿透查库
    let _ = svc.get_profile(100, &ctx).await.unwrap();
}
```

---

### 场景二：生产级 Redis 模式（复用微服务已有连接池）

在微服务中，通常已有现成的 Redis 连接管理器（`ConnectionManager`），可以直接无缝包装复用：

```rust
use pecs_cache::{CacheConfig, DynamicCache, RedisStore};
use std::sync::Arc;

// 方式 A：微服务已有 ConnectionManager 时，直接注入共享底层物理连接池！
pub async fn init_cache_from_existing_redis(
    redis_conn: redis::aio::ConnectionManager,
) -> Arc<DynamicCache> {
    let store = Arc::new(RedisStore::from_manager(redis_conn));
    Arc::new(DynamicCache::new(store, CacheConfig::redis("shop_svc_", "")))
}

// 方式 B：直接指定 Redis URL 连接（新独立服务极简使用）
pub async fn init_cache_from_url(redis_url: &str) -> Result<Arc<DynamicCache>, pecs_cache::CacheError> {
    let store = Arc::new(RedisStore::connect(redis_url).await?);
    Ok(Arc::new(DynamicCache::new(store, CacheConfig::redis("shop_svc_", redis_url))))
}
```

---

## 🛡️ 多维策略与安全隔离 (`CacheStrategy`)

| 策略 (`CacheStrategy`) | 适用业务场景 | 命名空间 (`scope`) | 隔离机制与安全目的 |
| :--- | :--- | :--- | :--- |
| **`None`** (默认安全) | **未显式评估的业务（默认值）**、日志、密码凭证、金融流水 | 不产生缓存 | **默认安全法则**。直接穿透底层存储，绝不产生因配置失误导致的数据泄漏。 |
| **`Subject`** / `User` | 强身份私有数据：用户资料、设备状态、账号凭据、私人配置 | `sub:{subject}` | 严格按身份主体隔离。未认证请求直接查库，绝不写入共享域，杜绝主体间串线。 |
| **`Tenant`** | 企业/组织多租户 SaaS 数据：部门架构、工作区配置、企业通讯录 | `tenant:{tenant}` | 严格按租户空间物理隔离，不同企业客户之间天然空间阻断。 |
| **`Origin`** / `Ip` | 客户端来源频控、防刷限制、访客点赞投票 | `origin:{origin}` | 基于客户端请求端点（如 IP/网关源）隔离缓存，用于无主体身份时的频控与防刷。 |
| **`Cascading`** / `Private` | 兼容游客与已登录会员的混合型数据（如临时购物车） | `sub:{sub}` → `origin:{origin}` → 不缓存 | 三级智能级联：优先绑定主体；无主体降级为来源端点；无凭证安全穿透。 |
| **`Shared`** | 公共公开数据：系统字典、基础枚举、公开文章、全局站点配置 | `shared` | 所有主体共享相同 Key。写操作时级联失效全局详情与特权视图分页。 |

---

## 🧩 过程宏属性语法详解

### 1. `#[cacheable]` (读操作 Cache-Aside)
```rust
#[cacheable(TargetBo, id = 表达式 [, sub = 主体] [, opt = 选项] [, ctx = 上下文] [, cache = 引用])]
```
- **工作机制**：
  1. 先查缓存：Key 为 `{prefix}{biz}:detail:id:{id}:{scope}`；
  2. 命中缓存：直接返回 `Ok(缓存反序列化对象)`，原函数体不会被执行；
  3. 未命中缓存：执行原函数体，若返回 `Ok(val)` 则自动序列化写回缓存，并返回结果。

### 2. `#[cache_evict]` (写操作主动失效)
```rust
// 场景 1: 仅失效该业务的分页前缀列表
#[cache_evict(TargetBo, page)]

// 场景 2: 仅失效指定单条详情
#[cache_evict(TargetBo, id = param.id)]

// 场景 3: 全量失效（同时淘汰单条详情与关联的分页列表）
#[cache_evict(TargetBo, id = param.id, all)]
```
- **工作机制**：
  1. 宏首先执行原更新/删除函数体；
  2. **仅当函数返回 `Ok` 时**才触发淘汰动作；若数据库更新报错返回 `Err`，自动跳过淘汰，保证一致性；
  3. **特权代操作防护**：若当前操作者处于特权模式（`is_privileged=true`），且策略为 `Subject`，宏将自动把 `id` 作为目标主体的 `sub` 进行跨域定向清理！

---

## 🌐 上下文集成 (`CacheContext`)

如果你的项目已有自定义的请求上下文（如 Axum Extension、Actix Data、gRPC Context 或微服务 `ReqCtx`），**仅需实现一个方法**返回轻量小对象 `CacheOpts`：

```rust
use pecs_cache::{CacheContext, CacheOpts};

pub struct MyRequestContext {
    pub current_uid: Option<u64>,
    pub remote_ip: Option<String>,
    pub tenant_id: Option<String>,
    pub is_admin: bool,
}

// 仅需实现一个方法！将自身上下文映射为通用的 CacheOpts 小对象：
impl CacheContext for MyRequestContext {
    fn to_cache_opts(&self) -> CacheOpts {
        CacheOpts {
            subject: self.current_uid.map(|id| id.to_string()),
            origin: self.remote_ip.clone(),
            tenant: self.tenant_id.clone(),
            is_privileged: self.is_admin,
            explicit_scope: None,
        }
    }
}
```

> **小技巧**：
> - 如果是脚本或异步任务没有上下文，直接传入 `&()` 即可（内置全默认空实现）；
> - 如果方法只需按 UID 隔离，甚至可以直接在入参中传入 `uid` 基础类型（如 `1001u64`、`"1001"`），无需构造任何上下文结构体！

---

## ⚙️ 配置文件驱动与动态覆盖 (`config.yaml`)

运行时可通过配置动态开启/关闭或调优业务缓存，无需重新编译发版：

```yaml
cache:
  enable: true                  # 全局总开关
  prefix: "pecs_shop_"          # Key 前缀
  backend: "redis"              # 可选: redis / memory
  ttl_seconds: 300              # 全局默认 TTL (秒)
  redis_url: "redis://127.0.0.1:6379"
  entries:
    # 示例 1: 针对 user_profile 覆盖策略和延长过期时间至 600 秒
    user_profile:
      enable: true
      strategy: "user"
      ttl: 600
    # 示例 2: 针对敏感业务一键降级（瞬间停用缓存，直接查库）
    order_payment:
      enable: false
```

---

## ❓ 核心机制问答：宏是如何定位到具体的 `cache` 实例的？

很多开发者常有疑问：`#[cacheable(OrderBo, id = param.payload.id)]` **里并没有显式传递 cache 实例，它怎么知道该调用哪个缓存？**

### 1. 编译期约定：宏直接展开为调用 `self.cache`
Rust 中没有运行期全局反射容器。宏在编译时会**直接展开为访问当前结构体的 `self.cache` 字段**：
```rust
// 宏展开后本质上调用了：
self.cache.get_with_ctx::<OrderBo, _>(&id_str, &param.context).await
```
因此，业务服务结构体只需持有一个名为 `cache` 的字段（类型为 `Arc<DynamicCache>`）。如果未定义该字段，Rust 编译器在**编译期就会立刻给出精准提示**：`no field 'cache' on type '&YourService'`。

### 2. `self.cache` 的实例从何而来？
- **使用依赖注入 (DI) 的微服务**：
  在结构体字段上标记 `#[inject] pub cache: Arc<DynamicCache>`，容器在启动时会自动装配；
- **普通工程 / 独立服务**：
  直接在初始化业务服务时进行结构体赋值：`let svc = UserService { cache: my_cache.clone(), repo: ... };`。

### 3. 如果结构体字段不叫 `cache` 怎么办？
可以在宏参数中显式指定：`#[cacheable(OrderBo, id = id, cache = self.my_redis_cache)]`。

---

## 📚 进阶专题指南

- [**通用开源架构与三防机制深度指南 (`OPEN_SOURCE_DESIGN.md`)**](docs/OPEN_SOURCE_DESIGN.md)
- [宏原理、实例定位与四大工程集成指南 (`MACRO_AND_INTEGRATION_GUIDE.md`)](docs/MACRO_AND_INTEGRATION_GUIDE.md)
- [本地内存分段锁与防 OOM 深度指南 (`LOCALMEMORY_GUIDE.md`)](docs/LOCALMEMORY_GUIDE.md)
- [Redis 生产级连接池与安全淘汰指南 (`REDIS_GUIDE.md`)](docs/REDIS_GUIDE.md)
- [微服务工程接入实战指南 (`PECS_PROJECT_INTEGRATION_EXAMPLE.md`)](docs/PECS_PROJECT_INTEGRATION_EXAMPLE.md)

---

## 📄 开源许可证

本项目基于 [MIT](LICENSE) 或 [Apache-2.0](LICENSE) 协议开源。


## 一致性与安全边界

- 同一 Scope 内，结果必须与调用者身份无关。`Shared` 详情始终归一为 `shared`；
  分页依赖用户时必须启用 `isolate_page`。组件不会猜测 Query 的业务权限语义。
- `Subject` 要求主体 ID 跨租户唯一；`Tenant` 要求同一租户内调用者共享结果；
  `privileged` 要求特权调用者拥有相同视图。组合权限应使用可信服务端生成的
  `explicit_scope`（例如序列化 `[tenant, subject, permission_version]`），并在变更时
  使用 `evict_all_pages` 清理受影响的自定义分页域。Scope 不是鉴权机制；命中前仍需鉴权。
- 内置内存和 Redis 后端通过版本快照与原子条件写入，阻止淘汰前启动的加载任务
  在淘汰后重新写入旧详情、分页或空值。已经运行的请求仍可收到其读取的旧快照。
  Singleflight 按版本分组，只在同一个 DynamicCache 实例及其 clone 内合并请求。
- 版本按 `{prefix}{biz}` 维护，详情和分页共享业务版本；普通业务淘汰不会拆散
  其他业务的请求合并。跨业务前缀清理保守更新全局版本，原始 KV 键共用 raw 版本域。Redis 每次缓存加载增加一次版本读取，条件写回使用 Lua；
  目前仅支持普通单节点 Redis 连接，不提供 Redis Cluster 跨槽脚本支持。
- Redis 保留元数据 Key `__pecs_cache_revision_v2__`，不得由外部写入、删除或单独过期；
  所有写入方应在数据库事务提交后调用淘汰，并处理淘汰失败。直接执行原生 DEL、
  直接写回缓存或绕过适配器的变更，不受版本校验保护。
- `CacheStore::revision(key)` 返回 `Option<CacheRevision>`，明确表示后端是否支持版本保护。
  不支持或读取版本失败时记录警告，保留请求合并但禁用写回。实现保护必须同时实现
  `revision` 与 `set_if_revision`，并在删除入口更新版本。工作区五个服务及生成模板的
  CacheManager、KvStore、LocalMemoryManager 已接入该协议，Redis 删除复用组件实现。
  `del_prefix` 未实现时现在返回错误，不再静默报告成功。
- 内存缓存仅在共享同一 Store 的实例间失效，不向其他进程发送广播。容量限制按条目数，
  单个值大小不受限；淘汰算法不是 LRU，过期条目通过写入压力或 `purge_expired` 回收。
- `query_fingerprint` 现在返回 `CacheResult<String>`；序列化失败的分页查询直接回源。
  `build_page_prefix` 现在包含 Scope 后面的终止冒号，分页 Key 格式保持不变。


### Exact-scope write eviction

`#[cache_evict(Entity, id = id, ctx = ctx, scoped)]` deletes only the resolved detail key and preserves the existing revision fence. It does not scan prefixes or evict pages; use it only when the writer knows the canonical read scope. Default eviction behavior is unchanged. Add `always` at a transaction commit boundary if an error may mean the commit response was lost: invalidate on either outcome without converting the business error to success. Never place the aspect inside an uncommitted transaction. Scoped eviction is bounded to two seconds; failure is logged and the cache TTL remains a recovery backstop.
