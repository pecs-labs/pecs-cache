# CacheEngine：缓存优先读、提交后主动更新

## 目标与架构

在现有 DynamicCache / CacheStore 上提供一个轻量业务入口。Redis 或 LocalMemory 由已有配置与 DI 选择，不新建连接池；Engine 不依赖 SQLx、etcd 或 Web 框架。每服务/数据库池共享一个 Engine（clone 共享 Semaphore 与原 DynamicCache）。Redis 只缓存；业务如需分布式协调使用既有 etcd；MySQL 仍为持久化来源。

- get_or_load / get_or_load_value：命中直接返回，缺失时既有作用域、空值缓存、Singleflight、revision 条件回填。
- get_or_load_page：复用原有分页安全策略与指纹。
- publish_committed：持久化成功后主动用现有完整数据预热，不再 SELECT；先淘汰所有详情副本，按需淘汰分页，带 revision 写指定 scope。
- invalidate_committed：删除、部分更新、并发顺序无法保证时只失效，不盲目回填。

正常详情和分页 HIT 仅一次缓存 GET，不读取 revision。未命中才获取 revision，再执行回源。Engine 默认共享 16 个回源名额；只在 loader 真正执行时申请，命中和 Singleflight 等待者不占名额，取消自动释放。Redis 故障时复用现有回源逻辑，限制实际回源并发；不限制等待请求数，不取代 API 限流、SQLx 池或超时。不要在持有 Engine loader 名额时递归调用同一 Engine；loader 应为直接的数据源访问。已有 DynamicCache/macros 仍兼容，未接入 Engine 的调用不受此并发门控制。

## 最小接入

```rust
use pecs_cache::{CacheEngine, DynamicCache};
use std::sync::Arc;

// 在应用启动/DI 时构造一次，复用已经选择的 backend。
// let engine = CacheEngine::new(existing_cache.clone());

// 读取：
// let record = engine.get_or_load(id, &trusted_ctx, || repo.find(id)).await?;

// 在 DB 提交成功、同实体写入顺序受到业务保护的情况下：
// let cache_result = engine.publish_committed(id, &committed_record, &trusted_ctx, true).await;
// 缓存错误只记录/补偿失效，不能把 DB 成功改成失败或再次执行写事务。

// 删除、部分更新、无法保证提交与发布顺序时：
// let cache_result = engine.invalidate_committed::<Record>(id, &trusted_ctx, true).await;
```

true 表示分页展示/排序/集合受影响。首版保守清理该 BIZ 所有分页；不影响分页时传 false。不要在每次进度更新时扫描全部分页，运行态进度应使用单独业务缓存与明确 TTL。未来可按真实 owner 精准失效、批量更新，不需要额外开关。

## 一致性契约

1. 先提交数据库再发布；不能使用请求 patch、推测默认值或尚未提交的内容充当完整读模型。CachePolicy 和可信 CacheContext 仍为必需。权限变更、撤销共享、资金/租约/执行权必须实时校验；禁止只凭缓存授权。遵循现有 ID 在 scope 前的键规范。
2. 同一实体的 mutation→commit→publish/invalidate 需保证顺序（新建不可复用 ID 或现有业务锁覆盖该区间）。否则使用失效模式。CacheRevision 是缓存失效代次，不是 DB row version；不提供任意并发写的严格读写一致性，不能用它替代数据库版本或业务协调。不能使用持有旧 DB 事务快照的 loader 做共享回填。
3. 失效推进 revision，旧 loader 即使晚返回也不能写回。新发布使用条件回填，遇到后续失效或不支持 revision 的后端时跳过。跨 scope 详情按现有淘汰规范处理。发布不是 DB 与 Redis 原子事务；缓存故障、进程崩溃、Redis SCAN 非原子及网络异常可能留下短期旧值，采用有限 TTL、必要的权威读取与业务补偿。不能以此宣称强一致性。
4. 旧 API 保持不变。全局禁用、类型 None、无可信 scope 时回源且不预热；不新增任何配置项、依赖、分布式锁或常驻任务。Write-behind 需要业务自己明确可丢失边界与合并消费语义，暂不在通用库实现。

## 验收

cargo test --test engine_test；cargo test；cargo test --features redis（实际 Redis 环境下运行原有集成测试）；宿主 cargo check --workspace。覆盖命中无 revision、写后直接读、不跨身份、分页淘汰、旧回源晚到、回源上限、缓存失败与禁用、跨进程 Redis 失效。Video 接入后按实际 SQL 数、命中率与 P95 测量，不把理论缓存收益作为实测。
