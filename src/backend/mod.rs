//! 存储后端实现模块

pub mod memory;
pub mod memory_ops;

#[cfg(feature = "redis")]
pub mod redis;

pub use memory::{create_local_memory_manager, LocalMemory, LocalMemoryManager, LocalMemoryStore};

#[cfg(feature = "redis")]
pub use self::redis::RedisStore;
