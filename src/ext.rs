//! Redis 扩展：Lua 脚本、`Pipeline` 批量写、带所有权校验的分布式锁。
//!
//! 锁实现为 `SET key <token> NX PX <ttl>`，释放与续租均通过 Lua 做
//! compare-and-delete / compare-and-expire，避免误删他人持有的锁。锁**不**提供
//! 「持有锁即正确」的业务保证；需要防脑裂的关键写应携带 [`RedisLock::fence`] 并在下游校验
//! 单调递增。
// [INPUT]: 依赖 lock、pipeline、script 与 script_value 提供扩展实现。
// [OUTPUT]: 重导出 RedisLock、generate_lock_token 与 lock_token_matches。
// [POS]: 聚合 Redis 扩展命令，保持扩展类型和函数的导出入口。
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

mod lock;
mod pipeline;
mod script;
mod script_value;

pub use lock::{generate_lock_token, lock_token_matches, RedisLock};
