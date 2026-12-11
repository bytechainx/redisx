# src/ext/

- 层级：L2
- 父级：[src/CLAUDE.md](../CLAUDE.md)
- `lock.rs`：持有锁令牌和 fencing 序号，调用 Lua 释放与续租。
- `pipeline.rs`：用 `MULTI/EXEC` 执行可带统一 TTL 的批量写入。
- `script.rs`：执行脚本与 SHA，按缓存命令的 ACL 错误回退。
- `script_value.rs`：为锁与脚本 API 提供 Lua 返回值转换。

[PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md
