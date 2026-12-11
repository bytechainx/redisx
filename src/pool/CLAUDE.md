# src/pool/

- 层级：L2
- 父级：[src/CLAUDE.md](../CLAUDE.md)
- `backend.rs`：统一 Redis 拓扑的异步连接接口。
- `connect.rs`：按拓扑发现节点并建立连接。
- `execution.rs`：衔接获取许可和命令执行，分配排队与执行预算。
- `kv.rs`：提供客户端和命令许可共享的单次命令原语。
- `lifecycle.rs`：构造共享池并获取有超时限制的并发许可。
- `permit.rs`：在单个许可上执行命令并累计指标。

[PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md
