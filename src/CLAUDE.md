# src/

- 层级：L2
- 父级：[CLAUDE.md](../CLAUDE.md)
- `lib.rs`：声明模块并重导出公开 API。
- `client.rs`：定义客户端、建池入口与重试路由。
- [client/](client/CLAUDE.md)：客户端键值命令。
- `config.rs`：定义连接配置、模式与拓扑校验。
- `config/`：配置读取、构建及序列化。
- `error.rs`：定义错误类型与可重试判定。
- `error_map.rs`：将 Redis 驱动错误映射到适配器错误。
- `ext.rs`：聚合命令扩展并重导出锁类型和令牌函数。
- [ext/](ext/CLAUDE.md)：Lua、批量写入与分布式锁。
- `lex_order.rs`：提供整数与复合成员的字典序编码。
- `pool.rs`：定义连接池共享状态、许可与指标。
- [pool/](pool/CLAUDE.md)：拓扑后端、建连、许可与命令预算。
- `pubsub.rs`：提供原始 Pub/Sub 会话与消息流。
- `resilience.rs`：按命令安全性分类并控制重试退避。
- `streams.rs`：封装 Streams 命令与流条目。
- `structures.rs`：封装 Hash、List、Set 命令并声明有序集合模块。
- [structures/](structures/CLAUDE.md)：有序集合命令。
- `transaction.rs`：执行事务与非原子管道。
- `tx_cmd.rs`：定义事务和管道共享的命令类型。

[PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md
