# redisx

- 定位：提供 Standalone、Cluster、Sentinel 拓扑的异步 Redis 适配器。
- 技术栈：Rust 2021（MSRV 1.88）、`redis` 0.27、Tokio 1。
- [src/](src/CLAUDE.md)：配置、连接池、命令扩展与类型导出。
- `tests/`：公开 API、离线契约与 Redis 端到端测试。
- `benches/`：离线热路径基准。
- `docs/`：API、使用标准与命令设计。
- `Cargo.toml`：依赖、`pubsub` feature、Lint 与基准入口。
- `Cargo.lock`：可复现的依赖版本。
