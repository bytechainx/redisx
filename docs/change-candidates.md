# redisx 候选改动清单（T101）

> 本清单只登记候选项，**不改代码、不改 `docs/标准.md`**。每条可回溯到 `docs/标准.md`（`origin/main` `582a3ed`）章节；是否立项、如何拆分由 crate 仓自身规格 / MR 流程评审决定（对应工作区 `specs/repos/infra/redisx/tasks.md` T102）。
>
> 读数基线：crate `origin/main` = `582a3ed`（2026-12-03 fetch）；Cargo `version = "0.1.2"`、`rust-version = "1.88"`。

## C1 — 文档版本自称漂移（doc）

- **回溯**：`docs/标准.md` 文首「`redisx` v0.1.0」、`docs/API.md`「`redisx 0.1.0`」；对照 `Cargo.toml` `version = "0.1.2"` 与 `CHANGELOG.md`（0.1.1 / 0.1.2 已发布）。
- **现状**：两份权威文档的版本自称落后两个已发布版本。
- **候选改动**：同步 `docs/标准.md` 与 `docs/API.md` 的版本自称为 `0.1.2`（或改为不写死版本号、只指 `Cargo.toml`）。
- **注意**：`docs/标准.md` 是本仓语义权威，改它属契约面变更，需走 MR 评审而非顺手提交。

## C2 — MSRV 自称漂移（doc）

- **回溯**：`AGENTS.md`「Rust edition 2021, rust-version 1.75」；对照 `Cargo.toml` `rust-version = "1.88"`、`CONTRIBUTING.md`「MSRV `rust-version = "1.88"`」、`CHANGELOG.md` [Unreleased]「MSRV 由 1.75 上调至 1.88」。
- **现状**：`AGENTS.md` 是唯一仍写 1.75 的入口文档（`0c73513` 已上调声明值）。
- **候选改动**：`AGENTS.md` 技术栈行 `1.75` → `1.88`。

## C3 — `checklist.md` 失效 CI 指针（doc）

- **回溯**：`checklist.md` 首段「命令差异以 README.md「门禁」（若有）与 `.github/workflows/ci.yml` 为准」。
- **现状**：`56568a8`（DDR-045）已删除 `.github/workflows/`，CI 迁至 `.gitlab-ci.yml`（`b9d0352` 接入 workspace 中央模板）。指针目标已不存在。
- **候选改动**：把指针改为 `.gitlab-ci.yml`（或按 README 现行门禁节口径改写）。

## C4 — `标准.md` §5 测试面清单不完整（spec 对齐）

- **回溯**：`docs/标准.md` §5「测试至少覆盖」只点名 `config_and_env` / `pure_behavior` / `public_api` / `unreachable_connect` 四个文件 + `benches/hot_path.rs`。
- **现状**：仓内实际还有 `tests/tdd_contracts.rs`、`tests/sdd_spec.rs`、`tests/aidd_boundary.rs`（特性 002 三类合规测试，0.1.2 入库）、`tests/e2e_redis.rs`（#15）、`tests/live_redis.rs`（默认 `#[ignore]`）。§5 未点名这些层，「至少覆盖」语义是否已足够未明文。
- **候选改动**：二选一——(a) §5 补一句点名 TDD / SDD / AIDD / E2E / live 各文件的层属；(b) 确认「至少覆盖」为开放式表述、仅在 `specs/12-test-tiers.md`（工作区侧）登记六层口径，crate `标准.md` 不动。
- **注意**：属标准正文取舍，需评审裁定，不预设答案。

## C5 — INV-R01 脱敏覆盖面待确认（test / spec）

- **回溯**：`docs/标准.md` §2「`Debug` 与 `display_endpoint()` 一律脱敏」；工作区 `specs/repos/infra/redisx/specs/11-inv-applicability.md` INV-R01 标为「现行部分」——Debug / `display_endpoint` 有测，但**错误串与 metrics 路径未验全**。
- **现状**：`RedisError` 的 `Display`、`metrics_snapshot` / `RedisPoolStats` 字段是否可能携带密码/endpoint 明文，无断言覆盖。
- **候选改动**：(a) 若确认标准只要求 Debug/endpoint 脱敏——在测试中补错误串与 metrics 不泄漏明文的断言并回写 INV-R01 状态；(b) 若认为错误串也应脱敏——先扩 `标准.md` §2 措辞再补实现与测试。
- **注意**：先判定标准语义边界，再动代码；不得用测试反推标准。

## C6 — live / E2E 真连验证未跑（verification task）

- **回溯**：`docs/标准.md` §5 验收命令全部离线；`tests/e2e_redis.rs` 的 `e2e_live_full_journey` 与 `tests/live_redis.rs` 为 `#[ignore]` 真连面，凭据只读工作区根 `.config/redisx.env`。
- **现状**：本工作区登记「本会话未跑」；`url` 2.5.9 与 CI 迁移对断言无影响（r3 阶段 3 UK3），但真连面自合入以来无读数。
- **候选改动**：登记一次真连验证任务（需 `.config/redisx.env` 与可达 Redis），跑 `cargo test --test e2e_redis -- --include-ignored` 与 `cargo test --test live_redis -- --include-ignored`，读数回写工作区 `data-flywheel.md`。**不产生合入权**。
- **验证读数（2026-12-03，`582a3ed` + 本分支，凭据 `.config/redisx.env`）**：`e2e_live_full_journey` PASS；`live_redis` 11/11 PASS（connect/ping/health/close、retry/deadline、Lua eval_sha、事务/pipeline、分布式锁、pubsub、config 入口、KV/TTL、pool 生命周期、streams、hash/list/set/zset）。真连面自 #15 合入以来首次有读数；读数已回写工作区 `specs/repos/infra/redisx/data-flywheel.md`。

## 不列入（已核对无差额）

- §2 配置治理：`from_env` / `from_toml` / `from_url` / `builder` / `validate`、`ENV_*` 常量、Sentinel `sentinel_master` 与 Cluster 非 0 库拦截、`password_from_provider`、TOML 明文拒绝——实现与 `src/config*` 一致。
- §3 连接与背压：`max_in_flight` + `acquire_timeout`、四个 timeout 字段、`close(timeout)`、`health_check` / `stats` / `metrics_snapshot`——实现与 `src/pool*` 一致。
- §4 重试与副作用安全：`RedisOperation` / `retry_safety()` 四分类、`with_retry` 只读/幂等准入、指数退避 + jitter + deadline、`is_retryable`——实现与 `src/resilience.rs` / `src/error.rs` 一致。
- §5 离线验收三件套与 `benches/hot_path.rs`（`harness = false`）——文件齐备。
