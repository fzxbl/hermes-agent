# M1 Postgres 会话后端 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 新增一个 psycopg3 同步 Postgres 持久化后端，实现会话/授权/会话相关的核心 repository，让已实现 repo 的契约测试在真实 PG 上全绿，并在单 pod 上用 PG 跑通一次飞书对话续接。

**Architecture:** 后端照搬 sqlite 的"repository 注册表 + 同步 verb + executor 驱动 aio"模型（`persistence/sqlite/_backend.py`），但存储换成 Postgres：一个数据库、每个 profile 一个 schema（`search_path` 隔离）、psycopg_pool 连接池。fence 用条件写（`UPDATE ... WHERE fence=:expected RETURNING`）、per-session FIFO 用行锁/advisory lock、receipt 去重用唯一约束 `ON CONFLICT`、隔离级别 READ COMMITTED。不实现 `hosted_rooms*` 和 `worker_executions`（服务 profile 已关闭）。

**Tech Stack:** Python 3.11、psycopg 3（同步，`psycopg[binary,pool]`）、pg_trgm（中文子串检索）、Postgres 15+、pytest 契约套件（已存在，作为测试）、docker 临时 PG 作测试基座。

**Spec:** [docs/superpowers/specs/2026-12-01-m1-postgres-session-backend-design.md](../specs/2026-12-01-m1-postgres-session-backend-design.md)（并见其引用的 2026-11-29 上游设计 §6.2）

## Global Constraints

- 依赖带上界：`psycopg[binary,pool]>=3.2,<4`；改 `pyproject.toml` 后运行 `hermes pm lock` 并提交 `uv.lock`（AGENTS.md）。
- core 改动只允许落在 `persistence_assembly.py`；**不改任何上游契约测试文件**（`tests/contracts/` 下既有文件），绕开手段见 Task 6。
- 测试一律用 `scripts/run_tests.sh`，不用裸 `pytest`；测试禁网，PG 必须绑 `127.0.0.1`/loopback。
- 应用代码只按 `capabilities` 分支，绝不按后端名分支（`persistence/core/capabilities.py`）。
- 新增配置键随附文档（`tests/ci/test_docs_drift.py`）：`persistence.postgres.*`。连接串入 `.env`（密钥），schema 名入 `config.yaml`。
- 不实现的 repo（`hosted_rooms*`、`worker_executions`）在句柄上缺席、capability 标志 False。
- 禁 `# noqa`；要豁免用 `# health: allow <RULE> -- <why>`。新函数 CC≤20、≤300 行、嵌套≤6；文件≤2000 行。

## Review Focus

spec 隐含、但现有契约套件未必覆盖、最可能坑到人的输入/失败模式（各自的测试已挂到对应任务）：

1. **profile 名 → schema 标识符未消毒**：含引号/分号/非法字符的 profile 名拼进 `CREATE SCHEMA`/`search_path` 会 SQL 注入或建出非法 schema。测试见 Task 1。
2. **跨 profile 泄漏**：`search_path` 绑错或连接复用串 schema 时，scope_a 能读到 scope_b 的行。测试见 Task 4。
3. **psycopg 错误映射错类**：连接中断/锁等待/磁盘满若映射成错误的 `PersistenceError` 子类，调用方会错误地重试或放弃。测试见 Task 2。
4. **中文子串检索**：pg_trgm 对 CJK 子串、组合字符、带引号前缀的匹配与可见性。测试见 Task 11。
5. **真并发下 fence 失效**：连接池下两个连接并发对同一 epoch/lease 条件写，必须恰好一个成功、另一个得 `FenceStale`。测试见 Task 14。

---

## Phase 0 — 基础设施

### Task 1: PG 包骨架、连接池、schema-per-profile 引导

**Files:**
- Create: `persistence/postgres/__init__.py`（facade：docstring 说明各模块职责，`__all__` 暴露 `PostgresBackend`）
- Create: `persistence/postgres/_pool.py`（连接池 + schema 引导 + 标识符消毒）
- Modify: `pyproject.toml`（加 `psycopg[binary,pool]>=3.2,<4`）
- Test: `tests/persistence/postgres/test_schema_identifier.py`、`tests/persistence/postgres/test_pool.py`

**Interfaces:**
- Produces:
  - `schema_for_profile(scope: ProfileScope, configured: str | None) -> str`：由配置名（缺省从 profile 名派生）消毒成合法 PG 标识符；非法输入抛 `ValueError`。
  - `class ProfilePool`：持有一个 profile 一个 `psycopg_pool.ConnectionPool`，`connection()` 上下文管理器返回已设 `search_path=<schema>` 的连接；`ensure_schema()` 幂等建 schema；`close()`。
  - 连接串来源：`postgres_dsn() -> str` 从 `.env`（环境变量 `HERMES_POSTGRES_DSN`，键名最终定）读取。

- [ ] **Step 1: 失败测试** — `test_schema_identifier.py`：`schema_for_profile` 对 `ops` 返回 `hermes_ops`；对 `a"; drop schema x --` 抛 `ValueError`；对空/超长抛 `ValueError`。（覆盖 Review Focus #1）
- [ ] **Step 2: 跑测试确认失败** — `scripts/run_tests.sh tests/persistence/postgres/test_schema_identifier.py`，期望 FAIL（函数未定义）。
- [ ] **Step 3: 实现** `schema_for_profile` 与 `ProfilePool`、`postgres_dsn`，`CREATE SCHEMA IF NOT EXISTS` + 连接初始化设 `search_path`。schema 名用 psycopg `sql.Identifier` 转义。
- [ ] **Step 4: 失败测试** — `test_pool.py`：对本地 docker PG（见 Task 6 的 fixture，可先用环境变量 DSN 跳过）`ensure_schema` 幂等、`connection()` 的 `search_path` 为该 schema。
- [ ] **Step 5: 跑测试确认通过**。
- [ ] **Step 6: Commit** — `feat(persistence): postgres connection pool and schema-per-profile bootstrap`

### Task 2: 错误翻译（psycopg → PersistenceError 家族）

**Files:**
- Create: `persistence/postgres/_errors.py`
- Test: `tests/persistence/postgres/test_error_translation.py`

**Interfaces:**
- Consumes: `persistence` 的错误家族（`TransientStoreError`、`PermanentStoreError`、`StoreContention`、`DiskFull`、`CorruptStoreError`、`StoreUnavailable`、`FenceStale` 等，见 `persistence/__init__.py`）。
- Produces: `@contextmanager translated()`：捕获 psycopg 异常并重抛成契约错误家族；`classify(exc) -> type[PersistenceError]`。对照 sqlite 的 `persistence/sqlite/_backend.py` 的 `translated`/`classify_persistence_error`。

- [ ] **Step 1: 失败测试** — 用 psycopg 的 sqlstate 构造异常，断言映射：`40001`(serialization)→`StoreContention`；`55P03`/lock_not_available→`StoreContention`；`53100`(disk full)→`DiskFull`；连接类(`08xxx`/`OperationalError`)→`TransientStoreError`；未知→`PermanentStoreError`。（覆盖 Review Focus #3）
- [ ] **Step 2: 跑测试确认失败**。
- [ ] **Step 3: 实现** `classify` 按 `exc.sqlstate` 的类别码分支（表驱动，不用 if 链），`translated` 包裹。
- [ ] **Step 4: 跑测试确认通过**。
- [ ] **Step 5: Commit** — `feat(persistence): translate psycopg errors to the contract error family`

### Task 3: schema DDL 模块（已实现 repo 的全部表 + pg_trgm 索引）

**Files:**
- Create: `persistence/postgres/_schema.py`（`SCHEMA_SQL`、`SCHEMA_VERSION`、`init_schema(conn, schema)`）
- Test: `tests/persistence/postgres/test_schema_init.py`

**Interfaces:**
- Produces: `init_schema(conn, schema: str) -> None` 在给定 schema 下幂等建表；`SCHEMA_VERSION: int`；`state_meta`/`schema_version` 表记录版本。
- 表清单（镜像 sqlite `persistence/sqlite/_schema.py`/`_schema_ddl.py` 的语义，SQL 不必逐字）：`sessions`、`system_prompts`、`messages`、`conversation_generations`、`session_model_usage`、`session_admissions`、`runtime_epoch`、`session_turn_leases`、`compression_locks`、`async_delegations`、`resumable_subagents`、`gateway_routing`、`gateway_heartbeats`、`gateway_hygiene_state`、`state_meta`、`schema_version`。
- **不建**：`worker_executions`、`worker_receipts`、所有 `hosted_room*` 表。
- 全文检索：不建 sqlite 的 FTS5 影子表；改在 `messages`（及 session 标题）的文本列上建 `pg_trgm` GIN 索引。

- [ ] **Step 1: 失败测试** — `init_schema` 后，`information_schema` 里上述表存在、排除表不存在、pg_trgm 扩展已启用、GIN 索引存在；重复调用幂等。
- [ ] **Step 2: 跑测试确认失败**。
- [ ] **Step 3: 实现** `SCHEMA_SQL`（`CREATE EXTENSION IF NOT EXISTS pg_trgm`、各 `CREATE TABLE IF NOT EXISTS`、`CREATE INDEX IF NOT EXISTS ... USING gin (col gin_trgm_ops)`、receipt 唯一约束见 Task 15）。列与约束语义对齐 sqlite，参考 `_reference/` 各模块读写的列。
- [ ] **Step 4: 跑测试确认通过**。
- [ ] **Step 5: Commit** — `feat(persistence): postgres schema DDL for the session/authority core`

### Task 4: PostgresBackend / PostgresStore 骨架 + capability + aio + 隔离

**Files:**
- Create: `persistence/postgres/_backend.py`（`PostgresBackend`、`PostgresStore`、`register_repository`、`CAPABILITY_ATTRIBUTES`、capability 声明、`serves_same_store`、admin doors 返回 `AdminUnsupported`、`reopen`/`close`）
- Test: `tests/persistence/postgres/test_cross_profile_isolation.py`

**Interfaces:**
- Consumes: Task 1 `ProfilePool`、Task 2 `translated`、Task 3 `init_schema`、`persistence/core/aio.py` 的 `AwaitableStore`（默认 executor 视图）。
- Produces:
  - `class PostgresBackend`：构造签名 `PostgresBackend(scopes_to_schema: Mapping[str, str], dsn: str, *, read_only=False)`；`open(scope) -> PostgresStore`；`open_store_admin`/`open_profile_repair` 返回 `AdminUnsupported`；`reopen()`（drop 持有引用，下次重开）；`close()`。
  - `class PostgresStore`：挂 repository 属性（随各 repo 注册出现）、`scope`、`read_only`、`capabilities`、`aio`、`health`、`executor`、`serves_same_store(other)`。
  - capability：`full_text_search=True, substring_search=True, transactional_claims=True, cross_process=True, remote=True, reopen_durability=True, authority_fences=True, durable_admissions=True, receipted_writes=True, physical_admin=False`。后端属性 `injectable_failpoints=False`；`fenced_config_patch=True`（条件写做到同事务 fence，见 Task 8/14）。
  - `register_repository(name, factory)`：各 repo 模块 import 时注册；facade `__init__` import 全部公开模块。缺席 repo 不注册、其 capability 保持 False。
- Interfaces（供后续任务）：每个 repo 模块的工厂签名 `def _make(handle: PostgresStore) -> <Repo>`，`handle` 提供 `handle.connection()`（设好 search_path 的连接上下文）、`handle.executor`。

- [ ] **Step 1: 失败测试** — `test_cross_profile_isolation.py`：在 scope_a 与 scope_b（不同 schema）各写一行 `state_meta`，通过各自 store 读只看到自己的；`serves_same_store` 对同 scope 两句柄为真、跨 scope 为假。（覆盖 Review Focus #2）
- [ ] **Step 2: 跑测试确认失败**。
- [ ] **Step 3: 实现** 骨架（此时只需 `state_meta` 的最小读写验证隔离，可内联或待 Task 7；若内联则标注临时）。capability dataclass、aio 默认视图、admin doors。
- [ ] **Step 4: 跑测试确认通过**。
- [ ] **Step 5: Commit** — `feat(persistence): postgres backend skeleton, capabilities, cross-profile isolation`

### Task 5: `persistence_assembly.py` core 补丁

**Files:**
- Modify: `persistence_assembly.py`（`_KNOWN_PROVIDERS`、`_assemble`、`_state_db`/`store_location`、`storage_health`、`close_all_stores`/`close_stores_under`/`live_stores`）
- Test: `tests/persistence/test_assembly_postgres.py`

**Interfaces:**
- Consumes: Task 4 `PostgresBackend`。
- Produces: provider `"postgres"` 可被 `open_persistence(scope)` 装配；`store_location(scope)` 对 PG profile 返回 `None`；`storage_health` 对 PG 用库探活；关停/删除 profile 时 PG 连接池被关闭。

- [ ] **Step 1: 失败测试** — profile 配 `persistence.provider: postgres` 时 `open_persistence` 得到的后端 `capabilities.remote is True`；`store_location` 返回 `None`；`close_all_stores()` 后 PG 池关闭（计数或连接不可用）。
- [ ] **Step 2: 跑测试确认失败**。
- [ ] **Step 3: 实现** — `_KNOWN_PROVIDERS += ("postgres",)`；`_assemble` 加 postgres 分支（从 scope 的 profile `config.yaml` 读 schema、从 `.env` 读 DSN，忽略传入 path）；file-path 分支；让 `close_all_stores`/`close_stores_under`/`live_stores` 基于装配自己的 `_shared` 后端表（provider 无关），`live_stores` 对 PG 返回空（pg_trgm 无延迟重建，注释写明）。
- [ ] **Step 4: 跑测试确认通过**。
- [ ] **Step 5: Commit** — `feat(persistence): register postgres provider and make lifecycle hooks provider-aware`

### Task 6: 契约后端注册 + docker 临时 PG 基座 + 验收入口

**Files:**
- Create: `tests/contracts/_postgres_backend.py`（`register(register_backend, scopes)`、`ContractPostgresBackend` + seam 助手）
- Create: `tests/contracts/_postgres_seams.py`（镜像 `_sqlite_seams.py`：直接写表的播种助手）
- Create: `scripts/ci/run_postgres_contracts.sh`（或等价：选择性收集已实现 repo 目录的入口）
- Create: docker 基座 fixture（`tests/contracts/_postgres_backend.py` 内：有 `HERMES_TEST_POSTGRES_URL`/docker 时注册，否则干净跳过）
- Modify: CI 工作流加 postgres service（文件按现有 CI 结构定）

**Interfaces:**
- Consumes: Task 4 后端、Task 3 schema。
- Produces: 契约套件在注册 `postgres` 后对已实现 repo 全绿。`ContractPostgresBackend` seam：`open`、`scope_store`、`begin_epoch`、`close_store_under`、`replace_store`；播种助手 `_search_seed_session/_message/_deferred_rebuild`、`_usage_seed_session`、`_usage_set_session_archived`、`_seed_ledger_admission`、`_seed_local_receipt`、`_seed_retirement`、按列直写 session 行（`_SessionRows`/`_SessionCells` 等价）、`_begin_epoch`——均对 PG 表直接 SQL。
- **验收选择（关键，见 spec §7.6）**：验收入口只收集 `tests/contracts/core`、`tests/contracts/conversation`、`tests/contracts/authority`、`tests/contracts/housekeeping` 与顶层 `test_*_contract.py`，**不收集** `tests/contracts/gateway/test_hosted_room_*` 和 `tests/contracts/workers/`。不改上游测试文件。

- [ ] **Step 1: 交叉覆盖核对（spec §7.6）** — 确认被排除目录对实现 repo 的覆盖在 `authority`/`conversation` 里已独立存在；顶层三个 `test_*_contract.py` 不触及缺席 repo。记录结论于 PR 描述。
- [ ] **Step 2: 实现** docker 临时 PG fixture（绑 127.0.0.1，镜像预拉，不可用则 `register` 跳过）、`ContractPostgresBackend`、seam 助手、验收入口。
- [ ] **Step 3: 跑** `scripts/ci/run_postgres_contracts.sh`（经 `scripts/run_tests.sh` 驱动选中目录）。此时多数 repo 未实现，期望大面积失败——记录基线（红）。
- [ ] **Step 4: Commit** — `test(contracts): register postgres backend with docker substrate and seam helpers`

---

## Phase 1 — Repository 实现（对既有契约套件做 TDD：跑红 → 照 `_reference/` 蓝本实现 → 跑绿）

> 每个任务的"失败测试"步骤 = 对该 repo 的既有契约套件跑 PG 参数，确认红/缺席；"实现"步骤 = 照 `tests/contracts/_reference/<dir>/<module>.py` 的行为蓝本，用 PG SQL 在 Task 3 的表上实现，复用 Task 2 `translated`；"通过"步骤 = 同套件跑绿。每任务一个 commit。

### Task 7: state_meta + profile_identity + health（+ core 契约）

**Files:** Create `persistence/postgres/housekeeping/{state_meta,profile_identity}.py`、`persistence/postgres/core/health.py`
**Proving suites:** `tests/contracts/housekeeping/test_state_meta_contract.py`、`test_profile_identity_contract.py`；`tests/contracts/core/`（`test_storage_health_contract.py`、`test_profile_scope_contract.py`、`test_backend_door_contract.py`、`test_same_store_contract.py`、`test_handle_mode_contract.py`、`test_awaitable_form_contract.py`、`test_spine_smoke.py`）
**Blueprint:** `_reference/housekeeping/{state_meta,profile_identity}.py`、`_reference/core/health.py`

- [ ] **Step 1:** 跑上述套件（PG），确认红/缺席。
- [ ] **Step 2:** 实现 state_meta、profile_identity、health（`PostgresStorageHealth` 用库探活）。
- [ ] **Step 3:** 跑 `tests/contracts/core` 与两个 housekeeping 套件，绿。
- [ ] **Step 4: Commit** — `feat(persistence): postgres state_meta, profile_identity, health`

### Task 8: sessions（含 system_prompts 快照）

**Files:** Create `persistence/postgres/conversation/sessions*.py`（按蓝本拆 `sessions`、`sessions_listing`、`sessions_delete`、`sessions_titles_config`、`stored_reads`）
**Proving suites:** `tests/contracts/conversation/test_sessions_contract.py`、`test_session_reads_contract.py`、`test_session_owner_reads_contract.py`、`test_session_detail_contract.py`、`test_session_summary_contract.py`、`test_session_row_projection_contract.py`、`test_stored_reads_contract.py`、`test_store_owner_contract.py`、`test_restored_from_store_contract.py`、`test_model_config_corrupt_contract.py`、`test_onboarding_advance_contract.py`、`test_spillover_retirement_contract.py`、`test_session_window_unbounded_contract.py`、`test_owner_backfill_stamp_contract.py`；顶层 `test_session_queries_contract.py`
**Blueprint:** `_reference/conversation/sessions*.py`、`stored_reads.py`
**Notes:** `replace_session_config`/`patch_model_config` 用条件写做到同事务 fence（支撑 `fenced_config_patch=True`）；system_prompt 快照与工具 pin 存 `system_prompts`/`sessions` 列，续接读快照不重建（spec 反目标）。owner 读过滤（`ids_owned_by`、`RecentBrowseQuery.user_id`）M2 已在协议上，PG 实现要带。

- [ ] **Step 1:** 跑套件（PG）确认红。 **Step 2:** 实现。 **Step 3:** 跑绿。 **Step 4: Commit** — `feat(persistence): postgres sessions repository`

### Task 9: messages

**Files:** Create `persistence/postgres/conversation/messages*.py`（蓝本：`messages`、`messages_base`、`messages_reads`、`messages_writes`、`messages_turns`、`messages_compact`）
**Proving suites:** `tests/contracts/conversation/test_messages_contract.py`、`test_message_verbs_contract.py`、`test_batch_append_progress_contract.py`、`test_live_message_codec_contract.py`、`test_compacted_tool_display_contract.py`、`test_compaction_carried_tail_contract.py`、`test_held_compaction_contract.py`、`test_held_coverage_markers_contract.py`、`test_float_text_contract.py`、`test_latest_todo_result.py`、`test_row_snapshot_contract.py`、`test_transcript_copy_contract.py`、`test_refused_turn_contract.py`；顶层 `test_replace_transcript_contract.py`
**Notes:** `read_snapshot`（上下文管理器）、`terminal_tool_call_payloads`（迭代器）无 aio 形式，照 `persistence/core/aio.py` 的约定实现同步形态即可。

- [ ] **Step 1-3:** 红→实现→绿。 **Step 4: Commit** — `feat(persistence): postgres messages repository`

### Task 10: lineage

**Files:** Create `persistence/postgres/conversation/lineage.py`
**Proving suites:** `tests/contracts/conversation/test_lineage.py`、`test_local_lineage_contract.py`、`test_reset_lineage_contract.py`、`test_lineage_config_parity.py`、`test_lineage_content_identity_parity.py`、`test_lineage_display_identity_parity.py`、`test_imported_generation_parity.py`、`test_missing_transcript_parent_parity.py`、`test_reference_lineage_roots.py`
**Blueprint:** `_reference/conversation/lineage.py`

- [ ] **Step 1-3:** 红→实现→绿。 **Step 4: Commit** — `feat(persistence): postgres lineage repository`

### Task 11: search（pg_trgm，中文）

**Files:** Create `persistence/postgres/conversation/search.py`
**Proving suites:** `tests/contracts/conversation/test_search_contract.py`、`test_search_combining_marks.py`、`test_search_quoted_prefix.py`、`test_value_isolation_contract.py`
**Blueprint:** `_reference/conversation/search.py`
**Notes:** 用 Task 3 的 pg_trgm GIN 索引实现 `substring_search` 与 `full_text_search` 的查询形态与可见性 floor。`SessionSearch` 的延迟重建在 PG 无需——相应 verb 实现成 no-op/立即可查（契约若要求 `deferred_rebuild` 语义，返回"已全部索引"）。

- [ ] **Step 1:** 跑套件确认红。
- [ ] **Step 2:** 实现 pg_trgm 检索。
- [ ] **Step 3: 补中文测试（Review Focus #4）** — 新增 `tests/persistence/postgres/test_search_chinese.py`：中文子串（如"运维"匹配"值班运维日志"）、组合字符、带引号前缀在 PG 后端命中且不跨 scope。
- [ ] **Step 4:** 套件 + 中文测试跑绿。
- [ ] **Step 5: Commit** — `feat(persistence): postgres pg_trgm search with Chinese substring coverage`

### Task 12: usage + usage_analytics

**Files:** Create `persistence/postgres/conversation/{usage,usage_analytics}.py`
**Proving suites:** `tests/contracts/conversation/test_usage_contract.py`、`test_usage.py`、`test_usage_analytics_contract.py`、`test_usage_read_barrier_contract.py`、`test_billing_route_contract.py`、`test_reference_session_usage_parity.py`、`test_reference_usage_accounting.py`
**Blueprint:** `_reference/conversation/{usage,usage_analytics}.py`

- [ ] **Step 1-3:** 红→实现→绿。 **Step 4: Commit** — `feat(persistence): postgres usage and usage_analytics`

### Task 13: admissions（可恢复 fail-closed 生命周期、per-session FIFO、unknown barrier）

**Files:** Create `persistence/postgres/authority/admissions*.py`（蓝本：`admissions`、`admissions_admit`、`admissions_writes`、`admissions_reads`、`admissions_results`、`admissions_rows`、`admissions_media`）
**Proving suites:** `tests/contracts/authority/test_admissions_contract.py`、`test_admission_lifecycle_contract.py`、`test_admission_reads_contract.py`、`test_admission_extras_contract.py`、`test_admission_media_contract.py`、`test_admission_gate_live_contract.py`、`test_admission_hosted_contract.py`、`test_reference_admission_parity.py`、`test_caller_gap_authority_contract.py`
**Notes:** per-session FIFO + unknown barrier 用对该 session 的 admission 行 `SELECT ... FOR UPDATE`（或 per-session advisory lock）；digest 去重用唯一约束。declare `durable_admissions=True`。

- [ ] **Step 1-3:** 红→实现→绿。 **Step 4: Commit** — `feat(persistence): postgres durable admissions`

### Task 14: runtime（epoch/revision/generation fence）

**Files:** Create `persistence/postgres/authority/{runtime,runtime_meta}.py`
**Proving suites:** `tests/contracts/authority/test_runtime_contract.py`、`test_runtime_reads_contract.py`、`test_runtime_picks_contract.py`、`test_authority_spine.py`、`test_owner_rule_contract.py`、`test_reference_authority_parity.py`、`test_reference_lease_reclamation_parity.py`、`test_reference_reset_leases_parity.py`、`test_reference_compression_lease_parity.py`
**Blueprint:** `_reference/authority/{runtime,runtime_meta}.py`
**Notes:** fence 用 `UPDATE ... WHERE <fence>=:expected RETURNING`，未命中抛 `FenceStale`。`begin_epoch` 写/递增 `runtime_epoch` 行（M1 单进程够用；租约 TTL/心跳的跨主机语义是 M3）。declare `authority_fences=True`、`fenced_config_patch=True`。

- [ ] **Step 1:** 跑套件确认红。
- [ ] **Step 2:** 实现条件写 fence。
- [ ] **Step 3: 补并发 fence 测试（Review Focus #5）** — `tests/persistence/postgres/test_concurrent_fence.py`：两个连接并发对同一 epoch 条件写，恰好一个成功、另一个 `FenceStale`（用 `tests/contracts/_concurrency.py` 的工具或两线程 + 真 PG）。
- [ ] **Step 4:** 套件 + 并发测试跑绿。
- [ ] **Step 5: Commit** — `feat(persistence): postgres runtime authority fences`

### Task 15: bindings（原子绑定 + receipt 去重）

**Files:** Create `persistence/postgres/authority/bindings*.py`（蓝本：`bindings`、`bindings_api`、`bindings_lineage`、`bindings_resets`、`bindings_retry`）
**Proving suites:** `tests/contracts/authority/test_bindings_contract.py`、`test_bindings_api_contract.py`、`test_binding_history_contract.py`、`test_binding_lineage_contract.py`、`test_binding_moved_store_contract.py`、`test_handoff_settled_contract.py`、`test_pending_handoff_parity.py`、`test_reference_binding_parity.py`、`test_reference_handoff_parity.py`
**Notes:** receipted writes（无 capability 门、无条件运行）用 receipt digest 唯一约束 + `INSERT ... ON CONFLICT ... RETURNING` 重放已存结果，与域写同事务。declare `receipted_writes=True`。

- [ ] **Step 1-3:** 红→实现→绿。 **Step 4: Commit** — `feat(persistence): postgres bindings with receipted writes`

### Task 16: coordination（delegations / obligations / subagents / compression locks）

**Files:** Create `persistence/postgres/authority/coordination*.py`（蓝本：`coordination`、`coordination_delegations`、`coordination_obligations`、`coordination_subagents`、`mutation*`）
**Proving suites:** `tests/contracts/authority/test_coordination_contract.py`、`test_coordination.py`、`test_delegation_ledger_contract.py`、`test_delegation_prune_contract.py`、`test_delivery_ledger_contract.py`、`test_subagent_ledger_contract.py`、`test_mutation_commands_contract.py`、`test_rename_compressed_lineage_contract.py`、`test_delete_footprint_contract.py`、`test_caller_gap_authority_contract.py`

- [ ] **Step 1-3:** 红→实现→绿。 **Step 4: Commit** — `feat(persistence): postgres coordination ledgers`

### Task 17: routing

**Files:** Create `persistence/postgres/gateway/routing.py`
**Proving suites:** 在 `tests/contracts/gateway/` 里属于 routing 的套件（排除 hosted_room*）；如无独立 routing 契约，则由顶层/conversation 的 route-eligibility 契约覆盖（`test_reference_recent_route_eligibility.py`、`test_billing_route_contract.py`）
**Blueprint:** `_reference/gateway/routing.py`
**Note:** 实现前先 `ls tests/contracts/gateway/` 过滤出非 hosted_room 的套件，确定 routing 的证明套件集合。

- [ ] **Step 1-3:** 红→实现→绿。 **Step 4: Commit** — `feat(persistence): postgres routing repository`

### Task 18: maintenance（先验证是否常驻必需）

**Files:** Create `persistence/postgres/housekeeping/maintenance.py`（若判定必需）
**Proving suites:** `tests/contracts/housekeeping/test_maintenance_contract.py`、`test_maintenance.py`、`test_session_retention.py`、`test_prune_reclaim_estimate_contract.py`、`test_lineage_adoption.py`
**Blueprint:** `_reference/housekeeping/maintenance.py`

- [ ] **Step 1: 判定** — grep 常驻路径（gateway 启动/轮次/驱逐/压缩）是否调 `store.maintenance.*`。若只被已关闭功能触发，则缺席（capability 不受影响），跳过实现并在 spec §7.3 记录；否则实现。
- [ ] **Step 2-4（若实现）:** 红→实现→绿。 **Step 5: Commit** — `feat(persistence): postgres session maintenance`（或 `docs: record maintenance stays absent on postgres`）

---

## Phase 2 — 集成与验收

### Task 19: 全量已实现-repo 契约绿 + 能力账目

**Files:** 可能微调 `persistence/postgres/_backend.py` 的 capability 声明
**Proving suites:** 验收入口（Task 6）全集；特别是 `tests/contracts/core/test_contract_accounting.py`、`tests/contracts/authority/test_authority_spine.py`、`tests/contracts/core/test_awaitable_form_contract.py`

- [ ] **Step 1:** 跑验收入口全集（PG），逐个修到全绿；确认 `test_contract_accounting` 不报 `zero_exercised`（声明为 True 的能力都有通过用例）。
- [ ] **Step 2:** 确认被排除目录确实未收集、无缺席-repo AttributeError。
- [ ] **Step 3:** 跑 `python scripts/check` 与 `scripts/boundary_lint.py` 未新增越界。
- [ ] **Step 4: Commit** — `test(contracts): postgres backend passes the implemented-repo contract suites`

### Task 20: 单 pod 飞书对话续接验证

**Files:** Modify `deploy/internal/profiles/ops/config.yaml`（加 `persistence.provider: postgres`、`persistence.postgres.schema: hermes_ops`）；文档 `deploy/internal/README.md` 记录 PG 配置与 `.env` 键；新增配置键文档（`tests/ci/test_docs_drift.py`）
**Proving:** 手动/脚本化 E2E（真实 PG + gateway + 飞书或其 stub）

- [ ] **Step 1:** ops profile 切 PG，`.env` 注入 DSN，起 gateway，发起一次对话，确认消息落 PG。
- [ ] **Step 2:** 重启进程后 `/resume`（或新 pod 续接）续上会话；核对续接读的是 `sessions`/`system_prompts` 的快照与工具 pin、前缀未变（spec 反目标：不重建 system prompt）。
- [ ] **Step 3:** 跑 `tests/ci/test_docs_drift.py` 确认新配置键有文档。
- [ ] **Step 4: Commit** — `feat(deploy): ops profile runs on the postgres backend`

---

## 收尾

全部任务完成且验收入口全绿后，按 superpowers:finishing-a-development-branch 决定集成方式（本分支 `internal-plan-a` → 合入 internal 主线）。合并上游 `main` 后必重跑验收入口，发现上游新增表字段/协议方法并同步。
