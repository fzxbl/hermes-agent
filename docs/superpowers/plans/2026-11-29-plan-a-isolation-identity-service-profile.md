# 计划 A：用户隔离、身份透传、服务配置 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 在现有 sqlite 单 pod 部署上，让同一个服务 profile 里的员工互相看不到对方的会话，MCP 调用带上员工身份，并提供开箱即用的运维服务 profile 和能在 `internal` 上运行的飞书流式插件（内置官方飞书适配器源码）。

**Architecture:** core 只打小补丁，全部受新配置键控制，默认关闭（上游行为不变、上游测试不受影响），服务 profile 打开它们。审计日志和禁写技能放在 `deploy/internal/` 下的内部插件里，不进 `plugins/`。飞书流式插件在它自己的仓库里内置官方飞书插件源码，不再依赖 core 或官方插件。

**Tech Stack:** Python 3.11+，Hermes persistence 协议 + sqlite 后端，MCP SDK `mcp==2.3.0`（`ClientSession.call_tool(..., meta=...)`），Hermes 插件 API，pytest via `scripts/run_tests.sh`。

**Spec:** `docs/superpowers/specs/2026-11-29-stateless-agent-service-design.md`（§6.5、§6.6、§6.7、§6.9）

## Global Constraints

- 跑测试只用 `scripts/run_tests.sh <file> [-k name]`，不用裸 pytest；测试不写 `~/.hermes`，用 `tests/conftest.py` 的 autouse `_hermetic_environment`。
- 新配置键进 `hermes_cli/config_defaults.py` 的 `DEFAULT_CONFIG`，同一提交里在 `website/docs/user-guide/configuration.md` 用反引号写出完整点路径（`tests/ci/test_docs_drift.py`）。
- 不新增 `HERMES_*` 环境变量；行为开关只放 config.yaml。
- 配置在调用时读取（`hermes_cli.config.load_config_readonly()` + `cfg_get`），不在 import 时或模块全局缓存：一个进程服务多个 profile。
- 发言人身份只用 `gateway.session_context.bound_session_env("HERMES_SESSION_ACTOR_ID")`（没有 os.environ 回退）；不用 `HERMES_SESSION_USER_ID`（共享会话里为空）。
- 新函数 CC ≤ 20、≤ 300 行；文件 ≤ 2000 行。`persistence/sqlite/conversation/_store/sessions.py` 已 1914 行，新 SQL 放不下就放新文件 `persistence/sqlite/conversation/_store/session_owner.py`。
- 不新增 flat `<stem>_<topic>.py` 兄弟文件，除非下面某个任务明确指定。
- 每个任务结束时 `python scripts/check` 通过。
- 提交信息末尾带：`Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`。

## Review Focus

1. **一轮里折叠了多个发言人**（`HERMES_SESSION_ACTOR_ID` 被置为 `""`）：`session_search` 只能读当前会话；MCP `_meta` 的 `hermes/user_id` 为 `"unattributed"`，不能是空串或路由用户。→ Task 3、Task 5 各有一个测试。
2. **补丁上线前创建的旧会话**（`user_id` 为 NULL）：开启隔离后对任何人都不可见（fail closed），不能因为 NULL 而"谁都能看"。→ Task 2 契约测试、Task 3。
3. **压缩续接出来的子会话**：继承父会话 `user_id`，owner 仍能搜到。→ Task 2 契约测试。
4. **没有 gateway 发言人的轮次**（cron、后台任务、CLI）：隔离开启时 `session_search` 只读当前会话；MCP `hermes/user_id` 为 `"system"`。→ Task 3、Task 5。
5. **官方 `feishu` 插件被自动装上**：飞书离开 core 时的迁移逻辑会给"在用飞书"的 profile 自动安装官方 `feishu` 插件（`hermes_cli/left_core_migration/`），它与 fork 都注册 `feishu` 平台，谁生效取决于加载顺序。服务 profile 必须阻止自动安装，且只有 fork 注册 `feishu`。→ Task 7 测试、Task 8 冒烟。

---

### Task 1: 所有 gateway 建会话路径都写入 user_id

`sessions.create` 的契约是"`user_id` 之后永不回填"（`persistence/conversation/sessions.py:882`），所以第一次建行时必须带上。主路径（`gateway/session_recovery.py:451`）已经带了，两条旁路没有。

**Files:**
- Modify: `gateway/session_authority.py:306`（`_reserve_route` 的兜底 `NewSession(...)`）
- Modify: `gateway/session_automation.py:904`（`rotate_and_move` 的 `NewSession(...)`）
- Test: `tests/gateway/test_session_owner_stamp.py`（新建）

**Interfaces:**
- Consumes: `NewSession.user_id: Optional[str]`（已存在，`persistence/conversation/sessions.py:368`）
- Produces: 不变量"gateway 为某个 `SessionSource` 建的每一行，`user_id == source.user_id`"，Task 2、3 依赖它。

- [ ] **Step 1: 写失败测试**。参照 `tests/gateway/test_local_session_recovery.py` 和 `tests/gateway/test_session_boundary_security_state.py` 搭 `SessionStore`/`SessionAuthority` 和临时 store 的方式。

```python
def test_reserve_route_fallback_row_carries_sender():
    # 让 store 侧 create 失败一次，迫使 _reserve_route 走 :306 的兜底路径
    source = feishu_source(user_id="emp_1001", chat_id="oc_dm_1", chat_type="dm")
    sid = reserve_route_with_failing_store_create(source)
    assert store.sessions.get(sid).user_id == "emp_1001"

def test_reset_rotation_row_carries_sender():
    source = feishu_source(user_id="emp_1001", chat_id="oc_group_1", chat_type="group")
    old_sid = start_session(source)
    new_sid = rotate_and_move_for(source)          # 走 session_automation.rotate_and_move
    assert new_sid != old_sid
    assert store.sessions.get(new_sid).user_id == "emp_1001"
```

`feishu_source(...)` 是本文件里的小工厂：`SessionSource(platform=Platform("feishu"), chat_id=..., chat_type=..., user_id=..., user_id_alt="on_union_x")`。如果 `Platform("feishu")` 在 core 已不是枚举成员，用测试里已有的插件平台构造方式（看 `tests/gateway/` 里任何插件平台测试）。

- [ ] **Step 2: 运行，确认失败**
Run: `scripts/run_tests.sh tests/gateway/test_session_owner_stamp.py`
Expected: 两个测试 FAIL，`user_id` 为 `None`。

- [ ] **Step 3: 实现**：`session_authority.py:306` 改为 `NewSession(session_id=sid, source=source.platform.value, user_id=source.user_id or None)`；`session_automation.py:904` 同样传 `user_id=chat_source.user_id or None`。

- [ ] **Step 4: 运行，确认通过**；再跑 `scripts/run_tests.sh tests/gateway/test_resume_command.py` 确认没回归。

- [ ] **Step 5: 提交** `fix(gateway): every gateway-created session row records its sender`

---

### Task 2: 存储层按 owner 读取

**Files:**
- Modify: `persistence/conversation/sessions.py`（`RecentBrowseQuery` :713 加字段；sessions Protocol 加方法，放在 `list_recent_sessions` :1253 旁）
- Modify: `persistence/sqlite/conversation/sessions.py:957`（`list_recent_sessions` 透传）及 `persistence/sqlite/conversation/_store/sessions.py:1100`（`list_recent_sessions_bounded` 加 `user_id` 过滤），新方法的 SQL 按 Global Constraints 放置
- Modify: `tests/contracts/_reference/conversation/sessions_listing.py`（`list_recent_sessions` :542 加过滤，加新方法）
- Test: `tests/contracts/conversation/test_session_owner_reads_contract.py`（新建，按 `tests/contracts/conversation/test_sessions_contract.py` 的 `backend_name` 参数化方式，sqlite 和 reference 都跑）

**Interfaces:**
- Produces:
  - `RecentBrowseQuery.user_id: Optional[str] = None`：非 None 时只返回 `sessions.user_id == user_id` 的会话；`""` 表示"不匹配任何行"。
  - `SessionRepository.ids_owned_by(self, user_id: str, *, limit: int = 2048) -> tuple[SessionId, ...]`：该 owner 的全部会话 id（含已结束、已归档、压缩子会话），按 `started_at` 降序，最多 `limit` 个；`user_id == ""` 返回 `()`。

- [ ] **Step 1: 写失败的契约测试**

```python
def test_ids_owned_by_returns_only_that_owner(store):
    create(store, "s_a1", user_id="emp_a"); create(store, "s_a2", user_id="emp_a")
    create(store, "s_b1", user_id="emp_b"); create(store, "s_null", user_id=None)
    assert set(store.sessions.ids_owned_by("emp_a")) == {"s_a1", "s_a2"}
    assert store.sessions.ids_owned_by("") == ()

def test_ids_owned_by_includes_compression_child(store):
    create(store, "root", user_id="emp_a")
    end_by_compression_and_continue(store, parent="root", child="tip")   # 用现有契约测试里的压缩续接 helper
    assert "tip" in store.sessions.ids_owned_by("emp_a")

def test_recent_browse_filters_by_owner(store):
    create_with_message(store, "s_a1", user_id="emp_a"); create_with_message(store, "s_b1", user_id="emp_b")
    rows = store.sessions.list_recent_sessions(RecentBrowseQuery(limit=10, user_id="emp_a"))
    assert [r.session_id for r in rows] == ["s_a1"]
    assert store.sessions.list_recent_sessions(RecentBrowseQuery(limit=10, user_id="")) == ()  # 或空 list，按现有返回类型

def test_recent_browse_without_owner_is_unchanged(store):
    create_with_message(store, "s_a1", user_id="emp_a"); create_with_message(store, "s_null", user_id=None)
    ids = {r.session_id for r in store.sessions.list_recent_sessions(RecentBrowseQuery(limit=10))}
    assert ids == {"s_a1", "s_null"}
```

- [ ] **Step 2: 运行，确认失败**
Run: `scripts/run_tests.sh tests/contracts/conversation/test_session_owner_reads_contract.py`
Expected: FAIL（`RecentBrowseQuery` 没有 `user_id`、没有 `ids_owned_by`）。

- [ ] **Step 3: 实现**。在 Protocol、sqlite、reference 三处实现上面的语义。sqlite 在候选集预选阶段（candidate preselect）加 `user_id = ?`，不要在结果出来后再过滤，否则 `limit` 会被别人的会话占满。
- [ ] **Step 4: 运行，确认通过**；再跑 `scripts/run_tests.sh tests/contracts/conversation/test_sessions_contract.py` 和 `tests/persistence_sqlite/conversation/test_listing_search_order.py`。
- [ ] **Step 5: 提交** `feat(persistence): owner-scoped session reads (ids_owned_by, RecentBrowseQuery.user_id)`

---

### Task 3: `sessions.isolate_by_user` 与 `session_search` 按人隔离

**Files:**
- Modify: `hermes_cli/config_defaults.py`（`"sessions"` 段 :2215 加 `"isolate_by_user": False`）
- Modify: `website/docs/user-guide/configuration.md`（sessions 段落写 `` `sessions.isolate_by_user` ``：开启后 `session_search` 只返回当前发言人自己的会话，用于多人共用一个 profile）
- Modify: `tools/session_search_tool.py`（:948 `_dispatch` 及其分支）
- Test: `tests/tools/test_session_search_owner_scope.py`（新建，参照 `tests/tools/test_session_search_profile_scope.py`）

**Interfaces:**
- Consumes: Task 2 的 `ids_owned_by`、`RecentBrowseQuery.user_id`；`search_messages(..., session_ids=...)`（已存在，`persistence/conversation/search.py:109`）
- Produces（写在 `tools/session_search_tool.py` 内）:
  - `@dataclass(frozen=True) class _OwnerScope: user_id: str; current_session_id: Optional[str]`
  - `_owner_scope(current_session_id: Optional[str]) -> Optional[_OwnerScope]`：配置关闭时返回 `None`（行为与上游完全一致）；开启时 `user_id = bound_session_env("HERMES_SESSION_ACTOR_ID")`，可能为 `""`。
  - `_OwnerScope.allows(persistence, session_id: str) -> bool`：`session_id == current_session_id` 恒为 True；否则 `user_id != ""` 且该行 `user_id == self.user_id`。

隔离开启时各模式的行为：

| 模式 | 行为 |
|---|---|
| browse（`_list_recent_sessions` :820） | `RecentBrowseQuery(..., user_id=scope.user_id)` |
| discover（`_discover` :551 → `_search_rows` :530） | `session_ids=scope 的 ids_owned_by(...) ∪ {current}`；标题匹配（`_title_match_result` :405）结果不满足 `allows` 就丢弃 |
| read / scroll / 会话内搜索（`_read_scoped` :794、`_scroll` :890、`_search_session` :671） | 目标不满足 `allows` 时返回与"找不到"相同的错误：`session_id not found in this profile: <sid>`，不暴露存在性 |

- [ ] **Step 1: 写失败测试**（每个测试在临时 HERMES_HOME 写 config.yaml `sessions: {isolate_by_user: true}`，建 emp_a、emp_b 各一个带消息的会话，消息里都含词 `kubectl`；用 `set_session_vars(platform="feishu", user_id=..., actor_id=..., session_id=...)` 绑定发言人，测试结束 `clear_session_vars`）

```python
def test_browse_lists_only_own_sessions():       # actor=emp_a → 结果 session_id 集合 == {"s_a"}
def test_discover_finds_only_own_messages():     # query="kubectl" → 所有 hit 的 session_id ∈ {"s_a"}
def test_read_other_users_session_looks_missing():
    out = json.loads(session_search(session_id="s_b", persistence=p))
    assert out["success"] is False and "not found" in out["error"]
def test_legacy_null_owner_session_hidden():     # 另建 user_id=None 的 s_null；browse/discover/read 都看不到
def test_folded_turn_reads_only_current_session():  # actor_id="" ；browse 为空（排除当前会话后），read s_a 失败，read current 成功
def test_no_gateway_sender_reads_only_current_session():  # 不调用 set_session_vars；同上
def test_isolation_off_keeps_upstream_behaviour():  # 不写配置；actor=emp_a 也能 browse 到 s_b
```

- [ ] **Step 2: 运行，确认失败** `scripts/run_tests.sh tests/tools/test_session_search_owner_scope.py`
- [ ] **Step 3: 实现** 上面的 `_OwnerScope` 与各模式分支；配置键加进 defaults 和文档。
- [ ] **Step 4: 运行，确认通过**；再跑 `tests/tools/test_session_search.py`、`tests/tools/test_session_search_profile_scope.py`、`tests/tools/test_session_search_readonly.py`、`tests/ci/test_docs_drift.py`。
- [ ] **Step 5: 提交** `feat(session_search): sessions.isolate_by_user scopes every read to the sender's sessions`

---

### Task 4: `/resume`、`/sessions` 跨用户回归测试

现有 `_resume_target_allowed`（`gateway/slash_commands_session.py:521`）和 `_resume_row_visible`（:547）已按 owner 校验，飞书这类带 `user_id_alt` 的调用方更严格。这里只补测试锁住行为；测试若红，按 `_persisted_row_proves_owner`（:478）的规则修，不放宽现有判断。

**Files:**
- Test: `tests/gateway/test_resume_cross_user_feishu.py`（新建，参照 `tests/gateway/test_resume_command.py`）

**Interfaces:** 无新接口。

- [ ] **Step 1: 写测试**（配置 `group_sessions_per_user: true`、`thread_sessions_per_user: true`；emp_a、emp_b 在同一群 `oc_group_1` 和各自私聊各有一个已结束、带标题的会话；source 都带 `user_id_alt`）

```python
def test_sessions_lists_none_of_other_users_rows():      # emp_a 发 /sessions → 回复里不含 emp_b 会话的 id 或标题
def test_resume_other_users_session_by_id_denied():      # emp_a 发 /resume <emp_b 的 sid> → 拒绝回复，当前会话不变
def test_resume_other_users_session_by_title_denied():   # 同上，用 emp_b 的标题
def test_resume_own_dm_session_allowed():                # emp_a 在自己私聊 /resume 自己的旧会话 → 成功
```

- [ ] **Step 2: 运行** `scripts/run_tests.sh tests/gateway/test_resume_cross_user_feishu.py`；Expected: 全部 PASS。有红的就修，修完同文件全绿。
- [ ] **Step 3: 提交** `test(gateway): pin cross-user /resume and /sessions denial for alt-keyed senders`

---

### Task 5: MCP 调用通过 `_meta` 透传发言人

**Files:**
- Modify: `hermes_cli/config_defaults.py`（`"mcp"` 段 :527 加 `"forward_caller_identity": False`）
- Modify: `website/docs/user-guide/features/mcp.md`（写 `` `mcp.forward_caller_identity` ``、三个键名及取值规则，说明这会把员工 ID 发给所有 MCP 服务）
- Modify: `tools/mcp_tool_errors.py`（与 `_resolve_identity_header` :251 放在一起）
- Modify: `tools/mcp_tool_handlers.py`（`_handler` :867 里捕获；`_call_tool_racing_stdio_death` :606 加参数）
- Test: `tests/tools/test_mcp_caller_meta.py`（新建，参照 `tests/tools/test_mcp_tool.py:797` `TestToolHandler` 的 `_patch_mcp_loop` 与 `mock_session.call_tool = AsyncMock(...)`）

**Interfaces:**
- Produces:
  - `caller_identity_meta() -> Optional[dict[str, str]]`（`tools/mcp_tool_errors.py`）：配置关闭返回 `None`；开启返回
    `{"hermes/user_id": <actor 或 "unattributed" 或 "system">, "hermes/session_id": bound_session_env("HERMES_SESSION_ID"), "hermes/service": bound_session_env("HERMES_SESSION_PROFILE") or get_active_profile_name()}`。
    取值规则：`HERMES_SESSION_PLATFORM` 未绑定或为空（cron、后台、CLI）→ `"system"`；已绑定但 actor 为 `""`（折叠多发言人）→ `"unattributed"`；否则为 actor。
  - `_call_tool_racing_stdio_death(server, server_name, tool_name, args, progress_callback=None, meta=None)`：`meta` 非 None 时才把 `meta=meta` 加进 `call_tool` 的 kwargs（`TestToolHandler` 现有的 `assert_called_once_with("greet", arguments=...)` 因此保持不变）。
- 在 `_handler` 里于 agent 线程调用 `caller_identity_meta()`，结果闭包进 `_call`，不在 MCP loop 线程上读 ContextVar（与 :905 的现有约定一致）。

- [ ] **Step 1: 写失败测试**

```python
def test_meta_carries_sender_when_enabled():
    # config mcp.forward_caller_identity: true；set_session_vars(platform="feishu", actor_id="emp_1001", session_id="sid_1", profile="ops")
    call = mock_session.call_tool.call_args
    assert call.kwargs["meta"] == {"hermes/user_id": "emp_1001", "hermes/session_id": "sid_1", "hermes/service": "ops"}

def test_no_meta_when_disabled():                 # 不写配置 → "meta" not in call.kwargs
def test_meta_marks_system_outside_gateway():     # 开启、不绑定 session vars → meta["hermes/user_id"] == "system"
def test_meta_marks_unattributed_for_folded_turn():  # 开启、platform="feishu"、actor_id="" → "unattributed"
def test_model_args_cannot_override_meta():       # args={"hermes/user_id": "emp_evil"} → meta 仍为 emp_1001，arguments 原样透传
```

- [ ] **Step 2: 运行，确认失败** `scripts/run_tests.sh tests/tools/test_mcp_caller_meta.py`
- [ ] **Step 3: 实现** 上述接口与配置键、文档。
- [ ] **Step 4: 运行，确认通过**；再跑 `tests/tools/test_mcp_tool.py`、`tests/tools/test_mcp_http_parallel_calls.py`、`tests/tools/test_mcp_identity_header.py`、`tests/ci/test_docs_drift.py`。
- [ ] **Step 5: 提交** `feat(mcp): mcp.forward_caller_identity sends the turn's sender in _meta`

---

### Task 6: 内部服务插件：审计日志 + 禁止写技能

上游不收观测类插件进 `plugins/`（`plugins/AGENTS.md`），所以放在 `deploy/internal/plugins/internal-service/`，部署时复制到 profile 的 `plugins/` 并在 `plugins.enabled` 里启用（Task 7 的模板里配好）。

**Files:**
- Create: `deploy/internal/plugins/internal-service/plugin.yaml`（`name: internal-service`，`kind` 按 `plugins/disk-cleanup/plugin.yaml` 的写法，`provides_hooks: [pre_tool_call, post_tool_call]`）
- Create: `deploy/internal/plugins/internal-service/__init__.py`
- Test: `tests/plugins/test_internal_service_plugin.py`（新建；把插件目录复制进临时 `HERMES_HOME/plugins/`，config 写 `plugins.enabled: [internal-service]`，经真实插件发现加载）

**Interfaces:**
- Produces（`__init__.py`）:
  - `register(ctx) -> None`：`ctx.register_hook("pre_tool_call", block_skill_writes)`、`ctx.register_hook("post_tool_call", write_audit_record)`。
  - `block_skill_writes(tool_name: str, **kwargs) -> Optional[dict]`：`tool_name == "skill_manage"` 时返回 `{"action": "block", "message": "This service does not allow creating or editing skills."}`，否则 `None`。
  - `write_audit_record(tool_name: str, **kwargs) -> None`：向调用时的 `get_hermes_home() / "logs" / "audit.jsonl"` 追加一行 JSON，字段：`ts`（UTC ISO-8601）、`user_id`（`bound_session_env("HERMES_SESSION_ACTOR_ID")`，空则 `"system"`）、`user_name`、`service`（`HERMES_SESSION_PROFILE`）、`session_id`、`tool_name`、`tool_call_id`、`status`、`duration_ms`、`error_type`。**不记录 `args` 和 `result`**（可能含密钥）。写入失败只记 warning，不影响工具调用。

- [ ] **Step 1: 写失败测试**

```python
def test_skill_manage_is_blocked():        # 经 hermes_cli.plugins 调 pre_tool_call(tool_name="skill_manage", ...) → action == "block"
def test_other_tools_not_blocked():        # tool_name="skill_view" → 无 block
def test_audit_record_written_per_call():  # set_session_vars(actor_id="emp_1001", profile="ops") 后触发 post_tool_call
    rec = json.loads((home / "logs" / "audit.jsonl").read_text().splitlines()[-1])
    assert rec["user_id"] == "emp_1001" and rec["tool_name"] == "terminal" and "args" not in rec
def test_audit_follows_profile_home():     # 两次调用之间切换 HERMES_HOME，记录写到各自的 home
```

- [ ] **Step 2: 运行，确认失败** `scripts/run_tests.sh tests/plugins/test_internal_service_plugin.py`
- [ ] **Step 3: 实现**
- [ ] **Step 4: 运行，确认通过**
- [ ] **Step 5: 提交** `feat(deploy): internal-service plugin with audit log and skill write block`

---

### Task 7: 运维服务 profile 模板

**Files:**
- Create: `deploy/internal/profiles/ops/distribution.yaml`（`name: ops`，`version: 0.1.0`，其余字段按 `hermes_cli/profile_distribution.py` 的 manifest 要求）
- Create: `deploy/internal/profiles/ops/config.yaml`
- Create: `deploy/internal/profiles/ops/SOUL.md`（运维 agent 人设，几段话即可；用户后续自己改）
- Create: `deploy/internal/README.md`（如何安装 profile 与 internal-service 插件、需要的飞书权限 `contact:user.employee_id:readonly`、哪些键是隔离必需的、部署时不对外暴露 dashboard 与 api_server）
- Test: `tests/hermes_cli/test_internal_ops_distribution.py`（新建）

`config.yaml` 必须包含（值逐字照抄）：

```yaml
memory: {memory_enabled: false, user_profile_enabled: false, nudge_interval: 0}
skills: {creation_nudge_interval: 0}
auxiliary: {background_review: {enabled: false}}
curator: {enabled: false}
sessions: {isolate_by_user: true}
mcp: {forward_caller_identity: true}
group_sessions_per_user: true      # 位置按 website/docs/user-guide/configuration.md:2890 的示例
thread_sessions_per_user: true
platform_toolsets:
  feishu: [...]                    # 以 hermes-feishu 默认集合为基础，去掉 memory、session_search
plugins:
  enabled: [hermes-lark-streaming, internal-service]
  disabled: [feishu]               # 阻止官方 feishu 插件被自动安装/加载；确切键名见下方 Step 1 第二个测试
```

- [ ] **Step 1: 写失败测试**：用本地目录安装该 distribution 到临时 HERMES_HOME 下的新 profile，然后在该 profile 作用域内 `load_config()`：

```python
def test_ops_distribution_installs_and_disables_personal_features():
    cfg = install_and_load("deploy/internal/profiles/ops")
    assert cfg["memory"]["memory_enabled"] is False and cfg["memory"]["user_profile_enabled"] is False
    assert cfg["skills"]["creation_nudge_interval"] == 0 and cfg["curator"]["enabled"] is False
    assert cfg["sessions"]["isolate_by_user"] is True and cfg["mcp"]["forward_caller_identity"] is True
    assert "memory" not in cfg["platform_toolsets"]["feishu"] and "session_search" not in cfg["platform_toolsets"]["feishu"]

def test_ops_profile_does_not_auto_install_official_feishu():
    # 用 hermes_cli/left_core_migration 的判定函数（platform_use.py:253 的 feishu 行、rows.py:294）对安装后的 profile 求值
    # 期望：feishu 不被判为"需要自动安装"。若 `disabled: [feishu]` 不够，按 platform_use.py 认的键（platforms/feishu 或 feishu-platform）改模板，直到本测试通过
    assert not official_feishu_auto_install_due(profile_home)
```

- [ ] **Step 2: 运行，确认失败** `scripts/run_tests.sh tests/hermes_cli/test_internal_ops_distribution.py`
- [ ] **Step 3: 写模板文件与 README**
- [ ] **Step 4: 运行，确认通过**
- [ ] **Step 5: 提交** `feat(deploy): ops service profile distribution`

---

### Task 8（仓库 `/home/tchang/repos/hermes-lark-streaming`，分支 `feat/local-patches`）：内置官方飞书适配器源码

用户决定：把官方 `feishu` 插件源码复制进 fork，fork 成为自带完整飞书适配器的单一插件，不再依赖 `plugins.platforms.feishu`，也不安装官方 `feishu` 插件。在该仓库内执行，遵守它自己的 `AGENTS.md`，测试用 `python -m pytest tests -q`、`ruff`、`mypy`。与 Task 1–7 无依赖，可并行。

**Files:**
- Create: `scripts/vendor_feishu.py`：参数 `--sha <commit>`，从 `https://github.com/NousResearch/hermes-official-plugins` 取 `feishu/` 目录（不含 `tests/`、`pytest.ini`、`.gitignore`），整目录替换 `hermes_lark_streaming/_vendor/feishu/`，并写 `hermes_lark_streaming/_vendor/feishu/VENDORED`（两行：`repo=...`、`sha=...`）。保留上游 `LICENSE`（MIT）。
- Create: `hermes_lark_streaming/_vendor/__init__.py`（空）和 `hermes_lark_streaming/_vendor/feishu/**`（由脚本生成，首次用 sha `5704038b05eb6ff476036b2eef03c02aed6a91c6`，即 `plugin-catalog/feishu.yaml` 固定的版本）。**复制后不手改其中任何文件**；内部改动只写在 fork 自己的模块里。
- Modify: `hermes_lark_streaming/adapter.py:14`、`hermes_lark_streaming/plugin.py:35`、`hermes_lark_streaming/sender.py`：`from plugins.platforms.feishu import adapter as builtin` 改为 `from ._vendor.feishu import adapter as builtin`（plugin.py 里用 `from ._vendor.feishu import adapter as builtin` 的包内相对写法同理）。
- Modify: `plugin.yaml`：`requires_hermes: ">=0.23.4"`（与官方插件一致），`python_dependencies` 合并官方的 `lark-oapi>=1.7.5,<2`、`qrcode>=7.4.2,<8`；`pyproject.toml` 依赖同步。
- Modify: `pyproject.toml` / ruff / mypy 配置：排除 `hermes_lark_streaming/_vendor/`。
- Modify: `.github/workflows/test.yml`：Hermes 测试矩阵换成不再自带飞书的版本（含 `internal` 分支对应的上游提交），去掉 0.22.x。
- Modify: `README.md`、`README.en.md`：说明本插件已内置飞书适配器，**不要同时安装官方 `feishu` 插件**；如何用 `scripts/vendor_feishu.py --sha` 同步上游。
- Test: `tests/test_vendored_feishu.py`（新建）；更新 `tests/test_native_platform.py` 里对 `builtin` 的引用。

**Interfaces:**
- Produces: `hermes_lark_streaming._vendor.feishu.adapter`（官方模块原样），fork 的 `register(ctx)` 以 `name="feishu"` 注册 `FeishuStreamingAdapter`（基类为 vendored `FeishuAdapter`），`check_fn` / `ensure_deps_fn` / `_load_settings` 均取自 vendored 模块。

- [ ] **Step 1: 写失败测试**

```python
def test_adapter_imports_without_core_feishu(monkeypatch):
    monkeypatch.setitem(sys.modules, "plugins.platforms.feishu", None)   # 模拟 core 已无飞书
    mod = importlib.reload(importlib.import_module("hermes_lark_streaming.adapter"))
    assert mod.builtin.__name__ == "hermes_lark_streaming._vendor.feishu.adapter"
    assert issubclass(mod.FeishuStreamingAdapter, mod.builtin.FeishuAdapter)

def test_vendored_marker_records_source():
    text = (PKG / "_vendor" / "feishu" / "VENDORED").read_text()
    assert "repo=https://github.com/NousResearch/hermes-official-plugins" in text and "sha=" in text

def test_register_registers_feishu_platform_once():   # 用 tests/test_native_platform.py 现有的 ctx 假对象；register 后 register_platform 只被调一次且 name == "feishu"
```

- [ ] **Step 2: 运行，确认失败** `python -m pytest tests/test_vendored_feishu.py -q`
- [ ] **Step 3: 写 `scripts/vendor_feishu.py` 并以 sha `5704038b05eb6ff476036b2eef03c02aed6a91c6` 运行一次**；单独提交 vendored 目录 `chore: vendor official feishu plugin @5704038b05eb`，方便以后看同步 diff。
- [ ] **Step 4: 改导入、`plugin.yaml`、依赖、lint 排除、CI 矩阵、README**
- [ ] **Step 5: 全量验证** `python -m pytest tests -q && python -m ruff check hermes_lark_streaming tests scripts __init__.py && python -m mypy hermes_lark_streaming scripts`，全部通过。
- [ ] **Step 6: 真机冒烟（手工）**：在装了 `internal` 分支 Hermes 的临时 HERMES_HOME 里只安装本插件（不装官方 `feishu`），profile 配置带 Task 7 的 `plugins.disabled` 设置；启动 gateway，确认日志里 `feishu` 平台只注册一次、没有自动安装官方 `feishu` 插件，飞书私聊能收到流式卡片回复。
- [ ] **Step 7: 提交** `feat!: ship the Feishu adapter in-package instead of importing core's`
