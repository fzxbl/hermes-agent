# 公司内部 Agent 服务（internal 分支）设计

日期：2026-11-29 · 分支：`internal` · 状态：待评审

## 1. 背景与目的

基于 hermes-agent 搭一个公司内部共用的 agent 服务，按服务提供能力（运维 agent、值班 agent 等）。员工通过飞书与 agent 对话，所有人共用同一套 runtime。runtime 要能在 pod 故障或迁移时不丢会话、不中断服务，并且每个用户的会话互相不可见，工具调用能追溯到具体员工。

Hermes 上游是单用户设计（`gateway/owner_identity.py:2`："Hermes is single-user"），隔离单位是 profile（一个 HERMES_HOME 目录），一个 profile 同一时刻只允许一个进程持有（`persistence/authority/runtime.py:533` 的 `begin_epoch`）。本设计在尽量少改 core、方便持续合并上游 `main` 的前提下，把它改造成多用户共享的服务。

## 2. 目标

1. **高可用**：主备部署，主 pod 故障或迁移时备 pod 接管，会话不丢。规模：约 200 人在用，峰值同时执行的对话轮数按 50 设计。
2. **会话存云端**：session、消息等持久化在远程数据库（阿里云 RDS PostgreSQL），任何 pod 都能续接。
3. **按人隔离**：每个员工只能看到、搜到、恢复自己的 session，群聊里也是每人一个 session。
4. **服务级 profile**：一个服务一个 profile（运维、值班……），配置统一；关闭记忆、用户画像、技能自动生成等个人化功能。
5. **每人一个沙盒**：沙盒在远程云上，按需创建，空闲后销毁。本期只留接口（见 §6.8）。
6. **身份透传**：飞书传入员工 `user_id`（非 open_id），agent 调用 MCP 工具时随调用透传，供 MCP 侧审计。
7. **热更新接口**：控制面（尚未建设）在 skill、MCP、system prompt 更新后手动触发，runtime 拉取新版本，从下一个新 session 起生效。

## 3. 非目标

- 审批：高危操作的审批由 MCP 服务自己做，runtime 不关心。
- 按人发放凭据：沙盒和 MCP 使用的凭据都是服务级的。
- 告警主动推送、值班排班通知。
- 多活（同一服务多个 pod 同时处理消息）。留作后续阶段，见 §8。
- 控制面本身的建设。

## 4. 反目标（做成这样就算失败）

- 任何途径（`/resume`、`/sessions`、`session_search` 工具、dashboard、API）能看到别人的会话。
- 热更新让正在进行的对话的 system prompt 或工具列表中途变化，破坏 prompt 缓存（上游 AGENTS.md 的硬约束）。
- `internal` 分支改动散落在上游频繁修改的文件里，导致每次合并 `main` 都要大量解冲突。
- 主备同时连飞书，导致同一条消息被处理两次或会话写冲突。

## 5. 方案选择

| 路线 | 做法 | 中断时间 | 容量 | 对上游的改动 |
|---|---|---|---|---|
| 1. 单副本 + 云盘 | StatefulSet 单副本，HERMES_HOME 挂 ESSD 云盘，pod 迁移时云盘跟着走 | 分钟级（k8s 重建 pod） | 单进程 | 几乎没有 |
| **2. 主备 + 远程库（选定）** | 新增 Postgres 持久化后端；同一服务一主一备，复用现有 epoch 接管机制 | 秒级 | 单进程（可按服务分摊到不同 pod） | 新增模块为主，core 只有少量补丁 |
| 3. 多活 | 在 2 的基础上去掉"一个 profile 一个进程"的假设，加分布式轮次锁、跨 pod 重建 agent 缓存 | 无 | 横向扩展 | 要改协调层，上游常改的文件，合并冲突多 |

选定路线 2。理由：满足可用性要求；改动大多是新增文件，合并上游成本低；Postgres 后端是路线 3 的前提，以后升级不白做。单进程能否撑住 200 并发是本期要实测的风险点（§7 里程碑 M4）。

## 6. 设计

### 6.1 部署形态

- 每个服务一个 profile，每个服务一个 k8s Deployment（2 副本，一主一备，见 §6.3）。不同服务的主 pod 由调度自然分散到不同节点，负载按服务分摊。
- 每个服务一个飞书应用（bot），通过 `gateway.profile_routes` 的 `bot_profile` 路由到对应 profile（`gateway/profile_routing.py`）。
- 所有 pod 连同一个 RDS PostgreSQL。
- profile 内容（config.yaml、SOUL.md、skills、mcp 配置）来自一个 git 仓库，以 profile distribution 形式安装（`hermes_cli/profile_distribution.py`），不在 pod 上手工维护。

### 6.2 Postgres 持久化后端

- 新增 `persistence/postgres/`，实现 `persistence/core/backend.py` 里的 `PersistenceBackend` / `PersistenceStore` 全部 repository 协议（sessions、messages、lineage、search、usage、admissions、runtime、bindings、coordination、routing、hosted_room*、worker_executions、maintenance、state_meta、profile_identity）。
- capability 声明 `remote=True`、`cross_process=True`，其余按实际实现如实声明（`persistence/core/capabilities.py`）。
- core 唯一改动：`persistence_assembly.py:44` 的 `_KNOWN_PROVIDERS` 加入 `postgres`，`_assemble` 增加该分支；`_state_db`、`storage_health` 里直接依赖 sqlite 的地方按 provider 分支（`persistence_assembly.py:182`、`:305`）。
- 选择方式沿用现有 `persistence.provider` 配置键；连接串作为密钥放 `.env`。
- 多个 profile 共用一个数据库：用 profile 标识做行级区分（schema 或列，实施者决定）。`ProfileScope` 目前以文件路径为键（`persistence/core/context.py:29`），保留路径形式，由后端映射到 profile 标识。
- **owner 判定与存活检测在后端内部用数据库租约实现**：sqlite 后端靠本机 PID 探活（`persistence/sqlite/_state/common.py:225`），跨主机无效。Postgres 后端用"holder + 心跳 + 过期时间"的租约行代替，`begin_epoch` 在旧 owner 租约未过期时拒绝，过期后允许接管。这部分在后端内部完成，不改 core 的协调逻辑。
- 正确性以 `tests/contracts/` 的后端契约测试为准：按 `tests/contracts/conftest.py` 的约定注册 `_postgres_backend.py`，全部通过才算完成。每次合并上游后重跑，用来发现上游新增的表字段或方法。
- 全文检索：sqlite 用 FTS，Postgres 用 `tsvector` 或 `pg_trgm`，需要支持中文（实施者选型）。

### 6.3 主备切换

- **选主放在 Hermes 进程外面（设计决定，原因如下）**。gateway 的 profile 所有权是 HERMES_HOME 里 `gateway.lock` 的本机 `flock`（`gateway/runtime_ownership.py`），先于 `begin_epoch` 获取（`gateway/session_authority.py:1549`）；启动时所有权冲突会让 gateway 以退出码 78 退出（`gateway/run_startup.py:1356-1452`）。gateway 没有"待命、不连飞书、定期重试"的模式，在里面加这种模式要改上游频繁修改的 `gateway/`。因此：
  - 每个 pod 里由一个很薄的启动包装进程用 k8s Lease 做选主。只有拿到 Lease 的 pod 才启动 `hermes gateway`；备 pod 只跑包装进程，等待 Lease。
  - 主 pod 丢失 Lease（续约失败）时，包装进程立即终止 gateway 进程，飞书长连接随之断开。
  - 每个 pod 的 HERMES_HOME 在 pod 本地，`gateway.lock` 不跨 pod 冲突。跨 pod 的写入安全靠 Postgres 后端里的 epoch fence 兜底：新主启动时 `begin_epoch` 拿到更大的 epoch，旧主万一还有残余写入会被拒绝。Postgres 后端的 `begin_epoch` 判断"旧 owner 是否还活着"用数据库租约（holder + 心跳 + 过期时间），不用 PID 探活。
- 飞书长连接只由主 pod 建立，避免两个 pod 都收消息。
- 接管目标（我的提议）：主 pod 故障后 30 秒内恢复服务，时间 = Lease 过期 + gateway 冷启动。实施者需要实测冷启动时间，据此定 Lease 时长；冷启动太慢时可以让备 pod 提前完成不连外部的那部分初始化。
- **接管时正在执行的那一轮（用户决定）**：不重放。那一轮已经写入库的消息和工具结果保留在会话里，标记为被中断；新主在该用户的飞书会话里发一条提示，说明服务切换、上一轮被中断。用户直接在同一会话里继续发消息，模型能看到中断前的历史和中断标记。实施者需要确认上游接管时对遗留轮次的处理（启动时的 admission 恢复、`settle_recovered_unattended`）能做到这一点，做不到则补齐。
- 接管后，内存里的 agent 缓存（`gateway/run_agent_cache.py`）为空，下一条消息从库里续接会话即可。session 行存有完整 system prompt 快照和工具 pin（`persistence/conversation/sessions.py:154`），续接后的前缀与原来一致，prompt 缓存不失效。实施者需验证续接路径确实用的是存储的快照而不是重新构建。
- k8s 侧：readiness 只在持有至少一个 profile 的 owner 时为真，或者主备都 ready、由 owner 机制决定谁干活（实施者决定）。

### 6.4 HERMES_HOME 下的本地文件状态

路线 2 同一时刻只有一个 pod 服务某个 profile，所以"可重建的本地状态"可以留在 pod 本地；"必须跨 pod 保留的状态"要么进库，要么关闭对应功能。

| 状态 | 处理 |
|---|---|
| state.db（会话等） | 由 Postgres 后端取代 |
| config.yaml、SOUL.md、skills、mcp 配置 | 来自 profile distribution，启动时从 git 拉取，只读 |
| memories（MEMORY.md / USER.md） | 关闭记忆功能，不再产生 |
| logs、cache、checkpoints | 留在本地（日志另外输出到 stdout 采集） |
| `runtime/active_sessions.json`、`gateway.pid`、`gateway_state.json`、`processes.json` | 本地即可，接管后重建 |
| cron `jobs.json` | 保留，仅管理员可用（用户决定；internal-service 插件按斜杠命令管理员名单拦截 `cronjob_manage`，后续上移到控制面）。状态在 pod 本地，主备切换会丢，后续迁入共享存储 |
| kanban、hosted rooms | 本期不用，关闭 |
| pairing（配对审批文件） | 不用配对，改用飞书侧的可见范围或 allowlist 控制谁能用 |
| `auth.json`、`.env` | 由 k8s Secret 注入 |

实施者需要逐项核对 `get_hermes_home()` 的调用点，确认没有遗漏的必须跨 pod 保留的状态。

### 6.5 用户隔离

- **会话键**：私聊天然按人（chat_id）；群聊保持默认 `group_sessions_per_user: true`；话题（thread）设置 `thread_sessions_per_user: true`（默认是 false，`gateway/config.py:719`）。
- **写入 owner**：创建 session 时把 `SessionSource.user_id`（飞书员工 user_id）写入 `sessions.user_id`。目前多数 `NewSession(...)` 调用没有传 `user_id`（如 `gateway/session_authority.py:306`），需要补上。
- **读取过滤**：所有列出、搜索、恢复会话的入口按当前发言人的 user_id 过滤：`/resume`、`/sessions` 等 slash 命令、`session_search` 工具、`search_messages`（`persistence/conversation/search.py:109` 目前没有用户过滤）。按 user_id 过滤的读接口建议加在 repository 协议上，由 sqlite 和 Postgres 后端各自实现。
- **开关**：上述读取过滤由新配置键 `sessions.isolate_by_user` 控制，默认 false（上游行为不变），服务 profile 设为 true。`/resume`、`/sessions` 现有的 owner 校验已经 fail closed，只补回归测试。
- **兜底**：服务 profile 默认不开放 `session_search` toolset；dashboard 和 api_server 不对外暴露。即便如此，上面的过滤也要做，防止以后打开时漏掉。
- 隔离必须有 E2E 测试：两个不同 user_id 在同一 profile 下各建会话，互相通过上述所有入口都看不到对方。

### 6.6 服务级 profile 配置

在服务 profile 的 config.yaml 里关闭个人化功能（键名见 `hermes_cli/config_defaults.py`）：

- `memory.memory_enabled: false`、`memory.user_profile_enabled: false`、`memory.nudge_interval: 0`
- `skills.creation_nudge_interval: 0`
- `auxiliary.background_review.enabled: false`
- `curator.enabled: false`
- `platform_toolsets.feishu` 里去掉 `memory`、`session_search`；`agent.disabled_toolsets` 兜底
- SOUL.md 关不掉（`gateway/session_execution.py:188`），写成该服务的人设即可

`skill_manage`（写技能）和 `skill_view`（读技能）在同一个 `skills` toolset 里（`toolsets.py:95-99`），没法只禁写入。方案：实施者先确认是否已有按单个工具禁用的配置；没有的话，用 `skills.write_approval: true` 并且不提供审批人，使写入永远停在待审批状态，或者给出一个最小补丁。选哪种由实施者决定，但要求是 agent 无法写入或修改技能。

### 6.7 飞书接入与身份

- 飞书已于 2026-11-24 移出 core（commit `cad3ea20c7`），成为官方插件 `NousResearch/hermes-official-plugins` 的 `feishu/`（catalog 固定 sha `5704038b05eb`）。不把飞书搬回 core。
- 流式卡片插件 `hermes-lark-streaming`（内部 fork：github.com/fzxbl/hermes-lark-streaming，本地 `/home/tchang/repos/hermes-lark-streaming`）继承官方飞书适配器。它目前写死 `from plugins.platforms.feishu import adapter`，这个模块在 `internal` 上已不存在。**处理方式（用户决定：复制源码）**：用脚本把官方插件 `feishu/` 目录按固定 sha 原样复制进 fork 的 `hermes_lark_streaming/_vendor/feishu/`，记录来源 sha，复制后不手改；fork 改为从包内导入，成为唯一注册 `feishu` 平台的插件。不安装官方 `feishu` 插件，服务 profile 要阻止飞书离开 core 时的自动安装迁移。官方插件更新时用同一脚本换 sha 重新同步。
- **员工 ID（用户决定：沿用现状）**：官方适配器 `_resolve_sender_profile` 已经优先把 `sender_id.user_id`（员工 ID）填进 `SessionSource.user_id`，拿不到时回退为 open_id，`user_id_alt` 为 union_id。本期不改这一行为。飞书应用需开通 `contact:user.employee_id:readonly` 权限，才能拿到员工 ID。
- 运行时，发言人身份已经由 `gateway/session_context.py` 的 ContextVar（`HERMES_SESSION_ACTOR_ID` 等）传到工具层，排队的后续消息由 `scoped_turn_actor` 重新绑定。

### 6.8 沙盒（本期只留接口）

- **沙盒就位前（用户决定）**：服务 profile 照常启用本地 `terminal`、`file`、`code_execution`，直接在 pod 上执行，M5 时迁到沙盒。已知风险：本地工具能读写共享 HERMES_HOME（其他员工的会话、`.env` 密钥、日志、配置、skills），按人隔离在 M5 前并不完整；详见 `deploy/internal/README.md`「已知风险」。

- 沙盒产品未定，用户倾向兼容 E2B 协议的服务。本期不实现具体后端。
- 接入方式确定为插件 `TerminalEnvironmentProvider`（`agent/terminal_env_provider.py:20`，文档 `website/docs/developer-guide/terminal-environment-plugin.md`），不改 core。文件工具会自动走同一个沙盒（`tools/file_tools.py:307`）。
- **按人而不是按 session 归属**：现在沙盒键是 `session:<session_key>`（`tools/terminal_tool.py:592`），同一个人的私聊和群聊会各有一个沙盒。provider 内部应以 `HERMES_SESSION_USER_ID` 作为沙盒标识，同一用户的多个会话共用一个沙盒。
- 空闲销毁沿用现有回收机制（`_cleanup_inactive_envs`，默认 300 秒，`tools/terminal_tool_lifecycle.py:151`），时长按服务需要调整。销毁后不保留文件，下次新建干净环境（我的默认，用户可改）。
- 沙盒以确定的名字或标签创建（如 `hermes-<service>-<user_id>`），主备切换后新 owner 能重新连上已有沙盒；另有按标签清理孤儿沙盒的兜底。
- 本期交付：provider 接口骨架、按用户取键的逻辑、配置项占位，以及一个本地 docker 或 fake 实现用于测试。

### 6.9 MCP 身份透传

- 在 `tools/mcp_tool_handlers.py:623` 的 `server.session.call_tool(...)` 调用里传 `meta=`（已安装的 MCP SDK 支持该参数），内容包括员工 user_id、session_id、服务名（profile）。键名约定（我的提议）：`hermes/user_id`、`hermes/session_id`、`hermes/service`。
- MCP 调用跑在独立的事件循环线程（`tools/mcp_tool.py:6`），ContextVar 不会自动传过去。必须在调用方线程读取身份，作为参数显式带进去（`tools/mcp_tool.py:480` 附近已有类似的 context 快照做法，可参考）。
- 由新配置键 `mcp.forward_caller_identity` 控制，默认 false（会把员工 ID 发给所有 MCP 服务，需显式开启），服务 profile 设为 true。
- 不把身份塞进工具参数：模型能看到并篡改参数，MCP 服务也可能拒绝未知参数。
- 没有发言人身份的调用（比如系统内部触发）用固定值标明来源，不留空。
- 审计记录由 MCP 侧完成。runtime 另外用 `post_tool_call` 插件钩子输出一条结构化日志（user_id、工具名、耗时、结果状态），方便对账（我的提议）。

### 6.10 热更新接口

- **原则（用户决定）**：更新从下一个新 session 起生效；进行中的 session 保持原有的 system prompt 和工具列表，不中途变化。选这个是因为它就是上游的行为，改动最小、最容易合并上游。不做"进行中会话立即切换"，也不靠重启 pod 来应用 prompt 类更新（重启后续接的仍是库里的 prompt 快照，起不到作用）。
- skill 正文（SKILL.md）由模型按需通过 `skill_view` 读取，更新后下一次读取即是新内容，这是现有行为，不需要额外处理。新增或删除 skill、SOUL.md、MCP 增删改则在新 session 生效。
- **空闲自动开新会话（新增功能）**：飞书私聊的会话可能持续数周，没有它，更新可能长期到不了某个用户。
  - 某个会话空闲（最后一条消息距今）超过 N 小时后，该用户的下一条消息自动开一个新 session（等同于 `/new`），并在回复里提示"已开启新会话"。旧会话保留在库里，用户仍可通过 `/resume` 找回。
  - N 作为 profile config.yaml 里的配置项（新增配置键，需随附文档，`tests/ci/test_docs_drift.py`），默认 12 小时，0 表示关闭。控制面通过更新 profile 配置来修改它。
  - 用户随时可以发 `/new` 手动开新会话。
  - 实施者先确认上游是否已有等价的空闲重置机制（本次调研没找到，`idle_compact_after_seconds` 只做压缩、不开新会话），有就复用。
- **机制**：
  1. 控制面把新版本推到 profile 的 git 仓库，并在一个 runtime 可读的位置登记该 profile 的"当前目标版本"（git sha）。登记位置（git ref、k8s ConfigMap 或数据库表）由实施者定。
  2. 控制面调用主 pod 的触发接口，参数为 profile 名和目标版本。runtime 拉取该版本，原子替换本地的 skills、SOUL.md、mcp 配置、config.yaml，记录当前版本号；同一版本重复触发是幂等的。
  3. MCP 服务连接按新配置更新，新 session 用新的工具列表。
  4. 备 pod 不运行 Hermes（§6.3），所以不接收触发。任何 pod 成为主之后，启动时先按登记的目标版本拉取 profile，再启动 gateway，保证接管后用的是最新版本。
- 接口形态（我的提议）：在 runtime 上暴露一个带鉴权的内部 HTTP 接口，如 `POST /internal/profiles/{name}/reload`；同时提供 `GET` 查看当前版本。是复用 `gateway/control_socket.py`、api_server，还是新开端口，由实施者决定。
- 实施者需要确认：
  - MCP 重连后，进行中 session 的工具 pin 是否保持不变；被移除的 MCP 服务在旧 session 里被调用时要给出明确错误，不能崩溃。
  - 上游在会话 resume 时会按当前配置重新推导 toolset 和 MCP（`gateway/session_policy_refresh.py`，文档说的是本地会话）。要确认主备切换后续接飞书会话时不会走这条路径把新配置带进旧会话；如果会，需要补丁让续接保持原有策略。
  - 上下文压缩会重建 system prompt（上游允许的唯一例外），这时旧会话会拿到新版 prompt。这是可以接受的，不需要阻止。

### 6.11 可观测性

- 日志输出到 stdout；健康检查和就绪检查接口；关键指标：当前 owner、在途轮次数、每轮耗时、LLM 和 MCP 错误率。具体实现由实施者决定。

## 7. 里程碑

- **M1 Postgres 后端**：通过全部后端契约测试；单 pod 上用 Postgres 跑通飞书对话。
- **M2 用户隔离与服务配置**：飞书插件 fork 传入 user_id；会话 owner 写入与各入口过滤；服务 profile 配置；隔离 E2E 测试。
- **M3 主备与热更新**：k8s Lease 选主包装进程、Postgres 后端租约式 owner、备 pod 接管、故障演练（kill 主 pod，验证 30 秒内恢复、会话续接、prompt 缓存命中）；热更新接口；空闲 12 小时自动开新会话。
- **M4 MCP 透传与容量**：MCP `_meta` 透传；压测：峰值 50 轮对话同时执行（按最坏情况全部落在同一个服务、同一个进程上），确认单进程能否撑住。撑不住时评估按服务拆分 pod 或启动路线 3。
- **M5 沙盒**：产品确定后实现 provider。

## 8. 后续：升级到多活（路线 3）

需要的额外工作：去掉"一个 profile 一个 owner"的限制；同一用户的消息在跨 pod 时串行（分布式轮次锁）；agent 缓存跨 pod 重建；本地文件状态全部进库。本期的 Postgres 后端和租约实现是它的基础。

## 9. 与上游的合并策略

- 改动尽量是新增：`persistence/postgres/`、飞书插件 fork、沙盒插件、审计日志插件。
- core 补丁限定在：`persistence_assembly.py` 的 provider 登记、session 创建时写入 user_id、会话读取入口的用户过滤、MCP `meta` 透传、热更新接口、空闲自动开新会话。每处补丁保持小而集中，配测试。
- 每次合并 `main` 后跑后端契约测试和隔离 E2E 测试。
- 选主包装进程在 Hermes 之外，不受上游合并影响。
- 飞书 fork 是长期维护成本：它内置官方 `feishu` 插件源码（固定 sha），官方更新时用同步脚本换 sha 重新复制；内部改动只写在 fork 自己的模块里，不改 vendored 文件，同步才不会冲突。

## 10. 留给实施者决定

- Postgres 表结构、profile 区分方式、中文全文检索方案。
- 租约 TTL、心跳间隔、备 pod 重试策略（满足 30 秒恢复目标）。
- 禁止写技能的具体手段（§6.6）。
- 热更新接口的承载位置和鉴权方式。
- 可观测性的具体实现。

## 11. 待定（需要用户后续确认）

- 沙盒产品和协议（倾向 E2B 兼容）。
- MCP `_meta` 键名是否需要和 MCP 服务方另行约定。
