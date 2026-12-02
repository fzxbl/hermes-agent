# 内部服务部署（deploy/internal）

公司内部飞书 agent 服务：每个服务（运维、值班等）是一个共享的 Hermes profile，由 profile distribution 安装。

## 目录

- `profiles/ops/`：运维服务 profile 模板（`distribution.yaml`、`config.yaml`、`SOUL.md`）
- `plugins/internal-service/`：内部服务插件（审计日志 `logs/audit.jsonl`，屏蔽 `skill_manage`，定时任务仅管理员可用）

## 安装

```bash
# 1. 安装 profile（本地目录；也可以用 git 地址）
hermes profile install deploy/internal/profiles/ops --name ops

# 2. 把 internal-service 插件放进该 profile 的用户插件目录
cp -r deploy/internal/plugins/internal-service ~/.hermes/profiles/ops/plugins/

# 3. 安装飞书平台插件 hermes-lark-streaming（内部 fork，独立仓库：
#    https://github.com/fzxbl/hermes-lark-streaming，装入该 profile 的 plugins 目录），
#    它自己注册 feishu 平台。不要安装官方 feishu 插件。
```

用户插件只有列在 `plugins.enabled` 里才会加载，模板已写入 `hermes-lark-streaming` 与 `internal-service`。

## 会话存储（Postgres）

ops profile 的会话存储走 Postgres，进程重启或换 pod 后读取已落库的 `sessions` / `system_prompts` 快照与工具 pin 续接对话，不重建 system prompt（保持提示缓存前缀不变）。

| 位置 | 键 | 作用 |
|---|---|---|
| `config.yaml` | `persistence.provider: postgres` | 选择 Postgres 后端（缺省为 `sqlite`） |
| `config.yaml` | `persistence.postgres.schema: hermes_ops` | 该 profile 独占的 schema；省略时为 `hermes_<profile 名>` |
| `.env`（密钥） | `HERMES_POSTGRES_DSN` | 连接串，如 `postgresql://user:password@host:5432/dbname`；缺失时启动即报错 |

DSN 含口令，只放 `.env`，不要写进 `config.yaml`。schema 在首次使用时自动创建并迁移。

## 飞书权限

飞书应用必须开通 `contact:user.employee_id:readonly`，用于取得发送者的工号，作为按用户隔离与 MCP 身份透传的依据。

## 隔离必需的配置键（`config.yaml`）

| 键 | 作用 |
|---|---|
| `sessions.isolate_by_user: true` | `session_search` 只检索当次发送者自己的会话；`/resume`、`/sessions` 不受此键控制，它们始终按会话来源/所有者校验 |
| `mcp.forward_caller_identity: true` | MCP 调用在 `_meta` 中带上当次发送者 |
| `group_sessions_per_user: true` | 群聊中每个发送者独立会话（顶层键，非 `gateway.` 下） |
| `thread_sessions_per_user: true` | 话题内每个参与者独立会话 |
| `memory.memory_enabled / user_profile_enabled: false` | 关闭跨用户共享的记忆 |
| `platform_toolsets.feishu` | 显式工具集，不含 `memory`、`session_search`、`connections`、`kanban` |
| `agent.disabled_toolsets` | 兜底：`memory`、`session_search`、`kanban`、`connections` 即使被加回 `platform_toolsets` 也不会出现 |
| `kanban.dispatch_in_gateway: false` | 网关不跑 kanban 调度（设计文档 §6.4：kanban 本期关闭） |
| `gateway.platforms.feishu.extra.allow_admin_from` / `group_allow_admin_from` | 私聊/群聊的斜杠命令管理员（工号）；同一份名单也决定谁能用定时任务 |
| `gateway.platforms.feishu.extra.user_allowed_commands` / `group_user_allowed_commands` | 普通员工只能用会话类命令：`new reset resume sessions title stop retry undo help whoami` |
| `plugins.disabled` 含 `platforms/feishu`、`feishu-platform` | 阻止 Feishu 迁移逻辑自动安装官方 feishu 插件（它只认这两个键，裸 `feishu` 不够） |

关于 `platform_toolsets.feishu`：`hermes-feishu` 已随 Feishu 移出核心，未配置时 feishu 平台只会解析到一个不存在的 `hermes-feishu`。模板因此写出网关默认工具集（与 telegram 等平台未配置时一致），去掉 `memory`、`session_search` 与 `connections`（`connections` 的托管账号是 profile 级的，会在员工之间共享，且安装路径会把 MCP server 写进共享的 `mcp_servers`）；需要裁剪（如 `browser`、`tts`、`computer_use`）直接改这个列表。

另外 `skills.creation_nudge_interval: 0`、`auxiliary.background_review.enabled: false`、`curator.enabled: false` 关闭自动创建/整理技能；`internal-service` 插件同时硬性拦截 `skill_manage`。

## 上线前必填：管理员工号

模板里的 `allow_admin_from`、`group_allow_admin_from` 是占位符 `<运维管理员工号>`，上线前**必须**换成真实的运维管理员工号（与飞书 `employee_id` 一致）。没有管理员名单时网关不做斜杠命令分级，任何员工都能执行 `/approvals off`（改整个 profile 的审批模式）、`/restart`、`/update`、`/reload-mcp`、`/yolo` 等；占位符保留不改则没有任何人是管理员。

## 定时任务仅管理员可用

定时任务仅管理员可用（插件拦截 + 斜杠命令白名单），后续上移到控制面：

- `cronjob` 工具集（工具 `cronjob_manage`）保留在工具集里（工具集按平台而非按用户，每个会话的工具列表必须一致，否则破坏提示缓存）；`internal-service` 插件在 `pre_tool_call` 里按当次发送者拦截：发送者不在上面的管理员名单里（含多人合并的轮次、没有名单的情况）一律拒绝。名单就是斜杠命令那一份，只维护一处。
- 不经过网关的上下文（本机 CLI、cron 调度器自身执行任务）没有绑定平台，视为运维操作，放行。
- `/cron` 不在 `user_allowed_commands` 里，普通员工也无法通过斜杠命令管理定时任务。
- `cronjob_manage` 会让管理员看到该 profile 下的所有定时任务（不按创建者过滤）。

## internal-service 插件

- 审计：每次工具调用（含被拦截的调用，`status: "blocked"`）追加一行 JSON 到 `logs/audit.jsonl`（文件 0600，插件新建的 `logs/` 为 0700），记录 `user_id`、`user_name`、`service`、`session_id`、工具名、状态与耗时，不记录参数和结果。身份规则与 MCP `_meta` 相同（`gateway.session_context.turn_caller_identity`）：非网关上下文为 `system`，多人合并的轮次为 `unattributed`。
- 日志采集：同一行 JSON 也以 INFO 级别写到 logger `<插件模块>.audit`。网关默认只把日志写进文件（`logs/agent.log`），要让容器日志采集拿到审计记录，用 `hermes gateway run -v` 启动（INFO 输出到 stderr）。pod 本地的 `audit.jsonl` 保留作为备份。
- 升级注意：插件导入了 `gateway.session_context`、`gateway.config_loader`、`gateway.slash_access`，它们不在公开的插件 API（`hermes_cli/data/plugin_api.json`）里。导入失败时加载器会跳过整个插件，`skill_manage` 与定时任务的拦截随之**失效（放行）**。每次 rebase/升级 Hermes 后必须运行 `scripts/run_tests.sh tests/plugins/test_internal_service_plugin.py`。

## 已知风险（M5 沙箱前接受）

- **本地 `terminal`、`file`、`code_execution` 跑在 pod 上**，能读写共享的 HERMES_HOME：`state.db`（所有员工的会话）、`.env`（飞书应用密钥、LLM key）、`logs/`（`agent.log` 记录每条用户消息的前 80 个字符）、`config.yaml`（可关掉按用户隔离）和 `skills/`（绕过 `skill_manage` 拦截），也能直接运行 `hermes cron` 绕过定时任务的管理员限制。在 M5 每用户沙箱落地之前，按用户隔离并不完整；这些工具之后会迁入沙箱。
- **定时任务状态是 pod 本地的 `cron/jobs.json`**：故障切换时丢失，直到迁入共享存储。

## 同机不要运行未隔离的 profile

隔离读取的是**调用方** profile 的配置。同一台主机上如果另跑一个未开启 `sessions.isolate_by_user` 的 profile（例如 default），它的 `session_search profile=ops` 能读到 ops 的全部会话。服务主机上只运行开启了隔离的服务 profile。

## 不要对外暴露

本部署不得启用或对外暴露 dashboard 与 api_server：二者不经过飞书的发送者身份，无法套用上述按用户隔离。
