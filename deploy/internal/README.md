# 内部服务部署（deploy/internal）

公司内部飞书 agent 服务：每个服务（运维、值班等）是一个共享的 Hermes profile，由 profile distribution 安装。

## 目录

- `profiles/ops/`：运维服务 profile 模板（`distribution.yaml`、`config.yaml`、`SOUL.md`）
- `plugins/internal-service/`：内部服务插件（审计日志 `logs/audit.jsonl`，并屏蔽 `skill_manage`）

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

## 飞书权限

飞书应用必须开通 `contact:user.employee_id:readonly`，用于取得发送者的工号，作为按用户隔离与 MCP 身份透传的依据。

## 隔离必需的配置键（`config.yaml`）

| 键 | 作用 |
|---|---|
| `sessions.isolate_by_user: true` | 会话检索、`/resume`、`/sessions` 按用户隔离 |
| `mcp.forward_caller_identity: true` | MCP 调用在 `_meta` 中带上当次发送者 |
| `group_sessions_per_user: true` | 群聊中每个发送者独立会话（顶层键，非 `gateway.` 下） |
| `thread_sessions_per_user: true` | 话题内每个参与者独立会话 |
| `memory.memory_enabled / user_profile_enabled: false` | 关闭跨用户共享的记忆 |
| `platform_toolsets.feishu` | 显式工具集，不含 `memory`、`session_search` |
| `plugins.disabled` 含 `platforms/feishu`、`feishu-platform` | 阻止 Feishu 迁移逻辑自动安装官方 feishu 插件（它只认这两个键，裸 `feishu` 不够） |

关于 `platform_toolsets.feishu`：`hermes-feishu` 已随 Feishu 移出核心，未配置时 feishu 平台只会解析到一个不存在的 `hermes-feishu`。模板因此写出网关默认工具集（与 telegram 等平台未配置时一致），去掉 `memory` 与 `session_search`；需要裁剪（如 `browser`、`tts`、`computer_use`）直接改这个列表。

本部署不使用 cron：模板的工具集不含 `cronjob`，因为定时任务状态存放在 pod 本地的 `jobs.json`（设计文档 §6.4：cron、kanban、hosted rooms 本期关闭）。

另外 `skills.creation_nudge_interval: 0`、`auxiliary.background_review.enabled: false`、`curator.enabled: false` 关闭自动创建/整理技能；`internal-service` 插件同时硬性拦截 `skill_manage`。

## 不要对外暴露

本部署不得启用或对外暴露 dashboard 与 api_server：二者不经过飞书的发送者身份，无法套用上述按用户隔离。
