# 01 — ACP v1 ↔ `ragents` 协议与资源映射契约

本文档定义 `ragents-acp` 在 ACP v1（`agent-client-protocol` 5.x `Agent.v1()` + `v1::schema`）与 `ragents` 控制面（`ragents-apiserver` / `ragents-client` / `ragents-protocol`）之间的映射契约。

---

## 1. 架构定位与安全边界

- **零 `ragents` 核心入侵**：`ragents-acp` 仅依赖 `ragents-client` 与 `ragents-protocol`，不修改 `ragents-apiserver` / `ragents-daemon` / `ragents-core` 源码。全部 MCP 相关代码（包括 `extensions/mcp_base` WASI WASM 扩展与宿主机 `stdio -> Streamable HTTP` 桥接器）均收敛在 `ragents-acp` 仓库内。
- **双传输形态**：
  - `ragents-acp stdio`：本地 IDE 子进程入口（所有日志输出至 `stderr`，严格保护 `stdout` JSON-RPC 帧纯净）。
  - `ragents-acp serve`：基于 `agent-client-protocol-http`（`AcpHttpServer`）提供 `/acp`（`POST` + SSE `GET` + WebSocket）与 `/health`；支持 `--gateway-token` HTTP Bearer 校验以及 per-connection ACP `authenticate`。
- **MCP 能力边界**：
  - `AgentCapabilities.mcp_capabilities` 声明 `http = true`、`sse = false`。
  - **Streamable HTTP**：会话传入 `McpServer::Http` 时，桥接层通过 `SessionMutSpec.extensions` 按会话启用并配置 `acp:mcp_base`（从标准 4 层静态仓库 `https://rikaaa0928.github.io/ragents-acp/collection.toml` 安装，`defaults.enabled = false`），由沙箱内 `mcp_base` 扩展通过 `wasi:http/outgoing-handler` 直连远端/环回 MCP 并受 `http_hosts` 权限策略管控（默认 `ask`，或通过 `--auto-allow-mcp-http` 预写入 `SessionMutSpec.permissions.http_hosts.allow`，仍受集群/节点 `http_hosts.deny` 硬约束）。
  - **Stdio 本地桥接**：仅在本地 `Pinned` 模式（`ragents-acp-aio` 或连接本机 `Pinned` 节点的 `ragents-acp`，受 `--mcp-stdio-policy` 控制）将 `McpServer::Stdio` 启动为受控子进程并暴露为带 per-session Bearer Token 的 `127.0.0.1:0` 环回 Streamable HTTP 端点。
  - **`Floating` 与旧式 `SSE` 拒绝**：`Floating` 远程调度模式拒绝 `McpServer::Stdio` 与环回 HTTP（`127.0.0.1` / `localhost` / `::1`）；旧式 `McpServer::Sse` 统一返回 `-32602 Invalid params`。

---

## 2. ACP v1 方法映射总表

| ACP v1 方法 | `ragents` 映射逻辑 | 错误/特殊边界 |
| :--- | :--- | :--- |
| `initialize` | 缓存 `ClientCapabilities` 与 `client_info`；通告 `load_session`、`image`/`embedded_context`、`session.{list,additional_directories,system_prompt,fork,archive,status,options,title,resume,close}` 与 `auth` | 无 |
| `authenticate` / `auth/status` / `logout` | 通过 `_meta.token` 校验 `GET /api/v1/cluster`，按连接独立保存 `Bearer` Token | `--require-auth` 且未认证时业务方法返回 `-32000 AuthRequired` |
| `session/options` | 聚合 `GET /api/v1/models`（及可选 `GET /api/v1/sessions/{id}`）返回初始 `SessionModeState` 与 `SessionConfigOption` | **只读无副作用**，不建房不发 `session/update` |
| `session/new` | `POST /api/v1/sessions`（`Pinned` 或 `Floating`，`additionalDirectories -> extra_tmp_dirs`，`systemPrompt(Append) -> mut_spec.system_prompt`，`mcpServers -> acp:mcp_base` 扩展覆盖，`annotations["acp.cwd"]` 与 `annotations["acp.root_session_id"]`） | 拒绝相对路径、`Override` 模式、重复 `configId`、旧式 `SSE` MCP 及 `Floating` 下的 `stdio`/环回 HTTP MCP（`-32602`） |
| `session/load` | `GET /api/v1/sessions/{id}` + `GET /api/v1/sessions/{id}/context?mode=full` 同步 `mcpServers` 扩展覆盖并按序重放历史为 `session/update`（`UserMessageChunk`/`AgentMessageChunk`/`AgentThoughtChunk`/`ToolCall`/`ToolCallUpdate`/`CompactionUpdate`） | 沿 `compaction.continued_in_session_id` 自动追踪到最新一代；不存在返回 `-32002` |
| `session/resume` | 同 `session/load` 状态恢复、`mcpServers` 同步与参数更新，**不重放历史** | 不存在返回 `-32002` |
| `session/list` | `GET /api/v1/sessions` 过滤 `SessionRole::Working` 与未闭环压缩链头，返回稳定根 ID（`acp.root_session_id` / 回溯压缩链首），按 `cwd` / `archived` 过滤与分页 | 压缩切换底层 `continued_session_id` 后对客户端 `sessionId` 保持恒定；非法 `archived` filter 返回 `-32602` |
| `session/fork` | 取源会话 `effective_context_item_count`，以 `SessionSourceKind::ForkedFrom`（`0..=count-1`）调用 `POST /api/v1/sessions` | 源会话空历史时 `sources=[]` |
| `session/archive` / `session/unarchive` | 归档前先取消连接内活跃轮次；`PATCH /api/v1/sessions/{id}` (`desired_phase = archived / open`) | 不存在返回 `-32002` |
| `session/close` | 取消活跃轮次并 `PATCH /api/v1/sessions/{id}` (`desired_phase = closed`)，清理连接会话槽位 | 不存在返回 `-32002` |
| `session/status` | 连接已挂接或远端 `active_activation_id.is_some()` 返回 `open`，否则返回 `saved` | 不存在返回 `-32002` |
| `session/set_title` | 校验去空截断（<=120 字符），`PATCH` `metadata.annotations["acp.title"]` 并推 `SessionInfoUpdate` | 空标题返回 `-32602` |
| `session/set_mode` | 仅支持单模式 `code`（校验会话存在并确认当前模式）；不支持 `plan` 等模式切换 | 非 `code` 模式返回 `-32602` |
| `session/set_config_option` | 热更新 `model`、`reasoning_effort`、`queue_mode`（`pending`/`realtime`）、`deny_on_ask`（布尔） | 推 `ConfigOptionUpdate` |
| `session/prompt` | 先拦截内置 `/` 斜杠命令；否则入队 `pending`/`realtime`，`cx.spawn` 后台泵送 `GET /api/v1/watch` SSE 事件直至终态 | `Compaction` 发生时无缝切换追踪至 `continued_session_id` |
| `session/cancel` | 立即触发本地 `cancel_token` 收口挂起 `session/request_permission`，并调用 `cancel_activation` | 原 `session/prompt` 以 `StopReason::Cancelled` 返回 |

---

## 3. 实时事件、工具 Diff 与权限审批映射

- **模型增量与推理**：`ModelTextDelta` → `AgentMessageChunk`；`ModelReasoningDelta` → `AgentThoughtChunk`。
- **工具调用与内联 Diff**：`TurnCompleted` 携带 `FunctionCall` 时首创 `ToolCall(InProgress)`（含完整标题、`ToolKind`、`ToolCallLocation`、`raw_input` 及 `write`/`edit` 内联 `ToolCallContent::Diff`），并按 `call_id` 去重保证 `ToolCall` 恒先于后续 `ToolCallUpdate`；若流中先收到 `ToolCallStarted` 则先发 `ToolCall(InProgress)`、再由 `TurnCompleted` 发送 `ToolCallUpdate` 补全参数与 Diff；`ToolCallFinished` → `ToolCallUpdate(Completed/Failed)`。
- **用量与可选能力门控**：`TurnCompleted.usage` 始终上报 `UsageUpdate`（保证 `totalTokens == inputTokens + outputTokens`），并在客户端通告对应 `ClientCapabilities` 时分别推送 `TokenUsage`、`CompactionUpdate`、`SubagentUpdate`（`SessionSpawned`）与 `Notice`（后台进程启停、`RealtimeMessagesDrained`、`ActivationRescheduled`）。
- **交互权限审批**：`PermissionRequested` 异步发起 `session/request_permission`；当 `extension_id == "permissions"` 时遵循安全守则**不提供 `allow_once`**，仅提供 `allow_activation` / `allow_session` / `allow_workspace` / `deny`；取消时自动回写 `Deny` 防止 Daemon 死等。

---

## 4. ACP Extension RPC（`_ragents/*`）

- `_ragents/cluster/get` → `GET /api/v1/cluster`
- `_ragents/nodes/list` → `GET /api/v1/nodes`
- `_ragents/models/list` / `_ragents/models/refresh` → `GET /api/v1/models` / `POST /api/v1/models/refresh`
- `_ragents/extensions/list` → `GET /api/v1/extensions`
- `_ragents/session/{get,context,queues,queues/withdraw,processes/list,processes/stop,history}` → 对应会话控制面与工作区历史检索 API
