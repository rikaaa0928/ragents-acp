# `ragents-acp` — ACP v1 (Agent Client Protocol) Gateway for `ragents`

`ragents-acp` 为 [ragents](https://github.com/rikaaa0928/ragents) 控制面提供完整的 **ACP v1（Agent Client Protocol）** 对外网关（基于 `agent-client-protocol` `5.x` `Agent.v1()` 与 `agent-client-protocol-http`），**零修改**直接对接 `ragents-apiserver`：

```text
IDE / HTTP / WebSocket Client
        │
        │  ACP v1 (stdio JSON-RPC  或  HTTP POST + SSE / WebSocket /acp)
        ▼
  ┌────────────┐   HTTP / SSE (RagentsClient)   ┌───────────────────┐   Tunnel   ┌────────────────┐
  │ ragents-acp│ ─────────────────────────────▶ │ ragents-apiserver │ ◀────────▶ │ ragents-daemon │
  └────────────┘                                └───────────────────┘            └────────────────┘
                                                                                  (bwrap + WASM)
```

---

## 1. 核心能力

- **双传输形态**：
  - `ragents-acp stdio`：面向 Zed、JetBrains、Neovim 等支持 ACP 的本地客户端（全部日志强制输出至 `stderr`，`stdout` 保持纯 JSON-RPC）。
  - `ragents-acp serve`：暴露 `/acp`（`POST` 下行、SSE `GET` 上行、WebSocket 双向通道）与 `GET /health`，支持 `--cors-origin` / `--cors-allow-any` 与 `--gateway-token` Bearer 鉴权。
- **连接认证（Per-Connection Isolation）**：
  - 支持 `initialize` 能力协商、`authenticate`（`methodId = "bearer-token"`，在 `_meta.token` 传入 `ragents-apiserver` Bearer Token 并实测 `GET /api/v1/cluster`）、`auth/status` 与 `logout`。
  - 启用 `--require-auth` 时，每个客户端连接隔离保存各自认证得到的 `RagentsClient`（无全局特权 Token 泄漏）。
- **完整 ACP v1 会话生命周期**：
  - `session/options`（建房前只读查询初始模式与配置项，无副作用）
  - `session/new`（支持 `auto` / `pinned` / `floating` 调度、`additionalDirectories -> extra_tmp_dirs` 与 `systemPrompt(Append)`）
  - `session/load`（全量 `effective_items` 历史重放）与 `session/resume`（无重放恢复）
  - `session/list`（`cwd`、`archived` 过滤与游标分页，自动沿压缩链追踪 `continued_in_session_id`）
  - `session/fork`（映射 `SessionSourceKind::ForkedFrom`）
  - `session/archive` / `session/unarchive` / `session/close` / `session/status` / `session/set_title`
- **多模式、动态配置与斜杠命令**：
  - **Modes（`session/set_mode`）**：
    - `code`：标准沙箱交互审批模式；
    - `plan`：只读规划模式，禁用 `file_write` 与 `command_work_dir`，并将原权限快照持久化到 `metadata.annotations["acp.base_permissions"]`，跨断线重连/`session/resume` 切回仍可完整恢复；
    - `unattended`：设置 `deny_on_ask = true`，自动拒绝未授权操作。
  - **Config Options（`session/set_config_option`）**：动态读取 `/api/v1/models` 的 `model` 下拉选择、`reasoning_effort`（`low`/`medium`/`high`/`xhigh`）、`queue_mode`（`pending`/`realtime`）与 `deny_on_ask` 开关。
  - **Slash Commands（`available_commands_update`）**：`/help`、`/resume`、`/steer <msg>`、`/queues`、`/processes`、`/stop-process <id>`、`/nodes`、`/cluster`、`/model <id>`。
- **富流式输出、内联 Diff 与权限/取消联动**：
  - `AgentMessageChunk`、`AgentThoughtChunk`、工具分类（`Read`/`Edit`/`Execute`/`Fetch`/`Search`）、`ToolCallLocation` 及 `write`/`edit`（含多段 `edits[]`）内联 `Diff`；
  - 按客户端 `ClientCapabilities` 门控下发 `UsageUpdate`、`TokenUsage`、`CompactionUpdate`（并无缝切换追踪 `continued_in_session_id`）、`SubagentUpdate` 与 `Notice`；
  - 沙箱权限缺失异步桥接为 `session/request_permission`（显式 `permissions` 扩展禁用 `allow_once`）；`session/cancel` 立即解挂未决审批并取消远端激活。
- **安全边界（外部 MCP 说明）**：`ragents` 所有工具都在 `ragents-daemon` 的 WASM / OS 内核沙箱（`bwrap` / Seatbelt）中执行，因此 `AgentCapabilities.mcp_capabilities` 全为 `false`，非空 `mcpServers` 请求会明确返回 `-32602 Invalid params`。

---

## 2. 安装与构建

### 2.1 从源码构建

```bash
# 调试/本机构建
cargo build --release --bin ragents-acp

# Linux 静态 musl 构建（x86_64 / aarch64，与 Release CI 一致）
cargo zigbuild --release --target x86_64-unknown-linux-musl --bin ragents-acp
```

---

## 3. 快速使用示例

### 3.1 本地 IDE `stdio` 模式（以 Zed `settings.json` 为例）

```json
{
  "agent_servers": {
    "ragents": {
      "command": "/path/to/ragents-acp",
      "args": [
        "stdio",
        "--server", "http://127.0.0.1:8080",
        "--mode", "auto"
      ],
      "env": {
        "RAGENTS_AUTH_TOKEN": "your-token-if-enabled"
      }
    }
  }
}
```

- `--mode auto`（`stdio` 默认）：当传入 `--node` 或集群当前恰有 1 个 `Ready` 节点时采用 `Pinned` 绑定客户端 `cwd`，否则自动回退为 `Floating`（也支持显式 `--mode pinned --node <id>` 或 `--mode floating`）。

### 3.2 远程 HTTP/SSE + WebSocket 网关

```bash
ragents-acp serve \
  --listen 0.0.0.0:8787 \
  --path /acp \
  --server http://127.0.0.1:8080 \
  --mode floating \
  --gateway-token your-gateway-secret \
  --require-auth
```

- **双层鉴权说明**：
  - `--gateway-token` 保护 HTTP/WS `/acp` 接入本身（请求需携带 `Authorization: Bearer <gateway-token>`；`GET /health` 与 `OPTIONS` 自动放行）。
  - `--require-auth` 要求连接建立后调用 ACP `authenticate`：
    ```json
    {
      "jsonrpc": "2.0",
      "id": 2,
      "method": "authenticate",
      "params": {
        "methodId": "bearer-token",
        "_meta": { "token": "your-ragents-apiserver-token" }
      }
    }
    ```

---

## 4. CLI 参数与环境变量

### 通用参数（`stdio` & `serve`）

| 参数 | 环境变量 | 默认值 | 说明 |
| :--- | :--- | :--- | :--- |
| `--server <url>` | `RAGENTS_SERVER_URL` | `http://127.0.0.1:8080` | `ragents-apiserver` 地址 |
| `--auth-token <token>` | `RAGENTS_AUTH_TOKEN` | 无 | 静态 `ragents-apiserver` Bearer Token |
| `--require-auth` | `RAGENTS_ACP_REQUIRE_AUTH` | `false` | 无静态 Token 时强制先执行 ACP `authenticate` |
| `--mode <strategy>` | `RAGENTS_ACP_MODE` | `stdio`: `auto` / `serve`: `floating` | 调度模式：`auto` / `pinned` / `floating` |
| `--node <node_id>` | `RAGENTS_NODE_ID` | 无 | `pinned` 模式目标节点 ID |
| `--node-selector <K=V>` | — | 无 | `floating` 模式节点标签过滤（可重复） |
| `--toleration <spec>` | — | 无 | `floating` 模式污点容忍（`key=val:Effect` 或 `key:Effect`，可重复） |
| `--model <model_id>` | `RAGENTS_MODEL` | 集群默认模型 | 新建会话默认模型覆盖 |
| `--queue-mode <mode>` | `RAGENTS_ACP_QUEUE_MODE` | `pending` | 提示词默认入队模式：`pending` / `realtime` |
| `--label <K=V>` | — | 无 | 附加到新建会话的 `metadata.labels`（可重复） |

### `serve` 专属参数

| 参数 | 环境变量 | 默认值 | 说明 |
| :--- | :--- | :--- | :--- |
| `--listen <addr>` | `RAGENTS_ACP_LISTEN` | `127.0.0.1:8787` | HTTP/SSE & WebSocket 监听地址 |
| `--path <path>` | `RAGENTS_ACP_PATH` | `/acp` | ACP 端点路径 |
| `--cors-origin <url>` | — | 无 | 允许的浏览器 CORS 来源（可重复） |
| `--cors-allow-any` | — | `false` | 允许任意浏览器 CORS 来源 |
| `--gateway-token <tok>` | `RAGENTS_ACP_GATEWAY_TOKEN` | 无 | 要求 `/acp` 请求携带 HTTP `Authorization: Bearer <tok>` |
| `--ws-max-message-bytes` | — | 库默认 | WebSocket 单消息最大字节数 |
| `--ws-max-frame-bytes` | — | 库默认 | WebSocket 单帧最大字节数 |

---

## 5. 自定义扩展 RPC（`_ragents/*`）

除标准 ACP v1 方法外，直接暴露以下 `ExtRequest` 方法（完整协议映射见 [`docs/interfaces/01-acp-v1-mapping.md`](docs/interfaces/01-acp-v1-mapping.md)）：

| 方法 | 参数示例 | 对应 `ragents-apiserver` 能力 |
| :--- | :--- | :--- |
| `_ragents/cluster/get` | `{}` | 获取四段式脱敏 `Cluster` 单例状态 |
| `_ragents/nodes/list` | `{}` | 列出节点健康状态与可用模型 |
| `_ragents/models/list` | `{}` | 列出集群可用模型目录 |
| `_ragents/models/refresh` | `{}` | 触发集群/节点模型目录刷新 |
| `_ragents/extensions/list` | `{}` | 列出集群公共扩展目录 |
| `_ragents/session/get` | `{"session_id": "..."}` | 获取会话四段式详情 |
| `_ragents/session/context` | `{"session_id": "...", "mode": "full"\|"view"}` | 获取会话上下文条目 |
| `_ragents/session/queues` | `{"session_id": "..."}` | 查看 `pending` / `realtime` 队列消息 |
| `_ragents/session/queues/withdraw` | `{"session_id": "...", "message_id": 12}` | 撤回未出队的队列消息 |
| `_ragents/session/processes/list` | `{"session_id": "..."}` | 列出会话托管后台进程 |
| `_ragents/session/processes/stop` | `{"session_id": "...", "process_id": "..."}` | 停止指定后台进程 |
| `_ragents/session/history` | `{"session_id": "...", "query": {...}}` | 跨工作区会话历史检索 |

---

## 6. 开发与测试

```bash
cargo fmt --all -- --check
cargo clippy --all-targets -- -D warnings
cargo test
```

> E2E 测试会自动按优先级查找 `file_editor` WASM：环境变量 `RAGENTS_FILE_EDITOR_WASM` → 本地兄弟目录 `../ragents/extensions/file_editor/...` → 锁定 SHA-256 的公开 Release 产物。
