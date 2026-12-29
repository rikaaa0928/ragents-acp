# `ragents-acp` — ACP v1 (Agent Client Protocol) Gateway for `ragents`

`ragents-acp` 为 [ragents](https://github.com/rikaaa0928/ragents) 控制面提供完整的 **ACP v1（Agent Client Protocol）** 接入方案（基于 `agent-client-protocol` `5.x` `Agent.v1()` 与 `agent-client-protocol-http`），同时提供两种二进制形态：

- **`ragents-acp`**（轻量纯网关，仅依赖 `ragents-client` + `ragents-protocol`）：零修改直连已有 `ragents-apiserver` 集群；
- **`ragents-acp-aio`**（单文件 All-in-One CLI）：内置 `ragents-apiserver` + `ragents-daemon` + `core-worker`（通过 `internal-core-worker` 单二进制自举隔离执行）与 `ragents-acp`，启动即开箱提供完整 ACP 服务。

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
  - `session/list`（`cwd`、`archived` 过滤与游标分页，通过 `acp.root_session_id` 与压缩链回溯保持外部 `sessionId` 跨压缩恒定）
  - `session/fork`（映射 `SessionSourceKind::ForkedFrom`）
  - `session/archive` / `session/unarchive` / `session/close` / `session/status` / `session/set_title`
- **单模式、动态配置与斜杠命令**：
  - **Modes（`session/set_mode`）**：仅支持单一执行模式 `code`（标准沙箱执行模式，不支持 `plan` 等模式切换）。
  - **Config Options（`session/set_config_option`）**：动态读取 `/api/v1/models` 的 `model` 下拉选择、`reasoning_effort`（`low`/`medium`/`high`/`xhigh`）、`queue_mode`（`pending`/`realtime`）与 `deny_on_ask` 开关。
  - **Slash Commands（`available_commands_update`）**：`/help`、`/resume`、`/steer <msg>`、`/queues`、`/processes`、`/stop-process <id>`、`/nodes`、`/cluster`、`/model <id>`。
- **富流式输出、内联 Diff 与权限/取消联动**：
  - `AgentMessageChunk`、`AgentThoughtChunk`、工具分类（`Read`/`Edit`/`Execute`/`Fetch`/`Search`）、`ToolCallLocation` 及 `write`/`edit`（含多段 `edits[]`）内联 `Diff`；
  - 按客户端 `ClientCapabilities` 门控下发 `UsageUpdate`、`TokenUsage`、`CompactionUpdate`（并无缝切换追踪 `continued_in_session_id`）、`SubagentUpdate` 与 `Notice`；
  - 沙箱权限缺失异步桥接为 `session/request_permission`（显式 `permissions` 扩展禁用 `allow_once`）；`session/cancel` 立即解挂未决审批并取消远端激活。
- **ACP MCP 支持（标准 4 层扩展仓库 + `collection.toml` + 本地 `stdio` 桥接）**：
  - `AgentCapabilities.mcp_capabilities` 声明 `http = true`、`sse = false`；全部实现收敛在 `ragents-acp` 内（`extensions/mcp_base` WASI WASM 扩展 + 宿主机 `McpBridgeManager`），零侵入 `ragents` 核心。
  - **标准 Registry & Collection 分发**：本仓库通过 `.github/workflows/ext-publish.yml` 按标准 4 层静态仓库发布 `acp:mcp_base`（`https://rikaaa0928.github.io/ragents-acp/index.json`），并提供整合了 `default` 与 `acp` 两个仓库的集合文件 `https://rikaaa0928.github.io/ragents-acp/collection.toml`（源码位于 `extensions/collection.toml`）。`acp:mcp_base` 默认在集群级 `enabled = false`，仅当会话传入非空 `mcpServers` 时按会话启用。
  - **Streamable HTTP**：会话传入 `McpServer::Http` 时自动通过 `SessionMutSpec.extensions` 启用 `acp:mcp_base` 并直接注入模型工具（支持 `application/json`、`text/event-stream` SSE、`Mcp-Session-Id` 维护与 404 自动重建会话），所有请求经 `wasi:http` 受 `http_hosts` 权限沙箱管控。
  - **Stdio 本地桥接**：在 `ragents-acp-aio` 或连接本机 `Pinned` 节点的 `ragents-acp` 下，`McpServer::Stdio` 会由宿主机起子进程并自动转换为带 per-session Bearer Token 的 `127.0.0.1:0` 环回 Streamable HTTP 端点供 `acp:mcp_base` 调用。
  - **安全边界**：`Floating` 远端模式拒绝 `stdio` 与环回 HTTP（`-32602`），旧式 `McpServer::Sse` 返回 `-32602`。

---

## 2. 安装与构建

### 2.1 从 GitHub Release 下载预编译二进制

每个 `v*.*.*` Release 均提供以下开箱即用的静态归档包（含 `.sha256` 与 `SHA256SUMS.txt`）：

- **All-in-One 单文件 CLI（推荐本地直接启动 ACP）**：
  - Linux x86_64：`ragents-acp-aio-linux-x86_64-musl.tar.gz`
  - Linux ARM64：`ragents-acp-aio-linux-aarch64-musl.tar.gz`
  - macOS Apple Silicon：`ragents-acp-aio-darwin-aarch64.tar.gz`
- **轻量纯网关（连接已有集群）**：
  - Linux x86_64：`ragents-acp-linux-x86_64-musl.tar.gz`
  - Linux ARM64：`ragents-acp-linux-aarch64-musl.tar.gz`
  - macOS Apple Silicon：`ragents-acp-darwin-aarch64.tar.gz`

### 2.2 从源码构建

```bash
# 可选：单独构建仓库内置的 mcp_base WASI WASM 扩展（发布流程由 .github/workflows/ext-publish.yml 自动发布到 GitHub Release + gh-pages）
./scripts/build-extensions.sh

# 同时构建 ragents-acp 与单文件 All-in-One CLI ragents-acp-aio
cargo build --release

# 仅构建轻量网关版 ragents-acp（不内嵌 apiserver / daemon / wasmtime）
cargo build --release --no-default-features --bin ragents-acp

# 仅构建 All-in-One CLI ragents-acp-aio
cargo build --release --features embedded --bin ragents-acp-aio

# Linux 静态 musl 构建（x86_64 / aarch64，与 Release CI 一致）
cargo zigbuild --release --features embedded --target x86_64-unknown-linux-musl --bin ragents-acp-aio
```

---

## 3. 快速使用示例

### 3.1 单文件 All-in-One CLI（`ragents-acp-aio`，推荐本地直接起 ACP）

无需单独提前启动 `ragents apiserver` / `ragents daemon` / `ragents-core-worker`：

- **纯 UDS 内部通信（零 TCP 回退）**：内置 `apiserver` ↔ `daemon` ↔ ACP 桥接以及 `core-worker` 子进程沙箱通信**仅使用 Unix Domain Socket（UDS）**（支持 Linux 与 macOS），`stdio` 模式不监听任何本机 TCP 端口；
- **多实例自动数据与端口隔离**：
  - 按「启动工作区哈希 + `flock` 独占槽位」存放数据（`~/.local/share/ragents/aio/workspaces/<hash>/slot-0/`）：同目录单开重启自动延续 `slot-0` 会话历史；**同目录同时多开自动顺延占用 `slot-1` / `slot-2`…**，各自拥有独立 `db.sqlite3`、独立 `extensions/` 缓存与独立 `temp_root_dir`，零锁竞争、零租约互踩；
  - 共享只增种子池 `~/.local/share/ragents/aio/blobs/` 自动硬链接/复用已校验的核心 `.wasm` 文件（免重复联网拉取），同时各实例 GC 与 `index.json` 互相隔离；
  - `serve` 模式默认 `--listen 127.0.0.1:0` 自动分配空闲端口（也支持 `--listen <addr>` 固定或 `--uds <sock>` 纯 UDS 暴露网关），多开互不冲突，可通过 `ragents-acp-aio ps` 查看运行中实例与端点；
- **自动工作目录白名单**：启动时自动将当前工作目录（启动目录，含软链真实路径）、`--workdir` 与 `RAGENTS_ALLOWED_WORKSPACE_DIRS` 纳入节点工作区白名单；
- **默认在线 Collection 扩展集**：未显式配置 `[extensions]` 时，默认从 GitHub 拉取 `https://rikaaa0928.github.io/ragents-acp/collection.toml`（可通过 `RAGENTS_ACP_COLLECTION_URL` 覆盖），同步导入 `default` 与 `acp` 两个仓库并安装 8 个核心扩展（`shell`、`file_editor`、`image_viewer`、`agents_md`、`skills`、`compaction`、`session_history`、`permissions`）以及默认关闭的 `acp:mcp_base`。

#### Zed `settings.json` 单二进制直接启动：

```json
{
  "agent_servers": {
    "ragents-aio": {
      "command": "/path/to/ragents-acp-aio",
      "args": ["stdio"],
      "env": {
        "RAGENTS_BASE_URL": "https://api.openai.com/v1",
        "RAGENTS_API_KEY": "sk-your-key",
        "RAGENTS_MODEL": "gpt-4.1"
      }
    }
  }
}
```

#### 本地一键启动 All-in-One 网关 & 查看运行实例：

```bash
# 自动分配空闲端口（或传 --listen 127.0.0.1:8787 / --uds /tmp/acp.sock）
RAGENTS_BASE_URL="https://api.openai.com/v1" \
RAGENTS_API_KEY="sk-your-key" \
RAGENTS_MODEL="gpt-4.1" \
ragents-acp-aio serve

# 查看当前宿主机上所有独立运行的 ragents-acp-aio 实例与端口/UDS 端点
ragents-acp-aio ps
```

> 常用附加参数：`--ephemeral`（内存临时库）、`--instance-id <name>`（固定命名槽位）、`--state-dir <dir>`、`--db <path>`、`--extensions-dir <dir>`、`--apiserver-config <toml>`、`--daemon-config <toml>`、`--workdir <dir>`、`--no-default-extensions`。

### 3.2 轻量网关连接已有集群（`ragents-acp`）

#### 本地 IDE `stdio` 模式（以 Zed `settings.json` 为例）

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

### 3.3 远程 HTTP/SSE + WebSocket 网关（`ragents-acp serve`）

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
| `--mcp-extension-id <id>` | `RAGENTS_ACP_MCP_EXTENSION_ID` | `acp:mcp_base` | 为 ACP `mcpServers` 启用的扩展 ID |
| `--mcp-stdio-policy <policy>` | `RAGENTS_ACP_MCP_STDIO_POLICY` | `auto` | 客户端 `stdio` MCP 策略：`auto` / `bridge` / `ignore` / `reject` |
| `--auto-allow-mcp-http` | `RAGENTS_ACP_AUTO_ALLOW_MCP_HTTP` | `false` | 预放行会话 `mcpServers` 目标主机到 `http_hosts.allow`（免首调弹窗） |
| — | `RAGENTS_ACP_COLLECTION_URL` | `https://rikaaa0928.github.io/ragents-acp/collection.toml` | `ragents-acp-aio` 默认拉取的扩展 Collection URL（含 `default` + `acp`） |

### `serve` 专属参数

| 参数 | 环境变量 | 默认值 | 说明 |
| :--- | :--- | :--- | :--- |
| `--listen <addr>` | `RAGENTS_ACP_LISTEN` | `127.0.0.1:8787` | HTTP/SSE & WebSocket 监听地址 |
| `--path <path>` | `RAGENTS_ACP_PATH` | `/acp` | ACP 端点路径 |
| `--cors-origin <url>` | `RAGENTS_ACP_CORS_ORIGINS` | 无 | 允许的浏览器 CORS 来源（可重复，环境变量支持逗号分隔） |
| `--cors-allow-any` | `RAGENTS_ACP_CORS_ALLOW_ANY` | `false` | 允许任意浏览器 CORS 来源 |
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
