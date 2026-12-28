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
- **安全边界（外部 MCP 说明）**：`ragents` 所有工具都在 `ragents-daemon` 的 WASM / OS 内核沙箱（`bwrap` / Seatbelt）中执行，因此 `AgentCapabilities.mcp_capabilities` 全为 `false`，非空 `mcpServers` 请求会明确返回 `-32602 Invalid params`。

---

## 2. 安装与构建

### 2.1 从源码构建

```bash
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

- **自动工作目录白名单**：启动时自动将当前工作目录（启动目录，含软链真实路径）、`--workdir` 与 `RAGENTS_ALLOWED_WORKSPACE_DIRS` 纳入节点工作区白名单；
- **轻量在线扩展方案**：未显式配置 `[extensions]` 时，自动注册官方在线仓库（`https://rikaaa0928.github.io/ragents/index.json`）与 8 个核心扩展（`shell`、`file_editor`、`image_viewer`、`agents_md`、`skills`、`compaction`、`session_history`、`permissions`），首次启动拉取并缓存在 `~/.config/ragents/extensions/`，后续可直接复用；
- **按项目隔离持久化**：未传 `--db` / `--ephemeral` 时，SQLite 自动保存在 XDG 数据目录 `~/.local/share/ragents/aio/<startup_hash>.sqlite3`，既保留会话历史又不会弄脏项目目录。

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

#### 本地一键启动 All-in-One HTTP/SSE + WebSocket 网关：

```bash
RAGENTS_BASE_URL="https://api.openai.com/v1" \
RAGENTS_API_KEY="sk-your-key" \
RAGENTS_MODEL="gpt-4.1" \
ragents-acp-aio serve --listen 127.0.0.1:8787
```

> 常用附加参数：`--ephemeral`（内存临时库）、`--db <path>`、`--apiserver-config <toml>`、`--daemon-config <toml>`、`--workdir <dir>`、`--no-default-extensions`。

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

## 5. Docker 一体化套件镜像使用教程（GHCR 多架构 `linux/amd64` & `linux/arm64`）

每个 `v*.*.*` Release 除提供静态二进制外，还会自动构建并推送基于 **`debian:trixie-slim`** 的多架构容器镜像至 **GitHub Container Registry (GHCR)**：

- `ghcr.io/rikaaa0928/ragents-acp-suite:latest`
- `ghcr.io/rikaaa0928/ragents-acp-suite:v0.2.1`（指定版本号）

单一镜像标签原生支持 **`linux/amd64`（x86_64）** 与 **`linux/arm64`（ARM64）**，`docker pull` / `docker run` 会自动匹配宿主机架构。镜像内打包了最新静态 `musl` 版 **`ragents`**、**`ragents-core-worker`**、**`ragents-chat`**、**`ragents-acp`**，预装 `bubblewrap`、`git`、`ripgrep`、`fd`、`jq`、`sqlite3`、`python3`、`uv`/`uvx`，并**内置完整离线 WASM 扩展仓库**（`shell`、`file_editor`、`image_viewer`、`agents_md`、`skills`、`compaction`、`session_history`、`permissions` 及 `chatroom:*`），无网环境也能秒级拉起。

### 5.1 直接从 GHCR 拉取镜像

```bash
docker pull ghcr.io/rikaaa0928/ragents-acp-suite:latest
# 或指定版本：
# docker pull ghcr.io/rikaaa0928/ragents-acp-suite:v0.2.1
# Podman 同理：podman pull ghcr.io/rikaaa0928/ragents-acp-suite:latest
```

### 5.2 环境变量一键启动全套组件（最简用法）

一条 `docker run` 会自动按顺序拉起 `ragents-apiserver`（`:8080`）→ `ragents-daemon` → `ragents-chat`（`:8090`）→ `ragents-acp serve`（`:8787`）：

```bash
docker run -d --name ragents-acp-suite \
  -p 8787:8787 \
  -p 8080:8080 \
  -p 8090:8090 \
  --cap-add SYS_ADMIN \
  --security-opt seccomp=unconfined \
  -e RAGENTS_BASE_URL="https://api.openai.com/v1" \
  -e RAGENTS_API_KEY="sk-your-key" \
  -e RAGENTS_MODEL="gpt-4.1" \
  -e RAGENTS_AUTH_TOKEN="cluster-secret-token" \
  -e RAGENTS_ACP_GATEWAY_TOKEN="acp-gateway-token" \
  -v "$PWD:/workspace" \
  -v ragents_suite_data:/var/lib/ragents \
  ghcr.io/rikaaa0928/ragents-acp-suite:latest
```

- 验证就绪：
  - ACP 健康检查：`curl -sf http://127.0.0.1:8787/health`（端点：`http://127.0.0.1:8787/acp` / `ws://127.0.0.1:8787/acp`）
  - 控制面节点状态：`curl -sf -H "Authorization: Bearer cluster-secret-token" http://127.0.0.1:8080/api/v1/nodes`
  - Chatroom Web UI：浏览器打开 `http://127.0.0.1:8090`（若不需要 Chatroom，传 `-e RAGENTS_ENABLE_CHAT=false` 即可）
- **关于 `bubblewrap` 权限参数**：推荐带上 `--cap-add SYS_ADMIN --security-opt seccomp=unconfined` 以启用 Linux `bwrap` OS 级命名空间沙箱（Podman 根外/rootless 可用 `--security-opt label=disable`）；在受限环境不传时，`ragents-daemon` 会自动降级为策略层 + 子进程沙箱，仍可正常运行。
- **关于工作目录绑定**：容器默认 `RAGENTS_ACP_MODE=auto`（检测到单 `Ready` 节点时自动采用 `Pinned` 绑定客户端传入的 `cwd`）。若从远端笔记本 IDE 连接且客户机路径不在容器内，可改为 `-e RAGENTS_ACP_MODE=floating`。

### 5.3 容器挂载路径与常用环境变量一览

#### 标准挂载目录

| 容器路径 | 用途 | 挂载示例 |
| :--- | :--- | :--- |
| `/workspace` | 默认工作目录（已在节点白名单内） | `-v "$PWD:/workspace"` |
| `/workspaces` | 多项目统一挂载父目录（已在白名单内） | `-v "$HOME/src:/workspaces"` |
| `/etc/ragents` | 自定义 `apiserver.toml` / `daemon.toml` 目录 | `-v "$PWD/config:/etc/ragents:ro"` |
| `/var/lib/ragents` | 持久化 SQLite（控制面 & 聊天室）与 WASM 缓存 | `-v ragents_data:/var/lib/ragents` |

> 若挂载了任意其他容器内工作区路径（如 `-v /my/repo:/repo`），可追加 `-e RAGENTS_ALLOWED_WORKSPACE_DIRS="/tmp,/workspace,/workspaces,/repo"`，或直接加 `-w /repo`（entrypoint 会自动将当前 `$PWD` 加入默认白名单）。
> 若挂载的 `/etc/ragents` 仅包含 `apiserver.toml` 或仅包含 `daemon.toml`，未挂载的另一份会自动回退使用镜像内置默认模板 `/etc/ragents-defaults/`。

#### 容器专属控制变量（其余 LLM / ACP 参数见第 4 节）

| 环境变量 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `RAGENTS_BASE_URL` | 无（也可写进 `apiserver.toml`） | OpenResponses 上游端点（支持逗号分隔多个 URL） |
| `RAGENTS_API_KEY` | 无 | 默认模型 API Key |
| `RAGENTS_MODEL` | 探测或 `apiserver.toml` 默认值 | 集群、ACP 与 Chatroom 默认模型 |
| `RAGENTS_SYSTEM_PROMPT` | 无 | 集群全局基线提示词 |
| `RAGENTS_AUTO_DISCOVER_MODELS` | `true` | 是否启动时请求 `/v1/models` 自动发现模型 |
| `RAGENTS_ENABLE_APISERVER` | `true` | 是否在容器内启动 `ragents apiserver` |
| `RAGENTS_ENABLE_DAEMON` | `true` | 是否在容器内启动 `ragents daemon` |
| `RAGENTS_ENABLE_CHAT` | `serve`: `true` / `stdio`: `false` | 是否启动 `ragents-chat` Web 服务 |
| `RAGENTS_APISERVER_BIND` | `0.0.0.0:8080` | 内置控制面监听地址 |
| `RAGENTS_CHAT_LISTEN` | `0.0.0.0:8090` | 内置 `ragents-chat` 监听地址 |
| `RAGENTS_CHAT_CALLBACK_URL` | `http://127.0.0.1:<port>` | `chatroom.wasm` 回调地址 |
| `RAGENTS_CHAT_AUTH_TOKEN` | 无 | Chatroom Web / API 访问令牌 |
| `RAGENTS_APISERVER_CONFIG` | 自动探测 `/etc/ragents/apiserver.toml` | 显式指定控制面 TOML 路径 |
| `RAGENTS_DAEMON_CONFIG` | 自动探测 `/etc/ragents/daemon.toml` | 显式指定节点 TOML 路径 |
| `RAGENTS_CONFIG_DIR` | 无 | 自定义配置目录（同时查找 `apiserver.toml` / `daemon.toml`） |
| `RAGENTS_ALLOWED_WORKSPACE_DIRS` | `/tmp,/workspace,/workspaces,/var/lib/ragents/workspaces` | 允许 Pinned 绑定的工作区父目录白名单 |

### 5.4 自定义多 Provider 配置目录挂载示例

准备 `./my-config/apiserver.toml`（无需写死 Key，引用环境变量即可）：

```toml
auto_discover_models = true
default_model = "gpt-4.1"

[[providers]]
name = "openai-main"
base_url = "https://api.openai.com/v1"
api_key_env = "OPENAI_API_KEY"

[[extensions.repositories]]
name = "default"
index_url = "file:///opt/ragents/registry/default/index.json"
enabled = true

[[extensions.install]]
id = "shell"
version = "latest"
enabled = true

[[extensions.install]]
id = "file_editor"
version = "latest"
enabled = true

[[extensions.install]]
id = "compaction"
version = "latest"
enabled = true
```

启动容器挂载该目录并注入对应密钥环境变量：

```bash
docker run -d --name ragents-acp-suite \
  -p 8787:8787 \
  -v "$PWD/my-config:/etc/ragents:ro" \
  -v "$PWD:/workspace" \
  -v ragents_data:/var/lib/ragents \
  -e OPENAI_API_KEY="sk-xxx" \
  ghcr.io/rikaaa0928/ragents-acp-suite:latest
```

### 5.5 常见运行子命令

- **IDE `stdio` 一体化模式**（在容器后台拉起 `apiserver` + `daemon`，日志全部走 `stderr`，`stdout` 保持纯 ACP JSON-RPC）：
  ```json
  {
    "agent_servers": {
      "ragents-docker": {
        "command": "docker",
        "args": [
          "run", "-i", "--rm",
          "-v", "/path/to/repo:/workspace",
          "-v", "ragents_stdio_data:/var/lib/ragents",
          "-e", "RAGENTS_BASE_URL=https://api.openai.com/v1",
          "-e", "RAGENTS_API_KEY=sk-xxx",
          "-e", "RAGENTS_MODEL=gpt-4.1",
          "ghcr.io/rikaaa0928/ragents-acp-suite:latest",
          "stdio"
        ]
      }
    }
  }
  ```
- **仅启动 `ragents-acp` 连接已有外部 `ragents-apiserver`**：
  ```bash
  docker run -d -p 8787:8787 \
    -e RAGENTS_SERVER_URL="http://external-apiserver:8080" \
    -e RAGENTS_AUTH_TOKEN="cluster-token" \
    ghcr.io/rikaaa0928/ragents-acp-suite:latest acp-only --mode floating
  ```
- **单组件调试/拆分部署**：支持直接传 `apiserver`、`daemon`、`chat` 或 `ragents ...` 子命令复用同一镜像。

### 5.6 本地自行构建镜像

```bash
# 直接基于源码构建当前架构镜像（自动拉取最新 ragents / ragents-chat 与离线 WASM 仓库）
docker build -t ragents-acp-suite:local .

# 多架构构建（amd64 + arm64）
docker buildx build --platform linux/amd64,linux/arm64 -t ragents-acp-suite:local .
```

---

## 6. 自定义扩展 RPC（`_ragents/*`）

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

## 7. 开发与测试

```bash
cargo fmt --all -- --check
cargo clippy --all-targets -- -D warnings
cargo test
```

> E2E 测试会自动按优先级查找 `file_editor` WASM：环境变量 `RAGENTS_FILE_EDITOR_WASM` → 本地兄弟目录 `../ragents/extensions/file_editor/...` → 锁定 SHA-256 的公开 Release 产物。
