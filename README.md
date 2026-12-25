# `ragents-acp` — ACP v1 (Agent Client Protocol) Gateway for `ragents`

`ragents-acp` 为 [ragents](https://github.com/rikaaa0928/ragents) 控制面提供完整的 **ACP v1（Agent Client Protocol）** 对外接口（基于 `agent-client-protocol` `5.x` `Agent.v1()` 与 `agent-client-protocol-http`），支持 **本地 IDE `stdio` 模式** 与 **远程 `HTTP/SSE + WebSocket` 网关模式**，零修改直接对接 `ragents-apiserver`。

---

## 核心特性

- **双传输形态**：
  - `ragents-acp stdio`：面向 Zed、JetBrains、Neovim 等支持 ACP 的客户端（全部日志强制走 `stderr`，`stdout` 保持纯 JSON-RPC）。
  - `ragents-acp serve`：暴露 `/acp`（`POST` 下行、SSE `GET` 上行、WebSocket 双向通道）与 `GET /health`，支持 `--cors-origin` 与 `--gateway-token` Bearer 鉴权。
- **完整 ACP v1 生命周期**：
  - `initialize` / `authenticate` / `auth/status` / `logout`
  - `session/new` / `session/load`（全量历史流式重放）/ `session/resume` / `session/list`（`cwd`、`archived` 过滤与游标分页）/ `session/options`
  - `session/fork`（映射 `SessionSource::ForkedFrom`）/ `session/archive` / `session/unarchive` / `session/close` / `session/status` / `session/set_title`
- **多模式、动态配置与斜杠命令**：
  - **Modes**（`session/set_mode`）：`code`（标准沙箱交互审批）、`plan`（只读规划，禁用写入与命令执行，切回自动恢复原有授权）、`unattended`（`deny_on_ask = true` 自动拒绝未授权操作）。
  - **Config Options**（`session/set_config_option`）：动态读取 `/api/v1/models` 的 `model` 下拉选择、`reasoning_effort`、`queue_mode`（`pending` / `realtime`）以及 `deny_on_ask` 开关。
  - **Slash Commands**（`available_commands_update`）：`/help`、`/resume`、`/steer <msg>`、`/queues`、`/processes`、`/stop-process <id>`、`/nodes`、`/cluster`、`/model <id>`。
- **富流式输出、内联 Diff 与双向权限审批**：
  - `AgentMessageChunk`、`AgentThoughtChunk`、工具分类（`Read` / `Edit` / `Execute` / `Fetch` / `Search`）、`ToolCallLocation` 及 `write` / `edit`（含多段 `edits[]`）内联 `Diff` 块；
  - 根据客户端协商能力自动推送 `UsageUpdate`、`TokenUsage`、`CompactionUpdate`（并无缝追踪 `continued_in_session_id`）、`SubagentUpdate` 与 `Notice`；
  - 沙箱权限缺失实时桥接为 ACP `session/request_permission`（显式 `permissions` 扩展遵循安全规范禁用 `allow_once`），`session/cancel` 立即解挂未决审批并取消远端激活。
- **ACP Extension Methods（`_ragents/*`）**：直接暴露集群、节点、模型刷新、队列撤回、后台进程及工作区历史检索 RPC，详见 [`docs/interfaces/01-acp-v1-mapping.md`](docs/interfaces/01-acp-v1-mapping.md)。

---

## 快速开始

### 1. 构建静态 `musl` Linux 二进制

```bash
# 本地或 CI 通过 zigbuild 构建静态 musl 二进制
cargo zigbuild --release --target x86_64-unknown-linux-musl --bin ragents-acp
```

### 2. 本地 IDE `stdio` 接入示例（如 Zed `settings.json`）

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

### 3. 远程 HTTP/SSE + WebSocket ACP 网关

```bash
ragents-acp serve \
  --listen 0.0.0.0:8787 \
  --server http://127.0.0.1:8080 \
  --mode floating \
  --gateway-token your-gateway-secret \
  --require-auth
```

---

## 运行测试

```bash
cargo fmt --all -- --check
cargo clippy --all-targets -- -D warnings
cargo test
```
