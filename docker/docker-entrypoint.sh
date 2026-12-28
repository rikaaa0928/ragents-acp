#!/usr/bin/env bash
set -euo pipefail

log() {
  printf '[ragents-acp-suite] %s\n' "$*" >&2
}

is_true() {
  case "${1,,}" in
    1|true|yes|on) return 0 ;;
    *) return 1 ;;
  esac
}

resolve_config_file() {
  local explicit_var="$1"
  local filename="$2"
  local explicit_val="${!explicit_var:-}"
  if [ -n "$explicit_val" ]; then
    printf '%s\n' "$explicit_val"
    return 0
  fi
  if [ -n "${RAGENTS_CONFIG_DIR:-}" ] && [ -f "${RAGENTS_CONFIG_DIR}/${filename}" ]; then
    printf '%s\n' "${RAGENTS_CONFIG_DIR}/${filename}"
    return 0
  fi
  for candidate in \
    "/etc/ragents/${filename}" \
    "${XDG_CONFIG_HOME:-$HOME/.config}/ragents/${filename}" \
    "/etc/ragents-defaults/${filename}"
  do
    if [ -f "$candidate" ]; then
      printf '%s\n' "$candidate"
      return 0
    fi
  done
  log "ERROR: no configuration file found for ${filename}"
  return 1
}

export RAGENTS_APISERVER_BIND="${RAGENTS_APISERVER_BIND:-0.0.0.0:8080}"
export RAGENTS_DB="${RAGENTS_DB:-/var/lib/ragents/apiserver/apiserver.sqlite3}"
export RAGENTS_CHAT_LISTEN="${RAGENTS_CHAT_LISTEN:-0.0.0.0:8090}"
export RAGENTS_CHAT_DB="${RAGENTS_CHAT_DB:-/var/lib/ragents/chatroom/chatroom.sqlite}"
export RAGENTS_ACP_LISTEN="${RAGENTS_ACP_LISTEN:-0.0.0.0:8787}"
export RAGENTS_WORKER_BIN="${RAGENTS_WORKER_BIN:-/usr/local/bin/ragents-core-worker}"
export RAGENTS_EXTENSIONS_DIR="${RAGENTS_EXTENSIONS_DIR:-/var/lib/ragents/extensions}"

if [ -z "${RAGENTS_ALLOWED_WORKSPACE_DIRS:-}" ]; then
  DEFAULT_WS_DIRS="/tmp,/workspace,/workspaces,/var/lib/ragents/workspaces"
  case ",${DEFAULT_WS_DIRS}," in
    *",${PWD},"*) export RAGENTS_ALLOWED_WORKSPACE_DIRS="${DEFAULT_WS_DIRS}" ;;
    *) export RAGENTS_ALLOWED_WORKSPACE_DIRS="${DEFAULT_WS_DIRS},${PWD}" ;;
  esac
fi

mkdir -p \
  "$(dirname "$RAGENTS_DB")" \
  "$(dirname "$RAGENTS_CHAT_DB")" \
  "$RAGENTS_EXTENSIONS_DIR" \
  /var/lib/ragents/workspaces \
  /tmp/ragents/daemon-tmp \
  /workspace

CMD="${1:-serve}"
case "$CMD" in
  -*)
    MODE="serve"
    ;;
  serve|stdio|acp-only|apiserver|daemon|chat)
    MODE="$CMD"
    shift
    ;;
  ragents|ragents-core-worker|ragents-chat|ragents-acp|bash|sh)
    exec "$@"
    ;;
  *)
    exec "$@"
    ;;
esac

if [ "$MODE" = "apiserver" ]; then
  APISERVER_CFG="$(resolve_config_file RAGENTS_APISERVER_CONFIG apiserver.toml)"
  exec ragents apiserver --bind "$RAGENTS_APISERVER_BIND" --db "$RAGENTS_DB" --config "$APISERVER_CFG" "$@"
fi

if [ "$MODE" = "daemon" ]; then
  DAEMON_CFG="$(resolve_config_file RAGENTS_DAEMON_CONFIG daemon.toml)"
  DAEMON_ARGS=(daemon --config "$DAEMON_CFG")
  if [ -n "${RAGENTS_NODE_ID:-}" ]; then
    DAEMON_ARGS+=(--node-id "$RAGENTS_NODE_ID")
  fi
  exec ragents "${DAEMON_ARGS[@]}" "$@"
fi

if [ "$MODE" = "chat" ]; then
  CHAT_PORT="${RAGENTS_CHAT_LISTEN##*:}"
  CHAT_CALLBACK="${RAGENTS_CHAT_CALLBACK_URL:-http://127.0.0.1:${CHAT_PORT}}"
  exec ragents-chat \
    --listen "$RAGENTS_CHAT_LISTEN" \
    --callback-url "$CHAT_CALLBACK" \
    --db "$RAGENTS_CHAT_DB" \
    --ragents-url "${RAGENTS_SERVER_URL:-http://127.0.0.1:8080}" \
    "$@"
fi

if [ "$MODE" = "acp-only" ]; then
  exec ragents-acp serve "$@"
fi

# Full suite mode: `serve` (HTTP/SSE/WS) or `stdio` (JSON-RPC on stdout)
ENABLE_APISERVER="${RAGENTS_ENABLE_APISERVER:-true}"
ENABLE_DAEMON="${RAGENTS_ENABLE_DAEMON:-true}"
if [ "$MODE" = "stdio" ]; then
  ENABLE_CHAT="${RAGENTS_ENABLE_CHAT:-false}"
else
  ENABLE_CHAT="${RAGENTS_ENABLE_CHAT:-true}"
fi

API_PORT="${RAGENTS_APISERVER_BIND##*:}"
export RAGENTS_SERVER_URL="${RAGENTS_SERVER_URL:-http://127.0.0.1:${API_PORT}}"
export RAGENTS_ACP_MODE="${RAGENTS_ACP_MODE:-auto}"

AUTH_ARGS=()
if [ -n "${RAGENTS_AUTH_TOKEN:-}" ]; then
  AUTH_ARGS=(-H "Authorization: Bearer ${RAGENTS_AUTH_TOKEN}")
fi

PIDS=()
cleanup() {
  local rc=$?
  trap - EXIT INT TERM
  for pid in "${PIDS[@]}"; do
    if kill -0 "$pid" 2>/dev/null; then
      kill -TERM "$pid" 2>/dev/null || true
    fi
  done
  for pid in "${PIDS[@]}"; do
    wait "$pid" 2>/dev/null || true
  done
  exit "$rc"
}
trap cleanup EXIT INT TERM

if is_true "$ENABLE_APISERVER"; then
  APISERVER_CFG="$(resolve_config_file RAGENTS_APISERVER_CONFIG apiserver.toml)"
  log "Starting ragents-apiserver (bind=${RAGENTS_APISERVER_BIND}, config=${APISERVER_CFG})"
  ragents apiserver \
    --bind "$RAGENTS_APISERVER_BIND" \
    --db "$RAGENTS_DB" \
    --config "$APISERVER_CFG" \
    >&2 &
  PIDS+=("$!")

  READY=0
  for _ in $(seq 1 120); do
    if ! kill -0 "${PIDS[-1]}" 2>/dev/null; then
      log "ERROR: ragents-apiserver exited prematurely"
      exit 1
    fi
    HTTP_CODE="$(curl -s -o /dev/null -w '%{http_code}' "${AUTH_ARGS[@]}" "${RAGENTS_SERVER_URL%/}/api/v1/cluster" || true)"
    if [ "$HTTP_CODE" != "000" ]; then
      READY=1
      break
    fi
    sleep 0.25
  done
  if [ "$READY" -ne 1 ]; then
    log "ERROR: ragents-apiserver failed to become ready on ${RAGENTS_SERVER_URL}"
    exit 1
  fi
fi

if is_true "$ENABLE_DAEMON"; then
  DAEMON_CFG="$(resolve_config_file RAGENTS_DAEMON_CONFIG daemon.toml)"
  DAEMON_ARGS=(daemon --config "$DAEMON_CFG")
  if [ -n "${RAGENTS_NODE_ID:-}" ]; then
    DAEMON_ARGS+=(--node-id "$RAGENTS_NODE_ID")
  fi
  log "Starting ragents-daemon (config=${DAEMON_CFG})"
  ragents "${DAEMON_ARGS[@]}" >&2 &
  PIDS+=("$!")

  for _ in $(seq 1 40); do
    if ! kill -0 "${PIDS[-1]}" 2>/dev/null; then
      log "ERROR: ragents-daemon exited prematurely"
      exit 1
    fi
    if curl -sf "${AUTH_ARGS[@]}" "${RAGENTS_SERVER_URL%/}/api/v1/nodes" \
      | jq -e 'any(.[]; .status.phase == "ready")' >/dev/null 2>&1; then
      break
    fi
    sleep 0.25
  done
fi

if is_true "$ENABLE_CHAT"; then
  CHAT_PORT="${RAGENTS_CHAT_LISTEN##*:}"
  CHAT_CALLBACK="${RAGENTS_CHAT_CALLBACK_URL:-http://127.0.0.1:${CHAT_PORT}}"
  log "Starting ragents-chat (listen=${RAGENTS_CHAT_LISTEN}, callback=${CHAT_CALLBACK})"
  ragents-chat \
    --listen "$RAGENTS_CHAT_LISTEN" \
    --callback-url "$CHAT_CALLBACK" \
    --db "$RAGENTS_CHAT_DB" \
    --ragents-url "$RAGENTS_SERVER_URL" \
    >&2 &
  PIDS+=("$!")
fi

if [ "$MODE" = "stdio" ]; then
  log "Starting ragents-acp stdio (server=${RAGENTS_SERVER_URL}, mode=${RAGENTS_ACP_MODE})"
  set +e
  ragents-acp stdio "$@"
  EXIT_CODE=$?
  set -e
  exit "$EXIT_CODE"
fi

log "Starting ragents-acp serve (listen=${RAGENTS_ACP_LISTEN}, path=${RAGENTS_ACP_PATH:-/acp}, server=${RAGENTS_SERVER_URL}, mode=${RAGENTS_ACP_MODE})"
ragents-acp serve "$@" >&2 &
PIDS+=("$!")

set +e
wait -n "${PIDS[@]}"
EXIT_CODE=$?
set -e
log "A component exited (status=${EXIT_CODE}); shutting down suite"
exit "$EXIT_CODE"
