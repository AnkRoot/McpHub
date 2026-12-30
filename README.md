# McpHub

McpHub 让一个下游 MCP 客户端通过一个 `mcp` 工具搜索并调用本地配置的上游 MCP server。

你可以配置多个 MCP server，但下游客户端只需要接入 McpHub：先搜索 Tool Card，再调用选中的 server/tool。当前支持标准 MCP JSON、stdio 和 Streamable HTTP。

## 适用范围

McpHub 适合这些情况：

- 多个 Agent 或 MCP 客户端需要使用同一批本地 MCP server。
- 不希望把所有上游工具一次性暴露给下游客户端。
- 需要按 workspace 选择配置。
- 需要查看配置错误、metadata 状态、连接状态和最近诊断。
- 需要限制同时打开的 runtime 数量，并自动回收空闲 runtime。

## 安装

可执行文件的获取和安装渠道：`[待补充]`。

安装后，请确保 `mcphub` 位于下游 MCP 客户端可访问的 `PATH` 中。也可以直接使用本地已有的可执行文件，但当前仓库没有发布包或安装脚本说明。

## 配置上游 MCP server

默认配置文件是：

```text
${XDG_CONFIG_HOME:-~/.config}/mcp/mcp.json
```

最小示例：

```json
{
  "mcpServers": {
    "files": {
      "command": "mcp-server-fs",
      "args": ["--root", "${WORKSPACE_ROOT}"]
    },
    "docs": {
      "url": "http://127.0.0.1:3000/mcp",
      "headers": {
        "Authorization": "Bearer ${DOCS_TOKEN}"
      }
    }
  }
}
```

每个 server 必须提供且只能提供一个 `command` 或 `url`：

- `command` 使用 stdio。
- `url` 使用 Streamable HTTP。
- `transport` 只接受 `stdio` 或 `streamable-http`。
- 不支持 `sse` 或 `http` transport 别名。
- 可选字段为 `args`、`env`、`cwd`、`headers`、`disabled` 和 `transport`。

`${VAR}` 可以出现在 `command`、`args`、`env`、`cwd`、`url` 和 `headers` 的字符串值中。变量缺失时，该 server 会配置失败并出现在诊断中。`${WORKSPACE_ROOT}` 只有在 workspace 成功解析后才有值。

配置来源按以下顺序合并：

```text
默认 global mcp.json
        ↓
workspace 根目录 .mcp.json（仅在 --workspace-config auto 时加载）
        ↓
--config 指定的文件（按命令行顺序追加）
```

后面的来源会覆盖相同 server id 的前面来源。默认配置和 workspace 配置文件缺失时会跳过并报告诊断；显式 `--config` 文件缺失会报错。workspace 配置默认关闭。

## 接入下游 MCP 客户端

在下游客户端的 MCP 配置中注册 McpHub：

```json
{
  "mcpServers": {
    "mcphub": {
      "command": "mcphub",
      "args": ["serve"]
    }
  }
}
```

需要读取当前 workspace 根目录的 `.mcp.json` 时：

```json
{
  "mcpServers": {
    "mcphub": {
      "command": "mcphub",
      "args": ["serve", "--workspace-config", "auto"]
    }
  }
}
```

`serve` 使用当前 profile 的本地 daemon。daemon 不存在时会自动启动。

## 基本操作

### 搜索 Tool Card

```bash
mcphub search "file"
```

强制刷新候选 server 的 metadata 后搜索：

```bash
mcphub search "file" --refresh
```

### 调用上游工具

```bash
mcphub call files read_file --json '{"path":"README.md"}'
```

`--json` 必须是 JSON object。CLI 的 `call` 不接收 schema hash；通过下游 MCP 的 `mcp` 工具调用时，可以把 Tool Card 的 `schema_hash` 作为 `expected_schema_hash` 传回，拒绝使用过期 Tool Card。

### 刷新 metadata

```bash
mcphub refresh --server files
```

不带 `--server` 时，`refresh` 只刷新有限候选，不会扫描所有上游 server。

### 查看状态

```bash
mcphub status
mcphub status --json
```

`status` 默认输出人类可读内容；`--json` 输出结构化结果。`search`、`call` 和 `refresh` 始终输出 JSON。

### 手动管理 daemon

通常只需要运行 `serve`。需要自定义 runtime 数量或空闲时间时，可以手动启动 daemon：

```bash
# 终端一
mcphub daemon start --profile default --idle-ttl 600 --max-open-runtimes 16

# 终端二
mcphub daemon stop --profile default
```

已有 profile daemon 时再次执行 `daemon start` 会报错。要修改 pool 参数，请先停止原 daemon，再重新启动。

## 常用选项

| 选项 | 默认或范围 | 用途 |
| --- | --- | --- |
| `--profile <name>` / `MCPHUB_PROFILE` | `default` | 选择本地 daemon profile |
| `--config <path>` | 可重复 | 追加标准 MCP JSON；相对路径以启动目录解析 |
| `--workspace-config` | `off` 或 `auto` | 是否加载 workspace 根目录 `.mcp.json` |
| `--cwd <path>` | 无 | `search`、`call`、`refresh`、`status` 使用的 workspace/execution cwd；必须是存在的绝对路径或 file URI |
| `--search-limit <n>` | `12`，最大 `50` | 限制 `serve`/`search` 返回的 Tool Card 数 |
| `--inline-response-limit <size>` | `256KiB`，`512B`–`15MiB` | 限制 `serve`、`search`、`call`、`refresh` 的 inline 响应大小 |
| `--isolate` | `workspace` 或 `connection` | 设置 `serve` 的 runtime 共享范围 |
| `--idle-ttl <secs>` / `MCPHUB_IDLE_TTL` | `600` | daemon 回收空闲 runtime 的时间 |
| `--max-open-runtimes <n>` / `MCPHUB_MAX_OPEN_RUNTIMES` | `16` | daemon 同时打开 runtime 的上限 |

大小单位支持 `B`、`KB`、`KiB`、`MB`、`MiB`、`GB` 和 `GiB`。

## 结果和可观察状态

`status` 会显示 profile、workspace、配置来源、server、metadata、runtime、cache 和诊断信息。

常见结果：

- 上游工具返回 `isError=true` 时，结果会保留为上游工具结果。
- 连接、超时和响应超限会作为 McpHub 错误返回。
- 过大的结果返回 `oversized_response`。当前没有结果存储，也不能通过另一个操作读取超大结果。
- `search` 结果可能带 `partial` 和 diagnostics，表示部分 server 不可用或 metadata 不完整。
- 配置错误会包含 server 和来源路径，方便定位问题。

## 限制

- 上游 `command` 进程不会由 McpHub 提供 sandbox。
- 上游工具的审批由下游 MCP 客户端负责。
- 当前只支持 stdio 和 Streamable HTTP。
- 当前没有 OAuth 登录流程。
- HTTP redirect 不会自动跟随。
- 当前版本会在 Linux 上通过 `status` 报告 McpHub daemon、已连接的 `serve`/CLI 客户端和可追踪的 MCP 后代进程树的 RSS、设备可用内存、追踪进程数和资源状态；非 Linux 可能显示资源观测不可用。
- 当前版本在 Linux 设备可用内存接近安全余量时，会先回收空闲 runtime，再阻止新的 runtime 启动。Linux cgroup v2 可用时，也会把 cgroup 剩余内存纳入判断。非 Linux 当前只报告资源观测不可用，不会伪造预算数值。它不会强杀有在途调用的 runtime。
- 当前版本通过 `--max-open-runtimes`、`--idle-ttl` 和资源安全闸门限制 runtime 生命周期。受控本机验证显示，空闲 runtime 会按 TTL 回收，资源不足时会阻止新的不安全启动；这些结果绑定当前机器和 fixture，不能推导出所有设备上的 200MB 硬峰值保证。第三方 MCP 的实际内存由它自身决定。
- 当前没有后台 task、远程控制或结果存储操作。

## 排障

### `missing_env`

补齐配置字符串中引用的环境变量，然后重新执行 `status` 或 `search`。

### `command_not_found`

检查下游客户端启动环境中的 `PATH`、命令路径和可执行权限。

### `stale_tool_card`

重新执行 `search`，使用最新 Tool Card 的 server、tool 和 schema hash 再调用。

### `self_reference_server`

不要把下游客户端的 `mcphub serve` 注册项放进上游 `mcp.json`。

### HTTP transport 错误

确认 `url` 指向 Streamable HTTP endpoint，并且 `transport` 使用 `streamable-http`。SSE 和 `http` transport 别名不受支持。

### daemon 无法连接

确认调用方使用了相同的 profile，并检查本机运行环境是否支持 Unix domain socket。socket 通常位于：

```text
$XDG_RUNTIME_DIR/mcphub/<profile>.sock
```

当 `XDG_RUNTIME_DIR` 未设置或为空时，McpHub 使用：

```text
$XDG_CACHE_HOME/mcphub/run/<profile>.sock
```

或：

```text
~/.cache/mcphub/run/<profile>.sock
```

路径过长时会改用系统临时目录。

## 许可

MIT。
