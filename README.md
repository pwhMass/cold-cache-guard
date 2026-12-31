# Cold Cache Guard & Hot Pre-Compactor (`cold-cache-guard` v3.0.1)

[English Summary](#english-summary) | [核心能力](#核心能力) | [跨平台安装](#跨平台安装linux--wsl--macos--windows) | [配置说明](#配置说明热生效) | [安全与排障](#安全机制与排障)

为 **T3 Code 中的 Antigravity（`agy acp`）与 Codex（`codex app-server`）** 提供全链路上下文自动压缩与冷缓存保护插件，**零第三方依赖（纯 Python 标准库）**，原生支持 **Linux / WSL、macOS、Windows**。

解决三个核心痛点：
1. **长回合中途爆上下文 / 撞 >200k 双倍计费区**：不等回合结束，在回合内自动触发软提醒 + 硬闸门 + 3 秒静默 `/compact` 并无缝自动续跑。
2. **空闲后缓存失效导致冷启动巨额重算**：趁 prompt cache 仍处于热命中窗口，按三档水位自动静默执行 `/compact`（不弹窗、不发提示音、不标未读）。
3. **休眠/重启错过热压缩后误发大上下文**：在调用模型前 0-token 熔断拦截并给出提醒，避免白白冷重算 200k+ tokens。

---

## 核心能力

### 1. 回合内自动压缩与无缝续跑（`PreInvocation` + `PreToolUse` + `Stop`）
- **软触发（默认 `235,000 tokens`）**：同一回合内（`invocationNum >= 1`）上下文跨过 `intra_turn_soft_tokens` 时，注入一次性 Checkpoint 指令，要求模型停止继续调工具：
  - 若任务已完成：直接交付，不写 `[AUTO-COMPACT CHECKPOINT]`，不触发自动续跑；
  - 若仍有后续步骤：首行写 `[AUTO-COMPACT CHECKPOINT]` 并列出进度与下一步，立即结束当前回合。
- **硬闸门（默认 `258,000 tokens`）**：若模型收到软提醒后仍继续调用工具并撞上 `intra_turn_hard_tokens`，`PreToolUse` 立即拦截工具调用（带安全阀 `intra_turn_max_hard_denies`，默认 3 次）促使模型输出 Checkpoint。
- **3 秒静默压缩 + 自动续跑**：`Stop` 检测到明确 Checkpoint 标记后，3 秒后静默下发 `/compact`，等待压缩完成后自动发送续跑指令继续未竟任务；内置循环熔断（30 分钟内最多 3 次）与人工接管中止保护。

### 2. 三档位趁热空闲静默预压缩（`Stop` + 单次脱离等待器）
当线程正常完成回合（`fullyIdle == true`）且未刚压缩过时，按上下文水位挂载一次性轻量等待器（无常驻空转进程）：

| 档位 | 默认阈值 | 空闲等待 | 目的 |
| --- | --- | --- | --- |
| 极高水位 (`critical_context`) | `≥ 258,000 tokens` | `45 秒` | 极速瘦身，防止撞原生硬压 |
| 高水位 (`high_context`) | `≥ 220,000 tokens` | `4 分钟` | 防上下文腐化，不打断连续精修 |
| 常规热缓存 (`idle`) | `≥ 150,000 tokens` | `12 分钟` | 趁缓存未过期自动静默压缩 |

- **无感取消**：等待窗口内你继续发消息时，`PreInvocation` 立即撤销计时器，等待器静默退出。
- **休眠 / 繁忙保护**：到期后二次核验 SQLite 与 transcript——电脑休眠超窗自动放弃；运行中子代理或 `fresh_session` 定时任务按配置安全顺延或抢占前提前压缩。
- **官方本地静默通道**：通过 `t3 auth session issue` 签发临时最小权限令牌，经本地 loopback WebSocket RPC 发送带 `idleCompaction: "beforeCacheExpires"` 的 `/compact`，完成后立即 `revoke` 令牌，不产生完成弹窗/提示音/未读红点。

### 3. 冷缓存 0-token 熔断兜底（`PreInvocation` 与 `UserPromptSubmit`）
- Codex 拦截时保留 `decision: block` 和 `reason`，同时通过 `systemMessage` 在 T3 会话内逐次提示「消息未发送给模型」。原文保留在用户消息里，保护脚本只记指纹。回复“继续”只放行该回复，需要发送原文时请重发。
- 若因休眠/重启错过热压缩，回来时线程仍 `≥ min_context_tokens` 且空闲 `≥ 60 分钟`：
  - 在调用模型前直接拦截（0 token 消耗、0 秒等待）；
  - 自动放行 `/compact`、`/handoff`、`/clear`、`/reset` 以及定时任务/子代理完成唤醒；
  - 人工消息以 `!force` / `/force` / `强制继续` 开头，或在 `300 秒` 内重发 / 回复 `继续` 即可强制放行。

---

## 跨平台安装（Linux / WSL / macOS / Windows）

### 前置条件
- **Python 3.10+**（纯标准库，无需 `pip install`）
- **T3 Code**（含 `t3` CLI 与 Antigravity provider）

### 一键安装

```bash
git clone https://github.com/pwhMass/cold-cache-guard.git
cd cold-cache-guard
```

- **Linux / WSL**：
  ```bash
  python3 install.py --codex
  python3 install.py --codex --check
  ```
  > 仅安装/检测 Codex 侧可使用 `python3 install.py --codex-only`（支持 `--codex-home <dir>` 指定隔离实例的 `CODEX_HOME`）。安装器会无损合并 `hooks.json` 并通过 `codex app-server` 的 `hooks/list` 自动将官方 `trusted_hash` 写入 `config.toml`。
- **macOS**：
  ```bash
  # 推荐 copy 模式：自动把当前 Python 绝对路径写入 hooks.json，避免 T3 Code.app 精简 PATH 找不到 python3
  python3 install.py --mode copy
  python3 install.py --check
  ```
  > 如果你希望直接软链到源码仓库（方便 `git pull` 更新），也可以用 `python3 install.py --mode symlink`（需确保 `/usr/bin/python3` 或 T3 启动环境 `PATH` 中有 `python3`）。
- **Windows（PowerShell / CMD）**：
  ```powershell
  python install.py
  python install.py --check
  ```
  > Windows 默认采用 `copy` 模式，自动将当前 `python.exe` 绝对路径写入 `hooks.json`，无需管理员权限或 Developer Mode。

### 跨平台差异说明

| 平台 | 文件锁 | 后台等待器脱离机制 | `t3` CLI 自动发现 |
| --- | --- | --- | --- |
| **Linux / WSL** | `fcntl.flock` | 优先 `systemd-run --user --no-block --collect`（脱离 T3 `t3code-acp-*.scope`），降级 `setsid` | `PATH`、`~/.local/bin/t3`、`/usr/local/bin/t3` |
| **macOS** | `fcntl.flock` | `subprocess.Popen(start_new_session=True)` 独立 session | `PATH`、`/opt/homebrew/bin/t3`、`/usr/local/bin/t3`、`~/.local/bin/t3`、`/Applications/T3 Code.app/...` |
| **Windows** | `msvcrt.locking` | `DETACHED_PROCESS \| CREATE_NEW_PROCESS_GROUP \| CREATE_NO_WINDOW`（无黑窗） | `PATH`、`%USERPROFILE%\.local\bin\t3.exe`、`%APPDATA%\npm\t3.cmd`、`%LOCALAPPDATA%\Programs\...` |

### 卸载
```bash
python3 install.py --uninstall
```

---

## 配置说明（热生效）

直接编辑插件目录下的 `guard_config.json`，**无需重启 T3 Code**。

```json
{
  "enabled": true,
  "min_context_tokens": 150000,
  "high_context_tokens": 220000,
  "high_context_idle_minutes": 4,
  "critical_context_tokens": 258000,
  "critical_context_idle_seconds": 45,
  "intra_turn_auto_compact_enabled": true,
  "intra_turn_soft_tokens": 235000,
  "intra_turn_hard_tokens": 258000,
  "intra_turn_compact_delay_seconds": 3,
  "intra_turn_compact_wait_timeout_seconds": 180,
  "intra_turn_max_cycles_per_window": 3,
  "intra_turn_cycle_window_seconds": 1800,
  "intra_turn_max_hard_denies": 3,
  "auto_pre_compact_enabled": true,
  "silent_auto_pre_compact": true,
  "silent_send_fallback_cli": false,
  "pre_compact_idle_minutes": 12,
  "max_pre_compact_idle_minutes": 18,
  "max_busy_defer_idle_minutes": 50,
  "defer_on_running_subagents": true,
  "subagent_defer_min_tokens": 220000,
  "scheduled_pre_compact_min_idle_minutes": 5,
  "scheduled_pre_compact_lead_seconds": 120,
  "idle_minutes_threshold": 60,
  "bypass_window_seconds": 300,
  "ignore_subagents": true,
  "t3_bin": "",
  "t3_state_db": "~/.t3/userdata/statev2.sqlite",
  "force_prefixes": ["!force", "/force", "强制继续"],
  "exempt_commands": ["/compact", "/handoff", "/clear", "/reset"]
}
```

常用自定义：
- **只保留冷缓存拦截、关闭自动预压缩**：设 `"auto_pre_compact_enabled": false`。
- **关闭回合内自动压缩与续跑**：设 `"intra_turn_auto_compact_enabled": false`。
- **自定义 `t3` CLI 路径**：在 `guard_config.json` 中填写 `"t3_bin"`，或设置环境变量 `T3_BIN`（留空则自动发现）。
- **多 T3 实例**：自动从 `transcriptPath` / `PLUGIN_DATA` / `T3CODE_HOME` 反推当前实例的 `statev2.sqlite`，实例冲突时 fail-closed，绝不跨实例误发。

---

## 安全机制与排障

Antigravity 轮内压缩优先处理排队消息。默认策略按任务类型区分。

- 主线程达到 `intra_turn_soft_tokens`（235,000）后，归属明确且仍在运行的 T3 独立子代理可以继续执行。主线程发出交接标记并结束本轮后，插件约 3 秒后尝试压缩，续跑提示会带上未完成的委托 ID。子代理结果仍由 T3 投递，插件不会复制回报或重新派发。达到同一阈值后，正常收尾的主线程也可在独立子代理运行期间按空闲计时压缩，但不会自动续跑。
- 有结果正在投递时暂缓压缩或续跑。如果回报已启动新一轮，则由该轮接手。压缩后的等待上限沿用 `intra_turn_compact_wait_timeout_seconds`（180 秒）。
- Antigravity 原生子代理和同轮后台命令会唤醒当前轮次。达到 `intra_turn_hard_tokens`（258,000）时提示模型停止新增任务、处理现有回报。插件不会强杀任务，若任务一直不结束，仍可能推迟压缩。

只有本次发送的 `/compact` 对应的运行完成、摘要生成且用户没有接管时，插件才发送续跑提示。切换模型提供方后，旧会话不会自动续跑。

轮内续跑依赖 WebSocket 指定消息 ID。设为 `silent_auto_pre_compact=false` 时仅保留空闲压缩，`silent_send_fallback_cli` 也只适用于空闲压缩。若日志出现 `send_failed`，请查看错误并手动继续未完成的任务。

- **只读 SQLite**：通过标准 URI `?mode=ro` 只读访问 `statev2.sqlite`，不写入 T3 数据库。
- **最小权限临时凭证**：仅连接 loopback `server-runtime.json` origin，禁用 HTTP 重定向，令牌用完立即 `revoke`，日志自动脱敏。
- **审计日志**：默认位于 `$PLUGIN_DATA/pre_compact.log`（若未设置 `PLUGIN_DATA` 则在插件目录 `.state/pre_compact.log`）。
- **本地运行测试**：
  ```bash
  python3 -m unittest discover -s scripts -p "test_*.py" -v
  ```

---

## English Summary

**Cold Cache Guard & Hot Pre-Compactor (`cold-cache-guard`)** is a zero-dependency Python plugin for **Antigravity (`agy acp`) in T3 Code**, supporting **Linux / WSL, macOS, and Windows**:

- **Intra-turn auto-compaction & auto-resume**: injects a soft checkpoint prompt at 235k tokens and a `PreToolUse` hard brake at 258k tokens, runs silent `/compact` in ~3s once a `[AUTO-COMPACT CHECKPOINT]` marker is emitted, and automatically resumes the task.
- **Tiered warm-cache idle pre-compaction**: schedules a single-shot detached waiter (`systemd-run` on Linux, `setsid` on macOS, detached no-window process on Windows) to dispatch silent `/compact` via T3's local loopback WebSocket RPC while prompt cache is still warm.
- **0-token cold-cache circuit breaker**: blocks oversized idle threads before invoking the model if warm compaction was missed (e.g. due to laptop sleep).

Install with `python3 install.py --mode copy` (macOS) / `python3 install.py` (Linux) / `python install.py` (Windows), then verify with `python3 install.py --check`.
