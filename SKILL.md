---
name: bot-hub-installer
description: One-click installation, Feishu QR-code or manual bot binding, and background daemon startup for bot-hub. Trigger when the user asks an AI agent to install, configure, or start bot-hub.
---

# bot-hub Agent 一键安装与启动指南

当你被用户要求「安装 / 配置 / 启动 `bot-hub`」时，请按以下 5 步执行。所有诊断与配置命令均支持 `--json` 输出。

## Step 1: 编译安装单二进制 `bot-hub`

```bash
which bot-hub || (make install && export PATH="$HOME/.local/bin:$PATH")
bot-hub version
```

## Step 2: 初始化配置并探测本机 Agent CLI

```bash
bot-hub init --json
bot-hub doctor --json
```

- 如果 `available_engines == 0`，提示用户至少安装一个原生 CLI：`codex`、`claude` 或 `agy`。
- 如果 `feishu_ready == true`，直接跳到 Step 4。

## Step 3: 绑定飞书机器人（扫码一键创建 / 手动填写双模式）

- **方式 A（推荐，扫码一键创建并配权限）**：
  ```bash
  bot-hub feishu setup --json
  ```
  1. 收到 `{"event":"qr_ready","url":"...","ascii":"..."}` 后，立即把二维码或授权链接 `url` 发给用户，请用户用飞书 App 扫码点击确认。
  2. 等待输出 `{"event":"completed","ok":true,"app_id":"...","owner_open_id":"..."}` 即完成全部权限、长连接事件与卡片回调自动配置。

- **方式 B（手动绑定已有飞书机器人）**：
  若用户已有 `App ID` 和 `App Secret`，或企业限制扫码自助建应用：
  ```bash
  bot-hub feishu permissions
  bot-hub feishu bind --app <APP_ID>:<APP_SECRET> --owner-open-id <OWNER_OPEN_ID> --json
  ```

## Step 4: 注册并启动后台守护服务

```bash
bot-hub service install
bot-hub service start
```

自动注册 LaunchAgent `com.agent.bridge.bot-hub` 并等待 `http://127.0.0.1:8766/api/status` 返回健康。

## Step 5: 验收交付

```bash
bot-hub doctor --json
```

确认 `ok: true` 且 `service_loaded: true` 后，告知用户：
- Web 控制台：`http://127.0.0.1:8766`
- 在飞书私聊或群内 `@机器人` 即可直接对话。
