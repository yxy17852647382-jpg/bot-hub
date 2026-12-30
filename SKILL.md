---
name: bot-hub-installer
description: One-click installation, Feishu or DingTalk QR-code / manual bot binding, optional dws setup, and background daemon startup for bot-hub. Trigger when the user asks an AI agent to install, configure, or start bot-hub.
---

# bot-hub Agent 一键安装与启动指南

当你被用户要求「安装 / 配置 / 启动 `bot-hub`」时，请按以下步骤执行。所有诊断与配置命令均支持 `--json` 输出。

## Step 1: 编译安装单二进制 `bot-hub`

```bash
export PATH="$HOME/.local/bin:$PATH"
if ! bot-hub web --help >/dev/null 2>&1; then
  make install
  hash -r
fi
bot-hub version
```

## Step 2: 初始化配置并探测本机 Agent CLI

```bash
bot-hub init --json
bot-hub doctor --json
```

- 如果 `available_engines == 0`，提示用户至少安装一个原生 CLI：`codex`、`claude` 或 `agy`。
- 如果 `feishu_ready == true`（已有至少一个已绑定凭据的飞书或钉钉机器人）且用户未要求新增机器人，可直接跳到 Step 4。

## Step 3: 绑定机器人（飞书 / 钉钉均支持扫码一键创建与手动绑定）

先确认用户要接入**飞书**、**钉钉**还是**双平台**（若用户未说明，先简短询问）：

### 选项 A：绑定飞书机器人

- **方式 1（推荐，扫码一键创建并配权限）**：
  ```bash
  bot-hub feishu setup --json
  ```
  1. 收到 `{"event":"qr_ready","url":"...","ascii":"..."}` 后，立即把二维码或授权链接 `url` 发给用户，请用户用飞书 App 扫码确认。
  2. 收到完成事件后，核对应用线上版本的权限、长连接事件与卡片回调状态。

- **方式 2（手动绑定已有飞书应用）**：
  ```bash
  bot-hub feishu permissions
  bot-hub feishu bind --app <APP_ID>:<APP_SECRET> --owner-open-id <OWNER_OPEN_ID> --json
  ```

两种方式均需核对飞书接收消息事件 `im.message.receive_v1`。默认清单在应用身份下申请 `im:message.group_at_msg.include_bot:readonly`（接收其他机器人的直接点名）和 `im:message.group_msg.include_bot:read`（包含其他机器人未点名的群消息）。手动绑定不会修改线上权限。若已有应用缺少权限，只补缺少的项，并区分待发布、审核中和已生效。不要用个人授权或长连接成功代替应用权限核验。

### 选项 B：绑定钉钉机器人（Stream 长连接）

- **方式 1（推荐，手机钉钉扫码一键创建）**：
  ```bash
  bot-hub dingtalk setup --json
  ```
  1. 收到 `{"event":"qr","verification_url":"...","user_code":"..."}` 后，立即把授权链接 `verification_url`（及验证码 `user_code`）发给用户，请用户用手机钉钉扫码确认。
  2. 等待输出 `{"event":"done","ok":true,"platform":"dingtalk","client_id":"..."}` 即完成写入。

- **方式 2（手动绑定已有钉钉企业内部应用）**：
  ```bash
  bot-hub dingtalk bind --app <CLIENT_ID>:<CLIENT_SECRET> [--owner-user-id <USER_ID>] --json
  ```

> 钉钉机器人通过 `--owner-user-id` 或控制台填写的 UserID / StaffID 绑定主人。未绑定时不授予主人权限。

### （可选）钉钉个人消息托管依赖 `dws`

仅当用户需要使用**钉钉个人消息托管**时安装（飞书个人托管已内置纯 Go OAuth，无需额外 CLI）：

```bash
which dws || curl -fsSL https://raw.githubusercontent.com/DingTalk-Real-AI/dingtalk-workspace-cli/main/scripts/install.sh | sh
```

也可在启动服务后进入 Web 控制台「个人托管 → 钉钉」一键安装 `dws` 并扫码授权。

## Step 4: 注册并启动后台守护服务

```bash
bot-hub service install
bot-hub service restart
```

自动注册 LaunchAgent `com.agent.bridge.bot-hub` 并等待 `http://127.0.0.1:8766/api/status` 返回健康。

## Step 5: 验收交付

```bash
bot-hub doctor --json
```

确认 `ok: true` 且 `service_loaded: true` 后，告知用户：
- 提供 [Web 控制台](http://127.0.0.1:8766) 和 [运行监控](http://127.0.0.1:8766/monitor) 的入口。用户可以在本机终端执行 `bot-hub web` 查看密钥，已绑定的主人也可以私聊机器人发送 `/web`。交付消息中不附带密钥。
- 在已绑定的飞书或钉钉中私聊机器人，或在群内 `@机器人` 即可直接对话；如需新增更多平台机器人，可在控制台左上角随时添加。
