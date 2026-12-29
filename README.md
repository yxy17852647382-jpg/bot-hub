# bot-hub

**单二进制、零运行时依赖的多平台（飞书 / 钉钉）Bot 协作桥接与本地 Agent 控制台（Go）**

将**飞书**或**钉钉**私聊 / 群聊直连到本机原生的 **Codex / Claude Code / Antigravity** CLI——100% 沿用你本机已有的 CLI 配置、记忆、Skills 与工具链，同时提供每机器人独立的模型与群策略配置、主人写入审批、飞书/钉钉双平台个人消息托管、Cron 定时巡检、实时运行监控与内置 Web 控制台。

---

## 核心特性

- **零依赖单二进制**：纯 Go 编写（`CGO_ENABLED=0`，纯 Go SQLite WAL + `go:embed` 内嵌 Web 控制台），无需 Python、Node 或 Bun；飞书机器人与飞书个人托管均原生纯 Go 实现。
- **多平台 IM 统一接入（飞书 + 钉钉）**：
  - **飞书机器人（WS 长连接）**：支持 `bot-hub feishu setup` 官方扫码一键建应用/配权限/绑事件，或 `bot-hub feishu bind` 手动绑定已有凭证；
  - **钉钉机器人（Stream 长连接）**：支持 `bot-hub dingtalk setup` 扫码一键创建企业内部机器人并开启 Stream 模式，或 `bot-hub dingtalk bind` 手动填写 Client ID / Client Secret，首次私聊自动绑定主人身份；
  - **双平台个人托管**：飞书通过内置纯 Go OAuth 扫码授权，钉钉通过官方 `dws` CLI（控制台「个人托管 → 钉钉」支持一键安装）独立轮询托管。
- **100% 原生 CLI 体验 & 机器人级配置隔离**：直接调用本机 `codex` / `claude` / `agy` 在机器人配置的工作区中运行，按只读 / 写入分级控制工具权限（非本人群聊叠加 macOS 内核级隐私黑名单）；每个机器人独立维护模型路由、群聊策略与偏好配置。
- **Agent 友好一键启动**：仓库自带 [SKILL.md](./SKILL.md)，发给 Claude Code / Codex / Antigravity / Cursor 即可自动完成编译、飞书/钉钉引导绑定与守护服务拉起。
- **内置 Web 控制台（`http://127.0.0.1:8766`）& 免费远程域名挂载**：统一使用支持自定义的 **Web Key** 登录鉴权（登录态保持 400 天并随访问自动续期）；内置 Cloudflare Tunnel 免费穿透（支持「免注册临时域名」与「永久固定域名 Token」双模式一键开启），包含实时**运行监控**、对话审查、工作事项（支持手机端一键将事项移交电脑本地 Orca）、统一待审批中心、待跟进、Cron 定时任务与环境依赖管理。

---

## 方式一：让你的 AI Agent 一键安装启动（推荐）

直接把仓库地址发给你的本地 Agent：

> 帮我读取这个仓库的 `SKILL.md`，安装 `bot-hub`，绑定飞书（或钉钉）机器人并启动后台服务。

---

## 方式二：手动 3 步启动

### 1. 编译安装

需要 Go 1.26.5 或更高版本（以 [go.mod](./go.mod) 为准），以及至少一个本机 Agent CLI（`codex`、`claude` 或 `agy`）：

```bash
git clone https://github.com/yxy17852647382-jpg/bot-hub.git
cd bot-hub
make install
```

### 2. 初始化并绑定机器人（飞书 / 钉钉任选，支持多平台共存）

```bash
bot-hub init
```

#### 接入飞书机器人

```bash
# 方式 A：扫码一键创建并自动配好全部权限与长连接事件（推荐）
bot-hub feishu setup

# 方式 B：已有飞书应用，手动绑定凭证（可先用 bot-hub feishu permissions 复制批量权限 JSON）
bot-hub feishu bind
```

#### 接入钉钉机器人

```bash
# 方式 A：手机钉钉扫码一键创建企业内部机器人并自动开启 Stream 长连接（推荐）
bot-hub dingtalk setup

# 方式 B：已有钉钉企业内部应用，手动填写 Client ID (AppKey) 与 Client Secret
bot-hub dingtalk bind
```

> 钉钉机器人启动后，用手机钉钉给该机器人发第一条私聊消息即可自动绑定主人身份（也可在 `bind` 时通过 `--owner-user-id` 预先指定）。

#### （可选）开启钉钉个人消息托管

飞书个人托管已内置纯 Go OAuth 扫码，无需额外依赖；如需开启**钉钉个人托管**，需安装钉钉官方 CLI `dws`（可在 Web 控制台「个人托管 → 钉钉」一键安装，或手动执行）：

```bash
curl -fsSL https://raw.githubusercontent.com/DingTalk-Real-AI/dingtalk-workspace-cli/main/scripts/install.sh | sh
```

安装完成后，在 Web 控制台「个人托管 → 钉钉」标签页扫码登录即可独立配置规则与开关。

### 3. 启动后台服务

```bash
bot-hub service install
bot-hub service start
```

浏览器打开 **http://127.0.0.1:8766** 输入终端打印的 `Web Key` 即可进入控制台（也可随时执行 `bot-hub web` 或在飞书/钉钉私聊机器人发送 `/web` 查看密钥，登录后可在「系统配置」自定义密码并开启远程公网访问）。

---

### 远程访问与恢复

- 主人可在飞书或钉钉私聊机器人发送 `/web`。临时地址可用时返回原链接，连接异常时尝试恢复。已手动关闭的远程访问保持关闭。
- 临时隧道会自动检查公网可达性。短暂中断先等待原连接恢复，持续失效再申请新地址。Cloudflare 限流期间显示下次重试时间，重启服务也会保留冷却时间。开启通知后，仅在新地址就绪时私聊主人。
- 通过 `bot-hub service restart` 或内置升级流程重启时，暂停公网访问，最多等待 20 秒交接并验证原地址。交接超时关闭旧隧道。正常停止、卸载和主进程异常退出均关闭临时隧道。手动停止再启动、电脑重启后，临时地址可能改变。

## 目录布局（全部收口于 `~/.bot-hub/`）

```text
~/.bot-hub/
├── config.toml                  # 主配置文件（0600，不入库）
├── state/
│   ├── bridge.sqlite3           # SQLite WAL（消息、工作事项、审批、待办、定时任务、托管）
│   └── admin.token / csrf.token # 本地回环鉴权令牌
├── bots/<bot_id>/
│   ├── consult/                 # 轻量咨询目录
│   ├── work/                    # 工作状态目录
│   └── sessions/                # 会话状态目录
├── runtime/                     # 临时运行目录
└── logs/                        # 守护进程日志
```

---

## 常用命令

```bash
# 飞书机器人
bot-hub feishu setup             # 扫码一键创建飞书机器人
bot-hub feishu new               # 新增另一个飞书机器人（扫码）
bot-hub feishu bind              # 手动填写 App ID / App Secret 绑定
bot-hub feishu permissions       # 输出飞书批量导入权限 JSON

# 钉钉机器人
bot-hub dingtalk setup           # 扫码一键创建钉钉机器人（Stream 模式）
bot-hub dingtalk new             # 新增另一个钉钉机器人（扫码）
bot-hub dingtalk bind            # 手动填写 Client ID / Client Secret 绑定

# 诊断、Web 密钥与服务管理
bot-hub web                      # 查看 Web 控制台地址、远程域名与当前 Web Key
bot-hub web --set-key <密码>     # 自定义修改 Web Key（后台服务免重启热生效）
bot-hub doctor --json            # 检查本机引擎、IM 配置与后台服务状态
bot-hub service status|restart|stop|uninstall
bot-hub serve                    # 前台调试模式运行
```

## 参与开发

提交改动前，请阅读[代码提交规范](./CONTRIBUTING.md)，了解分支命名、提交信息、Go 代码检查和 PR 流程。

## License

MIT
