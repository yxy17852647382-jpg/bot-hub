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

### 对话与工作事项

- 对话审查只展示日常闲聊、读取排查和写入修改。每批新消息按本轮请求判断一次，下一轮可以切到任一模式。当轮工具返回、超时或审批回调不改变执行模式。生活咨询、公开资料检索和长回答默认走日常闲聊。能否实时检索取决于所选引擎。
- 工作事项按会话展示只读历史。相关闲聊可出现在原事项中，不改变其读写权限。写入仍遵循审批规则。个人托管和机器人复用意图判断及执行能力。托管草稿、待办和控制指令不进入普通对话审查。
- 新版从空白对话和工作事项开始记录，不读取或迁移旧对话、旧工作事项及旧聊天记忆。原数据库文件保留，机器人配置、个人托管、待办和定时任务继续使用。

### 个人托管与调查结果

- 飞书和钉钉沿用各自的会话规则。已由机器人受理、本人已回复或无需回应的消息不重复代发。仅记跟进的模式不执行工作。外部会话不访问内部工作资源。
- 只读答复说明结论和证据边界。核查依据只向本人展示。普通机器人使用配置的只读引擎，托管使用固定的工作区 Git 查询和主站发布、错误趋势查询，不接受对方提供的任意命令或 SQL。证据不足会明确说明，不能把未查到当成零。
- 写入卡显示「同意」「拒绝」。个人托管中的写入先等本人批准，完成后另行确认回复。普通草稿提供「同意」「复制草稿」「忽略」「收入跟进」，同意只发送正文。外部会话不显示代发操作。飞书复制入口定位到控制台的草稿，钉钉可引用消息回复或到控制台操作。复制不计发送。已启用自动回复时，工作结果仍需本人确认。
- 监控中的对话与活跃事项读取 `conversation_turns`、`work_sessions`。成功率按已送达数除以已送达与失败数之和计算。托管与定时任务独立统计，不计入机器人对话条数。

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
