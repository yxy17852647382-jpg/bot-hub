# bot-hub

**单二进制、零运行时依赖的飞书多 Bot 协作桥接与本地 Agent 控制台（Go）**

将飞书私聊 / 群聊直连到本机原生的 **Codex / Claude Code / Antigravity** CLI——100% 沿用你本机已有的 CLI 配置、记忆、Skills 与工具链，同时提供群协作权限边界、主人写入审批卡片、隔离 Git Worktree、个人消息增量托管、Cron 定时巡检与内置 Web 控制台。

---

## 核心特性

- **零依赖单二进制**：纯 Go 编写（`CGO_ENABLED=0`，纯 Go SQLite WAL + `go:embed` 内嵌 Web 控制台），无需 Python、Node 或 Bun。
- **100% 原生 CLI 体验**：直接调用用户本机的 `codex` / `claude` / `agy`，按各 CLI 原生权限模式运行（只读走 `read-only` / `plan`，写入走隔离 Git Worktree + `workspace-write` / `acceptEdits`），零白名单维护、零工具冲突。
- **飞书机器人双模式绑定（CLI & Web 控制台同步支持）**：
  - **扫码一键创建**：内置飞书官方 RFC 8628 扫码流程（`bot-hub feishu setup`），扫一次码自动创建应用、开通全部必需权限、绑定长连接事件与卡片回调；
  - **手动绑定已有凭证**：支持 `bot-hub feishu bind --app <id:secret>` 与 `bot-hub feishu permissions` 一键输出批量权限 JSON。
- **Agent 友好一键启动**：仓库自带 [SKILL.md](./SKILL.md)，直接发给 Claude Code / Codex / Antigravity / Cursor 即可一键安装、引导扫码并拉起后台服务。
- **内置 Web 控制台（`http://127.0.0.1:8766`）**：实时消息流、工作事项（支持单会话切换 Codex / Claude / AGY、复制接管上下文，本机装有 Orca 时自动启用按需接管）、双类审批中心（写入审批 + 个人回复审批）、待办清单、Cron 定时任务与个人托管。

---

## 方式一：让你的 AI Agent 一键安装启动（推荐）

直接把仓库地址发给你的本地 Agent：

> 帮我读取这个仓库的 `SKILL.md`，安装、绑定飞书机器人并启动 `bot-hub`。

---

## 方式二：手动 3 步启动

### 1. 编译安装

需要 Go 1.22+，以及至少一个本机 Agent CLI（`codex`、`claude` 或 `agy`）：

```bash
git clone https://github.com/yxy17852647382-jpg/bot-hub.git
cd bot-hub
make install
```

### 2. 初始化并绑定飞书机器人

```bash
bot-hub init

# 方式 A：扫码一键创建并自动配好全部权限与事件（推荐）
bot-hub feishu setup

# 方式 B：已有飞书应用，手动绑定凭证（可先用 bot-hub feishu permissions 复制批量权限 JSON）
bot-hub feishu bind
```

### 3. 启动后台服务

```bash
bot-hub service install
bot-hub service start
```

浏览器打开 **http://127.0.0.1:8766** 即可进入控制台。

---

## 目录布局（全部收口于 `~/.bot-hub/`）

```text
~/.bot-hub/
├── config.toml                  # 主配置文件（0600，不入库）
├── state/
│   ├── bridge.sqlite3           # SQLite WAL（消息、工作事项、审批、待办、定时任务、托管）
│   └── admin.token / csrf.token # 本地回环鉴权令牌
├── bots/<bot_id>/
│   ├── consult/                 # 只读咨询目录
│   ├── work/                    # 写入工作目录
│   ├── worktrees/<work_id>/     # 单事项隔离 Git Worktree（修改绝不污染主分支）
│   └── sessions/                # 会话状态目录
├── runtime/                     # 临时运行目录
└── logs/                        # 守护进程日志
```

---

## 常用命令

```bash
bot-hub feishu setup             # 扫码一键创建飞书机器人
bot-hub feishu bind              # 手动填写 App ID / App Secret 绑定
bot-hub feishu permissions       # 输出飞书批量导入权限 JSON
bot-hub doctor --json            # 检查本机引擎、飞书配置与后台服务状态
bot-hub service status|restart|stop|uninstall
bot-hub serve                    # 前台调试模式运行
```

## License

MIT
