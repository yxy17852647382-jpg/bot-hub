# bot-hub 代码提交规范

每个分支解决一个问题，向 `main` 发起 Pull Request（PR）。提交前检查差异，在 PR 中写清用户能看到的变化和验证结果。

## 1. 从最新主干创建分支

在仓库根目录执行以下命令。先用 `git status -sb` 确认工作区干净。若仍有其他任务的改动，请用独立的 Git worktree 开发，保留原工作区。

```bash
git fetch origin
git switch --no-track -c fix/20261228_group_reply origin/main
```

分支名用 `<类型>/<YYYYMMDD>_<简短描述>`，日期取建分支当天，描述用小写英文和下划线。新功能用 `feature/`，缺陷修复用 `fix/`，文档用 `docs/`，重构用 `refactor/`。使用个人 fork 时，从上游仓库的最新 `main` 创建分支，推送到自己的 fork。

## 2. 编写 Go 代码

- 用 `gofmt -w` 格式化本次修改的 Go 文件，避免混入无关文件的格式变化。
- 复用现有包的职责。飞书和钉钉的消息解析分别放在 `internal/feishu`、`internal/dingtalk`，共用消息结构放在 `internal/im`，路由规则放在 `internal/router`。
- 处理返回的错误。需要补充操作上下文时，用 `fmt.Errorf` 的 `%w` 保留原始错误。日志中省略凭证和私聊正文。
- 保持 `CGO_ENABLED=0` 下可编译。修改配置或存储结构时，说明旧配置和已有 SQLite 数据如何继续使用。

## 3. 提交前检查

Go 工具链版本以 [go.mod](./go.mod) 为准。修改 Go 代码、依赖或内嵌控制台资源后，在仓库根目录执行以下检查。

```bash
go version
go vet ./...
make test
make build
```

`make test` 运行 `go test -v ./...`。输出 `[no test files]` 表示该包没有测试用例。请对受影响的功能做手动验证，例如修改群聊回复逻辑时，分别检查飞书和钉钉中私聊、群聊提及机器人和未提及机器人的行为。没有条件验证的平台，在 PR 中注明。

`make build` 以 `CGO_ENABLED=0` 编译到 `bin/bot-hub`。本地检查无需运行会替换已安装程序的 `make install`。仅改文档时，核对相对链接、命令示例和下方 Git 差异即可。

## 4. 检查暂存内容并写提交信息

按文件暂存本次改动。下面以修改代码提交规范为例。

```bash
git status -sb
git diff --check
git add CONTRIBUTING.md README.md
git diff --cached --check
git diff --cached
git commit -m "docs: 补充代码提交规范和 README 入口"
```

确认暂存区没有 `bin/`、`dist/`、`.openidea/` 等构建或工具产物。禁止提交 `~/.bot-hub/` 下的配置、令牌、数据库、日志或真实会话数据。PR 截图与日志也要脱敏。

提交标题用 `类型: 中文摘要`，需要区分模块时用 `类型(范围): 中文摘要`。用一句话描述具体变化，复杂改动在正文补充原因和兼容性影响。

| 类型 | 标题示例 |
| --- | --- |
| 新功能 | `feat(console): 展示各平台的机器人连接状态` |
| 缺陷修复 | `fix(router): 避免群聊中机器人和个人账号重复回复` |
| 文档 | `docs: 补充钉钉绑定步骤` |
| 重构 | `refactor(im): 提取群聊提及解析逻辑` |
| 构建与维护 | `chore(build): 更新构建依赖` |

## 5. 发起 PR 与合并

用 `git push -u origin HEAD` 推送当前业务分支，在 GitHub 选择上游仓库的 `main` 作为目标分支。PR 描述可直接使用以下模板。

```markdown
## 改动
原来的行为、触发条件和改动后的结果。

## 影响范围
涉及的平台、机器人或个人托管模式，以及旧配置和数据的兼容性。

## 验证
执行的命令与结果、手动复现步骤、预期和实际表现、未验证项及原因。
```

按评审意见在原分支补充提交。解决冲突后重新检查受影响的功能，由维护者确认差异和验证结果后合并。

**发布单独进行。** 推送匹配 `v*` 的标签会触发 [GitHub Release 工作流](./.github/workflows/release.yml)，构建并发布安装包。普通 PR 无需打标签或推送标签。
