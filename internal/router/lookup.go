package router

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/agent-bridge/bot-hub/internal/executor"
)

// 托管消息只能选择固定的只读操作，不能拼命令、指定任意目录或提交 SQL。
type lookup struct{ Kind, Project, Term, Revision string }

const lookupInstructions = `
本次只能由宿主代查。需要证据时先返回 {"lookups":[{"kind":"log","project":"仓库目录名","term":"提交关键词","revision":""}]}。每轮最多三项，共三轮，结果会返回本轮。可选 kind：
projects 列出工作区直接子仓库；log 查询提交（term 可空）；grep 查代码字面量；show 查某提交的改动（revision 为提交短哈希）；deploy 查同名应用主站生产发布列表；errors 查近一天主站生产错误日志数量。project 只能为工作区内现有仓库名。默认使用本地 origin/HEAD，缺失时用 HEAD，不能将本地代码视作线上事实。其它资料无权限时明确缺口。最终结果 source 为字符串，只填实际支持结论的资料编号。单份示例“资料1”，多份示例“资料1, 资料2”，每个编号必须来自本轮成功查询。`

var repoName = regexp.MustCompile("^[A-Za-z0-9][A-Za-z0-9_.-]{0,100}$")
var commitID = regexp.MustCompile("^[a-fA-F0-9]{7,40}$")

func (r *Router) lookup(ctx context.Context, root string, q lookup) (string, error) {
	denied := errors.New("查询范围不可用")
	if !filepath.IsAbs(root) || root == "/" {
		return "", denied
	}
	isRepo := func(dir string) bool {
		info, err := os.Lstat(filepath.Join(dir, ".git"))
		return err == nil && info.IsDir()
	}
	if q.Kind == "projects" {
		var names []string
		if isRepo(root) {
			names = append(names, filepath.Base(root))
		}
		entries, _ := os.ReadDir(root)
		for _, e := range entries {
			if e.IsDir() && repoName.MatchString(e.Name()) && isRepo(filepath.Join(root, e.Name())) {
				names = append(names, e.Name())
			}
		}
		if len(names) == 0 {
			return "", denied
		}
		return strings.Join(names, ", "), nil
	}
	if !repoName.MatchString(q.Project) || len(q.Term) > 150 || strings.ContainsAny(q.Term, "\n\r\x00") {
		return "", denied
	}
	dir := filepath.Join(root, q.Project)
	if filepath.Base(root) == q.Project && isRepo(root) {
		dir = root
	}
	if info, err := os.Lstat(dir); err != nil || !info.IsDir() || !isRepo(dir) {
		return "", denied
	}
	ctx, cancel := context.WithTimeout(ctx, 18*time.Second)
	defer cancel()
	git := func(args ...string) *exec.Cmd {
		cmd := exec.CommandContext(ctx, "git", append([]string{"--no-pager", "--no-optional-locks", "-c", "core.fsmonitor=false"}, args...)...)
		cmd.Dir = dir
		return cmd
	}
	ref := "origin/HEAD"
	if git("rev-parse", "--verify", ref).Run() != nil {
		ref = "HEAD"
	}
	var cmd *exec.Cmd
	switch q.Kind {
	case "log":
		cmd = git("log", "-n", "40", "--format=%h %ci %s", "-i", "--fixed-strings", "--grep="+q.Term, ref, "--")
	case "grep":
		if len([]rune(q.Term)) < 2 {
			return "", denied
		}
		cmd = git("grep", "--no-textconv", "-n", "-I", "-i", "-F", "-e", q.Term, ref, "--", "*.go", "*.java", "*.ts", "*.tsx", "*.js", "*.py", "*.md")
	case "show":
		if !commitID.MatchString(q.Revision) || git("merge-base", "--is-ancestor", q.Revision, ref).Run() != nil {
			return "", denied
		}
		cmd = git("show", "--no-textconv", "--no-ext-diff", "--format=%h %ci %s", q.Revision, "--", "*.go", "*.java", "*.ts", "*.tsx", "*.js", "*.py", "*.md")
	case "deploy":
		cmd = exec.CommandContext(ctx, "opscli", "--no-auto-upgrade", "deploy", "list", "--app", q.Project, "--env", "prod", "--bu", "1", "--limit", "30")
	case "errors":
		cmd = exec.CommandContext(ctx, "opscli", "--no-auto-upgrade", "log", "search", "--app", q.Project, "--env", "prod", "--bu", "main", "--since", "1d", "--level", "ERROR", "--histogram")
	default:
		return "", denied
	}
	var out limitedOutput
	cmd.Stdout = &out
	if err := cmd.Run(); err != nil || out.Len() == 0 {
		return "", fmt.Errorf("%s 未取得可用记录，不能据此断定不存在", q.Kind)
	}
	text := executor.RedactSecrets(strings.ToValidUTF8(out.String(), ""), r.cfg)
	if out.Len() >= 8192 {
		text += "\n（内容已截断）"
	}
	return ref + "\n" + text, nil
}

type limitedOutput struct{ strings.Builder }

func (b *limitedOutput) Write(p []byte) (int, error) {
	b.Builder.Write(p[:min(len(p), 8192-b.Len())])
	return len(p), nil
}
