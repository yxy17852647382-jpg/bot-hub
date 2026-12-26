package sandbox

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

type PreparedRepo struct {
	RelPath      string `json:"rel_path"`
	RepoRoot     string `json:"repo_root"`
	WorktreePath string `json:"worktree_path"`
	Branch       string `json:"branch"`
	ChangedCount int    `json:"changed_count"`
	DiffStat     string `json:"diff_stat,omitempty"`
}

type WorktreeContext struct {
	WorktreeKey   string         `json:"worktree_key"`
	SandboxRoot   string         `json:"sandbox_root"`
	DocumentsDir  string         `json:"documents_dir"`
	PreparedRepos []PreparedRepo `json:"prepared_repos"`
}

var safeKeyRe = regexp.MustCompile(`[^a-zA-Z0-9._-]+`)

func SanitizeKey(k string) string {
	s := safeKeyRe.ReplaceAllString(strings.TrimSpace(k), "-")
	s = strings.Trim(s, "-.")
	if s == "" {
		return fmt.Sprintf("wt-%d", time.Now().Unix())
	}
	if len(s) > 64 {
		return s[:64]
	}
	return s
}

// PrepareWorktree prepares an isolated sandbox directory and optional Git worktrees
// strictly under ~/.bot-hub/bots/<bot_id>/worktrees/<worktree_key>/.
func PrepareWorktree(worktreesRoot, worktreeKey, workRoot, promptText string) (*WorktreeContext, error) {
	key := SanitizeKey(worktreeKey)
	sbRoot := filepath.Join(worktreesRoot, key)
	docsDir := filepath.Join(sbRoot, "documents")
	if err := os.MkdirAll(docsDir, 0o700); err != nil {
		return nil, fmt.Errorf("mkdir worktree sandbox: %w", err)
	}
	ctx := &WorktreeContext{
		WorktreeKey:   key,
		SandboxRoot:   sbRoot,
		DocumentsDir:  docsDir,
		PreparedRepos: []PreparedRepo{},
	}
	if workRoot == "" {
		return ctx, nil
	}
	repos := detectMentionedRepos(workRoot, promptText)
	for _, repoName := range repos {
		repoRoot := filepath.Join(workRoot, repoName)
		wtPath := filepath.Join(sbRoot, repoName)
		branch := fmt.Sprintf("bot-hub/%s", strings.ToLower(key))
		if _, err := os.Stat(filepath.Join(wtPath, ".git")); err != nil {
			// Ensure branch does not conflict; reuse if exists
			_ = exec.Command("git", "-C", repoRoot, "worktree", "prune").Run()
			cmd := exec.Command("git", "-C", repoRoot, "worktree", "add", "-B", branch, wtPath, "HEAD")
			if out, err := cmd.CombinedOutput(); err != nil {
				// Fallback to detached worktree if branch is already checked out elsewhere
				cmd2 := exec.Command("git", "-C", repoRoot, "worktree", "add", "--detach", wtPath, "HEAD")
				if out2, err2 := cmd2.CombinedOutput(); err2 != nil {
					_ = out
					_ = out2
					continue
				}
				branch = "HEAD (detached)"
			}
		}
		cnt, stat := InspectRepoChanges(wtPath)
		ctx.PreparedRepos = append(ctx.PreparedRepos, PreparedRepo{
			RelPath:      repoName,
			RepoRoot:     repoRoot,
			WorktreePath: wtPath,
			Branch:       branch,
			ChangedCount: cnt,
			DiffStat:     stat,
		})
	}
	return ctx, nil
}

func detectMentionedRepos(workRoot, prompt string) []string {
	entries, err := os.ReadDir(workRoot)
	if err != nil {
		return nil
	}
	lowerPrompt := strings.ToLower(prompt)
	var matched []string
	for _, e := range entries {
		if !e.IsDir() || strings.HasPrefix(e.Name(), ".") {
			continue
		}
		p := filepath.Join(workRoot, e.Name())
		if _, err := os.Stat(filepath.Join(p, ".git")); err != nil {
			continue
		}
		if lowerPrompt != "" && strings.Contains(lowerPrompt, strings.ToLower(e.Name())) {
			matched = append(matched, e.Name())
		}
		if len(matched) >= 4 {
			break
		}
	}
	return matched
}

// InspectRepoChanges runs fast local git status + diff --stat (plus untracked files) in milliseconds.
func InspectRepoChanges(repoPath string) (int, string) {
	if _, err := os.Stat(repoPath); err != nil {
		return 0, ""
	}
	stOut, err := exec.Command("git", "-C", repoPath, "status", "-sb").Output()
	if err != nil {
		return 0, ""
	}
	rows := strings.Split(strings.TrimSpace(string(stOut)), "\n")
	if len(rows) <= 1 {
		return 0, ""
	}
	changed := len(rows) - 1
	var lines []string
	diffOut, err := exec.Command("git", "-C", repoPath, "diff", "--stat", "HEAD").Output()
	if err != nil {
		diffOut, _ = exec.Command("git", "-C", repoPath, "diff", "--stat").Output()
	}
	for _, ln := range strings.Split(strings.TrimSpace(string(diffOut)), "\n") {
		if strings.TrimSpace(ln) != "" {
			lines = append(lines, strings.TrimRight(ln, " \r"))
		}
	}
	untracked := 0
	for _, r := range rows[1:] {
		if strings.HasPrefix(r, "?? ") {
			untracked++
			if untracked <= 10 {
				lines = append(lines, strings.TrimSpace(r[3:])+" (未跟踪新文件)")
			}
		}
	}
	if untracked > 10 {
		lines = append(lines, fmt.Sprintf("... 另有 %d 个未跟踪文件", untracked-10))
	}
	if len(lines) > 20 {
		lines = append(lines[:20], fmt.Sprintf("... 其余 %d 行已省略", len(lines)-20))
	}
	return changed, strings.Join(lines, "\n")
}

func WritePendingKey(worktreesRoot, key string) error {
	if err := os.MkdirAll(worktreesRoot, 0o700); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(worktreesRoot, ".pending-wt-key"), []byte(SanitizeKey(key)+"\n"), 0o600)
}

func BindSessionKey(worktreesRoot, sessionID, key string) error {
	if err := os.MkdirAll(worktreesRoot, 0o700); err != nil {
		return err
	}
	mapPath := filepath.Join(worktreesRoot, ".sid-map")
	m := map[string]string{}
	if b, err := os.ReadFile(mapPath); err == nil {
		_ = json.Unmarshal(b, &m)
	}
	m[sessionID] = SanitizeKey(key)
	b, _ := json.MarshalIndent(m, "", "  ")
	return os.WriteFile(mapPath, b, 0o600)
}

func ResolveSessionKey(worktreesRoot, sessionID string) string {
	if sessionID != "" {
		mapPath := filepath.Join(worktreesRoot, ".sid-map")
		if b, err := os.ReadFile(mapPath); err == nil {
			m := map[string]string{}
			if json.Unmarshal(b, &m) == nil && m[sessionID] != "" {
				return m[sessionID]
			}
		}
	}
	if b, err := os.ReadFile(filepath.Join(worktreesRoot, ".pending-wt-key")); err == nil {
		if k := strings.TrimSpace(string(b)); k != "" {
			return k
		}
	}
	return ""
}

func ListWorktrees(worktreesRoot string) []map[string]any {
	entries, err := os.ReadDir(worktreesRoot)
	if err != nil {
		return []map[string]any{}
	}
	out := make([]map[string]any, 0)
	for _, e := range entries {
		if !e.IsDir() || strings.HasPrefix(e.Name(), ".") {
			continue
		}
		info, _ := e.Info()
		wtDir := filepath.Join(worktreesRoot, e.Name())
		subEntries, _ := os.ReadDir(wtDir)
		var repos []map[string]any
		for _, se := range subEntries {
			if !se.IsDir() || se.Name() == "documents" || strings.HasPrefix(se.Name(), ".") {
				continue
			}
			rp := filepath.Join(wtDir, se.Name())
			if _, err := os.Stat(filepath.Join(rp, ".git")); err == nil {
				cnt, stat := InspectRepoChanges(rp)
				repos = append(repos, map[string]any{
					"name":          se.Name(),
					"path":          rp,
					"changed_count": cnt,
					"diff_stat":     stat,
				})
			}
		}
		var mtime float64
		if info != nil {
			mtime = float64(info.ModTime().Unix())
		}
		out = append(out, map[string]any{
			"key":        e.Name(),
			"path":       wtDir,
			"repos":      repos,
			"updated_at": mtime,
		})
	}
	return out
}

func FormatWorktreeInstructions(ctx *WorktreeContext, workRoot string) string {
	if ctx == nil || ctx.SandboxRoot == "" {
		return ""
	}
	var sb strings.Builder
	sb.WriteString("【Git 隔离工作树硬约束（内核级强制生效）】\n")
	sb.WriteString(fmt.Sprintf("- 主目录 `%s` 已设为内核级只读（仅用于浏览代码与检索）。\n", workRoot))
	sb.WriteString(fmt.Sprintf("- 本次会话所有文件写入、代码修改与新建文档，必须严格落在专属隔离目录 `%s` 内。\n", ctx.SandboxRoot))
	sb.WriteString("- 禁止在未获明确授权时执行 `git commit`、`git push` 或修改主目录代码。\n")
	if len(ctx.PreparedRepos) > 0 {
		sb.WriteString("- 已预置隔离工作树：\n")
		for _, r := range ctx.PreparedRepos {
			sb.WriteString(fmt.Sprintf("  - `%s` → `%s`（分支：`%s`）\n", r.RelPath, r.WorktreePath, r.Branch))
		}
	}
	sb.WriteString("\n")
	return sb.String()
}
