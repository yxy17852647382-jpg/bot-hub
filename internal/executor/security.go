package executor

import (
	"fmt"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/agent-bridge/bot-hub/internal/config"
)

var secretPatterns = []*regexp.Regexp{
	regexp.MustCompile(`-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z0-9 ]*PRIVATE KEY-----`),
	regexp.MustCompile(`\bsk-[A-Za-z0-9_-]{20,}\b`),
	regexp.MustCompile(`\b(ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9]{20,}\b`),
	regexp.MustCompile(`\bxox[baprs]-[A-Za-z0-9-]{16,}\b`),
}

// RedactSecrets masks high-risk secrets/keys and configured Feishu app secrets before replying to chat.
func RedactSecrets(text string, cfg *config.Config) string {
	out := text
	for _, re := range secretPatterns {
		out = re.ReplaceAllString(out, "[REDACTED_SECRET]")
	}
	if cfg != nil {
		if sec := strings.TrimSpace(cfg.Feishu.AppSecret); len(sec) >= 8 {
			out = strings.ReplaceAll(out, sec, "[REDACTED_APP_SECRET]")
		}
		for _, b := range cfg.Bots {
			if sec := strings.TrimSpace(b.AppSecret); len(sec) >= 8 {
				out = strings.ReplaceAll(out, sec, "[REDACTED_APP_SECRET]")
			}
		}
	}
	return out
}

func buildSeatbeltPathEntries(paths []string) []string {
	var entries []string
	seen := map[string]struct{}{}
	addPath := func(raw string) {
		p := strings.TrimSpace(raw)
		if p == "" {
			return
		}
		p = filepath.Clean(config.ExpandPath(p))
		if p == "" || p == "/" {
			return
		}
		candidates := []string{p}
		if resolved, err := filepath.EvalSymlinks(p); err == nil && resolved != "" && resolved != p {
			candidates = append(candidates, filepath.Clean(resolved))
		}
		for _, c := range candidates {
			if _, ok := seen[c]; ok {
				continue
			}
			seen[c] = struct{}{}
			esc := strings.ReplaceAll(strings.ReplaceAll(c, `\`, `\\`), `"`, `\"`)
			entries = append(entries, fmt.Sprintf(`  (literal "%s")`, esc), fmt.Sprintf(`  (subpath "%s")`, esc))
		}
	}
	for _, raw := range paths {
		addPath(raw)
	}
	return entries
}

// BuildSandboxProfile constructs an in-memory macOS Seatbelt profile that can:
//   - kernel-block read+write on configured personal privacy paths (non-owner requests)
//   - kernel-block writes on workspace paths (read-only排查 mode across owner & non-owner)
//   - kernel-block keychain/clipboard tools when enforcing privacy isolation
func BuildSandboxProfile(denyRWPaths, denyWritePaths []string, blockSystemSecrets bool) string {
	rwEntries := buildSeatbeltPathEntries(denyRWPaths)
	roEntries := buildSeatbeltPathEntries(denyWritePaths)
	var sb strings.Builder
	sb.WriteString("(version 1)\n(allow default)\n")
	if len(rwEntries) > 0 {
		sb.WriteString("(deny file-read* file-write*\n")
		sb.WriteString(strings.Join(rwEntries, "\n"))
		sb.WriteString("\n)\n")
	}
	if len(roEntries) > 0 {
		sb.WriteString("(deny file-write*\n")
		sb.WriteString(strings.Join(roEntries, "\n"))
		sb.WriteString("\n)\n")
	}
	if blockSystemSecrets {
		sb.WriteString(`(deny process-exec (literal "/usr/bin/security") (literal "/usr/bin/pbpaste"))` + "\n")
	}
	return sb.String()
}
