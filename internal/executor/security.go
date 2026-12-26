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

// BuildPrivacyDenyProfile constructs an in-memory macOS Seatbelt denylist profile
// used ONLY for non-owner group requests. Default-allows all developer tools, memories,
// skills, and workspaces while kernel-blocking configured personal privacy paths.
func BuildPrivacyDenyProfile(denyPaths []string) string {
	var entries []string
	seen := map[string]struct{}{}
	for _, raw := range denyPaths {
		p := config.ExpandPath(raw)
		if p == "" {
			continue
		}
		p = filepath.Clean(p)
		if _, ok := seen[p]; ok {
			continue
		}
		seen[p] = struct{}{}
		esc := strings.ReplaceAll(strings.ReplaceAll(p, `\`, `\\`), `"`, `\"`)
		entries = append(entries, fmt.Sprintf(`  (literal "%s")`, esc), fmt.Sprintf(`  (subpath "%s")`, esc))
	}
	var sb strings.Builder
	sb.WriteString("(version 1)\n(allow default)\n")
	if len(entries) > 0 {
		sb.WriteString("(deny file-read* file-write*\n")
		sb.WriteString(strings.Join(entries, "\n"))
		sb.WriteString("\n)\n")
	}
	sb.WriteString(`(deny process-exec (literal "/usr/bin/security") (literal "/usr/bin/pbpaste"))` + "\n")
	return sb.String()
}
