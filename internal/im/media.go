package im

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

// MaxAttachmentBytes is the unified safety size limit (20 MB) for downloaded IM media/files.
const MaxAttachmentBytes = 20 << 20
const MaxDeliveryFiles = 6

var safeAttachNameRe = regexp.MustCompile(`[^a-zA-Z0-9._\-\p{Han}]+`)

// SanitizeFilename produces a safe single-segment filename suitable for local attachment storage.
func SanitizeFilename(name string) string {
	name = filepath.Base(strings.TrimSpace(name))
	name = safeAttachNameRe.ReplaceAllString(name, "_")
	name = strings.Trim(name, "._")
	if name == "" {
		return "attachment"
	}
	if len(name) > 80 {
		name = name[:80]
	}
	return name
}

// InferAttachmentType normalizes attachment type to "image" or "file" based on hint and filename extension.
func InferAttachmentType(filename, hintType string) string {
	ht := strings.ToLower(strings.TrimSpace(hintType))
	if ht == "image" || ht == "picture" || ht == "img" || ht == "photo" {
		return "image"
	}
	switch strings.ToLower(filepath.Ext(strings.TrimSpace(filename))) {
	case ".png", ".jpg", ".jpeg", ".gif", ".webp", ".bmp", ".heic", ".heif", ".svg":
		return "image"
	}
	if ht == "file" {
		return "file"
	}
	return "file"
}

// SaveAttachmentStream atomically persists an attachment stream into destDir/SanitizeFilename(filename)
// while enforcing MaxAttachmentBytes and 0600 permissions.
func SaveAttachmentStream(destDir, filename string, r io.Reader) (string, error) {
	if r == nil {
		return "", fmt.Errorf("empty attachment stream")
	}
	if err := os.MkdirAll(destDir, 0o700); err != nil {
		return "", err
	}
	target := filepath.Join(destDir, SanitizeFilename(filename))
	tmpTarget := target + ".tmp"
	f, err := os.OpenFile(tmpTarget, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return "", err
	}
	n, copyErr := io.Copy(f, io.LimitReader(r, MaxAttachmentBytes+1))
	closeErr := f.Close()
	if copyErr != nil {
		_ = os.Remove(tmpTarget)
		return "", copyErr
	}
	if closeErr != nil {
		_ = os.Remove(tmpTarget)
		return "", closeErr
	}
	if n == 0 {
		_ = os.Remove(tmpTarget)
		return "", fmt.Errorf("empty attachment content")
	}
	if n > MaxAttachmentBytes {
		_ = os.Remove(tmpTarget)
		return "", fmt.Errorf("attachment exceeds size limit (%d bytes)", MaxAttachmentBytes)
	}
	if err := os.Rename(tmpTarget, target); err != nil {
		_ = os.Remove(tmpTarget)
		return "", err
	}
	return target, nil
}

// MergeAttachments merges attachment slices while deduplicating by LocalPath or Key.
func MergeAttachments(groups ...[]Attachment) []Attachment {
	var out []Attachment
	seenPath := map[string]struct{}{}
	seenKey := map[string]struct{}{}
	for _, g := range groups {
		for _, a := range g {
			lp := strings.TrimSpace(a.LocalPath)
			if lp == "" {
				continue
			}
			if _, ok := seenPath[lp]; ok {
				continue
			}
			if k := strings.TrimSpace(a.Key); k != "" {
				if _, ok := seenKey[k]; ok {
					continue
				}
				seenKey[k] = struct{}{}
			}
			seenPath[lp] = struct{}{}
			out = append(out, a)
		}
	}
	return out
}

// ImagePaths extracts deduplicated local paths of all image attachments for multimodal CLI inputs.
func ImagePaths(atts []Attachment) []string {
	var paths []string
	seen := map[string]struct{}{}
	for _, a := range atts {
		if a.Type != "image" {
			continue
		}
		lp := strings.TrimSpace(a.LocalPath)
		if lp == "" {
			continue
		}
		if _, ok := seen[lp]; ok {
			continue
		}
		seen[lp] = struct{}{}
		paths = append(paths, lp)
	}
	return paths
}

// FormatAttachmentsPrompt renders a unified prompt section listing downloaded local images/files
// so any CLI engine (Codex / Antigravity / Claude) can inspect them directly.
func FormatAttachmentsPrompt(atts []Attachment) string {
	var lines []string
	for _, a := range atts {
		if strings.TrimSpace(a.LocalPath) == "" {
			continue
		}
		name := strings.TrimSpace(a.Name)
		if name == "" {
			name = filepath.Base(a.LocalPath)
		}
		lines = append(lines, fmt.Sprintf("- [%s] %s → `%s`", a.Type, name, a.LocalPath))
	}
	if len(lines) == 0 {
		return ""
	}
	return "【用户随消息附带的本地图片/文件，请优先查看内容后再作答】\n" + strings.Join(lines, "\n")
}

// AttachmentsSummary builds a concise one-line description for the lightweight intent router.
func AttachmentsSummary(atts []Attachment) string {
	imgCount := 0
	fileCount := 0
	for _, a := range atts {
		if strings.TrimSpace(a.LocalPath) == "" {
			continue
		}
		if a.Type == "image" {
			imgCount++
		} else {
			fileCount++
		}
	}
	var parts []string
	if imgCount > 0 {
		parts = append(parts, fmt.Sprintf("%d 张图片", imgCount))
	}
	if fileCount > 0 {
		parts = append(parts, fmt.Sprintf("%d 个文件", fileCount))
	}
	if len(parts) == 0 {
		return ""
	}
	return "（附带 " + strings.Join(parts, "、") + "）"
}

// 仅传递本轮附件的有限文本。图片通过模型的图片输入传递。
func RoutingContext(atts []Attachment) string {
	var b strings.Builder
	b.WriteString(AttachmentsSummary(atts))
	for _, a := range atts {
		if a.Type != "file" || a.LocalPath == "" || b.Len() >= 4096 {
			continue
		}
		f, err := os.Open(a.LocalPath)
		if err != nil {
			continue
		}
		data, err := io.ReadAll(io.LimitReader(f, 2048))
		f.Close()
		if err != nil || strings.IndexByte(string(data), 0) >= 0 {
			continue
		}
		fmt.Fprintf(&b, "\n附件 %s 的资料摘录：%s", SanitizeFilename(a.Name), strings.ToValidUTF8(string(data), ""))
	}
	return b.String()
}
