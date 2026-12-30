package feishu

import (
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"
)

// FeishuOutboundFormatter handles smart Feishu message formatting for both bot and user identities:
//   - Bare Card 2.0 / VChart JSON passthrough (interactive, bot only)
//   - Real <at> mention preservation (plain text so Feishu fires mention events)
//   - Rich Markdown via native msg_type "post" with tag "md" (renders GFM tables & code blocks
//     inside a lightweight native chat bubble for both bot and personal user accounts)
//   - Card 2.0 native table/markdown builder as structured fallback when post is rejected

var (
	reFenceLine   = regexp.MustCompile("^\\s*(```+|~~~+)")
	reTableSep    = regexp.MustCompile(`^\s*\|?\s*:?-{2,}:?\s*(\|\s*:?-{2,}:?\s*)+\|?\s*$`)
	reHeadingLine = regexp.MustCompile(`(?m)^#{1,6}\s+\S`)
	reQuoteLine   = regexp.MustCompile(`(?m)^>\s+\S`)
	reMdLink      = regexp.MustCompile(`\[([^\]]*)\]\(([^)]+)\)`)
	reMdBold      = regexp.MustCompile(`\*\*[^*\n]+\*\*`)
	reMdStrike    = regexp.MustCompile(`~~[^~\n]+~~`)
	reInlineCode  = regexp.MustCompile("`[^`\n]+`")
	reListLine    = regexp.MustCompile(`(?m)^\s*([-*]|\d+\.)\s+\S`)
	reRuleLine    = regexp.MustCompile(`(?m)^---\s*$`)
)

const (
	maxFeishuRichBytes = 28000
	maxTablesPerCard   = 5
	maxTableColumns    = 50
	maxTablePageSize   = 10
)

// HasResolvedMentionTag reports whether content contains a Feishu <at> mention tag.
// Feishu only triggers mention notifications for <at> tags inside MsgTypeText, not cards/post md.
func HasResolvedMentionTag(content string) bool {
	return strings.Contains(content, `<at user_id=`) || strings.Contains(content, `<at id=`)
}

// NormalizeCardJSON checks if content is a complete bare Feishu Card JSON 2.0 payload
// (e.g. an agent-generated VChart or custom interactive card) suitable for direct passthrough.
func NormalizeCardJSON(content string) (string, bool) {
	trimmed := strings.TrimSpace(content)
	if len(trimmed) < 2 || trimmed[0] != '{' || trimmed[len(trimmed)-1] != '}' {
		return "", false
	}
	var card struct {
		Schema string `json:"schema"`
		Body   struct {
			Elements json.RawMessage `json:"elements"`
		} `json:"body"`
	}
	if err := json.Unmarshal([]byte(trimmed), &card); err != nil || card.Schema != "2.0" || len(card.Body.Elements) == 0 {
		return "", false
	}
	var elements []json.RawMessage
	if err := json.Unmarshal(card.Body.Elements, &elements); err != nil || len(elements) == 0 {
		return "", false
	}
	return trimmed, true
}

// ShouldRenderMarkdown reports whether text contains Markdown structures (tables, code blocks,
// headings, links, bold, strikethrough, inline code, blockquotes, horizontal rules, or lists)
// that should be sent via Feishu post+md instead of raw MsgTypeText.
func ShouldRenderMarkdown(text string) bool {
	s := strings.TrimSpace(text)
	if s == "" || HasResolvedMentionTag(s) {
		return false
	}
	if strings.Contains(s, "```") || strings.Contains(s, "~~~") {
		return true
	}
	if hasMarkdownTable(s) {
		return true
	}
	if reHeadingLine.MatchString(s) || reQuoteLine.MatchString(s) || reRuleLine.MatchString(s) ||
		reMdBold.MatchString(s) || reMdStrike.MatchString(s) || reInlineCode.MatchString(s) {
		return true
	}
	for _, loc := range reMdLink.FindAllStringSubmatchIndex(s, -1) {
		if len(loc) >= 6 {
			href := strings.TrimSpace(s[loc[4]:loc[5]])
			if strings.HasPrefix(href, "http://") || strings.HasPrefix(href, "https://") {
				return true
			}
		}
	}
	if len(reListLine.FindAllStringIndex(s, 2)) >= 2 {
		return true
	}
	return false
}

// SanitizeMarkdownURLs rewrites non-HTTP(S) markdown links (e.g. file:// or relative paths)
// to plain text ONLY outside fenced and inline code blocks so Feishu never rejects code examples or links.
func SanitizeMarkdownURLs(md string) string {
	sanitizeInline := func(line string) string {
		// Split by inline code spans (`...`) so code literals stay untouched
		var out strings.Builder
		i := 0
		for i < len(line) {
			if line[i] == '`' {
				tickEnd := i
				for tickEnd < len(line) && line[tickEnd] == '`' {
					tickEnd++
				}
				ticks := line[i:tickEnd]
				closeIdx := strings.Index(line[tickEnd:], ticks)
				if closeIdx >= 0 {
					end := tickEnd + closeIdx + len(ticks)
					out.WriteString(line[i:end])
					i = end
					continue
				}
			}
			nextTick := strings.IndexByte(line[i:], '`')
			segEnd := len(line)
			if nextTick >= 0 {
				segEnd = i + nextTick
			}
			seg := line[i:segEnd]
			last := 0
			for _, loc := range reMdLink.FindAllStringSubmatchIndex(seg, -1) {
				if len(loc) < 6 {
					continue
				}
				start, end := loc[0], loc[1]
				if start > 0 && seg[start-1] == '!' {
					continue
				}
				out.WriteString(seg[last:start])
				label := seg[loc[2]:loc[3]]
				href := strings.TrimSpace(seg[loc[4]:loc[5]])
				if strings.HasPrefix(href, "http://") || strings.HasPrefix(href, "https://") {
					out.WriteString(seg[start:end])
				} else if label != "" {
					out.WriteString("`" + label + "`")
				} else {
					out.WriteString(href)
				}
				last = end
			}
			out.WriteString(seg[last:])
			i = segEnd
		}
		return out.String()
	}

	lines := strings.Split(strings.ReplaceAll(md, "\r\n", "\n"), "\n")
	var fenceChar byte
	fenceLen := 0
	for idx, line := range lines {
		if ch, n := parseFenceMarker(line); n > 0 {
			if fenceLen == 0 {
				fenceChar, fenceLen = ch, n
			} else if ch == fenceChar && n >= fenceLen && strings.TrimSpace(strings.TrimLeft(strings.TrimSpace(line), string(ch))) == "" {
				fenceChar, fenceLen = 0, 0
			}
			continue
		}
		if fenceLen == 0 {
			lines[idx] = sanitizeInline(line)
		}
	}
	return strings.Join(lines, "\n")
}

func parseFenceMarker(line string) (byte, int) {
	trimmed := strings.TrimLeft(line, " \t")
	if len(trimmed) < 3 {
		return 0, 0
	}
	ch := trimmed[0]
	if ch != '`' && ch != '~' {
		return 0, 0
	}
	n := 0
	for n < len(trimmed) && trimmed[n] == ch {
		n++
	}
	if n < 3 {
		return 0, 0
	}
	return ch, n
}

// PreprocessFeishuMarkdown normalizes line endings and guarantees code fences begin on a new line
// (matching cc-connect's preprocessFeishuMarkdown).
func PreprocessFeishuMarkdown(md string) string {
	norm := strings.ReplaceAll(md, "\r\n", "\n")

	// Ensure ``` starts on a fresh line only when preceded by non-backtick non-newline char.
	var fenceFixed strings.Builder
	fenceFixed.Grow(len(norm) + 32)
	for i := 0; i < len(norm); i++ {
		if i > 0 && norm[i] == '`' && norm[i-1] != '\n' && norm[i-1] != '`' &&
			i+2 < len(norm) && norm[i+1] == '`' && norm[i+2] == '`' {
			fenceFixed.WriteByte('\n')
		}
		fenceFixed.WriteByte(norm[i])
	}

	// Ensure a blank line before GFM table headers (outside matched code fences).
	lines := strings.Split(fenceFixed.String(), "\n")
	out := make([]string, 0, len(lines)+4)
	var fenceChar byte
	fenceLen := 0
	for i := 0; i < len(lines); i++ {
		line := lines[i]
		if ch, n := parseFenceMarker(line); n > 0 {
			if fenceLen == 0 {
				fenceChar, fenceLen = ch, n
			} else if ch == fenceChar && n >= fenceLen && strings.TrimSpace(strings.TrimLeft(strings.TrimSpace(line), string(ch))) == "" {
				fenceChar, fenceLen = 0, 0
			}
			out = append(out, line)
			continue
		}
		if fenceLen == 0 && i+1 < len(lines) && strings.Contains(line, "|") && reTableSep.MatchString(lines[i+1]) {
			if len(out) > 0 && strings.TrimSpace(out[len(out)-1]) != "" {
				out = append(out, "")
			}
		}
		out = append(out, line)
	}
	return strings.TrimSpace(strings.Join(out, "\n"))
}

// BuildMarkdownPostJSON wraps preprocessed Markdown into Feishu's native msg_type "post" with tag "md",
// which renders crisp white rounded GFM tables and highlighted code blocks inside a standard chat bubble
// for both bot and personal user identities.
func BuildMarkdownPostJSON(text string) (string, bool) {
	cleaned := PreprocessFeishuMarkdown(SanitizeMarkdownURLs(text))
	if cleaned == "" {
		return "", false
	}
	payload := map[string]any{
		"zh_cn": map[string]any{
			"content": [][]map[string]any{
				{
					{
						"tag":  "md",
						"text": cleaned,
					},
				},
			},
		},
	}
	b, err := json.Marshal(payload)
	if err != nil || len(b) > maxFeishuRichBytes {
		return "", false
	}
	return string(b), true
}

func hasMarkdownTable(text string) bool {
	lines := strings.Split(strings.ReplaceAll(text, "\r\n", "\n"), "\n")
	inFence := false
	for i := 0; i+1 < len(lines); i++ {
		if reFenceLine.MatchString(lines[i]) {
			inFence = !inFence
			continue
		}
		if inFence {
			continue
		}
		if strings.Contains(lines[i], "|") && reTableSep.MatchString(lines[i+1]) {
			return true
		}
	}
	return false
}

// 移植自 cc-connect platform/feishu/card_table_layout.go（MIT），沿用本项目的卡片渲染。
var cardTableBreakPattern = regexp.MustCompile(`(?i)<br\s*/?>`)

func splitTableRow(line string) []string {
	line = strings.TrimSpace(line)
	line = strings.TrimPrefix(line, "|")
	if strings.HasSuffix(line, "|") && !strings.HasSuffix(line, `\|`) {
		line = line[:len(line)-1]
	}
	var cells []string
	var cell strings.Builder
	inCode := false
	for i := 0; i < len(line); {
		r, size := utf8.DecodeRuneInString(line[i:])
		switch {
		case r == '\\' && i+1 < len(line) && line[i+1] == '|':
			cell.WriteByte('|')
			i += 2
			continue
		case r == '`' && (inCode || strings.IndexByte(line[i+1:], '`') >= 0):
			// 没有配对的反引号按普通文本处理。
			inCode = !inCode
		case r == '|' && !inCode:
			cells = append(cells, cardTableCellText(cell.String()))
			cell.Reset()
			i += size
			continue
		}
		cell.WriteRune(r)
		i += size
	}
	return append(cells, cardTableCellText(cell.String()))
}

func cardTableCellText(s string) string {
	return cardTableBreakPattern.ReplaceAllString(strings.TrimSpace(s), "\n")
}

func parseTableAlignments(sepLine string, colCount int) []string {
	raw := splitTableRow(sepLine)
	aligns := make([]string, colCount)
	for i := 0; i < colCount; i++ {
		aligns[i] = "left"
		if i < len(raw) {
			t := strings.TrimSpace(raw[i])
			left := strings.HasPrefix(t, ":")
			right := strings.HasSuffix(t, ":")
			if left && right {
				aligns[i] = "center"
			} else if right {
				aligns[i] = "right"
			}
		}
	}
	return aligns
}

func cleanHeaderDisplayName(raw string) string {
	s := strings.TrimSpace(raw)
	s = strings.ReplaceAll(s, "**", "")
	s = strings.ReplaceAll(s, "__", "")
	s = strings.ReplaceAll(s, "`", "")
	s = strings.TrimSpace(s)
	if s == "" {
		return " "
	}
	return s
}

func displayCellWidth(s string) int {
	w := 0
	for _, r := range strings.TrimSpace(s) {
		if unicode.Is(unicode.Han, r) || unicode.Is(unicode.Hiragana, r) || unicode.Is(unicode.Katakana, r) || (r >= 0xFF00 && r <= 0xFFEF) {
			w += 2
		} else {
			w++
		}
	}
	return w
}

// computeTableColumnWidths follows cc-connect's content-aware column sizing:
// short columns get compact pixel widths (80..360px) while the widest column uses "auto" to fill remaining card width.
func computeTableColumnWidths(headers []string, parsedRows [][]string) []string {
	colCount := len(headers)
	widths := make([]string, colCount)
	if colCount == 0 {
		return widths
	}
	means := make([]float64, colCount)
	widestCol := 0
	for c := 0; c < colCount; c++ {
		hdrW := displayCellWidth(cleanHeaderDisplayName(headers[c]))
		if hdrW > 12 {
			hdrW = 12
		}
		maxW := hdrW
		sum := 0.0
		cnt := 0
		for _, row := range parsedRows {
			val := ""
			if c < len(row) {
				val = row[c]
			}
			cw := displayCellWidth(val)
			if cw > maxW {
				maxW = cw
			}
			capped := cw
			if capped > 400 {
				capped = 400
			}
			sum += float64(capped)
			cnt++
		}
		mean := float64(hdrW)
		if cnt > 0 {
			mean = sum / float64(cnt)
		}
		means[c] = mean
		if mean > means[widestCol] {
			widestCol = c
		}
		baseChars := maxW
		if baseChars > 16 {
			baseChars = 16
		}
		px := baseChars*7 + 16
		sqrtPx := int(math.Sqrt(math.Max(mean, 1)) * 24)
		if sqrtPx > px {
			px = sqrtPx
		}
		if px < 80 {
			px = 80
		}
		if px > 360 {
			px = 360
		}
		widths[c] = fmt.Sprintf("%dpx", px)
	}
	widths[widestCol] = "auto"
	return widths
}

func buildFeishuTableElement(headerLine, sepLine string, bodyLines []string) map[string]any {
	headers := splitTableRow(headerLine)
	if len(headers) == 0 || len(headers) > maxTableColumns {
		// Never silently drop columns when table exceeds Feishu's 50-column limit; caller falls back to fenced block.
		return nil
	}
	colCount := len(headers)
	aligns := parseTableAlignments(sepLine, colCount)

	parsedRows := make([][]string, 0, len(bodyLines))
	for _, bl := range bodyLines {
		parsedRows = append(parsedRows, splitTableRow(bl))
	}
	colWidths := computeTableColumnWidths(headers, parsedRows)

	columns := make([]map[string]any, 0, colCount)
	for i, h := range headers {
		columns = append(columns, map[string]any{
			"name":             fmt.Sprintf("c%d", i),
			"display_name":     cleanHeaderDisplayName(h),
			"width":            colWidths[i],
			"data_type":        "markdown",
			"vertical_align":   "top",
			"horizontal_align": aligns[i],
		})
	}

	rows := make([]map[string]any, 0, len(parsedRows))
	for _, cells := range parsedRows {
		row := make(map[string]any, colCount)
		for i := 0; i < colCount; i++ {
			val := ""
			if i < len(cells) {
				val = cells[i]
			}
			row[fmt.Sprintf("c%d", i)] = val
		}
		rows = append(rows, row)
	}

	pageSize := len(rows)
	if pageSize < 1 {
		pageSize = 1
	}
	if pageSize > maxTablePageSize {
		pageSize = maxTablePageSize
	}

	return map[string]any{
		"tag":                 "table",
		"page_size":           pageSize,
		"row_height":          "auto",
		"row_max_height":      "240px",
		"freeze_first_column": false,
		"header_style": map[string]any{
			"text_align":       "left",
			"text_size":        "normal",
			"background_style": "grey",
			"bold":             true,
		},
		"columns": columns,
		"rows":    rows,
	}
}

// BuildRichMarkdownCard builds a Feishu Card JSON 2.0 fallback payload with native table and markdown elements.
func BuildRichMarkdownCard(text string) map[string]any {
	norm := PreprocessFeishuMarkdown(SanitizeMarkdownURLs(text))
	lines := strings.Split(norm, "\n")

	var elements []any
	var mdBuf []string
	flushMD := func() {
		chunk := strings.TrimSpace(strings.Join(mdBuf, "\n"))
		mdBuf = mdBuf[:0]
		if chunk != "" {
			elements = append(elements, map[string]any{
				"tag":     "markdown",
				"content": chunk,
			})
		}
	}

	var fenceChar byte
	fenceLen := 0
	tableCount := 0
	for i := 0; i < len(lines); i++ {
		line := lines[i]
		if ch, n := parseFenceMarker(line); n > 0 {
			if fenceLen == 0 {
				fenceChar, fenceLen = ch, n
			} else if ch == fenceChar && n >= fenceLen && strings.TrimSpace(strings.TrimLeft(strings.TrimSpace(line), string(ch))) == "" {
				fenceChar, fenceLen = 0, 0
			}
			mdBuf = append(mdBuf, line)
			continue
		}
		if fenceLen == 0 && i+1 < len(lines) && strings.Contains(line, "|") && reTableSep.MatchString(lines[i+1]) {
			headerLine := line
			sepLine := lines[i+1]
			var bodyLines []string
			j := i + 2
			for j < len(lines) {
				bl := lines[j]
				if strings.TrimSpace(bl) == "" || reFenceLine.MatchString(bl) || !strings.Contains(bl, "|") {
					break
				}
				bodyLines = append(bodyLines, bl)
				j++
			}
			if tableCount < maxTablesPerCard {
				if tbl := buildFeishuTableElement(headerLine, sepLine, bodyLines); tbl != nil {
					flushMD()
					elements = append(elements, tbl)
					tableCount++
					i = j - 1
					continue
				}
			}
			// Exceeds native table count or column limit: preserve full raw table cleanly as fenced block.
			flushMD()
			rawTbl := strings.Join(lines[i:j], "\n")
			elements = append(elements, map[string]any{
				"tag":     "markdown",
				"content": "```\n" + rawTbl + "\n```",
			})
			i = j - 1
			continue
		}
		mdBuf = append(mdBuf, line)
	}
	flushMD()

	if len(elements) == 0 {
		elements = []any{
			map[string]any{
				"tag":     "markdown",
				"content": strings.TrimSpace(norm),
			},
		}
	}

	return map[string]any{
		"schema": "2.0",
		"config": map[string]any{
			"width_mode":   "fill",
			"update_multi": true,
		},
		"body": map[string]any{
			"elements": elements,
		},
	}
}
