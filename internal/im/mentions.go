package im

import (
	"sort"
	"strings"
	"unicode"
	"unicode/utf8"
)

type rosterEntry struct {
	name, id string
}

// 名字只用于当前群的展示。多个人使用同一个名字时保留原文，不能由遍历顺序决定点名对象。
func UniqueMentionTargets(byID map[string]string, selfID string) map[string]string {
	targets := make(map[string]string, len(byID))
	for id, name := range byID {
		name = strings.TrimSpace(name)
		if id == "" || id == selfID || name == "" {
			continue
		}
		if prev, ok := targets[name]; ok && prev != id {
			targets[name] = ""
		} else {
			targets[name] = id
		}
	}
	return targets
}

func isASCIIWord(r rune) bool {
	return (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_'
}

func isEmailPrefixRune(r rune) bool {
	return isASCIIWord(r) || r == '.' || r == '+' || r == '-'
}

// RewriteMentions replaces plain-text @Name tokens with platform-native mention markup
// (e.g. Feishu <at user_id="...">Name</at> or DingTalk @staffId) while skipping fenced
// code blocks, inline code, existing <at ...> tags, email addresses, and @all/@所有人.
// Returns the rewritten text and the ordered deduplicated list of matched target IDs.
func RewriteMentions(text string, roster map[string]string, format func(name, id string) string) (string, []string) {
	if text == "" || len(roster) == 0 || !strings.Contains(text, "@") || format == nil {
		return text, nil
	}

	entries := make([]rosterEntry, 0, len(roster))
	for rawName, rawID := range roster {
		name := strings.TrimSpace(rawName)
		id := strings.TrimSpace(rawID)
		if name == "" {
			continue
		}
		low := strings.ToLower(name)
		if low == "all" || name == "所有人" {
			continue
		}
		entries = append(entries, rosterEntry{name: name, id: id})
	}
	if len(entries) == 0 {
		return text, nil
	}
	sort.Slice(entries, func(i, j int) bool {
		ri := utf8.RuneCountInString(entries[i].name)
		rj := utf8.RuneCountInString(entries[j].name)
		if ri != rj {
			return ri > rj
		}
		return entries[i].name < entries[j].name
	})

	var out strings.Builder
	out.Grow(len(text) + 32)
	matchedIDs := make([]string, 0, 4)
	seenID := make(map[string]bool)

	inFence := false
	inInlineCode := false
	i := 0
	n := len(text)

	for i < n {
		// Toggle triple-backtick code fences
		if !inInlineCode && strings.HasPrefix(text[i:], "```") {
			inFence = !inFence
			out.WriteString("```")
			i += 3
			continue
		}
		if inFence {
			r, sz := utf8.DecodeRuneInString(text[i:])
			out.WriteRune(r)
			i += sz
			continue
		}
		// Toggle inline backtick code spans
		if text[i] == '`' {
			inInlineCode = !inInlineCode
			out.WriteByte('`')
			i++
			continue
		}
		if inInlineCode {
			r, sz := utf8.DecodeRuneInString(text[i:])
			out.WriteRune(r)
			i += sz
			continue
		}
		// Preserve existing Feishu <at ...>...</at> tags untouched
		if strings.HasPrefix(text[i:], "<at ") {
			if closeIdx := strings.Index(text[i:], "</at>"); closeIdx >= 0 {
				end := i + closeIdx + len("</at>")
				out.WriteString(text[i:end])
				i = end
				continue
			}
		}

		if text[i] == '@' {
			// Skip email addresses like foo@bar.com
			if i > 0 {
				prevRune, _ := utf8.DecodeLastRuneInString(text[:i])
				if isEmailPrefixRune(prevRune) {
					out.WriteByte('@')
					i++
					continue
				}
			}
			rest := text[i+1:]
			// Never auto-convert @所有人 or @all
			if strings.HasPrefix(rest, "所有人") {
				out.WriteString("@所有人")
				i += 1 + len("所有人")
				continue
			}
			if len(rest) >= 3 && strings.EqualFold(rest[:3], "all") {
				nextOK := len(rest) == 3
				if !nextOK {
					nr, _ := utf8.DecodeRuneInString(rest[3:])
					nextOK = !isASCIIWord(nr)
				}
				if nextOK {
					out.WriteString(text[i : i+4])
					i += 4
					continue
				}
			}

			replaced := false
			for _, e := range entries {
				if !strings.HasPrefix(rest, e.name) {
					continue
				}
				// 完整昵称匹配。字母、数字和连接符是名称的一部分，不能把带后缀的名字截短。
				if len(rest) > len(e.name) {
					nr, _ := utf8.DecodeRuneInString(rest[len(e.name):])
					if unicode.IsLetter(nr) || unicode.IsNumber(nr) || unicode.IsMark(nr) || nr == '_' || nr == '-' {
						continue
					}
				}
				if e.id == "" {
					break
				}
				out.WriteString(format(e.name, e.id))
				if !seenID[e.id] {
					seenID[e.id] = true
					matchedIDs = append(matchedIDs, e.id)
				}
				i += 1 + len(e.name)
				replaced = true
				break
			}
			if replaced {
				continue
			}
		}

		r, sz := utf8.DecodeRuneInString(text[i:])
		out.WriteRune(r)
		i += sz
	}

	return out.String(), matchedIDs
}
