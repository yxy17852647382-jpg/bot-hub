package im

import (
	"sort"
	"strings"
	"unicode"
	"unicode/utf8"
)

type rosterEntry struct {
	name      string
	lowerName string
	id        string
	asciiOnly bool
}

func isASCIIWord(r rune) bool {
	return (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_'
}

func isEmailPrefixRune(r rune) bool {
	return isASCIIWord(r) || r == '.' || r == '+' || r == '-'
}

func isASCIIOnlyString(s string) bool {
	for _, r := range s {
		if r > unicode.MaxASCII {
			return false
		}
	}
	return true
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
		if name == "" || id == "" {
			continue
		}
		low := strings.ToLower(name)
		if low == "all" || name == "所有人" {
			continue
		}
		entries = append(entries, rosterEntry{
			name:      name,
			lowerName: low,
			id:        id,
			asciiOnly: isASCIIOnlyString(name),
		})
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
				if len(rest) < len(e.name) {
					continue
				}
				matched := strings.HasPrefix(rest, e.name)
				if !matched && e.asciiOnly {
					matched = strings.EqualFold(rest[:len(e.name)], e.name)
				}
				if !matched {
					continue
				}
				// Guard ASCII names from matching prefixes of longer ASCII tokens (e.g. @bot inside @bot-hub)
				if e.asciiOnly && len(rest) > len(e.name) {
					nr, _ := utf8.DecodeRuneInString(rest[len(e.name):])
					if isASCIIWord(nr) || nr == '-' {
						continue
					}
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
