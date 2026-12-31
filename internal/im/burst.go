package im

import (
	"maps"
	"strings"
	"time"
)

// 改编自 cc-connect platform/feishu/inbound_coalesce.go（MIT）。
// 实时收件按本机到达时间计时，轮询收件用平台原始时间重建相同的批次。
type Burst struct {
	start, Until time.Time
	hasText      bool
	targets      map[string]struct{}
}

func (b Burst) Accepts(m IncomingMessage, at time.Time) bool {
	if !at.Before(b.Until) || at.Before(b.start) {
		return false
	}
	return m.ChatType == "p2p" || len(m.Mentions) == 0 || len(b.targets) == 0 || maps.Equal(b.targets, mentionTargets(m))
}

func (b *Burst) Add(m IncomingMessage, at time.Time, mediaOnly bool, window time.Duration) {
	if b.start.IsZero() {
		b.start = at
	}
	if len(m.Mentions) > 0 {
		b.targets = mentionTargets(m)
	}
	b.hasText = b.hasText || !mediaOnly
	b.Until = at.Add(window)
	if window <= 0 {
		return
	}
	if !b.hasText {
		b.Until = b.start.Add(5 * time.Second)
	}
	if limit := b.start.Add(10 * time.Second); b.Until.After(limit) {
		b.Until = limit
	}
}

// 消息类型和真实提及来自平台，纯附件不包含额外的文字要求。
func (m IncomingMessage) MediaOnly() bool {
	switch m.MessageType {
	case "picture", "image", "file", "media", "video":
		return true
	case "text":
		if !strings.Contains(m.ContentRaw, "downloadCode") {
			return false
		}
	}
	text := strings.TrimSpace(m.Text)
	for _, v := range m.Mentions {
		if v.Name != "" {
			text = strings.TrimSpace(strings.TrimPrefix(text, "@"+v.Name))
		}
	}
	return text == "" || text == "[图片]" || text == "[文件]"
}

func mentionTargets(msg IncomingMessage) map[string]struct{} {
	targets := make(map[string]struct{}, len(msg.Mentions))
	for _, m := range msg.Mentions {
		if id := strings.TrimSpace(m.OpenID); id != "" {
			targets["id:"+id] = struct{}{}
		} else if name := strings.TrimSpace(m.Name); name != "" {
			targets["name:"+strings.ToLower(name)] = struct{}{}
		}
	}
	return targets
}
