package custody

import (
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"strings"
	"sync"
	"time"

	"github.com/agent-bridge/bot-hub/internal/config"
	"github.com/agent-bridge/bot-hub/internal/executor"
	"github.com/agent-bridge/bot-hub/internal/feishu"
	"github.com/agent-bridge/bot-hub/internal/router"
	"github.com/agent-bridge/bot-hub/internal/store"
)

type CandidateItem struct {
	ChatID       string `json:"chat_id"`
	ChatType     string `json:"chat_type"` // "p2p" | "group"
	Name         string `json:"name"`
	TargetOpenID string `json:"target_open_id,omitempty"`
	Source       string `json:"source"` // "lark_user_chats" | "lark_contact" | "bot_chats"
	Muted        bool   `json:"muted,omitempty"`
}

// Manager implements built-in Go incremental personal Feishu custody (zero Bun subprocess required).
// Uses official `lark-cli` user identity for incremental DM & @me group polling, contact/chat candidate
// discovery (including contacts with no prior DM history), smart draft generation, and unified
// `personal_reply` interactive approval cards sent to the owner's DM window.
type Manager struct {
	cfg        *config.Config
	store      *store.Store
	router     *router.Router
	classifier *executor.Classifier

	mu      sync.Mutex
	polling bool

	candMu      sync.RWMutex
	cachedCands []CandidateItem
}

func NewManager(cfg *config.Config, st *store.Store, rt *router.Router, cls *executor.Classifier) *Manager {
	m := &Manager{
		cfg:        cfg,
		store:      st,
		router:     rt,
		classifier: cls,
	}
	rt.SetPersonalApprover(m)
	return m
}

func (m *Manager) hasBoundBot() bool {
	for _, b := range m.cfg.Bots {
		if strings.TrimSpace(b.AppID) != "" {
			return true
		}
	}
	return false
}

func (m *Manager) Start(ctx context.Context) {
	go func() {
		for {
			pc := m.store.GetPersonalConfig()
			interval := time.Duration(pc.PollIntervalSeconds) * time.Second
			if interval < 5*time.Second {
				interval = 30 * time.Second
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(interval):
				if m.store.GetPersonalConfig().Enabled && m.hasBoundBot() {
					_, _ = m.PollOnce(ctx)
				}
			}
		}
	}()
}

func (m *Manager) larkBin() string {
	if m.cfg.Binaries.LarkCLI != "" {
		return m.cfg.Binaries.LarkCLI
	}
	return config.DetectBinary("lark-cli")
}

// ListCandidates returns synced personal chats/groups and optional live contact search matches
// (so users can add special rules for contacts even if they have never DM'd before).
func (m *Manager) ListCandidates(ctx context.Context, query string) ([]CandidateItem, error) {
	m.candMu.RLock()
	base := append([]CandidateItem(nil), m.cachedCands...)
	m.candMu.RUnlock()

	if len(base) == 0 {
		synced, _ := m.SyncChats(ctx)
		base = synced
	}
	q := strings.TrimSpace(query)
	out := make([]CandidateItem, 0, len(base)+10)
	seen := map[string]struct{}{}
	ql := strings.ToLower(q)
	for _, it := range base {
		if ql != "" && !strings.Contains(strings.ToLower(it.Name), ql) && !strings.Contains(strings.ToLower(it.ChatID), ql) {
			continue
		}
		k := it.ChatID + "|" + it.TargetOpenID
		if _, ok := seen[k]; !ok {
			seen[k] = struct{}{}
			out = append(out, it)
		}
	}

	// Live contact search for users who haven't DM'd yet
	if q != "" {
		if bin := m.larkBin(); bin != "" {
			cmdCtx, cancel := context.WithTimeout(ctx, 12*time.Second)
			defer cancel()
			if raw, err := exec.CommandContext(cmdCtx, bin, "contact", "+search-user", "--as", "user", "--query", q, "--format", "json").Output(); err == nil {
				for _, u := range parseUserSearch(raw) {
					k := u.ChatID + "|" + u.TargetOpenID
					if _, ok := seen[k]; !ok {
						seen[k] = struct{}{}
						out = append(out, u)
					}
				}
			}
		}
	}
	return out, nil
}

// SyncChats refreshes both user-visible p2p/group chats (`lark-cli im +chat-list`) and bot-visible groups.
func (m *Manager) SyncChats(ctx context.Context) ([]CandidateItem, error) {
	pc := m.store.GetPersonalConfig()
	var merged []CandidateItem
	seen := map[string]struct{}{}
	add := func(it CandidateItem) {
		if it.ChatID == "" && it.TargetOpenID == "" {
			return
		}
		k := it.ChatID
		if k == "" {
			k = "open:" + it.TargetOpenID
		}
		if _, ok := seen[k]; ok {
			return
		}
		seen[k] = struct{}{}
		merged = append(merged, it)
	}

	if bin := m.larkBin(); bin != "" {
		args := []string{"im", "+chat-list", "--as", "user", "--types", "p2p,group", "--format", "json"}
		if pc.ExcludeMuted {
			args = append(args, "--exclude-muted")
		}
		cmdCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
		defer cancel()
		if raw, err := exec.CommandContext(cmdCtx, bin, args...).Output(); err == nil {
			for _, c := range parseChatList(raw) {
				add(c)
			}
		}
	}

	// Fallback / supplement with bot-visible group chats
	pb := m.cfg.PrimaryBot()
	if client := m.router.BotClient(pb.BotID); client != nil {
		if chats, err := client.ListChats(ctx); err == nil {
			for _, ch := range chats {
				add(CandidateItem{
					ChatID:   ch.ChatID,
					ChatType: "group",
					Name:     ch.Name,
					Source:   "bot_chats",
				})
			}
		}
	}

	m.candMu.Lock()
	m.cachedCands = merged
	m.candMu.Unlock()
	return merged, nil
}

// PollOnce performs incremental pull of recent personal DMs & @me group messages using ISO 8601 cursors.
func (m *Manager) PollOnce(ctx context.Context) (map[string]any, error) {
	if !m.hasBoundBot() {
		return map[string]any{"ok": false, "error": "请先绑定至少一个飞书机器人"}, nil
	}
	m.mu.Lock()
	if m.polling {
		m.mu.Unlock()
		return map[string]any{"ok": true, "skipped": "already_polling"}, nil
	}
	m.polling = true
	m.mu.Unlock()
	defer func() {
		m.mu.Lock()
		m.polling = false
		m.mu.Unlock()
	}()

	pc := m.store.GetPersonalConfig()
	now := float64(time.Now().Unix())
	pc.LastPollAt = now

	bin := m.larkBin()
	if bin == "" {
		pc.LastError = "未检测到 lark-cli，无法拉取个人飞书消息"
		_ = m.store.SavePersonalConfig(pc)
		return map[string]any{"ok": false, "error": pc.LastError}, fmt.Errorf("%s", pc.LastError)
	}

	rules, _ := m.store.ListPersonalRules()
	ruleByChat := make(map[string]store.PersonalCustodyRule, len(rules))
	ruleByOpenID := make(map[string]store.PersonalCustodyRule, len(rules))
	for _, r := range rules {
		if r.ChatID != "" {
			ruleByChat[r.ChatID] = r
		}
		if r.TargetOpenID != "" {
			ruleByOpenID[r.TargetOpenID] = r
		}
	}

	var allItems []polledMessage
	var lastErr error

	// 1. Incremental p2p DM messages
	if pc.DMEnabled {
		since := time.Now().Add(-5 * time.Minute)
		if pc.LastDMCursorTs > 0 {
			since = time.Unix(int64(pc.LastDMCursorTs)-5, 0)
		}
		items, err := m.searchMessages(ctx, bin, "p2p", false, since)
		if err != nil {
			lastErr = err
		} else {
			allItems = append(allItems, items...)
			pc.LastDMCursorTs = now
		}
	}

	// 2. Incremental @me group messages
	if pc.GroupAtEnabled {
		since := time.Now().Add(-5 * time.Minute)
		if pc.LastGroupCursorTs > 0 {
			since = time.Unix(int64(pc.LastGroupCursorTs)-5, 0)
		}
		items, err := m.searchMessages(ctx, bin, "group", true, since)
		if err != nil {
			lastErr = err
		} else {
			allItems = append(allItems, items...)
			pc.LastGroupCursorTs = now
		}
	}

	if lastErr != nil && len(allItems) == 0 {
		pc.LastError = fmt.Sprintf("拉取个人消息失败: %v", lastErr)
		_ = m.store.SavePersonalConfig(pc)
		return map[string]any{"ok": false, "error": pc.LastError}, lastErr
	}

	ownerOpenID := m.cfg.PrimaryBot().OwnerOpenID
	created := 0
	for _, item := range allItems {
		if item.MessageID == "" || strings.TrimSpace(item.Text) == "" {
			continue
		}
		// Never draft replies to bots, apps, system notifications, or our own messages.
		st := strings.ToLower(strings.TrimSpace(item.SenderType))
		if st == "bot" || st == "app" || st == "system" || strings.HasPrefix(item.SenderOpenID, "cli_") {
			continue
		}
		if ownerOpenID != "" && item.SenderOpenID == ownerOpenID {
			continue
		}
		if pc.IgnoreAtAll && item.ChatType != "p2p" && (strings.Contains(item.Text, "@所有人") || strings.Contains(item.Text, "@all")) {
			continue
		}
		if !m.store.MarkPersonalMessageSeen(item.MessageID, item.ChatID, item.ChatType) {
			continue
		}

		botID := pc.DefaultBotID
		mode := pc.DefaultDMMode
		if item.ChatType != "p2p" {
			mode = pc.DefaultGroupMode
		}
		if rule, ok := ruleByChat[item.ChatID]; ok {
			if rule.Mode != "" {
				mode = rule.Mode
			}
			if rule.BotID != "" {
				botID = rule.BotID
			}
		} else if rule, ok := ruleByOpenID[item.SenderOpenID]; ok {
			if rule.Mode != "" {
				mode = rule.Mode
			}
			if rule.BotID != "" {
				botID = rule.BotID
			}
		}
		if mode == "" || mode == "ignore" {
			continue
		}

		bot, _ := m.cfg.BotByID(botID)
		needReply, summary, draftText, err := m.classifier.GeneratePersonalDraft(ctx, bot, item.SenderName, item.ChatName, item.Text)
		if err != nil || !needReply || strings.TrimSpace(draftText) == "" {
			continue
		}
		draft, err := m.store.CreatePersonalDraft(store.PersonalDraft{
			ChatID:               item.ChatID,
			ChatType:             item.ChatType,
			ChatName:             item.ChatName,
			SenderOpenID:         item.SenderOpenID,
			SenderName:           item.SenderName,
			TopicTitle:           summary,
			TriggerMessageID:     item.MessageID,
			ReplyTargetMessageID: item.MessageID,
			TriggerText:          item.Text,
			BotID:                bot.BotID,
			BotName:              bot.Name,
			AnalysisSummary:      summary,
			DraftText:            draftText,
			Status:               "pending",
			Mode:                 mode,
		})
		if err != nil {
			continue
		}
		created++

		if mode == "auto" {
			_ = m.SendApprovedDraft(ctx, draft.DraftID)
		} else if client := m.router.BotClient(bot.BotID); client != nil && bot.OwnerOpenID != "" {
			// Send personal reply card directly keyed by draft.DraftID (no duplicate write-approval row).
			detail := fmt.Sprintf("**对方消息**：%s\n\n**建议回复草稿**：\n%s", item.Text, draftText)
			card := feishu.BuildApprovalCard(draft.DraftID, "personal_reply", item.SenderName, item.ChatName, summary, detail, "pending")
			_, _ = client.SendCard(ctx, "open_id", bot.OwnerOpenID, card)
		}
	}

	pc.LastError = ""
	_ = m.store.SavePersonalConfig(pc)
	return map[string]any{"ok": true, "checked": len(allItems), "created": created}, nil
}

func (m *Manager) searchMessages(ctx context.Context, bin, chatType string, isAtMe bool, since time.Time) ([]polledMessage, error) {
	args := []string{
		"im", "+messages-search",
		"--as", "user",
		"--chat-type", chatType,
		"--start", since.Format(time.RFC3339),
		"--format", "json",
	}
	if isAtMe {
		args = append(args, "--is-at-me")
	}
	cmdCtx, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()
	out, err := exec.CommandContext(cmdCtx, bin, args...).CombinedOutput()
	if err != nil {
		return nil, fmt.Errorf("%v (%s)", err, strings.TrimSpace(string(out)))
	}
	return parseSearchMessages(out, chatType), nil
}

func (m *Manager) SendApprovedDraft(ctx context.Context, draftID string) error {
	d, err := m.store.GetPersonalDraft(draftID)
	if err != nil || d == nil {
		return fmt.Errorf("未找到草稿 %s", draftID)
	}
	text := strings.TrimSpace(d.DraftText)
	if text == "" {
		return fmt.Errorf("草稿内容为空")
	}
	bin := m.larkBin()
	if bin == "" {
		err := fmt.Errorf("未检测到 lark-cli，无法以本人身份发送")
		_ = m.store.UpdatePersonalDraftStatus(draftID, "failed", "", "", err.Error())
		return err
	}
	args := []string{"im", "+messages-send", "--as", "user", "--text", text}
	if d.ChatID != "" && !strings.HasPrefix(d.ChatID, "open:") {
		args = append(args, "--chat-id", d.ChatID)
	} else if d.SenderOpenID != "" {
		args = append(args, "--user-id", d.SenderOpenID)
	} else {
		return fmt.Errorf("缺少目标 chat_id 或 user_id")
	}
	cmdCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	out, err := exec.CommandContext(cmdCtx, bin, args...).CombinedOutput()
	if err != nil {
		errMsg := fmt.Sprintf("代发失败: %v (%s)", err, strings.TrimSpace(string(out)))
		_ = m.store.UpdatePersonalDraftStatus(draftID, "failed", "", "", errMsg)
		return fmt.Errorf("%s", errMsg)
	}
	return m.store.UpdatePersonalDraftStatus(draftID, "sent", text, "", "")
}

func (m *Manager) ConvertDraftToTodo(ctx context.Context, draftID string) (string, error) {
	d, err := m.store.GetPersonalDraft(draftID)
	if err != nil || d == nil {
		return "", fmt.Errorf("未找到草稿 %s", draftID)
	}
	t, err := m.store.CreateTodo(store.Todo{
		BotID:            d.BotID,
		Title:            d.TopicTitle,
		Note:             fmt.Sprintf("来自个人消息托管：%s（%s）\n原文：%s\n草稿：%s", d.SenderName, d.ChatName, d.TriggerText, d.DraftText),
		SourceChatID:     d.ChatID,
		SourceChatName:   d.ChatName,
		SourceChatType:   d.ChatType,
		TriggerMessageID: d.TriggerMessageID,
	})
	if err != nil {
		return "", err
	}
	_ = m.store.UpdatePersonalDraftStatus(draftID, "todo", "", t.TodoID, "")
	return t.TodoID, nil
}

func (m *Manager) IgnoreDraft(ctx context.Context, draftID string) error {
	return m.store.UpdatePersonalDraftStatus(draftID, "ignored", "", "", "")
}

type polledMessage struct {
	MessageID    string
	ChatID       string
	ChatType     string
	ChatName     string
	SenderOpenID string
	SenderName   string
	SenderType   string
	Text         string
}

func parseSearchMessages(raw []byte, defaultChatType string) []polledMessage {
	var parsed map[string]any
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil
	}
	var rawItems []any
	if data, ok := parsed["data"].(map[string]any); ok {
		for _, k := range []string{"items", "messages"} {
			if arr, ok := data[k].([]any); ok {
				rawItems = arr
				break
			}
		}
	}
	if rawItems == nil {
		for _, k := range []string{"items", "messages"} {
			if arr, ok := parsed[k].([]any); ok {
				rawItems = arr
				break
			}
		}
	}
	out := make([]polledMessage, 0, len(rawItems))
	for _, it := range rawItems {
		m, ok := it.(map[string]any)
		if !ok {
			continue
		}
		pm := polledMessage{
			MessageID:    strVal(m, "message_id"),
			ChatID:       strVal(m, "chat_id"),
			ChatType:     strVal(m, "chat_type"),
			ChatName:     strVal(m, "chat_name"),
			SenderOpenID: strVal(m, "sender_open_id"),
			SenderName:   strVal(m, "sender_name"),
			SenderType:   strVal(m, "sender_type"),
			Text:         strVal(m, "text"),
		}
		if pm.Text == "" {
			pm.Text = strVal(m, "content")
		}
		if sender, ok := m["sender"].(map[string]any); ok {
			if pm.SenderOpenID == "" {
				pm.SenderOpenID = strVal(sender, "open_id")
				if pm.SenderOpenID == "" {
					pm.SenderOpenID = strVal(sender, "id")
				}
			}
			if pm.SenderName == "" {
				pm.SenderName = strVal(sender, "name")
			}
			if pm.SenderType == "" {
				pm.SenderType = strVal(sender, "sender_type")
				if pm.SenderType == "" {
					pm.SenderType = strVal(sender, "type")
				}
			}
		}
		if pm.ChatType == "" {
			pm.ChatType = defaultChatType
		}
		if pm.MessageID != "" {
			out = append(out, pm)
		}
	}
	return out
}

func parseChatList(raw []byte) []CandidateItem {
	var parsed map[string]any
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil
	}
	var rawItems []any
	if data, ok := parsed["data"].(map[string]any); ok {
		for _, k := range []string{"items", "chats"} {
			if arr, ok := data[k].([]any); ok {
				rawItems = arr
				break
			}
		}
	}
	if rawItems == nil {
		for _, k := range []string{"items", "chats"} {
			if arr, ok := parsed[k].([]any); ok {
				rawItems = arr
				break
			}
		}
	}
	out := make([]CandidateItem, 0, len(rawItems))
	for _, it := range rawItems {
		m, ok := it.(map[string]any)
		if !ok {
			continue
		}
		cid := strVal(m, "chat_id")
		name := strVal(m, "name")
		ct := strVal(m, "chat_type")
		if ct == "" {
			ct = strVal(m, "chat_mode")
		}
		if ct != "p2p" {
			ct = "group"
		}
		if cid != "" {
			out = append(out, CandidateItem{
				ChatID:       cid,
				ChatType:     ct,
				Name:         name,
				TargetOpenID: strVal(m, "target_open_id"),
				Source:       "lark_user_chats",
			})
		}
	}
	return out
}

func parseUserSearch(raw []byte) []CandidateItem {
	var parsed map[string]any
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil
	}
	var rawItems []any
	if data, ok := parsed["data"].(map[string]any); ok {
		for _, k := range []string{"users", "items"} {
			if arr, ok := data[k].([]any); ok {
				rawItems = arr
				break
			}
		}
	}
	if rawItems == nil {
		for _, k := range []string{"users", "items"} {
			if arr, ok := parsed[k].([]any); ok {
				rawItems = arr
				break
			}
		}
	}
	out := make([]CandidateItem, 0, len(rawItems))
	for _, it := range rawItems {
		m, ok := it.(map[string]any)
		if !ok {
			continue
		}
		oid := strVal(m, "open_id")
		name := strVal(m, "name")
		if oid == "" {
			continue
		}
		out = append(out, CandidateItem{
			ChatID:       "open:" + oid,
			ChatType:     "p2p",
			Name:         name,
			TargetOpenID: oid,
			Source:       "lark_contact",
		})
	}
	return out
}

func strVal(m map[string]any, k string) string {
	s, _ := m[k].(string)
	return strings.TrimSpace(s)
}
