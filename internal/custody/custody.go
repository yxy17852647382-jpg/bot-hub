package custody

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/agent-bridge/bot-hub/internal/config"
	"github.com/agent-bridge/bot-hub/internal/dingtalk"
	"github.com/agent-bridge/bot-hub/internal/executor"
	"github.com/agent-bridge/bot-hub/internal/feishu"
	"github.com/agent-bridge/bot-hub/internal/im"
	"github.com/agent-bridge/bot-hub/internal/router"
	"github.com/agent-bridge/bot-hub/internal/store"
	"github.com/google/uuid"
)

type CandidateItem struct {
	ChatID       string `json:"chat_id"`
	ChatType     string `json:"chat_type"` // "p2p" | "group"
	Name         string `json:"name"`
	TargetOpenID string `json:"target_open_id,omitempty"`
	Source       string `json:"source"` // "feishu_user_chats" | "feishu_contact" | "bot_chats"
	Muted        bool   `json:"muted,omitempty"`
}

// Manager implements 100% pure-Go incremental personal Feishu custody using native
// Feishu OAuth Device Flow + OpenAPI (zero lark-cli, zero Node, zero Bun dependencies).
type Manager struct {
	cfg        *config.Config
	store      *store.Store
	router     *router.Router
	classifier *executor.Classifier
	oauth      *feishu.UserOAuthStore

	mu        sync.Mutex
	polling   bool
	dtPolling bool

	candMu      sync.RWMutex
	fsCands     []CandidateItem
	dtCands     []CandidateItem

	authMu       sync.RWMutex
	authSessions map[string]*feishu.UserDeviceAuthSession

	chatMetaMu   sync.RWMutex
	chatExternal map[string]bool

	dwsLogin *dingtalk.DWSLoginManager
}

func NewManager(cfg *config.Config, st *store.Store, rt *router.Router, cls *executor.Classifier) *Manager {
	m := &Manager{
		cfg:          cfg,
		store:        st,
		router:       rt,
		classifier:   cls,
		oauth:        feishu.NewUserOAuthStore(st.StateDir),
		authSessions: make(map[string]*feishu.UserDeviceAuthSession),
		chatExternal: make(map[string]bool),
		dwsLogin:     dingtalk.NewDWSLoginManager(),
	}
	rt.SetPersonalApprover(m)
	return m
}

func (m *Manager) hasBoundBot() bool {
	for _, b := range m.cfg.BotsSnapshot() {
		if im.NormalizePlatform(b.Platform) == im.PlatformFeishu && strings.TrimSpace(b.AppID) != "" && strings.TrimSpace(b.AppSecret) != "" {
			return true
		}
	}
	return false
}

func (m *Manager) effectiveBotGroupRole(bot config.BotConfig, rawChatID string) string {
	for _, g := range bot.Groups {
		if g.ChatID == rawChatID {
			return strings.TrimSpace(g.Role)
		}
	}
	role := strings.TrimSpace(bot.DefaultGroupRole)
	if role == "" && m.cfg != nil {
		role = strings.TrimSpace(m.cfg.Policy.DefaultGroupRole)
	}
	if role == "" {
		role = "work_follow"
	}
	return role
}

// shouldYieldToBot reports whether a group @me message should be skipped by personal custody
// because an enabled bot on the same platform is already handling (or explicitly @mentioned by) it.
// If the bot is disabled or set to "ignore" in this group, personal custody does NOT yield.
func (m *Manager) shouldYieldToBot(platform, rawChatID, messageID, text string, mentions []feishu.Mention) bool {
	if messageID != "" {
		if m.router != nil && m.router.IsMessageInFlight(messageID) {
			return true
		}
		if m.store.HasBotHandledMessage(messageID) {
			return true
		}
	}
	want := im.NormalizePlatform(platform)
	lowText := strings.ToLower(text)
	for _, b := range m.cfg.BotsSnapshot() {
		if !b.IsEnabled() || im.NormalizePlatform(b.Platform) != want || strings.TrimSpace(b.AppID) == "" {
			continue
		}
		if m.effectiveBotGroupRole(b, rawChatID) == "ignore" {
			continue
		}
		bName := strings.TrimSpace(b.Name)
		for _, mt := range mentions {
			if b.BotOpenID != "" && mt.OpenID != "" && mt.OpenID == b.BotOpenID {
				return true
			}
			if bName != "" && strings.EqualFold(strings.TrimSpace(mt.Name), bName) {
				return true
			}
		}
		if bName != "" && strings.Contains(lowText, "@"+strings.ToLower(bName)) {
			return true
		}
	}
	return false
}

func (m *Manager) resolvePlatformBot(platform, botID string) (config.BotConfig, bool) {
	want := im.NormalizePlatform(platform)
	if strings.TrimSpace(botID) != "" {
		if b, ok := m.cfg.BotByID(botID); ok && im.NormalizePlatform(b.Platform) == want {
			return b, true
		}
	}
	bots := m.cfg.BotsSnapshot()
	var firstMatch *config.BotConfig
	for i := range bots {
		b := bots[i]
		if im.NormalizePlatform(b.Platform) != want || strings.TrimSpace(b.AppID) == "" {
			continue
		}
		if b.IsEnabled() {
			return b, true
		}
		if firstMatch == nil {
			cp := b
			firstMatch = &cp
		}
	}
	if firstMatch != nil {
		return *firstMatch, true
	}
	return config.BotConfig{}, false
}

func (m *Manager) oauthBot() (config.BotConfig, bool) {
	bots := m.cfg.BotsSnapshot()
	// First match the exact Feishu app that originally issued the stored OAuth token
	if snap := m.oauth.TokenSnapshot(); snap != nil && strings.TrimSpace(snap.AppID) != "" {
		for _, b := range bots {
			if im.NormalizePlatform(b.Platform) == im.PlatformFeishu && strings.TrimSpace(b.AppID) == strings.TrimSpace(snap.AppID) && strings.TrimSpace(b.AppSecret) != "" {
				return b, true
			}
		}
	}
	pc := m.store.GetPersonalConfig()
	if pc.DefaultBotID != "" {
		if b, ok := m.cfg.BotByID(pc.DefaultBotID); ok && im.NormalizePlatform(b.Platform) == im.PlatformFeishu && b.AppID != "" && b.AppSecret != "" {
			return b, true
		}
	}
	for _, b := range bots {
		if im.NormalizePlatform(b.Platform) == im.PlatformFeishu && strings.TrimSpace(b.AppID) != "" && strings.TrimSpace(b.AppSecret) != "" {
			return b, true
		}
	}
	return config.BotConfig{}, false
}

func (m *Manager) DingTalkAccountStatus(ctx context.Context) dingtalk.DWSAccountStatus {
	return dingtalk.QueryDWSStatus(ctx, dingtalk.DetectDWSBinary(m.cfg))
}

func (m *Manager) StartDingTalkLogin() (*dingtalk.DWSLoginSession, error) {
	return m.dwsLogin.StartLogin(dingtalk.DetectDWSBinary(m.cfg))
}

func (m *Manager) GetDingTalkLoginSession(id string) (*dingtalk.DWSLoginSession, bool) {
	return m.dwsLogin.GetSession(id)
}

func (m *Manager) LogoutDingTalk(ctx context.Context) error {
	return dingtalk.DWSLogout(ctx, dingtalk.DetectDWSBinary(m.cfg))
}

func (m *Manager) SyncDingTalkChats(ctx context.Context) ([]CandidateItem, error) {
	bin := dingtalk.DetectDWSBinary(m.cfg)
	items, err := dingtalk.DWSListConversations(ctx, bin)
	if err != nil {
		return nil, err
	}
	pc := m.store.GetPersonalConfigFor("dingtalk")
	out := make([]CandidateItem, 0, len(items))
	for _, it := range items {
		if pc.ExcludeMuted && it.Muted {
			continue
		}
		out = append(out, CandidateItem{
			ChatID:   "dt:" + it.ChatID,
			ChatType: it.ChatType,
			Name:     it.Name,
			Source:   "dingtalk_dws",
			Muted:    it.Muted,
		})
	}
	m.candMu.Lock()
	m.dtCands = out
	m.candMu.Unlock()
	return out, nil
}

func (m *Manager) AccountStatus() feishu.UserAccountStatus {
	return m.oauth.Status()
}

func (m *Manager) Logout() error {
	return m.oauth.Logout()
}

// StartOAuthLogin initiates Feishu RFC 8628 QR/browser login for the owner's personal Feishu account.
func (m *Manager) StartOAuthLogin() (*feishu.UserDeviceAuthSession, error) {
	bot, ok := m.oauthBot()
	if !ok {
		return nil, fmt.Errorf("请先绑定至少一个带 App ID 与 App Secret 的飞书机器人")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	deviceCode, verifyURL, userCode, qrURI, interval, expiresIn, err := m.oauth.StartDeviceAuth(ctx, bot.AppID, bot.AppSecret, bot.Brand)
	if err != nil {
		return nil, err
	}
	id := "poauth-" + strings.ReplaceAll(uuid.New().String(), "-", "")[:10]
	sess := &feishu.UserDeviceAuthSession{
		ID:           id,
		Status:       "qr_ready",
		VerifyURL:    verifyURL,
		UserCode:     userCode,
		QRPNGDataURI: qrURI,
		ExpiresIn:    expiresIn,
	}
	m.authMu.Lock()
	m.authSessions[id] = sess
	m.authMu.Unlock()

	go func() {
		pollCtx, pollCancel := context.WithTimeout(context.Background(), time.Duration(expiresIn+10)*time.Second)
		defer pollCancel()
		_, pErr := m.oauth.PollDeviceToken(pollCtx, bot.AppID, bot.AppSecret, bot.Brand, deviceCode, interval, expiresIn)
		m.authMu.Lock()
		if pErr != nil {
			sess.Status = "failed"
			sess.Error = pErr.Error()
		} else {
			sess.Status = "succeeded"
			st := m.oauth.Status()
			sess.Account = &st
		}
		m.authMu.Unlock()
	}()
	return sess, nil
}

func (m *Manager) GetOAuthSession(id string) (*feishu.UserDeviceAuthSession, bool) {
	m.authMu.RLock()
	defer m.authMu.RUnlock()
	s, ok := m.authSessions[id]
	if !ok {
		return nil, false
	}
	cp := *s
	return &cp, true
}

func (m *Manager) Start(ctx context.Context) {
	// Independent polling loop for Feishu personal custody
	go func() {
		for {
			pc := m.store.GetPersonalConfigFor("feishu")
			interval := time.Duration(pc.PollIntervalSeconds) * time.Second
			if interval < 5*time.Second {
				interval = 30 * time.Second
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(interval):
				if m.store.GetPersonalConfigFor("feishu").Enabled && m.hasBoundBot() && m.oauth.Status().LoggedIn {
					_, _ = m.PollOnce(ctx)
				}
			}
		}
	}()
	// Independent polling loop for DingTalk personal custody
	go func() {
		for {
			pc := m.store.GetPersonalConfigFor("dingtalk")
			interval := time.Duration(pc.PollIntervalSeconds) * time.Second
			if interval < 5*time.Second {
				interval = 30 * time.Second
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(interval):
				if m.store.GetPersonalConfigFor("dingtalk").Enabled && m.DingTalkAccountStatus(ctx).LoggedIn {
					_, _ = m.PollDingTalkOnce(ctx)
				}
			}
		}
	}()
}

// ListCandidatesFor returns synced chats/groups scoped to platform ("feishu" | "dingtalk").
func (m *Manager) ListCandidatesFor(ctx context.Context, platform, query, chatType string, forceRefresh bool) ([]CandidateItem, error) {
	if strings.EqualFold(strings.TrimSpace(platform), "dingtalk") {
		m.candMu.RLock()
		base := append([]CandidateItem(nil), m.dtCands...)
		m.candMu.RUnlock()
		if forceRefresh || len(base) == 0 {
			synced, err := m.SyncDingTalkChats(ctx)
			if err != nil {
				return nil, err
			}
			base = synced
		}
		qRaw := strings.TrimSpace(query)
		q := strings.ToLower(qRaw)
		out := make([]CandidateItem, 0, len(base)+8)
		seen := map[string]bool{}
		for _, it := range base {
			if chatType != "" && it.ChatType != chatType {
				continue
			}
			if q != "" && !strings.Contains(strings.ToLower(it.Name), q) && !strings.Contains(strings.ToLower(it.ChatID), q) {
				continue
			}
			if !seen[it.ChatID] {
				seen[it.ChatID] = true
				out = append(out, it)
			}
		}
		if qRaw != "" && (chatType == "" || chatType == "p2p") {
			bin := dingtalk.DetectDWSBinary(m.cfg)
			if users, err := dingtalk.DWSSearchUsers(ctx, bin, qRaw); err == nil {
				for _, u := range users {
					cid := "dt:" + u.ChatID
					if seen[cid] {
						continue
					}
					seen[cid] = true
					out = append(out, CandidateItem{
						ChatID:   cid,
						ChatType: "p2p",
						Name:     u.Name,
						Source:   "dingtalk_contact",
					})
				}
			}
		}
		return out, nil
	}
	return m.ListCandidates(ctx, query, chatType, forceRefresh)
}

// ListCandidates returns synced personal Feishu chats/groups and optional live contact search matches.
// chatType can be "", "p2p", or "group".
func (m *Manager) ListCandidates(ctx context.Context, query, chatType string, forceRefresh bool) ([]CandidateItem, error) {
	m.candMu.RLock()
	base := append([]CandidateItem(nil), m.fsCands...)
	m.candMu.RUnlock()

	if forceRefresh || len(base) == 0 {
		synced, err := m.SyncChats(ctx)
		if err != nil && len(base) == 0 {
			return nil, err
		}
		if len(synced) > 0 || forceRefresh {
			base = synced
		}
	}
	q := strings.TrimSpace(query)
	ct := strings.ToLower(strings.TrimSpace(chatType))
	out := make([]CandidateItem, 0, len(base)+10)
	seen := map[string]struct{}{}
	ql := strings.ToLower(q)
	for _, it := range base {
		if ct != "" && it.ChatType != ct {
			continue
		}
		if ql != "" && !strings.Contains(strings.ToLower(it.Name), ql) && !strings.Contains(strings.ToLower(it.ChatID), ql) && !strings.Contains(strings.ToLower(it.TargetOpenID), ql) {
			continue
		}
		k := it.ChatID + "|" + it.TargetOpenID
		if _, ok := seen[k]; !ok {
			seen[k] = struct{}{}
			out = append(out, it)
		}
	}

	if ct == "" || ct == "p2p" {
		if rules, err := m.store.ListPersonalRulesFor("feishu"); err == nil {
			for _, r := range rules {
				if r.ChatType != "p2p" || r.TargetOpenID == "" {
					continue
				}
				if ql != "" && !strings.Contains(strings.ToLower(r.Name), ql) && !strings.Contains(strings.ToLower(r.TargetOpenID), ql) {
					continue
				}
				it := CandidateItem{
					ChatID:       r.ChatID,
					ChatType:     "p2p",
					Name:         r.Name,
					TargetOpenID: r.TargetOpenID,
					Source:       "personal_rules",
				}
				k := it.ChatID + "|" + it.TargetOpenID
				if _, ok := seen[k]; !ok {
					seen[k] = struct{}{}
					out = append(out, it)
				}
			}
		}
	}

	if q != "" && (ct == "" || ct == "p2p") {
		if bot, ok := m.oauthBot(); ok {
			if tok, brand, err := m.oauth.ValidAccessToken(ctx, bot.AppID, bot.AppSecret); err == nil {
				if contacts, err := m.oauth.SearchUsers(ctx, tok, brand, q); err == nil {
					for _, c := range contacts {
						it := CandidateItem{
							ChatID:       c.ChatID,
							ChatType:     "p2p",
							Name:         c.Name,
							TargetOpenID: c.OpenID,
							Source:       "feishu_contact",
						}
						k := it.ChatID + "|" + it.TargetOpenID
						if _, ok := seen[k]; !ok {
							seen[k] = struct{}{}
							out = append(out, it)
						}
					}
				}
			}
		}
	}
	return out, nil
}

// SyncChats fetches the owner's personal Feishu chats/groups via native User OpenAPI (with Feishu bot fallback).
func (m *Manager) SyncChats(ctx context.Context) ([]CandidateItem, error) {
	var all []CandidateItem
	seen := map[string]struct{}{}
	add := func(it CandidateItem) {
		if it.ChatID == "" || strings.HasPrefix(it.ChatID, "dt:") {
			return
		}
		if _, ok := seen[it.ChatID]; !ok {
			seen[it.ChatID] = struct{}{}
			all = append(all, it)
		}
	}

	if bot, ok := m.oauthBot(); ok {
		if tok, brand, err := m.oauth.ValidAccessToken(ctx, bot.AppID, bot.AppSecret); err == nil {
			if chats, err := m.oauth.ListUserChats(ctx, tok, brand); err == nil {
				for _, c := range chats {
					add(CandidateItem{
						ChatID:       c.ChatID,
						ChatType:     c.ChatType,
						Name:         c.Name,
						TargetOpenID: c.OpenID,
						Source:       "feishu_user_chats",
					})
				}
			}
		}
	}
	if client := m.router.AnyBotClientForPlatform(im.PlatformFeishu); client != nil {
		if chats, err := client.ListChats(ctx); err == nil {
			for _, c := range chats {
				ct := "group"
				if c.ChatMode == "p2p" {
					ct = "p2p"
				}
				add(CandidateItem{
					ChatID:   c.ChatID,
					ChatType: ct,
					Name:     c.Name,
					Source:   "bot_chats",
				})
			}
		}
	}

	m.candMu.Lock()
	m.fsCands = all
	m.candMu.Unlock()
	return all, nil
}

// PollOnce runs one incremental check for personal DMs & @me group mentions via pure-Go Feishu OpenAPI.
func (m *Manager) PollOnce(ctx context.Context) (map[string]any, error) {
	if !m.hasBoundBot() {
		return map[string]any{"ok": false, "error": "请先绑定至少一个飞书机器人"}, nil
	}
	bot, ok := m.oauthBot()
	if !ok {
		return map[string]any{"ok": false, "error": "缺少可用的飞书应用凭证"}, nil
	}
	tok, brand, err := m.oauth.ValidAccessToken(ctx, bot.AppID, bot.AppSecret)
	if err != nil {
		return map[string]any{"ok": false, "error": err.Error()}, nil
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
	pollCutoff := float64(time.Now().Unix())
	var nextDMCursor, nextGroupCursor *float64

	snap := m.oauth.TokenSnapshot()
	ownerOpenID := ""
	if snap != nil && snap.OpenID != "" {
		ownerOpenID = snap.OpenID
	}
	if ownerOpenID == "" {
		ownerOpenID = bot.OwnerOpenID
	}

	rules, _ := m.store.ListPersonalRulesFor("feishu")
	ruleByChat := make(map[string]store.PersonalCustodyRule, len(rules))
	ruleByOpenID := make(map[string]store.PersonalCustodyRule, len(rules))
	for _, r := range rules {
		if r.ChatID != "" {
			ruleByChat[r.ChatID] = r
		}
		if r.ChatType == "p2p" && r.TargetOpenID != "" {
			ruleByOpenID[r.TargetOpenID] = r
		}
	}

	var allItems []feishu.UserSearchMessage
	var lastErr error

	if pc.DMEnabled {
		since := time.Now().Add(-5 * time.Minute)
		if pc.LastDMCursorTs > 0 {
			since = time.Unix(int64(pc.LastDMCursorTs)-5, 0)
		}
		items, err := m.oauth.SearchPersonalMessages(ctx, tok, brand, "p2p", ownerOpenID, false, since)
		if err != nil {
			lastErr = err
		} else {
			allItems = append(allItems, items...)
			v := pollCutoff
			nextDMCursor = &v
		}
	}

	if pc.GroupAtEnabled {
		since := time.Now().Add(-5 * time.Minute)
		if pc.LastGroupCursorTs > 0 {
			since = time.Unix(int64(pc.LastGroupCursorTs)-5, 0)
		}
		items, err := m.oauth.SearchPersonalMessages(ctx, tok, brand, "group", ownerOpenID, true, since)
		if err != nil {
			lastErr = err
		} else {
			allItems = append(allItems, items...)
			v := pollCutoff
			nextGroupCursor = &v
		}
	}

	if lastErr != nil && len(allItems) == 0 {
		errMsg := fmt.Sprintf("拉取个人消息失败: %v", lastErr)
		_ = m.store.UpdatePersonalRuntimeState("feishu", pollCutoff, nextDMCursor, nextGroupCursor, errMsg)
		return map[string]any{"ok": false, "error": errMsg}, lastErr
	}

	clientForNames := m.router.BotClient(bot.BotID)
	created := 0
	for _, item := range allItems {
		if item.MessageID == "" || strings.TrimSpace(item.Text) == "" {
			continue
		}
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
		if m.store.IsPersonalMessageSeen(item.MessageID) {
			continue
		}
		if item.ChatType != "p2p" && m.shouldYieldToBot(im.PlatformFeishu, item.ChatID, item.MessageID, item.Text, item.Mentions) {
			m.store.MarkPersonalMessageSeen(item.MessageID, item.ChatID, item.ChatType)
			continue
		}

		// Resolve friendly names via bot client if available
		if clientForNames != nil {
			if item.SenderOpenID != "" && (item.SenderName == "" || item.SenderName == item.SenderOpenID) {
				item.SenderName = clientForNames.ResolveUserName(ctx, item.SenderOpenID)
			}
			if item.ChatID != "" && (item.ChatName == "" || item.ChatName == item.ChatID) {
				item.ChatName = clientForNames.ResolveChatName(ctx, item.ChatID)
			}
		}

		botID := pc.DefaultBotID
		mode := pc.DefaultDMMode
		allowCasual := pc.DMAllowCasual
		if item.ChatType != "p2p" {
			mode = pc.DefaultGroupMode
			allowCasual = pc.GroupAllowCasual
		}
		if rule, ok := ruleByChat[item.ChatID]; ok {
			if rule.Mode != "" {
				mode = rule.Mode
			}
			if rule.BotID != "" {
				botID = rule.BotID
			}
			allowCasual = rule.AllowCasual
		} else if item.ChatType == "p2p" {
			if rule, ok := ruleByOpenID[item.SenderOpenID]; ok {
				if rule.Mode != "" {
					mode = rule.Mode
				}
				if rule.BotID != "" {
					botID = rule.BotID
				}
				allowCasual = rule.AllowCasual
			}
		}
		if mode == "" || mode == "ignore" {
			m.store.MarkPersonalMessageSeen(item.MessageID, item.ChatID, item.ChatType)
			continue
		}

		execBot, ok := m.resolvePlatformBot(im.PlatformFeishu, botID)
		if !ok {
			execBot = bot
		}
		if !execBot.IsEnabled() {
			continue
		}
		needReply, summary, draftText, err := m.classifier.GeneratePersonalDraft(ctx, execBot, item.SenderName, item.ChatName, item.Text, allowCasual)
		if err != nil {
			// Do not mark seen on transient LLM error so next poll can retry
			continue
		}
		if !needReply || strings.TrimSpace(draftText) == "" {
			m.store.MarkPersonalMessageSeen(item.MessageID, item.ChatID, item.ChatType)
			_ = m.store.SaveMessage(store.MessageRecord{
				ChatID:           item.ChatID,
				ChatName:         item.ChatName,
				ChatType:         item.ChatType,
				SenderOpenID:     item.SenderOpenID,
				SenderName:       item.SenderName,
				TriggerMessageID: item.MessageID,
				TriggerText:      item.Text,
				Route:            "personal",
				Status:           "done",
				Note:             "个人托管 · 判定无需回复",
				BotID:            execBot.BotID,
			})
			continue
		}

		if mode == "todo" {
			t, tErr := m.store.CreateTodo(store.Todo{
				BotID:            execBot.BotID,
				Title:            summary,
				Note:             fmt.Sprintf("来自个人消息托管：%s（%s）\n原文：%s", item.SenderName, item.ChatName, item.Text),
				SourceChatID:     item.ChatID,
				SourceChatName:   item.ChatName,
				SourceChatType:   item.ChatType,
				TriggerMessageID: item.MessageID,
			})
			if tErr != nil {
				continue
			}
			m.store.MarkPersonalMessageSeen(item.MessageID, item.ChatID, item.ChatType)
			created++
			_ = m.store.SaveMessage(store.MessageRecord{
				ChatID:           item.ChatID,
				ChatName:         item.ChatName,
				ChatType:         item.ChatType,
				SenderOpenID:     item.SenderOpenID,
				SenderName:       item.SenderName,
				TriggerMessageID: item.MessageID,
				TriggerText:      item.Text,
				Route:            "personal",
				Status:           "done",
				Note:             fmt.Sprintf("个人托管 · 已收入待跟进 %s · %s", t.TodoID, summary),
				BotID:            execBot.BotID,
			})
			continue
		}

		isExternal, metaName := m.inspectFeishuChatMeta(ctx, tok, brand, item.ChatID)
		if metaName != "" && (item.ChatName == "" || item.ChatName == item.ChatID) {
			item.ChatName = metaName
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
			BotID:                execBot.BotID,
			BotName:              execBot.Name,
			AnalysisSummary:      summary,
			DraftText:            draftText,
			Status:               "pending",
			Mode:                 mode,
			ChatAppLink:          feishu.ChatAppLink(brand, item.ChatID),
			IsExternal:           isExternal,
		})
		if err != nil {
			continue
		}
		m.store.MarkPersonalMessageSeen(item.MessageID, item.ChatID, item.ChatType)
		created++

		if mode == "draft_todo" {
			_, _ = m.store.CreateTodo(store.Todo{
				BotID:            execBot.BotID,
				Title:            summary,
				Note:             fmt.Sprintf("来自个人消息托管（草稿 %s）：%s（%s）\n原文：%s\n草稿：%s", draft.DraftID, item.SenderName, item.ChatName, item.Text, draftText),
				SourceChatID:     item.ChatID,
				SourceChatName:   item.ChatName,
				SourceChatType:   item.ChatType,
				TriggerMessageID: item.MessageID,
			})
		}

		msgStatus := "pending_approval"
		noteText := "个人托管 · " + summary
		if isExternal {
			noteText = "个人托管 · 外部会话（飞书接口限制代发，请复制草稿手动回复） · " + summary
			if client := m.router.BotClient(execBot.BotID); client != nil && execBot.OwnerOpenID != "" {
				detail := fmt.Sprintf("**对方消息**：%s\n\n**建议回复草稿**：\n%s", item.Text, draftText)
				card := feishu.BuildApprovalCard(draft.DraftID, "personal_reply_external", item.SenderName, item.ChatName, summary, detail, "pending")
				_, _ = client.SendCard(ctx, "open_id", execBot.OwnerOpenID, card)
			}
		} else if mode == "auto_reply" {
			if sendErr := m.SendApprovedDraft(ctx, draft.DraftID, ""); sendErr != nil {
				msgStatus = "failed"
				noteText = "个人托管 · " + summary + " · 自动代发失败：" + sendErr.Error()
			} else {
				msgStatus = "done"
			}
		} else if client := m.router.BotClient(execBot.BotID); client != nil && execBot.OwnerOpenID != "" {
			detail := fmt.Sprintf("**对方消息**：%s\n\n**建议回复草稿**：\n%s", item.Text, draftText)
			card := feishu.BuildApprovalCard(draft.DraftID, "personal_reply", item.SenderName, item.ChatName, summary, detail, "pending")
			_, _ = client.SendCard(ctx, "open_id", execBot.OwnerOpenID, card)
		}
		_ = m.store.SaveMessage(store.MessageRecord{
			ChatID:           item.ChatID,
			ChatName:         item.ChatName,
			ChatType:         item.ChatType,
			SenderOpenID:     item.SenderOpenID,
			SenderName:       item.SenderName,
			TriggerMessageID: item.MessageID,
			TriggerText:      item.Text,
			Route:            "personal",
			Status:           msgStatus,
			ReplyText:        draftText,
			Note:             noteText,
			ApprovalID:       draft.DraftID,
			BotID:            execBot.BotID,
		})
	}

	errStr := ""
	if lastErr != nil {
		errStr = lastErr.Error()
	}
	_ = m.store.UpdatePersonalRuntimeState("feishu", pollCutoff, nextDMCursor, nextGroupCursor, errStr)
	return map[string]any{"ok": true, "checked": len(allItems), "created": created}, nil
}

// PollDingTalkOnce performs incremental personal DingTalk custody polling via official dws CLI.
func (m *Manager) PollDingTalkOnce(ctx context.Context) (map[string]any, error) {
	bin := dingtalk.DetectDWSBinary(m.cfg)
	st := dingtalk.QueryDWSStatus(ctx, bin)
	if !st.Installed || !st.LoggedIn {
		return map[string]any{"ok": false, "error": "请先安装并扫码登录钉钉 dws 个人账号"}, nil
	}

	m.mu.Lock()
	if m.dtPolling {
		m.mu.Unlock()
		return map[string]any{"ok": true, "platform": "dingtalk", "skipped": "already_polling"}, nil
	}
	m.dtPolling = true
	m.mu.Unlock()
	defer func() {
		m.mu.Lock()
		m.dtPolling = false
		m.mu.Unlock()
	}()

	pc := m.store.GetPersonalConfigFor("dingtalk")
	// Fix poll cutoff BEFORE querying & running LLM so messages arriving during LLM runs are never skipped
	pollCutoff := float64(time.Now().Unix())
	since := time.Now().Add(-5 * time.Minute)
	if pc.LastDMCursorTs > 0 {
		since = time.Unix(int64(pc.LastDMCursorTs)-5, 0)
	} else if pc.LastPollAt > 0 {
		since = time.Unix(int64(pc.LastPollAt)-5, 0)
	}
	items, err := dingtalk.DWSPollMessages(ctx, bin, since, pc.DMEnabled, pc.GroupAtEnabled)
	if err != nil {
		_ = m.store.UpdatePersonalRuntimeState("dingtalk", pollCutoff, nil, nil, err.Error())
		return map[string]any{"ok": false, "error": err.Error()}, err
	}
	rules, _ := m.store.ListPersonalRulesFor("dingtalk")
	ruleByChat := make(map[string]store.PersonalCustodyRule, len(rules))
	for _, r := range rules {
		if r.ChatID != "" {
			ruleByChat[r.ChatID] = r
		}
	}

	created := 0
	for _, it := range items {
		if it.MessageID == "" || strings.TrimSpace(it.Text) == "" {
			continue
		}
		if st.UserID != "" && it.SenderID == st.UserID {
			continue
		}
		seenKey := "dt:" + it.MessageID
		if m.store.IsPersonalMessageSeen(seenKey) {
			continue
		}
		scopedChatID := "dt:" + it.ChatID
		if it.ChatType != "p2p" && m.shouldYieldToBot(im.PlatformDingTalk, it.ChatID, it.MessageID, it.Text, nil) {
			m.store.MarkPersonalMessageSeen(seenKey, scopedChatID, it.ChatType)
			continue
		}
		botID := pc.DefaultBotID
		mode := pc.DefaultDMMode
		allowCasual := pc.DMAllowCasual
		if it.ChatType != "p2p" {
			mode = pc.DefaultGroupMode
			allowCasual = pc.GroupAllowCasual
		}
		if rule, ok := ruleByChat[scopedChatID]; ok {
			if rule.Mode != "" {
				mode = rule.Mode
			}
			if rule.BotID != "" {
				botID = rule.BotID
			}
			allowCasual = rule.AllowCasual
		}
		if mode == "" || mode == "ignore" {
			m.store.MarkPersonalMessageSeen(seenKey, scopedChatID, it.ChatType)
			continue
		}
		execBot, ok := m.resolvePlatformBot(im.PlatformDingTalk, botID)
		if !ok || !execBot.IsEnabled() {
			continue
		}
		needReply, summary, draftText, err := m.classifier.GeneratePersonalDraft(ctx, execBot, it.SenderName, it.ChatName, it.Text, allowCasual)
		if err != nil {
			continue
		}
		if !needReply || strings.TrimSpace(draftText) == "" {
			m.store.MarkPersonalMessageSeen(seenKey, scopedChatID, it.ChatType)
			continue
		}
		if mode == "todo" {
			t, tErr := m.store.CreateTodo(store.Todo{
				BotID:            execBot.BotID,
				Title:            summary,
				Note:             fmt.Sprintf("来自钉钉个人托管：%s（%s）\n原文：%s", it.SenderName, it.ChatName, it.Text),
				SourceChatID:     scopedChatID,
				SourceChatName:   it.ChatName,
				SourceChatType:   it.ChatType,
				TriggerMessageID: it.MessageID,
			})
			if tErr != nil {
				continue
			}
			m.store.MarkPersonalMessageSeen(seenKey, scopedChatID, it.ChatType)
			created++
			_ = m.store.SaveMessage(store.MessageRecord{
				ChatID:           scopedChatID,
				ChatName:         it.ChatName,
				ChatType:         it.ChatType,
				SenderOpenID:     it.SenderID,
				SenderName:       it.SenderName,
				TriggerMessageID: it.MessageID,
				TriggerText:      it.Text,
				Route:            "personal",
				Status:           "done",
				Note:             fmt.Sprintf("个人托管 · 已收入待跟进 %s · %s", t.TodoID, summary),
				BotID:            execBot.BotID,
			})
			continue
		}

		draft, err := m.store.CreatePersonalDraft(store.PersonalDraft{
			ChatID:               scopedChatID,
			ChatType:             it.ChatType,
			ChatName:             it.ChatName,
			SenderOpenID:         it.SenderID,
			SenderName:           it.SenderName,
			TopicTitle:           summary,
			TriggerMessageID:     it.MessageID,
			ReplyTargetMessageID: it.MessageID,
			TriggerText:          it.Text,
			BotID:                execBot.BotID,
			BotName:              execBot.Name,
			AnalysisSummary:      summary,
			DraftText:            draftText,
			Status:               "pending",
			Mode:                 mode,
		})
		if err != nil {
			continue
		}
		m.store.MarkPersonalMessageSeen(seenKey, scopedChatID, it.ChatType)
		created++

		if mode == "draft_todo" {
			_, _ = m.store.CreateTodo(store.Todo{
				BotID:            execBot.BotID,
				Title:            summary,
				Note:             fmt.Sprintf("来自钉钉个人托管（草稿 %s）：%s（%s）\n原文：%s\n草稿：%s", draft.DraftID, it.SenderName, it.ChatName, it.Text, draftText),
				SourceChatID:     scopedChatID,
				SourceChatName:   it.ChatName,
				SourceChatType:   it.ChatType,
				TriggerMessageID: it.MessageID,
			})
		}

		msgStatus := "pending_approval"
		noteText := "个人托管 · " + summary
		if mode == "auto_reply" {
			if sendErr := m.SendApprovedDraft(ctx, draft.DraftID, ""); sendErr != nil {
				msgStatus = "failed"
				noteText = "个人托管 · " + summary + " · 自动代发失败：" + sendErr.Error()
			} else {
				msgStatus = "done"
			}
		} else if client := m.router.BotClient(execBot.BotID); client != nil && execBot.OwnerOpenID != "" {
			detail := fmt.Sprintf("**对方消息**：%s\n\n**建议回复草稿**：\n%s", it.Text, draftText)
			card := feishu.BuildApprovalCard(draft.DraftID, "personal_reply", it.SenderName, it.ChatName, summary, detail, "pending")
			_, _ = client.SendCard(ctx, "open_id", execBot.OwnerOpenID, card)
		}
		_ = m.store.SaveMessage(store.MessageRecord{
			ChatID:           scopedChatID,
			ChatName:         it.ChatName,
			ChatType:         it.ChatType,
			SenderOpenID:     it.SenderID,
			SenderName:       it.SenderName,
			TriggerMessageID: it.MessageID,
			TriggerText:      it.Text,
			Route:            "personal",
			Status:           msgStatus,
			ReplyText:        draftText,
			Note:             noteText,
			ApprovalID:       draft.DraftID,
			BotID:            execBot.BotID,
		})
	}
	v := pollCutoff
	_ = m.store.UpdatePersonalRuntimeState("dingtalk", pollCutoff, &v, &v, "")
	return map[string]any{"ok": true, "platform": "dingtalk", "checked": len(items), "created": created}, nil
}

// SendPersonalMessage sends a message as the logged-in personal account (Feishu OAuth or DingTalk dws).
func (m *Manager) SendPersonalMessage(ctx context.Context, chatID, targetOpenID, text string) (string, error) {
	return m.SendPersonalReply(ctx, chatID, "", targetOpenID, "", text)
}

// SendPersonalReply sends or quotes-replies a message as the logged-in personal account.
// For group chats with replyToMsgID, prefers native message reply (Feishu /reply or DingTalk dws +messages-reply)
// and resolves plain-text @Name mentions in Feishu groups into real <at> tags.
func (m *Manager) SendPersonalReply(ctx context.Context, chatID, chatType, targetOpenID, replyToMsgID, text string) (string, error) {
	if strings.HasPrefix(chatID, "dt:") {
		rawCID := strings.TrimPrefix(chatID, "dt:")
		replyID := ""
		if chatType != "p2p" {
			replyID = strings.TrimSpace(replyToMsgID)
		}
		return dingtalk.DWSSendMessage(ctx, dingtalk.DetectDWSBinary(m.cfg), rawCID, replyID, text)
	}
	bot, ok := m.oauthBot()
	if !ok {
		return "", fmt.Errorf("缺少可用的飞书应用凭证")
	}
	tok, brand, err := m.oauth.ValidAccessToken(ctx, bot.AppID, bot.AppSecret)
	if err != nil {
		return "", err
	}
	if chatType != "p2p" && chatID != "" && !strings.HasPrefix(chatID, "open:") {
		selfOID := ""
		if snap := m.oauth.TokenSnapshot(); snap != nil {
			selfOID = snap.OpenID
		}
		text = m.oauth.ResolveGroupMentionsAsUser(ctx, tok, brand, chatID, selfOID, text)
		if rid := strings.TrimSpace(replyToMsgID); rid != "" {
			if mid, rErr := m.oauth.ReplyMessageAsUser(ctx, tok, brand, rid, text); rErr == nil {
				return mid, nil
			} else if feishu.IsExternalChatPermError(rErr) {
				return "", rErr
			}
		}
	}
	return m.oauth.SendMessageAsUser(ctx, tok, brand, chatID, targetOpenID, text)
}

func (m *Manager) inspectFeishuChatMeta(ctx context.Context, tok, brand, chatID string) (isExternal bool, chatName string) {
	cid := strings.TrimSpace(chatID)
	if cid == "" || strings.HasPrefix(cid, "dt:") || strings.HasPrefix(cid, "open:") {
		return false, ""
	}
	m.chatMetaMu.RLock()
	cached, ok := m.chatExternal[cid]
	m.chatMetaMu.RUnlock()
	if ok {
		return cached, ""
	}
	meta, err := m.oauth.GetChatMetaAsUser(ctx, tok, brand, cid)
	if err != nil {
		return false, ""
	}
	m.chatMetaMu.Lock()
	m.chatExternal[cid] = meta.External
	m.chatMetaMu.Unlock()
	return meta.External, meta.Name
}

func (m *Manager) SendApprovedDraft(ctx context.Context, draftID, overrideText string) error {
	d, claimed, err := m.store.ClaimPersonalDraft(draftID, "sending")
	if err != nil {
		return err
	}
	if d == nil {
		return fmt.Errorf("未找到草稿 %s", draftID)
	}
	if !claimed {
		return fmt.Errorf("草稿 %s 已处理（当前状态：%s），请勿重复发送", draftID, d.Status)
	}
	if d.IsExternal && !strings.HasPrefix(d.ChatID, "dt:") {
		_ = m.store.MarkPersonalDraftExternal(draftID)
		return fmt.Errorf("外部会话 · 飞书接口限制代发，请复制草稿到飞书手动回复")
	}
	text := strings.TrimSpace(overrideText)
	if text == "" {
		text = strings.TrimSpace(d.DraftText)
	}
	if text == "" {
		_ = m.store.UpdatePersonalDraftStatus(draftID, "pending", "", "", "草稿内容为空")
		return fmt.Errorf("草稿内容为空")
	}
	replyTarget := strings.TrimSpace(d.ReplyTargetMessageID)
	if replyTarget == "" {
		replyTarget = strings.TrimSpace(d.TriggerMessageID)
	}
	if _, err := m.SendPersonalReply(ctx, d.ChatID, d.ChatType, d.SenderOpenID, replyTarget, text); err != nil {
		if !strings.HasPrefix(d.ChatID, "dt:") && feishu.IsExternalChatPermError(err) {
			m.chatMetaMu.Lock()
			m.chatExternal[d.ChatID] = true
			m.chatMetaMu.Unlock()
			_ = m.store.MarkPersonalDraftExternal(draftID)
			return fmt.Errorf("外部会话 · 飞书接口限制代发，请复制草稿到飞书手动回复")
		}
		errMsg := fmt.Sprintf("代发失败: %v", err)
		_ = m.store.UpdatePersonalDraftStatus(draftID, "failed", "", "", errMsg)
		m.store.UpdateMessageStatusByApprovalID(draftID, "failed")
		return fmt.Errorf("%s", errMsg)
	}
	m.store.UpdateMessageStatusByApprovalID(draftID, "done")
	return m.store.UpdatePersonalDraftStatus(draftID, "sent", text, "", "")
}

func (m *Manager) MarkDraftManualSent(ctx context.Context, draftID, overrideText string) error {
	d, err := m.store.GetPersonalDraft(draftID)
	if err != nil {
		return err
	}
	if d == nil {
		return fmt.Errorf("未找到草稿 %s", draftID)
	}
	if d.Status != "pending" && d.Status != "approval_needed" && d.Status != "failed" {
		return fmt.Errorf("草稿 %s 已处理（当前状态：%s）", draftID, d.Status)
	}
	text := strings.TrimSpace(overrideText)
	if text == "" {
		text = strings.TrimSpace(d.DraftText)
	}
	m.store.UpdateMessageStatusByApprovalID(draftID, "done")
	return m.store.UpdatePersonalDraftStatus(draftID, "sent", text, "", "")
}

func (m *Manager) ConvertDraftToTodo(ctx context.Context, draftID string) (string, error) {
	d, claimed, err := m.store.ClaimPersonalDraft(draftID, "processing")
	if err != nil {
		return "", err
	}
	if d == nil {
		return "", fmt.Errorf("未找到草稿 %s", draftID)
	}
	if !claimed {
		return "", fmt.Errorf("草稿 %s 已处理（当前状态：%s）", draftID, d.Status)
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
		_ = m.store.UpdatePersonalDraftStatus(draftID, "pending", "", "", err.Error())
		return "", err
	}
	_ = m.store.UpdatePersonalDraftStatus(draftID, "todo", "", t.TodoID, "")
	m.store.UpdateMessageStatusByApprovalID(draftID, "done")
	return t.TodoID, nil
}

func (m *Manager) IgnoreDraft(ctx context.Context, draftID string) error {
	d, claimed, err := m.store.ClaimPersonalDraft(draftID, "ignored")
	if err != nil {
		return err
	}
	if d == nil {
		return fmt.Errorf("未找到草稿 %s", draftID)
	}
	if !claimed {
		return fmt.Errorf("草稿 %s 已处理（当前状态：%s）", draftID, d.Status)
	}
	m.store.UpdateMessageStatusByApprovalID(draftID, "done")
	return m.store.UpdatePersonalDraftStatus(draftID, "ignored", "", "", "")
}
