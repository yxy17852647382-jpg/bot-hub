package custody

import (
	"context"
	"fmt"
	"sort"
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

	candMu  sync.RWMutex
	fsCands []CandidateItem
	dtCands []CandidateItem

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

const personalBatchDebounce = 10 * time.Second

func truncateRunesCustody(s string, max int) string {
	r := []rune(strings.TrimSpace(s))
	if len(r) <= max {
		return string(r)
	}
	return string(r[:max]) + "…"
}

func isFeishuGroupAtAllOnly(item feishu.UserSearchMessage, ownerOpenID, ownerDisplayName string) bool {
	hasAtAll := false
	hasDirectOwner := false
	cleanOwnerName := strings.TrimSpace(ownerDisplayName)
	for _, mt := range item.Mentions {
		key := strings.TrimSpace(mt.Key)
		oid := strings.TrimSpace(mt.OpenID)
		name := strings.TrimSpace(mt.Name)
		if key == "@_all" || strings.EqualFold(oid, "all") || name == "所有人" || strings.EqualFold(name, "all") {
			hasAtAll = true
			continue
		}
		if ownerOpenID != "" && oid != "" && oid == ownerOpenID {
			hasDirectOwner = true
		} else if cleanOwnerName != "" && cleanOwnerName != "我" && name != "" && strings.EqualFold(name, cleanOwnerName) {
			hasDirectOwner = true
		}
	}
	if hasDirectOwner {
		return false
	}
	if hasAtAll {
		return true
	}
	if strings.Contains(item.ContentRaw, `"@_all"`) || strings.Contains(item.ContentRaw, `"user_id":"all"`) ||
		strings.Contains(item.Text, "@所有人") || strings.Contains(item.Text, "@_all") {
		if cleanOwnerName != "" && cleanOwnerName != "我" && strings.Contains(strings.ToLower(item.Text), "@"+strings.ToLower(cleanOwnerName)) {
			return false
		}
		return true
	}
	return false
}

func isDingTalkGroupAtAllOnly(text, ownerName string) bool {
	hasAtAll := strings.Contains(text, "@所有人")
	if !hasAtAll {
		low := strings.ToLower(text)
		if idx := strings.Index(low, "@all"); idx >= 0 {
			after := idx + len("@all")
			if after >= len(low) {
				hasAtAll = true
			} else {
				ch := low[after]
				hasAtAll = !((ch >= 'a' && ch <= 'z') || (ch >= '0' && ch <= '9') || ch == '_' || ch == '-' || ch == '.')
			}
		}
	}
	if !hasAtAll {
		return false
	}
	cleanOwner := strings.TrimSpace(ownerName)
	if cleanOwner != "" && cleanOwner != "我" && strings.Contains(strings.ToLower(text), "@"+strings.ToLower(cleanOwner)) {
		return false
	}
	return true
}

func formatChatContextPreview(lines []string, maxRunes int) string {
	if len(lines) == 0 {
		return ""
	}
	// Keep the most recent lines within maxRunes
	var kept []string
	total := 0
	for i := len(lines) - 1; i >= 0; i-- {
		ln := strings.TrimSpace(lines[i])
		if ln == "" {
			continue
		}
		rc := len([]rune(ln)) + 1
		if total > 0 && total+rc > maxRunes {
			break
		}
		kept = append(kept, ln)
		total += rc
	}
	for i, j := 0, len(kept)-1; i < j; i, j = i+1, j-1 {
		kept[i], kept[j] = kept[j], kept[i]
	}
	return strings.Join(kept, "\n")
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
	ownerDisplayName := ""
	if snap != nil && strings.TrimSpace(snap.UserName) != "" {
		ownerDisplayName = strings.TrimSpace(snap.UserName)
	}
	if ownerDisplayName == "" {
		ownerDisplayName = strings.TrimSpace(bot.OwnerName)
	}
	if ownerDisplayName == "" {
		ownerDisplayName = "我"
	}

	// Filter & group unseen incoming messages by chat_id so multi-message bursts are
	// combined into a single context-aware draft instead of fragmented per-line drafts.
	type feishuBatch struct {
		chatID   string
		chatType string
		items    []feishu.UserSearchMessage
	}
	batchOrder := make([]string, 0)
	batches := make(map[string]*feishuBatch)
	seenInPoll := make(map[string]bool)

	for _, item := range allItems {
		if item.MessageID == "" || seenInPoll[item.MessageID] {
			continue
		}
		hasMedia := len(feishu.ExtractMediaRefs(item.MessageType, item.ContentRaw)) > 0
		if strings.TrimSpace(item.Text) == "" && !hasMedia {
			continue
		}
		if strings.TrimSpace(item.Text) == "" {
			if item.MessageType == "file" {
				item.Text = "[文件]"
			} else {
				item.Text = "[图片]"
			}
		}
		seenInPoll[item.MessageID] = true
		st := strings.ToLower(strings.TrimSpace(item.SenderType))
		if st == "bot" || st == "app" || st == "system" || strings.HasPrefix(item.SenderOpenID, "cli_") {
			continue
		}
		if ownerOpenID != "" && item.SenderOpenID == ownerOpenID {
			continue
		}
		if pc.IgnoreAtAll && item.ChatType != "p2p" && isFeishuGroupAtAllOnly(item, ownerOpenID, ownerDisplayName) {
			continue
		}
		if m.store.IsPersonalMessageSeen(item.MessageID) {
			continue
		}
		if item.ChatType != "p2p" && m.shouldYieldToBot(im.PlatformFeishu, item.ChatID, item.MessageID, item.Text, item.Mentions) {
			m.store.MarkPersonalMessageSeen(item.MessageID, item.ChatID, item.ChatType)
			continue
		}
		cid := strings.TrimSpace(item.ChatID)
		if cid == "" {
			continue
		}
		b, ok := batches[cid]
		if !ok {
			b = &feishuBatch{chatID: cid, chatType: item.ChatType}
			batches[cid] = b
			batchOrder = append(batchOrder, cid)
		}
		b.items = append(b.items, item)
	}

	var deferDMCursor, deferGroupCursor float64
	markDefer := func(chatType string, earliestMs int64) {
		ts := pollCutoff - 15
		if earliestMs > 0 {
			ts = float64(earliestMs)/1000.0 - 3.0
		}
		if chatType == "p2p" {
			if deferDMCursor == 0 || ts < deferDMCursor {
				deferDMCursor = ts
			}
		} else {
			if deferGroupCursor == 0 || ts < deferGroupCursor {
				deferGroupCursor = ts
			}
		}
	}

	now := time.Now()
	created := 0
	for _, cid := range batchOrder {
		b := batches[cid]
		if len(b.items) == 0 {
			continue
		}
		sort.SliceStable(b.items, func(i, j int) bool {
			return b.items[i].CreateTimeMs < b.items[j].CreateTimeMs
		})
		earliest := b.items[0]
		latest := b.items[len(b.items)-1]

		// Short quiet-window debounce: if the latest message arrived <10s ago, wait for
		// the next poll cycle so multi-line bursts are aggregated before drafting.
		if latest.CreateTimeMs > 0 {
			age := now.Sub(time.UnixMilli(latest.CreateTimeMs))
			if age >= 0 && age < personalBatchDebounce {
				markDefer(b.chatType, earliest.CreateTimeMs)
				continue
			}
		}

		// Resolve friendly names
		senderOpenID := latest.SenderOpenID
		senderName := latest.SenderName
		chatName := latest.ChatName
		if clientForNames != nil {
			if senderOpenID != "" && (senderName == "" || senderName == senderOpenID) {
				senderName = clientForNames.ResolveUserNameInChat(ctx, cid, senderOpenID)
			}
			if b.chatType != "p2p" && (chatName == "" || chatName == cid) {
				chatName = clientForNames.ResolveChatName(ctx, cid)
			}
		}

		botID := pc.DefaultBotID
		mode := pc.DefaultDMMode
		allowCasual := pc.DMAllowCasual
		if b.chatType != "p2p" {
			mode = pc.DefaultGroupMode
			allowCasual = pc.GroupAllowCasual
		}
		if rule, ok := ruleByChat[cid]; ok {
			if rule.Mode != "" {
				mode = rule.Mode
			}
			if rule.BotID != "" {
				botID = rule.BotID
			}
			allowCasual = rule.AllowCasual
		} else if b.chatType == "p2p" {
			if rule, ok := ruleByOpenID[senderOpenID]; ok {
				if rule.Mode != "" {
					mode = rule.Mode
				}
				if rule.BotID != "" {
					botID = rule.BotID
				}
				allowCasual = rule.AllowCasual
			}
		}
		markBatchSeen := func() {
			for _, it := range b.items {
				m.store.MarkPersonalMessageSeen(it.MessageID, cid, b.chatType)
			}
		}
		if mode == "" || mode == "ignore" {
			markBatchSeen()
			continue
		}

		execBot, ok := m.resolvePlatformBot(im.PlatformFeishu, botID)
		if !ok {
			execBot = bot
		}
		if !execBot.IsEnabled() {
			continue
		}

		// Pull recent bidirectional conversation history for accurate context and owner-reply detection
		history, _ := m.oauth.ListChatMessagesAsUser(ctx, tok, brand, cid, 15)
		ownerRepliedAfter := false
		if ownerOpenID != "" && latest.CreateTimeMs > 0 {
			for _, h := range history {
				if h.SenderOpenID == ownerOpenID && h.CreateTimeMs > latest.CreateTimeMs {
					ownerRepliedAfter = true
					break
				}
			}
		}
		if ownerRepliedAfter {
			markBatchSeen()
			m.store.SupersedePendingDraftsForChat(cid, "", "主人已亲自回复")
			displayChat := chatName
			if b.chatType == "p2p" {
				displayChat = "个人私聊"
			}
			var texts []string
			for _, it := range b.items {
				texts = append(texts, strings.TrimSpace(it.Text))
			}
			_ = m.store.SaveMessage(store.MessageRecord{
				ChatID:           cid,
				ChatName:         displayChat,
				ChatType:         b.chatType,
				SenderOpenID:     senderOpenID,
				SenderName:       senderName,
				TriggerMessageID: latest.MessageID,
				TriggerText:      strings.Join(texts, "\n"),
				Route:            "personal",
				Status:           "done",
				Note:             "个人托管 · 主人已亲自回复，跳过起草",
				BotID:            execBot.BotID,
			})
			continue
		}

		// Build formatted bidirectional context preview
		ctxLines := make([]string, 0, len(history))
		nameMemo := map[string]string{}
		if senderOpenID != "" && senderName != "" && senderName != senderOpenID {
			nameMemo[senderOpenID] = senderName
		}
		for _, h := range history {
			who := h.SenderOpenID
			if ownerOpenID != "" && h.SenderOpenID == ownerOpenID {
				who = ownerDisplayName + "(我)"
			} else if cached, ok := nameMemo[h.SenderOpenID]; ok {
				who = cached
			} else if clientForNames != nil && h.SenderOpenID != "" {
				rn := strings.TrimSpace(clientForNames.ResolveUserNameInChat(ctx, cid, h.SenderOpenID))
				if rn != "" {
					nameMemo[h.SenderOpenID] = rn
					who = rn
				}
			}
			tPrefix := ""
			if h.CreateTimeMs > 0 {
				tPrefix = "[" + time.UnixMilli(h.CreateTimeMs).Format("15:04") + "] "
			}
			ctxLines = append(ctxLines, fmt.Sprintf("%s%s: %s", tPrefix, who, truncateRunesCustody(h.Text, 220)))
		}
		contextPreview := formatChatContextPreview(ctxLines, 1800)

		var combinedParts []string
		for _, it := range b.items {
			if t := strings.TrimSpace(it.Text); t != "" {
				combinedParts = append(combinedParts, t)
			}
		}
		combinedText := strings.Join(combinedParts, "\n")

		isExternal, metaName := m.inspectFeishuChatMeta(ctx, tok, brand, cid)
		if b.chatType == "p2p" {
			chatName = "个人私聊"
		} else if metaName != "" && (chatName == "" || chatName == cid) {
			chatName = metaName
		}

		// Download attachments from current batch messages and closely preceding media messages (within 3 min)
		attachDir := m.cfg.AttachmentsDir()
		var attachments []im.Attachment
		batchMsgIDs := make(map[string]struct{}, len(b.items))
		for _, it := range b.items {
			batchMsgIDs[it.MessageID] = struct{}{}
			if len(feishu.ExtractMediaRefs(it.MessageType, it.ContentRaw)) > 0 {
				atts := m.oauth.DownloadAttachmentsAsUser(ctx, tok, brand, it.MessageID, it.MessageType, it.ContentRaw, attachDir)
				attachments = append(attachments, atts...)
			}
		}
		// Also pick up up to 2 recent preceding media messages from history (e.g. user sent a screenshot, then asked a question)
		refMs := latest.CreateTimeMs
		if refMs <= 0 {
			refMs = time.Now().UnixMilli()
		}
		priorMediaDownloaded := 0
		for i := len(history) - 1; i >= 0 && priorMediaDownloaded < 2 && len(attachments) < 6; i-- {
			h := history[i]
			if _, inBatch := batchMsgIDs[h.MessageID]; inBatch {
				continue
			}
			if ownerOpenID != "" && h.SenderOpenID == ownerOpenID {
				continue
			}
			if h.CreateTimeMs > 0 {
				if h.CreateTimeMs > refMs {
					continue
				}
				if refMs-h.CreateTimeMs > int64(3*time.Minute/time.Millisecond) {
					break
				}
			}
			if len(feishu.ExtractMediaRefs(h.MessageType, h.ContentRaw)) > 0 {
				atts := m.oauth.DownloadAttachmentsAsUser(ctx, tok, brand, h.MessageID, h.MessageType, h.ContentRaw, attachDir)
				if len(atts) > 0 {
					attachments = append(attachments, atts...)
					priorMediaDownloaded++
				}
			}
		}
		attachments = im.MergeAttachments(attachments)
		if len(attachments) > 6 {
			attachments = attachments[:6]
		}

		needReply, summary, draftText, err := m.classifier.GeneratePersonalDraft(ctx, execBot, senderName, chatName, combinedText, contextPreview, attachments, allowCasual)
		if err != nil {
			// Do not mark seen on transient LLM error so next poll can retry
			continue
		}
		if !needReply || strings.TrimSpace(draftText) == "" {
			markBatchSeen()
			_ = m.store.SaveMessage(store.MessageRecord{
				ChatID:           cid,
				ChatName:         chatName,
				ChatType:         b.chatType,
				SenderOpenID:     senderOpenID,
				SenderName:       senderName,
				TriggerMessageID: latest.MessageID,
				TriggerText:      combinedText,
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
				Note:             fmt.Sprintf("来自个人消息托管：%s（%s）\n原文：%s", senderName, chatName, combinedText),
				SourceChatID:     cid,
				SourceChatName:   chatName,
				SourceChatType:   b.chatType,
				TriggerMessageID: latest.MessageID,
			})
			if tErr != nil {
				continue
			}
			markBatchSeen()
			created++
			_ = m.store.SaveMessage(store.MessageRecord{
				ChatID:           cid,
				ChatName:         chatName,
				ChatType:         b.chatType,
				SenderOpenID:     senderOpenID,
				SenderName:       senderName,
				TriggerMessageID: latest.MessageID,
				TriggerText:      combinedText,
				Route:            "personal",
				Status:           "done",
				Note:             fmt.Sprintf("个人托管 · 已收入待跟进 %s · %s", t.TodoID, summary),
				BotID:            execBot.BotID,
			})
			continue
		}

		draft, err := m.store.CreatePersonalDraft(store.PersonalDraft{
			ChatID:               cid,
			ChatType:             b.chatType,
			ChatName:             chatName,
			SenderOpenID:         senderOpenID,
			SenderName:           senderName,
			TopicTitle:           summary,
			TriggerMessageID:     latest.MessageID,
			ReplyTargetMessageID: latest.MessageID,
			TriggerText:          combinedText,
			ContextPreview:       contextPreview,
			BotID:                execBot.BotID,
			BotName:              execBot.Name,
			AnalysisSummary:      summary,
			DraftText:            draftText,
			Status:               "pending",
			Mode:                 mode,
			ChatAppLink:          feishu.ChatAppLink(brand, cid),
			IsExternal:           isExternal,
		})
		if err != nil {
			continue
		}
		markBatchSeen()
		m.store.SupersedePendingDraftsForChat(cid, draft.DraftID, "")
		created++

		if mode == "draft_todo" {
			_, _ = m.store.CreateTodo(store.Todo{
				BotID:            execBot.BotID,
				Title:            summary,
				Note:             fmt.Sprintf("来自个人消息托管（草稿 %s）：%s（%s）\n原文：%s\n草稿：%s", draft.DraftID, senderName, chatName, combinedText, draftText),
				SourceChatID:     cid,
				SourceChatName:   chatName,
				SourceChatType:   b.chatType,
				TriggerMessageID: latest.MessageID,
			})
		}

		msgStatus := "pending_approval"
		noteText := "个人托管 · " + summary
		if isExternal {
			noteText = "个人托管 · 外部会话（飞书接口限制代发，请复制草稿手动回复） · " + summary
			if client := m.router.BotClient(execBot.BotID); client != nil && execBot.OwnerOpenID != "" {
				detail := fmt.Sprintf("**对方消息**：%s\n\n**建议回复草稿**：\n%s", combinedText, draftText)
				card := feishu.BuildApprovalCard(draft.DraftID, "personal_reply_external", senderName, chatName, summary, detail, "pending")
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
			detail := fmt.Sprintf("**对方消息**：%s\n\n**建议回复草稿**：\n%s", combinedText, draftText)
			card := feishu.BuildApprovalCard(draft.DraftID, "personal_reply", senderName, chatName, summary, detail, "pending")
			_, _ = client.SendCard(ctx, "open_id", execBot.OwnerOpenID, card)
		}
		_ = m.store.SaveMessage(store.MessageRecord{
			ChatID:           cid,
			ChatName:         chatName,
			ChatType:         b.chatType,
			SenderOpenID:     senderOpenID,
			SenderName:       senderName,
			TriggerMessageID: latest.MessageID,
			TriggerText:      combinedText,
			Route:            "personal",
			Status:           msgStatus,
			ReplyText:        draftText,
			Note:             noteText,
			ApprovalID:       draft.DraftID,
			BotID:            execBot.BotID,
		})
	}

	// Never advance cursor past any debounced chat so the next poll picks up the full burst
	if deferDMCursor > 0 && (nextDMCursor == nil || deferDMCursor < *nextDMCursor) {
		v := deferDMCursor
		nextDMCursor = &v
	}
	if deferGroupCursor > 0 && (nextGroupCursor == nil || deferGroupCursor < *nextGroupCursor) {
		v := deferGroupCursor
		nextGroupCursor = &v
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
	// Query at least 3 minutes of recent history so bidirectional context and closely preceding
	// image messages (e.g. screenshot sent 30s before follow-up text) remain available across polls,
	// while triggerCursorMs ensures older unseen messages before the cursor are never re-triggered.
	triggerCursorMs := since.UnixMilli()
	querySince := since
	if histFloor := time.Now().Add(-3 * time.Minute); histFloor.Before(querySince) {
		querySince = histFloor
	}
	items, err := dingtalk.DWSPollMessages(ctx, bin, querySince, pc.DMEnabled, pc.GroupAtEnabled)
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

	// Keep bidirectional messages per chat for context & owner-reply detection
	chatHistory := make(map[string][]dingtalk.DWSMessage)
	for _, it := range items {
		if it.ChatID != "" && strings.TrimSpace(it.Text) != "" {
			chatHistory[it.ChatID] = append(chatHistory[it.ChatID], it)
		}
	}
	for cid := range chatHistory {
		sort.SliceStable(chatHistory[cid], func(i, j int) bool {
			return chatHistory[cid][i].CreateMs < chatHistory[cid][j].CreateMs
		})
	}

	ownerName := strings.TrimSpace(st.UserName)
	if ownerName == "" {
		ownerName = "我"
	}

	type dtBatch struct {
		rawCID   string
		chatType string
		items    []dingtalk.DWSMessage
	}
	batchOrder := make([]string, 0)
	batches := make(map[string]*dtBatch)
	for _, it := range items {
		if it.MessageID == "" || strings.TrimSpace(it.Text) == "" || it.ChatID == "" {
			continue
		}
		if st.UserID != "" && it.SenderID == st.UserID {
			continue
		}
		if it.CreateMs > 0 && it.CreateMs < triggerCursorMs {
			continue
		}
		if pc.IgnoreAtAll && it.ChatType != "p2p" && isDingTalkGroupAtAllOnly(it.Text, ownerName) {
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
		b, ok := batches[it.ChatID]
		if !ok {
			b = &dtBatch{rawCID: it.ChatID, chatType: it.ChatType}
			batches[it.ChatID] = b
			batchOrder = append(batchOrder, it.ChatID)
		}
		b.items = append(b.items, it)
	}

	var deferCursor float64
	now := time.Now()
	created := 0

	for _, rawCID := range batchOrder {
		b := batches[rawCID]
		if len(b.items) == 0 {
			continue
		}
		sort.SliceStable(b.items, func(i, j int) bool {
			return b.items[i].CreateMs < b.items[j].CreateMs
		})
		earliest := b.items[0]
		latest := b.items[len(b.items)-1]
		scopedChatID := "dt:" + rawCID

		if latest.CreateMs > 0 {
			age := now.Sub(time.UnixMilli(latest.CreateMs))
			if age >= 0 && age < personalBatchDebounce {
				ts := float64(earliest.CreateMs)/1000.0 - 3.0
				if deferCursor == 0 || ts < deferCursor {
					deferCursor = ts
				}
				continue
			}
		}

		markBatchSeen := func() {
			for _, it := range b.items {
				m.store.MarkPersonalMessageSeen("dt:"+it.MessageID, scopedChatID, b.chatType)
			}
		}

		botID := pc.DefaultBotID
		mode := pc.DefaultDMMode
		allowCasual := pc.DMAllowCasual
		if b.chatType != "p2p" {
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
			markBatchSeen()
			continue
		}
		execBot, ok := m.resolvePlatformBot(im.PlatformDingTalk, botID)
		if !ok || !execBot.IsEnabled() {
			continue
		}

		history := chatHistory[rawCID]
		ownerRepliedAfter := false
		if st.UserID != "" && latest.CreateMs > 0 {
			for _, h := range history {
				if h.SenderID == st.UserID && h.CreateMs > latest.CreateMs {
					ownerRepliedAfter = true
					break
				}
			}
		}
		var combinedParts []string
		for _, it := range b.items {
			if t := strings.TrimSpace(it.Text); t != "" {
				combinedParts = append(combinedParts, t)
			}
		}
		combinedText := strings.Join(combinedParts, "\n")
		chatName := latest.ChatName
		if b.chatType == "p2p" {
			chatName = "个人私聊"
		}

		if ownerRepliedAfter {
			markBatchSeen()
			m.store.SupersedePendingDraftsForChat(scopedChatID, "", "主人已亲自回复")
			_ = m.store.SaveMessage(store.MessageRecord{
				ChatID:           scopedChatID,
				ChatName:         chatName,
				ChatType:         b.chatType,
				SenderOpenID:     latest.SenderID,
				SenderName:       latest.SenderName,
				TriggerMessageID: latest.MessageID,
				TriggerText:      combinedText,
				Route:            "personal",
				Status:           "done",
				Note:             "个人托管 · 主人已亲自回复，跳过起草",
				BotID:            execBot.BotID,
			})
			continue
		}

		ctxLines := make([]string, 0, len(history))
		for _, h := range history {
			who := h.SenderName
			if st.UserID != "" && h.SenderID == st.UserID {
				who = ownerName + "(我)"
			}
			tPrefix := ""
			if h.CreateMs > 0 {
				tPrefix = "[" + time.UnixMilli(h.CreateMs).Format("15:04") + "] "
			}
			ctxLines = append(ctxLines, fmt.Sprintf("%s%s: %s", tPrefix, who, truncateRunesCustody(h.Text, 220)))
		}
		contextPreview := formatChatContextPreview(ctxLines, 1800)

		// Collect media-bearing message IDs from current batch + closely preceding messages (within 3 min)
		// and download them uniformly via official dws +messages-mget --download-resources.
		var mediaMsgIDs []string
		batchMsgIDs := make(map[string]struct{}, len(b.items))
		for _, it := range b.items {
			batchMsgIDs[it.MessageID] = struct{}{}
			if it.HasMedia {
				mediaMsgIDs = append(mediaMsgIDs, it.MessageID)
			}
		}
		refMs := latest.CreateMs
		if refMs <= 0 {
			refMs = time.Now().UnixMilli()
		}
		priorMediaPicked := 0
		for i := len(history) - 1; i >= 0 && priorMediaPicked < 2 && len(mediaMsgIDs) < 6; i-- {
			h := history[i]
			if _, inBatch := batchMsgIDs[h.MessageID]; inBatch {
				continue
			}
			if st.UserID != "" && h.SenderID == st.UserID {
				continue
			}
			if h.CreateMs > 0 {
				if h.CreateMs > refMs {
					continue
				}
				if refMs-h.CreateMs > int64(3*time.Minute/time.Millisecond) {
					break
				}
			}
			if h.HasMedia {
				mediaMsgIDs = append(mediaMsgIDs, h.MessageID)
				priorMediaPicked++
			}
		}
		var attachments []im.Attachment
		if len(mediaMsgIDs) > 0 {
			attachments = im.MergeAttachments(dingtalk.DWSDownloadMessageResources(ctx, bin, mediaMsgIDs, m.cfg.AttachmentsDir()))
			if len(attachments) > 6 {
				attachments = attachments[:6]
			}
		}

		needReply, summary, draftText, err := m.classifier.GeneratePersonalDraft(ctx, execBot, latest.SenderName, chatName, combinedText, contextPreview, attachments, allowCasual)
		if err != nil {
			continue
		}
		if !needReply || strings.TrimSpace(draftText) == "" {
			markBatchSeen()
			continue
		}
		if mode == "todo" {
			t, tErr := m.store.CreateTodo(store.Todo{
				BotID:            execBot.BotID,
				Title:            summary,
				Note:             fmt.Sprintf("来自钉钉个人托管：%s（%s）\n原文：%s", latest.SenderName, chatName, combinedText),
				SourceChatID:     scopedChatID,
				SourceChatName:   chatName,
				SourceChatType:   b.chatType,
				TriggerMessageID: latest.MessageID,
			})
			if tErr != nil {
				continue
			}
			markBatchSeen()
			created++
			_ = m.store.SaveMessage(store.MessageRecord{
				ChatID:           scopedChatID,
				ChatName:         chatName,
				ChatType:         b.chatType,
				SenderOpenID:     latest.SenderID,
				SenderName:       latest.SenderName,
				TriggerMessageID: latest.MessageID,
				TriggerText:      combinedText,
				Route:            "personal",
				Status:           "done",
				Note:             fmt.Sprintf("个人托管 · 已收入待跟进 %s · %s", t.TodoID, summary),
				BotID:            execBot.BotID,
			})
			continue
		}

		draft, err := m.store.CreatePersonalDraft(store.PersonalDraft{
			ChatID:               scopedChatID,
			ChatType:             b.chatType,
			ChatName:             chatName,
			SenderOpenID:         latest.SenderID,
			SenderName:           latest.SenderName,
			TopicTitle:           summary,
			TriggerMessageID:     latest.MessageID,
			ReplyTargetMessageID: latest.MessageID,
			TriggerText:          combinedText,
			ContextPreview:       contextPreview,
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
		markBatchSeen()
		m.store.SupersedePendingDraftsForChat(scopedChatID, draft.DraftID, "")
		created++

		if mode == "draft_todo" {
			_, _ = m.store.CreateTodo(store.Todo{
				BotID:            execBot.BotID,
				Title:            summary,
				Note:             fmt.Sprintf("来自钉钉个人托管（草稿 %s）：%s（%s）\n原文：%s\n草稿：%s", draft.DraftID, latest.SenderName, chatName, combinedText, draftText),
				SourceChatID:     scopedChatID,
				SourceChatName:   chatName,
				SourceChatType:   b.chatType,
				TriggerMessageID: latest.MessageID,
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
			detail := fmt.Sprintf("**对方消息**：%s\n\n**建议回复草稿**：\n%s", combinedText, draftText)
			card := feishu.BuildApprovalCard(draft.DraftID, "personal_reply", latest.SenderName, chatName, summary, detail, "pending")
			_, _ = client.SendCard(ctx, "open_id", execBot.OwnerOpenID, card)
		}
		_ = m.store.SaveMessage(store.MessageRecord{
			ChatID:           scopedChatID,
			ChatName:         chatName,
			ChatType:         b.chatType,
			SenderOpenID:     latest.SenderID,
			SenderName:       latest.SenderName,
			TriggerMessageID: latest.MessageID,
			TriggerText:      combinedText,
			Route:            "personal",
			Status:           msgStatus,
			ReplyText:        draftText,
			Note:             noteText,
			ApprovalID:       draft.DraftID,
			BotID:            execBot.BotID,
		})
	}
	v := pollCutoff
	if deferCursor > 0 && deferCursor < v {
		v = deferCursor
	}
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
