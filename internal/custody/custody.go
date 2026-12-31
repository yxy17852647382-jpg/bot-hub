package custody

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/agent-bridge/bot-hub/internal/config"
	"github.com/agent-bridge/bot-hub/internal/dingtalk"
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
	cfg       *config.Config
	store     *store.Store
	router    *router.Router
	wake      chan struct{}
	groupWake chan struct{}
	oauth     *feishu.UserOAuthStore

	mu           sync.Mutex
	polling      bool
	dtPolling    bool
	fsDue, dtDue time.Time

	candMu  sync.RWMutex
	fsCands []CandidateItem
	dtCands []CandidateItem

	authMu       sync.RWMutex
	authSessions map[string]*feishu.UserDeviceAuthSession

	dwsLogin *dingtalk.DWSLoginManager
}

func NewManager(cfg *config.Config, st *store.Store, rt *router.Router) *Manager {
	m := &Manager{
		cfg:          cfg,
		store:        st,
		router:       rt,
		wake:         make(chan struct{}, 2),
		groupWake:    make(chan struct{}, 1),
		oauth:        feishu.NewUserOAuthStore(st.StateDir),
		authSessions: make(map[string]*feishu.UserDeviceAuthSession),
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

func (m *Manager) resolvePlatformBot(platform, botID string) (config.BotConfig, bool) {
	want := im.NormalizePlatform(platform)
	// 已指定的账号失效时不改用其他机器人的工作区。未指定时只选择同平台的有效主账号或唯一账号。
	if id := strings.TrimSpace(botID); id != "" {
		b, ok := m.cfg.BotByID(id)
		if !ok || b.BotID != id || im.NormalizePlatform(b.Platform) != want || strings.TrimSpace(b.AppID) == "" {
			return config.BotConfig{}, false
		}
		return b, true
	}
	var candidate config.BotConfig
	count := 0
	for _, b := range m.cfg.BotsSnapshot() {
		if im.NormalizePlatform(b.Platform) != want || strings.TrimSpace(b.AppID) == "" || !b.IsEnabled() {
			continue
		}
		if b.IsPrimary {
			return b, true
		}
		candidate = b
		count++
	}
	if count == 1 {
		return candidate, true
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
		return config.BotConfig{}, false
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

// 机器人只提供同步时机。个人托管必须用本人授权重新取得消息，不能借用机器人消息或扩大范围。
func (m *Manager) WakeGroup(mentions []im.Mention) {
	snap := m.oauth.TokenSnapshot()
	if snap == nil || !im.MentionsID(mentions, snap.OpenID) {
		return
	}
	select {
	case m.groupWake <- struct{}{}:
	default:
	}
}

func (m *Manager) Start(ctx context.Context) {
	m.startWorkers(ctx)
	go m.watchReviewCards(ctx)
	// 常规轮询保留配置周期，群内本人被点名时合并唤醒，减少等待。
	go func() {
		var last time.Time
		for ctx.Err() == nil {
			pc := m.store.GetPersonalConfigFor("feishu")
			interval := time.Duration(pc.PollIntervalSeconds) * time.Second
			if interval < 5*time.Second {
				interval = 30 * time.Second
			}
			var wake <-chan struct{}
			if pc.Enabled && pc.GroupAtEnabled {
				wake = m.groupWake
			}
			m.mu.Lock()
			interval = pollDelay(interval, m.fsDue)
			m.fsDue = time.Time{}
			m.mu.Unlock()
			timer := time.NewTimer(interval)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-wake:
				timer.Stop()
				select {
				case <-ctx.Done():
					return
				case <-time.After(min(interval, max(m.burstWindow()+time.Second, 5*time.Second-time.Since(last)))):
				}
			case <-timer.C:
			}
			if m.store.GetPersonalConfig().Enabled && m.hasBoundBot() && m.oauth.Status().LoggedIn {
				last = time.Now()
				_, _ = m.PollOnce(ctx)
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
			m.mu.Lock()
			interval = pollDelay(interval, m.dtDue)
			m.dtDue = time.Time{}
			m.mu.Unlock()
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
						ChatID:       cid,
						ChatType:     "p2p",
						Name:         u.Name,
						Source:       "dingtalk_contact",
						TargetOpenID: u.UserID,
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

// 平台搜索截止时间按秒取整，未收齐时下一轮只等到窗口结束。
func pollDelay(interval time.Duration, due time.Time) time.Duration {
	if due.IsZero() {
		return interval
	}
	return min(interval, max(time.Second, time.Until(due.Truncate(time.Second).Add(time.Second))))
}

func (m *Manager) burstWindow() time.Duration {
	return time.Duration(m.cfg.PolicySnapshot().DebounceSeconds * float64(time.Second))
}

// 轮询结果先按平台时间排序，再按与机器人相同的窗口分段。每一条都要通过本人收件策略。
type personalBatch[T any] struct {
	im.Burst
	policy           personalPolicy
	chatID, chatType string
	items            []T
}

func appendPersonal[T any](batches *[]*personalBatch[T], pending map[string]*personalBatch[T], key string, policy personalPolicy, msg im.IncomingMessage, item T, window time.Duration) {
	at := time.UnixMilli(msg.CreateTimeMs)
	b := pending[key]
	if strings.HasPrefix(strings.TrimSpace(msg.Text), "/") || im.IsBotSender(msg.SenderType, msg.SenderOpenID) || msg.SenderOpenID == "" || msg.CreateTimeMs <= 0 || msg.ParentID != "" && msg.ThreadID == "" {
		window = 0
	}
	if b == nil || window <= 0 || !b.Accepts(msg, at) || b.policy.bot.BotID != policy.bot.BotID || b.policy.mode != policy.mode {
		if b != nil {
			b.Until = at
		}
		b = &personalBatch[T]{policy: policy, chatID: msg.ChatID, chatType: msg.ChatType}
		pending[key] = b
		*batches = append(*batches, b)
	}
	b.Add(msg, at, msg.MediaOnly(), window)
	b.items = append(b.items, item)
}

func truncateRunesCustody(s string, max int) string {
	r := []rune(strings.TrimSpace(s))
	if len(r) <= max {
		return string(r)
	}
	return string(r[:max]) + "…"
}

// PollOnce 同步飞书私聊和群聊，普通群消息只做规则审查。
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

	// 核对重启前后已由本人处理的待审卡。
	m.reconcileDrafts(ctx, tok, brand, ownerOpenID)
	rules, err := m.store.ListPersonalRulesFor("feishu")
	if err != nil {
		return nil, err
	}
	var allItems []feishu.UserSearchMessage
	var lastErr error

	if pc.DMEnabled {
		allItems, nextDMCursor, lastErr = m.pollFeishuChannel(ctx, tok, brand, pc, "p2p", pc.LastDMCursorTs, pollCutoff)
	}
	if pc.GroupAtEnabled {
		items, next, err := m.pollFeishuChannel(ctx, tok, brand, pc, "group", pc.LastGroupCursorTs, pollCutoff)
		allItems = append(allItems, items...)
		nextGroupCursor = next
		lastErr = errors.Join(lastErr, err)
	}

	clientForNames := m.router.BotClient(bot.BotID)
	ownerDisplayName := ""
	if snap != nil && strings.TrimSpace(snap.UserName) != "" {
		ownerDisplayName = strings.TrimSpace(snap.UserName)
	}
	if ownerDisplayName == "" {
		ownerDisplayName = "我"
	}

	sort.SliceStable(allItems, func(i, j int) bool { return allItems[i].CreateTimeMs < allItems[j].CreateTimeMs })
	var batches []*personalBatch[feishu.UserSearchMessage]
	pending := make(map[string]*personalBatch[feishu.UserSearchMessage])
	seenInPoll := make(map[string]bool)

	for _, item := range allItems {
		if item.MessageID == "" || seenInPoll[item.MessageID] {
			continue
		}
		seenInPoll[item.MessageID] = true
		cid := strings.TrimSpace(item.ChatID)
		if cid == "" {
			continue
		}
		if ownerOpenID != "" && item.SenderOpenID == ownerOpenID {
			m.ownerMessage(cid, item.ChatType, item.RootID, item.ParentID, item.CreateTimeMs)
			continue
		}
		hasMedia := len(feishu.ExtractMediaRefs(item.MessageType, item.ContentRaw)) > 0
		if hasMedia && strings.TrimSpace(item.Text) == "" {
			item.Text = "[图片]"
			if item.MessageType == "file" {
				item.Text = "[文件]"
			}
		}
		msg := im.IncomingMessage{Platform: im.PlatformFeishu, RootID: item.RootID, ParentID: item.ParentID, ThreadID: item.ThreadID, ChatID: cid, ChatType: item.ChatType, ChatName: item.ChatName,
			MessageID: item.MessageID, MessageType: item.MessageType, SenderType: item.SenderType, SenderName: item.SenderName,
			SenderOpenID: item.SenderOpenID, Text: item.Text, CreateTimeMs: item.CreateTimeMs, Mentions: item.Mentions}
		policy, handle, err := m.receivePersonal(pc, rules, msg, groupSilence(msg, false, false, pc.IgnoreAtAll, ownerOpenID))
		if err != nil {
			return nil, err
		}
		key := cid + "|" + item.SenderOpenID + "|" + item.ThreadID
		if item.ThreadID != "" {
			key += "|" + item.RootID
		}
		if !handle {
			if len(msg.Mentions) > 0 {
				delete(pending, key)
			}
			continue
		}
		appendPersonal(&batches, pending, key, policy, msg, item, m.burstWindow())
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

	created := 0
	var pendingUntil time.Time
	for _, b := range batches {
		cid := b.chatID
		earliest, latest := b.items[0], b.items[len(b.items)-1]
		if b.Until.After(time.UnixMilli(int64(pollCutoff*1000))) && latest.CreateTimeMs <= time.Now().UnixMilli() {
			markDefer(b.chatType, earliest.CreateTimeMs)
			if pendingUntil.IsZero() || b.Until.Before(pendingUntil) {
				pendingUntil = b.Until
			}
			continue
		}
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

		execBot, mode, allowCasual := b.policy.bot, b.policy.mode, b.policy.allowCasual
		ids := make([]string, 0, len(b.items))
		for _, it := range b.items {
			ids = append(ids, it.MessageID)
		}

		// 话题按 thread 查询，避免群里其他话题挤占最近消息的窗口。
		thread := latest.ThreadID
		if b.chatType == "p2p" {
			thread = ""
		}
		history, histErr := m.oauth.ListConversationAsUser(ctx, tok, brand, cid, thread, 30, earliest.CreateTimeMs)
		if histErr != nil && thread != "" {
			history, histErr = m.oauth.ListConversationAsUser(ctx, tok, brand, cid, "", 30, earliest.CreateTimeMs)
		}
		if histErr != nil {
			lastErr = errors.Join(lastErr, fmt.Errorf("读取会话历史失败: %w", histErr))
			markDefer(b.chatType, earliest.CreateTimeMs)
			continue
		}
		root := latest.RootID
		if thread == "" {
			root = ""
		} else if root == "" {
			root = thread
		}
		topicKey := topic(b.chatType, senderOpenID, root, "")
		ownerRepliedAfter := false
		if ownerOpenID != "" && latest.CreateTimeMs > 0 {
			for _, h := range history {
				if h.SenderOpenID == ownerOpenID && h.CreateTimeMs > latest.CreateTimeMs && ownerReply(b.chatType, latest.MessageID, h.RootID, h.ParentID) {
					ownerRepliedAfter = true
					break
				}
			}
		}
		if ownerRepliedAfter {
			if err := m.store.FinishPersonalReceipt(execBot.BotID, cid, b.chatType, ids, "owner_replied", "本人已回复，无需代发"); err != nil {
				return nil, err
			}
			m.store.ClosePersonalBefore(cid, topicKey, latest.CreateTimeMs+1, true)
			continue
		}

		contextPreview := m.feishuContext(ctx, tok, brand, latest, earliest.CreateTimeMs, ownerOpenID, ownerDisplayName, allItems, history)
		// 仅扩大文本背景；附件仍只允许原会话、原发起人的近邻消息。
		history = filterFeishuHistory(history, latest, ownerOpenID)
		var combinedParts []string
		for _, it := range b.items {
			if t := strings.TrimSpace(it.Text); t != "" {
				combinedParts = append(combinedParts, t)
			}
		}
		combinedText := strings.Join(combinedParts, "\n")

		meta, metaErr := m.oauth.GetChatMetaAsUser(ctx, tok, brand, cid)
		isExternal, metaName := metaErr != nil || meta.External, meta.Name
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
		// 私聊和普通群只补近邻。真实话题可向前追溯至上次有效点名。
		prior := make([]im.HistoryMessage, 0, len(history))
		for _, h := range history {
			prior = append(prior, im.HistoryMessage{ChatID: h.ChatID, MessageID: h.MessageID, CreateTimeMs: h.CreateTimeMs, UpdatedMS: h.UpdatedMS, SenderID: h.SenderOpenID, SenderType: h.SenderType, ThreadID: h.ThreadID, RootID: h.RootID, ParentID: h.ParentID, MessageType: h.MessageType, Text: h.Text, ContentRaw: h.ContentRaw, Mentions: h.Mentions})
		}
		floor := earliest.CreateTimeMs - (3 * time.Minute).Milliseconds()
		if thread != "" {
			floor = 0
		}
		current := im.IncomingMessage{ChatID: cid, ChatType: b.chatType, SenderOpenID: senderOpenID, SenderType: latest.SenderType, RootID: latest.RootID, ParentID: latest.ParentID, ThreadID: thread}
		mediaCtx, stopMedia := context.WithTimeout(ctx, 8*time.Second)
		for _, h := range feishu.PriorMedia(current, prior, floor, earliest.CreateTimeMs, batchMsgIDs, ownerOpenID) {
			if len(attachments) >= 6 || mediaCtx.Err() != nil {
				break
			}
			downloaded := m.oauth.DownloadAttachmentsAsUser(mediaCtx, tok, brand, h.MessageID, h.MessageType, h.ContentRaw, attachDir)
			if len(downloaded) == 0 {
				contextPreview += "\n话题内存在未能下载的历史附件，必要时请说明材料缺口。"
			}
			attachments = im.MergeAttachments(attachments, downloaded)
		}
		stopMedia()
		attachments = im.MergeAttachments(attachments)
		if len(attachments) > 6 {
			attachments = attachments[:6]
		}

		d := store.PersonalDraft{ChatID: cid, ChatType: b.chatType, ChatName: chatName, SenderOpenID: senderOpenID, SenderName: senderName,
			TriggerMessageID: latest.MessageID, ReplyTargetMessageID: latest.MessageID, TriggerText: combinedText, ContextPreview: contextPreview,
			BotID: execBot.BotID, BotName: execBot.Name, Mode: mode, ChatAppLink: feishu.ChatAppLink(brand, cid), IsExternal: isExternal, TopicKey: topicKey, SourceMS: latest.CreateTimeMs}
		if added, err := m.enqueue(d, ids, personalPlan{
			ThreadID: thread, Owner: ownerOpenID, AllowCasual: allowCasual, Attachments: attachments,
			RecipientName: feishuRecipient(latest, ownerOpenID, ownerDisplayName),
			SenderIsBot:   im.IsBotSender(latest.SenderType, senderOpenID),
		}); err != nil {
			markDefer(b.chatType, earliest.CreateTimeMs)
			lastErr = err
		} else if added {
			created++
		}
	}

	// Never advance cursor past any debounced chat so the next poll picks up the full burst
	if deferDMCursor > 0 && nextDMCursor != nil && deferDMCursor < *nextDMCursor {
		v := deferDMCursor
		nextDMCursor = &v
	}
	if deferGroupCursor > 0 && nextGroupCursor != nil && deferGroupCursor < *nextGroupCursor {
		v := deferGroupCursor
		nextGroupCursor = &v
	}

	errStr := ""
	if lastErr != nil {
		errStr = lastErr.Error()
	}
	if err := m.store.UpdatePersonalRuntimeState("feishu", pollCutoff, nextDMCursor, nextGroupCursor, errStr); err != nil {
		return nil, err
	}
	m.mu.Lock()
	m.fsDue = pendingUntil
	m.mu.Unlock()
	return map[string]any{"ok": lastErr == nil, "error": errStr, "checked": len(allItems), "created": created}, lastErr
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
	// 私聊和群聊共用一次增量查询，但各自保留去重窗口和进度。
	cutoff := time.Now().Truncate(time.Second)
	pollCutoff := float64(cutoff.Unix())
	start := func(enabled bool, cursor float64) time.Time {
		if !enabled {
			return cutoff
		}
		if cursor <= 0 {
			cursor = pollCutoff
		}
		return time.Unix(max(int64(pc.EnabledAt), int64(cursor)-300), 0)
	}
	dmStart, groupStart := start(pc.DMEnabled, pc.LastDMCursorTs), start(pc.GroupAtEnabled, pc.LastGroupCursorTs)
	since := time.Unix(min(dmStart.Unix(), groupStart.Unix()), 0)
	if !since.Before(cutoff) {
		return map[string]any{"ok": true, "checked": 0}, nil
	}
	fail := func(err error) (map[string]any, error) {
		_ = m.store.UpdatePersonalRuntimeState("dingtalk", pollCutoff, nil, nil, err.Error())
		return map[string]any{"ok": false, "error": err.Error()}, err
	}
	items, err := dingtalk.DWSListMessages(ctx, bin, since, cutoff)
	if err != nil {
		return fail(err)
	}
	var nextDM, nextGroup *float64
	dmEnd, groupEnd := pollCutoff, pollCutoff
	if pc.DMEnabled {
		nextDM = &dmEnd
	}
	if pc.GroupAtEnabled {
		nextGroup = &groupEnd
	}
	var openID string
	if len(items) > 0 {
		openID, err = dingtalk.DWSOwnerID(ctx, bin, st)
		if err != nil {
			return fail(err)
		}
	}
	// 历史保留双向对话，只有本轮未处理的来信需要核对提及和免打扰。
	chatHistory := make(map[string][]dingtalk.DWSMessage)
	var incoming []dingtalk.DWSMessage
	needGroup := false
	for _, it := range items {
		if it.ChatType == "p2p" {
			if nextDM == nil || it.CreateMs < dmStart.UnixMilli() {
				continue
			}
		} else if nextGroup == nil || it.CreateMs < groupStart.UnixMilli() {
			continue
		}
		if it.SenderID == openID {
			it.SenderID = st.UserID
		}
		if it.Text != "" {
			chatHistory[it.ChatID] = append(chatHistory[it.ChatID], it)
		}
		if it.SenderID == st.UserID {
			m.ownerMessage("dt:"+it.ChatID, it.ChatType, it.RootID, it.ParentID, it.CreateMs)
			continue
		}
		if m.store.IsPersonalMessageSeen("dt:" + it.MessageID) {
			continue
		}
		if it.ChatType == "group" {
			needGroup = true
		}
		incoming = append(incoming, it)
	}
	var direct map[string]bool
	var groupErr error
	if needGroup {
		direct, groupErr = dingtalk.DWSAtMe(ctx, bin, groupStart)
		if groupErr != nil {
			nextGroup = nil
		}
	}
	muted := map[string]bool{}
	if pc.ExcludeMuted && len(incoming) > 0 {
		chats, e := dingtalk.DWSListConversations(ctx, bin)
		if e != nil {
			return fail(e)
		}
		for _, c := range chats {
			muted[c.ChatID] = c.Muted
		}
	}
	rules, err := m.store.ListPersonalRulesFor("dingtalk")
	if err != nil {
		return nil, err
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

	sort.SliceStable(incoming, func(i, j int) bool { return incoming[i].CreateMs < incoming[j].CreateMs })
	var batches []*personalBatch[dingtalk.DWSMessage]
	pending := make(map[string]*personalBatch[dingtalk.DWSMessage])
	for _, it := range incoming {
		if it.ChatType == "group" && groupErr != nil {
			continue
		}
		if pc.ExcludeMuted {
			skip, known := muted[it.ChatID]
			if !known {
				continue
			}
			if skip {
				if err := m.store.FinishPersonalReceipt(pc.DefaultBotID, "dt:"+it.ChatID, it.ChatType, []string{"dt:" + it.MessageID}, "silent", im.RuleSilence("免打扰", "已过滤此会话")); err != nil {
					return nil, err
				}
				continue
			}
		}
		msg := im.IncomingMessage{Platform: im.PlatformDingTalk, ChatID: it.ChatID, ChatType: it.ChatType, ChatName: it.ChatName,
			MessageID: it.MessageID, MessageType: it.MessageType, SenderType: it.SenderType, SenderName: it.SenderName,
			SenderOpenID: it.SenderID, Text: it.Text, CreateTimeMs: it.CreateMs, ThreadID: it.ThreadID, RootID: it.RootID, ParentID: it.ParentID, Mentions: it.Mentions}
		silence := groupSilence(msg, direct[it.MessageID], it.AtAll, pc.IgnoreAtAll, st.UserID, openID)
		policy, handle, err := m.receivePersonal(pc, rules, msg, silence)
		if err != nil {
			return nil, err
		}
		key := it.ChatID + "|" + it.SenderID + "|" + it.ThreadID + "|" + it.RootID
		if !handle {
			if len(msg.Mentions) > 0 || it.AtAll {
				delete(pending, key)
			}
			continue
		}
		appendPersonal(&batches, pending, key, policy, msg, it, m.burstWindow())
	}

	created := 0
	var pendingUntil time.Time
	for _, b := range batches {
		rawCID := b.chatID
		earliest, latest := b.items[0], b.items[len(b.items)-1]
		scopedChatID := "dt:" + rawCID
		if b.Until.After(cutoff) && latest.CreateMs <= time.Now().UnixMilli() {
			ts := float64(earliest.CreateMs)/1000.0 - 3.0
			if b.chatType == "p2p" {
				dmEnd = min(dmEnd, ts)
			} else {
				groupEnd = min(groupEnd, ts)
			}
			if pendingUntil.IsZero() || b.Until.Before(pendingUntil) {
				pendingUntil = b.Until
			}
			continue
		}

		execBot, mode, allowCasual := b.policy.bot, b.policy.mode, b.policy.allowCasual
		ids := make([]string, 0, len(b.items))
		for _, it := range b.items {
			ids = append(ids, "dt:"+it.MessageID)
		}

		topicKey := topic(b.chatType, latest.SenderID, latest.RootID, latest.ParentID)
		// 只使用本人登录的钉钉账号。平台回查失败时保留本次轮询已收到的上下文。
		recent, _ := dingtalk.DWSConversation(ctx, bin, rawCID, latest.SenderID, b.chatType == "p2p", latest.ThreadID)
		for i := range recent {
			if recent[i].SenderID == openID {
				recent[i].SenderID = st.UserID
			}
		}
		window := slices.Concat(chatHistory[rawCID], recent)
		contextPreview := m.dingTalkContext(latest, earliest.CreateMs, st.UserID, ownerName, window)
		var history []dingtalk.DWSMessage
		for _, h := range chatHistory[rawCID] {
			if h.ParentID == latest.MessageID || inTopic(topicKey, h.SenderID, st.UserID, h.MessageID, h.RootID, h.ParentID) {
				history = append(history, h)
			}
		}
		ownerRepliedAfter := false
		if st.UserID != "" && latest.CreateMs > 0 {
			for _, h := range history {
				if h.SenderID == st.UserID && h.CreateMs > latest.CreateMs && ownerReply(b.chatType, latest.MessageID, h.RootID, h.ParentID) {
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
			if err := m.store.FinishPersonalReceipt(execBot.BotID, scopedChatID, b.chatType, ids, "owner_replied", "本人已回复，无需代发"); err != nil {
				return nil, err
			}
			m.store.ClosePersonalBefore(scopedChatID, topicKey, latest.CreateMs+1, true)
			continue
		}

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
		refMs := earliest.CreateMs
		if refMs <= 0 {
			refMs = time.Now().UnixMilli()
		}
		priorMediaPicked := 0
		for i := len(history) - 1; i >= 0 && priorMediaPicked < 2 && len(mediaMsgIDs) < 6; i-- {
			h := history[i]
			if _, inBatch := batchMsgIDs[h.MessageID]; inBatch {
				continue
			}
			if h.SenderID != latest.SenderID {
				continue
			}
			if h.CreateMs > 0 {
				if h.CreateMs >= refMs {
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

		internal := true
		for _, msg := range b.items {
			if !msg.Internal(st.CorpID) {
				internal = false
				break
			}
		}
		d := store.PersonalDraft{IsExternal: !internal, ChatID: scopedChatID, ChatType: b.chatType, ChatName: chatName, SenderOpenID: latest.SenderID, SenderName: latest.SenderName,
			TriggerMessageID: latest.MessageID, ReplyTargetMessageID: latest.MessageID, TriggerText: combinedText, ContextPreview: contextPreview,
			BotID: execBot.BotID, BotName: execBot.Name, Mode: mode, TopicKey: topicKey, SourceMS: latest.CreateMs}
		if added, err := m.enqueue(d, ids, personalPlan{
			ThreadID: latest.ThreadID, Owner: st.UserID, RecipientName: ownerName, AllowCasual: allowCasual, Attachments: attachments,
			SenderIsBot: im.IsBotSender(latest.SenderType, latest.SenderID),
		}); err != nil {
			return nil, err
		} else if added {
			created++
		}
	}
	errStr := ""
	if groupErr != nil {
		errStr = groupErr.Error()
	}
	if err := m.store.UpdatePersonalRuntimeState("dingtalk", pollCutoff, nextDM, nextGroup, errStr); err != nil {
		return nil, err
	}
	m.mu.Lock()
	m.dtDue = pendingUntil
	m.mu.Unlock()
	return map[string]any{"ok": groupErr == nil, "error": errStr, "platform": "dingtalk", "checked": len(items), "created": created}, groupErr
}

// 定时任务显式指定平台。不能根据一个缺少前缀的收件人编号猜测使用哪个私人账号。
func (m *Manager) SendPersonalMessage(ctx context.Context, platform, chatID, targetID, text string) (string, error) {
	chatID, targetID = strings.TrimSpace(chatID), strings.TrimSpace(targetID)
	if (chatID == "") == (targetID == "") {
		return "", fmt.Errorf("请指定唯一的会话或用户")
	}
	switch platform {
	case im.PlatformFeishu:
		if chatID != "" && !strings.HasPrefix(chatID, "oc_") || targetID != "" && !strings.HasPrefix(targetID, "ou_") {
			return "", fmt.Errorf("飞书收件人标识不匹配")
		}
	case im.PlatformDingTalk:
		chatID = strings.TrimPrefix(chatID, "dt:")
		if strings.HasPrefix(targetID, "ou_") || strings.HasPrefix(chatID, "oc_") || strings.HasPrefix(chatID, "user:") {
			return "", fmt.Errorf("钉钉收件人标识不匹配")
		}
		if targetID != "" {
			chatID = "user:" + targetID
		}
		chatID = "dt:" + chatID
	default:
		return "", fmt.Errorf("当前平台不支持个人发送")
	}
	return m.SendPersonalReply(ctx, chatID, "", targetID, "", text)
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
			} else {
				return "", rErr
			}
		}
	}
	return m.oauth.SendMessageAsUser(ctx, tok, brand, chatID, targetOpenID, text)
}

func (m *Manager) SendApprovedDraft(ctx context.Context, draftID, overrideText string) error {
	before, err := m.store.GetPersonalDraft(draftID)
	if err != nil || before == nil {
		return fmt.Errorf("找不到草稿")
	}
	if before.Status != "pending" && before.Status != "approval_needed" {
		return fmt.Errorf("草稿已失效或处理完成")
	}
	if before.PlanJSON != "" {
		var plan personalPlan
		if json.Unmarshal([]byte(before.PlanJSON), &plan) != nil {
			return fmt.Errorf("草稿记录无效")
		}
		if _, err = m.currentBot(before, plan); err != nil {
			return err
		}
		if err = m.fresh(ctx, before, plan.Owner, plan.ThreadID); err != nil {
			return err
		}
	} else if !strings.HasPrefix(before.ChatID, "dt:") {
		snap := m.oauth.TokenSnapshot()
		if snap == nil {
			return fmt.Errorf("请先核对飞书登录状态")
		}
		before.SourceMS = int64(before.CreatedAt * 1000)
		if err = m.fresh(ctx, before, snap.OpenID, ""); err != nil {
			return err
		}
	}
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
	if d.IsExternal {
		_ = m.store.MarkPersonalDraftExternal(draftID)
		return fmt.Errorf("外部或未确认归属的会话，请复制草稿手动回复")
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
			_ = m.store.MarkPersonalDraftExternal(draftID)
			return fmt.Errorf("外部会话 · 飞书接口限制代发，请复制草稿到飞书手动回复")
		}
		errMsg := fmt.Sprintf("代发失败: %v", err)
		_ = m.store.UpdatePersonalDraftStatus(draftID, "failed", "", "", errMsg)
		return fmt.Errorf("%s", errMsg)
	}
	if err := m.store.UpdatePersonalDraftStatus(draftID, "sent", text, "", ""); err != nil {
		return err
	}
	return m.recordSentPersonal(ctx, d, text)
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
	tid, err := m.followup(d)
	if err != nil {
		_ = m.store.UpdatePersonalDraftStatus(draftID, "pending", "", "", err.Error())
		return "", err
	}
	_ = m.store.UpdatePersonalDraftStatus(draftID, "todo", "", tid, "")
	return tid, nil
}

func (m *Manager) IgnoreDraft(ctx context.Context, draftID string) error {
	d, claimed, err := m.store.ClaimPersonalDraft(draftID, "silent")
	if err != nil {
		return err
	}
	if d == nil {
		return fmt.Errorf("未找到草稿 %s", draftID)
	}
	if !claimed {
		return fmt.Errorf("草稿 %s 已处理（当前状态：%s）", draftID, d.Status)
	}
	return m.store.UpdatePersonalDraftStatus(draftID, "silent", "", "", "")
}
