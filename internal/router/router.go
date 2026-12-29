package router

import (
	"context"
	"fmt"
	"log"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/agent-bridge/bot-hub/internal/config"
	"github.com/agent-bridge/bot-hub/internal/executor"
	"github.com/agent-bridge/bot-hub/internal/feishu"
	"github.com/agent-bridge/bot-hub/internal/im"
	"github.com/agent-bridge/bot-hub/internal/store"
	"github.com/agent-bridge/bot-hub/internal/takeover"
	"github.com/agent-bridge/bot-hub/internal/tunnel"
)

type PersonalDraftApprover interface {
	WakePersonal()
	SendApprovedDraft(ctx context.Context, draftID, overrideText string) error
	ConvertDraftToTodo(ctx context.Context, draftID string) (string, error)
	IgnoreDraft(ctx context.Context, draftID string) error
}

type Router struct {
	cfg        *config.Config
	store      *store.Store
	exec       *executor.DirectExecutor
	classifier *executor.Classifier
	orca       *takeover.OrcaClient

	baseCtx context.Context
	botsMu  sync.RWMutex
	clients map[string]im.Client

	readSem  chan struct{}
	writeSem chan struct{}

	workLocksMu sync.Mutex
	workLocks   map[string]*sync.Mutex

	chatLocksMu sync.Mutex
	chatLocks   map[string]*sync.Mutex

	runMu       sync.Mutex
	runningWork map[string]context.CancelFunc
	runningChat map[string]map[string]context.CancelFunc

	resetMu   sync.Mutex
	chatReset map[string]time.Time

	recallMu sync.Mutex
	recalled map[string]time.Time

	debouncer *messageDebouncer
	ctxBuf    *groupContextBuffer

	a2aMu     sync.Mutex
	a2aStreak map[string]peerBotStreak

	casualHintMu     sync.Mutex
	lastCasualHintAt map[string]time.Time

	inFlightMsgs sync.Map // trigger_message_id -> struct{}

	personalApprover PersonalDraftApprover
	tunnel           *tunnel.Manager
}

type peerBotStreak struct {
	count  int
	lastAt time.Time
}

var (
	dtTextApprRe  = regexp.MustCompile(`(?i)^(批准|同意|通过|approve|拒绝|驳回|reject|静默|忽略|收入跟进)\s*([a-zA-Z0-9_-]*)$`)
	dtApprIDRe    = regexp.MustCompile(`\b([AD]-[A-Za-z0-9]{4,12})\b`)
	newTopicCmdRe = regexp.MustCompile(`(?i)^(/new|新话题|开启新话题|新建话题)[。！!.\s]*$`)
	webCmdRe      = regexp.MustCompile(`(?i)^/web[。！!.\s]*$`)
)

const (
	casualDisabledHintCooldown = 30 * time.Minute
	groupCasualDisabledHint    = "本群目前只处理工作与排查问题，有需求直接 @我"
)

func New(cfg *config.Config, st *store.Store, exec *executor.DirectExecutor, cls *executor.Classifier, orca *takeover.OrcaClient) *Router {
	rCap := cfg.Policy.ReadConcurrency
	if rCap < 1 {
		rCap = 4
	}
	wCap := cfg.Policy.WriteConcurrency
	if wCap < 1 {
		wCap = 1
	}
	rt := &Router{
		cfg:              cfg,
		store:            st,
		exec:             exec,
		classifier:       cls,
		orca:             orca,
		baseCtx:          context.Background(),
		clients:          make(map[string]im.Client),
		readSem:          make(chan struct{}, rCap),
		writeSem:         make(chan struct{}, wCap),
		workLocks:        make(map[string]*sync.Mutex),
		chatLocks:        make(map[string]*sync.Mutex),
		runningWork:      make(map[string]context.CancelFunc),
		runningChat:      make(map[string]map[string]context.CancelFunc),
		chatReset:        make(map[string]time.Time),
		recalled:         make(map[string]time.Time),
		ctxBuf:           newGroupContextBuffer(defaultContextBucketCap),
		a2aStreak:        make(map[string]peerBotStreak),
		lastCasualHintAt: make(map[string]time.Time),
	}
	win := time.Duration(cfg.Policy.DebounceSeconds * float64(time.Second))
	rt.debouncer = newMessageDebouncer(win, rt.isControlMessage, rt.processMessageBatch)
	return rt
}

func (r *Router) SetBaseContext(ctx context.Context) {
	if ctx == nil {
		return
	}
	r.baseCtx = ctx
	r.debouncer.SetBaseContext(ctx)
}

func (r *Router) Shutdown() {
	r.debouncer.Close()
	r.runMu.Lock()
	for id, cancel := range r.runningWork {
		cancel()
		delete(r.runningWork, id)
	}
	for k, m := range r.runningChat {
		for _, cancel := range m {
			cancel()
		}
		delete(r.runningChat, k)
	}
	r.runMu.Unlock()
}

// AcquireLane acquires a shared read or write concurrency slot, respecting ctx cancellation.
func (r *Router) AcquireLane(ctx context.Context, access string) (func(), error) {
	sem := r.readSem
	if access == "write" {
		sem = r.writeSem
	}
	select {
	case sem <- struct{}{}:
		return func() { <-sem }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (r *Router) isControlMessage(msg feishu.IncomingMessage) bool {
	bot, ok := r.cfg.BotByID(msg.BotID)
	botID := msg.BotID
	clean := strings.TrimSpace(msg.Text)
	if ok {
		botID = bot.BotID
		clean = strings.TrimSpace(stripBotMention(msg.Text, bot.Name))
	}
	if _, ok := executor.ParseSlashTodoCommand(clean); ok {
		return true
	}
	if newTopicCmdRe.MatchString(clean) || executor.IsSlashStopCommand(clean) ||
		(r.hasChatRunning(botID, msg.ChatID) && executor.IsNaturalStopInterrupt(clean)) {
		return true
	}
	if msg.ChatType == "p2p" && webCmdRe.MatchString(clean) {
		return true
	}
	if msg.Platform == im.PlatformDingTalk && msg.ChatType == "p2p" && dtTextApprRe.MatchString(strings.TrimSpace(msg.Text)) {
		return true
	}
	return false
}

func (r *Router) hasChatRunning(botID, chatID string) bool {
	chatKey := config.SanitizeBotID(botID) + "|" + chatID
	r.runMu.Lock()
	n := len(r.runningChat[chatKey])
	r.runMu.Unlock()
	return n > 0
}

func (r *Router) chatLock(botID, chatID, threadKey string) *sync.Mutex {
	k := botID + "|" + chatID + "|" + threadKey
	r.chatLocksMu.Lock()
	defer r.chatLocksMu.Unlock()
	if len(r.chatLocks) > 1024 {
		r.chatLocks = make(map[string]*sync.Mutex)
	}
	m, ok := r.chatLocks[k]
	if !ok {
		m = &sync.Mutex{}
		r.chatLocks[k] = m
	}
	return m
}

func (r *Router) registerRunningChat(botID, chatID, tag string, cancel context.CancelFunc) func() {
	chatKey := botID + "|" + chatID
	runKey := fmt.Sprintf("%s:%d", tag, time.Now().UnixNano())
	r.runMu.Lock()
	if r.runningChat[chatKey] == nil {
		r.runningChat[chatKey] = make(map[string]context.CancelFunc)
	}
	r.runningChat[chatKey][runKey] = cancel
	r.runMu.Unlock()
	return func() {
		r.runMu.Lock()
		if m := r.runningChat[chatKey]; m != nil {
			delete(m, runKey)
			if len(m) == 0 {
				delete(r.runningChat, chatKey)
			}
		}
		r.runMu.Unlock()
	}
}

func (r *Router) registerRunningWork(botID, chatID, workID string, cancel context.CancelFunc) func() {
	chatKey := botID + "|" + chatID
	runKey := fmt.Sprintf("%s:%d", workID, time.Now().UnixNano())
	r.runMu.Lock()
	r.runningWork[workID] = cancel
	if r.runningChat[chatKey] == nil {
		r.runningChat[chatKey] = make(map[string]context.CancelFunc)
	}
	r.runningChat[chatKey][runKey] = cancel
	r.runMu.Unlock()
	return func() {
		r.runMu.Lock()
		delete(r.runningWork, workID)
		if m := r.runningChat[chatKey]; m != nil {
			delete(m, runKey)
			if len(m) == 0 {
				delete(r.runningChat, chatKey)
			}
		}
		r.runMu.Unlock()
	}
}

func (r *Router) cancelChatRunning(botID, chatID string) int {
	chatKey := botID + "|" + chatID
	r.runMu.Lock()
	m := r.runningChat[chatKey]
	cancels := make([]context.CancelFunc, 0, len(m))
	for _, fn := range m {
		cancels = append(cancels, fn)
	}
	delete(r.runningChat, chatKey)
	r.runMu.Unlock()
	for _, fn := range cancels {
		fn()
	}
	return len(cancels)
}

// CancelBotRunning cancels all in-flight chat/work executions belonging to botID.
func (r *Router) CancelBotRunning(botID string) int {
	id := config.SanitizeBotID(botID)
	prefix := id + "|"
	r.runMu.Lock()
	var cancels []context.CancelFunc
	for chatKey, m := range r.runningChat {
		if strings.HasPrefix(chatKey, prefix) {
			for _, fn := range m {
				cancels = append(cancels, fn)
			}
			delete(r.runningChat, chatKey)
		}
	}
	r.runMu.Unlock()
	for _, fn := range cancels {
		fn()
	}
	r.exec.CloseBot(id)
	return len(cancels)
}

func (r *Router) SetPersonalApprover(p PersonalDraftApprover) {
	r.personalApprover = p
}

// PrewarmBot triggers asynchronous zero-token prewarming for a bot's hot channels.
func (r *Router) PrewarmBot(bot config.BotConfig) {
	if r != nil && r.exec != nil {
		r.exec.PrewarmBot(r.baseCtx, bot)
	}
}

// ResetSessions closes all active and standby CLI processes and re-prewarms enabled bots
// so updated privacy deny paths, proxy, or binary overrides take effect immediately.
func (r *Router) ResetSessions() {
	if r == nil || r.exec == nil {
		return
	}
	r.exec.ResetSessions()
	for _, bot := range r.cfg.BotsSnapshot() {
		if bot.IsEnabled() {
			r.exec.PrewarmBot(r.baseCtx, bot)
		}
	}
}

// IsMessageInFlight reports whether a bot is currently processing the given platform message_id.
func (r *Router) IsMessageInFlight(messageID string) bool {
	mid := strings.TrimSpace(messageID)
	if mid == "" {
		return false
	}
	_, ok := r.inFlightMsgs.Load(mid)
	return ok
}

func (r *Router) RegisterBotClient(botID string, client im.Client) {
	id := config.SanitizeBotID(botID)
	r.botsMu.Lock()
	r.clients[id] = client
	r.botsMu.Unlock()
	client.SetHandlers(r.HandleMessage, r.HandleCardAction)
	if ra, ok := client.(im.RecallAware); ok {
		ra.SetRecallHandler(r.HandleMessageRecall)
	}
}

// HandleMessageRecall 在飞书消息被撤回时同步清理防抖队列与内存上下文缓冲，并记录短期撤回标记。
func (r *Router) HandleMessageRecall(botID, chatID, messageID string) {
	bid := config.SanitizeBotID(botID)
	r.debouncer.RemoveByMessageID(bid, chatID, messageID)
	r.ctxBuf.RemoveByMessageID(bid, chatID, messageID)
	if messageID != "" {
		r.store.RecallPersonal(chatID, messageID)
		now := time.Now()
		r.recallMu.Lock()
		r.recalled[messageID] = now
		if len(r.recalled) > 500 {
			for k, ts := range r.recalled {
				if now.Sub(ts) > 5*time.Minute {
					delete(r.recalled, k)
				}
			}
		}
		r.recallMu.Unlock()
	}
}

func (r *Router) isRecalled(messageID string) bool {
	if messageID == "" {
		return false
	}
	r.recallMu.Lock()
	defer r.recallMu.Unlock()
	ts, ok := r.recalled[messageID]
	if !ok {
		return false
	}
	if time.Since(ts) > 5*time.Minute {
		delete(r.recalled, messageID)
		return false
	}
	return true
}

// AnyBotClientForPlatform returns a connected IM client strictly matching platform ("feishu" | "dingtalk").
func (r *Router) AnyBotClientForPlatform(platform string) im.Client {
	want := im.NormalizePlatform(platform)
	r.botsMu.RLock()
	defer r.botsMu.RUnlock()
	var fallback im.Client
	for _, c := range r.clients {
		if c == nil || im.NormalizePlatform(c.Platform()) != want {
			continue
		}
		if c.IsConnected() {
			return c
		}
		if fallback == nil {
			fallback = c
		}
	}
	return fallback
}

func (r *Router) UnregisterBotClient(botID string) {
	id := config.SanitizeBotID(botID)
	r.botsMu.Lock()
	delete(r.clients, id)
	r.botsMu.Unlock()
}

// BotClient strictly returns the IM client registered for botID (no cross-bot fallback).
func (r *Router) BotClient(botID string) im.Client {
	id := config.SanitizeBotID(botID)
	r.botsMu.RLock()
	defer r.botsMu.RUnlock()
	return r.clients[id]
}

// AnyBotClient returns any connected IM client (only for non-bot-specific fallback lookups).
func (r *Router) AnyBotClient() im.Client {
	r.botsMu.RLock()
	defer r.botsMu.RUnlock()
	for _, c := range r.clients {
		if c != nil && c.IsConnected() {
			return c
		}
	}
	for _, c := range r.clients {
		return c
	}
	return nil
}

// BotConnected reports whether a specific bot's Feishu WebSocket long connection is live.
func (r *Router) BotConnected(botID string) bool {
	c := r.BotClient(botID)
	return c != nil && c.IsConnected()
}

// BotConnectionInfo returns the real-time WebSocket lifecycle state for a bot.
func (r *Router) BotConnectionInfo(botID string) (state string, connected bool, connectedAt int64, lastErr string) {
	c := r.BotClient(botID)
	if c == nil {
		return "disconnected", false, 0, "未启动连接"
	}
	return c.ConnectionInfo()
}

// ConcurrencySnapshot returns live slot usage for read and write execution lanes.
func (r *Router) ConcurrencySnapshot() (readUsed, readCap, writeUsed, writeCap int) {
	return len(r.readSem), cap(r.readSem), len(r.writeSem), cap(r.writeSem)
}

func (r *Router) AllConnected() bool {
	r.botsMu.RLock()
	defer r.botsMu.RUnlock()
	if len(r.clients) == 0 {
		return false
	}
	for _, c := range r.clients {
		if c.IsConnected() {
			return true
		}
	}
	return false
}

func (r *Router) workLock(workID string) *sync.Mutex {
	r.workLocksMu.Lock()
	defer r.workLocksMu.Unlock()
	m, ok := r.workLocks[workID]
	if !ok {
		m = &sync.Mutex{}
		r.workLocks[workID] = m
	}
	return m
}

// 不保存回调原文、会话凭据和控制台密钥。
func (r *Router) RedactReviewText(text string) string {
	if key := r.cfg.ConsoleSnapshot().WebKey; key != "" {
		text = strings.ReplaceAll(text, key, "[已隐藏]")
	}
	return executor.RedactSecrets(text, &config.Config{Bots: r.cfg.BotsSnapshot()})
}

func (r *Router) Receive(msg im.IncomingMessage, bot config.BotConfig, source string) (store.MessageRecord, bool, error) {
	text := strings.TrimSpace(msg.Text)
	if text == "" {
		switch msg.MessageType {
		case "picture", "image":
			text = "[图片]"
		case "file":
			text = "[文件]"
		default:
			text = "[非文本消息]"
		}
	}
	name := msg.SenderName
	if name == "" && im.IsBotSender(msg.SenderType, msg.SenderOpenID) {
		name = "其他机器人"
	}
	m := store.MessageRecord{Source: source, BotID: bot.BotID, ChatID: msg.ChatID, ChatType: msg.ChatType, ChatName: msg.ChatName,
		SenderName: name, IsOwner: !im.IsBotSender(msg.SenderType, msg.SenderOpenID) && bot.OwnerOpenID != "" && msg.SenderOpenID == bot.OwnerOpenID,
		TriggerMessageID: msg.MessageID, TriggerText: r.RedactReviewText(text), CreatedAt: messageTime(msg)}
	fresh, err := r.store.ReceiveMessage(m)
	if err == nil && fresh && im.NormalizePlatform(msg.Platform) == im.PlatformFeishu {
		link := store.ReviewLink{BotID: bot.BotID, ChatID: msg.ChatID, MessageID: msg.MessageID, Source: source,
			RootID: msg.RootID, ParentID: msg.ParentID, ThreadID: msg.ThreadID, Card: msg.MessageType == "interactive"}
		if linkErr := r.store.TrackReview(link); linkErr != nil {
			log.Printf("记录飞书审查话题失败：%v", linkErr)
		}
	}
	return m, fresh, err
}

func (r *Router) finishReview(m store.MessageRecord) {
	if err := r.store.SaveIntentEvent(m); err != nil {
		log.Printf("记录消息处理结果失败：%v", err)
	}
}

func (r *Router) HandleMessage(ctx context.Context, msg feishu.IncomingMessage) {
	bot, ok := r.cfg.BotByID(msg.BotID)
	if !ok || msg.MessageID == "" || (msg.SenderOpenID != "" && (msg.SenderOpenID == bot.BotOpenID || msg.SenderOpenID == bot.AppID)) {
		return
	}
	if msg.CreateTimeMs <= 0 {
		msg.CreateTimeMs = time.Now().UnixMilli()
	}
	review, fresh, err := r.Receive(msg, bot, "bot")
	if err != nil {
		log.Printf("接收机器人消息失败：%v", err)
		return
	}
	if !fresh {
		return
	}
	review.Status = "silent"
	hasMedia := msg.MessageType == "image" || msg.MessageType == "picture" || msg.MessageType == "file" ||
		((msg.MessageType == "post" || msg.MessageType == "richText") && len(feishu.ExtractMediaRefs(msg.MessageType, msg.ContentRaw)) > 0) ||
		strings.Contains(msg.ContentRaw, "downloadCode")
	switch {
	case r.isRecalled(msg.MessageID):
		review.Status, review.Note = "cancelled", "消息已撤回"
	case strings.TrimSpace(msg.Text) == "" && !hasMedia:
		review.Note = im.RuleSilence("消息内容检查", "消息没有可处理的正文或附件")
	case msg.SenderType == "system":
		review.Note = im.RuleSilence("系统通知", "当前消息无需回复")
	case !bot.IsEnabled():
		review.Note = im.RuleSilence("机器人开关", "当前机器人已停用")
	case webCmdRe.MatchString(strings.TrimSpace(stripBotMention(msg.Text, bot.Name))):
		if msg.ChatType == "p2p" && review.IsOwner {
			go r.replyOwnerWebInfo(r.baseCtx, bot, r.BotClient(bot.BotID), msg, review)
			return
		}
		review.Note = im.RuleSilence("控制台访问权限", "控制台指令仅限主人私聊使用")
	case !r.cfg.Policy.Enabled:
		review.Note = im.RuleSilence("全局开关", "已暂停接收处理")
	default:
		// 群聊同步开启时，未点名机器人的普通消息不与相邻的指令合并，也不进入模型。
		if msg.ChatType == "group" && im.NormalizePlatform(msg.Platform) == im.PlatformFeishu && !isBotMentioned(msg, bot) {
			if pc := r.store.GetPersonalConfig(); pc.Enabled && pc.GroupAtEnabled {
				rule := r.resolveGroupRule(bot, msg.ChatID)
				client := r.BotClient(bot.BotID)
				review.SenderName, review.ChatName = r.resolveDisplayNames(ctx, bot, client, msg, rule, false, review.IsOwner)
				switch {
				case rule.Role == "ignore":
					review.Note = im.RuleSilence("屏蔽", "当前群已关闭响应")
				case isOwnerMentioned(msg, bot):
					review.Note = im.RuleSilence("个人托管优先", "消息点名了本人，机器人不重复回复")
				default:
					review.Note = im.RuleSilence("群聊未点名机器人", "未 @ 当前机器人，按规则静默")
				}
				r.finishReview(review)
				if rule.Role != "ignore" {
					msg.SenderName = review.SenderName
					r.rememberGroupBatch(ctx, bot, client, []feishu.IncomingMessage{msg})
				}
				return
			}
		}
		r.debouncer.Enqueue(msg)
		return
	}
	r.finishReview(review)
}

func (r *Router) resolveDisplayNames(ctx context.Context, bot config.BotConfig, client im.Client, msg feishu.IncomingMessage, groupRule config.GroupRule, isP2P, isOwner bool) (string, string) {
	senderName := strings.TrimSpace(msg.SenderName)
	if isOwner {
		ownerName := strings.TrimSpace(bot.OwnerName)
		if ownerName == "" || strings.EqualFold(ownerName, "Owner") || isRawPlatformID(ownerName) {
			ownerName = strings.TrimSpace(r.cfg.Owner.Name)
		}
		if ownerName != "" && !strings.EqualFold(ownerName, "Owner") && !isRawPlatformID(ownerName) {
			senderName = ownerName
		}
	}
	if (senderName == "" || isRawPlatformID(senderName)) && client != nil && msg.SenderOpenID != "" {
		chatHint := ""
		if !isP2P {
			chatHint = msg.ChatID
		}
		rCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		resolved := strings.TrimSpace(client.ResolveUserNameInChat(rCtx, chatHint, msg.SenderOpenID))
		cancel()
		if resolved != "" && !isRawPlatformID(resolved) {
			senderName = resolved
		}
	}
	if senderName == "" || isRawPlatformID(senderName) {
		if im.IsBotSender(msg.SenderType, msg.SenderOpenID) {
			senderName = "其他机器人"
		} else if senderName == "" {
			senderName = msg.SenderOpenID
		}
	}

	chatName := strings.TrimSpace(msg.ChatName)
	if isP2P {
		chatName = strings.TrimSpace(bot.Name)
		if chatName == "" {
			chatName = bot.BotID
		}
		if chatName == "" {
			chatName = "私聊"
		}
	} else {
		if (chatName == "" || isRawPlatformID(chatName)) && strings.TrimSpace(groupRule.Name) != "" && !isRawPlatformID(groupRule.Name) {
			chatName = strings.TrimSpace(groupRule.Name)
		}
		if (chatName == "" || isRawPlatformID(chatName)) && client != nil {
			rCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			chatName = client.ResolveChatName(rCtx, msg.ChatID)
			cancel()
		}
		if chatName == "" {
			chatName = msg.ChatID
		}
	}
	return senderName, chatName
}

// allowCasualDisabledHint enforces a per-(bot, chat, sender) cooldown for the
// "work-only group" hint so repeated casual mentions by the same user do not spam the chat.
func (r *Router) allowCasualDisabledHint(botID, chatID, senderKey string) bool {
	if senderKey == "" {
		return false
	}
	key := botID + "|" + chatID + "|" + senderKey
	now := time.Now()
	r.casualHintMu.Lock()
	defer r.casualHintMu.Unlock()
	if last, ok := r.lastCasualHintAt[key]; ok && now.Sub(last) < casualDisabledHintCooldown {
		return false
	}
	// Lazy eviction of stale entries to keep map bounded
	if len(r.lastCasualHintAt) > 256 {
		for k, ts := range r.lastCasualHintAt {
			if now.Sub(ts) >= casualDisabledHintCooldown {
				delete(r.lastCasualHintAt, k)
			}
		}
	}
	r.lastCasualHintAt[key] = now
	return true
}

func (r *Router) rollbackCasualDisabledHint(botID, chatID, senderKey string) {
	if senderKey == "" {
		return
	}
	key := botID + "|" + chatID + "|" + senderKey
	r.casualHintMu.Lock()
	delete(r.lastCasualHintAt, key)
	r.casualHintMu.Unlock()
}

// 只统计需要回应的机器人请求，按会话、接收入口和发送者隔离。
func (r *Router) peerLimitNote(botID, chatID, senderID string, personal bool) string {
	if personal {
		botID = "personal:" + botID
	}
	key := chatID + "|" + botID + "|" + senderID
	now := time.Now()
	r.a2aMu.Lock()
	defer r.a2aMu.Unlock()
	st := r.a2aStreak[key]
	if now.Sub(st.lastAt) > 5*time.Minute {
		st.count = 0
	}
	st.count++
	st.lastAt = now
	r.a2aStreak[key] = st
	if st.count > 3 {
		return im.RuleSilence("防循环保护", "同一机器人连续交互超过 3 次")
	}
	return ""
}

func conversationThread(msg im.IncomingMessage) string {
	if msg.ChatType == "p2p" {
		return ""
	}
	return messageThread(msg)
}

// 分批、查找和创建事项共用话题标识。私聊的引用仍单独分批。
func messageThread(msg im.IncomingMessage) string {
	if msg.RootID != "" {
		return msg.RootID
	}
	if msg.ChatType != "p2p" && msg.ThreadID != "" {
		return msg.ThreadID
	}
	return msg.ParentID
}

func (r *Router) turnMedia(attachments []im.Attachment) []store.TurnMedia {
	var media []store.TurnMedia
	for _, att := range attachments {
		rel, err := filepath.Rel(r.cfg.AttachmentsDir(), att.LocalPath)
		if err != nil || !filepath.IsLocal(rel) {
			continue
		}
		media = append(media, store.TurnMedia{Name: filepath.Base(att.Name), Image: att.Type == "image", Path: rel})
	}
	return media
}

func (r *Router) saveTurn(record store.MessageRecord, attachments []im.Attachment) error {
	record.Media = r.turnMedia(attachments)
	return r.store.SaveMessage(record)
}

func messageTime(msg im.IncomingMessage) float64 {
	if msg.CreateTimeMs > 0 {
		return float64(msg.CreateTimeMs) / 1000
	}
	return float64(time.Now().UnixNano()) / 1e9
}

func deliveryTime(err error) float64 {
	if err != nil {
		return 0
	}
	return float64(time.Now().UnixNano()) / 1e9
}

func (r *Router) processMessageBatch(ctx context.Context, batch []feishu.IncomingMessage) {
	if len(batch) == 0 {
		return
	}
	liveBatch := make([]feishu.IncomingMessage, 0, len(batch))
	for _, bm := range batch {
		if !r.isRecalled(bm.MessageID) {
			liveBatch = append(liveBatch, bm)
		}
	}
	if len(liveBatch) == 0 {
		return
	}
	batch = liveBatch
	msg := batch[len(batch)-1]
	bot, ok := r.cfg.BotByID(msg.BotID)
	if ok {
		msg = mergeBatchMessages(batch, bot)
	}
	var attachments []feishu.Attachment
	review := store.MessageRecord{Source: "bot", BotID: msg.BotID, ChatID: msg.ChatID, ChatName: msg.ChatName, ChatType: msg.ChatType,
		TriggerMessageID: msg.MessageID, SenderName: msg.SenderName, Status: "failed", Note: "未能建立执行记录"}
	// 前置规则逐条记录原因。进入模型的连续消息沿用原有分批边界。
	merged := false
	defer func() {
		review.Media = r.turnMedia(attachments)
		if merged {
			r.finishReview(review)
			return
		}
		for _, item := range batch {
			review.TriggerMessageID = item.MessageID
			r.finishReview(review)
		}
	}()
	silent := func(policy, reason string) { review.Status, review.Note = "silent", im.RuleSilence(policy, reason) }
	if !ok || !bot.IsEnabled() {
		silent("机器人开关", "当前机器人已停用或移除")
		return
	}
	client := r.BotClient(bot.BotID)
	isP2P := msg.ChatType == "p2p"
	controlReply := func(text string, thread bool) {
		_, err := r.replyHelper(ctx, client, msg, text, thread)
		review.Status, review.Note, review.ReplyText, review.RepliedAt = "done", "已处理控制指令", text, deliveryTime(err)
		if err != nil {
			review.Status, review.Note = "failed", "控制指令回执未送达"
		}
	}

	senderIsBot := im.IsBotSender(msg.SenderType, msg.SenderOpenID)
	// Smooth DingTalk first-DM owner auto-binding when OwnerOpenID has not been set yet
	if msg.Platform == im.PlatformDingTalk && isP2P && msg.SenderType == "user" && !senderIsBot && bot.OwnerOpenID == "" && msg.SenderOpenID != "" {
		bot.OwnerOpenID = msg.SenderOpenID
		if msg.SenderName != "" && bot.OwnerName == "" {
			bot.OwnerName = msg.SenderName
		}
		if saved, err := r.cfg.SaveBot(bot, nil); err == nil {
			bot = saved
		}
		if trimmed := strings.TrimSpace(msg.Text); trimmed == "绑定主人" || strings.EqualFold(trimmed, "bind owner") {
			controlReply(fmt.Sprintf("已自动绑定你（%s）为当前钉钉机器人主人，后续私聊与写入审批通知都将直达你的窗口。", msg.SenderOpenID), false)
			return
		}
	}

	isOwner := !senderIsBot && bot.OwnerOpenID != "" && msg.SenderOpenID == bot.OwnerOpenID
	isMentioned := isBotMentioned(msg, bot)
	groupRule := r.resolveGroupRule(bot, msg.ChatID)

	// Auto-record DingTalk groups upon first @mention so group policy & cron delivery work out of the box
	if msg.Platform == im.PlatformDingTalk && !isP2P && msg.ChatID != "" {
		foundGroup := false
		for _, g := range bot.Groups {
			if g.ChatID == msg.ChatID {
				foundGroup = true
				break
			}
		}
		if !foundGroup {
			gName := strings.TrimSpace(msg.ChatName)
			if gName == "" && client != nil {
				gName = client.ResolveChatName(ctx, msg.ChatID)
			}
			defRole := strings.TrimSpace(bot.DefaultGroupRole)
			if defRole == "" {
				defRole = "work_mentions"
			}
			bot.Groups = append(bot.Groups, config.GroupRule{
				ChatID: msg.ChatID,
				Name:   gName,
				Role:   defRole,
			})
			if saved, err := r.cfg.SaveBot(bot, nil); err == nil {
				bot = saved
			}
		}
	}

	// Support zero-config DingTalk chat-reply approval ("批准 <短码>" / "拒绝 <短码>") in owner DM
	if msg.Platform == im.PlatformDingTalk && isP2P && isOwner {
		if m := dtTextApprRe.FindStringSubmatch(strings.TrimSpace(msg.Text)); len(m) == 3 {
			if handled := r.tryHandleTextApproval(ctx, bot, client, msg, m[1], m[2]); handled {
				review.Status, review.Note = "done", "已处理审批指令，结果见审批中心"
				return
			}
		}
	}

	// Resolve human-readable sender & chat names early so every audit record (including skipped) has real names
	cleanText := stripBotMention(msg.Text, bot.Name)
	senderName, chatName := r.resolveDisplayNames(ctx, bot, client, msg, groupRule, isP2P, isOwner)

	review.SenderName, review.ChatName = senderName, chatName
	if !isP2P && msg.SenderType == "user" && !senderIsBot {
		// Reset peer-bot streak when a real human speaks in the group
		r.a2aMu.Lock()
		for k := range r.a2aStreak {
			if strings.HasPrefix(k, msg.ChatID+"|") {
				delete(r.a2aStreak, k)
			}
		}
		r.a2aMu.Unlock()
	}

	// Blocked group ignores ALL messages (including @mentions) immediately
	if !isP2P && groupRule.Role == "ignore" {
		silent("屏蔽", "当前群已关闭响应")
		return
	}

	// 仅点名本人时交给个人托管，不因对方是机器人就拒绝受理。
	if !isP2P && !isMentioned && !isOwner && isOwnerMentioned(msg, bot) && r.store.IsPersonalGroupCovered(msg.Platform, msg.ChatID) {
		silent("个人托管优先", "消息点名了本人，由个人托管判断是否需要回复")
		r.rememberGroupBatch(ctx, bot, client, batch)
		return
	}

	// 跟进模式下允许不带 @ 的话题补充，但明确发给其他人的消息只作为背景。
	follow := !isP2P && !isMentioned && (groupRule.Role == "work_follow" || groupRule.Role == "casual_follow")
	if follow && len(msg.Mentions) > 0 {
		silent("仅 @ + 话题跟进", "消息明确 @ 了其他成员，未点名当前机器人")
		r.rememberGroupBatch(ctx, bot, client, batch)
		return
	}

	// Filter non-mentioned group messages early, buffering them for group context sharing first
	if !isP2P && !isMentioned && (groupRule.Role == "work_mentions" || groupRule.Role == "casual_mention") {
		silent("仅 @机器人", "消息未点名当前机器人")
		r.rememberGroupBatch(ctx, bot, client, batch)
		return
	}

	// Mark message_id in-flight so concurrent personal custody polls know a bot is already handling it
	if mid := strings.TrimSpace(msg.MessageID); mid != "" && (isP2P || isMentioned) {
		r.inFlightMsgs.Store(mid, struct{}{})
		defer r.inFlightMsgs.Delete(mid)
	}

	// 控制指令不经过分类，在执行前复用同一防循环限制。
	newTopic := (isP2P || isMentioned) && newTopicCmdRe.MatchString(strings.TrimSpace(cleanText))
	stop := (isP2P || isMentioned) && (executor.IsSlashStopCommand(cleanText) ||
		(executor.IsNaturalStopInterrupt(cleanText) && r.hasChatRunning(bot.BotID, msg.ChatID)))
	if senderIsBot && (newTopic || stop) {
		if note := r.peerLimitNote(bot.BotID, msg.ChatID, msg.SenderOpenID, false); note != "" {
			review.Status, review.Note = "silent", note
			return
		}
	}
	if newTopic {
		if err := r.store.CloseActiveChatWorkItems(bot.BotID, msg.ChatID); err != nil {
			controlReply("关闭原话题失败，请稍后重试。", !isP2P)
			review.Status, review.Note = "failed", "关闭原话题失败"
			return
		}
		r.cancelChatRunning(bot.BotID, msg.ChatID)
		r.exec.CloseScopePrefix(bot.BotID, "chat:"+msg.ChatID+":")
		r.ctxBuf.Reset(bot.BotID, msg.ChatID)
		_ = r.store.ResetConversationContext(bot.BotID, msg.ChatID)
		r.resetMu.Lock()
		r.chatReset[bot.BotID+"|"+msg.ChatID] = time.Now()
		r.resetMu.Unlock()
		reply := "已开启新话题，后续对话将使用全新上下文。"
		controlReply(reply, !isP2P)
		return
	}

	// Handle explicit /stop (or short stop interrupt while a task is actively running in this chat)
	// BEFORE acquiring session lock so in-flight work can be cancelled immediately without deadlocking on chatMu.
	if stop {
		cancelled := r.cancelChatRunning(bot.BotID, msg.ChatID)
		reply := "已收到停止指令，当前没有正在执行中的任务。"
		if cancelled > 0 {
			reply = fmt.Sprintf("已停止当前会话中 %d 个正在执行的任务。", cancelled)
		}
		controlReply(reply, !isP2P)
		return
	}

	// Serialize turns within the same (bot, chat, thread) so concurrent messages never create duplicate WorkItems
	threadKey := messageThread(msg)
	sessionLockKey := threadKey
	if isP2P {
		sessionLockKey = "p2p"
	}
	chatMu := r.chatLock(bot.BotID, msg.ChatID, sessionLockKey)
	chatMu.Lock()
	defer chatMu.Unlock()

	// Download all images/files attached across the merged batch into AttachmentsDir (outside PrivacyDenyPaths)
	attachDir := r.cfg.AttachmentsDir()
	excludeIDs := make(map[string]struct{}, len(batch)+6)
	for _, bm := range batch {
		if bm.MessageID != "" {
			excludeIDs[bm.MessageID] = struct{}{}
		}
		if client != nil {
			atts := client.DownloadAttachments(ctx, bm.MessageID, bm.MessageType, bm.ContentRaw, attachDir)
			attachments = append(attachments, atts...)
		}
	}
	if strings.TrimSpace(cleanText) == "" && len(attachments) > 0 {
		cleanText = "[用户发送了图片/文件附件，请查看附件内容并结合上下文回应]"
	}

	// Lookup existing WorkItem (thread match first, then active P2P session auto-resume)
	var existing *store.WorkItem
	existingNote := "接续已有工作事项话题"
	if msg.ParentID != "" {
		existing, _ = r.store.FindQuotedWork(bot.BotID, msg.ChatID, msg.ParentID)
	}
	if existing == nil && threadKey != "" {
		existing, _ = r.store.FindWorkItemByThread(bot.BotID, msg.ChatID, threadKey)
	}
	if existing == nil && isP2P {
		ttlMin := r.cfg.Policy.P2PSessionTTLMinutes
		if p2pItem, _ := r.store.FindLatestActiveP2PWorkItem(bot.BotID, msg.ChatID, time.Duration(ttlMin)*time.Minute); p2pItem != nil {
			existing = p2pItem
			existingNote = "自动续接私聊活跃会话"
		}
	}

	// For work_follow / casual_follow without @mention, only respond when continuing an existing thread WorkItem
	if follow && existing == nil {
		silent("仅 @ + 话题跟进", "未 @ 当前机器人，也未关联已有工作事项")
		r.rememberGroupBatch(ctx, bot, client, batch)
		return
	}

	if len(batch) > 1 {
		ids := make([]string, 0, len(batch))
		for _, bm := range batch {
			ids = append(ids, bm.MessageID)
		}
		if err := r.store.MergeBotReceipts(bot.BotID, msg.MessageID, r.RedactReviewText(msg.Text), ids); err != nil {
			log.Printf("合并接收记录失败：%v", err)
			return
		}
	}
	merged = true

	// Fetch quoted reply chain (prefer inline QuotedText from DingTalk, else walk parent_id chain via API)
	quotedText := strings.TrimSpace(msg.QuotedText)
	quoteTargetID := msg.ParentID
	if quoteTargetID == "" && existing == nil && msg.RootID != "" {
		quoteTargetID = msg.RootID
	}
	if quotedText == "" && client != nil && quoteTargetID != "" {
		chain, qAtts, err := client.GetReplyChain(ctx, quoteTargetID, 6, attachDir)
		if len(qAtts) > 0 {
			attachments = append(attachments, qAtts...)
		}
		if err == nil && len(chain) > 0 {
			quotedText = formatReplyChain(chain)
			for _, hm := range chain {
				if hm.MessageID != "" {
					excludeIDs[hm.MessageID] = struct{}{}
				}
			}
		} else if err != nil && len(qAtts) == 0 {
			if qText, qType, qRaw, err2 := client.GetMessageDetail(ctx, quoteTargetID); err2 == nil {
				quotedText = strings.TrimSpace(qText)
				excludeIDs[quoteTargetID] = struct{}{}
				if qType == "image" || qType == "file" || qType == "post" {
					qAtts2 := client.DownloadAttachments(ctx, quoteTargetID, qType, qRaw, attachDir)
					attachments = append(attachments, qAtts2...)
				}
			}
		}
	}

	// Build group/thread prior context (memory buffer first, Feishu im/v1/messages API fallback when empty on new session)
	chatContext := ""
	bucketKey := contextBucketKey(bot.BotID, msg.ChatID, msg.ThreadID, msg.RootID)
	beforeMs := historyBeforeMs(batch)
	var selected map[uint64]struct{}
	if !isP2P && beforeMs > 0 {
		var historyItems []im.HistoryMessage
		historyItems, selected = r.ctxBuf.SnapshotBefore(bucketKey, beforeMs)
		if len(historyItems) == 0 && existing == nil && client != nil {
			containerType := "chat"
			containerID := msg.ChatID
			if strings.TrimSpace(msg.ThreadID) != "" {
				containerType = "thread"
				containerID = msg.ThreadID
			}
			hCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			if fetched, err := client.ListRecentMessages(hCtx, containerType, containerID, 15, beforeMs); err == nil && len(fetched) > 0 {
				r.resetMu.Lock()
				resetAt := r.chatReset[bot.BotID+"|"+msg.ChatID]
				r.resetMu.Unlock()
				if !resetAt.IsZero() {
					cutMs := resetAt.UnixMilli()
					filtered := make([]im.HistoryMessage, 0, len(fetched))
					for _, hm := range fetched {
						if hm.CreateTimeMs > cutMs {
							filtered = append(filtered, hm)
						}
					}
					fetched = filtered
				}
				historyItems = fetched
			}
			cancel()
		}
		chatContext = formatHistoryContext(historyItems, excludeIDs, defaultHistoryMaxChars)
	}
	consumeContext := func() {
		r.ctxBuf.Consume(bucketKey, selected)
	}

	// 同一话题的收发只保存一次；分类、闲聊、工作模式切换从同一个数据源取历史。
	memoryThread := conversationThread(msg)
	prior := r.store.RecentTurns(bot.BotID, msg.ChatID, memoryThread, "", 0, float64(beforeMs)/1000, 4)
	priorChatMemory := formatTurns(prior, 2400)
	// Non-blocking Typing emoji ACK (Feishu eyes / DingTalk 🤔 思考中)
	var ack *im.TypingReactionAck
	if r.cfg.Policy.TypingAckEnabled && (isP2P || isMentioned) {
		ack = im.StartTypingAck(client, msg.MessageID, r.cfg.Policy.TypingAckEmoji)
		defer ack.Release()
	}

	// If the matched WorkItem is currently taken over in Orca, pause automatic handling (except explicit /todo slash command)
	_, isSlashTodo := executor.ParseSlashTodoCommand(cleanText)
	if existing != nil && existing.TakenOver && !isSlashTodo {
		existingRoute := "read"
		if existing.Access == "write" {
			existingRoute = "write"
		}
		_ = r.saveTurn(store.MessageRecord{
			BotID:            bot.BotID,
			ChatID:           msg.ChatID,
			ChatName:         chatName,
			ChatType:         msg.ChatType,
			SenderOpenID:     msg.SenderOpenID,
			SenderName:       senderName,
			IsOwner:          isOwner,
			TriggerMessageID: msg.MessageID,
			TriggerText:      r.RedactReviewText(cleanText),
			Route:            existingRoute,
			CreatedAt:        messageTime(msg),
			ThreadKey:        memoryThread,
			Status:           "taken_over",
			Backend:          "orca",
			WorkID:           existing.WorkID,
			Note:             formatExecutionNote(existingRoute, "", "事项已转 Orca 接管，暂停群内自动回复", ""),
		}, attachments)
		return
	}

	classifierContext := strings.TrimSpace(chatContext + "\n" + priorChatMemory)
	workChatContext := chatContext
	attachments = im.MergeAttachments(attachments)

	clsInput := executor.ClassifyInput{
		SenderID:      msg.SenderOpenID,
		SenderIsBot:   senderIsBot,
		ChatID:        msg.ChatID,
		ChatName:      chatName,
		Text:          cleanText,
		SenderName:    senderName,
		RecentContext: classifierContext,
		QuotedText:    quotedText,
		Attachments:   attachments,
		IsMentioned:   isMentioned,
		IsP2P:         isP2P,
		IsOwner:       isOwner,
		GroupRole:     groupRule.Role,
	}
	if existing != nil {
		clsInput.HasActiveWork = true
		clsInput.ActiveWorkTitle = existing.Title
		clsInput.ActiveWorkAccess = existing.Access
	}

	clsCtx, clsCancel := context.WithCancel(ctx)
	unregCls := r.registerRunningChat(bot.BotID, msg.ChatID, "classify", clsCancel)
	dec := r.RouteTurn(clsCtx, bot, clsInput)
	unregCls()
	clsCancelled := clsCtx.Err() != nil
	clsCancel()
	if dec.Outcome != "" {
		review.Status, review.Note = dec.Outcome, dec.Reason
	}
	review.Route = dec.Route
	if dec.Outcome == "silent" {
		review.Route = dec.SilentIntent
	}
	if clsCancelled || r.isRecalled(msg.MessageID) {
		review.Status, review.Note = "cancelled", "分类期间任务已取消或消息已撤回"
		return
	}
	if dec.TodoTitle != "" {
		noteBody := cleanText
		if quotedText != "" {
			noteBody = "【引用消息】" + quotedText + "\n\n" + cleanText
		}
		t, err := r.store.CreateTodo(store.Todo{
			BotID:            bot.BotID,
			Title:            dec.TodoTitle,
			Priority:         dec.Priority,
			SourceChatID:     msg.ChatID,
			SourceChatName:   chatName,
			SourceChatType:   msg.ChatType,
			TriggerMessageID: msg.MessageID,
			QuotedMessageID:  msg.ParentID,
			Note:             noteBody,
		})
		reply := fmt.Sprintf("已记入待办 `%s`：%s", t.TodoID, t.Title)
		review.Status, review.Note = "todo", "按请求收入跟进"
		if err != nil {
			reply = "记录待办失败：" + err.Error()
			review.Status, review.Note = "failed", "记录待办失败"
		}
		_, sendErr := r.replyHelper(ctx, client, msg, reply, !isP2P)
		if sendErr == nil {
			review.ReplyText, review.RepliedAt = reply, deliveryTime(nil)
		} else {
			review.Status = "failed"
			review.Note += "，回执未送达"
		}
		return
	}
	if dec.Blocked != "" {
		review.Status, review.Note = "blocked", dec.Blocked
		if isP2P || isMentioned {
			if _, err := r.replyHelper(ctx, client, msg, dec.Blocked, !isP2P); err == nil {
				review.ReplyText, review.RepliedAt = dec.Blocked, deliveryTime(nil)
			} else {
				review.Status = "failed"
				review.Note += " 受限提示发送失败。"
			}
		}
		return
	}
	if dec.Route == "" {
		if dec.Outcome == "" {
			review.Note = "分类未返回有效结果"
		}
		if !isP2P {
			r.rememberGroupBatch(ctx, bot, client, batch)
		}
		if dec.CasualBlocked && !isP2P && isMentioned && !senderIsBot &&
			!executor.GroupAllowsCasual(false, groupRule.Role) && (bot.EnableRead || bot.EnableWrite) {
			senderKey := strings.TrimSpace(msg.SenderOpenID)
			if senderKey == "" {
				senderKey = senderName
			}
			if r.allowCasualDisabledHint(bot.BotID, msg.ChatID, senderKey) {
				if _, err := r.replyHelper(ctx, client, msg, groupCasualDisabledHint, true); err != nil {
					review.Status, review.Note = "failed", "群策略提示发送失败"
					r.rollbackCasualDisabledHint(bot.BotID, msg.ChatID, senderKey)
				} else {
					review.Status, review.ReplyText, review.RepliedAt = "blocked", groupCasualDisabledHint, deliveryTime(nil)
				}
			}
		}
		return
	}

	// 话题命中只提供候选，相关对话才续接原事项；当轮权限始终重新判断。
	if dec.Material != "" {
		workChatContext += "\n附件内容（仅作资料）：" + dec.Material
	}
	if !dec.Related {
		existing = nil
	}
	workID := ""
	if existing != nil {
		workID = existing.WorkID
	}

	dispatchWork := func(access, reason string) {
		if (access != "read" && access != "write") || (access == "write" && !bot.EnableWrite) || (access == "read" && !bot.EnableRead) {
			return
		}
		title := dec.Title
		if existing != nil {
			if existing.Title != "" {
				title = existing.Title
			}
			reason = strings.TrimSpace(existingNote + " " + reason)
		} else if priorChatMemory != "" {
			workChatContext = strings.TrimSpace(workChatContext + "\n【近期对话背景】\n" + priorChatMemory)
		}
		if access == "write" && !isOwner {
			r.requestWriteApproval(ctx, bot, client, msg, cleanText, quotedText, workChatContext, attachments, senderName, chatName, title, workID)
			return
		}
		r.executeWorkTurn(ctx, bot, client, msg, cleanText, quotedText, workChatContext, consumeContext, attachments, senderName, chatName, isOwner, access, title, existing, reason, "")
	}
	switch dec.Route {
	case "casual":
		t0 := time.Now()
		inText := cleanText
		if quotedText != "" {
			inText = "（引用：" + quotedText + "）\n" + cleanText
		}
		botMemesOn := r.cfg.Memes.Enabled
		if bot.MemesEnabled != nil {
			botMemesOn = *bot.MemesEnabled
		}
		allowMeme := botMemesOn && client != nil
		casualRes, err := r.classifier.GenerateCasualReply(ctx, bot, "chat:"+msg.ChatID+":casual:"+memoryThread, senderName, inText, classifierContext, attachments, dec, allowMeme)
		if ctx.Err() != nil || r.isRecalled(msg.MessageID) {
			review.Status, review.Note = "cancelled", "执行期间任务已取消或消息已撤回"
			return
		}
		consumeContext()
		reply := casualRes.Reply
		memeQuery := casualRes.MemeQuery
		status := "done"
		execExtra := ""
		if err != nil {
			status = "failed"
			reply = "抱歉，刚才走神了一下，请稍后再试试。"
			execExtra = fmt.Sprintf("异常：%v", err)
		}
		sentID, sendErr := r.replyHelper(ctx, client, msg, reply, !isP2P && threadKey != "")
		if sendErr != nil && status == "done" {
			status = "failed"
			execExtra = fmt.Sprintf("消息回发失败：%v", sendErr)
		}
		// 进入 casual 分支即表示当前私聊或群聊已开启闲聊；按总开关与语境判断选择性附发表情包
		if status == "done" && allowMeme && memeQuery != "" {
			memeCfg := config.Config{
				Memes: r.cfg.Memes,
				Proxy: r.cfg.Proxy,
			}
			if strings.TrimSpace(bot.MemeStrategy) != "" {
				memeCfg.Memes.Strategy = bot.MemeStrategy
			}
			if bot.MemeWeights != nil {
				if bot.MemeWeights.Local > 0 {
					memeCfg.Memes.LocalWeight = bot.MemeWeights.Local
				}
				if bot.MemeWeights.Memecub > 0 {
					memeCfg.Memes.OnlineWeight = bot.MemeWeights.Memecub
				}
			}
			memeDir := filepath.Join(r.cfg.Service.BotHubRoot, "memes")
			if meme := feishu.PickMemeSmart(ctx, &memeCfg, memeDir, filepath.Join(r.cfg.RuntimeDir(), "meme-cache"), memeQuery); meme != nil {
				if _, upErr := client.UploadAndSendImage(ctx, meme.Path, msg.MessageID, msg.ChatID, false); upErr == nil {
					tag := fmt.Sprintf("已附发表情包（%s）", memeQuery)
					if execExtra != "" {
						execExtra += " · " + tag
					} else {
						execExtra = tag
					}
				}
			}
		}
		casualModelLabel := formatModelLabel(bot.CasualAgent, bot.CasualModel, bot.CasualEffort, bot.CasualFast)
		_ = r.saveTurn(store.MessageRecord{
			BotID:            bot.BotID,
			ChatID:           msg.ChatID,
			ChatName:         chatName,
			ChatType:         msg.ChatType,
			SenderOpenID:     msg.SenderOpenID,
			SenderName:       senderName,
			IsOwner:          isOwner,
			TriggerMessageID: msg.MessageID,
			TriggerText:      r.RedactReviewText(cleanText),
			Route:            "casual",
			WorkID:           workID,
			ThreadKey:        memoryThread,
			CreatedAt:        messageTime(msg),
			RepliedAt:        deliveryTime(sendErr),
			SentMessageID:    sentID,
			Status:           status,
			Backend:          "local",
			ReplyText:        reply,
			Note:             formatExecutionNote("casual", casualModelLabel, dec.Reason, execExtra),
			ModelLabel:       casualModelLabel,
			DurationMs:       time.Since(t0).Milliseconds(),
		}, attachments)
		return

	case "read", "write":
		dispatchWork(dec.Route, dec.Reason)
	}
}

func (r *Router) requestWriteApproval(
	ctx context.Context,
	bot config.BotConfig,
	client im.Client,
	msg feishu.IncomingMessage,
	cleanText, quotedText, chatContext string,
	attachments []feishu.Attachment,
	senderName, chatName, title, existingWorkID string,
) {
	ttlSec := bot.ActionTTLSeconds
	if ttlSec <= 0 {
		ttlSec = r.cfg.Policy.ApprovalTTLSeconds
	}
	if ttlSec <= 0 {
		ttlSec = 86400
	}
	appr, err := r.store.CreateApproval(store.Approval{
		BotID:            bot.BotID,
		ActionType:       "work_write",
		RequesterOpenID:  msg.SenderOpenID,
		RequesterName:    senderName,
		ChatID:           msg.ChatID,
		ChatName:         chatName,
		TriggerMessageID: msg.MessageID,
		Summary:          title,
		Access:           "write",
		WorkID:           existingWorkID,
		RiskReason:       fmt.Sprintf("非本人发起写入修改，需要主人审批确认后在工作区（%s）执行", bot.WorkspaceRoot),
		Payload: map[string]any{
			"clean_text":       cleanText,
			"quoted_text":      quotedText,
			"chat_context":     chatContext,
			"attachments":      attachments,
			"sender_name":      senderName,
			"chat_name":        chatName,
			"chat_type":        msg.ChatType,
			"received_at_ms":   msg.CreateTimeMs,
			"root_id":          msg.RootID,
			"parent_id":        msg.ParentID,
			"thread_id":        msg.ThreadID,
			"existing_work_id": existingWorkID,
			"title":            title,
		},
		ExpiresAt: float64(time.Now().Add(time.Duration(ttlSec) * time.Second).Unix()),
	})
	if err != nil {
		return
	}

	notice := fmt.Sprintf("涉及代码或配置写入，已提交审批单 `%s` 给 %s，批准后将在机器人工作区执行。", appr.ActionID, bot.OwnerName)
	_ = r.saveTurn(store.MessageRecord{
		BotID:            bot.BotID,
		ChatID:           msg.ChatID,
		ChatName:         chatName,
		ChatType:         msg.ChatType,
		SenderOpenID:     msg.SenderOpenID,
		SenderName:       senderName,
		TriggerMessageID: msg.MessageID,
		TriggerText:      r.RedactReviewText(cleanText),
		Route:            "write",
		RecordID:         appr.ActionID,
		CreatedAt:        messageTime(msg),
		ThreadKey:        conversationThread(msg),
		Status:           "pending_approval",
		Backend:          "local",
		ReplyText:        notice,
		Note:             formatExecutionNote("write", "", "非本人发起写入修改，已提交审批 "+appr.ActionID, ""),
		ApprovalID:       appr.ActionID,
		WorkID:           existingWorkID,
	}, attachments)
	_, _ = r.replyHelper(ctx, client, msg, notice, msg.ChatType != "p2p")
	// Send interactive approval card directly to owner's Bot DM window
	notifyCard := r.cfg.Policy.ApprovalNotifyMode != "off"
	if bot.NotifyOwnerDM != nil {
		notifyCard = *bot.NotifyOwnerDM
	}
	if client != nil && bot.OwnerOpenID != "" && notifyCard {
		card := feishu.BuildApprovalCard(
			appr.ActionID,
			"work_write",
			senderName,
			chatName,
			title,
			cleanText,
			"pending",
		)
		if cardMID, err := client.SendCard(ctx, "open_id", bot.OwnerOpenID, card); err == nil && cardMID != "" {
			_ = r.store.UpdateApprovalCard(appr.ActionID, cardMID)
		}
	}

}

func (r *Router) HandleCardAction(ctx context.Context, act feishu.CardAction) (string, map[string]any) {
	op, _ := act.ActionValue["op"].(string)
	if op != "approval_decide" {
		return "", nil
	}
	actionID, _ := act.ActionValue["action_id"].(string)
	decision, _ := act.ActionValue["decision"].(string)
	bot, ok := r.cfg.BotByID(act.BotID)
	if !ok {
		return "目标机器人不存在", nil
	}
	if bot.OwnerOpenID == "" || act.OperatorOpenID != bot.OwnerOpenID {
		return "仅主人本人可审批操作", nil
	}
	if strings.HasPrefix(actionID, "D-") && r.personalApprover != nil {
		d, err := r.store.GetPersonalDraft(actionID)
		if err != nil || d == nil || d.BotID != bot.BotID {
			return "该草稿已处理或不存在", nil
		}
		var status string
		switch decision {
		case "approve", "approved":
			if err := r.personalApprover.SendApprovedDraft(ctx, actionID, ""); err != nil {
				return "发送失败：" + err.Error(), nil
			}
			status = "approved"
		case "todo":
			if _, err := r.personalApprover.ConvertDraftToTodo(ctx, actionID); err != nil {
				return "转待办失败：" + err.Error(), nil
			}
			status = "todo"
		case "reject", "ignore":
			if err := r.personalApprover.IgnoreDraft(ctx, actionID); err != nil {
				return "静默处理失败：" + err.Error(), nil
			}
			status = "silent"
		default:
			return "未知操作", nil
		}
		return "已处理", r.DraftCard(d, status)
	}
	original, err := r.store.GetApproval(actionID)
	if err != nil || original == nil || original.BotID != bot.BotID {
		return "审批单不存在", nil
	}
	appr, ok, err := r.DecideApproval(ctx, actionID, decision, act.OperatorOpenID)
	if err != nil {
		return "处理失败：" + err.Error(), nil
	}
	if !ok || appr == nil {
		return "该审批单已处理或不存在", nil
	}
	detail, _ := appr.Payload["clean_text"].(string)
	if detail == "" {
		detail, _ = appr.Payload["draft_text"].(string)
	}
	card := feishu.BuildApprovalCard(
		appr.ActionID,
		appr.ActionType,
		appr.RequesterName,
		appr.ChatName,
		appr.Summary,
		detail,
		appr.Status,
	)
	return "已处理", card
}

func (r *Router) DecideApproval(ctx context.Context, actionID, decision, decidedBy string) (*store.Approval, bool, error) {
	appr, err := r.store.GetApproval(actionID)
	if err != nil || appr == nil {
		return nil, false, fmt.Errorf("未找到审批单 %s", actionID)
	}
	if appr.ActionType != "work_write" && appr.ActionType != "personal_write" {
		return nil, false, fmt.Errorf("不是写入审批单")
	}
	var newStatus string
	switch decision {
	case "approve", "approved":
		newStatus = "approved"
	case "reject", "rejected":
		newStatus = "rejected"
	case "ignore", "ignored":
		newStatus = "ignored"
	default:
		return nil, false, fmt.Errorf("无效的审批操作")
	}
	updated, changed, err := r.store.DecideApproval(actionID, newStatus, decidedBy, "", "")
	if err != nil || !changed {
		return updated, changed, err
	}
	if appr.ActionType == "personal_write" {
		if err := r.store.ResumePersonalWrites(); err != nil {
			return updated, true, err
		}
		if newStatus == "approved" && r.personalApprover != nil {
			r.personalApprover.WakePersonal()
		}
	}
	if appr.ActionType == "work_write" && newStatus != "approved" {
		r.store.CancelPendingWrite(actionID)
	}

	// Update interactive card if triggered from Web Console
	if appr.CardMessageID != "" {
		if client := r.BotClient(appr.BotID); client != nil {
			detail, _ := appr.Payload["clean_text"].(string)
			if detail == "" {
				detail, _ = appr.Payload["draft_text"].(string)
			}
			_ = client.UpdateCard(ctx, appr.CardMessageID, feishu.BuildApprovalCard(
				appr.ActionID, appr.ActionType, appr.RequesterName, appr.ChatName, appr.Summary, detail, newStatus,
			))
		}
	}

	// 忽略只结束本次申请并更新原审批卡，不执行、不通知发起人。
	if newStatus == "ignored" {
		return updated, true, nil
	}
	// 托管写入只恢复原计划，机器人写入才在原会话回发结果。
	if appr.ActionType == "work_write" {
		bot, ok := r.cfg.BotByID(appr.BotID)
		if !ok {
			r.store.CancelPendingWrite(actionID)
			return updated, true, fmt.Errorf("审批单关联的机器人 %q 已不存在", appr.BotID)
		}
		client := r.BotClient(bot.BotID)
		cleanText, _ := appr.Payload["clean_text"].(string)
		quotedText, _ := appr.Payload["quoted_text"].(string)
		chatContext, _ := appr.Payload["chat_context"].(string)
		chatType, _ := appr.Payload["chat_type"].(string)
		receivedAt, _ := appr.Payload["received_at_ms"].(float64)
		rootID, _ := appr.Payload["root_id"].(string)
		parentID, _ := appr.Payload["parent_id"].(string)
		threadID, _ := appr.Payload["thread_id"].(string)
		existingWorkID, _ := appr.Payload["existing_work_id"].(string)
		if existingWorkID == "" {
			existingWorkID = appr.WorkID
		}
		title, _ := appr.Payload["title"].(string)
		atts := decodePayloadAttachments(appr.Payload["attachments"])
		var existing *store.WorkItem
		if existingWorkID != "" {
			existing, _ = r.store.GetWorkItem(existingWorkID)
			if newStatus == "approved" && (existing == nil || existing.BotID != bot.BotID || existing.SourceChatID != appr.ChatID || existing.TakenOver || existing.Status == "closed") {
				r.store.CancelPendingWrite(actionID)
				return updated, true, fmt.Errorf("事项不可继续，未执行写入")
			}
		}
		if newStatus == "approved" && (!bot.IsEnabled() || !bot.EnableWrite) {
			r.store.CancelPendingWrite(actionID)
			return updated, true, fmt.Errorf("写入能力已关闭")
		}
		msg := feishu.IncomingMessage{
			Platform:     im.NormalizePlatform(bot.Platform),
			BotID:        bot.BotID,
			MessageID:    appr.TriggerMessageID,
			CreateTimeMs: int64(receivedAt),
			RootID:       rootID,
			ParentID:     parentID,
			ThreadID:     threadID,
			ChatID:       appr.ChatID,
			ChatType:     chatType,
			SenderOpenID: appr.RequesterOpenID,
			Text:         cleanText,
		}
		mention := formatRequesterMention(bot.Platform, chatType, appr.RequesterOpenID, appr.RequesterName)
		if newStatus == "rejected" {
			go func() {
				notice := fmt.Sprintf("%s审批单 `%s` 未获批准，本次写入请求已取消。", mention, appr.ActionID)
				_, _ = r.replyHelper(r.baseCtx, client, msg, notice, chatType != "p2p")
			}()
		} else if newStatus == "approved" {
			ownerLabel := strings.TrimSpace(bot.OwnerName)
			if ownerLabel == "" {
				ownerLabel = "主人"
			}
			go func() {
				notice := fmt.Sprintf("%s%s已批准审批单 `%s`，正在工作区开始执行，完成后会直接回复结果。", mention, ownerLabel, appr.ActionID)
				_, _ = r.replyHelper(r.baseCtx, client, msg, notice, chatType != "p2p")
				r.executeWorkTurn(r.baseCtx, bot, client, msg, cleanText, quotedText, chatContext, nil, atts, appr.RequesterName, appr.ChatName, false, "write", title, existing, fmt.Sprintf("主人已批准写入审批单 %s，进入工作区执行", appr.ActionID), appr.ActionID)
			}()
		}
	}
	return updated, true, nil
}

func formatRequesterMention(platform, chatType, openID, name string) string {
	if chatType == "p2p" {
		return ""
	}
	oid := strings.TrimSpace(openID)
	display := strings.TrimSpace(name)
	if im.NormalizePlatform(platform) == im.PlatformFeishu && oid != "" {
		if display == "" {
			display = "请求人"
		}
		return fmt.Sprintf(`<at user_id="%s">%s</at> `, oid, display)
	}
	if display != "" && !isRawPlatformID(display) {
		return "@" + display + " "
	}
	return ""
}

func decodePayloadAttachments(raw any) []feishu.Attachment {
	arr, ok := raw.([]any)
	if !ok || len(arr) == 0 {
		return nil
	}
	out := make([]feishu.Attachment, 0, len(arr))
	for _, it := range arr {
		m, ok := it.(map[string]any)
		if !ok {
			continue
		}
		a := feishu.Attachment{}
		a.Type, _ = m["type"].(string)
		a.Key, _ = m["key"].(string)
		a.Name, _ = m["name"].(string)
		a.LocalPath, _ = m["local_path"].(string)
		if a.LocalPath != "" {
			out = append(out, a)
		}
	}
	return out
}

func (r *Router) resolveGroupRule(bot config.BotConfig, chatID string) config.GroupRule {
	for _, g := range bot.Groups {
		if g.ChatID == chatID {
			return g
		}
	}
	defRole := strings.TrimSpace(bot.DefaultGroupRole)
	if defRole == "" {
		defRole = strings.TrimSpace(r.cfg.Policy.DefaultGroupRole)
	}
	if defRole == "" {
		defRole = "work_follow"
	}
	return config.GroupRule{
		ChatID: chatID,
		Role:   defRole,
	}
}

func (r *Router) tryHandleTextApproval(ctx context.Context, bot config.BotConfig, client im.Client, msg im.IncomingMessage, verb, code string) bool {
	decision := "reject"
	vLow := strings.ToLower(verb)
	if vLow == "批准" || vLow == "同意" || vLow == "通过" || vLow == "approve" {
		decision = "approve"
	}
	code = strings.TrimSpace(code)
	if code == "" && strings.TrimSpace(msg.QuotedText) != "" {
		if qm := dtApprIDRe.FindStringSubmatch(msg.QuotedText); len(qm) == 2 {
			code = qm[1]
		}
	}
	low := strings.ToLower(code)

	pending, err := r.store.ListApprovals(bot.BotID, "pending", 200)
	if err != nil {
		return true
	}
	var matched []store.Approval
	for _, a := range pending {
		if low == "" || strings.HasSuffix(strings.ToLower(a.ActionID), low) {
			matched = append(matched, a)
		}
	}
	if r.personalApprover != nil && (low == "" || strings.HasPrefix(low, "d-") || !strings.HasPrefix(low, "a-")) {
		drafts, _ := r.store.ListPersonalDraftsFiltered(bot.BotID, "pending", 200)
		var matchedDrafts []store.PersonalDraft
		for _, d := range drafts {
			idLow := strings.ToLower(d.DraftID)
			if low == "" || idLow == low || strings.HasSuffix(idLow, low) {
				matchedDrafts = append(matchedDrafts, d)
			}
		}
		if len(matchedDrafts)+len(matched) > 1 {
			_, _ = r.replyHelper(ctx, client, msg, "请引用要处理的那张卡片，或附完整单号。", false)
			return true
		}
		if len(matchedDrafts) == 1 {
			d := matchedDrafts[0]
			if verb == "收入跟进" {
				if _, err := r.personalApprover.ConvertDraftToTodo(ctx, d.DraftID); err != nil {
					_, _ = r.replyHelper(ctx, client, msg, "未能收入跟进", false)
				} else {
					_, _ = r.replyHelper(ctx, client, msg, "已收入跟进", false)
				}
			} else if decision == "approve" {
				if err := r.personalApprover.SendApprovedDraft(ctx, d.DraftID, ""); err != nil {
					_, _ = r.replyHelper(ctx, client, msg, "草稿代发失败："+err.Error(), false)
					return true
				}
				_, _ = r.replyHelper(ctx, client, msg, fmt.Sprintf("已以你的身份发送草稿 `%s`。", d.DraftID), false)
			} else {
				_ = r.personalApprover.IgnoreDraft(ctx, d.DraftID)
				_, _ = r.replyHelper(ctx, client, msg, fmt.Sprintf("已静默处理个人回复草稿 `%s`。", d.DraftID), false)
			}
			return true
		}
	}

	if len(matched) == 0 {
		if low != "" {
			_, _ = r.replyHelper(ctx, client, msg, "未找到匹配的待审批单。", false)
			return true
		}
		return false
	}
	if len(matched) > 1 {
		_, _ = r.replyHelper(ctx, client, msg, fmt.Sprintf("当前有 %d 条待审批单，请直接**引用**要处理的那条审批消息并回复「批准」或「拒绝」。", len(matched)), false)
		return true
	}
	if verb == "收入跟进" || verb == "静默" || verb == "忽略" {
		return true
	}
	target := matched[0]
	_, changed, err := r.DecideApproval(ctx, target.ActionID, decision, msg.SenderOpenID)
	if err != nil {
		_, _ = r.replyHelper(ctx, client, msg, "审批处理失败："+err.Error(), false)
		return true
	}
	if !changed {
		_, _ = r.replyHelper(ctx, client, msg, fmt.Sprintf("审批单 `%s` 已处理或已过期。", target.ActionID), false)
		return true
	}
	if decision == "approve" {
		_, _ = r.replyHelper(ctx, client, msg, fmt.Sprintf("已批准审批单 `%s`，正在机器人工作区开始执行。", target.ActionID), false)
	} else {
		_, _ = r.replyHelper(ctx, client, msg, fmt.Sprintf("已拒绝审批单 `%s`。", target.ActionID), false)
	}
	return true
}

func isBotMentioned(msg feishu.IncomingMessage, bot config.BotConfig) bool {
	if msg.Platform == im.PlatformDingTalk && msg.ChatType == "group" {
		return true
	}
	for _, m := range msg.Mentions {
		if bot.BotOpenID != "" && m.OpenID != "" {
			if m.OpenID == bot.BotOpenID {
				return true
			}
			continue
		}
		if bot.Name != "" && strings.EqualFold(strings.TrimSpace(m.Name), strings.TrimSpace(bot.Name)) {
			return true
		}
	}
	return false
}

func isOwnerMentioned(msg feishu.IncomingMessage, bot config.BotConfig) bool {
	for _, m := range msg.Mentions {
		oid := strings.TrimSpace(m.OpenID)
		name := strings.TrimSpace(m.Name)
		if strings.EqualFold(oid, "all") || strings.EqualFold(name, "all") || name == "所有人" {
			continue
		}
		if bot.OwnerOpenID != "" && oid != "" && oid == bot.OwnerOpenID {
			return true
		}
		if bot.OwnerName != "" && name != "" && strings.EqualFold(name, strings.TrimSpace(bot.OwnerName)) {
			return true
		}
	}
	return false
}

func stripBotMention(text, botName string) string {
	s := strings.TrimSpace(text)
	if botName != "" {
		s = strings.TrimSpace(strings.ReplaceAll(s, "@"+botName, ""))
	}
	return s
}

func (r *Router) replyHelper(ctx context.Context, client im.Client, msg feishu.IncomingMessage, text string, inThread bool) (string, error) {
	if client == nil || strings.TrimSpace(text) == "" {
		return "", fmt.Errorf("没有可用的消息客户端或回复内容")
	}
	if msg.ChatType != "p2p" && msg.ChatID != "" {
		if resolver, ok := client.(im.GroupMentionResolver); ok {
			text = resolver.ResolveGroupMentions(ctx, msg.ChatID, text)
		}
	}
	if msg.MessageID != "" {
		mid, err := client.ReplyText(ctx, msg.MessageID, text, inThread)
		if err == nil {
			return mid, nil
		}
	}
	if msg.ChatType == "p2p" && client.Platform() == im.PlatformDingTalk {
		target := strings.TrimSpace(msg.SenderOpenID)
		if target == "" {
			target = strings.TrimSpace(msg.ChatID)
		}
		return client.SendText(ctx, "open_id", target, text)
	}
	return client.SendText(ctx, "chat_id", msg.ChatID, text)
}

func isRawPlatformID(s string) bool {
	s = strings.TrimSpace(s)
	return strings.HasPrefix(s, "ou_") || strings.HasPrefix(s, "oc_") || strings.HasPrefix(s, "on_") || strings.HasPrefix(s, "cli_")
}

func (r *Router) SetTunnelManager(tm *tunnel.Manager) { r.tunnel = tm }

// 仅由主人私聊指令调用。已主动关闭的公网访问始终保持关闭。
func (r *Router) buildOwnerWebSummary(ctx context.Context) string {
	cc := r.cfg.ConsoleSnapshot()
	localURL := cc.LocalBaseURL()
	remoteLine := "已关闭，可在控制台「系统配置 → 远程 Web 访问」中开启"
	if cc.TunnelEnabled && r.tunnel != nil {
		s := r.tunnel.WebStatus(ctx)
		switch {
		case !s.Enabled:
		case s.RetryAt > 0:
			remoteLine = s.LastError
		case s.State == "connected" && s.PublicURL != "":
			remoteLine = s.PublicURL + "（已连接）"
		case s.State == "connected":
			remoteLine = "固定隧道已连接，请在系统配置中填写访问域名"
		case s.State == "installing":
			remoteLine = "正在安装隧道组件，请稍后再查"
		case s.State == "error":
			remoteLine = "暂时无法连接，请在系统配置中查看隧道状态"
		default:
			remoteLine = "正在检查或恢复原连接，请稍后再查"
		}
	}
	return fmt.Sprintf("BotHub Web 控制台访问信息：\n本地地址: %s\n远程域名: %s\nWeb Key: %s\n\n提示: 登录后保持 400 天有效并随访问自动续期；可在「系统配置」或终端执行 bot-hub web --set-key <新密码> 自定义修改。", localURL, remoteLine, cc.WebKey)
}

func sendPlainReplyOrDM(ctx context.Context, client im.Client, msg feishu.IncomingMessage, text string) error {
	if client == nil {
		return fmt.Errorf("bot client unavailable")
	}
	if msg.MessageID != "" {
		if _, err := client.ReplyPlainText(ctx, msg.MessageID, text, false); err == nil {
			return nil
		}
	}
	if client.Platform() == im.PlatformDingTalk {
		target := strings.TrimSpace(msg.SenderOpenID)
		if target == "" {
			target = strings.TrimSpace(msg.ChatID)
		}
		_, err := client.SendPlainText(ctx, "open_id", target, text)
		return err
	}
	_, err := client.SendPlainText(ctx, "chat_id", msg.ChatID, text)
	return err
}

func (r *Router) replyOwnerWebInfo(ctx context.Context, bot config.BotConfig, client im.Client, msg feishu.IncomingMessage, review store.MessageRecord) {
	if ctx == nil {
		ctx = context.Background()
	}
	sendCtx, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()

	fullReply := r.buildOwnerWebSummary(sendCtx)
	review.Status, review.Note = "done", "已私聊发送控制台访问信息，凭据不保留"
	if err := sendPlainReplyOrDM(sendCtx, client, msg, fullReply); err != nil {
		review.Status, review.Note = "failed", "控制台访问指令回复失败"
		log.Printf("控制台私聊回复失败，机器人 %s", bot.BotID)
	} else {
		review.RepliedAt = deliveryTime(nil)
	}
	r.finishReview(review)
}

// NotifyQuickTunnelReady delivers a plain-text owner DM per bound platform (at most 1 primary/connected bot
// per platform, never reusing OpenIDs across distinct apps), retrying only platforms still connecting at startup.
func (r *Router) NotifyQuickTunnelReady(ctx context.Context, pubURL string) {
	pubURL = strings.TrimSpace(pubURL)
	if pubURL == "" {
		return
	}
	text := fmt.Sprintf("BotHub 远程控制台临时域名已连接就绪:\n%s\n\n(如需查看登录密钥，可在此私聊发送 /web)", pubURL)
	sentPlatforms := make(map[string]bool)

	for attempt := 0; attempt < 8; attempt++ {
		if ctx.Err() != nil || !r.cfg.TunnelNotifyOwnerEnabled() {
			return
		}
		if r.tunnel != nil {
			s := r.tunnel.Snapshot()
			if s.Mode != "quick" || s.State != "connected" || s.PublicURL != pubURL {
				return
			}
		}

		bots := r.cfg.BotsSnapshot()
		wantedPlatforms := make(map[string][]config.BotConfig)
		for _, b := range bots {
			if !b.IsEnabled() || strings.TrimSpace(b.OwnerOpenID) == "" {
				continue
			}
			plat := im.NormalizePlatform(b.Platform)
			if b.IsPrimary {
				wantedPlatforms[plat] = append([]config.BotConfig{b}, wantedPlatforms[plat]...)
			} else {
				wantedPlatforms[plat] = append(wantedPlatforms[plat], b)
			}
		}
		if len(wantedPlatforms) == 0 {
			return
		}

		pendingCount := 0
		for plat, candidates := range wantedPlatforms {
			if sentPlatforms[plat] {
				continue
			}
			delivered := false
			for _, bot := range candidates {
				client := r.BotClient(bot.BotID)
				if client == nil || !client.IsConnected() {
					continue
				}
				sendCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
				_, err := client.SendPlainText(sendCtx, "open_id", strings.TrimSpace(bot.OwnerOpenID), text)
				cancel()
				if err == nil {
					sentPlatforms[plat] = true
					delivered = true
					break
				}
			}
			if !delivered {
				pendingCount++
			}
		}

		if pendingCount == 0 {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(3 * time.Second):
		}
	}
}

func formatExecutionNote(route, modelLabel, reason, extra string) string {
	laneName := map[string]string{
		"read":   "读取排查",
		"write":  "写入修改",
		"casual": "日常闲聊",
	}[route]
	if laneName == "" {
		laneName = "对话"
	}

	r := strings.TrimSpace(reason)
	if r != "" && isMachineCode(r) {
		r = ""
	}

	parts := []string{laneName}
	if m := strings.TrimSpace(modelLabel); m != "" {
		parts = append(parts, m)
	}
	if r != "" {
		parts = append(parts, r)
	}
	if ex := strings.TrimSpace(extra); ex != "" {
		parts = append(parts, ex)
	}
	return strings.Join(parts, " · ")
}

func formatModelLabel(engine, model, effort string, fast bool) string {
	eng := strings.ToLower(strings.TrimSpace(engine))
	vendor := engine
	switch eng {
	case config.EngineCodex:
		vendor = "Codex"
	case config.EngineClaude:
		vendor = "Claude"
	case config.EngineAntigravity:
		vendor = "Antigravity"
	}
	parts := make([]string, 0, 4)
	if vendor != "" {
		parts = append(parts, vendor)
	}
	if m := strings.TrimSpace(model); m != "" {
		parts = append(parts, m)
	}
	if ef := strings.TrimSpace(effort); ef != "" {
		parts = append(parts, ef)
	}
	// 只有 Codex 驱动会把快速模式传给模型服务。
	if eng == config.EngineCodex && fast {
		parts = append(parts, "Fast")
	}
	return strings.Join(parts, " / ")
}

func isMachineCode(s string) bool {
	for _, ch := range s {
		if !((ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '_' || ch == '-') {
			return false
		}
	}
	return true
}

func (r *Router) rememberGroupBatch(ctx context.Context, bot config.BotConfig, client im.Client, batch []feishu.IncomingMessage) {
	for _, bm := range batch {
		text := strings.TrimSpace(bm.Text)
		if text == "" {
			continue
		}
		senderName := strings.TrimSpace(bm.SenderName)
		if senderName == "" {
			if bm.SenderType == "app" {
				senderName = "机器人"
			} else if client != nil && bm.SenderOpenID != "" {
				rCtx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
				senderName = client.ResolveUserNameInChat(rCtx, bm.ChatID, bm.SenderOpenID)
				cancel()
			} else {
				senderName = bm.SenderOpenID
			}
		}
		bucketKey := contextBucketKey(bot.BotID, bm.ChatID, bm.ThreadID, bm.RootID)
		r.ctxBuf.Remember(bucketKey, im.HistoryMessage{
			MessageID:    bm.MessageID,
			ParentID:     bm.ParentID,
			RootID:       bm.RootID,
			ThreadID:     bm.ThreadID,
			SenderID:     bm.SenderOpenID,
			SenderName:   senderName,
			SenderType:   bm.SenderType,
			MessageType:  bm.MessageType,
			Text:         text,
			CreateTimeMs: bm.CreateTimeMs,
		})
	}
}
