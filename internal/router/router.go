package router

import (
	"context"
	"fmt"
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
)

type PersonalDraftApprover interface {
	SendApprovedDraft(ctx context.Context, draftID, overrideText string) error
	MarkDraftManualSent(ctx context.Context, draftID, overrideText string) error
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

	memeMu     sync.Mutex
	lastMemeAt map[string]time.Time

	casualHintMu     sync.Mutex
	lastCasualHintAt map[string]time.Time

	inFlightMsgs sync.Map // trigger_message_id -> struct{}

	personalApprover   PersonalDraftApprover
	remoteInfoProvider func() (publicURL, state, mode string)
}

type peerBotStreak struct {
	count  int
	lastAt time.Time
}

var (
	a2aReceiptRe   = regexp.MustCompile(`(?i)^(收到|好的|明白|了解|已记录|已收到|ok|roger|noted|thanks|谢谢)[。！!.\s]*$`)
	dtTextApprRe   = regexp.MustCompile(`(?i)^(批准|同意|通过|approve|拒绝|驳回|reject)\s*([a-zA-Z0-9_-]*)$`)
	dtApprIDRe     = regexp.MustCompile(`\b([AD]-[A-Za-z0-9]{4,12})\b`)
	newTopicCmdRe  = regexp.MustCompile(`(?i)^(/new|新话题|开启新话题|新建话题)[。！!.\s]*$`)
	webCmdRe       = regexp.MustCompile(`(?i)^/web[。！!.\s]*$`)
	memeExplicitRe = regexp.MustCompile(`(?i)((发个|发张|来个|来张|整张|整点|给个|配个|配点|丢个|甩个).{0,6}(表情包|图)|斗图)`)
	memeNegativeRe = regexp.MustCompile(`(?i)(别发|不要发|少发|停发|收手|太糊|太大|太小|模糊)`)
)

const (
	casualMemeCooldown         = 60 * time.Second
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
		lastMemeAt:       make(map[string]time.Time),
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
	clean := strings.TrimSpace(msg.Text)
	if ok {
		clean = strings.TrimSpace(stripBotMention(msg.Text, bot.Name))
	}
	if newTopicCmdRe.MatchString(clean) || executor.IsStopCommand(clean) {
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

func (r *Router) HandleMessage(ctx context.Context, msg feishu.IncomingMessage) {
	bot, ok := r.cfg.BotByID(msg.BotID)
	if !ok || msg.MessageID == "" {
		return
	}
	if r.isRecalled(msg.MessageID) {
		return
	}
	hasMedia := msg.MessageType == "image" || msg.MessageType == "picture" || msg.MessageType == "file" ||
		((msg.MessageType == "post" || msg.MessageType == "richText") && len(feishu.ExtractMediaRefs(msg.MessageType, msg.ContentRaw)) > 0) ||
		strings.Contains(msg.ContentRaw, "downloadCode")
	if strings.TrimSpace(msg.Text) == "" && !hasMedia {
		return
	}
	// Ignore own messages
	if bot.BotOpenID != "" && msg.SenderOpenID == bot.BotOpenID {
		return
	}
	// Deduplicate by (bot_id, message_id) before debounce enqueue
	if !r.store.MarkBatchProcessed(bot.BotID, msg.MessageID, msg.ChatID) {
		return
	}
	// Fast-path owner private DM /web so it responds immediately without waiting behind in-flight debounced batches.
	if msg.ChatType == "p2p" && bot.OwnerOpenID != "" && msg.SenderOpenID == bot.OwnerOpenID &&
		webCmdRe.MatchString(strings.TrimSpace(stripBotMention(msg.Text, bot.Name))) {
		client := r.BotClient(bot.BotID)
		go r.replyOwnerWebInfo(r.baseCtx, bot, client, msg)
		return
	}
	if !r.cfg.Policy.Enabled {
		client := r.BotClient(bot.BotID)
		isP2P := msg.ChatType == "p2p"
		isOwner := bot.OwnerOpenID != "" && msg.SenderOpenID == bot.OwnerOpenID
		groupRule := r.resolveGroupRule(bot, msg.ChatID)
		senderName, chatName := r.resolveDisplayNames(ctx, bot, client, msg, groupRule, isP2P, isOwner)
		r.recordSkippedMessage(bot, msg, senderName, chatName, stripBotMention(msg.Text, bot.Name), isOwner, "全局已暂停接收")
		return
	}
	r.debouncer.Enqueue(msg)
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
		if msg.SenderType == "app" {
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

func (r *Router) recordSkippedMessage(bot config.BotConfig, msg feishu.IncomingMessage, senderName, chatName, cleanText string, isOwner bool, reason string) {
	_ = r.store.SaveMessage(store.MessageRecord{
		BotID:            bot.BotID,
		ChatID:           msg.ChatID,
		ChatName:         chatName,
		ChatType:         msg.ChatType,
		SenderOpenID:     msg.SenderOpenID,
		SenderName:       senderName,
		IsOwner:          isOwner,
		TriggerMessageID: msg.MessageID,
		TriggerText:      cleanText,
		Route:            "ignored",
		Status:           "done",
		Note:             formatExecutionNote("ignored", "", reason, ""),
	})
}

func (r *Router) canSendMemeNow(botID, chatID string, explicit bool) bool {
	if explicit {
		return true
	}
	key := botID + "|" + chatID
	r.memeMu.Lock()
	defer r.memeMu.Unlock()
	last, ok := r.lastMemeAt[key]
	if !ok {
		return true
	}
	return time.Since(last) >= casualMemeCooldown
}

func (r *Router) recordMemeSent(botID, chatID string) {
	key := botID + "|" + chatID
	r.memeMu.Lock()
	r.lastMemeAt[key] = time.Now()
	r.memeMu.Unlock()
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

func (r *Router) checkAndTrackA2ALoop(chatID, senderOpenID, cleanText string) bool {
	if a2aReceiptRe.MatchString(strings.TrimSpace(cleanText)) {
		return true // drop pure receipt/ack messages from peer bots
	}
	key := chatID + "|" + senderOpenID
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
	return st.count > 3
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
	msg := mergeBatchMessages(batch)
	bot, ok := r.cfg.BotByID(msg.BotID)
	if !ok || !bot.IsEnabled() {
		return
	}
	client := r.BotClient(bot.BotID)

	isP2P := msg.ChatType == "p2p"

	// Smooth DingTalk first-DM owner auto-binding when OwnerOpenID has not been set yet
	if msg.Platform == im.PlatformDingTalk && isP2P && bot.OwnerOpenID == "" && msg.SenderOpenID != "" {
		bot.OwnerOpenID = msg.SenderOpenID
		if msg.SenderName != "" && bot.OwnerName == "" {
			bot.OwnerName = msg.SenderName
		}
		if saved, err := r.cfg.SaveBot(bot, nil); err == nil {
			bot = saved
		}
		if trimmed := strings.TrimSpace(msg.Text); trimmed == "绑定主人" || strings.EqualFold(trimmed, "bind owner") {
			_, _ = r.replyHelper(ctx, client, msg, fmt.Sprintf("已自动绑定你（%s）为当前钉钉机器人主人，后续私聊与写入审批通知都将直达你的窗口。", msg.SenderOpenID), false)
			return
		}
	}

	isOwner := bot.OwnerOpenID != "" && msg.SenderOpenID == bot.OwnerOpenID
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
				return
			}
		}
	}

	// Resolve human-readable sender & chat names early so every audit record (including skipped) has real names
	cleanText := stripBotMention(msg.Text, bot.Name)
	senderName, chatName := r.resolveDisplayNames(ctx, bot, client, msg, groupRule, isP2P, isOwner)

	// Group anti-loop for peer bots (always enforced via receipt/streak guard, no hidden per-group toggle)
	if !isP2P && msg.SenderType == "app" {
		if r.checkAndTrackA2ALoop(msg.ChatID, msg.SenderOpenID, cleanText) {
			r.recordSkippedMessage(bot, msg, senderName, chatName, cleanText, isOwner, "机器人回执或防循环拦截")
			return
		}
	} else if !isP2P && msg.SenderType == "user" {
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
		r.recordSkippedMessage(bot, msg, senderName, chatName, cleanText, isOwner, "当前群已设为忽略")
		return
	}

	// When a colleague solely @mentions the owner (without @mentioning the bot) in a group
	// covered by personal custody, deterministically yield to the owner's personal account.
	if !isP2P && !isMentioned && !isOwner && isOwnerMentioned(msg, bot) && r.store.IsPersonalGroupCovered(msg.Platform, msg.ChatID) {
		r.rememberGroupBatch(ctx, bot, client, batch)
		r.recordSkippedMessage(bot, msg, senderName, chatName, cleanText, isOwner, "消息仅 @ 主人且已开启个人托管，交由个人账号处理")
		return
	}

	// Filter non-mentioned group messages early, buffering them for group context sharing first
	if !isP2P && !isMentioned && (groupRule.Role == "work_mentions" || groupRule.Role == "casual_mention") {
		r.rememberGroupBatch(ctx, bot, client, batch)
		r.recordSkippedMessage(bot, msg, senderName, chatName, cleanText, isOwner, "群聊未 @ 机器人（仅 @ 模式）")
		return
	}

	// Mark message_id in-flight so concurrent personal custody polls know a bot is already handling it
	if mid := strings.TrimSpace(msg.MessageID); mid != "" && (isP2P || isMentioned) {
		r.inFlightMsgs.Store(mid, struct{}{})
		defer r.inFlightMsgs.Delete(mid)
	}

	// Owner-only private DM /web shortcut: return Web Console URLs and current Web Key (never triggers in groups)
	if isP2P && isOwner && webCmdRe.MatchString(strings.TrimSpace(cleanText)) {
		r.replyOwnerWebInfo(ctx, bot, client, msg)
		return
	}

	// Handle /new or 新话题 command: cancel in-flight work, clear context/memory, close active sessions
	if (isP2P || isMentioned) && newTopicCmdRe.MatchString(strings.TrimSpace(cleanText)) {
		r.cancelChatRunning(bot.BotID, msg.ChatID)
		r.exec.CloseScopePrefix(bot.BotID, "chat:"+msg.ChatID+":")
		r.ctxBuf.Reset(bot.BotID, msg.ChatID)
		_ = r.store.ClearChatMemory(bot.BotID, msg.ChatID)
		_ = r.store.CloseActiveChatWorkItems(bot.BotID, msg.ChatID)
		r.resetMu.Lock()
		r.chatReset[bot.BotID+"|"+msg.ChatID] = time.Now()
		r.resetMu.Unlock()
		reply := "已开启新话题，后续对话将使用全新上下文。"
		_, _ = r.replyHelper(ctx, client, msg, reply, !isP2P)
		_ = r.store.SaveMessage(store.MessageRecord{
			BotID:            bot.BotID,
			ChatID:           msg.ChatID,
			ChatName:         chatName,
			ChatType:         msg.ChatType,
			SenderOpenID:     msg.SenderOpenID,
			SenderName:       senderName,
			IsOwner:          isOwner,
			TriggerMessageID: msg.MessageID,
			TriggerText:      cleanText,
			Route:            "command",
			Status:           "done",
			ReplyText:        reply,
			Note:             formatExecutionNote("command", "", "重置会话上下文并开启新话题", ""),
		})
		return
	}

	// Handle explicit /stop command BEFORE acquiring session lock so it cancels in-flight work immediately
	if (isP2P || isMentioned) && executor.IsStopCommand(cleanText) {
		cancelled := r.cancelChatRunning(bot.BotID, msg.ChatID)
		reply := "已收到停止指令，当前没有正在执行中的任务。"
		if cancelled > 0 {
			reply = fmt.Sprintf("已停止当前会话中 %d 个正在执行的任务。", cancelled)
		}
		_, _ = r.replyHelper(ctx, client, msg, reply, !isP2P)
		_ = r.store.SaveMessage(store.MessageRecord{
			BotID:            bot.BotID,
			ChatID:           msg.ChatID,
			ChatName:         chatName,
			ChatType:         msg.ChatType,
			SenderOpenID:     msg.SenderOpenID,
			SenderName:       senderName,
			IsOwner:          isOwner,
			TriggerMessageID: msg.MessageID,
			TriggerText:      cleanText,
			Route:            "command",
			Status:           "done",
			ReplyText:        reply,
			Note:             formatExecutionNote("command", "", "explicit_stop", ""),
		})
		return
	}

	// Serialize turns within the same (bot, chat, thread) so concurrent messages never create duplicate WorkItems
	threadKey := msg.RootID
	if threadKey == "" {
		threadKey = msg.ParentID
	}
	sessionLockKey := threadKey
	if isP2P {
		sessionLockKey = "p2p"
	}
	chatMu := r.chatLock(bot.BotID, msg.ChatID, sessionLockKey)
	chatMu.Lock()
	defer chatMu.Unlock()

	// Download all images/files attached across the merged batch into AttachmentsDir (outside PrivacyDenyPaths)
	attachDir := r.cfg.AttachmentsDir()
	var attachments []feishu.Attachment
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
	if threadKey != "" {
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
	if !isP2P && !isMentioned && existing == nil && (groupRule.Role == "work_follow" || groupRule.Role == "casual_follow") {
		r.rememberGroupBatch(ctx, bot, client, batch)
		r.recordSkippedMessage(bot, msg, senderName, chatName, cleanText, isOwner, "未 @ 机器人且不在跟进话题内")
		return
	}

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
	var snapMaxSeq uint64
	if !isP2P {
		historyItems, maxSeq := r.ctxBuf.Snapshot(bucketKey)
		snapMaxSeq = maxSeq
		if len(historyItems) == 0 && existing == nil && client != nil {
			containerType := "chat"
			containerID := msg.ChatID
			if strings.TrimSpace(msg.ThreadID) != "" {
				containerType = "thread"
				containerID = msg.ThreadID
			}
			hCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			if fetched, err := client.ListRecentMessages(hCtx, containerType, containerID, 15); err == nil && len(fetched) > 0 {
				r.resetMu.Lock()
				resetAt := r.chatReset[bot.BotID+"|"+msg.ChatID]
				r.resetMu.Unlock()
				if !resetAt.IsZero() {
					cutMs := resetAt.UnixMilli()
					filtered := make([]im.HistoryMessage, 0, len(fetched))
					for _, hm := range fetched {
						if hm.CreateTimeMs == 0 || hm.CreateTimeMs > cutMs {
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
		if snapMaxSeq > 0 {
			r.ctxBuf.ConsumeUpTo(bucketKey, snapMaxSeq)
		}
	}

	// Snapshot recent chat memory BEFORE recording the incoming message so prompts/classifier
	// receive strictly prior conversation context without duplicating the current user turn.
	priorChatMemory := r.formatRecentMemoryCapped(bot.BotID, msg.ChatID, 8, 2400)

	// Record incoming memory
	r.store.AppendChatMemory(bot.BotID, msg.ChatID, "user", senderName, cleanText)

	// Non-blocking Typing emoji ACK (Feishu eyes / DingTalk 🤔 思考中)
	var ack *im.TypingReactionAck
	if r.cfg.Policy.TypingAckEnabled && (isP2P || isMentioned) {
		ack = im.StartTypingAck(client, msg.MessageID, r.cfg.Policy.TypingAckEmoji)
		defer ack.Release()
	}

	// If the matched WorkItem is currently taken over in Orca, pause automatic handling
	if existing != nil && existing.TakenOver && !executor.IsTodoCommand(cleanText) {
		existingRoute := "read"
		if existing.Access == "write" {
			existingRoute = "write"
		}
		_ = r.store.SaveMessage(store.MessageRecord{
			BotID:            bot.BotID,
			ChatID:           msg.ChatID,
			ChatName:         chatName,
			ChatType:         msg.ChatType,
			SenderOpenID:     msg.SenderOpenID,
			SenderName:       senderName,
			IsOwner:          isOwner,
			TriggerMessageID: msg.MessageID,
			TriggerText:      cleanText,
			Route:            existingRoute,
			Status:           "taken_over",
			Backend:          "orca",
			WorkID:           existing.WorkID,
			Note:             formatExecutionNote(existingRoute, "", "事项已转 Orca 接管，暂停群内自动回复", ""),
		})
		return
	}

	// Build prior context for the intent classifier (P2P uses prior chat memory; group uses group buffer + active work turns fallback)
	classifierContext := chatContext
	if isP2P {
		classifierContext = priorChatMemory
	} else if classifierContext == "" && existing != nil {
		classifierContext = formatWorkTurnsForClassifier(existing.RawContext, 2, 1000)
	}

	// When transitioning from P2P casual chat into a brand-new WorkItem, pass prior P2P memory as background context
	workChatContext := chatContext
	if isP2P && existing == nil && priorChatMemory != "" {
		workChatContext = "【近期私聊对话背景】\n" + priorChatMemory
	}

	attachments = im.MergeAttachments(attachments)

	clsInput := executor.ClassifyInput{
		ChatID:        msg.ChatID,
		ChatName:      chatName,
		Text:          cleanText,
		SenderName:    senderName,
		RecentContext: classifierContext,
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
	dec := r.classifier.Classify(clsCtx, bot, clsInput)
	unregCls()
	clsCancelled := clsCtx.Err() != nil
	clsCancel()
	if clsCancelled {
		return
	}

	// Dispatch helper shared by direct read/write routes and in-turn casual escalation
	dispatchWork := func(targetAccess, targetTitle, noteReason string) {
		if targetAccess == "write" && executor.IsReadOnlyDeny(cleanText) && bot.EnableRead {
			targetAccess = "read"
			noteReason = "用户明确要求只读，已降级为读取排查"
		}
		if existing != nil {
			workTitle := existing.Title
			if strings.TrimSpace(workTitle) == "" {
				workTitle = targetTitle
			}
			if targetAccess == "write" {
				if !bot.EnableWrite {
					if !bot.EnableRead {
						return
					}
					_, _ = r.replyHelper(ctx, client, msg, "当前未开启写入修改能力，我先按读取排查方式帮你处理。", !isP2P)
					r.executeWorkTurn(ctx, bot, client, msg, cleanText, quotedText, workChatContext, consumeContext, attachments, senderName, chatName, isOwner, "read", workTitle, existing, existingNote+" · 未开启写入修改，自动降级为读取排查", "")
					return
				}
				if !isOwner {
					r.requestWriteApproval(ctx, bot, client, msg, cleanText, quotedText, workChatContext, attachments, senderName, chatName, workTitle, existing.WorkID)
					return
				}
				note := existingNote
				if existing.Access != "write" {
					note += " · 升级为写入修改"
				}
				if strings.TrimSpace(noteReason) != "" {
					note += " · " + strings.TrimSpace(noteReason)
				}
				r.executeWorkTurn(ctx, bot, client, msg, cleanText, quotedText, workChatContext, consumeContext, attachments, senderName, chatName, isOwner, "write", workTitle, existing, note, "")
				return
			}
			if !bot.EnableRead {
				if bot.EnableWrite && isOwner && !executor.IsReadOnlyDeny(cleanText) {
					r.executeWorkTurn(ctx, bot, client, msg, cleanText, quotedText, workChatContext, consumeContext, attachments, senderName, chatName, isOwner, "write", workTitle, existing, existingNote, "")
				}
				return
			}
			note := existingNote
			if strings.TrimSpace(noteReason) != "" {
				note += " · " + strings.TrimSpace(noteReason)
			}
			r.executeWorkTurn(ctx, bot, client, msg, cleanText, quotedText, workChatContext, consumeContext, attachments, senderName, chatName, isOwner, "read", workTitle, existing, note, "")
			return
		}

		// Create new WorkItem
		if targetAccess == "write" {
			if !bot.EnableWrite {
				if !bot.EnableRead {
					return
				}
				_, _ = r.replyHelper(ctx, client, msg, "当前未开启写入修改能力，我先按读取排查方式帮你处理。", !isP2P)
				r.executeWorkTurn(ctx, bot, client, msg, cleanText, quotedText, workChatContext, consumeContext, attachments, senderName, chatName, isOwner, "read", targetTitle, nil, "未开启写入修改，自动降级为读取排查", "")
				return
			}
			if !isOwner {
				r.requestWriteApproval(ctx, bot, client, msg, cleanText, quotedText, workChatContext, attachments, senderName, chatName, targetTitle, "")
				return
			}
			r.executeWorkTurn(ctx, bot, client, msg, cleanText, quotedText, workChatContext, consumeContext, attachments, senderName, chatName, isOwner, "write", targetTitle, nil, noteReason, "")
			return
		}
		if !bot.EnableRead {
			return
		}
		r.executeWorkTurn(ctx, bot, client, msg, cleanText, quotedText, workChatContext, consumeContext, attachments, senderName, chatName, isOwner, "read", targetTitle, nil, noteReason, "")
	}

	switch dec.Route {
	case "ignored":
		if !isP2P && groupRule.Role != "ignore" {
			r.rememberGroupBatch(ctx, bot, client, batch)
		}
		modelLabel := ""
		if !isRuleIgnoreReason(dec.Reason) {
			modelLabel = formatModelLabel(bot.RouterAgent, bot.RouterModel, bot.RouterEffort, bot.RouterFast)
		}
		replyText := ""
		noteExtra := ""
		// 未开启闲聊的工作群：真人显式 @机器人 闲聊时，同一发送者 30 分钟内轻提示一次，其余时间保持静默
		if dec.CasualBlocked && !isP2P && isMentioned &&
			msg.SenderType != "app" && msg.SenderType != "bot" &&
			groupRule.Role != "ignore" && !executor.GroupAllowsCasual(isP2P, groupRule.Role) &&
			(bot.EnableRead || bot.EnableWrite) {
			senderKey := strings.TrimSpace(msg.SenderOpenID)
			if senderKey == "" {
				senderKey = strings.TrimSpace(senderName)
			}
			if r.allowCasualDisabledHint(bot.BotID, msg.ChatID, senderKey) {
				if _, sendErr := r.replyHelper(ctx, client, msg, groupCasualDisabledHint, true); sendErr == nil {
					replyText = groupCasualDisabledHint
					noteExtra = "已轻提示仅处理工作问题（同人 30 分钟冷却）"
				} else {
					r.rollbackCasualDisabledHint(bot.BotID, msg.ChatID, senderKey)
					noteExtra = fmt.Sprintf("轻提示发送失败：%v", sendErr)
				}
			} else {
				noteExtra = "同人 30 分钟内已提示过，本次静默"
			}
		}
		_ = r.store.SaveMessage(store.MessageRecord{
			BotID:            bot.BotID,
			ChatID:           msg.ChatID,
			ChatName:         chatName,
			ChatType:         msg.ChatType,
			SenderOpenID:     msg.SenderOpenID,
			SenderName:       senderName,
			IsOwner:          isOwner,
			TriggerMessageID: msg.MessageID,
			TriggerText:      cleanText,
			Route:            "ignored",
			Status:           "done",
			ReplyText:        replyText,
			ModelLabel:       modelLabel,
			Note:             formatExecutionNote("ignored", modelLabel, dec.Reason, noteExtra),
		})
		return
	case "command":
		cancelled := r.cancelChatRunning(bot.BotID, msg.ChatID)
		reply := "已收到停止指令。"
		if cancelled > 0 {
			reply = fmt.Sprintf("已停止当前会话中 %d 个正在执行的任务。", cancelled)
		}
		_, _ = r.replyHelper(ctx, client, msg, reply, !isP2P)
		_ = r.store.SaveMessage(store.MessageRecord{
			BotID:            bot.BotID,
			ChatID:           msg.ChatID,
			ChatName:         chatName,
			ChatType:         msg.ChatType,
			SenderOpenID:     msg.SenderOpenID,
			SenderName:       senderName,
			IsOwner:          isOwner,
			TriggerMessageID: msg.MessageID,
			TriggerText:      cleanText,
			Route:            "command",
			Status:           "done",
			ReplyText:        reply,
			Note:             formatExecutionNote("command", "", dec.Reason, ""),
		})
		return
	case "todo":
		noteBody := cleanText
		if quotedText != "" {
			noteBody = "【引用消息】" + quotedText + "\n\n" + cleanText
		}
		t, err := r.store.CreateTodo(store.Todo{
			BotID:            bot.BotID,
			Title:            dec.Title,
			Priority:         dec.Priority,
			SourceChatID:     msg.ChatID,
			SourceChatName:   chatName,
			SourceChatType:   msg.ChatType,
			TriggerMessageID: msg.MessageID,
			QuotedMessageID:  msg.ParentID,
			Note:             noteBody,
		})
		todoStatus := "done"
		reply := fmt.Sprintf("已记入待办 `%s`：%s", t.TodoID, t.Title)
		extra := fmt.Sprintf("已创建待办 %s", t.TodoID)
		if err != nil {
			todoStatus = "failed"
			reply = "记录待办失败：" + err.Error()
			extra = "记录待办失败：" + err.Error()
		}
		_, _ = r.replyHelper(ctx, client, msg, reply, !isP2P)
		_ = r.store.SaveMessage(store.MessageRecord{
			BotID:            bot.BotID,
			ChatID:           msg.ChatID,
			ChatName:         chatName,
			ChatType:         msg.ChatType,
			SenderOpenID:     msg.SenderOpenID,
			SenderName:       senderName,
			IsOwner:          isOwner,
			TriggerMessageID: msg.MessageID,
			TriggerText:      cleanText,
			Route:            "todo",
			Status:           todoStatus,
			ReplyText:        reply,
			Note:             formatExecutionNote("todo", "", dec.Reason, extra),
		})
		return

	case "casual":
		if !bot.EnableCasual || !executor.GroupAllowsCasual(isP2P, groupRule.Role) {
			reason := "group_casual_disabled"
			if !bot.EnableCasual {
				reason = "casual_disabled"
			}
			if !isP2P && groupRule.Role != "ignore" {
				r.rememberGroupBatch(ctx, bot, client, batch)
			}
			r.recordSkippedMessage(bot, msg, senderName, chatName, cleanText, isOwner, reason)
			return
		}
		t0 := time.Now()
		mem := priorChatMemory
		if chatContext != "" {
			if mem != "" {
				mem = chatContext + "\n\n" + mem
			} else {
				mem = chatContext
			}
		}
		inText := cleanText
		if quotedText != "" {
			inText = "（引用：" + quotedText + "）\n" + cleanText
		}
		botMemesOn := r.cfg.Memes.Enabled
		if bot.MemesEnabled != nil {
			botMemesOn = *bot.MemesEnabled
		}
		explicitMeme := memeExplicitRe.MatchString(cleanText) && !memeNegativeRe.MatchString(cleanText)
		allowMeme := botMemesOn && client != nil && r.canSendMemeNow(bot.BotID, msg.ChatID, explicitMeme)
		// Allow in-turn escalation from casual -> read/write on direct/mentioned/active-work conversations
		canEscRead := bot.EnableRead && (isP2P || isMentioned || existing != nil)
		canEscWrite := bot.EnableWrite && (isP2P || isMentioned || existing != nil)
		casualRes, err := r.classifier.GenerateCasualReply(ctx, bot, msg.ChatID, senderName, inText, mem, attachments, allowMeme, canEscRead, canEscWrite)
		if err == nil && (casualRes.Escalate == "read" || casualRes.Escalate == "write") {
			escReason := "闲聊识别为工作需求，自动升级"
			if strings.TrimSpace(casualRes.Reason) != "" {
				escReason += "（" + strings.TrimSpace(casualRes.Reason) + "）"
			}
			dispatchWork(casualRes.Escalate, dec.Title, escReason)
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
		if _, sendErr := r.replyHelper(ctx, client, msg, reply, false); sendErr != nil && status == "done" {
			status = "failed"
			execExtra = fmt.Sprintf("消息回发失败：%v", sendErr)
		}
		// 进入 casual 分支即表示当前私聊或群聊已开启闲聊；按总开关 + 冷却 + 语境判断选择性附发表情包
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
					r.recordMemeSent(bot.BotID, msg.ChatID)
					tag := fmt.Sprintf("已附发表情包（%s）", memeQuery)
					if execExtra != "" {
						execExtra += " · " + tag
					} else {
						execExtra = tag
					}
				}
			}
		}
		r.store.AppendChatMemory(bot.BotID, msg.ChatID, "assistant", bot.Name, reply)
		// If an active WorkItem exists in this conversation, record this interleaved casual turn
		// so subsequent read/write turns receive incremental context without losing continuity.
		if status == "done" && existing != nil {
			r.appendCasualTurnToWorkItem(existing.WorkID, senderName, cleanText, reply, bot.CasualAgent)
		}
		casualModelLabel := formatModelLabel(bot.CasualAgent, bot.CasualModel, bot.CasualEffort, bot.CasualFast)
		_ = r.store.SaveMessage(store.MessageRecord{
			BotID:            bot.BotID,
			ChatID:           msg.ChatID,
			ChatName:         chatName,
			ChatType:         msg.ChatType,
			SenderOpenID:     msg.SenderOpenID,
			SenderName:       senderName,
			IsOwner:          isOwner,
			TriggerMessageID: msg.MessageID,
			TriggerText:      cleanText,
			Route:            "casual",
			Status:           status,
			Backend:          "local",
			ReplyText:        reply,
			Note:             formatExecutionNote("casual", casualModelLabel, dec.Reason, execExtra),
			ModelLabel:       casualModelLabel,
			DurationMs:       time.Since(t0).Milliseconds(),
		})
		return

	case "write":
		dispatchWork("write", dec.Title, dec.Reason)
		return

	default: // read
		dispatchWork("read", dec.Title, dec.Reason)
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

	notice := fmt.Sprintf("涉及代码或配置写入，已提交审批单 `%s` 给 %s，批准后将在机器人工作区执行。", appr.ActionID, bot.OwnerName)
	_, _ = r.replyHelper(ctx, client, msg, notice, msg.ChatType != "p2p")
	_ = r.store.SaveMessage(store.MessageRecord{
		BotID:            bot.BotID,
		ChatID:           msg.ChatID,
		ChatName:         chatName,
		ChatType:         msg.ChatType,
		SenderOpenID:     msg.SenderOpenID,
		SenderName:       senderName,
		TriggerMessageID: msg.MessageID,
		TriggerText:      cleanText,
		Route:            "write",
		Status:           "pending_approval",
		Backend:          "local",
		ReplyText:        notice,
		Note:             formatExecutionNote("write", "", "非本人发起写入修改，已提交审批 "+appr.ActionID, ""),
		ApprovalID:       appr.ActionID,
		WorkID:           existingWorkID,
	})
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
	if bot.OwnerOpenID != "" && act.OperatorOpenID != bot.OwnerOpenID {
		return "仅主人本人可审批操作", nil
	}
	if strings.HasPrefix(actionID, "D-") && r.personalApprover != nil {
		d, err := r.store.GetPersonalDraft(actionID)
		if err != nil || d == nil {
			return "该草稿已处理或不存在", nil
		}
		status := "rejected"
		switch decision {
		case "approve", "approved":
			if err := r.personalApprover.SendApprovedDraft(ctx, actionID, ""); err != nil {
				return "发送失败：" + err.Error(), nil
			}
			status = "approved"
		case "manual_sent":
			if err := r.personalApprover.MarkDraftManualSent(ctx, actionID, ""); err != nil {
				return "标记失败：" + err.Error(), nil
			}
			status = "manual_sent"
		case "todo":
			if _, err := r.personalApprover.ConvertDraftToTodo(ctx, actionID); err != nil {
				return "转待办失败：" + err.Error(), nil
			}
			status = "todo"
		default:
			if err := r.personalApprover.IgnoreDraft(ctx, actionID); err != nil {
				return "忽略失败：" + err.Error(), nil
			}
			status = "rejected"
		}
		detail := fmt.Sprintf("**对方消息**：%s\n\n**建议回复草稿**：\n%s", d.TriggerText, d.DraftText)
		cardType := "personal_reply"
		if d.IsExternal && !strings.HasPrefix(d.ChatID, "dt:") {
			cardType = "personal_reply_external"
		}
		card := feishu.BuildApprovalCard(d.DraftID, cardType, d.SenderName, d.ChatName, d.TopicTitle, detail, status)
		return "已完成处理：" + status, card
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
	return "已完成审批：" + appr.Status, card
}

func (r *Router) DecideApproval(ctx context.Context, actionID, decision, decidedBy string) (*store.Approval, bool, error) {
	appr, err := r.store.GetApproval(actionID)
	if err != nil || appr == nil {
		return nil, false, fmt.Errorf("未找到审批单 %s", actionID)
	}
	newStatus := "rejected"
	switch decision {
	case "approve", "approved":
		newStatus = "approved"
	case "todo":
		newStatus = "todo"
	}
	updated, changed, err := r.store.DecideApproval(actionID, newStatus, decidedBy, "", "")
	if err != nil || !changed {
		return updated, changed, err
	}
	r.store.UpdateMessageStatusByApprovalID(actionID, "done")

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

	// Execute approved action asynchronously (bound to Router baseCtx)
	if appr.ActionType == "personal_reply" && r.personalApprover != nil {
		draftID, _ := appr.Payload["draft_id"].(string)
		if draftID != "" {
			go func() {
				bg := r.baseCtx
				switch newStatus {
				case "approved":
					_ = r.personalApprover.SendApprovedDraft(bg, draftID, "")
				case "todo":
					_, _ = r.personalApprover.ConvertDraftToTodo(bg, draftID)
				default:
					_ = r.personalApprover.IgnoreDraft(bg, draftID)
				}
			}()
		}
	} else if appr.ActionType == "work_write" && (newStatus == "approved" || newStatus == "rejected") {
		bot, ok := r.cfg.BotByID(appr.BotID)
		if !ok {
			return updated, true, fmt.Errorf("审批单关联的机器人 %q 已不存在", appr.BotID)
		}
		client := r.BotClient(bot.BotID)
		cleanText, _ := appr.Payload["clean_text"].(string)
		quotedText, _ := appr.Payload["quoted_text"].(string)
		chatContext, _ := appr.Payload["chat_context"].(string)
		chatType, _ := appr.Payload["chat_type"].(string)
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
		}
		msg := feishu.IncomingMessage{
			Platform:     im.NormalizePlatform(bot.Platform),
			BotID:        bot.BotID,
			MessageID:    appr.TriggerMessageID,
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
		} else {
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

	if r.personalApprover != nil && (low == "" || strings.HasPrefix(low, "d-") || !strings.HasPrefix(low, "a-")) {
		drafts, _ := r.store.ListPersonalDraftsFiltered(bot.BotID, "pending", 20)
		var matchedDrafts []store.PersonalDraft
		for _, d := range drafts {
			idLow := strings.ToLower(d.DraftID)
			if low == "" || idLow == low || strings.HasSuffix(idLow, low) {
				matchedDrafts = append(matchedDrafts, d)
			}
		}
		if len(matchedDrafts) == 1 && (low != "" || r.store.CountPendingApprovals(bot.BotID) == 0) {
			d := matchedDrafts[0]
			if decision == "approve" {
				if err := r.personalApprover.SendApprovedDraft(ctx, d.DraftID, ""); err != nil {
					_, _ = r.replyHelper(ctx, client, msg, "草稿代发失败："+err.Error(), false)
					return true
				}
				_, _ = r.replyHelper(ctx, client, msg, fmt.Sprintf("已以你的身份发送草稿 `%s`。", d.DraftID), false)
			} else {
				_ = r.personalApprover.IgnoreDraft(ctx, d.DraftID)
				_, _ = r.replyHelper(ctx, client, msg, fmt.Sprintf("已忽略个人回复草稿 `%s`。", d.DraftID), false)
			}
			return true
		}
	}

	pending, err := r.store.ListApprovals(bot.BotID, "pending", 20)
	if err != nil || len(pending) == 0 {
		return false
	}
	var matched []store.Approval
	for _, a := range pending {
		idLow := strings.ToLower(a.ActionID)
		if low == "" || idLow == low || strings.HasSuffix(idLow, low) {
			matched = append(matched, a)
		}
	}
	if len(matched) == 0 {
		return false
	}
	if len(matched) > 1 {
		_, _ = r.replyHelper(ctx, client, msg, fmt.Sprintf("当前有 %d 条待审批单，请直接**引用**要处理的那条审批消息并回复「批准」或「拒绝」。", len(matched)), false)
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
		if bot.BotOpenID != "" && m.OpenID == bot.BotOpenID {
			return true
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
		return "", nil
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

func isRuleIgnoreReason(reason string) bool {
	switch strings.ToLower(strings.TrimSpace(reason)) {
	case "empty", "group_ignored", "not_mentioned", "unmatched", "paused", "casual_disabled", "group_casual_disabled":
		return true
	default:
		return false
	}
}

// SetRemoteInfoProvider wires live Cloudflare Tunnel state into Router without cyclic package imports.
func (r *Router) SetRemoteInfoProvider(fn func() (publicURL, state, mode string)) {
	r.remoteInfoProvider = fn
}

func (r *Router) buildOwnerWebSummary() string {
	cc := r.cfg.ConsoleSnapshot()
	localURL := cc.LocalBaseURL()
	pubURL, st, mode := "", "stopped", cc.TunnelMode
	if r.remoteInfoProvider != nil {
		pubURL, st, mode = r.remoteInfoProvider()
	}
	remoteLine := "未开启（可在控制台「系统配置 → 远程 Web 访问」一键开启 Cloudflare 免费域名）"
	if cc.TunnelEnabled {
		modeLabel := "免注册临时域名"
		if mode == "token" {
			modeLabel = "永久固定域名"
		}
		if pubURL != "" && st == "connected" {
			remoteLine = fmt.Sprintf("%s (%s · 已连接)", pubURL, modeLabel)
		} else {
			remoteLine = fmt.Sprintf("连接中 (%s · 状态: %s)", modeLabel, st)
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

func (r *Router) replyOwnerWebInfo(ctx context.Context, bot config.BotConfig, client im.Client, msg feishu.IncomingMessage) {
	if ctx == nil {
		ctx = context.Background()
	}
	sendCtx, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()

	fullReply := r.buildOwnerWebSummary()
	sendErr := sendPlainReplyOrDM(sendCtx, client, msg, fullReply)
	senderName, chatName := r.resolveDisplayNames(sendCtx, bot, client, msg, config.GroupRule{}, true, true)

	recStatus := "done"
	auditReply := "已向主人私聊发送 Web 控制台访问信息"
	auditNote := formatExecutionNote("command", "", "主人私聊查询 Web 控制台地址与密钥", "")
	if sendErr != nil {
		recStatus = "failed"
		auditReply = "发送 Web 控制台访问信息失败"
		auditNote = formatExecutionNote("command", "", "发送失败: "+sendErr.Error(), "")
	}
	_ = r.store.SaveMessage(store.MessageRecord{
		BotID:            bot.BotID,
		ChatID:           msg.ChatID,
		ChatName:         chatName,
		ChatType:         msg.ChatType,
		SenderOpenID:     msg.SenderOpenID,
		SenderName:       senderName,
		IsOwner:          true,
		TriggerMessageID: msg.MessageID,
		TriggerText:      "/web",
		Route:            "command",
		Status:           recStatus,
		ReplyText:        auditReply,
		Note:             auditNote,
	})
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
		if r.remoteInfoProvider != nil {
			curURL, curState, curMode := r.remoteInfoProvider()
			if curMode != "quick" || curState != "connected" || curURL != pubURL {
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
		"read":     "读取排查",
		"write":    "写入修改",
		"casual":   "日常闲聊",
		"personal": "个人托管",
		"todo":     "待跟进",
		"command":  "控制指令",
		"ignored":  "已忽略",
	}[route]
	if laneName == "" {
		laneName = "读取排查"
	}

	reasonMap := map[string]string{
		"empty":                    "消息为空",
		"explicit_stop":            "识别到停止指令",
		"todo_command":             "识别到待办指令",
		"not_mentioned":            "群聊未 @ 机器人",
		"group_ignored":            "当前群已设为忽略",
		"paused":                   "全局已暂停接收",
		"casual_disabled":          "当前机器人未开启闲聊能力",
		"group_casual_disabled":    "当前群未开启闲聊能力",
		"write_keyword":            "命中写入修改关键词",
		"read_keyword":             "命中读取排查关键词",
		"casual_group":             "",
		"fallback_read":            "默认路由兜底",
		"fallback_casual":          "默认路由兜底",
		"unmatched":                "不符合当前群触发条件",
		"default_casual":           "常规日常对话",
		"default_read":             "常规技术请求",
		"llm_fallback":             "智能分流超时回退",
		"llm_parse_fallback":       "智能分流解析回退",
		"single_capability_read":   "仅开启读取排查能力",
		"single_capability_write":  "仅开启写入修改能力",
		"single_capability_casual": "仅开启日常闲聊能力",
	}
	r := strings.TrimSpace(reason)
	if mapped, ok := reasonMap[r]; ok {
		r = mapped
	} else if r != "" && isMachineCode(r) {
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
	if eng != config.EngineAntigravity {
		if ef := strings.TrimSpace(effort); ef != "" {
			parts = append(parts, ef)
		}
		if fast {
			parts = append(parts, "Fast")
		}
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

func (r *Router) formatRecentMemory(botID, chatID string, limit int) string {
	return r.formatRecentMemoryCapped(botID, chatID, limit, 2400)
}

func (r *Router) formatRecentMemoryCapped(botID, chatID string, limit, maxTotalRunes int) string {
	entries := r.store.RecentChatMemory(botID, chatID, limit)
	if len(entries) == 0 {
		return ""
	}
	// Walk from newest to oldest so recent turns are always kept within budget
	var kept []string
	used := 0
	for i := len(entries) - 1; i >= 0; i-- {
		e := entries[i]
		content := truncateRunes(e.Content, 600)
		line := fmt.Sprintf("[%s] %s", e.SenderName, content)
		rc := len([]rune(line)) + 1
		if maxTotalRunes > 0 && used > 0 && used+rc > maxTotalRunes {
			break
		}
		kept = append(kept, line)
		used += rc
	}
	for i, j := 0, len(kept)-1; i < j; i, j = i+1, j-1 {
		kept[i], kept[j] = kept[j], kept[i]
	}
	return strings.Join(kept, "\n")
}

func formatWorkTurnsForClassifier(rc map[string]any, maxTurns, maxTotalRunes int) string {
	turns := extractTurns(rc)
	if len(turns) == 0 {
		return ""
	}
	if maxTurns <= 0 {
		maxTurns = 2
	}
	start := len(turns) - maxTurns
	if start < 0 {
		start = 0
	}
	var lines []string
	used := 0
	for _, t := range turns[start:] {
		sender, _ := t["sender_name"].(string)
		if strings.TrimSpace(sender) == "" {
			sender = "用户"
		}
		q, _ := t["trigger_text"].(string)
		a, _ := t["reply_text"].(string)
		block := fmt.Sprintf("[%s] %s\n[助手] %s", sender, truncateRunes(q, 240), truncateRunes(a, 360))
		rcLen := len([]rune(block)) + 1
		if maxTotalRunes > 0 && used > 0 && used+rcLen > maxTotalRunes {
			break
		}
		lines = append(lines, block)
		used += rcLen
	}
	return strings.Join(lines, "\n")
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
