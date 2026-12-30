package router

import (
	"context"
	"log"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/agent-bridge/bot-hub/internal/agent"
	"github.com/agent-bridge/bot-hub/internal/config"
	"github.com/agent-bridge/bot-hub/internal/executor"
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
	main  *agent.Main
	cfg   *config.Config
	store *store.Store
	exec  *executor.DirectExecutor
	orca  *takeover.OrcaClient

	baseCtx context.Context
	stopCtx context.CancelFunc
	botsMu  sync.RWMutex
	clients map[string]im.Client

	readSem  chan struct{}
	writeSem chan struct{}

	workLocksMu sync.Mutex
	workLocks   map[string]*sync.Mutex

	runMu sync.Mutex
	turns []*activeTurn

	recallMu sync.Mutex
	recalled map[string]time.Time

	debouncer *messageDebouncer
	ctxBuf    *groupContextBuffer

	a2aMu     sync.Mutex
	a2aStreak map[string]peerBotStreak

	personalApprover PersonalDraftApprover
	tunnel           *tunnel.Manager
}

type peerBotStreak struct {
	count  int
	lastAt time.Time
}

var (
	approvalReplyRe = regexp.MustCompile(`(?i)^(批准|同意|通过|approve|拒绝|驳回|reject|静默|忽略|收入跟进)(?:\s*([AD]-[0-9A-F]{12}))?$`)
	webCmdRe        = regexp.MustCompile(`(?i)^/web[。！!.\s]*$`)
)

func New(cfg *config.Config, st *store.Store, exec *executor.DirectExecutor, orca *takeover.OrcaClient) *Router {
	rCap := cfg.Policy.ReadConcurrency
	if rCap < 1 {
		rCap = 4
	}
	wCap := cfg.Policy.WriteConcurrency
	if wCap < 1 {
		wCap = 1
	}
	rt := &Router{
		main:      agent.New(cfg, exec),
		cfg:       cfg,
		store:     st,
		exec:      exec,
		orca:      orca,
		baseCtx:   context.Background(),
		clients:   make(map[string]im.Client),
		readSem:   make(chan struct{}, rCap),
		writeSem:  make(chan struct{}, wCap),
		workLocks: make(map[string]*sync.Mutex),
		recalled:  make(map[string]time.Time),
		ctxBuf:    newGroupContextBuffer(defaultContextBucketCap),
		a2aStreak: make(map[string]peerBotStreak),
	}
	win := time.Duration(cfg.Policy.DebounceSeconds * float64(time.Second))
	rt.baseCtx, rt.stopCtx = context.WithCancel(rt.baseCtx)
	rt.debouncer = newMessageDebouncer(win, rt.isControlMessage, rt.processMessageBatch)
	return rt
}

func (r *Router) SetBaseContext(ctx context.Context) {
	if ctx == nil {
		return
	}
	r.stopCtx()
	r.baseCtx, r.stopCtx = context.WithCancel(ctx)
	r.debouncer.SetBaseContext(r.baseCtx)
}

func (r *Router) Shutdown() {
	r.stopCtx()
	r.debouncer.Close()
	r.stopBotTurns("")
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

func (r *Router) isControlMessage(msg im.IncomingMessage) bool {
	bot, ok := r.cfg.BotByID(msg.BotID)
	clean := strings.TrimSpace(msg.Text)
	if ok {
		clean = botMessageText(msg, bot)
	}
	if _, ok := agent.ParseSlashTodoCommand(clean); ok || isSupplement(clean) {
		return true
	}
	if msg.ChatType == "p2p" && webCmdRe.MatchString(clean) {
		return true
	}
	return ok && approvalReply(bot, msg) != nil
}

func (r *Router) CancelBotRunning(botID string) int {
	id := config.SanitizeBotID(botID)
	n := r.stopBotTurns(id)
	groups, _ := r.store.GroupWorks("", "", "")
	for _, g := range groups {
		if g.Record.BotID == id && r.store.CancelGroupWork(g.Record.WorkID, "机器人已停用或解绑") {
			n++
		}
	}
	r.exec.CloseBot(id)
	return n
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

// HandleMessageRecall 在飞书消息被撤回时同步清理防抖队列与内存上下文缓冲，停止对应在途 turn，并回收受影响的原生进程作用域与待审批。
func (r *Router) HandleMessageRecall(botID, chatID, messageID string) {
	bid := config.SanitizeBotID(botID)
	r.debouncer.RemoveByMessageID(bid, chatID, messageID)
	r.ctxBuf.RemoveByMessageID(bid, chatID, messageID)
	if messageID != "" {
		r.cancelTurnByMessage(bid, chatID, messageID)
		r.finishInbound(bid, messageID)
		_ = r.store.Sessions.RecallMessage(bid, chatID, messageID)
		workID, err := r.store.ExcludeRecalledTurn(bid, chatID, messageID)
		if err != nil {
			log.Printf("更新撤回消息的上下文失败：%v", err)
		}
		if workID != "" {
			r.closeWorkScopes(bid, chatID, workID)
		}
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
		r.recallGroup(bid, chatID, messageID)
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

// 只统计需要回应的机器人请求，按会话、接收入口和发送者隔离。
func (r *Router) peerLimitNote(botID, chatID, senderID, thread string, personal bool) string {
	if personal {
		botID = "personal:" + botID
	}
	key := chatID + "|" + thread + "|" + botID + "|" + senderID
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

// 注册本轮、记录审查、核验群策略，再交给主会话判断并按原身份交付。
func (r *Router) processMessageBatch(ctx context.Context, batch []im.IncomingMessage) {
	if len(batch) == 0 {
		return
	}
	liveBatch := make([]im.IncomingMessage, 0, len(batch))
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
	var attachments []im.Attachment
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
	senderIsBot := im.IsBotSender(msg.SenderType, msg.SenderOpenID)
	isOwner := !senderIsBot && bot.OwnerOpenID != "" && msg.SenderOpenID == bot.OwnerOpenID
	isMentioned := isBotMentioned(msg, bot)
	bot = r.registerDingTalkGroup(ctx, bot, client, msg)
	groupRule := bot.GroupFor(msg.ChatID)
	if note := r.textApproval(ctx, bot, msg); note != "" {
		r.controlReply(ctx, client, msg, &review, note, false)
		return
	}
	cleanText := botMessageText(msg, bot)
	batchIDs := make([]string, 0, len(batch))
	for _, bm := range batch {
		if bm.MessageID != "" {
			batchIDs = append(batchIDs, bm.MessageID)
		}
	}
	r.resolveThreadOrigin(bot, &msg)
	ctx, turn, finish := r.beginTurn(ctx, msg, batchIDs...)
	defer finish()
	senderName, chatName := r.resolveDisplayNames(ctx, bot, client, msg, groupRule, isP2P, isOwner)

	review.SenderName, review.ChatName = senderName, chatName
	if !isP2P && msg.SenderType == "user" && !senderIsBot {
		// 真人发言后重置当前话题的机器人连续回复计数。
		r.a2aMu.Lock()
		for k := range r.a2aStreak {
			if strings.HasPrefix(k, msg.ChatID+"|"+sessionThread(msg)+"|") {
				delete(r.a2aStreak, k)
			}
		}
		r.a2aMu.Unlock()
	}

	// 恢复入站队列或防抖期间群设置变化时，再按当前的收件人规则判定。
	if note := r.groupGate(bot, msg, groupRule.Role); note != "" {
		review.Status, review.Note = "silent", note
		if groupRule.Role != "ignore" {
			r.rememberGroupBatch(ctx, bot, client, batch)
		}
		return
	}
	input := agent.Input{IsP2P: isP2P, IsMentioned: isMentioned, GroupRole: groupRule.Role,
		SenderID: msg.SenderOpenID, SenderIsBot: senderIsBot, ChatID: msg.ChatID, ChatName: chatName, SenderName: senderName, IsOwner: isOwner}
	if action, id := explicitControl(cleanText); action != "" && (isP2P || isMentioned) {
		r.detachTurn(turn)
		if senderIsBot {
			silent("控制权限", "其他机器人不能控制任务")
			return
		}
		r.controlReply(ctx, client, msg, &review, r.handleControl(bot, msg, turn, action, id), !isP2P)
		return
	}
	supplement := isSupplement(cleanText)
	if supplement {
		if senderIsBot || !isP2P && !isMentioned || msg.Recovered {
			silent("追加指令", "需要本人直接点名")
			return
		}
		cleanText = strings.TrimSpace(cleanText[len(strings.Fields(cleanText)[0]):])
		if cleanText == "" || strings.HasPrefix(cleanText, "/") {
			r.controlReply(ctx, client, msg, &review, "请在 /ps 后填写当前任务的补充条件。", !isP2P)
			return
		}
	}
	if input.FollowsTopic() && !r.canFollow(bot, msg, turn) {
		silent("仅 @ + 话题跟进", "原话题没有可接续的工作或已回复对话")
		r.rememberGroupBatch(ctx, bot, client, batch)
		return
	}
	// 确认有权跟进后再下载本批附件。
	attachDir := r.cfg.AttachmentsDir()
	excludeIDs := make(map[string]struct{}, len(batch)+6)
	for _, bm := range batch {
		if bm.MessageID != "" {
			excludeIDs[bm.MessageID] = struct{}{}
		}
		if client != nil {
			attachments = append(attachments, client.DownloadAttachments(ctx, bm.MessageID, bm.MessageType, bm.ContentRaw, attachDir)...)
		}
	}
	if strings.TrimSpace(cleanText) == "" && len(attachments) > 0 {
		cleanText = "[用户发送了图片/文件附件，请查看附件内容并结合上下文回应]"
	}
	conv, existing, locErr := r.locate(bot, msg)
	if locErr != nil || conv == nil {
		review.Status, review.Note = "failed", "无法确定可见会话，未启动工作"
		return
	}
	if !msg.Recovered && !r.conversationBusy(conv.ID) && !r.store.Sessions.HasWork(conv.ID) && r.store.Sessions.CompactDue(conv.ID) {
		if _, e := r.ChangeConversation(conv, "compact", ""); e != nil {
			log.Printf("自动整理延后：%v", e)
		}
	}
	bot = r.withModels(bot, conv.Scope, conv.ID)
	msg.ConversationID = conv.ID
	ctx, doneMeasure := r.store.Sessions.Measure(ctx, conv.ID, batch[0].ReceivedAt)
	defer doneMeasure()
	r.runMu.Lock()
	turn.conv = conv.ID
	r.runMu.Unlock()
	if supplement && (r.queueDepth(turn) == 0 || existing == nil) {
		r.controlReply(ctx, client, msg, &review, "当前没有可追加的工作，请直接发送新请求。", !isP2P)
		return
	}
	if existing != nil {
		msg.ParentWork = existing.WorkID
	}
	if !r.stage(msg, msg.ParentWork, "routing") {
		return
	}
	if len(batch) > 1 {
		if err := r.store.MergeBotReceipts(bot.BotID, msg.MessageID, r.RedactReviewText(msg.Text), batchIDs); err != nil {
			log.Printf("合并接收记录失败：%v", err)
			return
		}
	}
	merged = true

	memoryThread := conversationThread(msg)
	// 仅对私聊或直接点名的消息发送输入提示。
	var ack *im.TypingReactionAck
	if r.cfg.PolicySnapshot().TypingAckEnabled && (isP2P || isMentioned) {
		ack = im.StartTypingAck(client, msg.MessageID, r.cfg.Policy.TypingAckEmoji)
		defer ack.Release()
	}

	// 人工接管期间，除显式待办外不发起新执行。
	_, isSlashTodo := agent.ParseSlashTodoCommand(cleanText)
	if existing != nil && existing.TakenOver && !isSlashTodo {
		r.recordTakenOver(bot, msg, input, cleanText, attachments, existing)
		return
	}
	// 只取一次历史，分类与实际执行共享同一时间截面。
	beforeMs := historyBeforeMs(batch)
	afterMs, err := r.store.HistoryResetMS(bot.BotID, msg.ChatID, memoryThread)
	if err != nil {
		review.Note = "无法确认上下文重置时间"
		return
	}
	afterMs = max(afterMs, r.store.Sessions.HistoryFloor(conv.Scope, conv.ID))
	quotedText, quotedMedia := r.quotedHistory(ctx, client, msg, attachDir, afterMs, beforeMs, excludeIDs)
	attachments = im.MergeAttachments(attachments, quotedMedia)
	bucketKey := contextBucketKey(bot.BotID, msg.ChatID, memoryThread)
	chatContext, attachments := r.recentContext(ctx, bot, client, msg, bucketKey, afterMs, beforeMs, excludeIDs, attachments)
	input.Main = &agent.MainSession{Store: r.store.Sessions, Scope: conv.Scope, ID: conv.ID, MessageID: msg.MessageID}
	input.Text, input.RecentContext, input.QuotedText, input.Attachments = cleanText, chatContext, quotedText, attachments
	if supplement {
		input.Text = "仅补充当前正在执行的工作，不增加权限或变更原任务。按实际内容判断关联与所需权限：" + cleanText
	}
	if len(msg.Mentions) > 1 && !isSlashTodo && !supplement {
		input.Text = msg.Text
	}
	t := botTurn{bot: bot, msg: msg, client: client, active: turn, input: input, work: existing, text: cleanText, review: &review, supplement: supplement}
	if !r.decideBotTurn(ctx, &t) || !r.waitForWork(ctx, &t, len(batch) == 1) {
		return
	}
	r.finishBotTurn(ctx, &t, batch)
}
