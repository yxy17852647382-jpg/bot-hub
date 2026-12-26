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
	SendApprovedDraft(ctx context.Context, draftID string) error
	ConvertDraftToTodo(ctx context.Context, draftID string) (string, error)
	IgnoreDraft(ctx context.Context, draftID string) error
}

type Router struct {
	cfg        *config.Config
	store      *store.Store
	exec       *executor.DirectExecutor
	classifier *executor.Classifier
	orca       *takeover.OrcaClient

	botsMu   sync.RWMutex
	clients  map[string]im.Client

	readSem  chan struct{}
	writeSem chan struct{}

	workLocksMu sync.Mutex
	workLocks   map[string]*sync.Mutex

	debouncer *messageDebouncer

	a2aMu     sync.Mutex
	a2aStreak map[string]peerBotStreak

	personalApprover PersonalDraftApprover
}

type peerBotStreak struct {
	count  int
	lastAt time.Time
}

var (
	a2aReceiptRe   = regexp.MustCompile(`(?i)^(收到|好的|明白|了解|已记录|已收到|ok|roger|noted|thanks|谢谢)[。！!.\s]*$`)
	dtTextApprRe   = regexp.MustCompile(`(?i)^(批准|同意|通过|approve|拒绝|驳回|reject)\s*([a-zA-Z0-9_-]*)$`)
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
		cfg:        cfg,
		store:      st,
		exec:       exec,
		classifier: cls,
		orca:       orca,
		clients:    make(map[string]im.Client),
		readSem:    make(chan struct{}, rCap),
		writeSem:   make(chan struct{}, wCap),
		workLocks:  make(map[string]*sync.Mutex),
		a2aStreak:  make(map[string]peerBotStreak),
	}
	win := time.Duration(cfg.Policy.DebounceSeconds * float64(time.Second))
	rt.debouncer = newMessageDebouncer(win, rt.processMessageBatch)
	return rt
}

func (r *Router) SetPersonalApprover(p PersonalDraftApprover) {
	r.personalApprover = p
}

func (r *Router) RegisterBotClient(botID string, client im.Client) {
	id := config.SanitizeBotID(botID)
	r.botsMu.Lock()
	r.clients[id] = client
	r.botsMu.Unlock()
	client.SetHandlers(r.HandleMessage, r.HandleCardAction)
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
	if !r.cfg.Policy.Enabled {
		return
	}
	bot, _ := r.cfg.BotByID(msg.BotID)
	if msg.MessageID == "" {
		return
	}
	if strings.TrimSpace(msg.Text) == "" && msg.MessageType != "image" && msg.MessageType != "file" {
		return
	}
	// Ignore own messages
	if bot.BotOpenID != "" && msg.SenderOpenID == bot.BotOpenID {
		return
	}
	// Deduplicate by message_id before debounce enqueue
	if !r.store.MarkBatchProcessed(bot.BotID, msg.MessageID, msg.ChatID) {
		return
	}
	r.debouncer.Enqueue(msg)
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
	msg := mergeBatchMessages(batch)
	bot, _ := r.cfg.BotByID(msg.BotID)
	client := r.BotClient(bot.BotID)

	isP2P := msg.ChatType == "p2p"

	// Smooth DingTalk first-DM owner auto-binding when OwnerOpenID has not been set yet
	if msg.Platform == im.PlatformDingTalk && isP2P && bot.OwnerOpenID == "" && msg.SenderOpenID != "" {
		bot.OwnerOpenID = msg.SenderOpenID
		if msg.SenderName != "" && bot.OwnerName == "" {
			bot.OwnerName = msg.SenderName
		}
		r.cfg.UpsertBot(bot)
		_ = r.cfg.Save()
		if trimmed := strings.TrimSpace(msg.Text); trimmed == "绑定主人" || strings.EqualFold(trimmed, "bind owner") {
			r.replyHelper(ctx, client, msg, fmt.Sprintf("已自动绑定你（%s）为当前钉钉机器人主人，后续私聊与写入审批通知都将直达你的窗口。", msg.SenderOpenID), false)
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
				ChatID:         msg.ChatID,
				Name:           gName,
				Role:           defRole,
				ReplyPlacement: "auto",
			})
			r.cfg.UpsertBot(bot)
			_ = r.cfg.Save()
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

	// Group anti-loop for peer bots
	if !isP2P && msg.SenderType == "app" {
		if !groupRule.AllowA2ABots {
			return
		}
		if r.checkAndTrackA2ALoop(msg.ChatID, msg.SenderOpenID, stripBotMention(msg.Text, bot.Name)) {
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

	// Filter non-mentioned group messages early
	if !isP2P && !isMentioned && (groupRule.Role == "ignore" || groupRule.Role == "work_mentions" || groupRule.Role == "casual_mention") {
		return
	}

	// Strip leading @Bot mention cleanly
	cleanText := stripBotMention(msg.Text, bot.Name)
	senderName := strings.TrimSpace(msg.SenderName)
	if senderName == "" {
		senderName = msg.SenderOpenID
	}
	chatName := strings.TrimSpace(msg.ChatName)
	if chatName == "" {
		chatName = msg.ChatID
	}
	if client != nil {
		if strings.TrimSpace(msg.SenderName) == "" {
			senderName = client.ResolveUserName(ctx, msg.SenderOpenID)
		}
		if isP2P {
			chatName = senderName
		} else if strings.TrimSpace(msg.ChatName) == "" {
			chatName = client.ResolveChatName(ctx, msg.ChatID)
		}
	}

	// Download all images/files attached across the merged batch
	attachDir := filepath.Join(r.store.StateDir, "attachments")
	var attachments []feishu.Attachment
	if client != nil {
		for _, bm := range batch {
			atts := client.DownloadAttachments(ctx, bm.MessageID, bm.MessageType, bm.ContentRaw, attachDir)
			attachments = append(attachments, atts...)
		}
	}

	// Fetch quoted parent message text (prefer inline QuotedText from DingTalk, else fetch via API)
	quotedText := strings.TrimSpace(msg.QuotedText)
	if quotedText == "" && client != nil && msg.ParentID != "" {
		if qText, qType, qRaw, err := client.GetMessageDetail(ctx, msg.ParentID); err == nil {
			quotedText = strings.TrimSpace(qText)
			if qType == "image" || qType == "file" || qType == "post" {
				qAtts := client.DownloadAttachments(ctx, msg.ParentID, qType, qRaw, attachDir)
				attachments = append(attachments, qAtts...)
			}
		}
	}

	// Record incoming memory
	r.store.AppendChatMemory(bot.BotID, msg.ChatID, "user", senderName, cleanText)

	// Non-blocking Typing emoji ACK (Feishu eyes / DingTalk 🤔 思考中)
	var ack *im.TypingReactionAck
	if r.cfg.Policy.TypingAckEnabled && (isP2P || isMentioned) {
		ack = im.StartTypingAck(client, msg.MessageID, r.cfg.Policy.TypingAckEmoji)
		defer ack.Release()
	}

	// Check if replying inside an existing WorkItem thread
	threadKey := msg.RootID
	if threadKey == "" {
		threadKey = msg.ParentID
	}
	if threadKey != "" {
		if existing, _ := r.store.FindWorkItemByThread(bot.BotID, msg.ChatID, threadKey); existing != nil {
			if existing.TakenOver {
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
					Route:            "work",
					Status:           "taken_over",
					WorkID:           existing.WorkID,
					Note:             "事项已由主人在桌面端接管，暂停群内自动回复",
				})
				return
			}
			r.executeWorkTurn(ctx, bot, client, msg, cleanText, quotedText, attachments, senderName, chatName, isOwner, existing.Access, existing.Title, existing, "接续已有工作事项话题")
			return
		}
	}

	dec := r.classifier.Classify(ctx, bot, cleanText, isMentioned, isP2P, groupRule.Role)
	switch dec.Route {
	case "ignore":
		if !isP2P && (groupRule.Role == "work_follow" || groupRule.Role == "casual_follow" || groupRule.Role == "casual_active") {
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
				Status:           "silent",
				Note:             formatExecutionNote("ignore", "", dec.Reason, ""),
			})
		}
		return
	case "stop":
		r.replyHelper(ctx, client, msg, "已收到停止指令。", !isP2P)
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
			Route:            "stop",
			Status:           "replied",
			ReplyText:        "已收到停止指令。",
			Note:             formatExecutionNote("stop", "", dec.Reason, ""),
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
		reply := fmt.Sprintf("已记入待办 `%s`：%s", t.TodoID, t.Title)
		if err != nil {
			reply = "记录待办失败：" + err.Error()
		}
		r.replyHelper(ctx, client, msg, reply, !isP2P)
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
			Status:           "replied",
			ReplyText:        reply,
			Note:             formatExecutionNote("todo", "", dec.Reason, fmt.Sprintf("已创建待办 %s", t.TodoID)),
		})
		return

	case "casual":
		if !bot.EnableCasual {
			return
		}
		t0 := time.Now()
		mem := r.formatRecentMemory(bot.BotID, msg.ChatID, 8)
		inText := cleanText
		if quotedText != "" {
			inText = "（引用：" + quotedText + "）\n" + cleanText
		}
		reply, err := r.classifier.GenerateCasualReply(ctx, bot, senderName, inText, mem)
		status := "replied"
		execExtra := ""
		if err != nil {
			status = "error"
			reply = "抱歉，刚才走神了一下，请稍后再试试。"
			execExtra = fmt.Sprintf("异常：%v", err)
		}
		inThread := !isP2P && groupRule.ReplyPlacement == "thread"
		r.replyHelper(ctx, client, msg, reply, inThread)
		botMemesOn := r.cfg.Memes.Enabled
		if bot.MemesEnabled != nil {
			botMemesOn = *bot.MemesEnabled
		}
		if status == "replied" && botMemesOn && (isP2P || groupRule.MemeEnabled) && client != nil {
			memeCfg := *r.cfg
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
			if meme := feishu.PickMemeSmart(ctx, &memeCfg, memeDir, filepath.Join(r.cfg.RuntimeDir(), "meme-cache"), cleanText); meme != nil {
				if _, upErr := client.UploadAndSendImage(ctx, meme.Path, msg.MessageID, msg.ChatID, inThread); upErr == nil {
					if execExtra != "" {
						execExtra += " · 已附发表情包"
					} else {
						execExtra = "已附发表情包"
					}
				}
			}
		}
		r.store.AppendChatMemory(bot.BotID, msg.ChatID, "assistant", bot.Name, reply)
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
			ReplyText:        reply,
			Note:             formatExecutionNote("casual", casualModelLabel, dec.Reason, execExtra),
			ModelLabel:       casualModelLabel,
			DurationMs:       time.Since(t0).Milliseconds(),
		})
		return

	case "work_write":
		if !bot.EnableWrite {
			r.replyHelper(ctx, client, msg, "当前未开启写入修改能力，我先按只读方式帮你排查。", !isP2P)
			r.executeWorkTurn(ctx, bot, client, msg, cleanText, quotedText, attachments, senderName, chatName, isOwner, "read", dec.Title, nil, "未开启写入修改，自动降级为只读排查")
			return
		}
		if !isOwner {
			r.requestWriteApproval(ctx, bot, client, msg, cleanText, quotedText, attachments, senderName, chatName, dec.Title)
			return
		}
		r.executeWorkTurn(ctx, bot, client, msg, cleanText, quotedText, attachments, senderName, chatName, isOwner, "write", dec.Title, nil, dec.Reason)
		return

	default: // work_read
		if !bot.EnableRead {
			return
		}
		r.executeWorkTurn(ctx, bot, client, msg, cleanText, quotedText, attachments, senderName, chatName, isOwner, "read", dec.Title, nil, dec.Reason)
	}
}

func (r *Router) requestWriteApproval(
	ctx context.Context,
	bot config.BotConfig,
	client im.Client,
	msg feishu.IncomingMessage,
	cleanText, quotedText string,
	attachments []feishu.Attachment,
	senderName, chatName, title string,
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
		RiskReason:       "非本人发起写入修改，需要主人审批确认后在隔离 worktree 执行",
		Payload: map[string]any{
			"clean_text":  cleanText,
			"quoted_text": quotedText,
			"attachments": attachments,
			"sender_name": senderName,
			"chat_name":   chatName,
			"chat_type":   msg.ChatType,
			"title":       title,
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

	notice := fmt.Sprintf("涉及代码或配置写入，已提交审批单 `%s` 给 %s，批准后将在隔离分支执行。", appr.ActionID, bot.OwnerName)
	r.replyHelper(ctx, client, msg, notice, msg.ChatType != "p2p")
	_ = r.store.SaveMessage(store.MessageRecord{
		BotID:            bot.BotID,
		ChatID:           msg.ChatID,
		ChatName:         chatName,
		ChatType:         msg.ChatType,
		SenderOpenID:     msg.SenderOpenID,
		SenderName:       senderName,
		TriggerMessageID: msg.MessageID,
		TriggerText:      cleanText,
		Route:            "work",
		Status:           "pending_approval",
		ReplyText:        notice,
		ApprovalID:       appr.ActionID,
	})
}

func (r *Router) HandleCardAction(ctx context.Context, act feishu.CardAction) (string, map[string]any) {
	op, _ := act.ActionValue["op"].(string)
	if op != "approval_decide" {
		return "", nil
	}
	actionID, _ := act.ActionValue["action_id"].(string)
	decision, _ := act.ActionValue["decision"].(string)
	bot, _ := r.cfg.BotByID(act.BotID)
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
			if err := r.personalApprover.SendApprovedDraft(ctx, actionID); err != nil {
				return "发送失败：" + err.Error(), nil
			}
			status = "approved"
		case "todo":
			if _, err := r.personalApprover.ConvertDraftToTodo(ctx, actionID); err != nil {
				return "转待办失败：" + err.Error(), nil
			}
			status = "todo"
		default:
			_ = r.personalApprover.IgnoreDraft(ctx, actionID)
			status = "rejected"
		}
		detail := fmt.Sprintf("**对方消息**：%s\n\n**建议回复草稿**：\n%s", d.TriggerText, d.DraftText)
		card := feishu.BuildApprovalCard(d.DraftID, "personal_reply", d.SenderName, d.ChatName, d.TopicTitle, detail, status)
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

	// Execute approved action asynchronously
	if appr.ActionType == "personal_reply" && r.personalApprover != nil {
		draftID, _ := appr.Payload["draft_id"].(string)
		if draftID != "" {
			go func() {
				bg := context.Background()
				switch newStatus {
				case "approved":
					_ = r.personalApprover.SendApprovedDraft(bg, draftID)
				case "todo":
					_, _ = r.personalApprover.ConvertDraftToTodo(bg, draftID)
				default:
					_ = r.personalApprover.IgnoreDraft(bg, draftID)
				}
			}()
		}
	} else if appr.ActionType == "work_write" && newStatus == "approved" {
		bot, _ := r.cfg.BotByID(appr.BotID)
		client := r.BotClient(bot.BotID)
		cleanText, _ := appr.Payload["clean_text"].(string)
		quotedText, _ := appr.Payload["quoted_text"].(string)
		chatType, _ := appr.Payload["chat_type"].(string)
		title, _ := appr.Payload["title"].(string)
		msg := feishu.IncomingMessage{
			BotID:        bot.BotID,
			MessageID:    appr.TriggerMessageID,
			ChatID:       appr.ChatID,
			ChatType:     chatType,
			SenderOpenID: appr.RequesterOpenID,
			Text:         cleanText,
		}
		go r.executeWorkTurn(context.Background(), bot, client, msg, cleanText, quotedText, nil, appr.RequesterName, appr.ChatName, true, "write", title, nil, fmt.Sprintf("主人已批准写入审批单 %s，进入隔离工作区执行", appr.ActionID))
	}
	return updated, true, nil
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
		ChatID:         chatID,
		Role:           defRole,
		ReplyPlacement: "auto",
		AllowA2ABots:   true,
	}
}

func (r *Router) tryHandleTextApproval(ctx context.Context, bot config.BotConfig, client im.Client, msg im.IncomingMessage, verb, code string) bool {
	pending, err := r.store.ListApprovals(bot.BotID, "pending", 20)
	if err != nil || len(pending) == 0 {
		return false
	}
	var target *store.Approval
	code = strings.TrimSpace(code)
	if code == "" {
		if len(pending) == 1 {
			target = &pending[0]
		} else {
			return false
		}
	} else {
		low := strings.ToLower(code)
		for i := range pending {
			idLow := strings.ToLower(pending[i].ActionID)
			if idLow == low || strings.HasSuffix(idLow, low) {
				target = &pending[i]
				break
			}
		}
	}
	if target == nil {
		return false
	}
	decision := "reject"
	vLow := strings.ToLower(verb)
	if vLow == "批准" || vLow == "同意" || vLow == "通过" || vLow == "approve" {
		decision = "approve"
	}
	_, changed, err := r.DecideApproval(ctx, target.ActionID, decision, msg.SenderOpenID)
	if err != nil {
		r.replyHelper(ctx, client, msg, "审批处理失败："+err.Error(), false)
		return true
	}
	if !changed {
		r.replyHelper(ctx, client, msg, fmt.Sprintf("审批单 `%s` 已处理过。", target.ActionID), false)
		return true
	}
	if decision == "approve" {
		r.replyHelper(ctx, client, msg, fmt.Sprintf("已批准审批单 `%s`，正在隔离工作区开始执行。", target.ActionID), false)
	} else {
		r.replyHelper(ctx, client, msg, fmt.Sprintf("已拒绝审批单 `%s`。", target.ActionID), false)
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

func stripBotMention(text, botName string) string {
	s := strings.TrimSpace(text)
	if botName != "" {
		s = strings.TrimSpace(strings.ReplaceAll(s, "@"+botName, ""))
	}
	return s
}

func (r *Router) replyHelper(ctx context.Context, client im.Client, msg feishu.IncomingMessage, text string, inThread bool) string {
	if client == nil || strings.TrimSpace(text) == "" {
		return ""
	}
	if msg.MessageID != "" {
		mid, err := client.ReplyText(ctx, msg.MessageID, text, inThread)
		if err == nil {
			return mid
		}
	}
	mid, _ := client.SendText(ctx, "chat_id", msg.ChatID, text)
	return mid
}

func formatExecutionNote(route, modelLabel, reason, extra string) string {
	laneName := map[string]string{
		"work_read":  "读取排查",
		"work_write": "写入修改",
		"casual":     "日常闲聊",
		"todo":       "记录待办",
		"stop":       "停止指令",
		"ignore":     "保持静默",
	}[route]
	if laneName == "" {
		laneName = "读取排查"
	}

	reasonMap := map[string]string{
		"empty":                    "消息为空",
		"explicit_stop":            "识别到停止指令",
		"todo_command":             "识别到待办指令",
		"not_mentioned":            "群聊未 @ 机器人",
		"write_keyword":            "命中写入修改关键词",
		"read_keyword":             "命中读取排查关键词",
		"casual_group":             "当前群已开启闲聊策略",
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
	entries := r.store.RecentChatMemory(botID, chatID, limit)
	if len(entries) == 0 {
		return ""
	}
	var lines []string
	for _, e := range entries {
		lines = append(lines, fmt.Sprintf("[%s] %s", e.SenderName, e.Content))
	}
	return strings.Join(lines, "\n")
}
