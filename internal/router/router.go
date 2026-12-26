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
	clients  map[string]*feishu.BotClient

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

var a2aReceiptRe = regexp.MustCompile(`(?i)^(收到|好的|明白|了解|已记录|已收到|ok|roger|noted|thanks|谢谢)[。！!.\s]*$`)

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
		clients:    make(map[string]*feishu.BotClient),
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

func (r *Router) RegisterBotClient(botID string, client *feishu.BotClient) {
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

func (r *Router) BotClient(botID string) *feishu.BotClient {
	id := config.SanitizeBotID(botID)
	r.botsMu.RLock()
	defer r.botsMu.RUnlock()
	if c, ok := r.clients[id]; ok {
		return c
	}
	for _, c := range r.clients {
		return c
	}
	return nil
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
	isOwner := bot.OwnerOpenID != "" && msg.SenderOpenID == bot.OwnerOpenID
	isMentioned := isBotMentioned(msg, bot)
	groupRule := r.resolveGroupRule(bot, msg.ChatID)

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
	senderName := msg.SenderOpenID
	chatName := msg.ChatID
	if client != nil {
		senderName = client.ResolveUserName(ctx, msg.SenderOpenID)
		if isP2P {
			chatName = senderName
		} else {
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

	// Fetch quoted parent message text (and any image inside it) when replying/quoting
	quotedText := ""
	if client != nil && msg.ParentID != "" {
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

	// Non-blocking Typing emoji ACK (cc-connect style)
	var ack *feishu.TypingReactionAck
	if r.cfg.Policy.TypingAckEnabled && (isP2P || isMentioned) {
		ack = feishu.StartTypingAck(client, msg.MessageID, r.cfg.Policy.TypingAckEmoji)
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
			r.executeWorkTurn(ctx, bot, client, msg, cleanText, quotedText, attachments, senderName, chatName, isOwner, existing.Access, existing.Title, existing)
			return
		}
	}

	dec := r.classifier.Classify(ctx, bot, cleanText, isMentioned, isP2P, groupRule.Role)
	switch dec.Route {
	case "ignore":
		return
	case "stop":
		r.replyHelper(ctx, client, msg, "已收到停止指令。", !isP2P)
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
		if err != nil {
			status = "error"
			reply = "抱歉，刚才走神了一下，请稍后再试试。"
		}
		inThread := !isP2P && groupRule.ReplyPlacement == "thread"
		r.replyHelper(ctx, client, msg, reply, inThread)
		if groupRule.MemeEnabled && client != nil {
			memeDir := filepath.Join(r.cfg.Service.BotHubRoot, "memes")
			if meme := feishu.PickMemeSmart(ctx, r.cfg, memeDir, filepath.Join(r.cfg.RuntimeDir(), "meme-cache"), cleanText); meme != nil {
				_, _ = client.UploadAndSendImage(ctx, meme.Path, msg.MessageID, msg.ChatID, inThread)
			}
		}
		r.store.AppendChatMemory(bot.BotID, msg.ChatID, "assistant", bot.Name, reply)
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
			ModelLabel:       bot.CasualAgent + "/" + bot.CasualModel,
			DurationMs:       time.Since(t0).Milliseconds(),
		})
		return

	case "work_write":
		if !bot.EnableWrite {
			r.replyHelper(ctx, client, msg, "当前未开启写入修改能力，我先按只读方式帮你排查。", !isP2P)
			r.executeWorkTurn(ctx, bot, client, msg, cleanText, quotedText, attachments, senderName, chatName, isOwner, "read", dec.Title, nil)
			return
		}
		if !isOwner {
			r.requestWriteApproval(ctx, bot, client, msg, cleanText, quotedText, attachments, senderName, chatName, dec.Title)
			return
		}
		r.executeWorkTurn(ctx, bot, client, msg, cleanText, quotedText, attachments, senderName, chatName, isOwner, "write", dec.Title, nil)
		return

	default: // work_read
		if !bot.EnableRead {
			return
		}
		r.executeWorkTurn(ctx, bot, client, msg, cleanText, quotedText, attachments, senderName, chatName, isOwner, "read", dec.Title, nil)
	}
}

func (r *Router) requestWriteApproval(
	ctx context.Context,
	bot config.BotConfig,
	client *feishu.BotClient,
	msg feishu.IncomingMessage,
	cleanText, quotedText string,
	attachments []feishu.Attachment,
	senderName, chatName, title string,
) {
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
		ExpiresAt: float64(time.Now().Add(time.Duration(r.cfg.Policy.ApprovalTTLSeconds) * time.Second).Unix()),
	})
	if err != nil {
		return
	}

	// Send interactive approval card directly to owner's Bot DM window
	if client != nil && bot.OwnerOpenID != "" && r.cfg.Policy.ApprovalNotifyMode != "off" {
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
		go r.executeWorkTurn(context.Background(), bot, client, msg, cleanText, quotedText, nil, appr.RequesterName, appr.ChatName, true, "write", title, nil)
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

func isBotMentioned(msg feishu.IncomingMessage, bot config.BotConfig) bool {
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

func (r *Router) replyHelper(ctx context.Context, client *feishu.BotClient, msg feishu.IncomingMessage, text string, inThread bool) string {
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
