package router

import (
	"context"
	"fmt"
	"log"
	"strconv"
	"strings"
	"time"

	"github.com/agent-bridge/bot-hub/internal/config"
	"github.com/agent-bridge/bot-hub/internal/im"
	"github.com/agent-bridge/bot-hub/internal/session"
	"github.com/agent-bridge/bot-hub/internal/store"
)

func botScope(bot config.BotConfig, m im.IncomingMessage) session.Scope {
	source := "bot:" + im.NormalizePlatform(bot.Platform) + ":" + m.ChatType
	thread := sessionThread(m)
	if m.MainChatOrigin {
		thread = ""
	}
	return session.Scope{Source: source, BotID: bot.BotID, ChatID: m.ChatID, Thread: thread, Actor: m.SenderOpenID}
}
func (r *Router) workScope(w *store.WorkItem) session.Scope {
	bot, _ := r.cfg.BotByID(w.BotID)
	msg := im.IncomingMessage{ChatType: "group", ChatID: w.SourceChatID, SenderOpenID: w.RequesterOpenID, RootID: w.SourceThreadKey}
	if w.VisibilityScope == "owner_only" {
		msg.ChatType = "p2p"
	} else if r.store.IsMainChatWork(w.WorkID) {
		msg.RootID = ""
	}
	return botScope(bot, msg)
}

// 普通群消息在收到第一条回复后才有根消息 ID。只认本群、本人、未撤回的原始记录。
func (r *Router) resolveThreadOrigin(bot config.BotConfig, msg *im.IncomingMessage) {
	if msg.ChatType != "group" {
		return
	}
	root := sessionThread(*msg)
	if root == "" && msg.ParentID != "" {
		if w, _ := r.store.FindQuotedWork(bot.BotID, msg.ChatID, msg.ParentID); w != nil && w.RequesterOpenID == msg.SenderOpenID && w.SourceThreadKey != "" {
			root = w.SourceThreadKey
			msg.RootID = root
		}
	}
	if root == "" {
		return
	}
	scope := botScope(bot, *msg)
	scope.Thread = ""
	m := r.store.Sessions
	if c, _ := m.Active(botScope(bot, *msg)); c != nil {
		return
	}
	if w, _ := r.store.FindQuotedWork(bot.BotID, msg.ChatID, root); r.scopedWork(*msg, w) {
		if c, _ := m.ForWork(scope, w.WorkID); c != nil && c.Active && !c.Archived {
			msg.MainChatOrigin = true
			msg.ParentWork = w.WorkID
			return
		}
	}
	if m.HasDeliveredRoot(scope, root) {
		msg.MainChatOrigin = true
	}
}

func (r *Router) canFollow(bot config.BotConfig, msg im.IncomingMessage, t *activeTurn) bool {
	if sessionThread(msg) == "" {
		return false
	}
	if msg.ParentWork != "" || r.sessionWork(bot, msg) != nil {
		return true
	}
	scope := botScope(bot, msg)
	if c, err := r.store.Sessions.Active(scope); err == nil && c != nil && !c.Archived {
		if history, e := r.store.Sessions.History(scope, c.ID, 1); e == nil && len(history) > 0 {
			return true
		}
	}
	return len(r.candidates(t, msg, "")) > 0
}

// 在调用模型之前固定会话。引用别的工作仅改变本次定位，不能抢走前台。
func (r *Router) locate(bot config.BotConfig, msg im.IncomingMessage) (*session.Conversation, *store.WorkItem, error) {
	m := r.store.Sessions
	scope := botScope(bot, msg)
	var c *session.Conversation
	var w *store.WorkItem
	var err error
	if msg.ConversationID != "" { // 已在上一进程中接收并排队
		c, err = m.Get(scope, msg.ConversationID)
		if err != nil || c == nil || c.Archived {
			return nil, nil, session.ErrNotFound
		}
		if msg.ParentWork != "" {
			w, err = r.store.GetWorkItem(msg.ParentWork)
			if err != nil || !r.scopedWork(msg, w) {
				return nil, nil, session.ErrNotFound
			}
		}
	} else if msg.MainChatOrigin && msg.ParentWork != "" {
		w, err = r.store.GetWorkItem(msg.ParentWork)
		if err != nil || !r.scopedWork(msg, w) {
			return nil, nil, session.ErrNotFound
		}
		c, err = m.ForWork(scope, w.WorkID)
		if err != nil || c == nil || c.Archived {
			return nil, nil, session.ErrNotFound
		}
	} else if msg.ParentID != "" {
		w, err = r.store.FindQuotedWork(bot.BotID, msg.ChatID, msg.ParentID)
		if err != nil {
			return nil, nil, err
		}
		if w != nil && !r.scopedWork(msg, w) {
			w = nil
		}
		if w != nil {
			c, err = m.ForWork(scope, w.WorkID)
			if err != nil {
				return nil, nil, err
			}
			if c != nil && c.Archived {
				return nil, nil, session.ErrArchived
			}
		}
	}
	if c == nil {
		c, err = m.Active(scope)
		if err != nil {
			return nil, nil, err
		}
	}
	if c != nil && w == nil && msg.ParentID == "" && msg.ConversationID == "" && msg.ChatType == "p2p" && r.cfg.Policy.P2PSessionTTLMinutes > 0 && time.Since(time.Unix(int64(c.UpdatedAt), 0)) > time.Duration(r.cfg.Policy.P2PSessionTTLMinutes)*time.Minute {
		c, err = m.Open(scope, truncateRunes(r.RedactReviewText(msg.Text), 60))
		if err != nil {
			return nil, nil, err
		}
	}
	if c == nil {
		c, err = m.Ensure(scope, truncateRunes(r.RedactReviewText(botMessageText(msg, bot)), 60))
		if err != nil {
			return nil, nil, err
		}
	}
	if w == nil && c.WorkID != "" && (msg.ParentID == "" || sessionThread(msg) != "") {
		item, e := r.store.GetWorkItem(c.WorkID)
		if e == nil && r.scopedWork(msg, item) {
			w = item
		}
	}
	if w != nil {
		prev, e := m.ForWork(scope, w.WorkID)
		if e != nil {
			return nil, nil, e
		}
		if prev == nil {
			if e = m.Bind(scope, c.ID, w.WorkID, c.WorkID == ""); e != nil {
				return nil, nil, e
			}
			if e = m.ImportWork(c, w.WorkID); e != nil {
				return nil, nil, e
			}
		} else if prev.ID != c.ID {
			return nil, nil, session.ErrNotFound
		}
	}
	return c, w, nil
}

func (r *Router) sessionWork(bot config.BotConfig, msg im.IncomingMessage) *store.WorkItem {
	scope := botScope(bot, msg)
	if msg.ParentID != "" {
		if w, _ := r.store.FindQuotedWork(bot.BotID, msg.ChatID, msg.ParentID); w != nil {
			if r.scopedWork(msg, w) {
				if c, err := r.store.Sessions.ForWork(scope, w.WorkID); err == nil && c != nil && !c.Archived {
					return w
				}
			}
			return nil
		}
	}
	if c, _ := r.store.Sessions.Active(scope); c != nil {
		if c.WorkID == "" {
			return nil
		}
		if w, _ := r.store.GetWorkItem(c.WorkID); r.scopedWork(msg, w) {
			return w
		}
		return nil
	}
	return nil
}

// 仅供原聊天的本人和本机已鉴权的主人操作，切换和归档都不直接启动模型。
func (r *Router) ChangeConversation(c *session.Conversation, action, name string) (string, error) {
	m := r.store.Sessions
	if c == nil || c.Archived || !strings.HasPrefix(c.Scope.Source, "bot:") {
		return "", session.ErrNotFound
	}
	scope := c.Scope
	var err error
	out := ""
	switch action {
	case "open", "new", "bg":
		if name == "" {
			name = "新会话"
		}
		var next *session.Conversation
		next, err = m.Open(scope, truncateRunes(r.RedactReviewText(name), 60))
		if err == nil {
			out = "新会话已开启 " + next.ID + "。原会话可用 /sessions 找回。"
			if action == "bg" {
				out += " 后台任务继续执行，可用 /bg list 查看。"
			}
		}
	case "switch", "fg":
		_, err = m.Switch(scope, c.ID)
		out = "已切回 " + c.Title
	case "archive":
		if r.conversationBusy(c.ID) || m.HasWork(c.ID) {
			return "", fmt.Errorf("会话正在处理，先停止或等待完成")
		}
		err = m.Archive(scope, c.ID)
		if err == nil {
			if c.WorkID != "" {
				r.closeWorkScopes(scope.BotID, scope.ChatID, c.WorkID)
			}
			r.exec.CloseScopePrefix(scope.BotID, "chat:"+scope.ChatID+":session:"+c.ID+":")
		}
		out = "已归档，历史保留。"
	case "compact":
		if r.conversationBusy(c.ID) || m.HasWork(c.ID) {
			return "", fmt.Errorf("当前会话正在执行，请完成后再整理")
		}
		out, err = m.Compact(scope, c.ID)
		if err == nil {
			if c.WorkID != "" {
				r.closeWorkScopes(scope.BotID, scope.ChatID, c.WorkID)
			}
			r.exec.CloseScopePrefix(scope.BotID, "chat:"+scope.ChatID+":session:"+c.ID+":")
		}
	default:
		return "", fmt.Errorf("不支持的会话动作")
	}
	if err == nil {
		r.store.Publish("session_updated", c.ID)
	}
	return out, err
}
func (r *Router) conversationBusy(id string) bool {
	r.runMu.Lock()
	defer r.runMu.Unlock()
	for _, t := range r.turns {
		if t.conv == id && !t.detached {
			return true
		}
	}
	return false
}
func (r *Router) conversationCommand(bot config.BotConfig, msg im.IncomingMessage, action, arg string) string {
	scope := botScope(bot, msg)
	m := r.store.Sessions
	if action == "sessions" || action == "fg" && arg == "" {
		return r.sessionPicker(scope, "", false, 1)
	}
	var c *session.Conversation
	var e error
	if action == "open" || action == "bg" {
		c = &session.Conversation{Scope: scope}
	} else if arg != "" {
		if n, err := strconv.Atoi(strings.TrimPrefix(arg, "#")); err == nil && n > 0 {
			c, e = m.ByNumber(scope, n)
		} else {
			c, e = m.Get(scope, arg)
		}
	} else {
		c, e = m.Active(scope)
	}
	if e != nil || c == nil || c.Archived && action != "history" {
		return "找不到当前范围的会话。"
	}
	if action == "history" {
		items, er := m.History(scope, c.ID, 8)
		if er != nil || len(items) == 0 {
			return "暂无可见历史。"
		}
		var lines []string
		for _, item := range items {
			lines = append(lines, truncateRunes(item.Request, 128)+"\n"+truncateRunes(item.Reply, 256))
		}
		return strings.Join(lines, "\n\n")
	}
	if action == "compact" && msg.ChatType != "p2p" {
		_, er := r.ChangeConversation(c, action, arg)
		if er != nil {
			return "未能整理会话"
		}
		return "已整理会话记忆。"
	}
	out, er := r.ChangeConversation(c, action, arg)
	if er != nil {
		return er.Error()
	}
	if action == "compact" {
		return "已整理会话记忆，原文仍可回看。"
	}
	return out
}
func (r *Router) BindConversation(ctx context.Context, bot config.BotConfig, msg im.IncomingMessage, w *store.WorkItem) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if msg.ConversationID == "" {
		return session.ErrNotFound
	}
	return r.store.Sessions.Bind(botScope(bot, msg), msg.ConversationID, w.WorkID, !msg.MainChatOrigin && (msg.ParentID == "" || msg.ParentID == sessionThread(msg)))
}

func (r *Router) conversationWork(bot config.BotConfig, msg im.IncomingMessage, id string) *store.WorkItem {
	c, err := r.store.Sessions.Get(botScope(bot, msg), id)
	if err != nil || c == nil || c.Archived || c.WorkID == "" {
		return nil
	}
	w, _ := r.store.GetWorkItem(c.WorkID)
	if !r.scopedWork(msg, w) {
		return nil
	}
	return w
}

func (r *Router) rememberTurn(bot config.BotConfig, msg im.IncomingMessage, work, request, reply string, sent bool) {
	if msg.ConversationID == "" || r.isRecalled(msg.MessageID) {
		return
	}
	e := session.Entry{MessageID: msg.MessageID, WorkID: work, Request: r.RedactReviewText(request), Reply: r.RedactReviewText(reply), Decision: msg.MemoryDecision, CreatedAt: messageTime(msg), Delivered: sent}
	if err := r.store.Sessions.Record(botScope(bot, msg), msg.ConversationID, e); err != nil {
		log.Printf("保存会话结果失败：%v", err)
		return
	}
	r.store.Publish("session_updated", msg.ConversationID)
}

func (r *Router) handoffHistory(w *store.WorkItem) string {
	m := r.store.Sessions
	scope := r.workScope(w)
	c, err := m.ForWork(scope, w.WorkID)
	if err != nil || c == nil || c.Archived {
		return w.Summary
	}
	history, err := m.Context(scope, c.ID, w.WorkID, "", 12000)
	if err != nil {
		return w.Summary
	}
	return history
}

func (r *Router) sessionPicker(sc session.Scope, keyword string, history bool, page int) string {
	list, e := r.store.Sessions.Pick(sc, keyword, history, page)
	if e != nil {
		return "暂时无法读取会话。"
	}
	if len(list) == 0 {
		return "当前范围没有匹配的可见会话。"
	}
	var lines []string
	for _, c := range list[:min(len(list), 10)] {
		state := "后台"
		switch {
		case c.Archived:
			state = "已归档"
		case c.Active:
			state = "当前"
		}
		label := strings.Join(strings.Fields(c.Title), " ")
		if label == "" {
			label = "未命名会话"
		}
		lines = append(lines, fmt.Sprintf("#%d · %s · %s\n%s", c.Number, state, truncateRunes(label, 100), c.ID))
	}
	more := ""
	if len(list) > 10 && history {
		more = fmt.Sprintf("\n下一页 /bg history %d", page+1)
	}
	return strings.Join(lines, "\n") + "\n\n/fg #编号 切回，/history #编号 回看。" + more
}
