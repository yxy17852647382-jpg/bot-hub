package console

import (
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"

	"github.com/agent-bridge/bot-hub/internal/im"
	"github.com/agent-bridge/bot-hub/internal/store"
)

func conversationFilter(r *http.Request) store.ConversationFilter {
	q := r.URL.Query()
	limit, _ := strconv.Atoi(q.Get("limit"))
	if limit < 1 {
		limit = 80
	}
	return store.ConversationFilter{
		BotID: q.Get("bot_id"), Source: q.Get("source"), ChatType: q.Get("chat_type"),
		ChatID: q.Get("chat_id"), Window: q.Get("window"),
		Query: strings.TrimSpace(q.Get("q")), Status: q.Get("status"), Route: q.Get("route"),
		Limit: min(limit, 500), Before: q.Get("cursor"),
	}
}

func (s *Server) handleListMessages(w http.ResponseWriter, r *http.Request) {
	f := conversationFilter(r)
	var events []store.WorkEvent
	if r.URL.Path == "/api/messages/topic" {
		f = store.ConversationFilter{BotID: f.BotID, TopicRecordID: r.URL.Query().Get("record_id"), Before: f.Before, Limit: 100}
		if f.BotID == "" || f.TopicRecordID == "" {
			http.Error(w, "缺少话题定位信息", http.StatusBadRequest)
			return
		}
	} else if r.URL.Path == "/api/works/history" {
		q := r.URL.Query()
		f = store.ConversationFilter{BotID: f.BotID, WorkID: q.Get("work_id"), Limit: 30, Before: q.Get("before")}
		if f.BotID == "" || f.WorkID == "" {
			http.Error(w, "需要机器人和事项编号", 400)
			return
		}
		var err error
		events, err = s.store.WorkEvents(f.BotID, f.WorkID)
		if err != nil {
			http.Error(w, "事项不可用", 404)
			return
		}
	} else if (f.Source != "" && f.Source != "bot" && f.Source != "personal") ||
		(f.Route != "" && f.Route != "casual" && f.Route != "read" && f.Route != "write") ||
		(f.Window != "" && f.Window != "24h" && f.Window != "7d") || !store.ValidReviewStatus(f.Status) {
		http.Error(w, "无效的对话筛选条件", 400)
		return
	}
	page, err := s.store.Conversations(f)
	if err != nil {
		http.Error(w, "读取对话失败", 500)
		return
	}
	var platforms map[string]string
	if f.WorkID == "" {
		platforms = botPlatformMap(s.cfg.BotsSnapshot())
	}
	for i := range page.Items {
		m := &page.Items[i]
		if f.WorkID == "" {
			m.Platform = conversationPlatform(platforms, m.BotID, m.ChatID, m.TriggerMessageID)
		} else {
			m.Note = ""
			m.TriggerMessageID = ""
		}
		if m.Source == "personal" {
			continue
		}
		if m.IsOwner && (m.SenderName == "" || isRawIDString(m.SenderName)) {
			m.SenderName = s.friendlyOwnerName(m.BotID)
		}
		if f.WorkID != "" {
			continue
		}
		if m.ChatType == "p2p" {
			m.ChatName = s.friendlyBotName(m.BotID)
		} else {
			m.ChatName = s.friendlyChatName(m.BotID, m.ChatID, m.ChatName, m.ChatType)
		}
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, 200, map[string]any{"items": page.Items, "counts": page.Counts, "next_cursor": page.Next, "events": events})
}

// 钉钉托管草稿带 dt: 前缀，原始接收记录按机器人所属平台识别。
func conversationPlatform(platforms map[string]string, botID, chatID, messageID string) string {
	if strings.HasPrefix(chatID, "dt:") {
		return im.PlatformDingTalk
	}
	if platform := platforms[botID]; platform != "" {
		return platform
	}
	if strings.HasPrefix(chatID, "oc_") || strings.HasPrefix(messageID, "om_") {
		return im.PlatformFeishu
	}
	return ""
}

func (s *Server) handleWorkList(w http.ResponseWriter, r *http.Request) {
	f := conversationFilter(r)
	f.Route = r.URL.Query().Get("access")
	f.WorkID = r.URL.Query().Get("work_id")
	if (f.Route != "" && f.Route != "read" && f.Route != "write") || !store.ValidWorkStatus(f.Status) {
		http.Error(w, "无效的事项筛选条件", 400)
		return
	}
	page, err := s.store.WorkSummaries(f)
	if err != nil {
		http.Error(w, "读取事项失败", 500)
		return
	}
	platforms := botPlatformMap(s.cfg.BotsSnapshot())
	for i := range page.Items {
		item := &page.Items[i]
		item.Platform = conversationPlatform(platforms, item.BotID, item.SourceChatID, "")
		if item.Source == "personal" {
			continue
		}
		if item.VisibilityScope == "owner_only" {
			item.SourceChatName = item.SenderName
		} else {
			item.SourceChatName = s.friendlyChatName(item.BotID, item.SourceChatID, item.SourceChatName, "group")
		}
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, 200, page)
}

// 从工作事项直接定位原审批，不受审批列表分页、机器人筛选或其他待办的影响。
func (s *Server) handleWorkApproval(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	q := r.URL.Query()
	bot, work, target := q.Get("bot_id"), q.Get("work_id"), q.Get("target")
	if bot == "" || work == "" || target == "" {
		http.Error(w, "缺少事项或审批编号", http.StatusBadRequest)
		return
	}
	page, err := s.store.WorkSummaries(store.ConversationFilter{BotID: bot, WorkID: work, Limit: 1})
	if err != nil {
		http.Error(w, "读取事项失败", http.StatusInternalServerError)
		return
	}
	if len(page.Items) == 1 {
		item := page.Items[0]
		switch target {
		case item.PendingID:
			a, err := s.store.GetApproval(target)
			if err != nil {
				http.Error(w, "读取审批失败", http.StatusInternalServerError)
				return
			}
			if a != nil && a.BotID == bot && a.Status == "pending" {
				writeJSON(w, 200, map[string]any{"approval": a})
				return
			}
		case item.ReplyDraftID:
			d, err := s.store.GetPersonalDraft(target)
			if err != nil {
				http.Error(w, "读取回复失败", http.StatusInternalServerError)
				return
			}
			if d != nil && d.BotID == bot && d.WorkID == work && (d.Status == "pending" || d.Status == "approval_needed") {
				writeJSON(w, 200, map[string]any{"draft": d})
				return
			}
		}
	}
	writeJSON(w, 200, map[string]any{"resolved": true})
}

func (s *Server) handleTurnImage(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	index, err := strconv.Atoi(q.Get("index"))
	if err != nil || index < 0 {
		http.NotFound(w, r)
		return
	}
	rel, err := s.store.TurnImage(q.Get("bot_id"), q.Get("record_id"), index)
	if err != nil {
		http.NotFound(w, r)
		return
	}
	file, err := os.OpenInRoot(s.cfg.AttachmentsDir(), rel)
	if err != nil {
		http.NotFound(w, r)
		return
	}
	defer file.Close()
	var buf [512]byte
	n, _ := file.Read(buf[:])
	kind := http.DetectContentType(buf[:n])
	switch kind {
	case "image/png", "image/jpeg", "image/webp", "image/gif":
	default:
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", kind)
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Cache-Control", "private, no-store")
	if _, err = file.Seek(0, io.SeekStart); err == nil {
		_, _ = io.Copy(w, file)
	}
}

func (s *Server) handleRefreshReviewCard(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	link, err := s.store.ReviewCardForRecord(q.Get("bot_id"), q.Get("record_id"))
	if err != nil {
		http.Error(w, "未找到审查卡片", http.StatusNotFound)
		return
	}
	if s.custody == nil || s.custody.RefreshReviewCards(r.Context(), []store.ReviewLink{link}, false) != nil {
		writeJSON(w, http.StatusBadGateway, map[string]any{"error": "暂时无法刷新卡片，已保留上次内容"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}
