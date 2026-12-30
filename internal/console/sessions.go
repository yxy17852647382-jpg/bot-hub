// Package console 会话控制台 API，参考上游 cc-connect (web/server.go, core/session.go, MIT License) 裁剪移植。
package console

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	"github.com/agent-bridge/bot-hub/internal/session"
)

// isOwnSession 仅允许查看归属机器人 Owner 本人的会话（隔离非本人或未绑定 Owner 的会话，不暴露 Scope/Actor）。
func (s *Server) isOwnSession(c session.Conversation) bool {
	bot, ok := s.cfg.BotByID(c.Scope.BotID)
	owner := strings.TrimSpace(bot.OwnerOpenID)
	if !ok || owner == "" {
		return false
	}
	if strings.HasPrefix(c.Scope.Source, "bot:") {
		return owner == strings.TrimSpace(c.Scope.Actor)
	}
	return (strings.HasPrefix(c.Scope.Source, "personal:") && strings.HasPrefix(c.Scope.Actor, owner+":")) || strings.HasPrefix(c.Scope.Source, "cron:")
}

// canOperateSession 仅未归档、bot: 开头、机器人启用且 OwnerOpenID 非空等于 Actor 时允许操作。
func (s *Server) canOperateSession(c session.Conversation) bool {
	bot, ok := s.cfg.BotByID(c.Scope.BotID)
	return !c.Archived && strings.HasPrefix(c.Scope.Source, "bot:") && ok && bot.IsEnabled() && s.isOwnSession(c)
}

// displayChatName 生成不暴露原生 ChatID/Thread/Actor 的可读会话名。
func (s *Server) displayChatName(c session.Conversation) string {
	name := c.Scope.BotID
	if bot, ok := s.cfg.BotByID(c.Scope.BotID); ok && strings.TrimSpace(bot.Name) != "" {
		name = strings.TrimSpace(bot.Name)
	}
	if strings.HasPrefix(c.Scope.Source, "personal:") {
		return name + " · 个人托管"
	}
	if strings.HasPrefix(c.Scope.Source, "cron:") {
		return name + " · 定时任务"
	}
	if c.Scope.Thread != "" {
		return name + " · 话题对话"
	}
	return name + " · 机器人对话"
}

// handleSessionList 返回本人可见的主会话列表（参考上游 cc-connect web/server.go MIT）。
func (s *Server) handleSessionList(w http.ResponseWriter, _ *http.Request) {
	list, err := s.store.Sessions.Directory()
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "加载会话列表失败"})
		return
	}
	stages := map[string]string{}
	if pendings, err := s.store.Sessions.Pending(""); err == nil {
		for _, p := range pendings {
			if p.ConversationID != "" && p.Status != "" {
				stages[p.ConversationID] = p.Status
			}
		}
	}
	items := make([]map[string]any, 0, len(list))
	for _, c := range list {
		if !s.isOwnSession(c) {
			continue
		}
		title := strings.TrimSpace(c.Title)
		if title == "" {
			title = "未命名会话"
		}
		items = append(items, map[string]any{"id": c.ID, "title": title, "work_id": c.WorkID, "source": c.Scope.Source, "bot_id": c.Scope.BotID, "chat_name": s.displayChatName(c), "active": c.Active, "archived": c.Archived, "updated_at": int64(c.UpdatedAt), "stage": stages[c.ID], "can_switch": s.canOperateSession(c)})
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

// handleSessionHistory 返回本人会话已送达历史与摘要，隐藏未送达、草稿与内部工作决策，已归档会话保留只读。
func (s *Server) handleSessionHistory(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.URL.Query().Get("id"))
	conv, err := s.store.Sessions.ByID(id)
	if id == "" || err != nil || conv == nil || !s.isOwnSession(*conv) {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "会话不存在"})
		return
	}
	entries, err := s.store.Sessions.History(conv.Scope, conv.ID, 200)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "读取会话历史失败"})
		return
	}
	items := make([]map[string]any, 0, len(entries))
	for _, e := range entries {
		reply := strings.TrimSpace(e.Reply)
		if !e.Delivered || reply == "" || strings.HasPrefix(reply, "[internal]") || strings.HasPrefix(reply, "[draft]") {
			continue
		}
		items = append(items, map[string]any{
			"request": e.Request, "reply": e.Reply, "created_at": int64(e.CreatedAt),
			"delivered": true, "work_id": e.WorkID,
		})
	}
	summary, _ := s.store.Sessions.Summary(conv.Scope, conv.ID)
	writeJSON(w, http.StatusOK, map[string]any{"items": items, "summary": summary})
}

// handleSessionAction 执行 switch/new/compact/archive（参考上游 cc-connect core/session.go MIT，不向群聊发消息）。
func (s *Server) handleSessionAction(w http.ResponseWriter, r *http.Request) {
	var req struct{ ID, Action string }
	if json.NewDecoder(r.Body).Decode(&req) != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "无效请求参数"})
		return
	}
	id, action := strings.TrimSpace(req.ID), strings.TrimSpace(req.Action)
	if id == "" || (action != "switch" && action != "new" && action != "compact" && action != "archive") {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "参数无效"})
		return
	}
	conv, err := s.store.Sessions.ByID(id)
	if err != nil || conv == nil || !s.isOwnSession(*conv) {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "会话不存在"})
		return
	}
	if !s.canOperateSession(*conv) || s.router == nil {
		status := http.StatusForbidden
		if conv.Archived {
			status = http.StatusConflict
		}
		writeJSON(w, status, map[string]any{"error": "会话只读或已归档，不可操作"})
		return
	}
	out, err := s.router.ChangeConversation(conv, action, "")
	if err != nil {
		status := http.StatusBadRequest
		if errors.Is(err, session.ErrArchived) {
			status = http.StatusConflict
		}
		writeJSON(w, status, map[string]any{"error": "操作会话失败"})
		return
	}
	resp := map[string]any{"ok": true}
	if strings.TrimSpace(out) != "" {
		resp["summary"] = out
	}
	writeJSON(w, http.StatusOK, resp)
}
