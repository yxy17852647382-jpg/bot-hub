package store

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
)

// 对话审查和事项历史共用同一轮收发。翻页定位在时间和唯一编号上。
type ConversationFilter struct {
	BotID, WorkID, Route, Status, ChatType, Query, Before string
	Limit                                                 int
}

type ConversationPage struct {
	Items  []MessageRecord `json:"items"`
	Counts map[string]int  `json:"counts"`
	Next   string          `json:"next_cursor"`
}

func (s *Store) Conversations(f ConversationFilter) (ConversationPage, error) {
	if f.Limit <= 0 {
		f.Limit = 80
	}
	out := ConversationPage{Items: []MessageRecord{}, Counts: map[string]int{"all": 0, "responded": 0, "failed": 0}}
	where := " WHERE 1=1"
	var args []any
	for _, p := range []struct{ key, value string }{{"bot_id", f.BotID}, {"work_id", f.WorkID}, {"chat_type", f.ChatType}, {"route", f.Route}} {
		if p.value != "" {
			where += " AND t." + p.key + "=?"
			args = append(args, p.value)
		}
	}
	if f.Query != "" {
		where += " AND instr(lower(t.sender_name||' '||t.chat_name||' '||t.trigger_text||' '||t.reply_text||' '||t.work_id||' '||t.approval_id||' '||t.note),?)>0"
		args = append(args, strings.ToLower(f.Query))
	}
	const responded = "t.status='done' AND t.replied_at>0"
	var all, sent, failed int
	err := s.db.QueryRow("SELECT count(*),count(*) FILTER(WHERE "+responded+"),count(*) FILTER(WHERE t.status='failed') FROM conversation_turns t"+where, args...).Scan(&all, &sent, &failed)
	if err != nil {
		return out, err
	}
	out.Counts = map[string]int{"all": all, "responded": sent, "failed": failed}
	switch f.Status {
	case "responded":
		where += " AND " + responded
	case "failed":
		where += " AND t.status='failed'"
	}
	if f.Before != "" {
		where += " AND (t.created_at,t.record_id)<(SELECT created_at,record_id FROM conversation_turns WHERE record_id=?)"
		args = append(args, f.Before)
	}
	rows, err := s.db.Query(`SELECT t.record_id,t.created_at,t.bot_id,t.chat_id,t.chat_name,t.chat_type,t.sender_name,t.is_owner,
	t.trigger_message_id,t.trigger_text,t.route,t.status,t.reply_text,t.reaction,t.note,t.model_label,t.work_id,t.backend,t.approval_id,t.duration_ms,t.replied_at,
	coalesce(a.status,''),coalesce(a.decided_at,0),t.media_json
	FROM conversation_turns t LEFT JOIN approvals a ON a.action_id=t.approval_id AND a.bot_id=t.bot_id`+where+
		" ORDER BY t.created_at DESC,t.record_id DESC LIMIT ?", append(args, f.Limit+1)...)
	if err != nil {
		return out, err
	}
	defer rows.Close()
	for rows.Next() {
		if len(out.Items) == f.Limit {
			out.Next = out.Items[f.Limit-1].RecordID
			break
		}
		var m MessageRecord
		var media string
		if err = rows.Scan(&m.RecordID, &m.CreatedAt, &m.BotID, &m.ChatID, &m.ChatName, &m.ChatType, &m.SenderName, &m.IsOwner, &m.TriggerMessageID, &m.TriggerText, &m.Route, &m.Status, &m.ReplyText, &m.Reaction, &m.Note, &m.ModelLabel, &m.WorkID, &m.Backend, &m.ApprovalID, &m.DurationMs, &m.RepliedAt, &m.ApprovalState, &m.DecidedAt, &media); err != nil {
			return out, err
		}
		if err := json.Unmarshal([]byte(media), &m.Media); err != nil {
			return out, err
		}
		for i := range m.Media {
			m.Media[i].Path = ""
		}
		if m.ApprovalState == "expired" && m.Status == "pending_approval" {
			m.Status = "cancelled"
		}
		out.Items = append(out.Items, m)
	}
	if f.WorkID != "" {
		slices.Reverse(out.Items)
	}
	return out, rows.Err()
}

type WorkSummary struct {
	WorkID          string  `json:"work_id"`
	BotID           string  `json:"bot_id"`
	Title           string  `json:"title"`
	Summary         string  `json:"summary"`
	SourceChatName  string  `json:"source_chat_name"`
	SourceChatID    string  `json:"source_chat_id"`
	VisibilityScope string  `json:"visibility_scope"`
	Status          string  `json:"status"`
	Access          string  `json:"access"`
	Engine          string  `json:"engine"`
	Model           string  `json:"model"`
	TakenOver       bool    `json:"taken_over"`
	UpdatedAt       float64 `json:"updated_at"`
	Turns           int     `json:"turns"`
}
type WorkPage struct {
	Items  []WorkSummary  `json:"items"`
	Counts map[string]int `json:"counts"`
	Next   string         `json:"next_cursor"`
}

func (s *Store) WorkSummaries(f ConversationFilter) (WorkPage, error) {
	if f.Limit <= 0 {
		f.Limit = 80
	}
	out := WorkPage{Items: []WorkSummary{}, Counts: map[string]int{}}
	where := " WHERE 1=1"
	var args []any
	if f.BotID != "" {
		where += " AND bot_id=?"
		args = append(args, f.BotID)
	}
	if f.WorkID != "" {
		where += " AND work_id=?"
		args = append(args, f.WorkID)
	}
	if f.Route != "" {
		where += " AND access=?"
		args = append(args, f.Route)
	}
	if f.ChatType != "" {
		where += " AND visibility_scope=?"
		scope := "work_internal"
		if f.ChatType == "p2p" {
			scope = "owner_only"
		}
		args = append(args, scope)
	}
	if f.Query != "" {
		where += " AND instr(lower(work_id||' '||title||' '||summary||' '||source_chat_name||' '||source_chat_id),?)>0"
		args = append(args, strings.ToLower(f.Query))
	}
	const statusGroup = `CASE WHEN taken_over=1 OR status IN ('running','pending_approval','taken_over') THEN 'active' WHEN status IN ('done','closed') THEN 'done' ELSE 'failed' END`
	var all, active, done, failed int
	if err := s.db.QueryRow("SELECT count(*),count(*) FILTER(WHERE g='active'),count(*) FILTER(WHERE g='done'),count(*) FILTER(WHERE g='failed') FROM (SELECT "+statusGroup+" AS g FROM work_sessions"+where+")", args...).Scan(&all, &active, &done, &failed); err != nil {
		return out, err
	}
	out.Counts = map[string]int{"all": all, "active": active, "done": done, "failed": failed}
	if f.Status != "" {
		where += " AND " + statusGroup + "=?"
		args = append(args, f.Status)
	}
	if f.Before != "" {
		where += " AND (updated_at,work_id)<(SELECT updated_at,work_id FROM work_sessions WHERE work_id=?)"
		args = append(args, f.Before)
	}
	rows, err := s.db.Query(`SELECT w.work_id,w.bot_id,w.title,w.summary,w.source_chat_name,w.source_chat_id,w.visibility_scope,w.status,w.access,
	coalesce(json_extract(w.raw_context_json,'$.session_override.engine'),w.engine),
	coalesce(json_extract(w.raw_context_json,'$.session_override.model'),''),w.taken_over,w.updated_at,
	(SELECT count(*) FROM conversation_turns t WHERE t.bot_id=w.bot_id AND t.work_id=w.work_id)
	FROM work_sessions w`+where+" ORDER BY updated_at DESC,work_id DESC LIMIT ?", append(args, f.Limit+1)...)
	if err != nil {
		return out, err
	}
	defer rows.Close()
	for rows.Next() {
		if len(out.Items) == f.Limit {
			out.Next = out.Items[f.Limit-1].WorkID
			break
		}
		var w WorkSummary
		if err := rows.Scan(&w.WorkID, &w.BotID, &w.Title, &w.Summary, &w.SourceChatName, &w.SourceChatID, &w.VisibilityScope, &w.Status, &w.Access, &w.Engine, &w.Model, &w.TakenOver, &w.UpdatedAt, &w.Turns); err != nil {
			return out, err
		}
		out.Items = append(out.Items, w)
	}
	return out, rows.Err()
}

type WorkEvent struct {
	Kind string  `json:"kind"`
	At   float64 `json:"created_at"`
}

func (s *Store) WorkEvents(botID, workID string) ([]WorkEvent, error) {
	var found int
	if err := s.db.QueryRow("SELECT 1 FROM work_sessions WHERE bot_id=? AND work_id=?", botID, workID).Scan(&found); err != nil {
		return nil, fmt.Errorf("事项不可用: %w", err)
	}
	rows, err := s.db.Query("SELECT kind,created_at FROM work_session_events WHERE work_id=? ORDER BY id", workID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	events := []WorkEvent{}
	for rows.Next() {
		var e WorkEvent
		if err := rows.Scan(&e.Kind, &e.At); err != nil {
			return nil, err
		}
		events = append(events, e)
	}
	return events, rows.Err()
}

// 同一话题可能包含多个任务，优先使用直接回复的那一轮定位事项。
func (s *Store) FindQuotedWork(botID, chatID, mid string) (*WorkItem, error) {
	row := s.db.QueryRow(`SELECT `+workItemCols+` FROM work_sessions WHERE bot_id=? AND source_chat_id=? AND status!='closed' AND work_id=(
	SELECT work_id FROM conversation_turns WHERE bot_id=? AND chat_id=? AND work_id!='' AND (trigger_message_id=? OR sent_message_id=?) ORDER BY created_at DESC LIMIT 1)`, botID, chatID, botID, chatID, mid, mid)
	item, err := scanWorkItem(row)
	if err != nil {
		return nil, err
	}
	return &item, nil
}

// RecentTurns 仅同步用户可见且已成功送达的轮次。事项用 work_id 隔离，普通对话按会话及话题隔离。
func (s *Store) RecentTurns(botID, chatID, thread, workID string, after, before float64, limit int) []MessageRecord {
	query := `SELECT sender_name,trigger_text,reply_text,route FROM conversation_turns
		WHERE bot_id=? AND chat_id=? AND in_context=1 AND status='done' AND replied_at>? AND replied_at<?`
	args := []any{botID, chatID, after, before}
	if workID != "" {
		query += " AND work_id=?"
		args = append(args, workID)
	} else {
		query += " AND thread_key=?"
		args = append(args, thread)
	}
	rows, err := s.db.Query(query+" ORDER BY replied_at DESC,record_id DESC LIMIT ?", append(args, limit)...)
	if err != nil {
		return nil
	}
	defer rows.Close()
	var turns []MessageRecord
	for rows.Next() {
		var t MessageRecord
		if err := rows.Scan(&t.SenderName, &t.TriggerText, &t.ReplyText, &t.Route); err != nil {
			return nil
		}
		turns = append(turns, t)
	}
	return turns
}

// 只允许按对话记录和附件序号读取服务端保存的图片。
func (s *Store) TurnImage(botID, recordID string, index int) (string, error) {
	var path string
	err := s.db.QueryRow(`SELECT json_extract(m.value,'$.path') FROM conversation_turns t,json_each(t.media_json) m
	WHERE t.bot_id=? AND t.record_id=? AND m.key=? AND json_extract(m.value,'$.image')=1`, botID, recordID, index).Scan(&path)
	return path, err
}
