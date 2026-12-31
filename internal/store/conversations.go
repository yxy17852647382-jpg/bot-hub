package store

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"github.com/agent-bridge/bot-hub/internal/session"
	"slices"
	"strings"
	"time"
)

// 对话审查和事项历史共用同一轮收发。翻页定位在时间和唯一编号上。
type ConversationFilter struct {
	TopicRecordID                                                 string
	BotID, WorkID, Route, Status, ChatType, Source, Query, Before string
	ChatID, Window                                                string
	Limit                                                         int
}

type ConversationPage struct {
	Items  []MessageRecord `json:"items"`
	Counts map[string]int  `json:"counts"`
	Next   string          `json:"next_cursor"`
}

// 接收和机器人去重同时落库。托管在入队或规则处理完成后才推进自己的已读标记。
func (s *Store) ReceiveMessage(m MessageRecord) (bool, error) {
	tx, err := s.db.Begin()
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	if m.Source == "bot" {
		result, err := tx.Exec(`INSERT OR IGNORE INTO processed_batches(batch_id,chat_id,created_at,bot_id) VALUES(?,?,?,?)`, m.BotID+":"+m.TriggerMessageID, m.ChatID, nowFloat(), m.BotID)
		if err != nil {
			return false, err
		}
		if n, _ := result.RowsAffected(); n == 0 {
			return false, nil
		}
	}
	if m.Inbound != nil {
		if err := session.Enqueue(tx, *m.Inbound); err != nil {
			return false, err
		}
	}
	id := newShortID("I")
	result, err := tx.Exec(`INSERT INTO intent_events(record_id,created_at,bot_id,chat_id,chat_name,chat_type,sender_name,is_owner,
		trigger_message_id,trigger_text,source,status,note)
		VALUES(?,?,?,?,?,?,?,?,?,?,?,'running','已收到消息，等待处理')
		ON CONFLICT(bot_id,source,chat_id,trigger_message_id) DO UPDATE SET status='running',note=excluded.note,
		chat_id=excluded.chat_id,trigger_text=excluded.trigger_text,sender_name=excluded.sender_name
		WHERE intent_events.source='personal' AND intent_events.status='cancelled'`,
		id, m.CreatedAt, m.BotID, m.ChatID, m.ChatName, m.ChatType, m.SenderName, m.IsOwner, m.TriggerMessageID, m.TriggerText, m.Source)
	if err != nil {
		return false, err
	}
	if err = tx.Commit(); err != nil {
		return false, err
	}
	if n, _ := result.RowsAffected(); n > 0 {
		s.Publish("message_saved", id)
	}
	return true, nil
}

// 正常执行和托管草稿有独立的最终记录。只有前置规则、静默和控制指令需要在接收记录里保存处理结果。
func (s *Store) SaveIntentEvent(m MessageRecord) error {
	media, err := json.Marshal(m.Media)
	if err != nil {
		return err
	}
	result, err := s.db.Exec(`UPDATE intent_events SET route=?,status=?,note=?,reply_text=?,replied_at=?,media_json=?,
		sender_name=coalesce(nullif(?,''),sender_name),chat_name=coalesce(nullif(?,''),chat_name)
		WHERE bot_id=? AND trigger_message_id=? AND source=? AND chat_id=? AND status='running'`,
		m.Route, m.Status, m.Note, m.ReplyText, m.RepliedAt, string(media), m.SenderName, m.ChatName, m.BotID, m.TriggerMessageID, m.Source, m.ChatID)
	if err != nil {
		return err
	}
	if n, _ := result.RowsAffected(); n > 0 {
		s.Publish("message_updated", m.TriggerMessageID)
	}
	return nil
}

// 合并只改变审查展示和处理批次，各原始消息的去重键仍然有效。
func (s *Store) MergeBotReceipts(botID, anchor, text, payload string, ids []string) error {
	if len(ids) < 2 {
		return nil
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.Exec(`UPDATE intent_events SET trigger_text=? WHERE bot_id=? AND source='bot' AND trigger_message_id=? AND status='running'`, text, botID, anchor); err != nil {
		return err
	}
	for _, id := range ids {
		if id == anchor {
			continue
		}
		var replayable bool
		if err = tx.QueryRow(`DELETE FROM session_inbound_queue WHERE bot_id=? AND message_id=? RETURNING payload<>''`, botID, id).Scan(&replayable); err != nil {
			return err
		}
		if !replayable {
			payload = ""
		}
		if _, err = tx.Exec(`DELETE FROM intent_events WHERE bot_id=? AND trigger_message_id=? AND source='bot' AND status='running'`, botID, id); err != nil {
			return err
		}
	}
	// 只能整批恢复。任一成员不允许重放时，不单独重放最后一句。
	if _, err = tx.Exec(`UPDATE session_inbound_queue SET payload=? WHERE bot_id=? AND message_id=? AND payload<>''`, payload, botID, anchor); err != nil {
		return err
	}
	return tx.Commit()
}

// 审批中的首次写入尚无机器人会话。列表和执行器使用同一编号，已有话题始终复用原编号。
const writeWorkPrefix = "W-"

func WriteWorkID(approvalID string) string { return writeWorkPrefix + approvalID }

const turnWorkID = `CASE WHEN route='write' AND work_id='' AND approval_id<>'' THEN '` + writeWorkPrefix + `'||approval_id
	WHEN route IN ('read','write') THEN work_id ELSE '' END`

const approvalStatus = `CASE WHEN status='pending' AND expires_at>0 AND expires_at<=unixepoch('now')
	THEN 'expired' ELSE status END`

// 审查按来源合并，审批只更新原草稿。排查依据、未发送的草稿和个人历史都不作为回复正文。
const botReview = `SELECT record_id,created_at,bot_id,chat_id,chat_name,chat_type,sender_name,is_owner,
	trigger_message_id,trigger_text,route,status,
	reply_text,reaction,note,model_label,` + turnWorkID + ` AS work_id,
	backend,approval_id,duration_ms,replied_at,
	media_json,'bot' AS source,'' AS mode FROM conversation_turns`

const allReview = botReview + `
	UNION ALL SELECT record_id,created_at,bot_id,chat_id,chat_name,chat_type,sender_name,is_owner,
	trigger_message_id,trigger_text,route,status,reply_text,'',note,'','','local','',0,replied_at,media_json,source,'' FROM intent_events e
	WHERE (e.source='bot' AND NOT EXISTS (SELECT 1 FROM conversation_turns t WHERE t.trigger_message_id=e.trigger_message_id AND t.bot_id=e.bot_id AND t.chat_id=e.chat_id))
	   OR (e.source='personal' AND NOT EXISTS (SELECT 1 FROM personal_drafts d WHERE d.bot_id=e.bot_id AND d.trigger_message_id=e.trigger_message_id AND d.source_ms>0 AND d.chat_id IN (e.chat_id,'dt:'||e.chat_id)))
	UNION ALL SELECT draft_id,source_ms/1000.0,bot_id,chat_id,chat_name,chat_type,sender_name,0,
	trigger_message_id,trigger_text,route_kind,
	CASE WHEN status='sent' THEN 'done'
	     WHEN status='ignored' THEN 'silent'
	     WHEN status IN ('pending','approval_needed') THEN 'pending_reply'
	     WHEN status='awaiting_write' THEN 'pending_approval'
	     WHEN status IN ('queued','routing','working','writing','processing','sending') THEN 'running'
	     WHEN status='superseded' AND error_text='本人已回复' THEN 'owner_replied'
	     WHEN status='silent' AND draft_text<>'' AND (write_id<>'' OR todo_id<>'') THEN 'done'
	     WHEN status='silent' AND write_id<>'' THEN 'cancelled'
	     ELSE status END,
	CASE WHEN status='sent' THEN sent_text ELSE '' END,'',
	CASE WHEN status='failed' AND write_id<>'' AND draft_text<>'' THEN '写入已完成，但回复未送达，请勿重复执行'
	     WHEN status='failed' AND error_text LIKE '服务中断%' THEN '服务中断，操作结果待核实，请勿重复执行'
	     WHEN status='failed' AND draft_text<>'' THEN '回复发送失败'
	     WHEN status='failed' AND route_kind='' AND analysis_summary<>'' THEN analysis_summary
	     WHEN status='failed' AND route_kind='read' THEN '只读调查未完成，暂时无法核实'
	     WHEN status='failed' THEN '托管处理失败，请在审批中心查看详情'
	     WHEN status='superseded' THEN coalesce(nullif(error_text,''),'原会话已更新')
	     WHEN status IN ('silent','ignored') AND draft_text<>'' AND write_id<>'' THEN '写入已完成，本人选择不代发结果'
	     WHEN status IN ('silent','ignored') AND draft_text<>'' AND todo_id<>'' THEN '已收入跟进，本人选择不代发'
	     WHEN status IN ('silent','ignored') AND draft_text<>'' THEN '人工判断 · 草稿审核 · 本人选择不发送这条草稿'
	     WHEN status='silent' AND write_id<>'' THEN '写入已终止'
	     WHEN status='silent' THEN analysis_summary
	     WHEN status='ignored' THEN '判断无需回复，未生成草稿'
	     WHEN status IN ('pending','approval_needed') AND is_external=1 THEN '外部或归属未确认的会话，等待本人手动回复'
	     WHEN status IN ('pending','approval_needed') AND write_id<>'' THEN '写入已完成，等待本人确认代发结果'
	     WHEN status IN ('pending','approval_needed') AND todo_id<>'' THEN '已收入跟进，等待本人确认代发回复'
	     WHEN status IN ('pending','approval_needed') THEN '等待本人确认代发回复'
	     WHEN status='sent' AND write_id<>'' THEN '写入已完成并已发送结果'
	     WHEN status='sent' THEN '已发送回复'
	     WHEN json_valid(plan_json) THEN coalesce(json_extract(plan_json,'$.Decision.Reason'),'')
	     ELSE '' END,
	model_label,work_id,'local',write_id,0,CASE WHEN status='sent' THEN updated_at ELSE 0 END,'[]','personal',mode
	FROM personal_drafts d WHERE source_ms>0`

var reviewStatuses = []string{"running", "pending", "handled", "silent", "terminated", "failed"}
var workStatuses = []string{"pending_approval", "running", "done", "terminated", "failed"}

func newStatusCounts(statuses []string) map[string]int {
	counts := make(map[string]int, len(statuses))
	for _, k := range statuses {
		counts[k] = 0
	}
	return counts
}

func ValidReviewStatus(status string) bool {
	return status == "" || slices.Contains(reviewStatuses, status)
}

// 审查与监控共享处置结果，工作历史展示本轮实际执行状态。
const reviewOutcome = `CASE
	WHEN r.status='failed' THEN 'failed'
	WHEN r.status='pending_approval' AND a.status IN ('expired','cancelled','rejected','ignored') THEN 'terminated'
	WHEN r.status='pending_approval' AND a.status='approved' THEN 'running'
	WHEN r.status IN ('pending_approval','pending_reply') THEN 'pending'
	WHEN r.status='running' THEN 'running'
	WHEN r.status='silent' THEN 'silent'
	WHEN r.status IN ('done','todo','taken_over','owner_replied') OR (r.status='blocked' AND r.replied_at>0) THEN 'handled'
	WHEN r.status IN ('superseded','cancelled','blocked') THEN 'terminated'
	ELSE 'failed' END`

// 详情和关键词检索使用同一份说明，避免审批结束后仍能搜到旧的待审批提示。
const reviewNote = `CASE
	WHEN r.status IN ('pending_approval','cancelled') AND a.status='ignored' THEN '本人已忽略写入申请，未执行，也未通知发起人'
	WHEN r.status IN ('pending_approval','cancelled') AND a.status='rejected' THEN '本人拒绝执行，本次未写入'
	WHEN r.status IN ('pending_approval','cancelled') AND a.status='expired' THEN '审批已过期，本次未写入'
	WHEN r.status='pending_approval' AND a.status='cancelled' THEN '写入申请已取消'
	WHEN r.status='pending_approval' AND a.status='approved' THEN '写入审批已通过，等待执行'
	WHEN r.status='pending_approval' THEN '等待本人批准写入操作'
	WHEN r.status='cancelled' AND r.note='' THEN '本轮操作已终止'
	WHEN r.status='taken_over' THEN '已转交 Orca 接管'
	WHEN r.status='owner_replied' THEN '本人已回复，无需代发'
	WHEN r.status='todo' THEN '已收入跟进'
	WHEN r.status='done' AND r.source='bot' AND r.replied_at>0 THEN '已完成并回复 · '||r.note
	ELSE r.note END`

func reviewCTE(workHistory bool) string {
	source, outcome, note := allReview, reviewOutcome, reviewNote
	if workHistory {
		source, note = botReview+` WHERE route IN ('read','write') UNION ALL `+personalWorkHistory, "r.note"
		outcome = `CASE WHEN r.status='pending_approval' AND a.status IN ('expired','rejected','cancelled','ignored') THEN 'cancelled'
			WHEN r.status='pending_approval' AND a.status='approved' THEN 'running' ELSE r.status END`
	}
	return `WITH records AS (` + source + `), reviews AS (
		SELECT r.*, coalesce(a.status,'') AS approval_state,coalesce(a.decided_at,0) AS decided_at,
		coalesce(a.expires_at,0) AS approval_expires, coalesce(a.scope,'') AS approval_scope,
		CASE WHEN a.decided_by='console' THEN '控制台' WHEN a.decided_by<>'' THEN '本人' ELSE '' END AS approval_actor,` + outcome + ` AS outcome, ` + note + ` AS detail
		FROM records r LEFT JOIN (
			SELECT action_id,bot_id,decided_at,expires_at,decided_by,` + approvalStatus + ` AS status,
				CASE WHEN json_valid(payload_json) THEN coalesce(nullif(json_extract(payload_json,'$.target'),''),summary) ELSE summary END AS scope FROM approvals
		) a ON a.action_id=r.approval_id AND a.bot_id=r.bot_id
	), review AS (
	 SELECT *, CASE WHEN chat_id LIKE 'dt:%' THEN substr(chat_id,4) ELSE chat_id END AS chat_key,
	 COALESCE(NULLIF(trigger_message_id,''),record_id) AS message_key FROM reviews
	) `
}

// 同一原消息按身份独立保存。待处理的入口优先展示，按来源筛选时仍能查看另一入口的结果。
const reviewPriority = `CASE outcome WHEN 'pending' THEN 1 WHEN 'running' THEN 2 WHEN 'failed' THEN 3 WHEN 'handled' THEN 4 WHEN 'terminated' THEN 5 ELSE 6 END, source ASC,record_id DESC`
const reviewGroup = "bot_id,chat_key,message_key"

func (s *Store) countStatuses(counts map[string]int, query string, args []any) error {
	rows, err := s.db.Query(query, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	counts["all"] = 0
	for rows.Next() {
		var status string
		var n int
		if err := rows.Scan(&status, &n); err != nil {
			return err
		}
		counts[status] = n
		counts["all"] += n
	}
	return rows.Err()
}

func (s *Store) Conversations(f ConversationFilter) (ConversationPage, error) {
	if f.Limit <= 0 {
		f.Limit = 80
	}
	out := ConversationPage{Items: []MessageRecord{}, Counts: map[string]int{}}
	cte := reviewCTE(f.WorkID != "")
	if f.WorkID == "" {
		out.Counts = newStatusCounts(reviewStatuses)
		cte += reviewDisplay + `, annotated AS (
		 SELECT *,json_group_array(json_object('source',source,'status',outcome,'route',route,'note',detail,
		  'work_id',work_id,'approval_id',approval_id,'approval_state',approval_state,'model',model_label,'delivered',replied_at,'reply',CASE WHEN replied_at>0 THEN reply_text ELSE '' END)) OVER (PARTITION BY ` + reviewGroup + `) receipts
		 FROM displayed
		) `
	} else {
		cte += `, displayed AS (SELECT *,'[]' receipts,trigger_text display_text,'' initial_text,0 is_card,0 card_updated_at,0 has_topic FROM review) `
	}
	where := " WHERE 1=1"
	var args []any
	if f.TopicRecordID != "" && f.WorkID == "" {
		where += ` AND EXISTS (SELECT 1 FROM displayed anchor WHERE anchor.record_id=? AND anchor.bot_id=t.bot_id
			AND anchor.chat_id=t.chat_id AND (anchor.topic_root=t.topic_root OR (anchor.thread_id<>'' AND anchor.thread_id=t.thread_id)))`
		args = append(args, f.TopicRecordID)
	}
	for _, p := range []struct{ key, value string }{{"source", f.Source}, {"bot_id", f.BotID}, {"work_id", f.WorkID}, {"chat_type", f.ChatType}, {"route", f.Route}} {
		if p.value != "" || (p.key == "bot_id" && f.ChatID != "") {
			where += " AND t." + p.key + "=?"
			args = append(args, p.value)
		}
	}
	if f.ChatID != "" {
		chat := strings.TrimPrefix(f.ChatID, "dt:")
		where += " AND t.chat_id IN (?,?)"
		args = append(args, chat, "dt:"+chat)
	}
	if f.Window != "" {
		where += " AND t.created_at>=?"
		args = append(args, monitorSince(time.Now(), f.Window).Unix())
	}
	if f.Query != "" {
		where += " AND instr(lower(t.sender_name||' '||t.chat_name||' '||t.display_text||' '||t.initial_text||' '||t.reply_text||' '||t.work_id||' '||t.approval_id||' '||t.record_id||' '||t.detail),?)>0"
		args = append(args, strings.ToLower(f.Query))
	}
	if f.WorkID == "" {
		cte += `, matched AS (SELECT *,row_number() OVER(PARTITION BY ` + reviewGroup + ` ORDER BY ` + reviewPriority + `) AS pick FROM annotated t` + where + `) `
		where = " WHERE t.pick=1"
	} else {
		cte += ", matched AS (SELECT * FROM displayed) "
	}
	if err := s.countStatuses(out.Counts, cte+"SELECT t.outcome,count(*) FROM matched t"+where+" GROUP BY 1", args); err != nil {
		return out, err
	}
	if f.Status != "" {
		where += " AND t.outcome=?"
		args = append(args, f.Status)
	}
	if f.Before != "" {
		where += " AND (t.created_at,t.record_id)<(SELECT created_at,record_id FROM review WHERE record_id=?)"
		args = append(args, f.Before)
	}
	result := "''"
	if f.WorkID != "" {
		result = `CASE WHEN t.source='bot' THEN coalesce((SELECT work_result FROM conversation_turns w WHERE w.record_id=t.record_id AND w.work_id=t.work_id AND w.bot_id=t.bot_id AND w.in_context=1),'')
        ELSE coalesce((SELECT analysis_summary FROM personal_drafts d WHERE d.work_id=t.work_id AND d.bot_id=t.bot_id AND d.draft_id=t.record_id),'') END`
	}
	rows, err := s.db.Query(cte+`SELECT t.record_id,t.created_at,t.bot_id,t.chat_id,t.chat_name,t.chat_type,t.sender_name,t.is_owner,
	t.trigger_message_id,t.display_text,t.initial_text,t.route,t.outcome,t.reply_text,t.reaction,t.detail,t.model_label,t.work_id,t.backend,t.approval_id,t.duration_ms,t.replied_at,
	t.approval_state,t.decided_at,t.approval_expires,t.approval_scope,t.approval_actor,t.media_json,t.source,t.is_card,t.card_updated_at,t.has_topic,
	EXISTS(SELECT 1 FROM work_sessions w WHERE w.work_id=t.work_id AND w.bot_id=t.bot_id AND w.status!='closed')
	,t.receipts,`+result+` FROM matched t`+where+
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
		var media, receipts string
		if err = rows.Scan(&m.RecordID, &m.CreatedAt, &m.BotID, &m.ChatID, &m.ChatName, &m.ChatType, &m.SenderName, &m.IsOwner, &m.TriggerMessageID, &m.TriggerText, &m.InitialText, &m.Route, &m.Status, &m.ReplyText, &m.Reaction, &m.Note, &m.ModelLabel, &m.WorkID, &m.Backend, &m.ApprovalID, &m.DurationMs, &m.RepliedAt, &m.ApprovalState, &m.DecidedAt, &m.ApprovalExpires, &m.ApprovalScope, &m.ApprovalActor, &media, &m.Source, &m.IsCard, &m.CardUpdatedAt, &m.HasTopic, &m.WorkOpen, &receipts, &m.WorkResult); err != nil {
			return out, err
		}
		if f.WorkID == "" {
			m.Receipts = json.RawMessage(receipts)
		}
		if err := json.Unmarshal([]byte(media), &m.Media); err != nil {
			return out, err
		}
		for i := range m.Media {
			m.Media[i].Path = ""
		}
		out.Items = append(out.Items, m)
	}
	if f.WorkID != "" {
		slices.Reverse(out.Items)
	}
	return out, rows.Err()
}

type WorkSummary struct {
	SenderName      string  `json:"sender_name"`
	PendingID       string  `json:"pending_id,omitempty"`
	ReplyDraftID    string  `json:"reply_draft_id,omitempty"`
	Provisional     bool    `json:"provisional,omitempty"`
	Platform        string  `json:"platform,omitempty"`
	Source          string  `json:"source"`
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
	Closed          bool    `json:"closed"`
	UpdatedAt       float64 `json:"updated_at"`
	Turns           int     `json:"turns"`
}
type WorkPage struct {
	Items  []WorkSummary  `json:"items"`
	Counts map[string]int `json:"counts"`
	Next   string         `json:"next_cursor"`
}

func ValidWorkStatus(status string) bool {
	return status == "" || slices.Contains(workStatuses, status)
}

// 事项筛选与监控使用相同状态。关闭话题优先于残留的接管标记，历史轮次保留原始执行结果。
const workStatus = `CASE
	WHEN status IN ('closed','cancelled') THEN 'terminated'
	WHEN status='pending_approval' THEN 'pending_approval'
	WHEN ` + workTakenOver + ` OR status='running' THEN 'running'
	WHEN status='done' THEN 'done'
	ELSE 'failed' END`

// 托管每次独立执行一轮。工作完成与回复送达分开，不将托管内容混入机器人的续聊或接管上下文。
const personalWorkFilter = `source_ms>0 AND work_id<>'' AND route_kind IN ('read','write')`

const personalWorkRows = `(SELECT d.*,a.decision FROM personal_drafts d LEFT JOIN
	(SELECT action_id,bot_id,` + approvalStatus + ` AS decision FROM approvals WHERE action_type='personal_write') a
	ON a.action_id=d.write_id AND a.bot_id=d.bot_id WHERE ` + personalWorkFilter + `)`

const personalWorkStatus = `CASE
	WHEN status='awaiting_write' AND decision='pending' THEN 'pending_approval'
	WHEN status='awaiting_write' AND decision='approved' THEN 'running'
	WHEN status='awaiting_write' THEN 'terminated'
	WHEN draft_text<>'' OR status='sent' THEN 'done'
	WHEN status IN ('working','writing','queued','routing') THEN 'running'
	WHEN status IN ('superseded','cancelled','silent','ignored') THEN 'terminated'
	ELSE 'failed' END`

const personalWorkSummary = `CASE
	WHEN decision='ignored' THEN '写入申请已忽略，未执行'
	WHEN decision='rejected' THEN '写入申请已拒绝，未执行'
	WHEN decision='expired' THEN '写入审批已过期，未执行'
	WHEN decision='cancelled' THEN '写入申请已取消，未执行'
	WHEN status='awaiting_write' AND decision='pending' THEN '等待本人批准，尚未写入'
	WHEN status IN ('awaiting_write','queued','routing') AND decision='approved' THEN '已批准，等待执行'
	WHEN status='sent' THEN '已完成并代发回复'
	WHEN status='todo' THEN '已完成，已收入跟进'
	WHEN status='sending' THEN '已完成，正在代发回复'
	WHEN status='processing' THEN '已完成，正在收入跟进'
	WHEN status='superseded' AND error_text='本人已回复' THEN '本人已回复，停止代发'
	WHEN status='superseded' THEN '原请求已被新消息替代'
	WHEN draft_text<>'' AND status IN ('silent','ignored') THEN '已完成，已选择不发送草稿'
	WHEN draft_text<>'' AND status='failed' AND error_text LIKE '服务中断%' THEN '已完成，回复送达情况待核实'
	WHEN draft_text<>'' AND status='failed' THEN '已完成，回复未送达'
	WHEN draft_text<>'' THEN '已完成，等待确认回复'
	WHEN status='failed' THEN '执行异常，请查看对话审查'
	WHEN status IN ('cancelled','silent','ignored') THEN '执行已终止'
	ELSE '正在执行' END`

// 只展示原始请求与实际代发的正文，未发送的草稿和内部依据仍只在审批中心可见。
const personalWorkHistory = `SELECT draft_id,source_ms/1000.0,bot_id,chat_id,chat_name,chat_type,sender_name,0,
	trigger_message_id,trigger_text,route_kind,` + personalWorkStatus + `,
	CASE WHEN status='sent' THEN sent_text ELSE '' END,'','',model_label,work_id,'local',write_id,0,
	CASE WHEN status='sent' THEN updated_at ELSE 0 END,'[]','personal',mode
	FROM ` + personalWorkRows

// 列表、分页、筛选统计与监控使用同一组事项及执行状态。
// 一项多次申请时优先定位未决审批。已执行的轮次由工作会话提供，不重复展示。
const workList = `WITH requests AS (
	SELECT t.bot_id,t.chat_id,t.chat_name,t.chat_type,t.sender_name,t.approval_id,t.work_id='' AS unbound,
		coalesce(nullif(t.work_id,''),'` + writeWorkPrefix + `'||t.approval_id) AS work_id,
		a.summary AS title, a.decision,
		CASE WHEN t.status='cancelled' OR a.decision IN ('rejected','expired','cancelled','ignored') THEN 'terminated'
			WHEN t.status='failed' THEN 'failed'
			WHEN a.decision='pending' THEN 'pending_approval' ELSE 'running' END AS state,
		max(t.created_at,a.created_at,coalesce(a.decided_at,0),CASE WHEN a.decision='expired' THEN a.expires_at ELSE 0 END) AS stamp
	FROM conversation_turns t JOIN
		(SELECT *,` + approvalStatus + ` AS decision FROM approvals WHERE action_type='work_write') a
	ON a.bot_id=t.bot_id AND a.action_id=t.approval_id
	WHERE t.route='write' AND (t.status IN ('pending_approval','cancelled') OR (t.status='failed' AND t.work_id=''))
), ranked AS (
	SELECT *,row_number() OVER(PARTITION BY bot_id,work_id ORDER BY state='pending_approval' DESC,stamp DESC,approval_id DESC) AS rn
	FROM requests
), sessions AS (
	SELECT *,` + workStatus + ` AS state,` + workTakenOver + ` AS managed FROM work_sessions WHERE access IN ('read','write')
), works AS (
	SELECT s.work_id,s.bot_id,s.title,s.summary,s.source_chat_name,s.source_chat_id,s.visibility_scope,
		coalesce(r.state,s.state) AS state,CASE WHEN r.work_id IS NULL THEN s.access ELSE 'write' END AS access,
		s.engine,s.raw_context_json,s.managed,s.status='closed' AS closed,
		max(s.updated_at,coalesce(r.stamp,0)) AS updated_at,'bot' AS source,
		coalesce((SELECT t.sender_name FROM conversation_turns t WHERE t.work_id=s.work_id AND t.bot_id=s.bot_id
			AND t.route IN ('read','write') ORDER BY t.created_at DESC,t.record_id DESC LIMIT 1),'') AS sender_name,
		CASE WHEN r.state='pending_approval' THEN r.approval_id ELSE '' END AS pending_id,'' AS draft_id,coalesce(r.unbound,0) AS provisional
	FROM sessions s LEFT JOIN ranked r ON r.rn=1 AND r.work_id=s.work_id AND r.bot_id=s.bot_id
		AND s.status!='closed' AND (r.unbound OR r.state='pending_approval' OR r.stamp>=s.updated_at)
	UNION ALL
	SELECT r.work_id,r.bot_id,r.title,'',r.chat_name,r.chat_id,
		CASE WHEN r.chat_type='p2p' THEN 'owner_only' ELSE 'work_internal' END,
		r.state,'write','','{}',0,0,r.stamp,'bot',r.sender_name,
		CASE WHEN r.state='pending_approval' THEN r.approval_id ELSE '' END,'',1
	FROM ranked r WHERE rn=1 AND NOT EXISTS (SELECT 1 FROM work_sessions s WHERE s.work_id=r.work_id)
	UNION ALL
	SELECT work_id,bot_id,coalesce(nullif(topic_title,''),substr(trigger_text,1,60)),` + personalWorkSummary + `,
		CASE WHEN chat_type='p2p' THEN coalesce(nullif(sender_name,''),'私聊对象') ELSE coalesce(nullif(chat_name,''),'群聊') END,
		chat_id,CASE WHEN chat_type='p2p' THEN 'owner_only' ELSE 'work_internal' END,
		` + personalWorkStatus + `,route_kind,session_engine,'{}',0,0,updated_at,'personal',sender_name,
		CASE WHEN status='awaiting_write' AND decision='pending' THEN write_id ELSE '' END,
		CASE WHEN status IN ('pending','approval_needed') AND draft_text<>'' THEN draft_id ELSE '' END,0
	FROM ` + personalWorkRows + `
) `

func (s *Store) WorkSummaries(f ConversationFilter) (WorkPage, error) {
	if f.Limit <= 0 {
		f.Limit = 80
	}
	out := WorkPage{Items: []WorkSummary{}, Counts: newStatusCounts(workStatuses)}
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
		where += " AND instr(lower(work_id||' '||title||' '||summary||' '||source_chat_name||' '||source_chat_id||' '||sender_name||' '||pending_id),?)>0"
		args = append(args, strings.ToLower(f.Query))
	}
	if err := s.countStatuses(out.Counts, workList+"SELECT state,count(*) FROM works"+where+" GROUP BY 1", args); err != nil {
		return out, err
	}
	if f.Status != "" {
		where += " AND state=?"
		args = append(args, f.Status)
	}
	if f.Before != "" {
		where += " AND (updated_at,work_id)<(SELECT updated_at,work_id FROM works WHERE work_id=?)"
		args = append(args, f.Before)
	}
	rows, err := s.db.Query(workList+`SELECT w.work_id,w.bot_id,w.title,w.summary,w.source_chat_name,w.source_chat_id,w.visibility_scope,w.state,w.access,
	coalesce(json_extract(w.raw_context_json,'$.session_override.engine'),w.engine),
	coalesce(json_extract(w.raw_context_json,'$.session_override.model'),''),
	w.managed,w.closed,w.updated_at,w.source,w.sender_name,w.pending_id,w.draft_id,w.provisional,
	CASE WHEN w.source='personal' OR w.provisional THEN 1 ELSE
		(SELECT count(*) FROM conversation_turns t WHERE t.bot_id=w.bot_id AND t.work_id=w.work_id AND t.route IN ('read','write')) END
	FROM works w`+where+" ORDER BY updated_at DESC,work_id DESC LIMIT ?", append(args, f.Limit+1)...)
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
		if err := rows.Scan(&w.WorkID, &w.BotID, &w.Title, &w.Summary, &w.SourceChatName, &w.SourceChatID, &w.VisibilityScope, &w.Status, &w.Access, &w.Engine, &w.Model, &w.TakenOver, &w.Closed, &w.UpdatedAt, &w.Source, &w.SenderName, &w.PendingID, &w.ReplyDraftID, &w.Provisional, &w.Turns); err != nil {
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
	if err := s.db.QueryRow(workList+"SELECT 1 FROM works WHERE bot_id=? AND work_id=?", botID, workID).Scan(&found); err != nil {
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
	row := s.db.QueryRow(`SELECT `+workItemCols+` FROM work_sessions WHERE bot_id=? AND source_chat_id=? AND work_id=(
	SELECT work_id FROM conversation_turns WHERE bot_id=? AND chat_id=? AND work_id!='' AND in_context=1 AND (trigger_message_id=? OR sent_message_id=?) ORDER BY created_at DESC LIMIT 1)`, botID, chatID, botID, chatID, mid, mid)
	item, err := scanWorkItem(row)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &item, nil
}

// HistoryResetMS 用于过滤重启后再次从平台读到的旧消息。
func (s *Store) HistoryResetMS(botID, chatID, thread string) (int64, error) {
	var ms int64
	err := s.db.QueryRow(`SELECT coalesce(max(reset_ms),0) FROM history_resets WHERE bot_id=? AND chat_id=? AND thread_key=?`, botID, chatID, thread).Scan(&ms)
	return ms, err
}

// ExcludeRecalledTurn 防止撤回消息在短期撤回标记过期后被本地历史补回。
func (s *Store) ExcludeRecalledTurn(botID, chatID, mid string) (workID string, err error) {
	// 与撤回同步查明进程和审批归属，避免旧上下文从仍存活的执行者中重新出现。
	var approval string
	err = s.db.QueryRow(`UPDATE conversation_turns SET in_context=0
		WHERE bot_id=? AND chat_id=? AND (trigger_message_id=? OR sent_message_id=?)
		RETURNING work_id,approval_id`, botID, chatID, mid, mid).Scan(&workID, &approval)
	if err == sql.ErrNoRows {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	if approval != "" {
		if _, ok, _ := s.DecideApproval(approval, "cancelled", "recall", "原消息已撤回", ""); ok {
			s.CancelPendingWrite(approval)
		}
	}
	return workID, nil
}

func (s *Store) TurnImage(botID, recordID string, index int) (string, error) {
	var path string
	table := "conversation_turns"
	if strings.HasPrefix(recordID, "I-") {
		table = "intent_events"
	}
	err := s.db.QueryRow(`SELECT json_extract(m.value,'$.path') FROM `+table+` t,json_each(t.media_json) m
	WHERE t.bot_id=? AND t.record_id=? AND m.key=? AND json_extract(m.value,'$.image')=1`, botID, recordID, index).Scan(&path)
	return path, err
}

func (s *Store) MarkQueued(bot, mid, note string) error {
	_, e := s.db.Exec(`UPDATE intent_events SET note=? WHERE bot_id=? AND trigger_message_id=? AND source='bot' AND status='running'`, note, bot, mid)
	if e == nil {
		s.Publish("message_updated", mid)
	}
	return e
}
