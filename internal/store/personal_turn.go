package store

import (
	"database/sql"
	"errors"
	"fmt"
)

// 同一批消息的去重记录与队列一起提交，轮询不等待调查完成。
func (s *Store) EnqueuePersonal(d PersonalDraft, ids []string) (bool, error) {
	tx, err := s.db.Begin()
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	now := nowFloat()
	for _, id := range ids {
		res, err := tx.Exec(`INSERT OR IGNORE INTO personal_seen_messages(message_id,chat_id,chat_type,created_at) VALUES(?,?,?,?)`, id, d.ChatID, d.ChatType, now)
		if err != nil {
			return false, err
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return false, nil
		}
	}
	var newer int
	if err := tx.QueryRow(`SELECT EXISTS(SELECT 1 FROM personal_drafts WHERE chat_id=? AND topic_key=? AND source_ms>?)`, d.ChatID, d.TopicKey, d.SourceMS).Scan(&newer); err != nil {
		return false, err
	}
	if newer != 0 {
		return false, tx.Commit()
	}
	id := newShortID("D")
	_, err = tx.Exec(`INSERT INTO personal_drafts(draft_id,chat_id,chat_type,chat_name,sender_open_id,sender_name,
		trigger_message_id,reply_target_message_id,trigger_text,context_preview,bot_id,bot_name,status,mode,
		chat_app_link,is_external,created_at,updated_at,plan_json,topic_key,source_ms)
		VALUES(?,?,?,?,?,?,?,?,?,?,?,?,'queued',?,?,?,?,?,?,?,?)`, id, d.ChatID, d.ChatType, d.ChatName, d.SenderOpenID, d.SenderName, d.TriggerMessageID,
		d.ReplyTargetMessageID, d.TriggerText, d.ContextPreview, d.BotID, d.BotName, d.Mode, d.ChatAppLink, b2i(d.IsExternal), now, now, d.PlanJSON, d.TopicKey, d.SourceMS)
	if err != nil {
		return false, err
	}
	if err = closeEarlier(tx, d.ChatID, d.TopicKey, d.SourceMS, id, "已有新消息"); err != nil {
		return false, err
	}
	return true, tx.Commit()
}

func closeEarlier(tx *sql.Tx, chat, topic string, ms int64, next, reason string) error {
	now := nowFloat()
	_, err := tx.Exec(`UPDATE personal_drafts SET status='superseded',superseded_by=?,error_text=?,updated_at=?,decided_at=?
		WHERE chat_id=? AND topic_key=? AND draft_id<>? AND COALESCE(NULLIF(source_ms,0),created_at*1000)<? AND status IN ('queued','routing','working','writing','awaiting_write','pending','approval_needed')`,
		next, reason, now, now, chat, topic, next, ms)
	if err != nil {
		return err
	}
	_, err = tx.Exec(`UPDATE approvals SET status='cancelled',decided_at=? WHERE status='pending' AND action_type='personal_write'
		AND action_id IN (SELECT write_id FROM personal_drafts WHERE chat_id=? AND topic_key=? AND status='superseded')`, now, chat, topic)
	return err
}

func (s *Store) OwnerReplied(chat, topic string, ms int64) {
	if ms <= 0 {
		return
	}
	tx, err := s.db.Begin()
	if err != nil {
		return
	}
	defer tx.Rollback()
	if closeEarlier(tx, chat, topic, ms, "", "本人已回复") == nil {
		_ = tx.Commit()
	}
}

// 重启只恢复未执行的请求与可重入的查询。写入和代发结果不明时禁止重放。
func (s *Store) RecoverPersonal() error {
	_, err := s.db.Exec(`UPDATE personal_drafts SET status=CASE WHEN status IN ('sending','writing','processing') THEN 'failed' ELSE 'queued' END,
		error_text=CASE WHEN status IN ('sending','writing','processing') THEN '服务中断，操作结果待核实' ELSE '' END
		WHERE status IN ('routing','working','writing','sending','processing')`)
	return err
}

func (s *Store) NextPersonal() (*PersonalDraft, error) {
	var id string
	err := s.db.QueryRow(`UPDATE personal_drafts SET status='routing',updated_at=? WHERE draft_id=(
		SELECT draft_id FROM personal_drafts WHERE status='queued' ORDER BY created_at LIMIT 1) RETURNING draft_id`, nowFloat()).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return s.GetPersonalDraft(id)
}

func (s *Store) AdvancePersonal(d *PersonalDraft, status string) error {
	now := nowFloat()
	res, err := s.db.Exec(`UPDATE personal_drafts SET status=?,route_kind=?,topic_title=?,analysis_summary=?,draft_text=?,error_text=?,
		todo_id=?,write_id=?,plan_json=?,updated_at=?,mode=? WHERE draft_id=? AND status=?`, status, d.RouteKind, d.TopicTitle, d.AnalysisSummary, d.DraftText, d.ErrorText,
		d.TodoID, d.WriteID, d.PlanJSON, now, d.Mode, d.DraftID, d.Status)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return fmt.Errorf("草稿已失效")
	}
	d.Status = status
	s.Publish("personal_draft_updated", map[string]any{"draft_id": d.DraftID, "status": status})
	return nil
}

// 业务审批与草稿同一事务关联，避免收到审批时原请求尚未进入等待状态。
func (s *Store) RequestPersonalWrite(d *PersonalDraft, a Approval) (Approval, error) {
	tx, err := s.db.Begin()
	if err != nil {
		return a, err
	}
	defer tx.Rollback()
	a, err = insertApproval(tx, a)
	if err != nil {
		return a, err
	}
	res, err := tx.Exec(`UPDATE personal_drafts SET status='awaiting_write',route_kind='write',write_id=?,topic_title=?,plan_json=?,todo_id=?,updated_at=?
		WHERE draft_id=? AND status='routing'`, a.ActionID, d.TopicTitle, d.PlanJSON, d.TodoID, nowFloat(), d.DraftID)
	if err != nil {
		return a, err
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return a, fmt.Errorf("原消息已失效")
	}
	if err = tx.Commit(); err == nil {
		s.Publish("approval_created", a)
	}
	return a, err
}

// 只恢复同一张审批单的原始计划。超时与拒绝只终止请求。
func (s *Store) ResumePersonalWrites() error {
	s.expireStaleApprovals()
	_, err := s.db.Exec(`UPDATE personal_drafts AS d SET status=CASE WHEN a.status='approved' THEN 'queued' ELSE 'ignored' END, updated_at=?
		FROM approvals AS a WHERE d.status='awaiting_write' AND d.write_id=a.action_id AND a.action_type='personal_write'
		AND d.bot_id=a.bot_id AND d.chat_id=a.chat_id AND d.trigger_message_id=a.trigger_message_id AND a.status!='pending'`, nowFloat())
	return err
}

func (s *Store) OwnerRepliedToMessage(chat, root, parent string, ms int64) {
	if ms <= 0 {
		return
	}
	rows, err := s.db.Query(`SELECT DISTINCT topic_key FROM personal_drafts WHERE chat_id=? AND COALESCE(NULLIF(source_ms,0),created_at*1000)<?
		AND (trigger_message_id=? OR trigger_message_id=? OR substr(topic_key,1,instr(topic_key,'|')-1)='thread:'||?)
		AND status IN ('queued','routing','working','writing','awaiting_write','pending','approval_needed')`, chat, ms, root, parent, root)
	if err != nil {
		return
	}
	var keys []string
	for rows.Next() {
		var key string
		if rows.Scan(&key) == nil {
			keys = append(keys, key)
		}
	}
	rows.Close()
	for _, key := range keys {
		s.OwnerReplied(chat, key, ms)
	}
}

func (s *Store) RecallPersonal(chat, mid string) {
	_, _ = s.db.Exec(`UPDATE personal_drafts SET status='superseded',updated_at=?,error_text='原消息已撤回' WHERE chat_id=? AND trigger_message_id=? AND status IN ('queued','routing','working','writing','awaiting_write','pending','approval_needed')`, nowFloat(), chat, mid)
	_, _ = s.db.Exec(`UPDATE approvals SET status='cancelled',decided_at=? WHERE chat_id=? AND trigger_message_id=? AND status='pending'`, nowFloat(), chat, mid)
}
