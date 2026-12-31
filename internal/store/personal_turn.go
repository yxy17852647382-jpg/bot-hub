package store

import (
	"database/sql"
	"errors"
	"fmt"
	"strings"
)

// 入队前结束的消息只更新接收记录，不生成草稿。
func (s *Store) FinishPersonalReceipt(botID, chat, kind string, ids []string, status, reason string) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, id := range ids {
		_, err = tx.Exec(`INSERT OR IGNORE INTO personal_seen_messages(message_id,chat_id,chat_type,created_at) VALUES(?,?,?,?)`, id, chat, kind, nowFloat())
		if err != nil {
			return err
		}
		mid := personalMessageID(chat, id)
		_, err = tx.Exec(`UPDATE intent_events SET status=?,note=? WHERE source='personal' AND bot_id=? AND trigger_message_id=? AND chat_id=? AND status='running'`, status, reason, botID, mid, strings.TrimPrefix(chat, "dt:"))
		if err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	s.Publish("message_updated", nil)
	return nil
}

func personalMessageID(chat, id string) string {
	if strings.HasPrefix(chat, "dt:") {
		return strings.TrimPrefix(id, "dt:")
	}
	return id
}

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
	chat := strings.TrimPrefix(d.ChatID, "dt:")
	for _, id := range ids {
		id = personalMessageID(d.ChatID, id)
		// 只替换本入口自己的临时收件记录。
		if newer != 0 {
			_, err = tx.Exec(`UPDATE intent_events SET status='cancelled',note='同一会话已有更新的消息，旧请求已终止' WHERE source='personal' AND chat_id=? AND trigger_message_id=? AND status='running'`, chat, id)
		} else {
			_, err = tx.Exec(`DELETE FROM intent_events WHERE chat_id=? AND trigger_message_id=? AND source='personal' AND bot_id=?`, chat, id, d.BotID)
		}
		if err != nil {
			return false, err
		}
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

func (s *Store) ClosePersonalBefore(chat, topic string, ms int64, byOwner bool) {
	if ms <= 0 {
		return
	}
	tx, err := s.db.Begin()
	if err != nil {
		return
	}
	defer tx.Rollback()
	reason := "对方补充了新消息，原请求已被替代"
	if byOwner {
		reason = "本人已回复"
	}
	if closeEarlier(tx, chat, topic, ms, "", reason) == nil {
		_ = tx.Commit()
	}
}

func (s *Store) CloseInterruptedReceipts() error {
	// 启动时旧进程已经退出，未收到执行回执的任务不能报成功或自动重试。
	_, err := s.db.Exec(`
		UPDATE intent_events SET status='cancelled',note='服务已重启，本轮未继续处理' WHERE status='running' AND (source='personal' OR NOT EXISTS (SELECT 1 FROM session_inbound_queue q WHERE q.bot_id=intent_events.bot_id AND q.message_id=intent_events.trigger_message_id AND q.status IN ('queued','routing','waiting') AND q.payload!=''));
		UPDATE conversation_turns SET status='failed',note='服务中断，执行结果待核实，请勿重复执行'
		WHERE (status='running' AND group_request='') OR (status='pending_approval' AND approval_id IN
			(SELECT action_id FROM approvals WHERE status='approved' AND action_type='work_write'));
		UPDATE work_sessions SET status='failed',summary='服务中断，执行结果待核实'
		WHERE status='running' AND taken_over=0 AND NOT EXISTS (SELECT 1 FROM conversation_turns t WHERE t.work_id=work_sessions.work_id AND t.status='running' AND t.group_request<>'');`)
	return err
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
		SELECT q.draft_id FROM personal_drafts q WHERE q.status='queued'
		AND NOT EXISTS(SELECT 1 FROM personal_drafts a WHERE a.status IN ('routing','working','writing')
		    AND a.bot_id=q.bot_id AND a.chat_id=q.chat_id AND
            ((a.topic_key=q.topic_key AND a.sender_open_id=q.sender_open_id) OR
             (q.topic_key LIKE 'thread:%|%' AND a.topic_key LIKE 'thread:%|%' AND substr(a.topic_key,1,instr(a.topic_key,'|'))=substr(q.topic_key,1,instr(q.topic_key,'|')))))
		ORDER BY q.created_at LIMIT 1) RETURNING draft_id`, nowFloat()).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return s.GetPersonalDraft(id)
}

// 通过权限校验并拿到执行名额后才关联事项。恢复被中断的读取时沿用原编号。
func (s *Store) StartPersonalWork(d *PersonalDraft, engine, modelLabel string) error {
	id := d.WorkID
	if id == "" {
		id = newShortID("P")
	}
	res, err := s.db.Exec(`UPDATE personal_drafts SET work_id=?,session_engine=?,model_label=?,updated_at=?
		WHERE draft_id=? AND bot_id=? AND source_ms>0 AND is_external=0 AND work_id=?
		AND ((route_kind='read' AND status='working') OR (route_kind='write' AND status='writing' AND write_id<>''))`,
		id, engine, modelLabel, nowFloat(), d.DraftID, d.BotID, d.WorkID)
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil {
		return err
	} else if n != 1 {
		return fmt.Errorf("托管请求已失效，未开始执行")
	}
	d.WorkID = id
	s.Publish("work_item_updated", id)
	return nil
}

// 已发起正式写入审批即可展示，历史读取仍需有实际执行结果。只补编号，不恢复任务。
func (s *Store) linkPreviousPersonalWork() error {
	// 只迁移已入队的旧计划，原写入仍须匹配原单，不赋予任何自动发送资格。
	if _, err := s.db.Exec(`UPDATE personal_drafts SET plan_json=json_set(plan_json,'$.Decision.Action',
	CASE WHEN route_kind='casual' THEN 'daily' ELSE route_kind END)
	WHERE status IN ('queued','routing','working','awaiting_write','writing') AND route_kind IN ('read','write','casual')
	AND json_valid(plan_json) AND json_extract(plan_json,'$.Decision.Action') IS NULL
	AND json_extract(plan_json,'$.Decision.Route')=CASE WHEN route_kind='casual' THEN 'read' ELSE route_kind END`); err != nil {
		return err
	}
	_, err := s.db.Exec(`UPDATE personal_drafts AS d SET work_id='P-' || substr(draft_id,3)
		WHERE source_ms>0 AND work_id='' AND draft_id GLOB 'D-*' AND is_external=0
		AND mode!='todo' AND json_valid(plan_json)
		AND json_extract(plan_json,'$.Decision.Personal')=1 AND json_extract(plan_json,'$.Decision.Target')<>''
		AND json_extract(plan_json,'$.Decision.Action')=route_kind
		AND json_extract(plan_json,'$.Decision.Blocked')=''
		AND ((route_kind='read' AND draft_text<>'') OR (route_kind='write' AND EXISTS (
			SELECT 1 FROM approvals a WHERE a.action_id=d.write_id AND a.bot_id=d.bot_id
			AND a.trigger_message_id=d.trigger_message_id AND a.chat_id=d.chat_id
			AND a.action_type='personal_write')))`)
	return err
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
	a.WorkID = newShortID("P")
	a, err = insertApproval(tx, a)
	if err != nil {
		return a, err
	}
	res, err := tx.Exec(`UPDATE personal_drafts SET status='awaiting_write',route_kind='write',work_id=?,write_id=?,topic_title=?,plan_json=?,todo_id=?,updated_at=?
		WHERE draft_id=? AND status='routing'`, a.WorkID, a.ActionID, d.TopicTitle, d.PlanJSON, d.TodoID, nowFloat(), d.DraftID)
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
	_, err := s.db.Exec(`UPDATE personal_drafts AS d SET status=CASE WHEN a.status='approved' THEN 'queued' ELSE 'cancelled' END, updated_at=?
		FROM approvals AS a WHERE d.status='awaiting_write' AND d.write_id=a.action_id AND a.action_type='personal_write'
		AND d.bot_id=a.bot_id AND d.chat_id=a.chat_id AND d.trigger_message_id=a.trigger_message_id AND a.status!='pending'`, nowFloat())
	return err
}

func (s *Store) OwnerRepliedToMessage(chat, root, parent string, ms int64) {
	if ms <= 0 {
		return
	}
	if parent == "" {
		parent = root
	}
	if parent == "" {
		return
	}
	rows, err := s.db.Query(`SELECT DISTINCT topic_key FROM personal_drafts WHERE chat_id=? AND COALESCE(NULLIF(source_ms,0),created_at*1000)<?
		AND trigger_message_id=?
		AND status IN ('queued','routing','working','writing','awaiting_write','pending','approval_needed')`, chat, ms, parent)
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
		s.ClosePersonalBefore(chat, key, ms, true)
	}
}

func (s *Store) RecallPersonal(chat, mid string) {
	_, _ = s.db.Exec(`UPDATE intent_events SET status='cancelled',note='原消息已撤回',trigger_text='[消息已撤回]',media_json='[]' WHERE chat_id=? AND trigger_message_id=?`, chat, mid)
	_, _ = s.db.Exec(`UPDATE personal_drafts SET status='superseded',updated_at=?,error_text='原消息已撤回' WHERE chat_id=? AND trigger_message_id=? AND status IN ('queued','routing','working','writing','awaiting_write','pending','approval_needed')`, nowFloat(), chat, mid)
	_, _ = s.db.Exec(`UPDATE approvals SET status='cancelled',decided_at=? WHERE chat_id=? AND trigger_message_id=? AND status='pending'`, nowFloat(), chat, mid)
}

// 只补齐已确认属于同一会话和发送者的显示名，保留原消息和处置结果。
func (s *Store) FillPersonalSender(d PersonalDraft, name string) {
	if name == "" || name == d.SenderOpenID {
		return
	}
	_, _ = s.db.Exec(`UPDATE personal_drafts SET sender_name=? WHERE bot_id=? AND chat_id=? AND sender_open_id=?
		AND source_ms>0 AND (sender_name=sender_open_id OR sender_name='')`, name, d.BotID, d.ChatID, d.SenderOpenID)
}
