package session

import (
	"database/sql"
	"errors"
	"strings"
)

// 会话目录只供已鉴权的本机控制台使用，模型和外部消息必须通过 Scope 查询。
func (m *Manager) Directory() ([]Conversation, error) {
	rows, err := m.db.Query(selectBase + " ORDER BY active DESC, updated_at DESC LIMIT 300")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Conversation
	for rows.Next() {
		c, err := scanRow(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

func (m *Manager) ByID(id string) (*Conversation, error) {
	return scanOne(m.db.QueryRow(selectBase+" WHERE id=?", id))
}

// 只有显式另开过会话时才切断该身份在本地会话以外的旧背景。旧会话切回后只使用自己的历史。
func (m *Manager) HistoryFloor(scope Scope, id string) int64 {
	var floor float64
	err := m.db.QueryRow(`SELECT CASE WHEN COUNT(*)>1 THEN max(CASE WHEN id=? THEN created_at ELSE 0 END) ELSE 0 END
 FROM session_conversations WHERE source=? AND bot_id=? AND chat_id=? AND thread=? AND actor=?`, id, scope.Source, scope.BotID, scope.ChatID, scope.Thread, scope.Actor).Scan(&floor)
	if err != nil {
		return 0
	}
	return int64(floor * 1000)
}

// 平台回查中已经有本地轮次的消息交由会话记录统一提供，避免重复或跨会话回灌。
func (m *Manager) KnownIDs(s Scope, ids []string) ([]string, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	q := strings.TrimSuffix(strings.Repeat("?,", len(ids)), ",")
	args := []any{s.BotID, s.ChatID, s.Actor}
	for _, mid := range ids {
		args = append(args, mid)
	}
	for _, mid := range ids {
		args = append(args, mid)
	}
	rows, err := m.db.Query(`SELECT trigger_message_id,sent_message_id FROM conversation_turns WHERE bot_id=? AND chat_id=? AND sender_open_id=?
 AND (trigger_message_id IN (`+q+`) OR sent_message_id IN (`+q+`))`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var a, b string
		if err := rows.Scan(&a, &b); err != nil {
			return nil, err
		}
		out = append(out, a)
		if b != "" {
			out = append(out, b)
		}
	}
	return out, rows.Err()
}

func (m *Manager) RecallMessage(bot, chat, mid string) error {
	if mid == "" {
		return nil
	}
	tx, err := m.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	_, err = tx.Exec(`UPDATE session_history SET recalled=1,request='',reply='',decision='',delivered=0
 WHERE conversation_id IN (SELECT id FROM session_conversations WHERE bot_id=? AND chat_id=?)
 AND (message_id=? OR message_id IN (SELECT trigger_message_id FROM conversation_turns WHERE bot_id=? AND chat_id=? AND sent_message_id=?))`, bot, chat, mid, bot, chat, mid)
	if err != nil {
		return err
	}
	if _, err = tx.Exec(`UPDATE work_sessions SET summary='原消息已撤回，先复核已执行操作，勿重复写入',status='failed',updated_at=?
		WHERE bot_id=? AND source_chat_id=? AND status='done' AND work_id IN
		(SELECT work_id FROM conversation_turns WHERE bot_id=? AND chat_id=? AND route='write' AND completed_at>0 AND (trigger_message_id=? OR sent_message_id=?))`,
		nowSec(), bot, chat, bot, chat, mid, mid); err != nil {
		return err
	}
	if _, err = tx.Exec(`DELETE FROM session_memory_summary WHERE conversation_id IN
 (SELECT id FROM session_conversations WHERE bot_id=? AND chat_id=?)`, bot, chat); err != nil {
		return err
	}
	if _, err = tx.Exec(`DELETE FROM session_native_bindings WHERE conversation_id IN
 (SELECT id FROM session_conversations WHERE bot_id=? AND chat_id=?)`, bot, chat); err != nil {
		return err
	}
	return tx.Commit()
}

// 只在首次接管旧事项时导入仍可见的历史。启动不扫描全部聊天。
func (m *Manager) ImportWork(c *Conversation, work string) error {
	if c == nil || work == "" {
		return ErrNotFound
	}
	_, err := m.db.Exec(`INSERT OR IGNORE INTO session_history(conversation_id,message_id,work_id,request,reply,delivered,created_at)
 SELECT ?,trigger_message_id,work_id,trigger_text,reply_text,replied_at>0,created_at FROM conversation_turns
 WHERE work_id=? AND bot_id=? AND chat_id=? AND (sender_open_id=? OR (? AND thread_key=? AND replied_at>0)) AND in_context=1
 AND (completed_at>0 OR (status='done' AND replied_at>0)) ORDER BY created_at,record_id`,
		c.ID, work, c.Scope.BotID, c.Scope.ChatID, c.Scope.Actor, c.Scope.SharedTopic(), c.Scope.Thread)
	return err
}

// 切换、归档和回退均需核对同一会话内是否有正在执行的动作。
func (m *Manager) HasWork(id string) bool {
	var yes bool
	err := m.db.QueryRow(`SELECT EXISTS(SELECT 1 FROM session_inbound_queue WHERE conversation_id=? AND status IN ('running','writing','waiting','delivering','approval')) OR EXISTS(
 SELECT 1 FROM conversation_turns WHERE group_request<>'' AND status='running' AND json_extract(group_request,'$.ConversationID')=?)`, id, id).Scan(&yes)
	return yes || err != nil
}

func (m *Manager) Summary(scope Scope, id string) (string, error) {
	if _, err := m.checkConv(scope, id); err != nil {
		return "", err
	}
	var b string
	err := m.db.QueryRow("SELECT summary FROM session_memory_summary WHERE conversation_id=?", id).Scan(&b)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return b, err
}

// 参考 CC 的 lane 编号与 session_search。编号按本范围创建顺序固定，包含归档项，切换和排序不会改号。
const Numbered = `SELECT id,active,archived,title,work_id,updated_at,
 row_number() over (ORDER BY created_at,id) AS num FROM session_conversations
 WHERE source=? AND bot_id=? AND chat_id=? AND thread=? AND actor=?`

func (m *Manager) Pick(sc Scope, keyword string, archived bool, page int) ([]Conversation, error) {
	sc, err := sc.normalize()
	if err != nil {
		return nil, err
	}
	key := strings.ToLower(strings.TrimSpace(keyword))
	rows, err := m.db.Query(`WITH scoped AS (`+Numbered+`)
 SELECT c.id,c.num,c.title,c.active,c.archived,c.work_id,CASE WHEN ?='' THEN '' ELSE coalesce((
	SELECT h.request||char(10)||h.reply FROM session_history h WHERE h.conversation_id=c.id AND h.delivered=1 AND h.recalled=0
	AND instr(lower(h.request||char(10)||h.reply),?)>0 ORDER BY seq DESC LIMIT 1),'') END AS hit
 FROM scoped c WHERE (? OR c.archived=0) AND (?='' OR instr(lower(c.title),?)>0 OR instr(lower(c.id),?)>0 OR hit<>'')
 ORDER BY c.active DESC,c.updated_at DESC,c.num DESC LIMIT 11 OFFSET ?`, sc.Source, sc.BotID, sc.ChatID, sc.Thread, sc.Actor, key, key, archived, key, key, key, 10*(page-1))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var list []Conversation
	for rows.Next() {
		var c Conversation
		var hit string
		if err = rows.Scan(&c.ID, &c.Number, &c.Title, &c.Active, &c.Archived, &c.WorkID, &hit); err != nil {
			return nil, err
		}
		if hit != "" {
			c.Title += " · " + searchHistory(hit, key)
		}
		list = append(list, c)
	}
	return list, rows.Err()
}

func (m *Manager) ByNumber(scope Scope, n int) (*Conversation, error) {
	sc, e := scope.normalize()
	if e != nil {
		return nil, e
	}
	var id string
	if e = m.db.QueryRow(`WITH scoped AS (`+Numbered+`) SELECT id FROM scoped WHERE num=?`, sc.Source, sc.BotID, sc.ChatID, sc.Thread, sc.Actor, n).Scan(&id); e != nil {
		return nil, e
	}
	return m.Get(sc, id)
}

// 只更新新建时的占位名。保留用户命名，避免反复调用模型为会话取名。
func (m *Manager) NameFirstTurn(id, initial, title string) {
	if title == "" || initial == title || id == "" {
		return
	}
	_, _ = m.db.Exec(`UPDATE session_conversations SET title=? WHERE id=? AND archived=0 AND (title=? OR title='新会话')
 AND NOT EXISTS(SELECT 1 FROM session_history WHERE conversation_id=? AND delivered=1)`, title, id, initial, id)
}

type ModelChoice struct{ Engine, Model string }

func (m *Manager) Models(scope Scope, id string) (map[string]ModelChoice, error) {
	if _, err := m.checkConv(scope, id); err != nil {
		return nil, err
	}
	rows, err := m.db.Query("SELECT access,engine,model FROM session_models WHERE conversation_id=?", id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := map[string]ModelChoice{}
	for rows.Next() {
		var a string
		var x ModelChoice
		if err := rows.Scan(&a, &x.Engine, &x.Model); err != nil {
			return nil, err
		}
		result[a] = x
	}
	return result, rows.Err()
}

func (m *Manager) SetModel(scope Scope, id, access string, x ModelChoice) error {
	c, err := m.checkConv(scope, id)
	if err != nil || !c.Active || (access != "read" && access != "write") {
		return ErrMemoryForbidden
	}
	if x.Model == "" {
		_, err = m.db.Exec("DELETE FROM session_models WHERE conversation_id=? AND access=?", id, access)
	} else {
		_, err = m.db.Exec("INSERT OR REPLACE INTO session_models(conversation_id,access,engine,model) VALUES (?,?,?,?)", id, access, x.Engine, x.Model)
	}
	return err
}
