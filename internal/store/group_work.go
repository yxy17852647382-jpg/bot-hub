package store

import (
	"database/sql"
	"encoding/json"
	"fmt"

	"github.com/agent-bridge/bot-hub/internal/im"
)

// 协作是原工作轮的一部分。仅保存回帖定位和汇总所需资料，复用原轮的状态与交付事务。
type GroupWork struct {
	Record                                                             MessageRecord `json:"-"`
	ConversationID, AppID, OwnerID, Role, RootID, ThreadID, DispatchID string
	Deadline, Due                                                      int64
	Tasks                                                              []im.Assignment
	Replies                                                            []GroupReply
	Own                                                                string
}
type GroupReply struct {
	ID, Sender, Text string
	Final            bool
}

func (g *GroupWork) Missing() []string {
	var names []string
	for _, task := range g.Tasks {
		done := false
		for _, msg := range g.Replies {
			if msg.Sender == task.OpenID && msg.Final {
				done = true
				break
			}
		}
		if !done {
			names = append(names, task.Name)
		}
	}
	return names
}
func (g *GroupWork) Progress() string {
	return fmt.Sprintf("等待群内协作，已收到 %d/%d 份结论", len(g.Tasks)-len(g.Missing()), len(g.Tasks))
}

// 群内回传只检索原群的协作轮，已结束的轮仅用于识别迟到消息。
func (s *Store) GroupWorks(bot, chat, work string) ([]GroupWork, error) {
	q := `SELECT bot_id,chat_id,work_id,record_id,trigger_message_id,trigger_text,sender_open_id,sender_name,thread_key,created_at,status,group_request
	 FROM conversation_turns WHERE group_request<>''`
	var args []any
	switch {
	case work != "":
		q += " AND work_id=? AND status='running'"
		args = []any{work}
	case bot != "" && chat != "":
		q += " AND bot_id=? AND chat_id=? AND (status='running' OR created_at>unixepoch()-86400)"
		args = []any{bot, chat}
	default:
		q += " AND status='running'"
	}
	rows, err := s.db.Query(q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var groups []GroupWork
	for rows.Next() {
		var g GroupWork
		m := &g.Record
		var data []byte
		if err = rows.Scan(&m.BotID, &m.ChatID, &m.WorkID, &m.RecordID, &m.TriggerMessageID, &m.TriggerText, &m.SenderOpenID, &m.SenderName, &m.ThreadKey, &m.CreatedAt, &m.Status, &data); err != nil {
			return nil, err
		}
		if err = json.Unmarshal(data, &g); err != nil {
			return nil, err
		}
		groups = append(groups, g)
	}
	return groups, rows.Err()
}

func (s *Store) SaveGroupWork(g *GroupWork) error {
	body, err := json.Marshal(g)
	if err != nil {
		return err
	}
	m := g.Record
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	note := g.Progress()
	res, err := tx.Exec(`UPDATE conversation_turns SET group_request=?,note=? WHERE record_id=? AND bot_id=? AND work_id=? AND status='running' AND in_context=1`, string(body), note, m.RecordID, m.BotID, m.WorkID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return sql.ErrNoRows
	}
	res, err = tx.Exec(`UPDATE work_sessions SET summary=?,updated_at=? WHERE work_id=? AND bot_id=? AND status='running' AND taken_over=0`, note, nowFloat(), m.WorkID, m.BotID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return sql.ErrNoRows
	}
	if err = tx.Commit(); err == nil {
		s.Publish("work_item_updated", m.WorkID)
	}
	return err
}

func (s *Store) CancelGroupWork(work, reason string) bool {
	tx, err := s.db.Begin()
	if err != nil {
		return false
	}
	defer tx.Rollback()
	res, err := tx.Exec(`UPDATE conversation_turns SET status='cancelled',note=? WHERE work_id=? AND group_request<>'' AND status='running'`, reason, work)
	if err != nil {
		return false
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return false
	}
	_, err = tx.Exec(`UPDATE work_sessions SET status='cancelled',summary=?,updated_at=? WHERE work_id=? AND status='running' AND taken_over=0`, reason, nowFloat(), work)
	if err != nil || tx.Commit() != nil {
		return false
	}
	s.Publish("work_item_updated", work)
	return true
}
