package store

import (
	"github.com/agent-bridge/bot-hub/internal/im"
	"github.com/agent-bridge/bot-hub/internal/session"
)

const rootlessWorkCond = `(source_thread_key = '' OR EXISTS (
	SELECT 1 FROM conversation_turns t
	WHERE t.work_id = work_sessions.work_id
	  AND t.bot_id = work_sessions.bot_id
	  AND t.chat_id = work_sessions.source_chat_id
	  AND t.trigger_message_id = work_sessions.source_thread_key
      AND NOT EXISTS(SELECT 1 FROM session_works b JOIN session_conversations c ON b.conversation_id=c.id WHERE b.work_id=work_sessions.work_id AND c.thread<>'')
))`

func (s *Store) IsMainChatWork(id string) bool {
	var hit bool
	return s.db.QueryRow(`SELECT `+rootlessWorkCond+` FROM work_sessions WHERE work_id=?`, id).Scan(&hit) == nil && hit
}

// SessionWorks 查询当前会话权限范围内最近可续接事项列表，按创建时间列出，前台位置由会话管理器维护。
func (s *Store) SessionWorks(botID, chatID, thread, sender string, dm bool, limit int) ([]WorkItem, error) {
	if botID == "" || chatID == "" || sender == "" {
		return nil, nil
	}
	if limit <= 0 {
		limit = 6
	}
	cond := `bot_id = ? AND source_chat_id = ? AND requester_open_id = ? AND status != 'closed' AND NOT EXISTS (SELECT 1 FROM session_works b JOIN session_conversations c ON c.id=b.conversation_id WHERE b.work_id=work_sessions.work_id AND c.archived=1)`
	args := []any{botID, chatID, sender}
	switch {
	case dm:
		cond += ` AND visibility_scope = 'owner_only'`
	case thread != "":
		cond += ` AND visibility_scope = 'work_internal' AND source_thread_key = ?`
		args = append(args, thread)
	default:
		cond += ` AND visibility_scope = 'work_internal' AND ` + rootlessWorkCond
	}
	rows, err := s.db.Query(`SELECT `+workItemCols+` FROM work_sessions
		WHERE `+cond+` ORDER BY created_at DESC, rowid DESC LIMIT ?`,
		append(args, limit)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var items []WorkItem
	for rows.Next() {
		w, err := scanWorkItem(rows)
		if err != nil {
			return nil, err
		}
		items = append(items, w)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return items, nil
}

// 自然语言切换仅在宿主已经定位的主会话内选取。归档、关闭和人工接管的工作不可自动切回。
func (s *Store) ConversationChoices(conv string) ([]WorkItem, error) {
	rows, err := s.db.Query(`SELECT `+workItemCols+` FROM work_sessions WHERE
		work_id IN (SELECT work_id FROM session_works WHERE conversation_id=?)
		AND status NOT IN ('closed','cancelled','taken_over') AND taken_over=0 ORDER BY updated_at DESC LIMIT 8`, conv)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var items []WorkItem
	for rows.Next() {
		w, e := scanWorkItem(rows)
		if e != nil {
			return nil, e
		}
		items = append(items, w)
	}
	return items, rows.Err()
}

// 后台任务列表只读已有会话及其工作。批准前尚未建立工作时，由原审批单定位原会话。
type BackgroundItem struct {
	Number                                              int
	SessionID, WorkID, Title, Status, Approval, Summary string
	Active                                              bool
}

func (s *Store) Background(sc session.Scope, actor, work string) ([]BackgroundItem, error) {
	rows, err := s.db.Query(`WITH numbered AS (`+session.Numbered+`), scoped AS (SELECT * FROM numbered WHERE archived=0), jobs AS (
	SELECT c.id,c.num,c.active,w.work_id,w.title,w.status,'' AS approval,w.summary,w.updated_at AS stamp
	FROM scoped c JOIN session_works sw ON sw.conversation_id=c.id JOIN work_sessions w ON w.work_id=sw.work_id
	WHERE w.bot_id=? AND w.source_chat_id=? AND w.requester_open_id=? AND w.status<>'closed'
	UNION ALL
	SELECT c.id,c.num,c.active,coalesce(nullif(a.work_id,''),'W-'||a.action_id),a.summary,'pending_approval',a.action_id,'',a.created_at
	FROM approvals a JOIN scoped c ON c.id=json_extract(a.payload_json,'$.conversation_id')
	WHERE a.action_type='work_write' AND a.bot_id=? AND a.chat_id=? AND a.requester_open_id=? AND a.status='pending' AND (a.expires_at<=0 OR a.expires_at>unixepoch())
	) SELECT id,num,active,work_id,title,status,approval,summary FROM jobs WHERE (?='' OR work_id=?) ORDER BY approval<>'' DESC,status='running' DESC,stamp DESC LIMIT 16`, sc.Source, sc.BotID, sc.ChatID, sc.Thread, sc.Actor, sc.BotID, sc.ChatID, actor, sc.BotID, sc.ChatID, actor, work, work)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var list []BackgroundItem
	for rows.Next() {
		var x BackgroundItem
		if err = rows.Scan(&x.SessionID, &x.Number, &x.Active, &x.WorkID, &x.Title, &x.Status, &x.Approval, &x.Summary); err != nil {
			return nil, err
		}
		list = append(list, x)
	}
	return list, rows.Err()
}

// 只共享同一机器人在原话题确实送达的公开结论。禁止将他人未公开的工具记录、草稿或审批带入。
func (s *Store) PublicThread(bot, chat, root, actor string, after, before int64) []im.HistoryMessage {
	if root == "" || actor == "" {
		return nil
	}
	rows, err := s.db.Query(`SELECT trigger_message_id,sent_message_id,reply_text,cast(replied_at*1000 as integer)
	 FROM conversation_turns WHERE bot_id=? AND chat_id=? AND chat_type='group' AND sender_open_id<>?
	  AND (thread_key=? OR trigger_message_id=?) AND status='done' AND reply_text<>'' AND replied_at>0
	  AND created_at*1000>? AND replied_at*1000<? AND in_context=1 ORDER BY replied_at DESC LIMIT 10`, bot, chat, actor, root, root, after, before)
	if err != nil {
		return nil
	}
	defer rows.Close()
	var result []im.HistoryMessage
	for rows.Next() {
		h := im.HistoryMessage{ChatID: chat, RootID: root, SenderType: "app", SenderName: "本话题已公开答复"}
		var origin string
		if rows.Scan(&origin, &h.MessageID, &h.Text, &h.CreateTimeMs) != nil {
			return nil
		}
		if h.MessageID == "" {
			h.MessageID = "reply:" + origin
		}
		result = append(result, h)
	}
	return result
}

// 仅查询同一机器人、群和发起人的在途工作。两条即无法唯一定位。
func (s *Store) RunningGroupWorks(bot, chat, actor string) ([]*WorkItem, error) {
	rows, err := s.db.Query(`SELECT `+workItemCols+` FROM work_sessions WHERE bot_id=? AND source_chat_id=? AND requester_open_id=? AND visibility_scope='work_internal' AND status='running' LIMIT 2`, bot, chat, actor)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var items []*WorkItem
	for rows.Next() {
		w, e := scanWorkItem(rows)
		if e != nil {
			return nil, e
		}
		items = append(items, &w)
	}
	return items, rows.Err()
}

// 群内首条日常回复也能开启话题，不能靠别的会话中同名或未送达的消息接续。
func (s *Store) HasDailyRoot(bot, chat, root string) bool {
	var ok bool
	return s.db.QueryRow(`SELECT EXISTS(SELECT 1 FROM conversation_turns
 WHERE bot_id=? AND chat_id=? AND chat_type='group' AND trigger_message_id=? AND work_id=''
 AND route='casual' AND status='done' AND in_context=1 AND replied_at>0)`, bot, chat, root).Scan(&ok) == nil && ok
}
