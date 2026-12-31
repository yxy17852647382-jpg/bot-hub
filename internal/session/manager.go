// Package session 管理独立主会话的生命周期、作用域隔离与多工作绑定。
// 裁剪移植自上游 cc-connect (core/session.go, commit 1d319c8, MIT License)，
// 去除内存快照与钩子，以 SQLite 为唯一真相源。
package session

import (
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
)

var (
	// ErrInvalidScope 表示会话作用域缺少必填字段。
	ErrInvalidScope = errors.New("invalid session scope")
	// ErrNotFound 表示目标会话在当前作用域下不存在。
	ErrNotFound = errors.New("session conversation not found")
	// ErrArchived 表示目标会话已归档，不可重新切回激活。
	ErrArchived = errors.New("session conversation is archived")
	// ErrWorkBoundElsewhere 表示工作已绑定到其他会话（参考上游 core/session.go MIT 跨会话冲突语义）。
	ErrWorkBoundElsewhere = errors.New("work already bound to another conversation")
)

// Scope 定义会话的严格隔离边界，Source 已含平台与 bot/personal/cron，仅 Thread 允许为空。
type Scope struct {
	Source string `json:"source"`
	BotID  string `json:"bot_id"`
	ChatID string `json:"chat_id"`
	Thread string `json:"thread"`
	Actor  string `json:"actor"`
}

// CC platform/feishu/session_access.go：话题根标识共享会话，发言人始终由本轮真实事件提供。
const TopicActor = "@topic"

func (s Scope) SharedTopic() bool {
	if s.Thread == "" {
		return false
	}
	if strings.HasPrefix(s.Source, "personal:") {
		return strings.HasSuffix(s.Actor, ":"+TopicActor)
	}
	return s.Actor == TopicActor && strings.HasPrefix(s.Source, "bot:") && strings.HasSuffix(s.Source, ":group")
}

func (s Scope) normalize() (Scope, error) {
	s.Source = strings.TrimSpace(s.Source)
	s.BotID = strings.TrimSpace(s.BotID)
	s.ChatID = strings.TrimSpace(s.ChatID)
	s.Thread = strings.TrimSpace(s.Thread)
	s.Actor = strings.TrimSpace(s.Actor)
	if s.Source == "" || s.BotID == "" || s.ChatID == "" || s.Actor == "" {
		return s, ErrInvalidScope
	}
	return s, nil
}

// Conversation 表示一段独立主会话，可不绑定任何工作闲聊，也可挂载多个工作并指定可选焦点 WorkID。
type Conversation struct {
	Number    int     `json:"number,omitempty"`
	ID        string  `json:"id"`
	Scope     Scope   `json:"scope"`
	Title     string  `json:"title"`
	WorkID    string  `json:"work_id"`
	Active    bool    `json:"active"`
	Archived  bool    `json:"archived"`
	UpdatedAt float64 `json:"updated_at"`
}

// Manager 基于单连接池 SQLite 管理主会话状态。
type Manager struct {
	db *sql.DB
}

const schemaSQL = `
CREATE TABLE IF NOT EXISTS session_conversations (
	id TEXT PRIMARY KEY,
	source TEXT NOT NULL DEFAULT '',
	bot_id TEXT NOT NULL DEFAULT '',
	chat_id TEXT NOT NULL DEFAULT '',
	thread TEXT NOT NULL DEFAULT '',
	actor TEXT NOT NULL DEFAULT '',
	title TEXT NOT NULL DEFAULT '',
	work_id TEXT NOT NULL DEFAULT '',
	active INTEGER NOT NULL DEFAULT 0,
	archived INTEGER NOT NULL DEFAULT 0,
	updated_at REAL NOT NULL DEFAULT 0,
	created_at REAL NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_session_conversations_scope
	ON session_conversations (source, bot_id, chat_id, thread, actor, active, updated_at DESC);
CREATE UNIQUE INDEX IF NOT EXISTS uniq_session_conversations_active_scope
	ON session_conversations (source, bot_id, chat_id, thread, actor)
	WHERE active = 1;
CREATE TABLE IF NOT EXISTS session_timings (
 seq INTEGER PRIMARY KEY,conversation_id TEXT NOT NULL,ended REAL NOT NULL,
 total INTEGER NOT NULL, routing INTEGER NOT NULL, waiting INTEGER NOT NULL,
 execution INTEGER NOT NULL, delivery INTEGER NOT NULL, used INTEGER NOT NULL, capacity INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_timings_conversation ON session_timings(conversation_id,seq);
CREATE INDEX IF NOT EXISTS idx_timings_ended ON session_timings(ended);
CREATE TABLE IF NOT EXISTS session_models (
 conversation_id TEXT NOT NULL, access TEXT NOT NULL CHECK(access IN ('read','write')),
 engine TEXT NOT NULL, model TEXT NOT NULL, PRIMARY KEY(conversation_id,access)
);
CREATE TABLE IF NOT EXISTS session_works (
	work_id TEXT PRIMARY KEY,
	conversation_id TEXT NOT NULL DEFAULT '',
	connected_at REAL NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_session_works_conversation
	ON session_works (conversation_id);
`

// New 初始化会话表结构并返回 Manager 实例。
func New(db *sql.DB) (*Manager, error) {
	if db == nil {
		return nil, errors.New("nil database")
	}
	if _, err := db.Exec(schemaSQL); err != nil {
		return nil, fmt.Errorf("init session schema: %w", err)
	}
	return &Manager{db: db}, nil
}

// Active 返回指定作用域下当前激活且未归档的会话；不存在时返回 nil, nil。
// 移植自 cc-connect core/session.go ActiveSession (MIT)。
func (m *Manager) Active(scope Scope) (*Conversation, error) {
	sc, err := scope.normalize()
	if err != nil {
		return nil, err
	}
	return scanOne(m.db.QueryRow(selectBase+`
		WHERE source = ? AND bot_id = ? AND chat_id = ? AND thread = ? AND actor = ?
		  AND active = 1 AND archived = 0
		LIMIT 1`,
		sc.Source, sc.BotID, sc.ChatID, sc.Thread, sc.Actor,
	))
}

// Ensure 原子返回当前作用域激活会话，不存在时自动新建并设为激活。
// 移植自 cc-connect core/session.go GetOrCreateActive (MIT)。
func (m *Manager) Ensure(scope Scope, title string) (*Conversation, error) {
	sc, err := scope.normalize()
	if err != nil {
		return nil, err
	}
	tx, err := m.db.Begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	conv, err := scanOne(tx.QueryRow(selectBase+`
		WHERE source = ? AND bot_id = ? AND chat_id = ? AND thread = ? AND actor = ?
		  AND active = 1 AND archived = 0
		LIMIT 1`,
		sc.Source, sc.BotID, sc.ChatID, sc.Thread, sc.Actor,
	))
	if err != nil {
		return nil, err
	}
	if conv != nil {
		if err := tx.Commit(); err != nil {
			return nil, err
		}
		return conv, nil
	}
	if _, err := deactivateScopeTx(tx, sc); err != nil {
		return nil, err
	}
	created, err := insertActiveTx(tx, sc, strings.TrimSpace(title))
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return created, nil
}

// 按 CC core/background_limits.go 的占位语义，在切换事务里算切换后的在途后台数。
// 运行、排队和待批任务占名额，切回已有后台任务时释放它的名额。
func checkBackground(tx *sql.Tx, sc Scope, next string) error {
	const maxBackground = 3
	var count int
	err := tx.QueryRow(`SELECT count(*) FROM session_conversations c
	WHERE source=? AND bot_id=? AND chat_id=? AND thread=? AND actor=? AND archived=0 AND c.id<>?
	AND (EXISTS(SELECT 1 FROM session_inbound_queue q WHERE q.conversation_id=c.id AND q.status IN ('routing','waiting','running','writing','approval','delivering'))
	 OR EXISTS(SELECT 1 FROM approvals a WHERE a.bot_id=c.bot_id AND a.chat_id=c.chat_id AND a.action_type='work_write' AND a.status='pending'
	   AND (a.expires_at=0 OR a.expires_at>unixepoch()) AND json_extract(a.payload_json,'$.conversation_id')=c.id)
	 OR EXISTS(SELECT 1 FROM session_works b JOIN work_sessions w ON w.work_id=b.work_id WHERE b.conversation_id=c.id AND w.status='running'))`, sc.Source, sc.BotID, sc.ChatID, sc.Thread, sc.Actor, next).Scan(&count)
	if err != nil {
		return err
	}
	if count > maxBackground {
		return errors.New("已有 3 个后台会话在处理，请先用 /bg list 查看或切回其中一个")
	}
	return nil
}

// Open 在当前作用域强制新开一段激活会话，保留原会话为非激活未归档状态。
// 移植自 cc-connect core/session.go NewSession (MIT)。
func (m *Manager) Open(scope Scope, title string) (*Conversation, error) {
	sc, err := scope.normalize()
	if err != nil {
		return nil, err
	}
	tx, err := m.db.Begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	if err := checkBackground(tx, sc, ""); err != nil {
		return nil, err
	}
	if _, err := deactivateScopeTx(tx, sc); err != nil {
		return nil, err
	}
	created, err := insertActiveTx(tx, sc, strings.TrimSpace(title))
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return created, nil
}

// Switch 严格在同一作用域内切换前台激活会话，拒绝不存在或已归档的会话。
// 移植自 cc-connect core/session.go SwitchSession (MIT)。
func (m *Manager) Switch(scope Scope, id string) (*Conversation, error) {
	sc, err := scope.normalize()
	if err != nil {
		return nil, err
	}
	id = strings.TrimSpace(id)
	if id == "" {
		return nil, ErrNotFound
	}
	tx, err := m.db.Begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	target, err := getTx(tx, sc, id)
	if err != nil {
		return nil, err
	}
	if target == nil {
		return nil, ErrNotFound
	}
	if target.Archived {
		return nil, ErrArchived
	}

	now := nowSec()
	if err := checkBackground(tx, sc, id); err != nil {
		return nil, err
	}
	if _, err := deactivateScopeTx(tx, sc); err != nil {
		return nil, err
	}
	if _, err := tx.Exec(`
		UPDATE session_conversations
		SET active = 1, updated_at = ?
		WHERE id = ? AND source = ? AND bot_id = ? AND chat_id = ? AND thread = ? AND actor = ? AND archived = 0`,
		now, id, sc.Source, sc.BotID, sc.ChatID, sc.Thread, sc.Actor,
	); err != nil {
		return nil, err
	}
	target.Active = true
	target.UpdatedAt = now
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return target, nil
}

// Get 按作用域和 ID 查询单条会话，不存在返回 nil, nil。
func (m *Manager) Get(scope Scope, id string) (*Conversation, error) {
	sc, err := scope.normalize()
	if err != nil {
		return nil, err
	}
	id = strings.TrimSpace(id)
	if id == "" {
		return nil, nil
	}
	return scanOne(m.db.QueryRow(selectBase+`
		WHERE id = ? AND source = ? AND bot_id = ? AND chat_id = ? AND thread = ? AND actor = ?
		LIMIT 1`,
		id, sc.Source, sc.BotID, sc.ChatID, sc.Thread, sc.Actor,
	))
}

// Archive 归档同作用域下的指定会话并解除其激活态。
func (m *Manager) Archive(scope Scope, id string) error {
	sc, err := scope.normalize()
	if err != nil {
		return err
	}
	id = strings.TrimSpace(id)
	if id == "" {
		return ErrNotFound
	}
	tx, err := m.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	res, err := tx.Exec(`
		UPDATE session_conversations
		SET active = 0, archived = 1, updated_at = ?
		WHERE id = ? AND source = ? AND bot_id = ? AND chat_id = ? AND thread = ? AND actor = ?`,
		nowSec(), id, sc.Source, sc.BotID, sc.ChatID, sc.Thread, sc.Actor,
	)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrNotFound
	}
	if _, err = tx.Exec(`DELETE FROM session_native_bindings WHERE conversation_id=?`, id); err != nil {
		return err
	}
	if _, err = tx.Exec(`UPDATE approvals SET status='cancelled',result_text='会话已归档' WHERE action_type='work_write' AND status='pending' AND json_valid(payload_json) AND json_extract(payload_json,'$.conversation_id')=?`, id); err != nil {
		return err
	}
	return tx.Commit()
}

// Reset 归档并清空当前作用域下所有会话的激活状态，不影响其他作用域。
func (m *Manager) Reset(scope Scope) error {
	sc, err := scope.normalize()
	if err != nil {
		return err
	}
	tx, err := m.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if _, err := tx.Exec(`
		UPDATE session_conversations
		SET active = 0, archived = 1, updated_at = ?
		WHERE source = ? AND bot_id = ? AND chat_id = ? AND thread = ? AND actor = ?
		  AND (active = 1 OR archived = 0)`,
		nowSec(), sc.Source, sc.BotID, sc.ChatID, sc.Thread, sc.Actor,
	); err != nil {
		return err
	}
	if _, err = tx.Exec(`DELETE FROM session_native_bindings WHERE conversation_id IN(
	 SELECT id FROM session_conversations WHERE source=? AND bot_id=? AND chat_id=? AND thread=? AND actor=? AND archived=1)`,
		sc.Source, sc.BotID, sc.ChatID, sc.Thread, sc.Actor); err != nil {
		return err
	}
	return tx.Commit()
}

// ForWork 在同作用域内查找已绑定指定 workID 的会话，不改变前台会话与内部焦点；未找到返回 nil, nil。
func (m *Manager) ForWork(scope Scope, workID string) (*Conversation, error) {
	sc, err := scope.normalize()
	if err != nil {
		return nil, err
	}
	workID = strings.TrimSpace(workID)
	if workID == "" {
		return nil, nil
	}
	return scanOne(m.db.QueryRow(`
		SELECT c.id, c.source, c.bot_id, c.chat_id, c.thread, c.actor, c.title, c.work_id, c.active, c.archived, c.updated_at
		FROM session_works w
		JOIN session_conversations c ON c.id = w.conversation_id
		WHERE w.work_id = ?
		  AND c.source = ? AND c.bot_id = ? AND c.chat_id = ? AND c.thread = ? AND c.actor = ?
		LIMIT 1`,
		workID, sc.Source, sc.BotID, sc.ChatID, sc.Thread, sc.Actor,
	))
}

// Bind 幂等将 workID 绑定到同作用域的指定会话 id；禁止同一工作跨会话重复绑定。
// 不改变当前前台激活会话；当 focus 为 true 时仅更新该会话内部的工作焦点 WorkID。
func (m *Manager) Bind(scope Scope, id, workID string, focus bool) error {
	sc, err := scope.normalize()
	if err != nil {
		return err
	}
	id = strings.TrimSpace(id)
	workID = strings.TrimSpace(workID)
	if id == "" {
		return ErrNotFound
	}
	if workID == "" {
		return errors.New("empty work_id")
	}
	tx, err := m.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	conv, err := getTx(tx, sc, id)
	if err != nil {
		return err
	}
	if conv == nil {
		return ErrNotFound
	}

	if conv.Archived {
		return ErrArchived
	}
	var boundConvID string
	err = tx.QueryRow(`SELECT conversation_id FROM session_works WHERE work_id = ?`, workID).Scan(&boundConvID)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	now := nowSec()
	if err == nil {
		if boundConvID != id {
			// 普通群主帖首次进入真实话题时，只把这一件事移交给根话题。
			// 不搬运原会话的私人历史、草稿、其他事项或进程权限。
			if !sc.SharedTopic() {
				return ErrWorkBoundElsewhere
			}
			moved, err := tx.Exec(`UPDATE session_works SET conversation_id=?,connected_at=?
              WHERE work_id=? AND conversation_id=? AND EXISTS(
               SELECT 1 FROM session_conversations c JOIN work_sessions w ON w.work_id=?
               WHERE c.id=? AND c.source=? AND c.bot_id=? AND c.chat_id=? AND c.archived=0
               AND c.actor=w.requester_open_id AND (c.thread='' OR c.thread=?)
               AND w.bot_id=c.bot_id AND w.source_chat_id=c.chat_id AND w.source_thread_key=?
               AND w.visibility_scope='work_internal' AND w.taken_over=0 AND w.status NOT IN ('running','closed'))`,
				id, now, workID, boundConvID, workID, boundConvID, sc.Source, sc.BotID, sc.ChatID, sc.Thread, sc.Thread)
			if err != nil {
				return err
			}
			if n, _ := moved.RowsAffected(); n != 1 {
				return ErrWorkBoundElsewhere
			}
			if _, err = tx.Exec("UPDATE session_conversations SET work_id='' WHERE id=? AND work_id=?", boundConvID, workID); err != nil {
				return err
			}
			if _, err = tx.Exec("DELETE FROM session_native_bindings WHERE work_id=?", workID); err != nil {
				return err
			}
		}
	} else {
		if _, err := tx.Exec(
			`INSERT INTO session_works (work_id, conversation_id, connected_at) VALUES (?, ?, ?)`,
			workID, id, now,
		); err != nil {
			return err
		}
	}

	if focus && conv.WorkID != workID {
		if _, err := tx.Exec("DELETE FROM session_memory_summary WHERE conversation_id=?", id); err != nil {
			return err
		}
		if _, err := tx.Exec(
			`UPDATE session_conversations SET work_id = ?, updated_at = ? WHERE id = ?`,
			workID, now, id,
		); err != nil {
			return err
		}
	}
	return tx.Commit()
}

const selectBase = `
SELECT id, source, bot_id, chat_id, thread, actor, title, work_id, active, archived, updated_at
FROM session_conversations`

type rowScanner interface {
	Scan(dest ...any) error
}

func scanRow(r rowScanner) (Conversation, error) {
	var (
		c              Conversation
		active, archiv int
	)
	err := r.Scan(
		&c.ID,
		&c.Scope.Source,
		&c.Scope.BotID,
		&c.Scope.ChatID,
		&c.Scope.Thread,
		&c.Scope.Actor,
		&c.Title,
		&c.WorkID,
		&active,
		&archiv,
		&c.UpdatedAt,
	)
	if err != nil {
		return Conversation{}, err
	}
	c.Active = active != 0
	c.Archived = archiv != 0
	return c, nil
}

func scanOne(row *sql.Row) (*Conversation, error) {
	c, err := scanRow(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &c, nil
}

func getTx(tx *sql.Tx, sc Scope, id string) (*Conversation, error) {
	return scanOne(tx.QueryRow(selectBase+`
		WHERE id = ? AND source = ? AND bot_id = ? AND chat_id = ? AND thread = ? AND actor = ?
		LIMIT 1`,
		id, sc.Source, sc.BotID, sc.ChatID, sc.Thread, sc.Actor,
	))
}

func deactivateScopeTx(tx *sql.Tx, sc Scope) (sql.Result, error) {
	return tx.Exec(`
		UPDATE session_conversations
		SET active = 0
		WHERE source = ? AND bot_id = ? AND chat_id = ? AND thread = ? AND actor = ? AND active = 1`,
		sc.Source, sc.BotID, sc.ChatID, sc.Thread, sc.Actor,
	)
}

func insertActiveTx(tx *sql.Tx, sc Scope, title string) (*Conversation, error) {
	id := "S-" + uuid.NewString()
	now := nowSec()
	if _, err := tx.Exec(`
		INSERT INTO session_conversations
			(id, source, bot_id, chat_id, thread, actor, title, work_id, active, archived, updated_at, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, '', 1, 0, ?, ?)`,
		id, sc.Source, sc.BotID, sc.ChatID, sc.Thread, sc.Actor, title, now, now,
	); err != nil {
		return nil, err
	}
	return &Conversation{
		ID:        id,
		Scope:     sc,
		Title:     title,
		WorkID:    "",
		Active:    true,
		Archived:  false,
		UpdatedAt: now,
	}, nil
}

func nowSec() float64 {
	return float64(time.Now().UnixNano()) / 1e9
}
