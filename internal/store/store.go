package store

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/agent-bridge/bot-hub/internal/session"
	"github.com/google/uuid"
	_ "modernc.org/sqlite"
)

type Event struct {
	Type string `json:"type"`
	Data any    `json:"data"`
}

type Store struct {
	Sessions *session.Manager
	DBPath   string
	StateDir string
	db       *sql.DB
	mu       sync.RWMutex

	subMu       sync.RWMutex
	subscribers map[chan Event]struct{}
}

func Open(dbPath string) (*Store, error) {
	dir := filepath.Dir(dbPath)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("mkdir state dir: %w", err)
	}
	dsn := fmt.Sprintf("file:%s?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=synchronous(NORMAL)", dbPath)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open sqlite %s: %w", dbPath, err)
	}
	db.SetMaxOpenConns(1) // SQLite WAL serialized writer, eliminates SQLITE_BUSY under goroutines
	s := &Store{
		DBPath:      dbPath,
		StateDir:    dir,
		db:          db,
		subscribers: make(map[chan Event]struct{}),
	}
	if err := s.initSchema(); err != nil {
		_ = db.Close()
		return nil, err
	}
	s.Sessions, err = session.New(db)
	if err == nil {
		err = s.Sessions.InitMemory()
	}
	if err == nil {
		err = s.Sessions.InitRuntime()
	}
	if err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("初始化会话存储失败: %w", err)
	}
	return s, nil
}

func (s *Store) Close() error {
	if s.db != nil {
		return s.db.Close()
	}
	return nil
}

func (s *Store) Subscribe() chan Event {
	ch := make(chan Event, 64)
	s.subMu.Lock()
	s.subscribers[ch] = struct{}{}
	s.subMu.Unlock()
	return ch
}

func (s *Store) Unsubscribe(ch chan Event) {
	s.subMu.Lock()
	delete(s.subscribers, ch)
	s.subMu.Unlock()
	close(ch)
}

func (s *Store) Publish(eventType string, data any) {
	ev := Event{Type: eventType, Data: data}
	s.subMu.RLock()
	for ch := range s.subscribers {
		select {
		case ch <- ev:
		default:
		}
	}
	s.subMu.RUnlock()
}

const intentSchema = `CREATE TABLE IF NOT EXISTS intent_events (
			record_id TEXT PRIMARY KEY,
			source TEXT NOT NULL DEFAULT 'bot',
			created_at REAL NOT NULL DEFAULT 0,
			bot_id TEXT NOT NULL DEFAULT '',
			chat_id TEXT NOT NULL DEFAULT '',
			chat_name TEXT NOT NULL DEFAULT '',
			chat_type TEXT NOT NULL DEFAULT '',
			sender_name TEXT NOT NULL DEFAULT '',
			is_owner INTEGER NOT NULL DEFAULT 0,
			trigger_message_id TEXT NOT NULL DEFAULT '',
			trigger_text TEXT NOT NULL DEFAULT '',
			route TEXT NOT NULL DEFAULT '' CHECK(route IN ('','casual','read','write')),
			status TEXT NOT NULL DEFAULT '',
			note TEXT NOT NULL DEFAULT '',
			reply_text TEXT NOT NULL DEFAULT '',
			replied_at REAL NOT NULL DEFAULT 0,
			media_json TEXT NOT NULL DEFAULT '[]',
			UNIQUE(bot_id,source,chat_id,trigger_message_id)
		);`

// 旧版的唯一键会使先到的一路被另一身份覆盖。按列复制，兼容历史库的列顺序。
func (s *Store) splitReceipts() error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var schema string
	err = tx.QueryRow("SELECT sql FROM sqlite_master WHERE type='table' AND name='intent_events'").Scan(&schema)
	if err == sql.ErrNoRows {
		return nil
	}
	if err != nil {
		return err
	}
	if strings.Contains(strings.ReplaceAll(schema, " ", ""), "UNIQUE(bot_id,source,chat_id,trigger_message_id)") {
		return nil
	}
	const cols = "record_id,source,created_at,bot_id,chat_id,chat_name,chat_type,sender_name,is_owner,trigger_message_id,trigger_text,route,status,note,reply_text,replied_at,media_json"
	for _, stmt := range []string{"ALTER TABLE intent_events RENAME TO intent_before_split", intentSchema, "INSERT INTO intent_events (" + cols + ") SELECT " + cols + " FROM intent_before_split", "DROP TABLE intent_before_split"} {
		if _, err := tx.Exec(stmt); err != nil {
			return fmt.Errorf("更新收件记录身份范围：%w", err)
		}
	}
	return tx.Commit()
}

func (s *Store) initSchema() error {
	if err := s.splitReceipts(); err != nil {
		return err
	}
	stmts := []string{
		reviewCardSchema,
		`CREATE TABLE IF NOT EXISTS work_handoff_log (
			work_id TEXT NOT NULL, orca_id TEXT NOT NULL, seq INTEGER NOT NULL,
			body TEXT NOT NULL, partial INTEGER NOT NULL, PRIMARY KEY(work_id,orca_id,seq)
		)`,
		`CREATE TABLE IF NOT EXISTS history_resets (
			bot_id TEXT NOT NULL DEFAULT '', chat_id TEXT NOT NULL DEFAULT '', thread_key TEXT NOT NULL DEFAULT '',
			reset_ms INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(bot_id,chat_id,thread_key)
		)`,
		`CREATE INDEX IF NOT EXISTS idx_feishu_review_due ON feishu_review(next_at) WHERE next_at>0`,
		`CREATE INDEX IF NOT EXISTS idx_feishu_review_root ON feishu_review(bot_id,chat_id,root_id)`,
		intentSchema,
		`CREATE INDEX IF NOT EXISTS idx_intent_message ON intent_events(trigger_message_id,chat_id);`,
		`CREATE INDEX IF NOT EXISTS idx_intent_created ON intent_events(created_at DESC,record_id DESC);`,
		`CREATE TABLE IF NOT EXISTS conversation_turns (
			record_id TEXT PRIMARY KEY,
			created_at REAL NOT NULL,
			chat_id TEXT NOT NULL,
			chat_name TEXT NOT NULL DEFAULT '',
			chat_type TEXT NOT NULL DEFAULT 'group',
			sender_open_id TEXT NOT NULL DEFAULT '',
			sender_name TEXT NOT NULL DEFAULT '',
			is_owner INTEGER NOT NULL DEFAULT 0,
			trigger_message_id TEXT NOT NULL DEFAULT '',
			trigger_text TEXT NOT NULL DEFAULT '',
			route TEXT NOT NULL CHECK(route IN ('read','write','casual')),
			thread_key TEXT NOT NULL DEFAULT '',
			media_json TEXT NOT NULL DEFAULT '[]',
			sent_message_id TEXT NOT NULL DEFAULT '',
			replied_at REAL NOT NULL DEFAULT 0,
			in_context INTEGER NOT NULL DEFAULT 1,
			status TEXT NOT NULL,
			reply_text TEXT NOT NULL DEFAULT '',
			reaction TEXT NOT NULL DEFAULT '',
			note TEXT NOT NULL DEFAULT '',
			model_label TEXT NOT NULL DEFAULT '',
			work_id TEXT NOT NULL DEFAULT '',
			backend TEXT NOT NULL DEFAULT '',
			session_id TEXT NOT NULL DEFAULT '',
			approval_id TEXT NOT NULL DEFAULT '',
			duration_ms INTEGER NOT NULL DEFAULT 0,
			bot_id TEXT NOT NULL DEFAULT ''
		);`,
		`CREATE INDEX IF NOT EXISTS idx_turns_created ON conversation_turns(created_at DESC);`,
		`CREATE INDEX IF NOT EXISTS idx_turn_trigger ON conversation_turns(trigger_message_id);`,
		`CREATE INDEX IF NOT EXISTS idx_turn_work ON conversation_turns(bot_id,work_id,created_at,record_id);`,
		`CREATE INDEX IF NOT EXISTS idx_turn_thread ON conversation_turns(bot_id,chat_id,thread_key,created_at);`,
		`CREATE TABLE IF NOT EXISTS work_session_events (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			work_id TEXT NOT NULL DEFAULT '',
			kind TEXT NOT NULL DEFAULT '',
			created_at REAL NOT NULL DEFAULT 0
		);`,
		`CREATE INDEX IF NOT EXISTS idx_work_session_events ON work_session_events(work_id,created_at);`,
		`CREATE TABLE IF NOT EXISTS work_sessions (
			work_id TEXT PRIMARY KEY,
			title TEXT NOT NULL,
			workspace TEXT NOT NULL DEFAULT 'work',
			project_path TEXT NOT NULL DEFAULT '',
			backend TEXT NOT NULL DEFAULT 'local',
			access TEXT NOT NULL DEFAULT 'read',
			session_id TEXT NOT NULL DEFAULT '',
			engine TEXT NOT NULL DEFAULT 'codex',
			worktree_key TEXT NOT NULL DEFAULT '',
			taken_over INTEGER NOT NULL DEFAULT 0,
			source_chat_id TEXT NOT NULL DEFAULT '',
			source_chat_name TEXT NOT NULL DEFAULT '',
			source_thread_key TEXT NOT NULL DEFAULT '',
			requester_open_id TEXT NOT NULL DEFAULT '',
			sent_message_id TEXT NOT NULL DEFAULT '',
			visibility_scope TEXT NOT NULL DEFAULT 'work_internal',
			summary TEXT NOT NULL DEFAULT '',
			raw_context_json TEXT NOT NULL DEFAULT '{}',
			status TEXT NOT NULL DEFAULT 'running',
			created_at REAL NOT NULL,
			updated_at REAL NOT NULL,
			bot_id TEXT NOT NULL DEFAULT ''
		);`,
		`CREATE INDEX IF NOT EXISTS idx_work_sessions_updated ON work_sessions(updated_at DESC);`,
		`CREATE INDEX IF NOT EXISTS idx_work_sessions_thread ON work_sessions(bot_id, source_chat_id, source_thread_key);`,
		`CREATE TABLE IF NOT EXISTS approvals (
			action_id TEXT PRIMARY KEY,
			status TEXT NOT NULL,
			action_type TEXT NOT NULL DEFAULT 'work_write',
			requester_open_id TEXT NOT NULL,
			requester_name TEXT NOT NULL DEFAULT '',
			chat_id TEXT NOT NULL,
			chat_name TEXT NOT NULL DEFAULT '',
			trigger_message_id TEXT NOT NULL DEFAULT '',
			summary TEXT NOT NULL,
			access TEXT NOT NULL DEFAULT 'write',
			risk_reason TEXT NOT NULL DEFAULT '',
			payload_json TEXT NOT NULL DEFAULT '{}',
			card_message_id TEXT NOT NULL DEFAULT '',
			decided_by TEXT NOT NULL DEFAULT '',
			decided_at REAL,
			expires_at REAL NOT NULL,
			result_text TEXT NOT NULL DEFAULT '',
			work_id TEXT NOT NULL DEFAULT '',
			backend TEXT NOT NULL DEFAULT '',
			session_id TEXT NOT NULL DEFAULT '',
			created_at REAL NOT NULL,
			bot_id TEXT NOT NULL DEFAULT ''
		);`,
		`CREATE TABLE IF NOT EXISTS todos (
			todo_id TEXT PRIMARY KEY,
			title TEXT NOT NULL,
			note TEXT NOT NULL DEFAULT '',
			priority TEXT NOT NULL DEFAULT 'normal',
			status TEXT NOT NULL DEFAULT 'open',
			workspace TEXT NOT NULL DEFAULT 'work',
			source_chat_id TEXT NOT NULL DEFAULT '',
			source_chat_name TEXT NOT NULL DEFAULT '',
			source_chat_type TEXT NOT NULL DEFAULT 'manual',
			trigger_message_id TEXT NOT NULL DEFAULT '',
			quoted_message_id TEXT NOT NULL DEFAULT '',
			context_json TEXT NOT NULL DEFAULT '{}',
			linked_session_id TEXT NOT NULL DEFAULT '',
			launch_error TEXT NOT NULL DEFAULT '',
			created_at REAL NOT NULL,
			updated_at REAL NOT NULL,
			completed_at REAL,
			bot_id TEXT NOT NULL DEFAULT ''
		);`,
		`CREATE TABLE IF NOT EXISTS processed_batches (
			batch_id TEXT PRIMARY KEY,
			chat_id TEXT NOT NULL,
			created_at REAL NOT NULL,
			bot_id TEXT NOT NULL DEFAULT ''
		);`,
		`CREATE TABLE IF NOT EXISTS scheduled_jobs (
			job_id TEXT PRIMARY KEY,
			name TEXT NOT NULL,
			enabled INTEGER NOT NULL DEFAULT 1,
			bot_id TEXT NOT NULL DEFAULT '',
			cron_expr TEXT NOT NULL,
			timezone TEXT NOT NULL DEFAULT '',
			prompt TEXT NOT NULL,
			access TEXT NOT NULL DEFAULT 'read',
			agent_override TEXT NOT NULL DEFAULT '',
			model_override TEXT NOT NULL DEFAULT '',
			effort_override TEXT NOT NULL DEFAULT '',
			fast_override INTEGER NOT NULL DEFAULT -1,
			delivery_mode TEXT NOT NULL DEFAULT 'targets',
			delivery_targets_json TEXT NOT NULL DEFAULT '[]',
			notify_on_failure INTEGER NOT NULL DEFAULT 1,
			timeout_seconds INTEGER NOT NULL DEFAULT 1800,
			missed_grace_minutes INTEGER NOT NULL DEFAULT 720,
			last_scheduled_at REAL,
			last_run_at REAL,
			last_status TEXT NOT NULL DEFAULT '',
			last_error TEXT NOT NULL DEFAULT '',
			last_run_id TEXT NOT NULL DEFAULT '',
			next_run_at REAL,
			created_at REAL NOT NULL,
			updated_at REAL NOT NULL
		);`,
		`CREATE TABLE IF NOT EXISTS scheduled_job_runs (
			run_id TEXT PRIMARY KEY,
			job_id TEXT NOT NULL,
			job_name TEXT NOT NULL DEFAULT '',
			bot_id TEXT NOT NULL DEFAULT '',
			trigger_kind TEXT NOT NULL DEFAULT 'schedule',
			scheduled_for REAL,
			status TEXT NOT NULL DEFAULT 'running',
			engine TEXT NOT NULL DEFAULT '',
			model TEXT NOT NULL DEFAULT '',
			access TEXT NOT NULL DEFAULT 'read',
			session_id TEXT NOT NULL DEFAULT '',
			output_text TEXT NOT NULL DEFAULT '',
			error_text TEXT NOT NULL DEFAULT '',
			delivery_summary TEXT NOT NULL DEFAULT '',
			delivered_json TEXT NOT NULL DEFAULT '[]',
			started_at REAL NOT NULL,
			finished_at REAL,
			duration_ms INTEGER NOT NULL DEFAULT 0
		);`,
		`CREATE TABLE IF NOT EXISTS personal_custody_platform_configs (
			platform TEXT PRIMARY KEY,
			config_json TEXT NOT NULL DEFAULT '{}',
			updated_at REAL NOT NULL DEFAULT 0
		);`,
		`CREATE TABLE IF NOT EXISTS personal_custody_config (
			id INTEGER PRIMARY KEY CHECK (id = 1),
			enabled INTEGER NOT NULL DEFAULT 0,
			poll_interval_seconds INTEGER NOT NULL DEFAULT 30,
			default_bot_id TEXT NOT NULL DEFAULT '',
			dm_enabled INTEGER NOT NULL DEFAULT 1,
			group_at_enabled INTEGER NOT NULL DEFAULT 1,
			ignore_at_all INTEGER NOT NULL DEFAULT 1,
			exclude_muted INTEGER NOT NULL DEFAULT 1,
			default_dm_mode TEXT NOT NULL DEFAULT 'ignore',
			default_group_mode TEXT NOT NULL DEFAULT 'ignore',
			dm_allow_casual INTEGER NOT NULL DEFAULT 0,
			group_allow_casual INTEGER NOT NULL DEFAULT 0,
			enabled_at REAL NOT NULL DEFAULT 0,
			last_dm_cursor_ts REAL NOT NULL DEFAULT 0,
			last_group_cursor_ts REAL NOT NULL DEFAULT 0,
			last_poll_at REAL NOT NULL DEFAULT 0,
			last_error TEXT NOT NULL DEFAULT '',
			updated_at REAL NOT NULL DEFAULT 0
		);`,
		`CREATE TABLE IF NOT EXISTS personal_custody_rules (
			chat_id TEXT PRIMARY KEY,
			chat_type TEXT NOT NULL DEFAULT 'p2p',
			name TEXT NOT NULL DEFAULT '',
			target_open_id TEXT NOT NULL DEFAULT '',
			chat_app_link TEXT NOT NULL DEFAULT '',
			mode TEXT NOT NULL DEFAULT 'draft',
			bot_id TEXT NOT NULL DEFAULT '',
			allow_casual INTEGER NOT NULL DEFAULT 0,
			updated_at REAL NOT NULL DEFAULT 0
		);`,
		`CREATE TABLE IF NOT EXISTS personal_drafts (
			draft_id TEXT PRIMARY KEY,
			chat_id TEXT NOT NULL,
			chat_type TEXT NOT NULL DEFAULT 'p2p',
			chat_name TEXT NOT NULL DEFAULT '',
			sender_open_id TEXT NOT NULL DEFAULT '',
			sender_name TEXT NOT NULL DEFAULT '',
			topic_title TEXT NOT NULL DEFAULT '',
			trigger_message_id TEXT NOT NULL DEFAULT '',
			reply_target_message_id TEXT NOT NULL DEFAULT '',
			trigger_text TEXT NOT NULL DEFAULT '',
			context_preview TEXT NOT NULL DEFAULT '',
			bot_id TEXT NOT NULL DEFAULT '',
			bot_name TEXT NOT NULL DEFAULT 'BotHub',
			route_kind TEXT NOT NULL DEFAULT '',
			plan_json TEXT NOT NULL DEFAULT '',
			topic_key TEXT NOT NULL DEFAULT '',
			source_ms INTEGER NOT NULL DEFAULT 0,
			write_id TEXT NOT NULL DEFAULT '',
			analysis_summary TEXT NOT NULL DEFAULT '',
			draft_text TEXT NOT NULL DEFAULT '',
			sent_text TEXT NOT NULL DEFAULT '',
			status TEXT NOT NULL DEFAULT 'pending',
			mode TEXT NOT NULL DEFAULT 'draft',
			chat_app_link TEXT NOT NULL DEFAULT '',
			card_message_id TEXT NOT NULL DEFAULT '',
			todo_id TEXT NOT NULL DEFAULT '',
			work_id TEXT NOT NULL DEFAULT '',
			session_id TEXT NOT NULL DEFAULT '',
			session_engine TEXT NOT NULL DEFAULT '',
			model_label TEXT NOT NULL DEFAULT '',
			superseded_by TEXT NOT NULL DEFAULT '',
			error_text TEXT NOT NULL DEFAULT '',
			is_external INTEGER NOT NULL DEFAULT 0,
			created_at REAL NOT NULL,
			updated_at REAL NOT NULL,
			decided_at REAL
		);`,
		`CREATE TABLE IF NOT EXISTS personal_seen_messages (
			message_id TEXT PRIMARY KEY,
			chat_id TEXT NOT NULL DEFAULT '',
			chat_type TEXT NOT NULL DEFAULT 'p2p',
			created_at REAL NOT NULL
		);`,
		`CREATE INDEX IF NOT EXISTS idx_approvals_bot_status_created ON approvals(bot_id, status, created_at DESC);`,
		`CREATE INDEX IF NOT EXISTS idx_scheduled_job_runs_job_started ON scheduled_job_runs(job_id, started_at DESC);`,
		`CREATE INDEX IF NOT EXISTS idx_personal_trigger ON personal_drafts(trigger_message_id,chat_id);`,
		`CREATE INDEX IF NOT EXISTS idx_personal_drafts_status_created ON personal_drafts(status, created_at DESC);`,
	}
	for _, q := range stmts {
		if _, err := s.db.Exec(q); err != nil {
			return fmt.Errorf("init schema: %w", err)
		}
	}
	// 内部成果随原执行轮次提交，只有工作详情和授权执行路径读取。
	if _, err := s.db.Exec("ALTER TABLE conversation_turns ADD COLUMN work_result TEXT NOT NULL DEFAULT ''"); err != nil && !strings.Contains(err.Error(), "duplicate column name") {
		return err
	}
	// Idempotent column migrations for existing databases
	_, _ = s.db.Exec(`ALTER TABLE scheduled_jobs ADD COLUMN missed_grace_minutes INTEGER NOT NULL DEFAULT 720`)
	_, _ = s.db.Exec(`ALTER TABLE scheduled_jobs ADD COLUMN fast_override INTEGER NOT NULL DEFAULT -1`)
	_, _ = s.db.Exec(`ALTER TABLE scheduled_job_runs ADD COLUMN delivered_json TEXT NOT NULL DEFAULT '[]'`)
	if _, err := s.db.Exec(`ALTER TABLE conversation_turns ADD COLUMN group_request TEXT NOT NULL DEFAULT ''`); err != nil && !strings.Contains(err.Error(), "duplicate column name") {
		return err
	}
	if _, err := s.db.Exec(`CREATE INDEX IF NOT EXISTS idx_group_request ON conversation_turns(bot_id,chat_id,status) WHERE group_request<>''`); err != nil {
		return err
	}
	if _, err := s.db.Exec(`ALTER TABLE conversation_turns ADD COLUMN completed_at REAL NOT NULL DEFAULT 0`); err != nil && !strings.Contains(err.Error(), "duplicate column name") {
		return err
	}
	for _, col := range []string{"is_external INTEGER NOT NULL DEFAULT 0", "route_kind TEXT NOT NULL DEFAULT ''", "plan_json TEXT NOT NULL DEFAULT ''", "topic_key TEXT NOT NULL DEFAULT ''", "source_ms INTEGER NOT NULL DEFAULT 0", "write_id TEXT NOT NULL DEFAULT ''", "model_label TEXT NOT NULL DEFAULT ''"} {
		if _, err := s.db.Exec("ALTER TABLE personal_drafts ADD COLUMN " + col); err != nil && !strings.Contains(err.Error(), "duplicate column name") {
			return err
		}
	}
	return s.linkPreviousPersonalWork()
}

func nowFloat() float64 {
	return float64(time.Now().UnixNano()) / 1e9
}

func newShortID(prefix string) string {
	u := strings.ToUpper(strings.ReplaceAll(uuid.New().String(), "-", ""))
	return prefix + "-" + u[:12]
}

// --- Message Records ---

type TurnMedia struct {
	Path  string `json:"path,omitempty"`
	Name  string `json:"name"`
	Image bool   `json:"image"`
}

type MessageRecord struct {
	WorkResult       string           `json:"work_result,omitempty"`
	Receipts         json.RawMessage  `json:"receipts,omitempty"`
	MainConversation string           `json:"-"`
	MemoryEntry      session.Entry    `json:"-"`
	Inbound          *session.Pending `json:"-"`
	InitialText      string           `json:"initial_text,omitempty"`
	IsCard           bool             `json:"is_card,omitempty"`
	CardUpdatedAt    float64          `json:"card_updated_at,omitempty"`
	HasTopic         bool             `json:"has_topic,omitempty"`
	Platform         string           `json:"platform,omitempty"`
	Source           string           `json:"source"`
	Media            []TurnMedia      `json:"media,omitempty"`
	ThreadKey        string           `json:"thread_key"`
	SentMessageID    string           `json:"sent_message_id"`
	CompletedAt      float64          `json:"completed_at"`
	RepliedAt        float64          `json:"replied_at"`
	ApprovalState    string           `json:"approval_state,omitempty"`
	ApprovalScope    string           `json:"approval_scope,omitempty"`
	ApprovalExpires  float64          `json:"approval_expires,omitempty"`
	ApprovalActor    string           `json:"approval_actor,omitempty"`
	DecidedAt        float64          `json:"decided_at,omitempty"`
	RecordID         string           `json:"record_id"`
	CreatedAt        float64          `json:"created_at"`
	ChatID           string           `json:"chat_id"`
	ChatName         string           `json:"chat_name"`
	ChatType         string           `json:"chat_type"`
	SenderOpenID     string           `json:"sender_open_id"`
	SenderName       string           `json:"sender_name"`
	IsOwner          bool             `json:"is_owner"`
	TriggerMessageID string           `json:"trigger_message_id"`
	TriggerText      string           `json:"trigger_text"`
	Route            string           `json:"route"`
	Status           string           `json:"status"`
	ReplyText        string           `json:"reply_text"`
	Reaction         string           `json:"reaction"`
	Note             string           `json:"note"`
	ModelLabel       string           `json:"model_label"`
	WorkID           string           `json:"work_id"`
	WorkOpen         bool             `json:"work_open,omitempty"`
	Backend          string           `json:"backend"`
	SessionID        string           `json:"session_id"`
	ApprovalID       string           `json:"approval_id"`
	DurationMs       int64            `json:"duration_ms"`
	BotID            string           `json:"bot_id"`
}

func NewRecordID() string { return newShortID("M") }

func (s *Store) SaveMessage(m MessageRecord) error {
	if m.RecordID == "" {
		m.RecordID = NewRecordID()
	}
	if m.CreatedAt == 0 {
		m.CreatedAt = nowFloat()
	}
	if m.BotID == "" {
		return fmt.Errorf("缺少机器人标识")
	}
	isOwn := 0
	if m.IsOwner {
		isOwn = 1
	}
	media, _ := json.Marshal(m.Media)
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	_, err = tx.Exec(`INSERT INTO conversation_turns (
		record_id, created_at, chat_id, chat_name, chat_type,
		sender_open_id, sender_name, is_owner, trigger_message_id, trigger_text,
		route, status, reply_text, reaction, note, model_label,
		work_id, backend, session_id, approval_id, duration_ms, bot_id,thread_key,sent_message_id,replied_at,media_json
	) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
	ON CONFLICT(record_id) DO UPDATE SET status=excluded.status,reply_text=excluded.reply_text,
		note=excluded.note,model_label=excluded.model_label,work_id=excluded.work_id,
		backend=excluded.backend,session_id=excluded.session_id,duration_ms=excluded.duration_ms,
		replied_at=excluded.replied_at,sent_message_id=excluded.sent_message_id,thread_key=excluded.thread_key
	WHERE conversation_turns.bot_id=excluded.bot_id AND conversation_turns.trigger_message_id=excluded.trigger_message_id
	AND conversation_turns.status IN ('pending_approval','running')`,
		m.RecordID, m.CreatedAt, m.ChatID, m.ChatName, m.ChatType,
		m.SenderOpenID, m.SenderName, isOwn, m.TriggerMessageID, m.TriggerText,
		m.Route, m.Status, m.ReplyText, m.Reaction, m.Note, m.ModelLabel,
		m.WorkID, m.Backend, m.SessionID, m.ApprovalID, m.DurationMs, m.BotID, m.ThreadKey, m.SentMessageID, m.RepliedAt, string(media))
	if err != nil {
		return err
	}
	if _, err = tx.Exec(`DELETE FROM intent_events WHERE trigger_message_id=? AND bot_id=? AND source='bot' AND chat_id=?`, m.TriggerMessageID, m.BotID, m.ChatID); err != nil {
		return err
	}
	if err = tx.Commit(); err == nil {
		s.Publish("message_saved", m.RecordID)
	}
	return err
}

func (s *Store) CommitWorkExecution(m MessageRecord, w WorkItem) error {
	if m.BotID == "" || m.WorkID == "" || m.RecordID == "" || m.TriggerMessageID == "" {
		return fmt.Errorf("提交工作结果缺少匹配键")
	}
	rcBytes, err := json.Marshal(w.RawContext)
	if err != nil {
		return err
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	res, err := tx.Exec(`UPDATE conversation_turns
		SET status=?, reply_text=?, note=?, model_label=?, backend=?, session_id=?, duration_ms=?, completed_at=?, thread_key=?, work_result=?
		WHERE record_id=? AND bot_id=? AND work_id=? AND chat_id=? AND sender_open_id=? AND trigger_message_id=? AND status='running'`,
		m.Status, m.ReplyText, m.Note, m.ModelLabel, m.Backend, m.SessionID, m.DurationMs, m.CompletedAt, m.ThreadKey, m.WorkResult,
		m.RecordID, m.BotID, m.WorkID, m.ChatID, m.SenderOpenID, m.TriggerMessageID,
	)
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil {
		return err
	} else if n != 1 {
		return fmt.Errorf("运行中记录不存在或状态已变化")
	}

	wRes, err := tx.Exec(`UPDATE work_sessions
		SET status=?, access=?, summary=?, session_id=?, engine=?, raw_context_json=?, updated_at=?
		WHERE work_id=? AND bot_id=? AND status!='closed' AND taken_over=0`,
		w.Status, w.Access, w.Summary, w.SessionID, w.Engine, string(rcBytes), nowFloat(),
		m.WorkID, m.BotID,
	)
	if err != nil {
		return err
	}
	if wn, err := wRes.RowsAffected(); err != nil {
		return err
	} else if wn != 1 {
		return fmt.Errorf("事项不存在、已接管或已关闭")
	}

	if m.ApprovalID != "" {
		approval, err := tx.Exec(`UPDATE approvals SET work_id=?,result_text=?
			WHERE action_id=? AND bot_id=? AND action_type='work_write' AND status='approved'
			AND chat_id=? AND requester_open_id=? AND trigger_message_id=?`,
			m.WorkID, w.Summary, m.ApprovalID, m.BotID, m.ChatID, m.SenderOpenID, m.TriggerMessageID)
		if err != nil {
			return err
		}
		if n, err := approval.RowsAffected(); err != nil || n != 1 {
			return fmt.Errorf("批准单与工作不匹配")
		}
	}
	if _, err = tx.Exec(`DELETE FROM intent_events WHERE trigger_message_id=? AND bot_id=? AND source='bot' AND chat_id=?`, m.TriggerMessageID, m.BotID, m.ChatID); err != nil {
		return err
	}
	if m.MainConversation != "" && m.CompletedAt > 0 {
		if err = session.RecordTx(tx, m.MainConversation, m.MemoryEntry); err != nil {
			return err
		}
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	s.Publish("message_saved", m.RecordID)
	s.Publish("work_item_updated", m.WorkID)
	return nil
}

func (s *Store) UpdateWorkTurnDelivery(m MessageRecord) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	res, err := tx.Exec(`UPDATE conversation_turns SET status=?,sent_message_id=?,replied_at=?,note=?,reply_text=?
		WHERE record_id=? AND bot_id=? AND work_id=? AND trigger_message_id=? AND replied_at=0`,
		m.Status, m.SentMessageID, m.RepliedAt, m.Note, m.ReplyText, m.RecordID, m.BotID, m.WorkID, m.TriggerMessageID)
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil || n == 0 {
		return err
	}
	if m.SentMessageID != "" && m.RepliedAt > 0 {
		if _, err = tx.Exec(`UPDATE work_sessions SET sent_message_id=? WHERE work_id=? AND bot_id=? AND status!='closed'`, m.SentMessageID, m.WorkID, m.BotID); err != nil {
			return err
		}
	}
	if m.CompletedAt > 0 && m.RepliedAt > 0 {
		if _, err = tx.Exec(`UPDATE session_history SET delivered=1,reply=?,seq=(SELECT coalesce(max(seq),0)+1 FROM session_history) WHERE message_id=? AND work_id=? AND recalled=0 AND conversation_id=?`, m.MemoryEntry.Reply, m.TriggerMessageID, m.WorkID, m.MainConversation); err != nil {
			return err
		}
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	s.Publish("message_saved", m.RecordID)
	if m.SentMessageID != "" {
		s.Publish("work_item_updated", m.WorkID)
	}
	return nil
}

func (s *Store) CountMessages() int {
	var cnt int
	_ = s.db.QueryRow(reviewCTE(false) + `SELECT COUNT(*) FROM (SELECT 1 FROM review GROUP BY ` + reviewGroup + `)`).Scan(&cnt)
	return cnt
}

// 审批拒绝或失效后更新原申请，不创建第二轮对话。
func (s *Store) CancelPendingWrite(approvalID string) {
	if strings.TrimSpace(approvalID) == "" {
		return
	}
	res, err := s.db.Exec(`UPDATE conversation_turns SET status='cancelled',note='写入审批已结束，未执行操作',reply_text='' WHERE approval_id=? AND status='pending_approval'`, approvalID)
	if err == nil {
		if n, _ := res.RowsAffected(); n > 0 {
			s.Publish("message_updated", map[string]any{"approval_id": approvalID, "status": "cancelled"})
		}
	}
}

// --- Work Items ---

type WorkItem struct {
	WorkID          string         `json:"work_id"`
	Title           string         `json:"title"`
	Workspace       string         `json:"workspace"`
	ProjectPath     string         `json:"project_path"`
	Backend         string         `json:"backend"`
	Access          string         `json:"access"`
	SessionID       string         `json:"session_id"`
	Engine          string         `json:"engine"`
	WorktreeKey     string         `json:"worktree_key"`
	TakenOver       bool           `json:"taken_over"`
	SourceChatID    string         `json:"source_chat_id"`
	SourceChatName  string         `json:"source_chat_name"`
	SourceThreadKey string         `json:"source_thread_key"`
	RequesterOpenID string         `json:"requester_open_id"`
	SentMessageID   string         `json:"sent_message_id"`
	VisibilityScope string         `json:"visibility_scope"`
	Summary         string         `json:"summary"`
	RawContext      map[string]any `json:"raw_context"`
	Status          string         `json:"status"`
	CreatedAt       float64        `json:"created_at"`
	UpdatedAt       float64        `json:"updated_at"`
	BotID           string         `json:"bot_id"`
}

func (s *Store) CreateWorkItem(w WorkItem) (WorkItem, error) {
	if w.WorkID == "" {
		w.WorkID = newShortID("W")
	}
	if w.BotID == "" {
		return WorkItem{}, fmt.Errorf("缺少机器人标识")
	}
	if w.Workspace == "" {
		w.Workspace = "work"
	}
	if w.Backend == "" {
		w.Backend = "local"
	}
	if w.Status == "" {
		w.Status = "running"
	}
	now := nowFloat()
	if w.CreatedAt == 0 {
		w.CreatedAt = now
	}
	w.UpdatedAt = now
	if w.RawContext == nil {
		w.RawContext = map[string]any{}
	}
	rcBytes, _ := json.Marshal(w.RawContext)
	taken := 0
	if w.TakenOver {
		taken = 1
	}
	_, err := s.db.Exec(`INSERT INTO work_sessions (
		work_id, title, workspace, project_path, backend, access, session_id,
		engine, worktree_key, taken_over, source_chat_id, source_chat_name,
		source_thread_key, requester_open_id, sent_message_id, visibility_scope,
		summary, raw_context_json, status, created_at, updated_at, bot_id
	) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		w.WorkID, w.Title, w.Workspace, w.ProjectPath, w.Backend, w.Access, w.SessionID,
		w.Engine, w.WorktreeKey, taken, w.SourceChatID, w.SourceChatName,
		w.SourceThreadKey, w.RequesterOpenID, w.SentMessageID, w.VisibilityScope,
		w.Summary, string(rcBytes), w.Status, w.CreatedAt, w.UpdatedAt, w.BotID,
	)
	if err == nil {
		s.Publish("work_item_created", w.WorkID)
	}
	return w, err
}

func scanWorkItem(scanner interface{ Scan(...any) error }) (WorkItem, error) {
	var w WorkItem
	var taken int
	var rcJSON string
	err := scanner.Scan(
		&w.WorkID, &w.Title, &w.Workspace, &w.ProjectPath, &w.Backend, &w.Access, &w.SessionID,
		&w.Engine, &w.WorktreeKey, &taken, &w.SourceChatID, &w.SourceChatName,
		&w.SourceThreadKey, &w.RequesterOpenID, &w.SentMessageID, &w.VisibilityScope,
		&w.Summary, &rcJSON, &w.Status, &w.CreatedAt, &w.UpdatedAt, &w.BotID,
	)
	if err != nil {
		return w, err
	}
	w.TakenOver = taken != 0
	w.RawContext = map[string]any{}
	_ = json.Unmarshal([]byte(rcJSON), &w.RawContext)
	return w, nil
}

const workTakenOver = `(status NOT IN ('closed','cancelled') AND (taken_over=1 OR status='taken_over'))`

const workItemCols = `work_id, title, workspace, project_path, backend, access, session_id,
	engine, worktree_key, ` + workTakenOver + `, source_chat_id, source_chat_name,
	source_thread_key, requester_open_id, sent_message_id, visibility_scope,
	summary, raw_context_json, status, created_at, updated_at, bot_id`

func (s *Store) GetWorkItem(workID string) (*WorkItem, error) {
	row := s.db.QueryRow(`SELECT `+workItemCols+` FROM work_sessions WHERE work_id = ?`, workID)
	w, err := scanWorkItem(row)
	if err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, err
	}
	return &w, nil
}

// 私聊按会话重置，群聊只处理已定位的事项和该话题的记忆。
func (s *Store) ResetTopic(botID, chatID, thread, workID string, wholeDM bool) error {
	if chatID == "" || (!wholeDM && workID == "" && thread == "") {
		return fmt.Errorf("缺少重置目标")
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if wholeDM || workID != "" {
		res, err := tx.Exec(`UPDATE work_sessions SET status='closed',taken_over=0,backend='local',updated_at=?
			WHERE bot_id=? AND source_chat_id=? AND status NOT IN ('closed','taken_over') AND taken_over=0 AND ((? AND visibility_scope='owner_only') OR work_id=?)`,
			nowFloat(), botID, chatID, wholeDM, workID)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); !wholeDM && n == 0 {
			return fmt.Errorf("事项已失效")
		}
	}
	if _, err = tx.Exec(`UPDATE conversation_turns SET in_context=0 WHERE bot_id=? AND chat_id=? AND in_context=1
		AND (? OR (?<>'' AND work_id=?) OR (?<>'' AND thread_key=? AND work_id=''))`, botID, chatID, wholeDM, workID, workID, thread, thread); err != nil {
		return err
	}
	if _, err = tx.Exec(`UPDATE conversation_turns SET status='cancelled',note='原话题已关闭'
	 WHERE bot_id=? AND chat_id=? AND work_id=? AND group_request<>'' AND status='running'`, botID, chatID, workID); err != nil {
		return err
	}
	// 主动回查平台历史时也要尊重 /new，包括服务重启之后。
	if _, err = tx.Exec(`INSERT OR REPLACE INTO history_resets(bot_id,chat_id,thread_key,reset_ms) VALUES(?,?,?,?)`,
		botID, chatID, thread, time.Now().UnixMilli()); err != nil {
		return err
	}
	if err = tx.Commit(); err == nil {
		s.Publish("work_item_updated", nil)
	}
	return err
}

type WorkItemPatch struct {
	Status               *string
	Access               *string
	Summary              *string
	SessionID            *string
	Engine               *string
	SentMessageID        *string
	TakenOver            *bool
	ForceReleaseTakeover bool
	RawContext           map[string]any
}

func (s *Store) UpdateWorkItem(workID string, p WorkItemPatch) (*WorkItem, error) {
	sets := []string{"updated_at = ?"}
	args := []any{nowFloat()}
	takeoverActive := p.TakenOver != nil && *p.TakenOver
	if p.Status != nil {
		if takeoverActive || p.ForceReleaseTakeover {
			sets = append(sets, "status = ?")
		} else {
			sets = append(sets, "status = CASE WHEN taken_over = 1 THEN 'taken_over' ELSE ? END")
		}
		args = append(args, *p.Status)
	}
	if p.Access != nil {
		sets = append(sets, "access = ?")
		args = append(args, *p.Access)
	}
	if p.Summary != nil {
		if takeoverActive || p.ForceReleaseTakeover {
			sets = append(sets, "summary = ?")
		} else {
			sets = append(sets, "summary = CASE WHEN taken_over = 1 THEN summary ELSE ? END")
		}
		args = append(args, *p.Summary)
	}
	if p.SessionID != nil {
		sets = append(sets, "session_id = ?")
		args = append(args, *p.SessionID)
	}
	if p.Engine != nil {
		sets = append(sets, "engine = ?")
		args = append(args, *p.Engine)
	}
	if p.SentMessageID != nil {
		sets = append(sets, "sent_message_id = ?")
		args = append(args, *p.SentMessageID)
	}
	if p.ForceReleaseTakeover {
		sets = append(sets, "taken_over = 0", "backend = 'local'")
	} else if p.TakenOver != nil {
		v := 0
		if *p.TakenOver {
			v = 1
			sets = append(sets, "backend = 'orca'")
		}
		sets = append(sets, "taken_over = CASE WHEN taken_over = 1 THEN 1 ELSE ? END")
		args = append(args, v)
	}
	if p.RawContext != nil {
		b, _ := json.Marshal(p.RawContext)
		sets = append(sets, "raw_context_json = ?")
		args = append(args, string(b))
	}
	args = append(args, workID)
	// /new 可与执行、接管或交回并发，最终写入时再次检查话题是否关闭。
	res, err := s.db.Exec(`UPDATE work_sessions SET `+strings.Join(sets, ", ")+` WHERE work_id=? AND status!='closed'`, args...)
	if err != nil {
		return nil, err
	}
	if n, err := res.RowsAffected(); err != nil {
		return nil, err
	} else if n == 0 {
		return nil, fmt.Errorf("事项不存在或话题已关闭")
	}
	if takeoverActive || p.ForceReleaseTakeover {
		kind := "takeover"
		if p.ForceReleaseTakeover {
			kind = "release"
		}
		if _, err := s.db.Exec("INSERT INTO work_session_events(work_id,kind,created_at) VALUES(?,?,?)", workID, kind, nowFloat()); err != nil {
			return nil, err
		}
	}
	item, err := s.GetWorkItem(workID)
	if err == nil && item != nil {
		s.Publish("work_item_updated", workID)
	}
	return item, err
}

type Approval struct {
	ActionID         string         `json:"action_id"`
	Status           string         `json:"status"`
	ActionType       string         `json:"action_type"` // "work_write" | "personal_write"
	RequesterOpenID  string         `json:"requester_open_id"`
	RequesterName    string         `json:"requester_name"`
	ChatID           string         `json:"chat_id"`
	ChatName         string         `json:"chat_name"`
	TriggerMessageID string         `json:"trigger_message_id"`
	Summary          string         `json:"summary"`
	Access           string         `json:"access"`
	RiskReason       string         `json:"risk_reason"`
	Payload          map[string]any `json:"payload"`
	CardMessageID    string         `json:"card_message_id"`
	DecidedBy        string         `json:"decided_by"`
	DecidedAt        *float64       `json:"decided_at"`
	ExpiresAt        float64        `json:"expires_at"`
	ResultText       string         `json:"result_text"`
	WorkID           string         `json:"work_id"`
	Backend          string         `json:"backend"`
	SessionID        string         `json:"session_id"`
	CreatedAt        float64        `json:"created_at"`
	BotID            string         `json:"bot_id"`
}

func (s *Store) CreateApproval(a Approval) (Approval, error) {
	a, err := insertApproval(s.db, a)
	if err == nil {
		s.Publish("approval_created", a)
	}
	return a, err
}

func insertApproval(db interface {
	Exec(string, ...any) (sql.Result, error)
}, a Approval) (Approval, error) {
	if a.ActionID == "" {
		a.ActionID = newShortID("A")
	}
	if a.Status == "" {
		a.Status = "pending"
	}
	if a.ActionType == "" {
		a.ActionType = "work_write"
	}
	if a.BotID == "" {
		return Approval{}, fmt.Errorf("缺少机器人标识")
	}
	now := nowFloat()
	if a.CreatedAt == 0 {
		a.CreatedAt = now
	}
	if a.ExpiresAt == 0 {
		a.ExpiresAt = now + 1800
	}
	if a.Payload == nil {
		a.Payload = map[string]any{}
	}
	pb, _ := json.Marshal(a.Payload)
	_, err := db.Exec(`INSERT INTO approvals (
		action_id, status, action_type, requester_open_id, requester_name,
		chat_id, chat_name, trigger_message_id, summary, access, risk_reason,
		payload_json, card_message_id, decided_by, decided_at, expires_at,
		result_text, work_id, backend, session_id, created_at, bot_id
	) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		a.ActionID, a.Status, a.ActionType, a.RequesterOpenID, a.RequesterName,
		a.ChatID, a.ChatName, a.TriggerMessageID, a.Summary, a.Access, a.RiskReason,
		string(pb), a.CardMessageID, a.DecidedBy, a.DecidedAt, a.ExpiresAt,
		a.ResultText, a.WorkID, a.Backend, a.SessionID, a.CreatedAt, a.BotID,
	)
	return a, err
}

func scanApproval(scanner interface{ Scan(...any) error }) (Approval, error) {
	var a Approval
	var pj string
	var decAt sql.NullFloat64
	err := scanner.Scan(
		&a.ActionID, &a.Status, &a.ActionType, &a.RequesterOpenID, &a.RequesterName,
		&a.ChatID, &a.ChatName, &a.TriggerMessageID, &a.Summary, &a.Access, &a.RiskReason,
		&pj, &a.CardMessageID, &a.DecidedBy, &decAt, &a.ExpiresAt,
		&a.ResultText, &a.WorkID, &a.Backend, &a.SessionID, &a.CreatedAt, &a.BotID,
	)
	if err != nil {
		return a, err
	}
	if decAt.Valid {
		v := decAt.Float64
		a.DecidedAt = &v
	}
	a.Payload = map[string]any{}
	_ = json.Unmarshal([]byte(pj), &a.Payload)
	return a, nil
}

const approvalCols = `action_id, status, action_type, requester_open_id, requester_name,
	chat_id, chat_name, trigger_message_id, summary, access, risk_reason,
	payload_json, card_message_id, decided_by, decided_at, expires_at,
	result_text, work_id, backend, session_id, created_at, bot_id`

func (s *Store) GetApproval(actionID string) (*Approval, error) {
	row := s.db.QueryRow(`SELECT `+approvalCols+` FROM approvals WHERE action_id = ?`, actionID)
	a, err := scanApproval(row)
	if err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, err
	}
	return &a, nil
}

func (s *Store) expireStaleApprovals() {
	_, _ = s.db.Exec(`UPDATE approvals SET status = 'expired' WHERE status = 'pending' AND expires_at > 0 AND expires_at <= ?`, nowFloat())
}

func (s *Store) ListApprovals(botID, status string, limit int) ([]Approval, error) {
	s.expireStaleApprovals()
	if limit <= 0 || limit > 200 {
		limit = 100
	}
	where := []string{"1=1"}
	args := []any{}
	if botID != "" {
		where = append(where, "bot_id = ?")
		args = append(args, botID)
	}
	if status != "" {
		where = append(where, "status = ?")
		args = append(args, status)
	}
	args = append(args, limit)
	rows, err := s.db.Query(`SELECT `+approvalCols+` FROM approvals WHERE `+strings.Join(where, " AND ")+` ORDER BY created_at DESC LIMIT ?`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]Approval, 0)
	for rows.Next() {
		a, err := scanApproval(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, nil
}

// 只有原平台消息标识唯一匹配当前机器人的待处理单据时才允许引用操作。
func (s *Store) PendingCardAction(botID, messageID string) (string, error) {
	if botID == "" || messageID == "" {
		return "", nil
	}
	var id string
	err := s.db.QueryRow(`SELECT COALESCE(MIN(id), '') FROM (
		SELECT action_id AS id FROM approvals WHERE bot_id=? AND card_message_id=? AND status='pending'
		UNION ALL
		SELECT draft_id FROM personal_drafts WHERE bot_id=? AND card_message_id=? AND status IN ('pending','approval_needed')
	) HAVING COUNT(*) <= 1`, botID, messageID, botID, messageID).Scan(&id)
	return id, err
}

func (s *Store) UpdateApprovalCard(actionID, cardMessageID string) error {
	_, err := s.db.Exec(`UPDATE approvals SET card_message_id = ? WHERE action_id = ?`, cardMessageID, actionID)
	return err
}

func (s *Store) UpdateApprovalResult(actionID, workID, resultText string) error {
	_, err := s.db.Exec(`UPDATE approvals SET work_id = CASE WHEN ? != '' THEN ? ELSE work_id END, result_text = CASE WHEN ? != '' THEN ? ELSE result_text END WHERE action_id = ?`,
		workID, workID, resultText, resultText, actionID)
	return err
}

func (s *Store) DecideApproval(actionID, newStatus, decidedBy, resultText, workID string) (*Approval, bool, error) {
	s.expireStaleApprovals()
	now := nowFloat()
	res, err := s.db.Exec(`UPDATE approvals SET status = ?, decided_by = ?, decided_at = ?, result_text = ?, work_id = CASE WHEN ? != '' THEN ? ELSE work_id END
		WHERE action_id = ? AND status = 'pending' AND (expires_at = 0 OR expires_at > ?)
		AND (?<>'approved' OR trigger_message_id='' OR NOT EXISTS (
		  SELECT 1 FROM approvals old WHERE old.bot_id=approvals.bot_id AND old.status='approved'
		  AND old.trigger_message_id=approvals.trigger_message_id AND old.action_type<>approvals.action_type
		  AND (old.chat_id=approvals.chat_id OR old.chat_id='dt:'||approvals.chat_id OR 'dt:'||old.chat_id=approvals.chat_id)
		  AND json_extract(old.payload_json,'$.approved_root')=json_extract(approvals.payload_json,'$.approved_root')
		  AND coalesce(json_extract(old.payload_json,'$.target'),json_extract(old.payload_json,'$.work_target'))=
		  coalesce(json_extract(approvals.payload_json,'$.target'),json_extract(approvals.payload_json,'$.work_target'))
		))`,
		newStatus, decidedBy, now, resultText, workID, workID, actionID, now, newStatus)
	if err != nil {
		return nil, false, err
	}
	n, _ := res.RowsAffected()
	a, err := s.GetApproval(actionID)
	if n > 0 && a != nil {
		s.Publish("approval_updated", a)
	}
	return a, n > 0, err
}

// 只撤销同账号、发起人和目标范围的机器人写入申请。托管审批不经过此路径。
func (s *Store) CancelPendingWorkApprovals(botID, chatID, sender, thread, workID string, wholeDM bool) (int, bool) {
	if botID == "" || chatID == "" || sender == "" {
		return 0, false
	}
	query := `SELECT a.action_id FROM approvals a JOIN conversation_turns t
		ON t.record_id=a.action_id AND t.bot_id=a.bot_id AND t.trigger_message_id=a.trigger_message_id
		WHERE a.action_type='work_write' AND a.status='pending' AND a.bot_id=? AND a.chat_id=?
		AND a.requester_open_id=? AND t.status='pending_approval'`
	args := []any{botID, chatID, sender}
	if !wholeDM {
		if workID != "" {
			query += " AND a.work_id=?"
			args = append(args, workID)
		} else {
			query += " AND t.thread_key=? LIMIT 2"
			args = append(args, thread)
		}
	}
	rows, err := s.db.Query(query, args...)
	if err != nil {
		return 0, true
	}
	var ids []string
	for rows.Next() {
		var id string
		if err = rows.Scan(&id); err != nil {
			break
		}
		ids = append(ids, id)
	}
	rows.Close()
	if err != nil || rows.Err() != nil || (!wholeDM && workID == "" && len(ids) > 1) {
		return 0, true
	}
	count := 0
	for _, id := range ids {
		if _, ok, _ := s.DecideApproval(id, "cancelled", sender, "请求已停止或重置，未执行写入", ""); ok {
			s.CancelPendingWrite(id)
			count++
		}
	}
	return count, false
}

func (s *Store) CountPendingApprovals(botID string) int {
	s.expireStaleApprovals()
	var cnt int
	if botID != "" {
		_ = s.db.QueryRow(`SELECT COUNT(*) FROM approvals WHERE bot_id = ? AND status = 'pending'`, botID).Scan(&cnt)
	} else {
		_ = s.db.QueryRow(`SELECT COUNT(*) FROM approvals WHERE status = 'pending'`).Scan(&cnt)
	}
	return cnt
}

// --- Todos ---

type Todo struct {
	TodoID           string         `json:"todo_id"`
	Title            string         `json:"title"`
	Note             string         `json:"note"`
	Priority         string         `json:"priority"`
	Status           string         `json:"status"`
	Workspace        string         `json:"workspace"`
	SourceChatID     string         `json:"source_chat_id"`
	SourceChatName   string         `json:"source_chat_name"`
	SourceChatType   string         `json:"source_chat_type"`
	TriggerMessageID string         `json:"trigger_message_id"`
	QuotedMessageID  string         `json:"quoted_message_id"`
	Context          map[string]any `json:"context"`
	LinkedSessionID  string         `json:"linked_session_id"`
	LaunchError      string         `json:"launch_error"`
	CreatedAt        float64        `json:"created_at"`
	UpdatedAt        float64        `json:"updated_at"`
	CompletedAt      *float64       `json:"completed_at"`
	BotID            string         `json:"bot_id"`
}

func (s *Store) CreateTodo(t Todo) (Todo, error) {
	if t.TodoID == "" {
		t.TodoID = newShortID("T")
	}
	if t.Priority == "" {
		t.Priority = "normal"
	}
	if t.Status == "" {
		t.Status = "open"
	}
	if t.Workspace == "" {
		t.Workspace = "work"
	}
	if t.SourceChatType == "" {
		t.SourceChatType = "manual"
	}
	now := nowFloat()
	t.CreatedAt = now
	t.UpdatedAt = now
	if t.Context == nil {
		t.Context = map[string]any{}
	}
	cb, _ := json.Marshal(t.Context)
	_, err := s.db.Exec(`INSERT INTO todos (
		todo_id, title, note, priority, status, workspace, source_chat_id, source_chat_name,
		source_chat_type, trigger_message_id, quoted_message_id, context_json,
		linked_session_id, launch_error, created_at, updated_at, completed_at, bot_id
	) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		t.TodoID, t.Title, t.Note, t.Priority, t.Status, t.Workspace, t.SourceChatID, t.SourceChatName,
		t.SourceChatType, t.TriggerMessageID, t.QuotedMessageID, string(cb),
		t.LinkedSessionID, t.LaunchError, t.CreatedAt, t.UpdatedAt, t.CompletedAt, t.BotID,
	)
	if err == nil {
		s.Publish("todo_created", t)
	}
	return t, err
}

func (s *Store) ListTodos(botID, status string, limit int) ([]Todo, error) {
	if limit <= 0 || limit > 200 {
		limit = 100
	}
	where := []string{"1=1"}
	args := []any{}
	if botID != "" {
		where = append(where, "bot_id = ?")
		args = append(args, botID)
	}
	if status == "active" {
		where = append(where, "status NOT IN ('done', 'archived')")
	} else if status != "" && status != "all" {
		where = append(where, "status = ?")
		args = append(args, status)
	}
	args = append(args, limit)
	rows, err := s.db.Query(`SELECT todo_id, title, note, priority, status, workspace, source_chat_id, source_chat_name,
		source_chat_type, trigger_message_id, quoted_message_id, context_json,
		linked_session_id, launch_error, created_at, updated_at, completed_at, bot_id
		FROM todos WHERE `+strings.Join(where, " AND ")+` ORDER BY created_at DESC LIMIT ?`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]Todo, 0)
	for rows.Next() {
		var t Todo
		var cj string
		var comp sql.NullFloat64
		if err := rows.Scan(
			&t.TodoID, &t.Title, &t.Note, &t.Priority, &t.Status, &t.Workspace, &t.SourceChatID, &t.SourceChatName,
			&t.SourceChatType, &t.TriggerMessageID, &t.QuotedMessageID, &cj,
			&t.LinkedSessionID, &t.LaunchError, &t.CreatedAt, &t.UpdatedAt, &comp, &t.BotID,
		); err != nil {
			return nil, err
		}
		if comp.Valid {
			v := comp.Float64
			t.CompletedAt = &v
		}
		t.Context = map[string]any{}
		_ = json.Unmarshal([]byte(cj), &t.Context)
		out = append(out, t)
	}
	return out, nil
}

func (s *Store) UpdateTodo(todoID string, title, note, priority, status, linkedSessionID *string) error {
	sets := []string{"updated_at = ?"}
	args := []any{nowFloat()}
	if title != nil {
		sets = append(sets, "title = ?")
		args = append(args, *title)
	}
	if note != nil {
		sets = append(sets, "note = ?")
		args = append(args, *note)
	}
	if priority != nil {
		sets = append(sets, "priority = ?")
		args = append(args, *priority)
	}
	if status != nil {
		sets = append(sets, "status = ?")
		args = append(args, *status)
		if *status == "done" {
			sets = append(sets, "completed_at = ?")
			args = append(args, nowFloat())
		}
	}
	if linkedSessionID != nil {
		sets = append(sets, "linked_session_id = ?")
		args = append(args, *linkedSessionID)
	}
	args = append(args, todoID)
	_, err := s.db.Exec(`UPDATE todos SET `+strings.Join(sets, ", ")+` WHERE todo_id = ?`, args...)
	if err == nil {
		s.Publish("todo_updated", map[string]any{"todo_id": todoID})
	}
	return err
}

func (s *Store) DeleteTodo(todoID string) error {
	_, err := s.db.Exec(`DELETE FROM todos WHERE todo_id = ?`, todoID)
	if err == nil {
		s.Publish("todo_deleted", map[string]any{"todo_id": todoID})
	}
	return err
}

func (s *Store) DeleteDoneTodos(botID string) (int64, error) {
	var (
		res sql.Result
		err error
	)
	if botID != "" {
		res, err = s.db.Exec(`DELETE FROM todos WHERE bot_id = ? AND status IN ('done', 'archived')`, botID)
	} else {
		res, err = s.db.Exec(`DELETE FROM todos WHERE status IN ('done', 'archived')`)
	}
	if err != nil {
		return 0, err
	}
	n, _ := res.RowsAffected()
	if n > 0 {
		s.Publish("todo_deleted", map[string]any{"clear_done": true, "deleted": n})
	}
	return n, nil
}

func (s *Store) CountOpenTodos(botID string) int {
	var cnt int
	if botID != "" {
		_ = s.db.QueryRow(`SELECT COUNT(*) FROM todos WHERE bot_id = ? AND status NOT IN ('done', 'archived')`, botID).Scan(&cnt)
	} else {
		_ = s.db.QueryRow(`SELECT COUNT(*) FROM todos WHERE status NOT IN ('done', 'archived')`).Scan(&cnt)
	}
	return cnt
}
