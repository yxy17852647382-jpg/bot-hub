// Package session 提供持久化入站消息队列与调度状态流转。
// 生命周期与取消语义裁剪移植自上游 cc-connect (core/engine.go, MIT License)，
// 以 SQLite 单连接持久化替代内存 interactiveState.pendingMessages 队列。
package session

import (
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
)

// 入站调度状态常量。
const (
	StatusQueued      = "queued"
	StatusRouting     = "routing"
	StatusWaiting     = "waiting"
	StatusRunning     = "running"
	StatusWriting     = "writing"
	StatusDelivering  = "delivering"
	StatusApproval    = "approval"
	StatusInterrupted = "interrupted"
	StatusCancelled   = "cancelled"
)

var (
	// ErrInvalidPending 表示入站队列项缺少必填标识。
	ErrInvalidPending = errors.New("invalid pending message")
	// ErrPendingNotFound 表示目标入站消息不在队列中（可能已完成或被清理）。
	ErrPendingNotFound = errors.New("pending message not found")
	// ErrPendingCancelled 表示入站消息已取消或已中断，禁止继续进入执行或写入阶段。
	ErrPendingCancelled = errors.New("pending message already cancelled")
)

// Pending 表示一条持久化的入站待处理消息记录。
// Payload 为入口层准备的脱敏安全 JSON，本层仅做透传存储不做业务解析。
type Pending struct {
	BotID          string  `json:"bot_id"`
	ChatID         string  `json:"chat_id"`
	MessageID      string  `json:"message_id"`
	ConversationID string  `json:"conversation_id"`
	WorkID         string  `json:"work_id"`
	Status         string  `json:"status"`
	Payload        string  `json:"payload"`
	CreatedAt      float64 `json:"created_at"`
}

const runtimeSchemaSQL = `
CREATE TABLE IF NOT EXISTS session_inbound_queue (
	seq INTEGER PRIMARY KEY AUTOINCREMENT,
	bot_id TEXT NOT NULL DEFAULT '',
	chat_id TEXT NOT NULL DEFAULT '',
	message_id TEXT NOT NULL DEFAULT '',
	conversation_id TEXT NOT NULL DEFAULT '',
	work_id TEXT NOT NULL DEFAULT '',
	status TEXT NOT NULL DEFAULT 'queued',
	payload TEXT NOT NULL DEFAULT '',
	created_at REAL NOT NULL DEFAULT 0,
	updated_at REAL NOT NULL DEFAULT 0
);
CREATE UNIQUE INDEX IF NOT EXISTS uniq_session_inbound_bot_msg
	ON session_inbound_queue (bot_id, message_id);
CREATE INDEX IF NOT EXISTS idx_session_queue_by_conv ON session_inbound_queue(conversation_id,status);
CREATE INDEX IF NOT EXISTS idx_session_inbound_status_seq
	ON session_inbound_queue (status, seq);

CREATE TABLE IF NOT EXISTS session_native_bindings (
	conversation_id TEXT NOT NULL DEFAULT '',
	work_id TEXT NOT NULL DEFAULT '',
	binding_key TEXT NOT NULL DEFAULT '',
	native_id TEXT NOT NULL DEFAULT '',
	synced_at REAL NOT NULL DEFAULT 0,
	PRIMARY KEY (conversation_id, work_id, binding_key)
);
CREATE INDEX IF NOT EXISTS idx_session_native_bindings_work
	ON session_native_bindings (work_id);
`

// InitRuntime 初始化入站持久化队列与原生绑定两张运行时表。
func (m *Manager) InitRuntime() error {
	if m == nil || m.db == nil {
		return errors.New("nil session manager")
	}
	if _, err := m.db.Exec(runtimeSchemaSQL); err != nil {
		return fmt.Errorf("init session runtime schema: %w", err)
	}
	for _, def := range []string{"consumed_seq INTEGER NOT NULL DEFAULT 0", "consumed_message TEXT NOT NULL DEFAULT ''"} {
		if _, err := m.db.Exec("ALTER TABLE session_native_bindings ADD COLUMN " + def); err != nil && !strings.Contains(err.Error(), "duplicate column name") {
			return err
		}
	}
	return nil
}

func nowSeconds() float64 {
	return float64(time.Now().UnixNano()) / 1e9
}

// Enqueue 在外部接收事务中原子写入一条入站消息（bot_id + message_id 唯一，seq 自增保序）。
func Enqueue(tx *sql.Tx, p Pending) error {
	if tx == nil {
		return errors.New("nil sql transaction")
	}
	p.BotID = strings.TrimSpace(p.BotID)
	p.ChatID = strings.TrimSpace(p.ChatID)
	p.MessageID = strings.TrimSpace(p.MessageID)
	p.ConversationID = strings.TrimSpace(p.ConversationID)
	p.WorkID = strings.TrimSpace(p.WorkID)
	p.Status = strings.TrimSpace(p.Status)
	if p.BotID == "" || p.MessageID == "" {
		return ErrInvalidPending
	}
	if p.Status == "" {
		p.Status = StatusQueued
	}
	now := p.CreatedAt
	if now <= 0 {
		now = nowSeconds()
	}
	_, err := tx.Exec(`
		INSERT INTO session_inbound_queue (
			bot_id, chat_id, message_id, conversation_id, work_id, status, payload, created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, p.BotID, p.ChatID, p.MessageID, p.ConversationID, p.WorkID, p.Status, p.Payload, now, now)
	if err != nil {
		return fmt.Errorf("enqueue inbound message: %w", err)
	}
	return nil
}

func isCancelledState(status string) bool {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case StatusCancelled, "canceled":
		return true
	default:
		return false
	}
}

func isWriteOrExecuteState(status string) bool {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case StatusRunning, StatusWriting, StatusDelivering, StatusApproval:
		return true
	default:
		return false
	}
}

// Stage 推进指定消息的调度状态，并在 conv/work 非空时同步更新关联归属。
// 参考上游 cc-connect core/engine.go removeQueuedMessageByID (MIT) 的取消拦截语义：
// 若当前记录已被标记为取消（或已从队列移除），拒绝进入 running/writing/delivering/approval 等执行写状态。
func (m *Manager) Stage(bot, mid, conv, work, state string) error {
	if m == nil || m.db == nil {
		return errors.New("nil session manager")
	}
	bot = strings.TrimSpace(bot)
	mid = strings.TrimSpace(mid)
	conv = strings.TrimSpace(conv)
	work = strings.TrimSpace(work)
	state = strings.TrimSpace(state)
	if bot == "" || mid == "" || state == "" {
		return ErrInvalidPending
	}

	tx, err := m.db.Begin()
	if err != nil {
		return fmt.Errorf("begin stage tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var curStatus string
	err = tx.QueryRow(`
		SELECT status FROM session_inbound_queue WHERE bot_id = ? AND message_id = ?
	`, bot, mid).Scan(&curStatus)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrPendingNotFound
	}
	if err != nil {
		return fmt.Errorf("query inbound status: %w", err)
	}

	// 已取消（或已中断后尝试重新启动写）时拦截跳转，防止取消后仍启动底层写操作。
	if isCancelledState(curStatus) && !isCancelledState(state) {
		return ErrPendingCancelled
	}
	if curStatus == StatusInterrupted && isWriteOrExecuteState(state) {
		return ErrPendingCancelled
	}

	now := nowSeconds()
	_, err = tx.Exec(`
		UPDATE session_inbound_queue
		SET conversation_id = CASE WHEN ? <> '' THEN ? ELSE conversation_id END,
		    work_id         = CASE WHEN ? <> '' THEN ? ELSE work_id END,
		    status          = ?,
		    updated_at      = ?
		WHERE bot_id = ? AND message_id = ?
	`, conv, conv, work, work, state, now, bot, mid)
	if err != nil {
		return fmt.Errorf("update inbound stage: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit stage tx: %w", err)
	}
	return nil
}

// Finish 在消息完成处理或确认移除后清理队列记录。
// 移植自 cc-connect core/engine.go removeQueuedMessageByID (MIT)。
func (m *Manager) Finish(bot, mid string) error {
	if m == nil || m.db == nil {
		return errors.New("nil session manager")
	}
	bot = strings.TrimSpace(bot)
	mid = strings.TrimSpace(mid)
	if bot == "" || mid == "" {
		return ErrInvalidPending
	}
	if _, err := m.db.Exec(`
		DELETE FROM session_inbound_queue WHERE bot_id = ? AND message_id = ?
	`, bot, mid); err != nil {
		return fmt.Errorf("finish inbound message: %w", err)
	}
	return nil
}

// Pending 按入站 seq 正序返回待处理队列项；bot 为空时返回全部机器人的记录。
func (m *Manager) Pending(bot string) ([]Pending, error) {
	if m == nil || m.db == nil {
		return nil, errors.New("nil session manager")
	}
	bot = strings.TrimSpace(bot)

	var (
		rows *sql.Rows
		err  error
	)
	if bot == "" {
		rows, err = m.db.Query(`
			SELECT bot_id, chat_id, message_id, conversation_id, work_id, status, payload, created_at
			FROM session_inbound_queue
			ORDER BY seq ASC
		`)
	} else {
		rows, err = m.db.Query(`
			SELECT bot_id, chat_id, message_id, conversation_id, work_id, status, payload, created_at
			FROM session_inbound_queue
			WHERE bot_id = ?
			ORDER BY seq ASC
		`, bot)
	}
	if err != nil {
		return nil, fmt.Errorf("query pending messages: %w", err)
	}
	defer rows.Close()

	return scanPendingRows(rows)
}

// Recover 在进程启动时执行崩溃恢复事务：
// 1. 先按入站 seq 正序读取原本处于 queued/waiting/routing 且 payload 非空的可安全重放项（保留原行供后续 Finish）；
// 2. 将所有非 queued/waiting/routing 状态（含 running/writing/delivering/approval 等已执行或状态不明项）统一改为 interrupted，绝不自动重播。
func (m *Manager) Recover() ([]Pending, error) {
	if m == nil || m.db == nil {
		return nil, errors.New("nil session manager")
	}

	tx, err := m.db.Begin()
	if err != nil {
		return nil, fmt.Errorf("begin recover tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	rows, err := tx.Query(`
		SELECT bot_id, chat_id, message_id, conversation_id, work_id, status, payload, created_at
		FROM session_inbound_queue
		WHERE status IN (?, ?, ?) AND TRIM(payload) <> ''
		ORDER BY seq ASC
	`, StatusQueued, StatusWaiting, StatusRouting)
	if err != nil {
		return nil, fmt.Errorf("query recoverable messages: %w", err)
	}
	recoverable, scanErr := scanPendingRows(rows)
	_ = rows.Close()
	if scanErr != nil {
		return nil, scanErr
	}

	now := nowSeconds()
	if _, err := tx.Exec(`
		UPDATE session_inbound_queue
		SET status = ?, updated_at = ?
		WHERE status NOT IN (?, ?, ?) OR trim(payload)=''
	`, StatusInterrupted, now, StatusQueued, StatusWaiting, StatusRouting); err != nil {
		return nil, fmt.Errorf("mark non-recoverable messages interrupted: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit recover tx: %w", err)
	}
	return recoverable, nil
}

func scanPendingRows(rows *sql.Rows) ([]Pending, error) {
	var list []Pending
	for rows.Next() {
		var p Pending
		if err := rows.Scan(
			&p.BotID,
			&p.ChatID,
			&p.MessageID,
			&p.ConversationID,
			&p.WorkID,
			&p.Status,
			&p.Payload,
			&p.CreatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan pending message: %w", err)
		}
		list = append(list, p)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate pending messages: %w", err)
	}
	return list, nil
}
