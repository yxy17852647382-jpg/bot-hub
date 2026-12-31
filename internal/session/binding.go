// Package session 管理会话与工作之上的底层 Agent 原生会话 ID 绑定。
// 绑定更新与失效语义裁剪移植自上游 cc-connect (core/session.go SetAgentSessionID / clearFailedResume, MIT License)，
// 以 SQLite 持久化表替代内存 AgentSessionID 字段，不扫描历史文件、不依赖外部包。
package session

import (
	"database/sql"
	"errors"
	"fmt"
	"strings"
)

var (
	// ErrInvalidBinding 表示原生绑定参数缺失必填字段。
	ErrInvalidBinding = errors.New("invalid native binding")
	// ErrInvalidInvalidateTarget 表示失效原生绑定时未指定任何会话或工作条件。
	ErrInvalidInvalidateTarget = errors.New("conversation_id or work_id required to invalidate bindings")
)

// Cursor 排除上次原生执行本身产生的那轮记录，同时保留执行期间新送达的消息。
type Cursor struct {
	Seq     int64
	Message string
}

// Binding 表示某个会话与挂载工作在特定隔离 Key 下的底层原生会话绑定。
// Key 由调用方拼装完整隔离条件（如引擎类型、工作目录、沙箱/配置指纹等）。
type Binding struct {
	Cursor         Cursor  `json:"cursor"`
	ConversationID string  `json:"conversation_id"`
	WorkID         string  `json:"work_id"`
	Key            string  `json:"key"`
	NativeID       string  `json:"native_id"`
	SyncedAt       float64 `json:"synced_at"`
}

// LoadBinding 查询指定未归档会话与当前仍挂载在该会话下的工作的原生绑定。
// 若未找到、会话已归档或工作已不再归属该会话，均返回零值 Binding 与 nil error。
func (m *Manager) LoadBinding(conv, work, key string) (Binding, error) {
	if m == nil || m.db == nil {
		return Binding{}, errors.New("nil session manager")
	}
	conv = strings.TrimSpace(conv)
	work = strings.TrimSpace(work)
	key = strings.TrimSpace(key)
	if conv == "" || work == "" || key == "" {
		return Binding{}, ErrInvalidBinding
	}

	var b Binding
	err := m.db.QueryRow(`
		SELECT b.conversation_id, b.work_id, b.binding_key, b.native_id, b.synced_at,b.consumed_seq,b.consumed_message
		FROM session_native_bindings b
		INNER JOIN session_conversations c
			ON c.id = b.conversation_id AND c.archived = 0
		INNER JOIN session_works w
			ON w.work_id = b.work_id AND w.conversation_id = b.conversation_id
		WHERE b.conversation_id = ? AND b.work_id = ? AND b.binding_key = ?
	`, conv, work, key).Scan(&b.ConversationID, &b.WorkID, &b.Key, &b.NativeID, &b.SyncedAt, &b.Cursor.Seq, &b.Cursor.Message)
	if errors.Is(err, sql.ErrNoRows) {
		return Binding{}, nil
	}
	if err != nil {
		return Binding{}, fmt.Errorf("load native binding: %w", err)
	}
	return b, nil
}

// SaveBinding 校验会话存在且未归档、工作当前归属该会话后，幂等写入原生绑定。
// 移植自 cc-connect core/session.go SetAgentSessionID (MIT)。
func (m *Manager) SaveBinding(b Binding) error {
	if m == nil || m.db == nil {
		return errors.New("nil session manager")
	}
	b.ConversationID = strings.TrimSpace(b.ConversationID)
	b.WorkID = strings.TrimSpace(b.WorkID)
	b.Key = strings.TrimSpace(b.Key)
	b.NativeID = strings.TrimSpace(b.NativeID)
	if b.ConversationID == "" || b.WorkID == "" || b.Key == "" || b.NativeID == "" {
		return ErrInvalidBinding
	}

	tx, err := m.db.Begin()
	if err != nil {
		return fmt.Errorf("begin save binding tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var archived int
	err = tx.QueryRow(`
		SELECT archived FROM session_conversations WHERE id = ?
	`, b.ConversationID).Scan(&archived)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return fmt.Errorf("check conversation for binding: %w", err)
	}
	if archived != 0 {
		return ErrArchived
	}

	var ownerConvID string
	err = tx.QueryRow(`
		SELECT conversation_id FROM session_works WHERE work_id = ?
	`, b.WorkID).Scan(&ownerConvID)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return fmt.Errorf("check work ownership for binding: %w", err)
	}
	if ownerConvID != b.ConversationID {
		return ErrWorkBoundElsewhere
	}

	// CC InvalidateForAgent：切回旧引擎也不能再次拾取已离开的绑定。
	if _, err = tx.Exec("DELETE FROM session_native_bindings WHERE conversation_id=? AND work_id=? AND binding_key<>?", b.ConversationID, b.WorkID, b.Key); err != nil {
		return err
	}
	syncedAt := b.SyncedAt
	if syncedAt <= 0 {
		syncedAt = nowSeconds()
	}
	_, err = tx.Exec(`
		INSERT INTO session_native_bindings (
			conversation_id, work_id, binding_key, native_id, synced_at,consumed_seq,consumed_message
		) VALUES (?, ?, ?, ?, ?,?,?)
		ON CONFLICT (conversation_id, work_id, binding_key) DO UPDATE SET
			native_id = excluded.native_id,
			synced_at = excluded.synced_at,consumed_seq=excluded.consumed_seq,consumed_message=excluded.consumed_message
	`, b.ConversationID, b.WorkID, b.Key, b.NativeID, syncedAt, b.Cursor.Seq, b.Cursor.Message)
	if err != nil {
		return fmt.Errorf("upsert native binding: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit save binding tx: %w", err)
	}
	return nil
}

// Invalidate 按会话、工作或两者组合（AND）清理失效的原生绑定；禁止 conv 与 work 同时为空。
// 移植自 cc-connect core/session.go clearFailedResume (MIT) 的绑定失效语义。
func (m *Manager) Invalidate(conv, work string) error {
	if m == nil || m.db == nil {
		return errors.New("nil session manager")
	}
	conv = strings.TrimSpace(conv)
	work = strings.TrimSpace(work)
	if conv == "" && work == "" {
		return ErrInvalidInvalidateTarget
	}

	var err error
	switch {
	case conv != "" && work != "":
		_, err = m.db.Exec(`
			DELETE FROM session_native_bindings WHERE conversation_id = ? AND work_id = ?
		`, conv, work)
	case conv != "":
		_, err = m.db.Exec(`
			DELETE FROM session_native_bindings WHERE conversation_id = ?
		`, conv)
	default:
		_, err = m.db.Exec(`
			DELETE FROM session_native_bindings WHERE work_id = ?
		`, work)
	}
	if err != nil {
		return fmt.Errorf("invalidate native bindings: %w", err)
	}
	return nil
}

// 个人托管的原生会话可能被下一轮草稿改写。使用前原子摘除，只有原文代发成功后才能再次绑定。
func (m *Manager) TakePersonalBinding(conv, work, key string) (Binding, error) {
	var b Binding
	err := m.db.QueryRow(`DELETE FROM session_native_bindings
		WHERE conversation_id=? AND work_id=? AND binding_key=?
		AND EXISTS (SELECT 1 FROM session_conversations c JOIN session_works w ON c.id=w.conversation_id
		    WHERE c.id=? AND c.archived=0 AND c.source LIKE 'personal:%' AND w.work_id=?)
		AND work_id=(SELECT work_id FROM session_history WHERE conversation_id=? AND delivered=1 AND recalled=0 AND work_id<>'' ORDER BY seq DESC LIMIT 1)
		RETURNING native_id,consumed_seq,consumed_message`, conv, work, key, conv, work, conv).Scan(&b.NativeID, &b.Cursor.Seq, &b.Cursor.Message)
	if errors.Is(err, sql.ErrNoRows) {
		return Binding{}, nil
	}
	return b, err
}

// 主会话复用原生绑定表，空工作号只属于主模型。首次分配时生成代次，撤回、归档和重置后旧请求不能写回。
func (m *Manager) MainBinding(sc Scope, id, key string, personal bool) (Binding, error) {
	if key == "" || strings.HasPrefix(sc.Source, "personal:") != personal {
		return Binding{}, ErrInvalidBinding
	}
	c, err := m.Get(sc, id)
	if err != nil {
		return Binding{}, err
	}
	if c == nil || c.Archived {
		return Binding{}, ErrNotFound
	}
	b := Binding{ConversationID: id, Key: key}
	if _, err = m.db.Exec("DELETE FROM session_native_bindings WHERE conversation_id=? AND work_id='' AND binding_key<>?", id, key); err != nil {
		return b, err
	}
	if personal {
		// 草稿独占原生上下文，只有原文确认发送后才允许下一次取用。
		err = m.db.QueryRow(`DELETE FROM session_native_bindings WHERE conversation_id=? AND work_id='' AND binding_key=? RETURNING native_id`, id, key).Scan(&b.NativeID)
		if errors.Is(err, sql.ErrNoRows) {
			err = nil
		}
		return b, err
	}
	_, err = m.db.Exec(`INSERT OR IGNORE INTO session_native_bindings(conversation_id,work_id,binding_key,native_id,synced_at)
	SELECT id,'',?,'',? FROM session_conversations WHERE id=? AND archived=0`, key, nowSeconds(), id)
	if err != nil {
		return Binding{}, err
	}
	err = m.db.QueryRow(`SELECT native_id,synced_at,consumed_seq,consumed_message FROM session_native_bindings WHERE conversation_id=? AND work_id='' AND binding_key=?`, id, key).Scan(&b.NativeID, &b.SyncedAt, &b.Cursor.Seq, &b.Cursor.Message)
	return b, err
}

func (m *Manager) SaveMain(b Binding) error {
	if b.ConversationID == "" || b.Key == "" || b.NativeID == "" || b.WorkID != "" {
		return ErrInvalidBinding
	}
	var res sql.Result
	var err error
	if b.SyncedAt == 0 {
		res, err = m.db.Exec(`INSERT OR REPLACE INTO session_native_bindings(conversation_id,work_id,binding_key,native_id,synced_at)
		SELECT id,'',?,?,? FROM session_conversations WHERE id=? AND archived=0 AND source LIKE 'personal:%'`, b.Key, b.NativeID, nowSeconds(), b.ConversationID)
	} else {
		res, err = m.db.Exec(`UPDATE session_native_bindings SET native_id=? WHERE conversation_id=? AND work_id='' AND binding_key=? AND synced_at=?`, b.NativeID, b.ConversationID, b.Key, b.SyncedAt)
	}
	if err != nil {
		return err
	}
	if n, e := res.RowsAffected(); e != nil || n != 1 {
		return ErrInvalidBinding
	}
	return nil
}
