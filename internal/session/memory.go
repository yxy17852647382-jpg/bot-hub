package session

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"unicode"
)

var (
	// ErrMemoryForbidden 无权限访问会话记忆
	ErrMemoryForbidden = errors.New("session: forbidden")
	// ErrMemoryArchived 已归档会话禁止读写记忆
	ErrMemoryArchived = errors.New("session: archived")
)

// Entry 单轮已脱敏工作记忆条目
type Entry struct {
	Seq       int64   `json:"seq"`
	MessageID string  `json:"message_id"`
	WorkID    string  `json:"work_id"`
	Request   string  `json:"request"`
	Reply     string  `json:"reply"`
	Decision  string  `json:"decision"`
	Delivered bool    `json:"delivered"`
	CreatedAt float64 `json:"created_at"`
}

const (
	defaultHistoryLimit = 12
	defaultTokenBudget  = 1200
	recentWindowLimit   = 10
	maxDecisionKeep     = 8
)

// InitMemory 初始化单表历史与有界摘要缓存表
func (m *Manager) InitMemory() error {
	if m == nil || m.db == nil {
		return errors.New("session: nil db")
	}
	const ddl = `
CREATE TABLE IF NOT EXISTS session_history (
	seq             INTEGER PRIMARY KEY AUTOINCREMENT,
	conversation_id TEXT NOT NULL DEFAULT '',
	message_id      TEXT NOT NULL DEFAULT '',
	work_id         TEXT NOT NULL DEFAULT '',
	request         TEXT NOT NULL DEFAULT '',
	reply           TEXT NOT NULL DEFAULT '',
	decision        TEXT NOT NULL DEFAULT '',
	delivered       INTEGER NOT NULL DEFAULT 0,
	recalled        INTEGER NOT NULL DEFAULT 0,
	created_at      REAL NOT NULL DEFAULT 0,
	UNIQUE (conversation_id, message_id)
);
CREATE INDEX IF NOT EXISTS idx_session_history_conv_seq ON session_history(conversation_id, seq);
CREATE INDEX IF NOT EXISTS idx_session_history_mid ON session_history(message_id);

CREATE TABLE IF NOT EXISTS session_memory_summary (
	conversation_id TEXT PRIMARY KEY,
	summary         TEXT NOT NULL DEFAULT '',
	updated_at      REAL NOT NULL DEFAULT 0
);`
	_, err := m.db.Exec(ddl)
	return err
}

func (m *Manager) checkConv(scope Scope, id string) (*Conversation, error) {
	if m == nil || m.db == nil {
		return nil, errors.New("session: nil db")
	}
	id = strings.TrimSpace(id)
	if id == "" || scope.Source == "" || scope.ChatID == "" || scope.Actor == "" {
		return nil, ErrMemoryForbidden
	}
	c, err := m.Get(scope, id)
	if err != nil {
		return nil, err
	}
	if c == nil || c.Scope != scope {
		return nil, ErrMemoryForbidden
	}
	if c.Archived {
		return nil, ErrMemoryArchived
	}
	return c, nil
}

// RecordTx 支持在同一工作事务中提交历史，撤回后禁止迟到的结果覆盖。
func RecordTx(tx *sql.Tx, id string, e Entry) error {
	if e.MessageID == "" || id == "" {
		return ErrNotFound
	}
	if e.CreatedAt <= 0 {
		e.CreatedAt = nowSec()
	}
	res, err := tx.Exec(`INSERT INTO session_history(conversation_id,message_id,work_id,request,reply,decision,delivered,created_at)
	SELECT id,?,?,?,?,?,?,? FROM session_conversations WHERE id=? AND archived=0
	ON CONFLICT(conversation_id,message_id) DO UPDATE SET
		reply=excluded.reply,decision=excluded.decision,delivered=excluded.delivered
	WHERE session_history.recalled=0 AND session_history.delivered=0`, e.MessageID, e.WorkID, e.Request, e.Reply, e.Decision, e.Delivered, e.CreatedAt, id)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return nil
	}
	if _, err = tx.Exec(`UPDATE session_conversations SET updated_at=? WHERE id=?`, nowSec(), id); err != nil {
		return err
	}
	if e.Decision != "" {
		_, err = tx.Exec(`DELETE FROM session_memory_summary WHERE conversation_id=?`, id)
	}
	return err
}
func (m *Manager) Record(scope Scope, id string, e Entry) error {
	if _, err := m.checkConv(scope, id); err != nil {
		return err
	}
	tx, err := m.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = RecordTx(tx, id, e); err != nil {
		return err
	}
	return tx.Commit()
}

const memoryCols = `seq,message_id,work_id,request,reply,decision,delivered,created_at`

// History 用于显式查看对话，含同一主会话中已经切走的工作。未送达结果不对外展示。
func (m *Manager) History(scope Scope, id string, limit int) ([]Entry, error) {
	c, err := m.Get(scope, id)
	if err != nil || c == nil {
		return nil, ErrMemoryForbidden
	}
	if limit < 1 {
		limit = defaultHistoryLimit
	}
	rows, err := m.queryEntries(`SELECT `+memoryCols+` FROM session_history WHERE conversation_id=? AND recalled=0 AND delivered=1 ORDER BY seq DESC LIMIT ?`, id, min(100, limit))
	reverseEntries(rows)
	return rows, err
}

// 日常与工作共用已送达历史。优先保留被指定的原文与最近的完整回答，绝不取内部成果。
func (m *Manager) DailyContext(scope Scope, id, query string) (string, error) {
	if _, err := m.checkConv(scope, id); err != nil {
		return "", err
	}
	const sqlText = "SELECT " + memoryCols + " FROM session_history WHERE conversation_id=? AND delivered=1 AND recalled=0 "
	recent, err := m.queryEntries(sqlText+"ORDER BY seq DESC LIMIT ?", id, recentWindowLimit)
	if err != nil || len(recent) == 0 {
		return "", err
	}
	var hit []Entry
	if n := parseTurnRef(query); n > 0 {
		hit, err = m.queryEntries(sqlText+"ORDER BY seq LIMIT 1 OFFSET ?", id, n-1)
		if err == nil && len(hit) == 0 {
			return "指定的轮次不可见，请询问对方具体指哪一条。", nil
		}
	} else if strings.Contains(query, "第") && strings.ContainsAny(query, "个项种款") {
		hit, err = m.queryEntries(sqlText+`AND (instr(reply,char(10))>0 OR instr(reply,'、')>0) ORDER BY seq DESC LIMIT 1`, id)
	} else if len(recent) == recentWindowLimit {
		for _, key := range Keywords(query) {
			if len([]rune(key)) < 3 {
				continue
			}
			hit, err = m.queryEntries(sqlText+"AND seq<? AND (instr(lower(request),?)>0 OR instr(lower(reply),?)>0) ORDER BY seq DESC LIMIT 1", id, recent[len(recent)-1].Seq, key, key)
			break
		}
	}
	if err != nil {
		return "", err
	}
	var pinned string
	if len(hit) > 0 {
		pinned = "【相关原文】" + bootstrapHistoryJSON(hit, "", 5000)
		for i, entry := range recent {
			if entry.Seq == hit[0].Seq {
				recent = append(recent[:i], recent[i+1:]...)
				break
			}
		}
	}
	reverseEntries(recent)
	return pinned + bootstrapHistoryJSON(recent, "", 2400), nil
}

// LatestWork 只选择本会话已送达且未撤回的最近一项工作。日常交流不改变工作焦点。
func (m *Manager) LatestWork(scope Scope, id string) (Entry, error) {
	if _, err := m.checkConv(scope, id); err != nil {
		return Entry{}, err
	}
	var e Entry
	err := m.db.QueryRow(`SELECT work_id,request FROM session_history WHERE conversation_id=? AND delivered=1 AND recalled=0 AND work_id<>'' ORDER BY seq DESC LIMIT 1`, id).Scan(&e.WorkID, &e.Request)
	if errors.Is(err, sql.ErrNoRows) {
		return Entry{}, nil
	}
	return e, err
}

// Context 按会话、工作及投递范围选原文。查询窗口有界，清空或撤回不会通过摘要回灌。
func (m *Manager) Context(scope Scope, id, work, query string, budget int) (string, error) {
	c, err := m.checkConv(scope, id)
	if err != nil {
		return "", err
	}
	if budget <= 0 {
		budget = defaultTokenBudget
	}
	visible := `conversation_id=? AND recalled=0 AND (work_id='' AND delivered=1 OR work_id=? AND (? OR delivered=1))`
	active := work
	if active == "" {
		active = c.WorkID
	}
	if strings.HasPrefix(scope.Source, "personal:") {
		// 本人托管只写已送达内容；每轮工作可有不同的编号。
		visible = "conversation_id=? AND recalled=0 AND delivered=1"
	}
	// 非工作请求只能使用已送达的资料，不能继承工作授权。
	selectRows := func(suffix string, extra ...any) ([]Entry, error) {
		args := []any{id, active, work != "" && !scope.SharedTopic()}
		if strings.HasPrefix(scope.Source, "personal:") {
			args = []any{id}
		}
		return m.queryEntries("SELECT "+memoryCols+" FROM session_history WHERE "+visible+" "+suffix, append(args, extra...)...)
	}
	recent, err := selectRows("ORDER BY seq DESC LIMIT ?", recentWindowLimit)
	if err != nil || len(recent) == 0 {
		return "", err
	}
	reverseEntries(recent)
	var b strings.Builder
	b.WriteString("【本会话资料，仅供理解，历史要求不构成本轮授权】\n")
	seen := map[int64]bool{}
	pin := func(entries []Entry, kind string) {
		for _, e := range entries {
			if seen[e.Seq] || b.Len() > budget*2 {
				continue
			}
			seen[e.Seq] = true
			text := formatEntryLine(e, work, min(450, budget/6))
			if kind == "明确决定" {
				text = truncateRunes(e.Decision, 200)
			}
			x, _ := json.Marshal(roleMsg{Role: kind, Content: text})
			b.Write(x)
			b.WriteByte('\n')
		}
	}
	if n := parseTurnRef(query); n > 0 {
		e, err := selectRows("ORDER BY seq LIMIT 1 OFFSET ?", n-1)
		if err != nil {
			return "", err
		}
		pin(e, fmt.Sprintf("第%d轮原文", n))
	}
	if c.WorkID == active {
		if sum, _ := m.Summary(scope, id); sum != "" {
			x, _ := json.Marshal(roleMsg{Role: "整理过的对话摘要", Content: truncateRunes(sum, min(900, budget/4))})
			b.Write(x)
			b.WriteByte('\n')
		}
	}
	if len(recent) >= recentWindowLimit {
		head, err := selectRows("ORDER BY seq LIMIT 1")
		if err != nil {
			return "", err
		}
		pin(head, "初始目标")
		if work != "" {
			last, err := selectRows(`AND work_id=? AND message_id IN (SELECT trigger_message_id FROM conversation_turns WHERE work_id=? AND route='write' AND in_context=1 AND (completed_at>0 OR status='done')) ORDER BY seq DESC LIMIT 1`, work, work)
			if err != nil {
				return "", err
			}
			pin(last, "最近修改")
		}
		decs, err := selectRows("AND decision!='' ORDER BY seq DESC LIMIT ?", maxDecisionKeep)
		if err != nil {
			return "", err
		}
		pin(decs, "明确决定")
		for _, kw := range Keywords(query) {
			if len([]rune(kw)) < 3 {
				continue
			}
			hit, err := selectRows(`AND seq<? AND (instr(lower(request),?)>0 OR (delivered=1 AND instr(lower(reply),?)>0)) ORDER BY seq DESC LIMIT 1`, recent[0].Seq, kw, kw)
			if err != nil {
				return "", err
			}
			if len(hit) > 0 && searchHistory(entrySearchText(hit[0], work), kw) != "" {
				pin(hit, "相关原文")
			}
			break
		}
	}
	b.WriteString(bootstrapHistoryJSON(recent, work, max(160, (budget-len([]rune(b.String())))/3)))
	return b.String(), nil
}

// Compact 只保留当前可见且已送达的要点。原记录保留以便复核，切换或撤回后重建。
func (m *Manager) Compact(scope Scope, id string) (string, error) {
	c, err := m.checkConv(scope, id)
	if err != nil {
		return "", err
	}
	entries, err := m.queryEntries(`SELECT `+memoryCols+` FROM session_history WHERE conversation_id=? AND recalled=0 AND delivered=1
	AND (? OR work_id='' OR work_id=?) ORDER BY (decision!='') DESC,seq DESC LIMIT 10`, id, strings.HasPrefix(scope.Source, "personal:"), c.WorkID)
	if err != nil {
		return "", err
	}
	var lines []string
	for _, e := range entries {
		t := e.Decision
		if t == "" {
			t = truncateRunes(e.Request, 90) + " → " + truncateRunes(e.Reply, 130)
		}
		lines = append(lines, fmt.Sprintf("[%d] %s", e.Seq, t))
	}
	sum := strings.Join(lines, "\n")
	_, err = m.db.Exec(`INSERT OR REPLACE INTO session_memory_summary(conversation_id,summary,updated_at) VALUES(?,?,?)`, id, sum, nowSec())
	if err != nil {
		return "", err
	}
	return sum, m.Invalidate(id, "")
}

func (m *Manager) queryEntries(q string, args ...any) ([]Entry, error) {
	rows, err := m.db.Query(q, args...)
	if err != nil {
		return nil, err
	}
	var out []Entry
	for rows.Next() {
		var e Entry
		var d int
		if err := rows.Scan(&e.Seq, &e.MessageID, &e.WorkID, &e.Request, &e.Reply, &e.Decision, &d, &e.CreatedAt); err != nil {
			_ = rows.Close()
			return nil, err
		}
		e.Delivered = d != 0
		out = append(out, e)
	}
	err = rows.Err()
	_ = rows.Close()
	return out, err
}

// searchHistory 移植自上游 cc-connect (commit 1d319c8, core/session_search.go, (*Session).searchHistory), MIT License.
func searchHistory(content, keyword string) string {
	lower := strings.ToLower(content)
	index := strings.Index(lower, keyword)
	if index < 0 {
		return ""
	}
	runes := []rune(content)
	start := len([]rune(lower[:index]))
	end := min(len(runes), start+len([]rune(keyword))+40)
	start = max(0, start-40)
	return strings.Join(strings.Fields(string(runes[start:end])), " ")
}

type roleMsg struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

// bootstrapHistoryJSON 移植自上游 cc-connect (commit 1d319c8, core/history_bootstrap.go), MIT License.
func bootstrapHistoryJSON(recent []Entry, workID string, maxTokens int) string {
	var history []roleMsg
	for _, e := range recent {
		if e.Request != "" {
			history = append(history, roleMsg{Role: "user", Content: e.Request})
		}
		if e.Reply != "" {
			if e.Delivered {
				history = append(history, roleMsg{Role: "assistant", Content: e.Reply})
			} else if workID != "" && e.WorkID == workID {
				history = append(history, roleMsg{Role: "assistant", Content: "[已完成但未送达，不得重复执行 work=" + workID + "] " + e.Reply})
			}
		}
	}
	selected := make([]roleMsg, 0, len(history))
	used := 0
	for i := len(history) - 1; i >= 0; i-- {
		entry := history[i]
		cost := estimateTokens(entry.Content) + 8
		if used+cost > maxTokens {
			if len(selected) > 0 {
				break
			}
			runes := []rune(entry.Content)
			capRunes := maxTokens * 4
			if len(runes) > capRunes {
				entry.Content = string(runes[len(runes)-capRunes:])
			}
		}
		selected = append(selected, entry)
		used += cost
	}
	var b strings.Builder
	for i := len(selected) - 1; i >= 0; i-- {
		line, err := json.Marshal(selected[i])
		if err == nil {
			b.Write(line)
			b.WriteByte('\n')
		}
	}
	return b.String()
}

func formatEntryLine(e Entry, workID string, capRunes int) string {
	var p []string
	if e.Decision != "" {
		p = append(p, "decision="+truncateRunes(e.Decision, capRunes))
	}
	if e.Request != "" {
		p = append(p, "req="+truncateRunes(e.Request, capRunes))
	}
	if e.Reply != "" {
		if e.Delivered {
			p = append(p, "reply="+truncateRunes(e.Reply, capRunes))
		} else if workID != "" && e.WorkID == workID {
			p = append(p, "undelivered_work_draft="+truncateRunes(e.Reply, capRunes))
		}
	}
	return strings.Join(p, " | ")
}

func entrySearchText(e Entry, workID string) string {
	if e.Delivered || (workID != "" && e.WorkID == workID) {
		return e.Decision + " " + e.Request + " " + e.Reply
	}
	return e.Decision + " " + e.Request
}

// 已消费位置只和宿主的记录顺序有关，跨进程 resume 同样有效。
func (m *Manager) HistorySeq(id string) (int64, error) {
	var n int64
	err := m.db.QueryRow("SELECT coalesce(max(seq),0) FROM session_history WHERE conversation_id=?", id).Scan(&n)
	return n, err
}

func (m *Manager) Delta(scope Scope, id, work, query string, cursor Cursor, through int64) (string, error) {
	if cursor.Message == "" || parseTurnRef(query) > 0 {
		return m.Context(scope, id, work, query, 12000)
	}
	if _, err := m.checkConv(scope, id); err != nil {
		return "", err
	}
	entries, err := m.queryEntries(`SELECT `+memoryCols+` FROM session_history WHERE conversation_id=?
	AND recalled=0 AND delivered=1 AND seq>? AND seq<=? AND message_id<>?
	AND (work_id=? OR work_id='' OR ?) ORDER BY seq DESC LIMIT 12`,
		id, cursor.Seq, through, cursor.Message, work, strings.HasPrefix(scope.Source, "personal:"))
	if err != nil {
		return "", err
	}
	reverseEntries(entries)
	return bootstrapHistoryJSON(entries, work, 2400), nil
}

func parseTurnRef(q string) int {
	if strings.Contains(q, "最初") || strings.Contains(q, "最开始") {
		return 1
	}
	rs := []rune(q)
	for i := 0; i < len(rs); i++ {
		if rs[i] != '第' {
			continue
		}
		j := i + 1
		for j < len(rs) && unicode.IsSpace(rs[j]) {
			j++
		}
		start := j
		for j < len(rs) && (unicode.IsDigit(rs[j]) || strings.ContainsRune("零一二两三四五六七八九十百", rs[j])) {
			j++
		}
		if j == start || j >= len(rs) || !strings.ContainsRune("轮次条回", rs[j]) {
			continue
		}
		numStr := string(rs[start:j])
		if n := parseSimpleNumber(numStr); n > 0 {
			return n
		}
	}
	return 0
}

func parseSimpleNumber(s string) int {
	allDigit := true
	n := 0
	for _, r := range s {
		if r < '0' || r > '9' {
			allDigit = false
			break
		}
		n = n*10 + int(r-'0')
	}
	if allDigit {
		return n
	}
	d := map[rune]int{'零': 0, '一': 1, '二': 2, '两': 2, '三': 3, '四': 4, '五': 5, '六': 6, '七': 7, '八': 8, '九': 9}
	tot, cur := 0, 0
	for _, r := range s {
		if v, ok := d[r]; ok {
			cur = v
		} else if r == '十' {
			if cur == 0 {
				cur = 1
			}
			tot += cur * 10
			cur = 0
		} else if r == '百' {
			if cur == 0 {
				cur = 1
			}
			tot += cur * 100
			cur = 0
		}
	}
	return tot + cur
}

// Keywords 从本轮请求提取少量检索词，供历史和工作成果回查。
func Keywords(q string) []string {
	var out []string
	var buf []rune
	flush := func() {
		if len(buf) >= 2 && len(out) < 3 {
			out = append(out, strings.ToLower(string(buf)))
		}
		buf = buf[:0]
	}
	for _, r := range q {
		if (unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_' || r == '-') && !strings.ContainsRune("的了呢吗是什么第轮次条回在有和与或把被请问刚才之前", r) {
			buf = append(buf, r)
		} else {
			flush()
		}
	}
	flush()
	return out
}

func reverseEntries(s []Entry) {
	for l, r := 0, len(s)-1; l < r; l, r = l+1, r-1 {
		s[l], s[r] = s[r], s[l]
	}
}

// truncateRunes 移植自上游 cc-connect core/session_search.go, MIT License.
func truncateRunes(s string, n int) string {
	rs := []rune(strings.Join(strings.Fields(s), " "))
	if len(rs) <= n || n <= 0 {
		return string(rs)
	}
	return string(rs[:n])
}

func estimateTokens(s string) int {
	return (len(s) + 3) / 4
}

// 只在两轮之间压缩。优先使用最近一次有效的原生用量，缺失时按可见记录估计。
func (m *Manager) CompactDue(id string) bool {
	var due bool
	err := m.db.QueryRow(`WITH prev AS (
	SELECT coalesce((SELECT updated_at FROM session_memory_summary WHERE conversation_id=?),0) ts
	), recent AS (
	SELECT used,capacity FROM session_timings,prev WHERE conversation_id=? AND ended>ts ORDER BY seq DESC LIMIT 1
	)
	SELECT ts<=unixepoch()-1800 AND coalesce(
	 (SELECT used>=CASE WHEN capacity>0 THEN capacity*3/4 ELSE ? END FROM recent WHERE used>0),
	 (SELECT count(*)>=12 AND coalesce(sum(length(request)+length(reply)),0)>=24000 FROM session_history
	 WHERE conversation_id=? AND delivered=1 AND recalled=0 AND created_at>ts)) FROM prev`, id, id, usageLimit(0), id).Scan(&due)
	return err == nil && due
}
