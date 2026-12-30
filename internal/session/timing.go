package session

import (
	"context"
	"log"
	"time"
)

// 只保存每轮耗时和实际上下文占用，不保存用户正文或工具事件。
// 计时只由本轮的编排协程累加，多个协作成员的执行按整体墙钟时间记录。
type Timing struct {
	start                  time.Time
	route, wait, run, send time.Duration
	tokens, window         int
}

type timerKey struct{}

func (m *Manager) Measure(ctx context.Context, id string, start time.Time) (context.Context, func()) {
	if start.IsZero() {
		start = time.Now()
	}
	t := &Timing{start: start}
	return context.WithValue(ctx, timerKey{}, t), func() {
		if t.route+t.run == 0 {
			return
		}
		total := time.Since(t.start)
		res, err := m.db.Exec(`INSERT INTO session_timings(conversation_id,ended,total,routing,waiting,execution,delivery,used,capacity) VALUES(?,?,?,?,?,?,?,?,?)`, id, nowSec(), total.Milliseconds(), t.route.Milliseconds(), t.wait.Milliseconds(), t.run.Milliseconds(), t.send.Milliseconds(), t.tokens, t.window)
		if err != nil {
			log.Printf("保存会话耗时失败：%v", err)
			return
		}
		if seq, _ := res.LastInsertId(); seq%256 == 0 {
			_, _ = m.db.Exec("DELETE FROM session_timings WHERE ended<unixepoch()-604800")
		}
	}
}

func Track(ctx context.Context, stage string) func() {
	t, _ := ctx.Value(timerKey{}).(*Timing)
	if t == nil {
		return func() {}
	}
	start := time.Now()
	return func() {
		elapsed := time.Since(start)
		switch stage {
		case "route":
			t.route += elapsed
		case "wait":
			t.wait += elapsed
		case "run":
			t.run += elapsed
		case "send":
			t.send += elapsed
		}
	}
}

// 参考 CC core/engine.go 的实际用量优先策略。只看可恢复会话，取本轮占用比例最高的上下文。
func ReportUsage(ctx context.Context, used, capacity int) {
	t, _ := ctx.Value(timerKey{}).(*Timing)
	if t == nil || used <= 0 {
		return
	}
	if t.tokens == 0 || int64(used)*int64(usageLimit(t.window)) > int64(t.tokens)*int64(usageLimit(capacity)) {
		t.tokens, t.window = used, capacity
	}
}
func usageLimit(window int) int {
	if window > 0 {
		return window * 3 / 4
	}
	return 32000
}

// Latency 分开统计本人托管和机器人。审批等待、人工发送耗时不算模型耗时。
func (m *Manager) Latency(window string) ([]map[string]any, error) {
	age := 86400
	if window == "7d" {
		age *= 7
	}
	rows, err := m.db.Query(`WITH samples AS (
		SELECT CASE WHEN c.source LIKE 'personal:%' THEN 'personal' ELSE 'bot' END kind,t.*
		FROM session_timings t JOIN session_conversations c ON t.conversation_id=c.id WHERE ended>=unixepoch()-?
	), ranked AS (SELECT *,row_number() OVER (PARTITION BY kind ORDER BY total) pos,count(*) OVER(PARTITION BY kind) n FROM samples)
	SELECT kind,count(*),round(avg(max(0,total-routing-waiting-execution-delivery))),round(avg(routing)),round(avg(waiting)),
	round(avg(execution)),round(avg(delivery)),min(CASE WHEN pos*100>=n*95 THEN total END),sum(used>0)
	FROM ranked GROUP BY kind ORDER BY kind`, age)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []map[string]any
	for rows.Next() {
		var k string
		var count, prep, route, wait, run, send, p95, reported int64
		if err = rows.Scan(&k, &count, &prep, &route, &wait, &run, &send, &p95, &reported); err != nil {
			return nil, err
		}
		out = append(out, map[string]any{"source": k, "count": count, "prepare": prep, "route": route, "queue": wait, "execute": run, "delivery": send, "p95": p95, "usage_reports": reported})
	}
	return out, rows.Err()
}
