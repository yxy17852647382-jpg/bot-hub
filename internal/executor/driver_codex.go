package executor

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/agent-bridge/bot-hub/internal/config"
	"github.com/google/uuid"
)

// 裁剪自 cc-connect 1d319c8 agent/codex/session.go（MIT）。每轮一个进程，
// 只恢复宿主绑定的线程，不改写 Codex 原生会话来源。
type codexDriver struct{ cfg *config.Config }

func newCodexDriver(cfg *config.Config) *codexDriver { return &codexDriver{cfg} }
func (*codexDriver) Engine() string                  { return config.EngineCodex }

func (d *codexDriver) StartSession(_ context.Context, spec SessionSpec) (AgentSession, error) {
	if spec.NativeSession != "" && (!ValidSessionID(spec.NativeSession) || spec.Ephemeral) {
		return nil, fmt.Errorf("不允许恢复该 Codex 会话")
	}
	lifetime, closeSession := context.WithCancel(context.Background())
	return &codexSession{cfg: d.cfg, spec: spec, lifetime: lifetime, closeSession: closeSession}, nil
}

type codexSession struct {
	cfg          *config.Config
	spec         SessionSpec
	lifetime     context.Context
	closeSession context.CancelFunc
}

func (s *codexSession) CurrentSessionID() string { return s.spec.NativeSession }
func (s *codexSession) Alive() bool              { return s.lifetime.Err() == nil }
func (s *codexSession) Close() error             { s.closeSession(); return nil }

func codexArgs(spec SessionSpec, images []string) []string {
	args := []string{"exec"}
	if spec.NativeSession != "" {
		args = append(args, "resume")
	}
	args = append(args, "--skip-git-repo-check", "-c", `approval_policy="never"`)
	// macOS 的读写边界由外层 Seatbelt 强制执行，不能嵌套沙箱。
	mode := "read-only"
	if runtime.GOOS == "darwin" || spec.Access == "write" {
		mode = "danger-full-access"
	}
	if spec.NativeSession == "" {
		args = append(args, "--sandbox", mode)
	} else {
		// resume 不接受 --sandbox 和 --cd，工作目录由 cmd.Dir 指定。
		args = append(args, "-c", fmt.Sprintf("sandbox_mode=%q", mode))
	}
	if spec.Restricted {
		args = append(args, "-c", "features.shell_tool=false", "-c", "features.unified_exec=false", "-c", "features.apps=false", "-c", "features.multi_agent=false", "-c", "mcp_servers={}", "-c", `web_search="disabled"`, "-c", "project_doc_max_bytes=0")
	}
	if spec.Ephemeral {
		args = append(args, "--ephemeral")
	}
	if spec.Model != "" {
		args = append(args, "--model", spec.Model)
	}
	if spec.Effort != "" {
		args = append(args, "-c", fmt.Sprintf("model_reasoning_effort=%q", spec.Effort))
	}
	if spec.Fast {
		args = append(args, "-c", `service_tier="fast"`)
	}
	if spec.NativeSession != "" {
		args = append(args, spec.NativeSession)
	}
	for _, path := range images {
		args = append(args, "--image", path)
	}
	return append(args, "--json", "-")
}

// 只接收当前线程的最终答复。工具输出、思考过程和中间回执不参与交付。
type codexEvents struct {
	line                       []byte
	id, reply, failure         string
	started, completed, failed bool
}

func (e *codexEvents) Write(p []byte) (int, error) {
	n := len(p)
	for len(p) > 0 {
		line, rest, done := bytes.Cut(p, []byte{'\n'})
		if len(e.line)+len(line) > 16<<20 {
			return 0, fmt.Errorf("Codex 单条输出过大，已停止解析")
		}
		e.line = append(e.line, line...)
		if done {
			e.consume()
		}
		p = rest
	}
	return n, nil
}

func (e *codexEvents) consume() {
	line := bytes.TrimSpace(e.line)
	e.line = e.line[:0]
	if len(line) == 0 {
		return
	}
	var ev struct {
		Type     string
		ThreadID string `json:"thread_id"`
		Item     struct{ Type, Text, Phase string }
		Error    struct{ Message string }
		Message  string
	}
	if json.Unmarshal(line, &ev) != nil {
		e.failed = true
		e.failure = "Codex 返回了无效事件"
		return
	}
	switch ev.Type {
	case "thread.started":
		if e.id != "" || !ValidSessionID(ev.ThreadID) {
			e.failed = true
			e.failure = "Codex 会话编号无效"
			return
		}
		e.id = ev.ThreadID
	case "turn.started":
		e.started = true
	case "item.started":
		e.reply = ""
	case "item.completed":
		if ev.Item.Type == "agent_message" && (ev.Item.Phase == "" || ev.Item.Phase == "final_answer") {
			e.reply = ev.Item.Text
		}
	case "turn.completed":
		e.completed = true
	case "turn.failed":
		e.failed = true
		if ev.Error.Message != "" {
			e.failure = ev.Error.Message
		}
	case "error":
		e.failure = ev.Message
	}
}

// 已送入 CLI 的写入不能因为连接中断、写锁冲突或任务报错而自动重做。
func codexRejectedResume(message string) bool {
	for _, line := range strings.Split(message, "\n") {
		line = strings.TrimPrefix(strings.TrimSpace(line), "Error: ")
		line = strings.TrimPrefix(line, "thread/resume: ")
		if reason, ok := strings.CutPrefix(line, "thread/resume failed: "); ok {
			reason = strings.TrimPrefix(reason, "failed to load configuration: ")
			return strings.HasPrefix(reason, "no rollout found for thread id ") ||
				strings.HasPrefix(reason, "unknown thread") || strings.HasPrefix(reason, "thread not found") ||
				strings.HasPrefix(reason, "Cannot change this thread's model provider")
		}
	}
	return false
}

func (s *codexSession) SendTurn(ctx context.Context, in TurnInput) (TurnOutput, error) {
	defer s.closeSession()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(s.lifetime, cancel)
	defer stop()
	if !s.Alive() {
		return TurnOutput{ProcessDead: true}, context.Canceled
	}
	cmd, err := sandboxedCommand(ctx, s.cfg, s.spec, codexArgs(s.spec, in.Images))
	if err != nil {
		return TurnOutput{}, err
	}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	var events codexEvents
	stderr := &cappedBuffer{max: 16 * 1024}
	cmd.Stdin = strings.NewReader(in.Prompt)
	cmd.Stdout = &events
	cmd.Stderr = stderr
	if err = cmd.Start(); err != nil {
		return TurnOutput{}, err
	}
	err = cmd.Wait()
	events.consume()
	out := TurnOutput{RequestSent: true}
	if ctx.Err() != nil || !s.Alive() {
		out.Interrupted = true
		return out, context.Canceled
	}
	if id := s.spec.NativeSession; id != "" && events.id != "" && id != events.id {
		return out, fmt.Errorf("Codex 恢复了不同的会话，已停止交付")
	}
	if err != nil || events.failed || !events.completed || !events.started || events.id == "" || strings.TrimSpace(events.reply) == "" {
		detail := strings.TrimSpace(stderr.String())
		if err != nil && s.spec.NativeSession != "" && !events.started && events.id == "" && codexRejectedResume(detail) {
			out.ResumeRejected = true
		}
		if events.failure != "" {
			out.ErrText = events.failure
		} else if err != nil && detail != "" {
			out.ErrText = detail
		} else {
			out.ErrText = "Codex 未返回完整的执行结果"
		}
		return out, fmt.Errorf("%s", out.ErrText)
	}
	if !s.spec.Ephemeral {
		out.NativeSessionID = events.id
		out.Usage = codexContextUsage(events.id)
	}
	out.Reply = events.reply
	return out, nil
}

// exec 的 turn.completed 给出累计用量。按 CC agent/codex/context_usage.go
// 只读取当前线程末尾的最后一次上下文用量，找不到时由会话层按可见历史估计。
func codexContextUsage(thread string) Usage {
	id, err := uuid.Parse(thread)
	if err != nil || id.Version() != 7 || id.String() != thread {
		return Usage{}
	}
	sec, ns := id.Time().UnixTime()
	dir := filepath.Join(codexHome(), "sessions", time.Unix(sec, ns).Format("2006/01/02"))
	root, err := os.OpenRoot(dir)
	if err != nil {
		return Usage{}
	}
	defer root.Close()
	names, err := fs.Glob(root.FS(), "rollout-*-"+thread+".jsonl")
	if err != nil || len(names) != 1 {
		return Usage{}
	}
	f, err := root.Open(names[0])
	if err != nil {
		return Usage{}
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil || !st.Mode().IsRegular() {
		return Usage{}
	}
	const limit = 256 << 10
	data, err := io.ReadAll(io.NewSectionReader(f, max(0, st.Size()-limit), limit))
	if err != nil {
		return Usage{}
	}
	lines := bytes.Split(data, []byte{'\n'})
	for i := len(lines) - 1; i >= 0; i-- {
		if !bytes.Contains(lines[i], []byte(`"token_count"`)) {
			continue
		}
		var row struct {
			Type    string
			Payload struct {
				Type string
				Info struct {
					Last struct {
						Total int `json:"total_tokens"`
					} `json:"last_token_usage"`
					Window int `json:"model_context_window"`
				}
			}
		}
		if json.Unmarshal(lines[i], &row) == nil && row.Type == "event_msg" && row.Payload.Type == "token_count" && row.Payload.Info.Last.Total > 0 {
			return Usage{Tokens: row.Payload.Info.Last.Total, Window: row.Payload.Info.Window}
		}
	}
	return Usage{}
}
