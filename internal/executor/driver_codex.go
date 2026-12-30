package executor

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/agent-bridge/bot-hub/internal/config"
)

type codexDriver struct {
	cfg *config.Config
}

func newCodexDriver(cfg *config.Config) *codexDriver {
	return &codexDriver{cfg: cfg}
}

func (d *codexDriver) Engine() string { return config.EngineCodex }

func (d *codexDriver) StartSession(ctx context.Context, spec SessionSpec) (AgentSession, error) {
	args := []string{"app-server", "--stdio"}
	if spec.Restricted || (spec.Access == "consult" && !spec.IsOwner) {
		args = append(args, "-c", "features.shell_tool=false", "-c", "features.unified_exec=false", "-c", "features.apps=false", "-c", "features.multi_agent=false", "-c", "mcp_servers={}")
		if spec.Restricted {
			args = append(args, "-c", `web_search="disabled"`)
		} else {
			args = append(args, "-c", `web_search="live"`)
		}
	}
	cmd, stdin, stdout, stderr, err := spawnSandboxedCmd(d.cfg, spec, args)
	if err != nil {
		return nil, err
	}
	s := &codexSession{
		spec:         spec,
		resumeTarget: strings.TrimSpace(spec.NativeSession),
		cmd:          cmd,
		stdin:        stdin,
		stdout:       stdout,
		stderr:       stderr,
		pending:      make(map[int64]chan codexRPCResp),
		eofCh:        make(chan struct{}),
	}
	s.alive.Store(true)
	go s.readLoop()

	initCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if _, err := s.callRPC(initCtx, "initialize", map[string]any{
		"clientInfo": map[string]any{
			"name":    "bot-hub",
			"version": "0.2.12",
		},
	}); err != nil {
		_ = s.Close()
		return nil, fmt.Errorf("codex app-server initialize 失败: %w", err)
	}
	if err := s.notifyRPC("initialized", nil); err != nil {
		_ = s.Close()
		return nil, fmt.Errorf("codex app-server initialized 失败: %w", err)
	}
	return s, nil
}

type codexRefusal struct{ message string }

func (e codexRefusal) Error() string { return e.message }

type codexRPCResp struct {
	refused bool
	result  map[string]any
	errMsg  string
}

type codexTurnState struct {
	mu         sync.Mutex
	threadID   string
	turnID     string
	deltaBuf   strings.Builder
	finalText  string
	errText    string
	status     string
	eof        bool
	closed     bool
	onProgress func(string)
	onText     func(string)
	outputID   string
	doneCh     chan struct{}
	doneOnce   sync.Once
}

func (t *codexTurnState) finish() {
	t.doneOnce.Do(func() {
		t.mu.Lock()
		t.closed = true
		t.mu.Unlock()
		close(t.doneCh)
	})
}

func (t *codexTurnState) emitProgress(stage string) {
	t.mu.Lock()
	var fn func(string)
	if !t.closed {
		fn = t.onProgress
	}
	t.mu.Unlock()
	emitTurnProgress(fn, stage)
}

func (t *codexTurnState) replySnapshot() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	if strings.TrimSpace(t.finalText) != "" {
		return strings.TrimSpace(t.finalText)
	}
	return strings.TrimSpace(t.deltaBuf.String())
}

type codexSession struct {
	spec         SessionSpec
	resumeTarget string
	threadID     atomic.Value // stores string

	cmd    *exec.Cmd
	stdin  io.WriteCloser
	stdout *bufio.Reader
	stderr *cappedBuffer

	writeMu sync.Mutex
	nextID  atomic.Int64

	pendMu  sync.Mutex
	pending map[int64]chan codexRPCResp

	turnMu     sync.Mutex
	activeTurn *codexTurnState

	alive     atomic.Bool
	tainted   atomic.Bool // set if turn/start was written and cancelled before receiving turnId
	eofCh     chan struct{}
	eofOnce   sync.Once
	closeOnce sync.Once
}

func (s *codexSession) SetResumeTarget(sid string) {
	s.resumeTarget = strings.TrimSpace(sid)
}

func (s *codexSession) CurrentSessionID() string {
	if v, ok := s.threadID.Load().(string); ok && v != "" {
		return v
	}
	return s.resumeTarget
}

func (s *codexSession) Alive() bool {
	return s.alive.Load() && !s.tainted.Load()
}

func (s *codexSession) SupportsStatelessReuse() bool {
	return s.Alive()
}

// ResetStateless unsubscribes the completed ephemeral thread on app-server and clears local
// thread state + stderr buffer so the warm process can serve another zero-history turn without
// leaking subscribed threads in codex app-server memory.
func (s *codexSession) ResetStateless(ctx context.Context) bool {
	if !s.Alive() {
		return false
	}
	tid, _ := s.threadID.Load().(string)
	s.threadID.Store("")
	s.resumeTarget = ""
	if tid != "" {
		if _, err := s.callRPC(ctx, "thread/unsubscribe", map[string]any{
			"threadId": tid,
		}); err != nil {
			return false
		}
	}
	if s.stderr != nil {
		s.stderr.Reset()
	}
	return s.Alive()
}

func (s *codexSession) writeJSON(payload any) error {
	b, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	b = append(b, '\n')
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if !s.alive.Load() {
		return io.ErrClosedPipe
	}
	_, err = s.stdin.Write(b)
	return err
}

func (s *codexSession) notifyRPC(method string, params any) error {
	msg := map[string]any{
		"jsonrpc": "2.0",
		"method":  method,
	}
	if params != nil {
		msg["params"] = params
	}
	return s.writeJSON(msg)
}

func (s *codexSession) callRPC(ctx context.Context, method string, params any) (map[string]any, error) {
	res, _, err := s.callRPCTracked(ctx, method, params)
	return res, err
}

func (s *codexSession) callRPCTracked(ctx context.Context, method string, params any) (map[string]any, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	id := s.nextID.Add(1)
	ch := make(chan codexRPCResp, 1)
	s.pendMu.Lock()
	if !s.alive.Load() {
		s.pendMu.Unlock()
		return nil, false, io.ErrClosedPipe
	}
	s.pending[id] = ch
	s.pendMu.Unlock()

	cleanup := func() {
		s.pendMu.Lock()
		delete(s.pending, id)
		s.pendMu.Unlock()
	}

	req := map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"method":  method,
	}
	if params != nil {
		req["params"] = params
	}
	if err := s.writeJSON(req); err != nil {
		cleanup()
		return nil, method == "turn/steer", err
	}

	select {
	case resp := <-ch:
		if resp.refused {
			return nil, true, codexRefusal{resp.errMsg}
		}
		if resp.errMsg != "" {
			return nil, true, fmt.Errorf("%s", resp.errMsg)
		}
		return resp.result, true, nil
	case <-s.eofCh:
		cleanup()
		errTxt := strings.TrimSpace(s.stderr.String())
		if errTxt == "" {
			errTxt = "codex app-server 连接意外断开"
		}
		return nil, true, fmt.Errorf("%s", errTxt)
	case <-ctx.Done():
		cleanup()
		return nil, true, ctx.Err()
	}
}

func (s *codexSession) readLoop() {
	defer func() {
		s.alive.Store(false)
		s.eofOnce.Do(func() { close(s.eofCh) })
		s.pendMu.Lock()
		for id, ch := range s.pending {
			select {
			case ch <- codexRPCResp{errMsg: "codex app-server 进程已退出"}:
			default:
			}
			delete(s.pending, id)
		}
		s.pendMu.Unlock()

		s.turnMu.Lock()
		if s.activeTurn != nil {
			s.activeTurn.mu.Lock()
			s.activeTurn.eof = true
			s.activeTurn.mu.Unlock()
			s.activeTurn.finish()
		}
		s.turnMu.Unlock()
	}()

	for {
		line, err := s.stdout.ReadString('\n')
		trimmed := strings.TrimSpace(line)
		if trimmed != "" && strings.HasPrefix(trimmed, "{") {
			var msg map[string]any
			if json.Unmarshal([]byte(trimmed), &msg) == nil {
				s.dispatchMessage(msg)
			}
		}
		if err != nil {
			return
		}
	}
}

func (s *codexSession) dispatchMessage(msg map[string]any) {
	method, hasMethod := msg["method"].(string)
	rawID, hasID := msg["id"]

	// Server-initiated JSON-RPC request: reply immediately so app-server never stalls.
	if hasMethod && hasID {
		_ = s.writeJSON(map[string]any{
			"jsonrpc": "2.0",
			"id":      rawID,
			"error": map[string]any{
				"code":    -32601,
				"message": "headless bot-hub client does not support interactive server request " + method,
			},
		})
		return
	}

	// Response to one of our outgoing RPC calls.
	if hasID && !hasMethod {
		var id int64
		switch v := rawID.(type) {
		case float64:
			id = int64(v)
		case json.Number:
			id, _ = v.Int64()
		default:
			return
		}
		resp := codexRPCResp{}
		if errObj, ok := msg["error"].(map[string]any); ok {
			if code, ok := errObj["code"].(float64); ok && code != 0 {
				resp.refused = true
			}
			if m, _ := errObj["message"].(string); strings.TrimSpace(m) != "" {
				resp.errMsg = strings.TrimSpace(m)
			} else {
				b, _ := json.Marshal(errObj)
				resp.errMsg = string(b)
			}
		} else if resObj, ok := msg["result"].(map[string]any); ok {
			resp.result = resObj
		}
		s.pendMu.Lock()
		ch := s.pending[id]
		delete(s.pending, id)
		s.pendMu.Unlock()
		if ch != nil {
			select {
			case ch <- resp:
			default:
			}
		}
		return
	}

	// Server notification.
	if !hasMethod {
		return
	}
	params, _ := msg["params"].(map[string]any)
	s.turnMu.Lock()
	turn := s.activeTurn
	s.turnMu.Unlock()
	if turn == nil {
		return
	}

	// Strictly match threadId and (once known) turnId to ignore late notifications from prior turns.
	evThreadID, _ := params["threadId"].(string)
	evTurnID, _ := params["turnId"].(string)
	if evTurnID == "" {
		if tObj, ok := params["turn"].(map[string]any); ok {
			evTurnID, _ = tObj["id"].(string)
		}
	}
	turn.mu.Lock()
	expectedThread := turn.threadID
	expectedTurn := turn.turnID
	if expectedTurn == "" && evTurnID != "" && (expectedThread == "" || evThreadID == "" || evThreadID == expectedThread) {
		// Early notification arrived before turn/start RPC response returned; bind its turnId.
		turn.turnID = evTurnID
		expectedTurn = evTurnID
	}
	turn.mu.Unlock()

	if expectedThread != "" && evThreadID != "" && evThreadID != expectedThread {
		return
	}
	if expectedTurn != "" && evTurnID != "" && evTurnID != expectedTurn {
		return
	}

	switch method {
	case "item/started":
		if item, ok := params["item"].(map[string]any); ok {
			if item["type"] == "agentMessage" {
				turn.mu.Lock()
				turn.deltaBuf.Reset()
				turn.outputID, _ = item["id"].(string)
				turn.mu.Unlock()
				if turn.onText != nil {
					turn.onText("")
				}
			}
			if isCodexToolItemType(item["type"]) {
				turn.emitProgress("tool_start")
			}
		}
	case "item/agentMessage/delta":
		if delta, _ := params["delta"].(string); delta != "" {
			turn.mu.Lock()
			id, _ := params["itemId"].(string)
			current := !turn.closed && (id == "" || turn.outputID == "" || id == turn.outputID)
			if current {
				turn.deltaBuf.WriteString(delta)
			}
			turn.mu.Unlock()
			if current && turn.onText != nil {
				turn.onText(delta)
			}
		}
	case "item/completed":
		if item, ok := params["item"].(map[string]any); ok {
			kind, _ := item["type"].(string)
			if kind == "agentMessage" {
				if txt, _ := item["text"].(string); strings.TrimSpace(txt) != "" {
					turn.mu.Lock()
					turn.finalText = strings.TrimSpace(txt)
					turn.mu.Unlock()
				}
			} else if isCodexToolItemType(kind) {
				turn.emitProgress("tool_done")
			}
		}
	case "error":
		willRetry, _ := params["willRetry"].(bool)
		if !willRetry {
			if errObj, ok := params["error"].(map[string]any); ok {
				if m, _ := errObj["message"].(string); strings.TrimSpace(m) != "" {
					turn.mu.Lock()
					turn.errText = strings.TrimSpace(m)
					turn.mu.Unlock()
				}
			}
		}
	case "turn/completed":
		turn.mu.Lock()
		if tObj, ok := params["turn"].(map[string]any); ok {
			if st, _ := tObj["status"].(string); st != "" {
				turn.status = st
			}
			if errObj, ok := tObj["error"].(map[string]any); ok {
				if m, _ := errObj["message"].(string); strings.TrimSpace(m) != "" {
					turn.errText = strings.TrimSpace(m)
				}
			}
			if strings.TrimSpace(turn.finalText) == "" {
				if items, ok := tObj["items"].([]any); ok {
					for i := len(items) - 1; i >= 0; i-- {
						if it, ok := items[i].(map[string]any); ok {
							if tp, _ := it["type"].(string); tp == "agentMessage" {
								if txt, _ := it["text"].(string); strings.TrimSpace(txt) != "" {
									turn.finalText = strings.TrimSpace(txt)
									break
								}
							}
						}
					}
				}
			}
		}
		turn.mu.Unlock()
		turn.finish()
	}
}

func isCodexToolItemType(raw any) bool {
	kind, _ := raw.(string)
	switch strings.TrimSpace(kind) {
	case "", "userMessage", "agentMessage", "reasoning", "plan":
		return false
	default:
		return true
	}
}

func (s *codexSession) codexSandboxMode() string {
	// On macOS, outer Seatbelt sandbox (BuildRunSandboxProfile) enforces read-only & privacy walls;
	// macOS forbids nested sandbox-exec, so Codex itself runs with danger-full-access inside our outer Seatbelt.
	if runtime.GOOS == "darwin" {
		return "danger-full-access"
	}
	if s.spec.Access == "write" {
		return "danger-full-access"
	}
	return "read-only"
}

// threadRequestParams 构造 Codex app-server 线程启动/恢复基础参数（保留宿主沙箱与审批策略）。
// Adapted from upstream cc-connect (MIT, agent/codex/appserver.go).
func (s *codexSession) threadRequestParams(in TurnInput) map[string]any {
	model := in.Model
	if model == "" {
		model = s.spec.Model
	}
	params := map[string]any{
		"approvalPolicy": "never",
		"sandbox":        s.codexSandboxMode(),
	}
	if model != "" {
		params["model"] = model
	}
	if in.Fast || s.spec.Fast {
		params["serviceTier"] = "fast"
	}
	return params
}

// ensureThread 按指定原生 threadId 恢复或新建 Codex 线程；恢复时使用绝对 cwd + excludeTurns 并严格校验返回 ID 一致性。
// Ported from upstream cc-connect 1d319c8 (MIT, agent/codex/appserver.go).
func (s *codexSession) ensureThread(ctx context.Context, in TurnInput) (string, error) {
	if tid, _ := s.threadID.Load().(string); tid != "" {
		return tid, nil
	}

	resumeID := strings.TrimSpace(s.resumeTarget)
	if resumeID != "" && resumeID != "--continue" && !strings.EqualFold(resumeID, "continue") {
		params := s.threadRequestParams(in)
		params["threadId"] = resumeID
		if dir := strings.TrimSpace(s.spec.WorkDir); dir != "" && dir != "." {
			cwd, err := filepath.Abs(dir)
			if err != nil {
				return "", fmt.Errorf("codex app-server: resolve resume directory: %w", err)
			}
			params["cwd"] = cwd
		}
		// 仅需线程元数据，避免 app-server 把历史轮次全部序列化进单行 JSON-RPC 响应。
		params["excludeTurns"] = true

		res, err := s.callRPC(ctx, "thread/resume", params)
		if err != nil {
			return "", fmt.Errorf("codex thread/resume error: %w", err)
		}
		tid := extractCodexThreadID(res)
		if tid == "" {
			return "", fmt.Errorf("codex app-server resume returned empty thread id")
		}
		if tid != resumeID {
			return "", fmt.Errorf("codex app-server resumed a different thread: requested %q, got %q", resumeID, tid)
		}
		s.threadID.Store(tid)
		return tid, nil
	}

	params := s.threadRequestParams(in)
	if dir := strings.TrimSpace(s.spec.WorkDir); dir != "" && dir != "." {
		cwd, err := filepath.Abs(dir)
		if err != nil {
			return "", fmt.Errorf("codex app-server: resolve start directory: %w", err)
		}
		params["cwd"] = cwd
	}
	if s.spec.Ephemeral {
		params["ephemeral"] = true
	}
	res, err := s.callRPC(ctx, "thread/start", params)
	if err != nil {
		return "", fmt.Errorf("codex thread/start error: %w", err)
	}
	tid := extractCodexThreadID(res)
	if tid == "" {
		return "", fmt.Errorf("codex app-server start returned empty thread id")
	}
	s.threadID.Store(tid)
	return tid, nil
}

func extractCodexThreadID(res map[string]any) string {
	if th, ok := res["thread"].(map[string]any); ok {
		if id, _ := th["id"].(string); strings.TrimSpace(id) != "" {
			return strings.TrimSpace(id)
		}
	}
	return ""
}

// 对齐 cc-connect agent/codex/busy_steer.go (MIT)。绑定具体的轮次，旧回调不能追加到下一轮。
func (s *codexSession) steer(ctx context.Context, turn *codexTurnState, text string, images []string) SteerStatus {
	turn.mu.Lock()
	id, closed := turn.turnID, turn.closed
	turn.mu.Unlock()
	if closed || id == "" || ctx.Err() != nil || !s.Alive() {
		return SteerRejected
	}
	resp, sent, err := s.callRPCTracked(ctx, "turn/steer", map[string]any{
		"threadId": turn.threadID, "expectedTurnId": id,
		"input": codexInputs(text, images),
	})
	var refused codexRefusal
	if !sent || errors.As(err, &refused) {
		return SteerRejected
	}
	if err != nil || resp["turnId"] != id {
		return SteerUnknown
	}
	return SteerAccepted
}

func (s *codexSession) SendTurn(ctx context.Context, in TurnInput) (TurnOutput, error) {
	if !s.Alive() {
		return TurnOutput{ProcessDead: true, ErrText: "codex app-server 未运行"}, io.ErrClosedPipe
	}
	if err := ctx.Err(); err != nil {
		return TurnOutput{
			NativeSessionID: s.CurrentSessionID(),
			Interrupted:     true,
		}, err
	}

	tid, err := s.ensureThread(ctx, in)
	if err != nil {
		return TurnOutput{
			NativeSessionID: s.CurrentSessionID(),
			ErrText:         err.Error(),
			ProcessDead:     !s.alive.Load(),
			RequestSent:     false,
		}, err
	}

	inputs := codexInputs(in.Prompt, in.Images)
	turn := &codexTurnState{
		threadID:   tid,
		onProgress: in.OnProgress,
		onText:     in.OnText,
		doneCh:     make(chan struct{}),
	}
	s.turnMu.Lock()
	s.activeTurn = turn
	s.turnMu.Unlock()

	params := map[string]any{
		"threadId": tid,
		"input":    inputs,
	}
	model := in.Model
	if model == "" {
		model = s.spec.Model
	}
	if model != "" {
		params["model"] = model
	}
	effort := in.Effort
	if effort == "" {
		effort = s.spec.Effort
	}
	if effort != "" {
		params["effort"] = effort
	}
	if in.Fast || s.spec.Fast {
		params["serviceTier"] = "fast"
	}

	startRes, sent, err := s.callRPCTracked(ctx, "turn/start", params)
	if err != nil {
		if sent && ctx.Err() != nil {
			// Request was written to app-server, then cancelled before turnId returned:
			// session state is unknown, mark tainted so manager closes and never reuses it.
			s.tainted.Store(true)
		}
		turn.mu.Lock()
		turn.closed = true
		turn.onProgress = nil
		turn.mu.Unlock()
		s.turnMu.Lock()
		if s.activeTurn == turn {
			s.activeTurn = nil
		}
		s.turnMu.Unlock()
		return TurnOutput{
			NativeSessionID: tid,
			ErrText:         fmt.Sprintf("turn/start error: %v", err),
			ProcessDead:     !s.alive.Load(),
			RequestSent:     sent,
			Interrupted:     ctx.Err() != nil,
		}, err
	}
	if tObj, ok := startRes["turn"].(map[string]any); ok {
		if id, _ := tObj["id"].(string); id != "" {
			turn.mu.Lock()
			turn.turnID = id
			turn.mu.Unlock()
			if in.OnSteer != nil {
				in.OnSteer(func(c context.Context, text string, images []string) SteerStatus {
					return s.steer(c, turn, text, images)
				})
				defer in.OnSteer(nil)
			}
		}
	}

	select {
	case <-turn.doneCh:
		s.turnMu.Lock()
		if s.activeTurn == turn {
			s.activeTurn = nil
		}
		s.turnMu.Unlock()

		turn.mu.Lock()
		errTxt := turn.errText
		status := turn.status
		hitEOF := turn.eof
		turn.mu.Unlock()
		reply := turn.replySnapshot()

		if hitEOF || (!s.alive.Load() && !strings.EqualFold(status, "completed")) {
			if errTxt == "" {
				errTxt = strings.TrimSpace(s.stderr.String())
			}
			if errTxt == "" {
				errTxt = "codex app-server 在轮次完成前意外退出"
			}
			return TurnOutput{
				Reply:           reply,
				NativeSessionID: tid,
				ErrText:         errTxt,
				ProcessDead:     true,
				RequestSent:     true,
			}, fmt.Errorf("%s", errTxt)
		}
		if strings.EqualFold(status, "interrupted") {
			return TurnOutput{
				Reply:           reply,
				NativeSessionID: tid,
				ErrText:         errTxt,
				Interrupted:     true,
				RequestSent:     true,
			}, nil
		}
		if !strings.EqualFold(status, "completed") {
			if errTxt == "" {
				errTxt = fmt.Sprintf("codex turn ended with status=%q", status)
			}
		}
		return TurnOutput{Reply: reply, NativeSessionID: tid, ErrText: errTxt, RequestSent: true}, nil

	case <-s.eofCh:
		turn.mu.Lock()
		turn.closed = true
		turn.onProgress = nil
		turn.mu.Unlock()
		s.turnMu.Lock()
		if s.activeTurn == turn {
			s.activeTurn = nil
		}
		s.turnMu.Unlock()
		errTxt := strings.TrimSpace(s.stderr.String())
		if errTxt == "" {
			errTxt = "codex app-server 进程意外退出"
		}
		return TurnOutput{
			Reply:           turn.replySnapshot(),
			NativeSessionID: tid,
			ErrText:         errTxt,
			ProcessDead:     true,
			RequestSent:     true,
		}, fmt.Errorf("%s", errTxt)

	case <-ctx.Done():
		// 停止当前轮进度上报，保留 activeTurn 供 CancelTurn 发送 turn/interrupt。
		turn.mu.Lock()
		turn.closed = true
		turn.onProgress = nil
		turn.mu.Unlock()
		return TurnOutput{
			Reply:           turn.replySnapshot(),
			NativeSessionID: tid,
			Interrupted:     true,
			RequestSent:     true,
		}, ctx.Err()
	}
}

func (s *codexSession) CancelTurn(ctx context.Context) error {
	if s.tainted.Load() {
		return fmt.Errorf("codex session state uncertain after pre-ack cancel")
	}
	s.turnMu.Lock()
	turn := s.activeTurn
	s.turnMu.Unlock()
	if turn == nil {
		return nil
	}
	defer func() {
		s.turnMu.Lock()
		if s.activeTurn == turn {
			s.activeTurn = nil
		}
		s.turnMu.Unlock()
	}()

	if !s.alive.Load() {
		return io.ErrClosedPipe
	}
	tid := s.CurrentSessionID()
	turn.mu.Lock()
	turnID := turn.turnID
	turn.mu.Unlock()
	if tid == "" || turnID == "" {
		s.tainted.Store(true)
		return fmt.Errorf("no active codex turn id to interrupt")
	}

	_, err := s.callRPC(ctx, "turn/interrupt", map[string]any{
		"threadId": tid,
		"turnId":   turnID,
	})
	if err != nil {
		s.tainted.Store(true)
		return err
	}
	select {
	case <-turn.doneCh:
		return nil
	case <-s.eofCh:
		return io.ErrClosedPipe
	case <-ctx.Done():
		s.tainted.Store(true)
		return ctx.Err()
	}
}

func (s *codexSession) Close() error {
	s.closeOnce.Do(func() {
		s.alive.Store(false)
		terminateProcessGroup(s.cmd, s.stdin, 2*time.Second)
		s.eofOnce.Do(func() { close(s.eofCh) })
	})
	return nil
}

func codexInputs(text string, images []string) []map[string]any {
	inputs := make([]map[string]any, 0, 1+len(images))
	inputs = append(inputs, map[string]any{
		"type": "text",
		"text": text,
	})
	for _, img := range images {
		if p := strings.TrimSpace(img); p != "" {
			inputs = append(inputs, map[string]any{
				"type": "localImage",
				"path": p,
			})
		}
	}

	return inputs
}
