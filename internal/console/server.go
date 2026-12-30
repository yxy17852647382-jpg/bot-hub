package console

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	qrcode "github.com/skip2/go-qrcode"

	"github.com/agent-bridge/bot-hub/internal/assets"
	"github.com/agent-bridge/bot-hub/internal/config"
	"github.com/agent-bridge/bot-hub/internal/custody"
	"github.com/agent-bridge/bot-hub/internal/dingtalk"
	"github.com/agent-bridge/bot-hub/internal/executor"
	"github.com/agent-bridge/bot-hub/internal/feishu"
	"github.com/agent-bridge/bot-hub/internal/im"
	"github.com/agent-bridge/bot-hub/internal/router"
	"github.com/agent-bridge/bot-hub/internal/scheduler"
	"github.com/agent-bridge/bot-hub/internal/service"
	"github.com/agent-bridge/bot-hub/internal/store"
	"github.com/agent-bridge/bot-hub/internal/tunnel"
)

// 绑定页面只需识别新应用。平台密钥不放入轮询结果。
type boundApplication struct {
	AppID string `json:"app_id"`
	Brand string `json:"brand"`
}

type qrSetupSession struct {
	ID        string              `json:"id"`
	Platform  string              `json:"platform"` // "feishu" | "dingtalk"
	Status    string              `json:"status"`   // "initializing" | "qr_ready" | "polling" | "succeeded" | "failed"
	QR        *feishu.QRReadyInfo `json:"qr,omitempty"`
	Result    *boundApplication   `json:"result,omitempty"`
	Error     string              `json:"error,omitempty"`
	BotName   string              `json:"bot_name"`
	UpdatedAt int64               `json:"updated_at"`
}

type Server struct {
	cfg       *config.Config
	store     *store.Store
	router    *router.Router
	custody   *custody.Manager
	scheduler *scheduler.Scheduler

	version      string
	startedAt    time.Time
	adminToken   string
	csrfToken    string
	loginLimiter *loginRateLimiter
	tunnel       *tunnel.Manager

	qrMu       sync.RWMutex
	qrSessions map[string]*qrSetupSession

	remoteQRMu    sync.Mutex
	lastQRURL     string
	lastQRDataURL string

	updateMu        sync.RWMutex
	cachedUpdate    *service.UpdateInfo
	updateCheckedAt time.Time

	onBotAdded       func(config.BotConfig)
	onBotDeleted     func(string)
	onRestartSignal  func()
	restartRequested atomic.Bool

	httpSrvMu sync.Mutex
	httpSrv   *http.Server
}

func NewServer(
	cfg *config.Config,
	st *store.Store,
	rt *router.Router,
	cm *custody.Manager,
	sc *scheduler.Scheduler,
	onBotAdded func(config.BotConfig),
) (*Server, error) {
	adminTok, err := loadOrCreateToken(filepath.Join(st.StateDir, "admin.token"), 32)
	if err != nil {
		return nil, err
	}
	csrfTok, err := loadOrCreateToken(filepath.Join(st.StateDir, "csrf.token"), 24)
	if err != nil {
		return nil, err
	}
	return &Server{
		cfg:          cfg,
		store:        st,
		router:       rt,
		custody:      cm,
		scheduler:    sc,
		startedAt:    time.Now(),
		adminToken:   adminTok,
		csrfToken:    csrfTok,
		loginLimiter: newLoginRateLimiter(),
		qrSessions:   make(map[string]*qrSetupSession),
		onBotAdded:   onBotAdded,
	}, nil
}

func (s *Server) SetTunnelManager(tm *tunnel.Manager) {
	s.tunnel = tm
	if tm != nil {
		tm.SetHandler(http.HandlerFunc(s.handleRoot))
	}
}

func loadOrCreateToken(path string, byteLen int) (string, error) {
	if b, err := os.ReadFile(path); err == nil {
		if s := strings.TrimSpace(string(b)); s != "" {
			return s, nil
		}
	}
	buf := make([]byte, byteLen)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	tok := hex.EncodeToString(buf)
	if err := os.WriteFile(path, []byte(tok+"\n"), 0o600); err != nil {
		return "", err
	}
	return tok, nil
}

func (s *Server) currentVersion() string {
	if strings.TrimSpace(s.version) != "" {
		return strings.TrimSpace(s.version)
	}
	return "v0.2.33"
}

func (s *Server) refreshUpdateCache(ctx context.Context) service.UpdateInfo {
	checkCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	info := service.CheckUpdate(checkCtx, s.cfg, s.currentVersion(), true)
	// Only cache when remote check returned a latest version or explicitly confirmed up-to-date
	if info.LatestVersion != "" || !strings.Contains(info.Message, "失败") {
		s.updateMu.Lock()
		cp := info
		s.cachedUpdate = &cp
		s.updateCheckedAt = time.Now()
		s.updateMu.Unlock()
	}
	return info
}

func (s *Server) getCachedUpdate() *service.UpdateInfo {
	s.updateMu.RLock()
	defer s.updateMu.RUnlock()
	if s.cachedUpdate == nil {
		return nil
	}
	cp := *s.cachedUpdate
	return &cp
}

func (s *Server) startUpdateChecker(ctx context.Context) {
	go func() {
		select {
		case <-ctx.Done():
			return
		case <-time.After(5 * time.Second):
			s.refreshUpdateCache(ctx)
		}
		ticker := time.NewTicker(30 * time.Minute)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				s.refreshUpdateCache(ctx)
			}
		}
	}()
}

func (s *Server) SetOnRestartSignal(fn func()) {
	s.onRestartSignal = fn
}

func (s *Server) RestartRequested() bool {
	return s.restartRequested.Load()
}

func (s *Server) requestSelfRestart() {
	s.restartRequested.Store(true)
	go func() {
		time.Sleep(350 * time.Millisecond)
		tunnel.PrepareRestart(s.cfg)
		if s.onRestartSignal != nil {
			s.onRestartSignal()
		}
		s.httpSrvMu.Lock()
		srv := s.httpSrv
		s.httpSrvMu.Unlock()
		if srv != nil {
			shutCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_ = srv.Shutdown(shutCtx)
			cancel()
		}
	}()
}

func (s *Server) Listen() (net.Listener, error) {
	cc := s.cfg.ConsoleSnapshot()
	host := strings.TrimSpace(cc.Host)
	if host == "" {
		host = "127.0.0.1"
	}
	port := cc.Port
	if port <= 0 {
		port = 8766
	}
	addr := net.JoinHostPort(strings.Trim(host, "[]"), fmt.Sprintf("%d", port))
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("listen %s: %w", addr, err)
	}
	return ln, nil
}

func (s *Server) Serve(ctx context.Context, ln net.Listener) error {
	s.startUpdateChecker(ctx)
	mux := http.NewServeMux()
	mux.HandleFunc("/", s.handleRoot)
	srv := &http.Server{
		Addr:              ln.Addr().String(),
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}
	s.httpSrvMu.Lock()
	s.httpSrv = srv
	s.httpSrvMu.Unlock()
	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}()
	if err := srv.Serve(ln); err != nil && err != http.ErrServerClosed {
		return err
	}
	return nil
}

func (s *Server) handleRoot(w http.ResponseWriter, r *http.Request) {
	path := r.URL.Path

	isGetOrHead := r.Method == http.MethodGet || r.Method == http.MethodHead

	// Public brand icons (needed on login screen & browser tab)
	if isGetOrHead {
		if path == "/favicon.png" || path == "/favicon.ico" {
			w.Header().Set("Content-Type", "image/png")
			w.Header().Set("Cache-Control", "public, max-age=86400")
			if r.Method == http.MethodGet {
				_, _ = w.Write(assets.FaviconPNG)
			}
			return
		}
		if path == "/favicon.svg" {
			w.Header().Set("Content-Type", "image/svg+xml")
			w.Header().Set("Cache-Control", "public, max-age=86400")
			if r.Method == http.MethodGet {
				_, _ = w.Write(assets.FaviconSVG)
			}
			return
		}
	}

	// Web Key login / logout endpoints
	if path == "/api/auth/login" && r.Method == http.MethodPost {
		s.handleAuthLogin(w, r)
		return
	}
	if path == "/api/auth/logout" && r.Method == http.MethodPost {
		s.handleAuthLogout(w, r)
		return
	}

	// Health probe for daemon readiness (strictly minimal when unauthenticated)
	if path == "/api/status" && isGetOrHead {
		mode, issuedAt := s.authenticateRequest(r)
		if mode == authSessionCookie {
			s.maybeRenewSessionCookie(w, r, issuedAt)
		}
		s.handleStatus(w, r, mode != authNone)
		return
	}

	// Serve embedded Console UI HTML and plush bot avatars (gated by Web Key login)
	if isGetOrHead && !strings.HasPrefix(path, "/api/") {
		mode, issuedAt := s.authenticateRequest(r)
		if mode == authNone {
			if strings.HasPrefix(path, "/avatars/") {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			s.serveLoginPage(w, r)
			return
		}
		if strings.HasPrefix(path, "/avatars/") && strings.HasSuffix(path, ".png") {
			name := strings.TrimPrefix(path, "/avatars/")
			if !strings.Contains(name, "/") && !strings.Contains(name, "..") {
				if data, err := assets.AvatarsFS.ReadFile("avatars/" + name); err == nil {
					w.Header().Set("Content-Type", "image/png")
					w.Header().Set("Cache-Control", "private, max-age=86400")
					_, _ = w.Write(data)
					return
				}
			}
			http.NotFound(w, r)
			return
		}
		if mode == authSessionCookie {
			s.maybeRenewSessionCookie(w, r, issuedAt)
		}
		html := strings.ReplaceAll(string(assets.ConsoleUIHTML), "__FOB_CSRF_TOKEN__", s.csrfToken)
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		_, _ = w.Write([]byte(html))
		return
	}

	if path == "/api/events" && r.Method == http.MethodGet {
		mode, issuedAt := s.authenticateRequest(r)
		if mode == authNone {
			writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "invalid_auth_token"})
			return
		}
		if mode == authSessionCookie {
			s.maybeRenewSessionCookie(w, r, issuedAt)
		}
		s.handleSSE(w, r)
		return
	}

	authKind, issuedAt := s.authenticateRequest(r)
	if authKind == authNone {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "invalid_auth_token"})
		return
	}
	if authKind == authSessionCookie && !(path == "/api/config/remote" && r.Method == http.MethodPost) {
		s.maybeRenewSessionCookie(w, r, issuedAt)
	}

	if path == "/api/setup/dingtalk-card-template" && r.Method == http.MethodGet {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Content-Disposition", `attachment; filename="bothub-dingtalk-approval-card.json"`)
		w.Header().Set("Cache-Control", "no-store")
		_, _ = w.Write(assets.DingTalkApprovalCardTemplate)
		return
	}

	switch {
	case path == "/api/config" && r.Method == http.MethodGet:
		s.handleGetConfig(w, r)
	case path == "/api/models" && r.Method == http.MethodGet:
		writeJSON(w, http.StatusOK, executor.DiscoverModels(s.cfg, r.URL.Query().Get("refresh") == "1"))
	case (path == "/api/messages" || path == "/api/messages/topic") && r.Method == http.MethodGet:
		s.handleListMessages(w, r)
	case path == "/api/messages/card/refresh" && r.Method == http.MethodPost:
		s.handleRefreshReviewCard(w, r)
	case path == "/api/approvals/target" && r.Method == http.MethodGet:
		s.handleWorkApproval(w, r)
	case path == "/api/approvals" && r.Method == http.MethodGet:
		raw, _ := s.store.ListApprovals(r.URL.Query().Get("bot_id"), r.URL.Query().Get("status"), 100)
		items := make([]store.Approval, 0, len(raw))
		for _, a := range raw {
			if a.ActionType == "personal_reply" {
				continue
			}
			items = append(items, a)
		}
		writeJSON(w, http.StatusOK, map[string]any{"items": items})
	case path == "/api/approvals/decide" && r.Method == http.MethodPost:
		s.handleDecideApproval(w, r)
	case path == "/api/sessions" && r.Method == http.MethodGet:
		s.handleSessionList(w, r)
	case path == "/api/sessions/history" && r.Method == http.MethodGet:
		s.handleSessionHistory(w, r)
	case path == "/api/sessions/action" && r.Method == http.MethodPost:
		s.handleSessionAction(w, r)
	case path == "/api/works" && r.Method == http.MethodGet:
		s.handleWorkList(w, r)
	case path == "/api/works/history" && r.Method == http.MethodGet:
		s.handleListMessages(w, r)
	case path == "/api/works/model" && r.Method == http.MethodPost:
		s.handleWorkModel(w, r)
	case path == "/api/works/focus" && r.Method == http.MethodPost:
		s.handleWorkFocus(w, r)
	case path == "/api/works/takeover" && r.Method == http.MethodPost:
		s.handleWorkTakeover(w, r)
	case path == "/api/works/release" && r.Method == http.MethodPost:
		s.handleWorkRelease(w, r)
	case path == "/api/works/handoff" && r.Method == http.MethodGet:
		s.handleWorkHandoff(w, r)
	case path == "/api/todos" && r.Method == http.MethodGet:
		botID := r.URL.Query().Get("bot_id")
		items, _ := s.store.ListTodos(botID, r.URL.Query().Get("status"), 100)
		writeJSON(w, http.StatusOK, map[string]any{
			"items":      items,
			"open_count": s.store.CountOpenTodos(botID),
		})
	case path == "/api/todos/create" && r.Method == http.MethodPost:
		s.handleTodoCreate(w, r)
	case path == "/api/todos/update" && r.Method == http.MethodPost:
		s.handleTodoUpdate(w, r)
	case path == "/api/todos/delete" && r.Method == http.MethodPost:
		s.handleTodoDelete(w, r)
	case path == "/api/crons" && r.Method == http.MethodGet:
		botID := r.URL.Query().Get("bot_id")
		jobID := r.URL.Query().Get("job_id")
		jobs, _ := s.store.ListScheduledJobs(botID)
		if jobs == nil {
			jobs = []store.ScheduledJob{}
		}
		enabledCnt := 0
		for i := range jobs {
			if b, ok := s.cfg.BotByID(jobs[i].BotID); ok {
				jobs[i].BotName = b.Name
			}
			jobs[i].Running = s.scheduler.IsRunning(jobs[i].JobID)
			if jobs[i].Enabled {
				enabledCnt++
				if jobs[i].NextRunAt != nil && *jobs[i].NextRunAt <= float64(time.Now().Unix()) {
					if next := scheduler.NextRunTimestamp(jobs[i].CronExpr, jobs[i].Timezone); next != nil {
						jobs[i].NextRunAt = next
					}
				}
			} else {
				jobs[i].NextRunAt = nil
			}
		}
		runs, _ := s.store.ListScheduledJobRuns(jobID, 30)
		if runs == nil {
			runs = []store.ScheduledJobRun{}
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"items":         jobs,
			"jobs":          jobs,
			"runs":          runs,
			"enabled_count": enabledCnt,
		})
	case path == "/api/crons/preview" && r.Method == http.MethodGet:
		next, err := scheduler.PreviewCron(r.URL.Query().Get("cron_expr"), r.URL.Query().Get("timezone"), 5)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "formatted": next, "next_runs": next})
	case path == "/api/crons/save" && r.Method == http.MethodPost:
		s.handleCronSave(w, r)
	case path == "/api/crons/toggle" && r.Method == http.MethodPost:
		s.handleCronToggle(w, r)
	case path == "/api/crons/delete" && r.Method == http.MethodPost:
		s.handleCronDelete(w, r)
	case path == "/api/crons/run" && r.Method == http.MethodPost:
		s.handleCronRun(w, r)
	case path == "/api/crons/cancel" && r.Method == http.MethodPost:
		s.handleCronCancel(w, r)
	case path == "/api/crons/run-detail" && r.Method == http.MethodGet:
		s.handleCronRunDetail(w, r)
	case path == "/api/personal/state" && r.Method == http.MethodGet:
		s.handlePersonalState(w, r)
	case path == "/api/personal/oauth/start" && r.Method == http.MethodPost:
		sess, err := s.custody.StartOAuthLogin()
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "session": sess})
	case path == "/api/personal/oauth/status" && r.Method == http.MethodGet:
		sess, ok := s.custody.GetOAuthSession(r.URL.Query().Get("id"))
		if !ok {
			writeJSON(w, http.StatusNotFound, map[string]any{"ok": false, "error": "session_not_found"})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "session": sess})
	case path == "/api/personal/oauth/logout" && r.Method == http.MethodPost:
		_ = s.custody.Logout()
		pc := s.store.GetPersonalConfigFor("feishu")
		pc.Enabled = false
		_ = s.store.SavePersonalConfigFor("feishu", pc)
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
	case path == "/api/personal/dingtalk/login/start" && r.Method == http.MethodPost:
		sess, err := s.custody.StartDingTalkLogin()
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "session": sess})
	case path == "/api/personal/dingtalk/login/status" && r.Method == http.MethodGet:
		sess, ok := s.custody.GetDingTalkLoginSession(r.URL.Query().Get("id"))
		if !ok {
			writeJSON(w, http.StatusNotFound, map[string]any{"ok": false, "error": "session_not_found"})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "session": sess})
	case path == "/api/personal/dingtalk/logout" && r.Method == http.MethodPost:
		_ = s.custody.LogoutDingTalk(r.Context())
		pc := s.store.GetPersonalConfigFor("dingtalk")
		pc.Enabled = false
		_ = s.store.SavePersonalConfigFor("dingtalk", pc)
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
	case path == "/api/personal/dingtalk/sync-chats" && r.Method == http.MethodPost:
		items, err := s.custody.SyncDingTalkChats(r.Context())
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"ok": false, "error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "count": len(items), "items": items})
	case path == "/api/personal/dingtalk/poll-now" && r.Method == http.MethodPost:
		res, _ := s.custody.PollDingTalkOnce(r.Context())
		writeJSON(w, http.StatusOK, res)
	case path == "/api/personal/candidates" && r.Method == http.MethodGet:
		plat := im.NormalizePlatform(r.URL.Query().Get("platform"))
		refresh := r.URL.Query().Get("refresh") == "1"
		items, err := s.custody.ListCandidatesFor(r.Context(), plat, r.URL.Query().Get("q"), r.URL.Query().Get("chat_type"), refresh)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"ok": false, "error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "platform": plat, "items": items})
	case path == "/api/personal/sync-chats" && r.Method == http.MethodPost:
		plat := im.NormalizePlatform(r.URL.Query().Get("platform"))
		var items []custody.CandidateItem
		var err error
		if plat == im.PlatformDingTalk {
			items, err = s.custody.SyncDingTalkChats(r.Context())
		} else {
			items, err = s.custody.SyncChats(r.Context())
		}
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"ok": false, "error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "platform": plat, "count": len(items), "items": items})
	case path == "/api/message-image" && r.Method == http.MethodGet:
		s.handleTurnImage(w, r)
	case path == "/api/meme-image" && r.Method == http.MethodGet:
		s.serveSafeLocalImage(w, r, filepath.Join(s.cfg.Service.BotHubRoot, "memes"), r.URL.Query().Get("path"))
	case path == "/api/personal/config" && r.Method == http.MethodPost:
		s.handlePersonalConfigSave(w, r)
	case path == "/api/personal/rules/save" && r.Method == http.MethodPost:
		s.handlePersonalRuleSave(w, r)
	case path == "/api/personal/rules/delete" && r.Method == http.MethodPost:
		s.handlePersonalRuleDelete(w, r)
	case path == "/api/personal/poll-now" && r.Method == http.MethodPost:
		plat := im.NormalizePlatform(r.URL.Query().Get("platform"))
		if plat == im.PlatformDingTalk {
			res, _ := s.custody.PollDingTalkOnce(r.Context())
			writeJSON(w, http.StatusOK, res)
		} else {
			res, _ := s.custody.PollOnce(r.Context())
			writeJSON(w, http.StatusOK, res)
		}
	case path == "/api/personal/drafts/send" && r.Method == http.MethodPost:
		s.handleDraftAction(w, r, "send")
	case path == "/api/personal/drafts/todo" && r.Method == http.MethodPost:
		s.handleDraftAction(w, r, "todo")
	case path == "/api/personal/drafts/ignore" && r.Method == http.MethodPost:
		s.handleDraftAction(w, r, "ignore")
	case path == "/api/toggle" && r.Method == http.MethodPost:
		s.handleToggle(w, r)
	case path == "/api/bots/role" && (r.Method == http.MethodPost || r.Method == http.MethodGet):
		s.handleBotRole(w, r)
	case path == "/api/bots/save" && r.Method == http.MethodPost:
		s.handleBotSave(w, r)
	case path == "/api/bots/toggle" && r.Method == http.MethodPost:
		s.handleBotToggle(w, r)
	case path == "/api/bots/delete" && r.Method == http.MethodPost:
		s.handleBotDelete(w, r)
	case path == "/api/groups/sync" && r.Method == http.MethodPost:
		s.handleGroupsSync(w, r)
	case path == "/api/config/groups" && r.Method == http.MethodPost:
		s.handleConfigGroups(w, r)
	case path == "/api/config/router" && r.Method == http.MethodPost:
		s.handleConfigRouter(w, r)
	case path == "/api/config/system" && r.Method == http.MethodPost:
		s.handleConfigSystem(w, r)
	case path == "/api/config/remote" && r.Method == http.MethodPost:
		s.handleConfigRemote(w, r, authKind)
	case path == "/api/remote/status" && r.Method == http.MethodGet:
		w.Header().Set("Cache-Control", "private, no-store")
		includeKey := r.URL.Query().Get("full") == "1"
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "remote": s.buildRemoteStatus(includeKey)})
	case path == "/api/config/memes" && r.Method == http.MethodPost:
		s.handleConfigMemes(w, r)
	case path == "/api/setup/feishu-qr/start" && r.Method == http.MethodPost:
		s.handleQRSetupStart(w, r)
	case path == "/api/setup/feishu-qr/status" && r.Method == http.MethodGet:
		s.handleQRSetupStatus(w, r)
	case path == "/api/setup/dingtalk-qr/start" && r.Method == http.MethodPost:
		s.handleDingTalkQRSetupStart(w, r)
	case path == "/api/setup/dingtalk-qr/status" && r.Method == http.MethodGet:
		s.handleQRSetupStatus(w, r)
	case path == "/api/setup/feishu-permissions-json" && r.Method == http.MethodGet:
		writeJSON(w, http.StatusOK, map[string]any{"json": feishu.BulkPermissionsJSON()})
	case path == "/api/deps/status" && r.Method == http.MethodGet:
		s.handleDepsStatus(w, r)
	case path == "/api/deps/install" && r.Method == http.MethodPost:
		s.handleDepsInstall(w, r)
	case path == "/api/monitor/overview" && r.Method == http.MethodGet:
		s.handleMonitorOverview(w, r)
	case path == "/api/monitor/logs" && r.Method == http.MethodGet:
		s.handleMonitorLogs(w, r)
	case path == "/api/system/version" && r.Method == http.MethodGet:
		if r.URL.Query().Get("check") == "1" {
			info := s.refreshUpdateCache(r.Context())
			writeJSON(w, http.StatusOK, info)
			return
		}
		if cached := s.getCachedUpdate(); cached != nil {
			writeJSON(w, http.StatusOK, cached)
			return
		}
		info := service.CheckUpdate(r.Context(), s.cfg, s.currentVersion(), false)
		writeJSON(w, http.StatusOK, info)
	case path == "/api/system/update" && r.Method == http.MethodPost:
		info, err := service.ApplyUpdate(r.Context(), s.cfg, s.currentVersion())
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": err.Error(), "info": info})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "restarting": true, "info": info})
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
		s.requestSelfRestart()
	case path == "/api/system/autostart" && r.Method == http.MethodPost:
		var body struct {
			Enabled bool `json:"enabled"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "invalid_json"})
			return
		}
		en := body.Enabled
		if err := service.SetAutoStart(s.cfg, en); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": err.Error()})
			return
		}
		if err := s.cfg.Mutate(func(c *config.Config) {
			v := en
			c.Service.AutoStart = &v
		}); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"ok": false, "error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "auto_start": service.GetAutoStartStatus(s.cfg)})
	default:
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "not_found"})
	}
}

func (s *Server) handleStatus(w http.ResponseWriter, _ *http.Request, authed bool) {
	if !authed {
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":            true,
			"service":       "bot-hub",
			"authenticated": false,
		})
		return
	}
	pb := s.cfg.PrimaryBot()
	resp := map[string]any{
		"ok":             true,
		"authenticated":  true,
		"service":        "bot-hub",
		"bot_id":         pb.BotID,
		"assistant_name": pb.Name,
		"owner_name":     pb.OwnerName,
		"enabled":        s.cfg.PolicySnapshot().Enabled,
		"enable_read":    s.cfg.Policy.EnableRead,
		"enable_write":   s.cfg.Policy.EnableWrite,
		"casual_enabled": s.cfg.Policy.EnableCasual,
		"persist_config": s.cfg.Service.PersistConfig,
		"bridge": map[string]any{
			"feishu_connected": s.router.AllConnected(),
			"card_connected":   s.router.AllConnected(),
			"mode":             "live",
		},
		"backend": map[string]any{
			"reachable":              true,
			"installed_engines":      s.detectInstalledEngines(),
			"installed_engine_count": len(s.detectInstalledEngines()),
			"orca_available":         s.router.OrcaAvailable(),
		},
		"pending_approvals":        s.store.CountPendingApprovals(""),
		"open_todos":               s.store.CountOpenTodos(""),
		"total_messages":           s.store.CountMessages(),
		"enabled_crons":            s.store.CountEnabledCrons(""),
		"pending_personal_drafts":  s.store.CountPendingPersonalDrafts(),
		"personal_custody_enabled": false,
	}
	feishuPCActive := s.hasBoundBot() && s.custody.AccountStatus().LoggedIn && s.store.GetPersonalConfig().Enabled
	dingtalkPCActive := s.store.GetPersonalConfigFor("dingtalk").Enabled
	resp["personal_custody_enabled"] = feishuPCActive || dingtalkPCActive
	if upd := s.getCachedUpdate(); upd != nil {
		resp["update"] = upd
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleSSE(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	ch := s.store.Subscribe()
	defer s.store.Unsubscribe(ch)

	_, _ = fmt.Fprintf(w, "data: {\"type\":\"ready\",\"ok\":true}\n\n")
	flusher.Flush()
	ticker := time.NewTicker(20 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case <-ticker.C:
			_, _ = fmt.Fprintf(w, ": ping\n\n")
			flusher.Flush()
		case ev, ok := <-ch:
			if !ok {
				return
			}
			b, _ := json.Marshal(ev)
			// Emit default message event so EventSource.onmessage fires immediately in real time
			_, _ = fmt.Fprintf(w, "data: %s\n\n", string(b))
			flusher.Flush()
		}
	}
}

func isRawIDString(s string) bool {
	s = strings.TrimSpace(s)
	return strings.HasPrefix(s, "ou_") || strings.HasPrefix(s, "oc_") || strings.HasPrefix(s, "on_")
}

func (s *Server) friendlyOwnerName(botID string) string {
	if b, ok := s.cfg.BotByID(botID); ok {
		if n := strings.TrimSpace(b.OwnerName); n != "" && !strings.EqualFold(n, "Owner") && !isRawIDString(n) {
			return n
		}
	}
	return "主人"
}

func (s *Server) friendlyBotName(botID string) string {
	if b, ok := s.cfg.BotByID(botID); ok {
		if n := strings.TrimSpace(b.Name); n != "" {
			return n
		}
	}
	if strings.TrimSpace(botID) != "" {
		return strings.TrimSpace(botID)
	}
	return "机器人"
}

func (s *Server) friendlyChatName(botID, chatID, chatName, chatType string) string {
	chatName = strings.TrimSpace(chatName)
	if chatType == "p2p" {
		if chatName == "" || isRawIDString(chatName) || strings.HasPrefix(chatName, "私聊") || chatName == "个人私聊" {
			return s.friendlyBotName(botID)
		}
		return chatName
	}
	if chatName != "" && !isRawIDString(chatName) {
		return chatName
	}
	if b, ok := s.cfg.BotByID(botID); ok {
		for _, g := range b.Groups {
			if g.ChatID == chatID && strings.TrimSpace(g.Name) != "" && !isRawIDString(g.Name) {
				return strings.TrimSpace(g.Name)
			}
		}
	}
	if strings.HasPrefix(chatName, "ou_") {
		return s.friendlyBotName(botID)
	}
	return chatName
}

func (s *Server) detectInstalledEngines() []string {
	bins := s.cfg.BinariesSnapshot()
	out := make([]string, 0, 3)
	if bins.Codex != "" || config.DetectBinary("codex") != "" {
		out = append(out, config.EngineCodex)
	}
	if bins.Claude != "" || config.DetectBinary("claude") != "" {
		out = append(out, config.EngineClaude)
	}
	if bins.Antigravity != "" || config.DetectBinary("agy") != "" {
		out = append(out, config.EngineAntigravity)
	}
	return out
}

// 常规配置只返回凭据是否已设置。Web Key 通过单独的显式查看操作读取。
func memeSettings(m config.MemesConfig) map[string]any {
	return map[string]any{
		"enabled": m.Enabled, "strategy": m.Strategy,
		"local_weight": m.LocalWeight, "online_weight": m.OnlineWeight,
		"online_provider": m.OnlineProvider, "apihz_id": m.ApiHZID,
		"has_memecub_token": strings.TrimSpace(m.MemeCubToken) != "",
		"has_klipy_key":     strings.TrimSpace(m.KlipyAPIKey) != "",
		"has_ruseo_key":     strings.TrimSpace(m.RuseoAPIKey) != "",
		"has_apihz_key":     strings.TrimSpace(m.ApiHZKey) != "",
	}
}

func (s *Server) handleGetConfig(w http.ResponseWriter, _ *http.Request) {
	policy := s.cfg.PolicySnapshot()
	svc := s.cfg.ServiceSnapshot()
	pb := s.cfg.PrimaryBot()
	safeBots := s.safeBoundBots()
	px := s.cfg.ProxySnapshot()
	bins := s.cfg.BinariesSnapshot()
	writeJSON(w, http.StatusOK, map[string]any{
		"default_role_prompt":        config.DefaultRolePrompt,
		"bot_id":                     pb.BotID,
		"assistant_name":             pb.Name,
		"owner_name":                 pb.OwnerName,
		"owner_open_id":              pb.OwnerOpenID,
		"enabled":                    policy.Enabled,
		"enable_read":                policy.EnableRead,
		"enable_write":               policy.EnableWrite,
		"casual_enabled":             policy.EnableCasual,
		"approval_notify_mode":       policy.ApprovalNotifyMode,
		"typing_ack_enabled":         policy.TypingAckEnabled,
		"config_path":                s.cfg.ConfigPath,
		"update_repo":                svc.UpdateRepo,
		"auto_start":                 service.GetAutoStartStatus(s.cfg),
		"default_workspace":          svc.DefaultWorkspace,
		"privacy_deny_paths":         policy.PrivacyDenyPaths,
		"default_privacy_deny_paths": config.DefaultPrivacyDenyPaths(),
		"binaries":                   bins,
		"network": map[string]string{
			"proxy_url":        px.HTTPSProxy,
			"no_proxy":         px.NoProxy,
			"default_no_proxy": config.DefaultNoProxy,
		},
		"bots":              safeBots,
		"groups":            pb.Groups,
		"installed_engines": s.detectInstalledEngines(),
		"memes":             memeSettings(s.cfg.MemesSnapshot()),
		"orca_available":    s.router.OrcaAvailable(),
		"remote":            s.buildRemoteStatus(false),
	})
}

func (s *Server) cachedQRDataURL(targetURL string) string {
	targetURL = strings.TrimSpace(targetURL)
	if targetURL == "" {
		return ""
	}
	s.remoteQRMu.Lock()
	defer s.remoteQRMu.Unlock()
	if targetURL == s.lastQRURL && s.lastQRDataURL != "" {
		return s.lastQRDataURL
	}
	png, err := qrcode.Encode(targetURL, qrcode.Medium, 220)
	if err != nil || len(png) == 0 {
		return ""
	}
	dataURL := "data:image/png;base64," + base64.StdEncoding.EncodeToString(png)
	s.lastQRURL = targetURL
	s.lastQRDataURL = dataURL
	return dataURL
}

func (s *Server) buildRemoteStatus(includeFullConfig bool) map[string]any {
	cc := s.cfg.ConsoleSnapshot()
	port := cc.Port
	if port <= 0 {
		port = 8766
	}
	var st tunnel.Status
	if s.tunnel != nil {
		st = s.tunnel.Snapshot()
	} else {
		st = tunnel.Status{
			Enabled: cc.TunnelEnabled,
			Mode:    cc.TunnelMode,
			State:   "stopped",
		}
	}

	out := map[string]any{
		"config_path":         s.cfg.ConfigPath,
		"local_url":           cc.LocalBaseURL(),
		"local_host_port":     cc.LocalHostPort(),
		"local_port":          port,
		"tunnel_enabled":      cc.TunnelEnabled,
		"tunnel_mode":         cc.TunnelMode,
		"tunnel_public_url":   cc.TunnelPublicURL,
		"has_tunnel_token":    strings.TrimSpace(cc.TunnelToken) != "",
		"tunnel_notify_owner": cc.NotifyOwnerEnabled(),
		"tunnel":              st,
		"qr_data_url":         s.cachedQRDataURL(st.PublicURL),
	}
	if includeFullConfig {
		out["web_key"] = cc.WebKey
	}
	return out
}

func (s *Server) handleConfigRemote(w http.ResponseWriter, r *http.Request, authKind authMode) {
	var body struct {
		WebKey                  *string `json:"web_key"`
		RandomWebKey            bool    `json:"random_web_key"`
		TunnelEnabled           *bool   `json:"tunnel_enabled"`
		TunnelMode              *string `json:"tunnel_mode"`
		TunnelToken             *string `json:"tunnel_token"`
		TunnelPublicURL         *string `json:"tunnel_public_url"`
		ExpectedTunnelPublicURL *string `json:"expected_tunnel_public_url"`
		ForceOverwrite          bool    `json:"force_overwrite"`
		TunnelNotifyOwner       *bool   `json:"tunnel_notify_owner"`
		Reconnect               bool    `json:"reconnect"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "invalid_json"})
		return
	}

	hasConfigMutation := body.RandomWebKey ||
		body.WebKey != nil ||
		body.TunnelEnabled != nil ||
		body.TunnelMode != nil ||
		body.TunnelToken != nil ||
		body.TunnelPublicURL != nil ||
		body.TunnelNotifyOwner != nil

	// Pure runtime reconnect: skip disk persistence and verify live worker state before restarting.
	if body.Reconnect && !hasConfigMutation {
		reconnected := false
		reason := "disabled"
		if s.tunnel != nil {
			reconnected, reason, _ = s.tunnel.TryReconnect()
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":               true,
			"reconnected":      reconnected,
			"reconnect_reason": reason,
			"remote":           s.buildRemoteStatus(authKind == authAdminToken),
		})
		return
	}

	errConflict := errors.New("public_url_conflict")
	var conflictCurrentURL string
	prevKey := s.cfg.CurrentWebKey()
	updatedCC, err := s.cfg.UpdateConsole(func(cand *config.ConsoleConfig) error {
		if !body.ForceOverwrite && body.TunnelPublicURL != nil && body.ExpectedTunnelPublicURL != nil {
			curPub := strings.TrimSpace(cand.TunnelPublicURL)
			wantPub := strings.TrimSpace(*body.TunnelPublicURL)
			expPub := strings.TrimSpace(*body.ExpectedTunnelPublicURL)
			if curPub != expPub && curPub != wantPub {
				conflictCurrentURL = curPub
				return errConflict
			}
		}
		if body.RandomWebKey {
			cand.WebKey = config.GenerateWebKey()
		} else if body.WebKey != nil {
			cand.WebKey = strings.TrimSpace(*body.WebKey)
		}
		if body.TunnelMode != nil {
			cand.TunnelMode = strings.TrimSpace(*body.TunnelMode)
		}
		if body.TunnelToken != nil {
			if tok := strings.TrimSpace(*body.TunnelToken); tok != "" {
				cand.TunnelToken = tok
			}
		}
		if body.TunnelPublicURL != nil {
			cand.TunnelPublicURL = strings.TrimSpace(*body.TunnelPublicURL)
		}
		if body.TunnelNotifyOwner != nil {
			v := *body.TunnelNotifyOwner
			cand.TunnelNotifyOwner = &v
		}
		if body.TunnelEnabled != nil {
			cand.TunnelEnabled = *body.TunnelEnabled
		}
		return nil
	})
	if err != nil {
		if errors.Is(err, errConflict) {
			writeJSON(w, http.StatusConflict, map[string]any{
				"ok":                 false,
				"conflict":           true,
				"current_public_url": conflictCurrentURL,
				"error":              "其他设备刚刚更新了公网访问域名",
				"remote":             s.buildRemoteStatus(authKind == authAdminToken),
			})
			return
		}
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": err.Error(), "remote": s.buildRemoteStatus(true)})
		return
	}

	if updatedCC.WebKey != prevKey && authKind == authSessionCookie {
		s.issueSessionCookie(w, r)
	}
	reconnected := false
	reason := ""
	if s.tunnel != nil {
		if body.Reconnect && updatedCC.TunnelEnabled {
			reconnected, reason, _ = s.tunnel.TryReconnect()
		} else {
			s.tunnel.Sync()
		}
	}
	includeFull := body.RandomWebKey || body.WebKey != nil || authKind == authAdminToken
	resp := map[string]any{"ok": true, "remote": s.buildRemoteStatus(includeFull)}
	if body.Reconnect {
		resp["reconnected"] = reconnected
		resp["reconnect_reason"] = reason
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleDecideApproval(w http.ResponseWriter, r *http.Request) {
	var body struct {
		ActionID string `json:"action_id"`
		Decision string `json:"decision"`
		Approve  *bool  `json:"approve"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "invalid_json"})
		return
	}
	dec := strings.ToLower(strings.TrimSpace(body.Decision))
	if dec == "" && body.Approve != nil {
		if *body.Approve {
			dec = "approve"
		} else {
			dec = "reject"
		}
	}
	switch dec {
	case "approve", "approved", "reject", "rejected", "ignore", "ignored":
	default:
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "invalid_decision"})
		return
	}
	appr, ok, err := s.router.DecideApproval(r.Context(), body.ActionID, dec, "console")
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	status := ""
	if appr != nil {
		status = appr.Status
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":       ok,
		"status":   status,
		"approval": appr,
	})
}

func (s *Server) handleWorkModel(w http.ResponseWriter, r *http.Request) {
	var body struct {
		WorkID string `json:"work_id"`
		Engine string `json:"engine"`
		Model  string `json:"model"`
		Effort string `json:"effort"`
	}
	_ = json.NewDecoder(r.Body).Decode(&body)
	item, err := s.router.UpdateWorkSessionModel(body.WorkID, body.Engine, body.Model, body.Effort)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "work_item": item})
}

func (s *Server) handleWorkFocus(w http.ResponseWriter, r *http.Request) {
	var body struct {
		BotID  string `json:"bot_id"`
		WorkID string `json:"work_id"`
	}
	_ = json.NewDecoder(r.Body).Decode(&body)
	botID := strings.TrimSpace(body.BotID)
	workID := strings.TrimSpace(body.WorkID)
	if botID == "" || workID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "bot_id 与 work_id 不能为空"})
		return
	}
	b, ok := s.cfg.BotByID(botID)
	if !ok || !b.IsEnabled() || strings.TrimSpace(b.OwnerOpenID) == "" {
		writeJSON(w, http.StatusForbidden, map[string]any{"ok": false, "error": "未绑定主人身份，须由原发起人在原对话切回"})
		return
	}
	ownerID := strings.TrimSpace(b.OwnerOpenID)
	if err := s.router.FocusWork(botID, workID, ownerID); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "该事项不属于当前主人或不可切换，须由原发起人在原对话切回"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "bot_id": botID, "work_id": workID})
}

func (s *Server) handleWorkTakeover(w http.ResponseWriter, r *http.Request) {
	var body struct {
		WorkID string `json:"work_id"`
		Engine string `json:"engine"`
		Model  string `json:"model"`
		Effort string `json:"effort"`
	}
	_ = json.NewDecoder(r.Body).Decode(&body)
	res, err := s.router.TakeoverInOrca(r.Context(), body.WorkID, body.Engine, body.Model, body.Effort)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleWorkRelease(w http.ResponseWriter, r *http.Request) {
	var body struct {
		WorkID string `json:"work_id"`
	}
	_ = json.NewDecoder(r.Body).Decode(&body)
	res, err := s.router.ReleaseTakeover(r.Context(), body.WorkID)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleWorkHandoff(w http.ResponseWriter, r *http.Request) {
	workID := strings.TrimSpace(r.URL.Query().Get("work_id"))
	prompt, wsDir, err := s.router.BuildHandoffContext(workID)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "work_id": workID, "workspace_dir": wsDir, "prompt": prompt})
}

func (s *Server) handleTodoCreate(w http.ResponseWriter, r *http.Request) {
	var body store.Todo
	_ = json.NewDecoder(r.Body).Decode(&body)
	if strings.TrimSpace(body.Title) == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "title_required"})
		return
	}
	t, err := s.store.CreateTodo(body)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "todo": t})
}

func (s *Server) handleTodoUpdate(w http.ResponseWriter, r *http.Request) {
	var body struct {
		TodoID   string  `json:"todo_id"`
		Title    *string `json:"title"`
		Note     *string `json:"note"`
		Priority *string `json:"priority"`
		Status   *string `json:"status"`
	}
	_ = json.NewDecoder(r.Body).Decode(&body)
	if err := s.store.UpdateTodo(body.TodoID, body.Title, body.Note, body.Priority, body.Status, nil); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleTodoDelete(w http.ResponseWriter, r *http.Request) {
	var body struct {
		TodoID    string `json:"todo_id"`
		BotID     string `json:"bot_id"`
		ClearDone bool   `json:"clear_done"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "invalid_json"})
		return
	}
	if body.ClearDone {
		deleted, err := s.store.DeleteDoneTodos(strings.TrimSpace(body.BotID))
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"ok": false, "error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "deleted": deleted})
		return
	}
	if strings.TrimSpace(body.TodoID) == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "todo_id_required"})
		return
	}
	if err := s.store.DeleteTodo(body.TodoID); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleCronSave(w http.ResponseWriter, r *http.Request) {
	var raw map[string]json.RawMessage
	if err := json.NewDecoder(r.Body).Decode(&raw); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	var job store.ScheduledJob
	if wrapped, ok := raw["job"]; ok && len(wrapped) > 0 {
		if err := json.Unmarshal(wrapped, &job); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": err.Error()})
			return
		}
	} else {
		b, _ := json.Marshal(raw)
		if err := json.Unmarshal(b, &job); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": err.Error()})
			return
		}
	}
	if strings.TrimSpace(job.Name) == "" || strings.TrimSpace(job.CronExpr) == "" || strings.TrimSpace(job.Prompt) == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "任务名称、Cron 表达式与提示词不能为空"})
		return
	}
	if b, ok := s.cfg.BotByID(job.BotID); !ok || b.BotID != job.BotID || b.AppID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "请选择已绑定的机器人"})
		return
	}
	if _, err := scheduler.PreviewCron(job.CronExpr, job.Timezone, 1); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "Cron 表达式无效：" + err.Error()})
		return
	}
	if job.Enabled {
		job.NextRunAt = scheduler.NextRunTimestamp(job.CronExpr, job.Timezone)
	} else {
		job.NextRunAt = nil
	}
	saved, err := s.store.UpsertScheduledJob(job)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	if err := s.scheduler.Reload(); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"ok": false, "error": "任务已保存，重新加载调度失败"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "job": saved})
}

func (s *Server) handleCronRunDetail(w http.ResponseWriter, r *http.Request) {
	runID := strings.TrimSpace(r.URL.Query().Get("run_id"))
	run, err := s.store.GetScheduledJobRun(runID)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	if run == nil {
		writeJSON(w, http.StatusNotFound, map[string]any{"ok": false, "error": "run_not_found"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "run": run})
}

func (s *Server) handleCronToggle(w http.ResponseWriter, r *http.Request) {
	var body struct {
		JobID   string `json:"job_id"`
		Enabled *bool  `json:"enabled"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || strings.TrimSpace(body.JobID) == "" || body.Enabled == nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "请指定任务和启用状态"})
		return
	}
	if err := s.store.ToggleScheduledJob(body.JobID, *body.Enabled); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "定时任务不存在或更新失败"})
		return
	}
	if !*body.Enabled {
		s.scheduler.CancelJob(body.JobID)
	}
	s.reloadCron(w)
}

func (s *Server) reloadCron(w http.ResponseWriter) {
	if err := s.scheduler.Reload(); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"ok": false, "error": "任务已更新，重新加载调度失败"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleCronDelete(w http.ResponseWriter, r *http.Request) {
	var body struct {
		JobID string `json:"job_id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || strings.TrimSpace(body.JobID) == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "请指定定时任务"})
		return
	}
	if err := s.store.DeleteScheduledJob(body.JobID); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "定时任务不存在或删除失败"})
		return
	}
	s.scheduler.CancelJob(body.JobID)
	s.reloadCron(w)
}

func (s *Server) handleCronRun(w http.ResponseWriter, r *http.Request) {
	var body struct {
		JobID          string `json:"job_id"`
		DryRunDelivery bool   `json:"dry_run_delivery"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || strings.TrimSpace(body.JobID) == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "job_id_required"})
		return
	}
	if err := s.scheduler.StartManual(body.JobID, body.DryRunDelivery); err != nil {
		code := http.StatusBadRequest
		if errors.Is(err, scheduler.ErrAlreadyRunning) {
			code = http.StatusConflict
		}
		writeJSON(w, code, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "started": true, "dry_run": body.DryRunDelivery})
}

func (s *Server) handleCronCancel(w http.ResponseWriter, r *http.Request) {
	var body struct {
		JobID string `json:"job_id"`
	}
	_ = json.NewDecoder(r.Body).Decode(&body)
	if s.scheduler.CancelJob(body.JobID) {
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "message": "已发送停止信号"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": false, "message": "任务当前未在运行中"})
}

func (s *Server) hasBoundBot() bool {
	for _, b := range s.cfg.BotsSnapshot() {
		if im.NormalizePlatform(b.Platform) == im.PlatformFeishu && strings.TrimSpace(b.AppID) != "" {
			return true
		}
	}
	return false
}

func (s *Server) handlePersonalState(w http.ResponseWriter, r *http.Request) {
	plat := im.NormalizePlatform(r.URL.Query().Get("platform"))
	botID := strings.TrimSpace(r.URL.Query().Get("bot_id"))
	statusFilter := strings.TrimSpace(r.URL.Query().Get("status"))
	if statusFilter == "" {
		statusFilter = "all"
	}
	fsCfg := s.store.GetPersonalConfigFor("feishu")
	dtCfg := s.store.GetPersonalConfigFor("dingtalk")
	acc := s.custody.AccountStatus()
	dtAcc := s.custody.DingTalkAccountStatus(r.Context())
	if !s.hasBoundBot() || !acc.LoggedIn {
		fsCfg.Enabled = false
	}
	if !dtAcc.Installed || !dtAcc.LoggedIn {
		dtCfg.Enabled = false
	}

	activeCfg := fsCfg
	if plat == im.PlatformDingTalk {
		activeCfg = dtCfg
	}
	rules, _ := s.store.ListPersonalRulesFor(plat)
	dmRules := make([]store.PersonalCustodyRule, 0)
	groupRules := make([]store.PersonalCustodyRule, 0)
	for _, rl := range rules {
		if rl.ChatType == "p2p" {
			dmRules = append(dmRules, rl)
		} else {
			groupRules = append(groupRules, rl)
		}
	}
	drafts, _ := s.store.ListPersonalDraftsFiltered(botID, statusFilter, 80)
	writeJSON(w, http.StatusOK, map[string]any{
		"platform":         plat,
		"config":           activeCfg,
		"feishu_config":    fsCfg,
		"dingtalk_config":  dtCfg,
		"account":          acc,
		"dingtalk_account": dtAcc,
		"rules":            rules,
		"dm_rules":         dmRules,
		"group_rules":      groupRules,
		"pending_drafts":   s.store.CountPendingPersonalDrafts(),
		"drafts":           drafts,
	})
}

func (s *Server) handlePersonalConfigSave(w http.ResponseWriter, r *http.Request) {
	plat := im.NormalizePlatform(r.URL.Query().Get("platform"))
	cur := s.store.GetPersonalConfigFor(plat)
	_ = json.NewDecoder(r.Body).Decode(&cur)
	if strings.TrimSpace(cur.DefaultBotID) != "" {
		if b, ok := s.cfg.BotByID(cur.DefaultBotID); cur.Enabled && (!ok || b.BotID != cur.DefaultBotID || im.NormalizePlatform(b.Platform) != plat || b.AppID == "" || !b.IsEnabled()) {
			writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "请选择当前平台已启用的托管机器人"})
			return
		}
	}
	if cur.Enabled {
		if plat == im.PlatformDingTalk {
			st := s.custody.DingTalkAccountStatus(r.Context())
			if !st.Installed {
				writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "请先安装钉钉官方 CLI (dws) 并扫码登录个人钉钉后再开启托管"})
				return
			}
			if !st.LoggedIn {
				writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "请先点击「扫码登录个人钉钉」完成授权后再开启托管"})
				return
			}
		} else {
			if !s.hasBoundBot() {
				writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "请先绑定至少一个飞书机器人后再开启个人飞书托管"})
				return
			}
			if !s.custody.AccountStatus().LoggedIn {
				writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "请先点击「扫码登录个人飞书」完成授权后再开启托管"})
				return
			}
		}
	}
	if err := s.store.SavePersonalConfigFor(plat, cur); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "platform": plat, "config": s.store.GetPersonalConfigFor(plat)})
}

func (s *Server) handlePersonalRuleSave(w http.ResponseWriter, r *http.Request) {
	var raw map[string]json.RawMessage
	if err := json.NewDecoder(r.Body).Decode(&raw); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	var rule store.PersonalCustodyRule
	if wrapped, ok := raw["rule"]; ok && len(wrapped) > 0 {
		_ = json.Unmarshal(wrapped, &rule)
	} else {
		b, _ := json.Marshal(raw)
		_ = json.Unmarshal(b, &rule)
	}
	if rule.ChatID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "chat_id_required"})
		return
	}
	_ = s.store.SavePersonalRule(rule)
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handlePersonalRuleDelete(w http.ResponseWriter, r *http.Request) {
	var body struct {
		ChatID string `json:"chat_id"`
	}
	_ = json.NewDecoder(r.Body).Decode(&body)
	_ = s.store.DeletePersonalRule(body.ChatID)
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleDraftAction(w http.ResponseWriter, r *http.Request, action string) {
	var body struct {
		DraftID   string `json:"draft_id"`
		DraftText string `json:"draft_text"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "invalid_json"})
		return
	}
	switch action {
	case "send":
		if err := s.custody.SendApprovedDraft(r.Context(), body.DraftID, body.DraftText); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": err.Error()})
			return
		}
	case "todo":
		tid, err := s.custody.ConvertDraftToTodo(r.Context(), body.DraftID)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "todo_id": tid})
		return
	default:
		if err := s.custody.IgnoreDraft(r.Context(), body.DraftID); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": err.Error()})
			return
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleToggle(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Enabled *bool `json:"enabled"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Enabled == nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "invalid_json"})
		return
	}
	if err := s.cfg.Mutate(func(c *config.Config) { c.Policy.Enabled = *body.Enabled }); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "enabled": s.cfg.PolicySnapshot().Enabled})
}

func (s *Server) SetVersion(v string) {
	s.version = strings.TrimSpace(v)
}

func (s *Server) SetOnBotDeleted(fn func(string)) {
	s.onBotDeleted = fn
}

func consoleBot(b config.BotConfig) config.BotConfig {
	b.HasAppSecret = strings.TrimSpace(b.AppSecret) != ""
	b.AppSecret = ""
	return b
}

func (s *Server) safeBoundBots() []config.BotConfig {
	bots := s.cfg.BotsSnapshot()
	out := make([]config.BotConfig, 0, len(bots))
	for _, b := range bots {
		if strings.TrimSpace(b.AppID) == "" {
			continue
		}
		b = consoleBot(b)
		if b.IsEnabled() && s.router != nil {
			if c := s.router.BotClient(b.BotID); c != nil {
				b.Connected = c.IsConnected()
			}
		}
		out = append(out, b)
	}
	return out
}

func (s *Server) handleBotRole(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "private, no-store")
	if r.Method == http.MethodGet {
		id := r.URL.Query().Get("bot_id")
		bot, ok := s.cfg.BotByID(id)
		if !ok || id == "" || bot.BotID != id || strings.TrimSpace(bot.AppID) == "" {
			writeJSON(w, http.StatusNotFound, map[string]any{"ok": false, "error": "机器人不存在"})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "role_prompt": bot.RoleText(), "is_default": bot.RoleText() == config.DefaultRolePrompt})
		return
	}
	var body struct {
		BotID      string  `json:"bot_id"`
		RolePrompt *string `json:"role_prompt"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.BotID == "" || body.RolePrompt == nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "invalid_json"})
		return
	}
	if bot, ok := s.cfg.BotByID(body.BotID); !ok || bot.BotID != body.BotID || strings.TrimSpace(bot.AppID) == "" {
		writeJSON(w, http.StatusNotFound, map[string]any{"ok": false, "error": "机器人不存在"})
		return
	}

	if err := s.cfg.SaveRole(body.BotID, *body.RolePrompt); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleBotSave(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Bot         config.BotConfig `json:"bot"`
		InitialRole string           `json:"initial_role"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	if strings.TrimSpace(body.Bot.BotID) == "" {
		body.Bot.BotID = s.cfg.AllocateBotID(body.Bot.Name, body.Bot.AppID)
	}
	if im.NormalizePlatform(body.Bot.Platform) == im.PlatformWeixin && (strings.TrimSpace(body.Bot.OwnerOpenID) == "" || strings.TrimSpace(body.Bot.AppID) == "") {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "微信机器人需填写 iLink 账号和本人 ID"})
		return
	}
	prev, existed := s.cfg.BotByID(body.Bot.BotID)
	if role := strings.TrimSpace(body.InitialRole); !existed && role != "" {
		body.Bot.RolePrompt = &role
	}
	saved, err := s.cfg.SaveBot(body.Bot, nil)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	if err := s.cfg.EnsureDirs(); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"ok": false, "error": err.Error()})
		return
	}

	if !saved.IsEnabled() {
		if s.onBotDeleted != nil {
			s.onBotDeleted(saved.BotID)
		}
		s.scheduler.CancelBotRunning(saved.BotID)
		s.router.CancelBotRunning(saved.BotID)
		_ = s.scheduler.Reload()
	} else {
		if !existed || prev.EnableRead != saved.EnableRead || prev.EnableWrite != saved.EnableWrite {
			_ = s.scheduler.Reload()
		}
		needReconnect := !existed ||
			prev.Platform != saved.Platform ||
			prev.AppID != saved.AppID ||
			(body.Bot.AppSecret != "" && prev.AppSecret != saved.AppSecret) ||
			prev.Brand != saved.Brand ||
			prev.RobotCode != saved.RobotCode ||
			prev.CardTemplateID != saved.CardTemplateID ||
			s.router.BotClient(saved.BotID) == nil
		if needReconnect && s.onBotAdded != nil && saved.AppID != "" && saved.AppSecret != "" {
			s.onBotAdded(saved)
		} else if !existed ||
			prev.RouterAgent != saved.RouterAgent || prev.RouterModel != saved.RouterModel ||
			prev.RouterEffort != saved.RouterEffort || prev.RouterFast != saved.RouterFast ||
			prev.ReadAgent != saved.ReadAgent || prev.ReadModel != saved.ReadModel ||
			prev.ReadEffort != saved.ReadEffort || prev.ReadFast != saved.ReadFast ||
			prev.EnableCasual != saved.EnableCasual {
			s.router.PrewarmBot(saved)
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "bot": consoleBot(saved), "bots": s.safeBoundBots()})
}

func (s *Server) handleBotToggle(w http.ResponseWriter, r *http.Request) {
	var body struct {
		BotID   string `json:"bot_id"`
		Enabled *bool  `json:"enabled"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Enabled == nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "invalid_json"})
		return
	}
	bot, ok := s.cfg.BotByID(body.BotID)
	if !ok {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "bot_not_found"})
		return
	}
	en := *body.Enabled
	bot.Enabled = &en
	bot.RolePrompt = nil
	saved, err := s.cfg.SaveBot(bot, nil)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	var cancelledWorks, cancelledCrons int
	if !en {
		// Stop everything belonging to this bot: WS/Stream connection, scheduled jobs, in-flight chats & sessions.
		if s.onBotDeleted != nil {
			s.onBotDeleted(saved.BotID)
		}
		cancelledCrons = s.scheduler.CancelBotRunning(saved.BotID)
		cancelledWorks = s.router.CancelBotRunning(saved.BotID)
		_ = s.scheduler.Reload()
	} else {
		if s.onBotAdded != nil && saved.AppID != "" && saved.AppSecret != "" {
			s.onBotAdded(saved)
		}
		_ = s.scheduler.Reload()
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":              true,
		"enabled":         en,
		"bot":             consoleBot(saved),
		"bots":            s.safeBoundBots(),
		"cancelled_works": cancelledWorks,
		"cancelled_crons": cancelledCrons,
	})
}

func (s *Server) handleBotDelete(w http.ResponseWriter, r *http.Request) {
	var body struct {
		BotID string `json:"bot_id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "invalid_json"})
		return
	}
	botID := config.SanitizeBotID(body.BotID)
	removed, err := s.cfg.RemoveBot(botID)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	if !removed {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "bot_not_found"})
		return
	}
	// Disable any scheduled jobs bound to the deleted bot and terminate all running chats/sessions.
	_ = s.store.DisableScheduledJobsByBot(botID)
	_ = s.scheduler.Reload()
	if s.onBotDeleted != nil {
		s.onBotDeleted(botID)
	}
	s.scheduler.CancelBotRunning(botID)
	s.router.CancelBotRunning(botID)
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "bots": s.safeBoundBots()})
}

func (s *Server) handleGroupsSync(w http.ResponseWriter, r *http.Request) {
	var body struct {
		BotID string `json:"bot_id"`
	}
	_ = json.NewDecoder(r.Body).Decode(&body)
	bot, ok := s.cfg.BotByID(body.BotID)
	if !ok {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "bot_not_found"})
		return
	}
	client := s.router.BotClient(bot.BotID)
	if client == nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": fmt.Sprintf("机器人「%s」尚未建立连接，请先核对凭证", bot.Name)})
		return
	}
	chats, err := client.ListChats(r.Context())
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]any{"ok": false, "error": err.Error()})
		return
	}

	// Reload latest bot snapshot after network call to avoid overwriting concurrent config edits
	latest, ok := s.cfg.BotByID(bot.BotID)
	if !ok {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "bot_not_found"})
		return
	}
	bot = latest

	// Incremental merge ONLY: update names for existing chats and append newly discovered ones,
	// never wipe previously configured group rules on partial/restarted lists.
	existingIdx := make(map[string]int, len(bot.Groups))
	merged := make([]config.GroupRule, len(bot.Groups))
	copy(merged, bot.Groups)
	for i, g := range merged {
		if g.ChatID != "" {
			existingIdx[g.ChatID] = i
		}
	}
	defRole := strings.TrimSpace(bot.DefaultGroupRole)
	if defRole == "" {
		defRole = "work_follow"
	}

	added := make([]config.GroupRule, 0)
	for _, c := range chats {
		cid := strings.TrimSpace(c.ChatID)
		if cid == "" {
			continue
		}
		if idx, exists := existingIdx[cid]; exists {
			if strings.TrimSpace(c.Name) != "" {
				merged[idx].Name = strings.TrimSpace(c.Name)
			}
		} else {
			ng := config.GroupRule{
				ChatID: cid,
				Name:   strings.TrimSpace(c.Name),
				Role:   defRole,
			}
			existingIdx[cid] = len(merged)
			merged = append(merged, ng)
			added = append(added, ng)
		}
	}

	bot.Groups = merged
	bot.RolePrompt = nil
	if _, err := s.cfg.SaveBot(bot, nil); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"ok": false, "error": err.Error()})
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"ok":      true,
		"bot_id":  bot.BotID,
		"chats":   chats,
		"groups":  bot.Groups,
		"added":   added,
		"removed": 0,
		"total":   len(bot.Groups),
		"bots":    s.safeBoundBots(),
	})
}

func (s *Server) handleConfigGroups(w http.ResponseWriter, r *http.Request) {
	var body struct {
		BotID            string             `json:"bot_id"`
		DefaultGroupRole string             `json:"default_group_role"`
		Groups           []config.GroupRule `json:"groups"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "invalid_json"})
		return
	}
	bot, ok := s.cfg.BotByID(body.BotID)
	if !ok {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "bot_not_found"})
		return
	}
	if body.Groups != nil {
		bot.Groups = body.Groups
	}
	if strings.TrimSpace(body.DefaultGroupRole) != "" {
		bot.DefaultGroupRole = strings.TrimSpace(body.DefaultGroupRole)
	}
	bot.RolePrompt = nil
	if _, err := s.cfg.SaveBot(bot, nil); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	safeBots := s.safeBoundBots()
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "bot_id": bot.BotID, "groups": bot.Groups, "default_group_role": bot.DefaultGroupRole, "bots": safeBots})
}

func (s *Server) handleConfigRouter(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Agent  string `json:"agent"`
		Model  string `json:"model"`
		Effort string `json:"effort"`
		Fast   bool   `json:"fast"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "invalid_json"})
		return
	}
	if err := s.cfg.Mutate(func(c *config.Config) {
		c.Engines.RouterAgent = config.NormalizeEngine(body.Agent, c.Engines.RouterAgent)
		if body.Model != "" {
			c.Engines.RouterModel = body.Model
		}
		c.Engines.RouterEffort = body.Effort
		c.Engines.RouterFast = body.Fast
	}); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleConfigMemes(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Enabled        *bool   `json:"enabled"`
		Strategy       *string `json:"strategy"`
		LocalWeight    *int    `json:"local_weight"`
		OnlineWeight   *int    `json:"online_weight"`
		OnlineProvider *string `json:"online_provider"`
		Weights        *struct {
			Local   int `json:"local"`
			Memecub int `json:"memecub"`
		} `json:"weights"`
		MemeCubToken *string `json:"memecub_token"`
		KlipyAPIKey  *string `json:"klipy_api_key"`
		RuseoAPIKey  *string `json:"ruseo_api_key"`
		ApiHZID      *string `json:"apihz_id"`
		ApiHZKey     *string `json:"apihz_key"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "invalid_json"})
		return
	}
	if err := s.cfg.Mutate(func(c *config.Config) {
		if body.Enabled != nil {
			c.Memes.Enabled = *body.Enabled
		}
		if body.Strategy != nil && strings.TrimSpace(*body.Strategy) != "" {
			c.Memes.Strategy = strings.TrimSpace(*body.Strategy)
		}
		if body.LocalWeight != nil && *body.LocalWeight > 0 {
			c.Memes.LocalWeight = *body.LocalWeight
		}
		if body.OnlineWeight != nil && *body.OnlineWeight > 0 {
			c.Memes.OnlineWeight = *body.OnlineWeight
		}
		if body.OnlineProvider != nil && strings.TrimSpace(*body.OnlineProvider) != "" {
			c.Memes.OnlineProvider = strings.ToLower(strings.TrimSpace(*body.OnlineProvider))
		}
		if body.Weights != nil {
			if body.Weights.Local > 0 {
				c.Memes.LocalWeight = body.Weights.Local
			}
			if body.Weights.Memecub > 0 {
				c.Memes.OnlineWeight = body.Weights.Memecub
			}
		}
		if body.MemeCubToken != nil {
			c.Memes.MemeCubToken = strings.TrimSpace(*body.MemeCubToken)
		}
		if body.KlipyAPIKey != nil {
			c.Memes.KlipyAPIKey = strings.TrimSpace(*body.KlipyAPIKey)
		}
		if body.RuseoAPIKey != nil {
			c.Memes.RuseoAPIKey = strings.TrimSpace(*body.RuseoAPIKey)
		}
		if body.ApiHZID != nil {
			c.Memes.ApiHZID = strings.TrimSpace(*body.ApiHZID)
		}
		if body.ApiHZKey != nil {
			c.Memes.ApiHZKey = strings.TrimSpace(*body.ApiHZKey)
		}
	}); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":    true,
		"memes": memeSettings(s.cfg.MemesSnapshot()),
	})
}

func (s *Server) handleConfigSystem(w http.ResponseWriter, r *http.Request) {
	var body struct {
		ApprovalNotifyMode string   `json:"approval_notify_mode"`
		TypingAckEnabled   *bool    `json:"typing_ack_enabled"`
		ProxyURL           *string  `json:"proxy_url"`
		NoProxy            *string  `json:"no_proxy"`
		UpdateRepo         *string  `json:"update_repo"`
		DefaultWorkspace   *string  `json:"default_workspace"`
		PrivacyDenyPaths   []string `json:"privacy_deny_paths"`
		HasPrivacyPaths    bool     `json:"has_privacy_paths"`
		Binaries           *struct {
			Codex       *string `json:"codex"`
			Claude      *string `json:"claude"`
			Antigravity *string `json:"antigravity"`
		} `json:"binaries"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "invalid_json"})
		return
	}
	err := s.cfg.Mutate(func(c *config.Config) {
		if body.ApprovalNotifyMode != "" {
			c.Policy.ApprovalNotifyMode = body.ApprovalNotifyMode
		}
		if body.TypingAckEnabled != nil {
			c.Policy.TypingAckEnabled = *body.TypingAckEnabled
		}
		if body.ProxyURL != nil {
			px := strings.TrimSpace(*body.ProxyURL)
			c.Proxy.HTTPProxy = px
			c.Proxy.HTTPSProxy = px
		}
		if body.NoProxy != nil {
			c.Proxy.NoProxy = strings.TrimSpace(*body.NoProxy)
		}
		if body.UpdateRepo != nil {
			c.Service.UpdateRepo = strings.TrimSpace(*body.UpdateRepo)
		}
		if body.DefaultWorkspace != nil && strings.TrimSpace(*body.DefaultWorkspace) != "" {
			ws := config.ExpandPath(*body.DefaultWorkspace)
			c.Service.DefaultWorkspace = ws
			for i := range c.Bots {
				if c.Bots[i].IsPrimary || len(c.Bots) == 1 {
					c.Bots[i].WorkspaceRoot = ws
					break
				}
			}
		}
		if body.HasPrivacyPaths {
			cleaned := make([]string, 0, len(body.PrivacyDenyPaths))
			for _, p := range body.PrivacyDenyPaths {
				if t := strings.TrimSpace(p); t != "" {
					cleaned = append(cleaned, t)
				}
			}
			c.Policy.PrivacyDenyPaths = cleaned
		}
		if body.Binaries != nil {
			if body.Binaries.Codex != nil {
				c.Binaries.Codex = strings.TrimSpace(*body.Binaries.Codex)
			}
			if body.Binaries.Claude != nil {
				c.Binaries.Claude = strings.TrimSpace(*body.Binaries.Claude)
			}
			if body.Binaries.Antigravity != nil {
				c.Binaries.Antigravity = strings.TrimSpace(*body.Binaries.Antigravity)
			}
		}
	})
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	if body.HasPrivacyPaths || body.ProxyURL != nil || body.NoProxy != nil || body.Binaries != nil {
		s.router.ResetSessions()
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":                 true,
		"default_workspace":  s.cfg.ServiceSnapshot().DefaultWorkspace,
		"privacy_deny_paths": s.cfg.PrivacyPaths(),
		"binaries":           s.cfg.BinariesSnapshot(),
	})
}

// handleQRSetupStart initiates Feishu's official QR-code one-click bot registration right from the Web Console.
func (s *Server) handleQRSetupStart(w http.ResponseWriter, r *http.Request) {
	var body struct {
		BotName string `json:"bot_name"`
		Brand   string `json:"brand"`
	}
	_ = json.NewDecoder(r.Body).Decode(&body)

	sessID := fmt.Sprintf("qr-%d", time.Now().UnixNano())
	sess := &qrSetupSession{
		ID:        sessID,
		Status:    "initializing",
		BotName:   body.BotName,
		UpdatedAt: time.Now().Unix(),
	}
	s.trackSetup(sess)

	qrReadyCh := make(chan struct{}, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
		defer cancel()
		res, err := feishu.RegisterBotViaQR(ctx, feishu.QRRegistrationParams{
			BotName: body.BotName,
			Brand:   body.Brand,
			OnQRCode: func(info feishu.QRReadyInfo) {
				s.qrMu.Lock()
				sess.Status = "qr_ready"
				sess.QR = &info
				sess.UpdatedAt = time.Now().Unix()
				s.qrMu.Unlock()
				select {
				case qrReadyCh <- struct{}{}:
				default:
				}
			},
			OnStatus: func(st string, _ int) {
				s.qrMu.Lock()
				if sess.Status == "qr_ready" {
					sess.Status = "polling"
				}
				sess.UpdatedAt = time.Now().Unix()
				s.qrMu.Unlock()
			},
		})
		s.qrMu.Lock()
		if err != nil {
			sess.Status = "failed"
			sess.Error = err.Error()
		} else {
			sess.Status = "succeeded"
			sess.QR = nil
			sess.Result = &boundApplication{AppID: res.AppID, Brand: res.Brand}
			// Auto-save newly created Feishu Bot cleanly without ever inheriting DingTalk primary bot fields
			name := strings.TrimSpace(body.BotName)
			if name == "" {
				name = "BotHub"
			}
			var savedBot config.BotConfig
			if existing, ok := s.cfg.FindBotByPlatformApp(im.PlatformFeishu, res.AppID); ok {
				existing.Name = name
				existing.AppSecret = res.AppSecret
				existing.Brand = res.Brand
				if res.OwnerOpenID != "" {
					existing.OwnerOpenID = res.OwnerOpenID
				}
				savedBot = existing
			} else {
				botID := s.cfg.AllocateBotID(name, res.AppID)
				nb := s.cfg.NewBotDefaults(botID, name)
				nb.Platform = im.PlatformFeishu
				nb.IsPrimary = len(s.cfg.BotsSnapshot()) == 0
				nb.AppID = res.AppID
				nb.AppSecret = res.AppSecret
				nb.Brand = res.Brand
				if res.OwnerOpenID != "" {
					nb.OwnerOpenID = res.OwnerOpenID
				}
				savedBot = nb
			}
			saved, saveErr := s.cfg.SaveBot(savedBot, func(cand *config.Config) {
				if res.OwnerOpenID != "" && cand.Owner.OpenID == "" {
					cand.Owner.OpenID = res.OwnerOpenID
				}
				if cand.Feishu.AppID == "" || savedBot.IsPrimary {
					cand.Feishu.AppID = res.AppID
					cand.Feishu.AppSecret = res.AppSecret
					cand.Feishu.Brand = res.Brand
				}
			})
			if saveErr != nil {
				sess.Status = "failed"
				sess.Error = saveErr.Error()
			} else if err := s.cfg.EnsureDirs(); err != nil {
				sess.Status = "failed"
				sess.Error = err.Error()
			} else if s.onBotAdded != nil {
				s.onBotAdded(saved)
			}
		}
		sess.UpdatedAt = time.Now().Unix()
		s.qrMu.Unlock()
		select {
		case qrReadyCh <- struct{}{}:
		default:
		}
	}()

	select {
	case <-qrReadyCh:
	case <-time.After(10 * time.Second):
	}
	s.qrMu.RLock()
	out := *sess
	s.qrMu.RUnlock()
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) handleDingTalkQRSetupStart(w http.ResponseWriter, r *http.Request) {
	var body struct {
		BotName string `json:"bot_name"`
	}
	_ = json.NewDecoder(r.Body).Decode(&body)
	if strings.TrimSpace(body.BotName) == "" {
		body.BotName = "钉钉助手"
	}

	sessID := fmt.Sprintf("dtqr-%d", time.Now().UnixNano())
	sess := &qrSetupSession{
		ID:        sessID,
		Platform:  im.PlatformDingTalk,
		Status:    "initializing",
		BotName:   body.BotName,
		UpdatedAt: time.Now().Unix(),
	}
	s.trackSetup(sess)

	qrReadyCh := make(chan struct{}, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
		defer cancel()
		res, err := dingtalk.RegisterBotViaQR(ctx, dingtalk.QRRegistrationParams{
			OnQRCode: func(info dingtalk.QRReadyInfo) {
				s.qrMu.Lock()
				sess.Status = "qr_ready"
				sess.QR = &feishu.QRReadyInfo{
					URL:        info.VerificationURL,
					ExpireIn:   info.ExpiresIn,
					ASCII:      info.ASCII,
					PNGDataURI: info.QRDataURI,
				}
				sess.UpdatedAt = time.Now().Unix()
				s.qrMu.Unlock()
				select {
				case qrReadyCh <- struct{}{}:
				default:
				}
			},
			OnStatus: func(_ string) {
				s.qrMu.Lock()
				if sess.Status == "qr_ready" {
					sess.Status = "polling"
				}
				sess.UpdatedAt = time.Now().Unix()
				s.qrMu.Unlock()
			},
		})
		s.qrMu.Lock()
		if err != nil {
			sess.Status = "failed"
			sess.Error = err.Error()
		} else {
			sess.Status = "succeeded"
			sess.QR = nil
			sess.Result = &boundApplication{AppID: res.ClientID, Brand: "dingtalk"}
			name := strings.TrimSpace(body.BotName)
			if name == "" {
				name = "钉钉助手"
			}
			var savedBot config.BotConfig
			if existing, ok := s.cfg.FindBotByPlatformApp(im.PlatformDingTalk, res.ClientID); ok {
				existing.Name = name
				existing.AppSecret = res.ClientSecret
				savedBot = existing
			} else {
				botID := s.cfg.AllocateBotID(name, res.ClientID)
				nb := s.cfg.NewBotDefaults(botID, name)
				nb.Platform = im.PlatformDingTalk
				nb.IsPrimary = len(s.cfg.BotsSnapshot()) == 0
				nb.AppID = res.ClientID
				nb.AppSecret = res.ClientSecret
				nb.RobotCode = res.ClientID
				nb.Brand = "dingtalk"
				savedBot = nb
			}
			saved, saveErr := s.cfg.SaveBot(savedBot, nil)
			if saveErr != nil {
				sess.Status = "failed"
				sess.Error = saveErr.Error()
			} else if err := s.cfg.EnsureDirs(); err != nil {
				sess.Status = "failed"
				sess.Error = err.Error()
			} else if s.onBotAdded != nil {
				s.onBotAdded(saved)
			}
		}
		sess.UpdatedAt = time.Now().Unix()
		s.qrMu.Unlock()
		select {
		case qrReadyCh <- struct{}{}:
		default:
		}
	}()

	select {
	case <-qrReadyCh:
	case <-time.After(10 * time.Second):
	}
	s.qrMu.RLock()
	out := *sess
	s.qrMu.RUnlock()
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) trackSetup(next *qrSetupSession) {
	s.qrMu.Lock()
	defer s.qrMu.Unlock()
	for id, v := range s.qrSessions {
		if v.UpdatedAt < time.Now().Add(-15*time.Minute).Unix() {
			delete(s.qrSessions, id)
		}
	}
	s.qrSessions[next.ID] = next
}

func (s *Server) handleQRSetupStatus(w http.ResponseWriter, r *http.Request) {
	id := r.URL.Query().Get("id")
	s.qrMu.RLock()
	sess, ok := s.qrSessions[id]
	if !ok {
		s.qrMu.RUnlock()
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "session_not_found"})
		return
	}
	out := *sess
	s.qrMu.RUnlock()
	writeJSON(w, http.StatusOK, out)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func (s *Server) serveSafeLocalImage(w http.ResponseWriter, r *http.Request, allowedRoot, relOrAbs string) {
	if strings.TrimSpace(relOrAbs) == "" {
		http.NotFound(w, r)
		return
	}
	rootClean := filepath.Clean(allowedRoot)
	target := filepath.Clean(relOrAbs)
	if !filepath.IsAbs(target) {
		target = filepath.Join(rootClean, target)
	}
	if !strings.HasPrefix(target, rootClean+string(os.PathSeparator)) {
		writeJSON(w, http.StatusForbidden, map[string]any{"error": "path_outside_root"})
		return
	}
	http.ServeFile(w, r, target)
}
