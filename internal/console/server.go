package console

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/agent-bridge/bot-hub/internal/assets"
	"github.com/agent-bridge/bot-hub/internal/config"
	"github.com/agent-bridge/bot-hub/internal/custody"
	"github.com/agent-bridge/bot-hub/internal/executor"
	"github.com/agent-bridge/bot-hub/internal/feishu"
	"github.com/agent-bridge/bot-hub/internal/router"
	"github.com/agent-bridge/bot-hub/internal/sandbox"
	"github.com/agent-bridge/bot-hub/internal/scheduler"
	"github.com/agent-bridge/bot-hub/internal/service"
	"github.com/agent-bridge/bot-hub/internal/store"
)

type qrSetupSession struct {
	ID         string                     `json:"id"`
	Status     string                     `json:"status"` // "initializing" | "qr_ready" | "polling" | "succeeded" | "failed"
	QR         *feishu.QRReadyInfo        `json:"qr,omitempty"`
	Result     *feishu.QRRegistrationResult `json:"result,omitempty"`
	Error      string                     `json:"error,omitempty"`
	BotName    string                     `json:"bot_name"`
	UpdatedAt  int64                      `json:"updated_at"`
}

type Server struct {
	cfg       *config.Config
	store     *store.Store
	router    *router.Router
	custody   *custody.Manager
	scheduler *scheduler.Scheduler

	version    string
	adminToken string
	csrfToken  string

	qrMu       sync.RWMutex
	qrSessions map[string]*qrSetupSession

	onBotAdded   func(config.BotConfig)
	onBotDeleted func(string)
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
		cfg:        cfg,
		store:      st,
		router:     rt,
		custody:    cm,
		scheduler:  sc,
		adminToken: adminTok,
		csrfToken:  csrfTok,
		qrSessions: make(map[string]*qrSetupSession),
		onBotAdded: onBotAdded,
	}, nil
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

func (s *Server) Start(ctx context.Context) error {
	mux := http.NewServeMux()
	mux.HandleFunc("/", s.handleRoot)
	addr := fmt.Sprintf("%s:%d", s.cfg.Console.Host, s.cfg.Console.Port)
	srv := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}()
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", addr, err)
	}
	if err := srv.Serve(ln); err != nil && err != http.ErrServerClosed {
		return err
	}
	return nil
}

func (s *Server) isAuthorized(r *http.Request, allowQuery bool) bool {
	if h := strings.TrimSpace(r.Header.Get("X-FOB-Admin-Token")); h != "" && subtle.ConstantTimeCompare([]byte(h), []byte(s.adminToken)) == 1 {
		return true
	}
	if h := strings.TrimSpace(r.Header.Get("X-FOB-Token")); h != "" && subtle.ConstantTimeCompare([]byte(h), []byte(s.csrfToken)) == 1 {
		return true
	}
	if allowQuery {
		if q := strings.TrimSpace(r.URL.Query().Get("token")); q != "" {
			if subtle.ConstantTimeCompare([]byte(q), []byte(s.csrfToken)) == 1 ||
				subtle.ConstantTimeCompare([]byte(q), []byte(s.adminToken)) == 1 {
				return true
			}
		}
	}
	return false
}

func (s *Server) isLoopback(r *http.Request) bool {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}
	ip := net.ParseIP(strings.Trim(host, "[]"))
	return ip != nil && ip.IsLoopback()
}

func (s *Server) handleRoot(w http.ResponseWriter, r *http.Request) {
	if !s.isLoopback(r) {
		writeJSON(w, http.StatusForbidden, map[string]any{"error": "loopback_only"})
		return
	}
	path := r.URL.Path

	// Serve embedded Console UI HTML and BotHub SVG brand mark
	if r.Method == http.MethodGet && !strings.HasPrefix(path, "/api/") {
		if path == "/favicon.svg" || path == "/favicon.png" || path == "/favicon.ico" {
			w.Header().Set("Content-Type", "image/svg+xml")
			w.Header().Set("Cache-Control", "public, max-age=86400")
			_, _ = w.Write(assets.FaviconSVG)
			return
		}
		html := strings.ReplaceAll(string(assets.ConsoleUIHTML), "__FOB_CSRF_TOKEN__", s.csrfToken)
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		_, _ = w.Write([]byte(html))
		return
	}

	// Public / redacted health probe for daemon readiness
	if path == "/api/status" && r.Method == http.MethodGet {
		s.handleStatus(w, r, s.isAuthorized(r, false))
		return
	}
	if path == "/api/events" && r.Method == http.MethodGet {
		if !s.isAuthorized(r, true) {
			writeJSON(w, http.StatusForbidden, map[string]any{"error": "invalid_auth_token"})
			return
		}
		s.handleSSE(w, r)
		return
	}

	if !s.isAuthorized(r, false) {
		writeJSON(w, http.StatusForbidden, map[string]any{"error": "invalid_auth_token"})
		return
	}

	switch {
	case path == "/api/config" && r.Method == http.MethodGet:
		s.handleGetConfig(w, r)
	case path == "/api/models" && r.Method == http.MethodGet:
		writeJSON(w, http.StatusOK, executor.DiscoverModels(s.cfg, r.URL.Query().Get("refresh") == "1"))
	case path == "/api/messages" && r.Method == http.MethodGet:
		s.handleListMessages(w, r)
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
	case path == "/api/works" && r.Method == http.MethodGet:
		items, _ := s.store.ListWorkItems(r.URL.Query().Get("bot_id"), 80)
		writeJSON(w, http.StatusOK, map[string]any{"items": items})
	case path == "/api/works/model" && r.Method == http.MethodPost:
		s.handleWorkModel(w, r)
	case path == "/api/works/takeover" && r.Method == http.MethodPost:
		s.handleWorkTakeover(w, r)
	case path == "/api/works/release" && r.Method == http.MethodPost:
		s.handleWorkRelease(w, r)
	case path == "/api/works/handoff" && r.Method == http.MethodGet:
		s.handleWorkHandoff(w, r)
	case path == "/api/worktrees" && r.Method == http.MethodGet:
		botID := r.URL.Query().Get("bot_id")
		if botID == "" {
			botID = s.cfg.PrimaryBot().BotID
		}
		writeJSON(w, http.StatusOK, map[string]any{"items": sandbox.ListWorktrees(s.cfg.BotWorktreesDir(botID))})
	case path == "/api/todos" && r.Method == http.MethodGet:
		items, _ := s.store.ListTodos(r.URL.Query().Get("bot_id"), r.URL.Query().Get("status"), 100)
		writeJSON(w, http.StatusOK, map[string]any{"items": items})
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
		runs, _ := s.store.ListScheduledJobRuns(jobID, 30)
		if runs == nil {
			runs = []store.ScheduledJobRun{}
		}
		enabledCnt := 0
		for _, j := range jobs {
			if j.Enabled {
				enabledCnt++
			}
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
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "next_runs": next})
	case path == "/api/crons/save" && r.Method == http.MethodPost:
		s.handleCronSave(w, r)
	case path == "/api/crons/toggle" && r.Method == http.MethodPost:
		s.handleCronToggle(w, r)
	case path == "/api/crons/delete" && r.Method == http.MethodPost:
		s.handleCronDelete(w, r)
	case path == "/api/crons/run" && r.Method == http.MethodPost:
		s.handleCronRun(w, r)
	case path == "/api/personal/state" && r.Method == http.MethodGet:
		s.handlePersonalState(w, r)
	case path == "/api/personal/candidates" && r.Method == http.MethodGet:
		items, err := s.custody.ListCandidates(r.Context(), r.URL.Query().Get("q"))
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"ok": false, "error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "items": items})
	case path == "/api/personal/sync-chats" && r.Method == http.MethodPost:
		items, err := s.custody.SyncChats(r.Context())
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"ok": false, "error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "count": len(items), "items": items})
	case path == "/api/message-image" && r.Method == http.MethodGet:
		s.serveSafeLocalImage(w, r, filepath.Join(s.store.StateDir, "attachments"), r.URL.Query().Get("path"))
	case path == "/api/meme-image" && r.Method == http.MethodGet:
		s.serveSafeLocalImage(w, r, filepath.Join(s.cfg.Service.BotHubRoot, "memes"), r.URL.Query().Get("path"))
	case path == "/api/personal/config" && r.Method == http.MethodPost:
		s.handlePersonalConfigSave(w, r)
	case path == "/api/personal/rules/save" && r.Method == http.MethodPost:
		s.handlePersonalRuleSave(w, r)
	case path == "/api/personal/rules/delete" && r.Method == http.MethodPost:
		s.handlePersonalRuleDelete(w, r)
	case path == "/api/personal/poll-now" && r.Method == http.MethodPost:
		res, _ := s.custody.PollOnce(r.Context())
		writeJSON(w, http.StatusOK, res)
	case path == "/api/personal/drafts/send" && r.Method == http.MethodPost:
		s.handleDraftAction(w, r, "send")
	case path == "/api/personal/drafts/todo" && r.Method == http.MethodPost:
		s.handleDraftAction(w, r, "todo")
	case path == "/api/personal/drafts/ignore" && r.Method == http.MethodPost:
		s.handleDraftAction(w, r, "ignore")
	case path == "/api/toggle" && r.Method == http.MethodPost:
		s.handleToggle(w, r)
	case path == "/api/bots/save" && r.Method == http.MethodPost:
		s.handleBotSave(w, r)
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
	case path == "/api/config/memes" && r.Method == http.MethodPost:
		s.handleConfigMemes(w, r)
	case path == "/api/setup/feishu-qr/start" && r.Method == http.MethodPost:
		s.handleQRSetupStart(w, r)
	case path == "/api/setup/feishu-qr/status" && r.Method == http.MethodGet:
		s.handleQRSetupStatus(w, r)
	case path == "/api/setup/feishu-permissions-json" && r.Method == http.MethodGet:
		writeJSON(w, http.StatusOK, map[string]any{"json": feishu.BulkPermissionsJSON()})
	case path == "/api/deps/status" && r.Method == http.MethodGet:
		s.handleDepsStatus(w, r)
	case path == "/api/deps/install" && r.Method == http.MethodPost:
		s.handleDepsInstall(w, r)
	case path == "/api/system/version" && r.Method == http.MethodGet:
		ver := s.version
		if ver == "" {
			ver = "v0.1.0"
		}
		info := service.CheckUpdate(r.Context(), s.cfg, ver, r.URL.Query().Get("check") == "1")
		writeJSON(w, http.StatusOK, info)
	case path == "/api/system/update" && r.Method == http.MethodPost:
		ver := s.version
		if ver == "" {
			ver = "v0.1.0"
		}
		info, err := service.ApplyUpdate(r.Context(), s.cfg, ver)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": err.Error(), "info": info})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "restarting": service.IsLoaded(), "info": info})
		service.ScheduleDaemonRestart()
	default:
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "not_found"})
	}
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request, authed bool) {
	pb := s.cfg.PrimaryBot()
	resp := map[string]any{
		"service":        "bot-hub",
		"bot_id":         pb.BotID,
		"assistant_name": pb.Name,
		"owner_name":     pb.OwnerName,
		"enabled":        s.cfg.Policy.Enabled,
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
			"seatbelt_ready":         len(s.detectInstalledEngines()) > 0,
			"gatekeeper_ready":       len(s.detectInstalledEngines()) > 0,
			"agy_gatekeeper_ready":   len(s.detectInstalledEngines()) > 0,
			"installed_engines":      s.detectInstalledEngines(),
			"installed_engine_count": len(s.detectInstalledEngines()),
			"orca_available":         s.router.OrcaAvailable(),
		},
		"pending_approvals":       0,
		"open_todos":              0,
		"total_messages":          0,
		"enabled_crons":           0,
		"pending_personal_drafts": 0,
		"personal_custody_enabled": false,
	}
	if authed {
		resp["pending_approvals"] = s.store.CountPendingApprovals("")
		resp["open_todos"] = s.store.CountOpenTodos("")
		resp["total_messages"] = s.store.CountMessages("")
		resp["enabled_crons"] = s.store.CountEnabledCrons("")
		resp["pending_personal_drafts"] = s.store.CountPendingPersonalDrafts()
		resp["personal_custody_enabled"] = s.hasBoundBot() && s.store.GetPersonalConfig().Enabled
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

	_, _ = fmt.Fprintf(w, "event: ready\ndata: {\"ok\":true}\n\n")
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
			_, _ = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", ev.Type, string(b))
			flusher.Flush()
		}
	}
}

func (s *Server) handleListMessages(w http.ResponseWriter, r *http.Request) {
	items, err := s.store.ListMessages(r.URL.Query().Get("bot_id"), 200)
	if err != nil || items == nil {
		items = []store.MessageRecord{}
	}
	route := strings.TrimSpace(r.URL.Query().Get("route"))
	q := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("q")))
	if route != "" || q != "" {
		filtered := make([]store.MessageRecord, 0, len(items))
		for _, m := range items {
			if route != "" && m.Route != route {
				continue
			}
			if q != "" {
				hay := strings.ToLower(m.SenderName + " " + m.ChatName + " " + m.TriggerText + " " + m.ReplyText + " " + m.WorkID + " " + m.ApprovalID)
				if !strings.Contains(hay, q) {
					continue
				}
			}
			filtered = append(filtered, m)
		}
		items = filtered
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

func (s *Server) detectInstalledEngines() []string {
	out := make([]string, 0, 3)
	if s.cfg.Binaries.Codex != "" || config.DetectBinary("codex") != "" {
		out = append(out, config.EngineCodex)
	}
	if s.cfg.Binaries.Claude != "" || config.DetectBinary("claude") != "" {
		out = append(out, config.EngineClaude)
	}
	if s.cfg.Binaries.Antigravity != "" || config.DetectBinary("agy") != "" {
		out = append(out, config.EngineAntigravity)
	}
	return out
}

func (s *Server) handleGetConfig(w http.ResponseWriter, _ *http.Request) {
	pb := s.cfg.PrimaryBot()
	safeBots := s.safeBoundBots()
	writeJSON(w, http.StatusOK, map[string]any{
		"bot_id":               pb.BotID,
		"assistant_name":       pb.Name,
		"owner_name":           pb.OwnerName,
		"owner_open_id":        pb.OwnerOpenID,
		"enabled":              s.cfg.Policy.Enabled,
		"enable_read":          s.cfg.Policy.EnableRead,
		"enable_write":         s.cfg.Policy.EnableWrite,
		"casual_enabled":       s.cfg.Policy.EnableCasual,
		"approval_notify_mode": s.cfg.Policy.ApprovalNotifyMode,
		"typing_ack_enabled":   s.cfg.Policy.TypingAckEnabled,
		"config_path":          s.cfg.ConfigPath,
		"update_repo":          s.cfg.Service.UpdateRepo,
		"default_workspace":    s.cfg.Service.DefaultWorkspace,
		"privacy_deny_paths":   s.cfg.Policy.PrivacyDenyPaths,
		"binaries":             s.cfg.Binaries,
		"network": map[string]string{
			"proxy_url": s.cfg.Proxy.HTTPSProxy,
			"no_proxy":  s.cfg.Proxy.NoProxy,
		},
		"bots":                 safeBots,
		"groups":               pb.Groups,
		"models":               executor.DiscoverModels(s.cfg, false),
		"installed_engines":    s.detectInstalledEngines(),
		"memes": map[string]any{
			"enabled":           s.cfg.Memes.Enabled,
			"strategy":          s.cfg.Memes.Strategy,
			"local_weight":      s.cfg.Memes.LocalWeight,
			"online_weight":     s.cfg.Memes.OnlineWeight,
			"has_memecub_token": strings.TrimSpace(s.cfg.Memes.MemeCubToken) != "",
			"has_klipy_key":     strings.TrimSpace(s.cfg.Memes.KlipyAPIKey) != "",
			"has_ruseo_key":     strings.TrimSpace(s.cfg.Memes.RuseoAPIKey) != "",
			"apihz_id":          s.cfg.Memes.ApiHZID,
			"has_apihz_key":     strings.TrimSpace(s.cfg.Memes.ApiHZKey) != "",
		},
		"orca_available":       s.router.OrcaAvailable(),
	})
}

func (s *Server) handleDecideApproval(w http.ResponseWriter, r *http.Request) {
	var body struct {
		ActionID string `json:"action_id"`
		Decision string `json:"decision"`
	}
	_ = json.NewDecoder(r.Body).Decode(&body)
	appr, ok, err := s.router.DecideApproval(r.Context(), body.ActionID, body.Decision, "console")
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": ok, "approval": appr})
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
	prompt, wtDir, err := s.router.BuildHandoffContext(workID)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "work_id": workID, "worktree_dir": wtDir, "prompt": prompt})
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
		TodoID string `json:"todo_id"`
	}
	_ = json.NewDecoder(r.Body).Decode(&body)
	_ = s.store.DeleteTodo(body.TodoID)
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleCronSave(w http.ResponseWriter, r *http.Request) {
	var job store.ScheduledJob
	if err := json.NewDecoder(r.Body).Decode(&job); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	saved, err := s.store.UpsertScheduledJob(job)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	_ = s.scheduler.Reload()
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "job": saved})
}

func (s *Server) handleCronToggle(w http.ResponseWriter, r *http.Request) {
	var body struct {
		JobID   string `json:"job_id"`
		Enabled bool   `json:"enabled"`
	}
	_ = json.NewDecoder(r.Body).Decode(&body)
	_ = s.store.ToggleScheduledJob(body.JobID, body.Enabled)
	_ = s.scheduler.Reload()
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleCronDelete(w http.ResponseWriter, r *http.Request) {
	var body struct {
		JobID string `json:"job_id"`
	}
	_ = json.NewDecoder(r.Body).Decode(&body)
	_ = s.store.DeleteScheduledJob(body.JobID)
	_ = s.scheduler.Reload()
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleCronRun(w http.ResponseWriter, r *http.Request) {
	var body struct {
		JobID string `json:"job_id"`
	}
	_ = json.NewDecoder(r.Body).Decode(&body)
	go func() {
		_, _ = s.scheduler.RunJob(context.Background(), body.JobID, "manual")
	}()
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "started": true})
}

func (s *Server) hasBoundBot() bool {
	for _, b := range s.cfg.Bots {
		if strings.TrimSpace(b.AppID) != "" {
			return true
		}
	}
	return false
}

func (s *Server) handlePersonalState(w http.ResponseWriter, _ *http.Request) {
	cfg := s.store.GetPersonalConfig()
	if !s.hasBoundBot() {
		cfg.Enabled = false
	}
	rules, _ := s.store.ListPersonalRules()
	drafts, _ := s.store.ListPersonalDrafts("all", 80)
	writeJSON(w, http.StatusOK, map[string]any{
		"config": cfg,
		"rules":  rules,
		"drafts": drafts,
	})
}

func (s *Server) handlePersonalConfigSave(w http.ResponseWriter, r *http.Request) {
	cur := s.store.GetPersonalConfig()
	_ = json.NewDecoder(r.Body).Decode(&cur)
	if cur.Enabled && !s.hasBoundBot() {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "请先绑定至少一个飞书机器人后再开启个人消息托管"})
		return
	}
	if err := s.store.SavePersonalConfig(cur); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "config": s.store.GetPersonalConfig()})
}

func (s *Server) handlePersonalRuleSave(w http.ResponseWriter, r *http.Request) {
	var rule store.PersonalCustodyRule
	_ = json.NewDecoder(r.Body).Decode(&rule)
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
		DraftID string `json:"draft_id"`
	}
	_ = json.NewDecoder(r.Body).Decode(&body)
	switch action {
	case "send":
		if err := s.custody.SendApprovedDraft(r.Context(), body.DraftID); err != nil {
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
		_ = s.custody.IgnoreDraft(r.Context(), body.DraftID)
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleToggle(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Enabled *bool `json:"enabled"`
	}
	_ = json.NewDecoder(r.Body).Decode(&body)
	if body.Enabled != nil {
		s.cfg.Policy.Enabled = *body.Enabled
		_ = s.cfg.Save()
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "enabled": s.cfg.Policy.Enabled})
}

func (s *Server) SetVersion(v string) {
	s.version = strings.TrimSpace(v)
}

func (s *Server) SetOnBotDeleted(fn func(string)) {
	s.onBotDeleted = fn
}

func (s *Server) safeBoundBots() []config.BotConfig {
	out := make([]config.BotConfig, 0, len(s.cfg.Bots))
	for _, b := range s.cfg.Bots {
		if strings.TrimSpace(b.AppID) == "" {
			continue
		}
		b.HasAppSecret = strings.TrimSpace(b.AppSecret) != ""
		b.AppSecret = ""
		out = append(out, b)
	}
	return out
}

func (s *Server) handleBotSave(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Bot config.BotConfig `json:"bot"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	s.cfg.UpsertBot(body.Bot)
	_ = s.cfg.EnsureDirs()
	_ = s.cfg.Save()
	if s.onBotAdded != nil && body.Bot.AppID != "" && body.Bot.AppSecret != "" {
		s.onBotAdded(body.Bot)
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "bots": s.safeBoundBots()})
}

func (s *Server) handleBotDelete(w http.ResponseWriter, r *http.Request) {
	var body struct {
		BotID string `json:"bot_id"`
	}
	_ = json.NewDecoder(r.Body).Decode(&body)
	if !s.cfg.DeleteBot(body.BotID) {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "bot_not_found"})
		return
	}
	if s.onBotDeleted != nil {
		s.onBotDeleted(body.BotID)
	}
	_ = s.cfg.Save()
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "bots": s.safeBoundBots()})
}

func (s *Server) handleGroupsSync(w http.ResponseWriter, r *http.Request) {
	var body struct {
		BotID string `json:"bot_id"`
	}
	_ = json.NewDecoder(r.Body).Decode(&body)
	bot, _ := s.cfg.BotByID(body.BotID)
	client := s.router.BotClient(bot.BotID)
	if client == nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "bot_not_connected"})
		return
	}
	chats, err := client.ListChats(r.Context())
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "chats": chats})
}

func (s *Server) handleConfigGroups(w http.ResponseWriter, r *http.Request) {
	var body struct {
		BotID            string             `json:"bot_id"`
		DefaultGroupRole string             `json:"default_group_role"`
		Groups           []config.GroupRule `json:"groups"`
	}
	_ = json.NewDecoder(r.Body).Decode(&body)
	bot, _ := s.cfg.BotByID(body.BotID)
	bot.Groups = body.Groups
	if strings.TrimSpace(body.DefaultGroupRole) != "" {
		bot.DefaultGroupRole = strings.TrimSpace(body.DefaultGroupRole)
		if bot.IsPrimary {
			s.cfg.Policy.DefaultGroupRole = bot.DefaultGroupRole
		}
	}
	s.cfg.UpsertBot(bot)
	_ = s.cfg.Save()
	safeBots := s.safeBoundBots()
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "groups": bot.Groups, "default_group_role": bot.DefaultGroupRole, "bots": safeBots})
}

func (s *Server) handleConfigRouter(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Agent  string `json:"agent"`
		Model  string `json:"model"`
		Effort string `json:"effort"`
		Fast   bool   `json:"fast"`
	}
	_ = json.NewDecoder(r.Body).Decode(&body)
	s.cfg.Engines.RouterAgent = config.NormalizeEngine(body.Agent, s.cfg.Engines.RouterAgent)
	if body.Model != "" {
		s.cfg.Engines.RouterModel = body.Model
	}
	s.cfg.Engines.RouterEffort = body.Effort
	s.cfg.Engines.RouterFast = body.Fast
	_ = s.cfg.Save()
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleConfigMemes(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Enabled      *bool   `json:"enabled"`
		Strategy     *string `json:"strategy"`
		LocalWeight  *int    `json:"local_weight"`
		OnlineWeight *int    `json:"online_weight"`
		Weights      *struct {
			Local   int `json:"local"`
			Memecub int `json:"memecub"`
		} `json:"weights"`
		MemeCubToken *string `json:"memecub_token"`
		KlipyAPIKey  *string `json:"klipy_api_key"`
		RuseoAPIKey  *string `json:"ruseo_api_key"`
		ApiHZID      *string `json:"apihz_id"`
		ApiHZKey     *string `json:"apihz_key"`
	}
	_ = json.NewDecoder(r.Body).Decode(&body)
	if body.Enabled != nil {
		s.cfg.Memes.Enabled = *body.Enabled
	}
	if body.Strategy != nil && strings.TrimSpace(*body.Strategy) != "" {
		s.cfg.Memes.Strategy = strings.TrimSpace(*body.Strategy)
	}
	if body.LocalWeight != nil && *body.LocalWeight > 0 {
		s.cfg.Memes.LocalWeight = *body.LocalWeight
	}
	if body.OnlineWeight != nil && *body.OnlineWeight > 0 {
		s.cfg.Memes.OnlineWeight = *body.OnlineWeight
	}
	if body.Weights != nil {
		if body.Weights.Local > 0 {
			s.cfg.Memes.LocalWeight = body.Weights.Local
		}
		if body.Weights.Memecub > 0 {
			s.cfg.Memes.OnlineWeight = body.Weights.Memecub
		}
	}
	applySecret := func(dst *string, val *string) {
		if val == nil {
			return
		}
		v := strings.TrimSpace(*val)
		if v == "__CLEAR__" {
			*dst = ""
		} else if v != "" {
			*dst = v
		}
	}
	applySecret(&s.cfg.Memes.MemeCubToken, body.MemeCubToken)
	applySecret(&s.cfg.Memes.KlipyAPIKey, body.KlipyAPIKey)
	applySecret(&s.cfg.Memes.RuseoAPIKey, body.RuseoAPIKey)
	if body.ApiHZID != nil {
		s.cfg.Memes.ApiHZID = strings.TrimSpace(*body.ApiHZID)
	}
	applySecret(&s.cfg.Memes.ApiHZKey, body.ApiHZKey)
	_ = s.cfg.Save()
	writeJSON(w, http.StatusOK, map[string]any{
		"ok": true,
		"memes": map[string]any{
			"enabled":           s.cfg.Memes.Enabled,
			"strategy":          s.cfg.Memes.Strategy,
			"local_weight":      s.cfg.Memes.LocalWeight,
			"online_weight":     s.cfg.Memes.OnlineWeight,
			"has_memecub_token": strings.TrimSpace(s.cfg.Memes.MemeCubToken) != "",
			"has_klipy_key":     strings.TrimSpace(s.cfg.Memes.KlipyAPIKey) != "",
			"has_ruseo_key":     strings.TrimSpace(s.cfg.Memes.RuseoAPIKey) != "",
			"apihz_id":          s.cfg.Memes.ApiHZID,
			"has_apihz_key":     strings.TrimSpace(s.cfg.Memes.ApiHZKey) != "",
		},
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
			LarkCLI     *string `json:"lark_cli"`
		} `json:"binaries"`
	}
	_ = json.NewDecoder(r.Body).Decode(&body)
	if body.ApprovalNotifyMode != "" {
		s.cfg.Policy.ApprovalNotifyMode = body.ApprovalNotifyMode
	}
	if body.TypingAckEnabled != nil {
		s.cfg.Policy.TypingAckEnabled = *body.TypingAckEnabled
	}
	if body.ProxyURL != nil {
		px := strings.TrimSpace(*body.ProxyURL)
		s.cfg.Proxy.HTTPProxy = px
		s.cfg.Proxy.HTTPSProxy = px
	}
	if body.NoProxy != nil {
		s.cfg.Proxy.NoProxy = strings.TrimSpace(*body.NoProxy)
	}
	if body.UpdateRepo != nil {
		s.cfg.Service.UpdateRepo = strings.TrimSpace(*body.UpdateRepo)
	}
	if body.DefaultWorkspace != nil && strings.TrimSpace(*body.DefaultWorkspace) != "" {
		ws := config.ExpandPath(*body.DefaultWorkspace)
		s.cfg.Service.DefaultWorkspace = ws
		pb := s.cfg.PrimaryBot()
		pb.WorkspaceRoot = ws
		s.cfg.UpsertBot(pb)
	}
	if body.HasPrivacyPaths {
		cleaned := make([]string, 0, len(body.PrivacyDenyPaths))
		for _, p := range body.PrivacyDenyPaths {
			if t := strings.TrimSpace(p); t != "" {
				cleaned = append(cleaned, t)
			}
		}
		s.cfg.Policy.PrivacyDenyPaths = cleaned
	}
	if body.Binaries != nil {
		if body.Binaries.Codex != nil {
			s.cfg.Binaries.Codex = strings.TrimSpace(*body.Binaries.Codex)
		}
		if body.Binaries.Claude != nil {
			s.cfg.Binaries.Claude = strings.TrimSpace(*body.Binaries.Claude)
		}
		if body.Binaries.Antigravity != nil {
			s.cfg.Binaries.Antigravity = strings.TrimSpace(*body.Binaries.Antigravity)
		}
		if body.Binaries.LarkCLI != nil {
			s.cfg.Binaries.LarkCLI = strings.TrimSpace(*body.Binaries.LarkCLI)
		}
	}
	_ = s.cfg.Save()
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":                 true,
		"default_workspace":  s.cfg.Service.DefaultWorkspace,
		"privacy_deny_paths": s.cfg.Policy.PrivacyDenyPaths,
		"binaries":           s.cfg.Binaries,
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
	s.qrMu.Lock()
	s.qrSessions[sessID] = sess
	s.qrMu.Unlock()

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
			sess.Result = res
			// Auto-save newly created Feishu Bot into config and start WS immediately!
			name := strings.TrimSpace(body.BotName)
			if name == "" {
				name = "BotHub"
			}
			botID := config.SanitizeBotID(name)
			isPrimary := s.cfg.Feishu.AppID == ""
			if isPrimary {
				s.cfg.Feishu.AppID = res.AppID
				s.cfg.Feishu.AppSecret = res.AppSecret
				s.cfg.Feishu.Brand = res.Brand
				if res.OwnerOpenID != "" {
					s.cfg.Owner.OpenID = res.OwnerOpenID
				}
				pb := s.cfg.PrimaryBot()
				if botID != "" {
					pb.BotID = botID
				}
				pb.Name = name
				pb.IsPrimary = true
				pb.AppID = res.AppID
				pb.AppSecret = res.AppSecret
				pb.Brand = res.Brand
				pb.EnableRead = true
				pb.EnableWrite = true
				pb.EnableCasual = false
				pb.DefaultGroupRole = "work_follow"
				pb.ConsultProject = filepath.Join(s.cfg.Service.BotHubRoot, "bots", pb.BotID, "consult")
				pb.WorkExecProject = filepath.Join(s.cfg.Service.BotHubRoot, "bots", pb.BotID, "work")
				if res.OwnerOpenID != "" {
					pb.OwnerOpenID = res.OwnerOpenID
				}
				s.cfg.UpsertBot(pb)
				_ = s.cfg.EnsureDirs()
				_ = s.cfg.Save()
				if s.onBotAdded != nil {
					s.onBotAdded(pb)
				}
			} else {
				nb := s.cfg.PrimaryBot()
				nb.BotID = botID
				nb.Name = name
				nb.IsPrimary = false
				nb.AppID = res.AppID
				nb.AppSecret = res.AppSecret
				nb.Brand = res.Brand
				nb.EnableRead = true
				nb.EnableWrite = true
				nb.EnableCasual = false
				nb.DefaultGroupRole = "work_follow"
				nb.ConsultProject = filepath.Join(s.cfg.Service.BotHubRoot, "bots", botID, "consult")
				nb.WorkExecProject = filepath.Join(s.cfg.Service.BotHubRoot, "bots", botID, "work")
				if res.OwnerOpenID != "" {
					nb.OwnerOpenID = res.OwnerOpenID
				}
				s.cfg.UpsertBot(nb)
				_ = s.cfg.EnsureDirs()
				_ = s.cfg.Save()
				if s.onBotAdded != nil {
					s.onBotAdded(nb)
				}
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

func (s *Server) handleQRSetupStatus(w http.ResponseWriter, r *http.Request) {
	id := r.URL.Query().Get("id")
	s.qrMu.RLock()
	sess, ok := s.qrSessions[id]
	s.qrMu.RUnlock()
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "session_not_found"})
		return
	}
	writeJSON(w, http.StatusOK, sess)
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
