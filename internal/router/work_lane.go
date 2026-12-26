package router

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"github.com/agent-bridge/bot-hub/internal/config"
	"github.com/agent-bridge/bot-hub/internal/executor"
	"github.com/agent-bridge/bot-hub/internal/feishu"
	"github.com/agent-bridge/bot-hub/internal/im"
	"github.com/agent-bridge/bot-hub/internal/sandbox"
	"github.com/agent-bridge/bot-hub/internal/store"
	"github.com/agent-bridge/bot-hub/internal/takeover"
)

func (r *Router) executeWorkTurn(
	ctx context.Context,
	bot config.BotConfig,
	client im.Client,
	msg feishu.IncomingMessage,
	cleanText, quotedText string,
	attachments []feishu.Attachment,
	senderName, chatName string,
	isOwner bool,
	access string,
	title string,
	existing *store.WorkItem,
	routeNote string,
) {
	t0 := time.Now()
	if access != "write" {
		access = "read"
	}

	// Acquire lane semaphore
	if access == "write" {
		r.writeSem <- struct{}{}
		defer func() { <-r.writeSem }()
	} else {
		r.readSem <- struct{}{}
		defer func() { <-r.readSem }()
	}

	// Create or reuse WorkItem
	var item *store.WorkItem
	if existing != nil {
		item = existing
	} else {
		threadKey := msg.RootID
		if threadKey == "" {
			threadKey = msg.MessageID
		}
		eng := bot.ReadAgent
		if access == "write" {
			eng = bot.WriteAgent
		}
		created, err := r.store.CreateWorkItem(store.WorkItem{
			BotID:           bot.BotID,
			Title:           title,
			Workspace:       "work",
			ProjectPath:     bot.WorkspaceRoot,
			Access:          access,
			Engine:          eng,
			SourceChatID:    msg.ChatID,
			SourceChatName:  chatName,
			SourceThreadKey: threadKey,
			RequesterOpenID: msg.SenderOpenID,
			VisibilityScope: map[bool]string{true: "owner_only", false: "work_internal"}[msg.ChatType == "p2p"],
			Summary:         "正在后台执行…",
			Status:          "running",
		})
		if err != nil {
			return
		}
		item = &created
	}

	lock := r.workLock(item.WorkID)
	lock.Lock()
	defer lock.Unlock()

	// Refresh latest WorkItem (may have per-session engine/model override or handoff_return_note)
	if latest, err := r.store.GetWorkItem(item.WorkID); err == nil && latest != nil {
		item = latest
	}
	rc := item.RawContext
	if rc == nil {
		rc = map[string]any{}
	}

	eng, mdl, eff, fast := resolveSessionModel(bot, access, rc)
	workDir := bot.ConsultProject
	var wtCtx *sandbox.WorktreeContext
	if access == "write" {
		workDir = bot.WorkExecProject
		wtRoot := r.cfg.BotWorktreesDir(bot.BotID)
		wtKey := item.WorktreeKey
		if wtKey == "" {
			wtKey = item.WorkID
		}
		wtCtx, _ = sandbox.PrepareWorktree(wtRoot, wtKey, bot.WorkspaceRoot, title+"\n"+cleanText)
	}

	// Dual/triple-engine session lookup + delta sync when switching engines or returning from Orca takeover
	nativeSID, deltaPrefix := resolveEngineSessionAndDelta(rc, eng)
	prompt := buildWorkPrompt(cleanText, quotedText, attachments, senderName, wtCtx, bot.WorkspaceRoot, deltaPrefix)
	var imgPaths []string
	for _, a := range attachments {
		if a.Type == "image" && a.LocalPath != "" {
			imgPaths = append(imgPaths, a.LocalPath)
		}
	}

	res := r.exec.Run(ctx, executor.RunRequest{
		BotID:         bot.BotID,
		Engine:        eng,
		Model:         mdl,
		Effort:        eff,
		Fast:          fast,
		Access:        access,
		IsOwner:       isOwner,
		WorkDir:       workDir,
		WorkRoot:      bot.WorkspaceRoot,
		WorktreeKey:   item.WorktreeKey,
		Prompt:        prompt,
		Images:        imgPaths,
		NativeSession: nativeSID,
	})

	replyText := strings.TrimSpace(res.ReplyText)
	status := "completed"
	msgStatus := "replied"
	if !res.OK {
		status = "failed"
		msgStatus = "error"
		if replyText == "" {
			replyText = "执行遇到异常：" + res.ErrorText
		}
	}

	sentMID := r.replyHelper(ctx, client, msg, replyText, msg.ChatType != "p2p")

	// Persist turn history + per-engine native session mapping
	turns := extractTurns(rc)
	turns = append(turns, map[string]any{
		"sender_name":  senderName,
		"trigger_text": cleanText,
		"reply_text":   replyText,
		"engine":       eng,
		"ts":           float64(time.Now().Unix()),
	})
	if len(turns) > 60 {
		turns = turns[len(turns)-60:]
	}
	rc["turns"] = turns
	rc["full_reply"] = replyText
	delete(rc, "handoff_return_note")
	if wtCtx != nil {
		rc["isolated_worktree"] = wtCtx
	}
	if res.NativeSession != "" {
		engSessions, _ := rc["engine_sessions"].(map[string]any)
		if engSessions == nil {
			engSessions = map[string]any{}
		}
		engSessions[eng] = map[string]any{
			"session_id":       res.SessionID,
			"native_thread_id": res.NativeSession,
			"last_turn_count":  len(turns),
		}
		rc["engine_sessions"] = engSessions
	}

	sum := replyText
	if len([]rune(sum)) > 200 {
		sum = string([]rune(sum)[:200]) + "…"
	}
	sessID := res.SessionID
	if sessID == "" {
		sessID = item.SessionID
	}
	_, _ = r.store.UpdateWorkItem(item.WorkID, store.WorkItemPatch{
		Status:        &status,
		Summary:       &sum,
		SessionID:     &sessID,
		Engine:        &eng,
		SentMessageID: &sentMID,
		RawContext:    rc,
	})

	routeKey := "work_read"
	if access == "write" {
		routeKey = "work_write"
	}
	workModelLabel := formatModelLabel(eng, mdl, eff, fast)
	execExtra := ""
	if !res.OK && strings.TrimSpace(res.ErrorText) != "" {
		execExtra = "异常：" + strings.TrimSpace(res.ErrorText)
	}
	execNote := formatExecutionNote(routeKey, workModelLabel, routeNote, execExtra)

	_ = r.store.SaveMessage(store.MessageRecord{
		BotID:            bot.BotID,
		ChatID:           msg.ChatID,
		ChatName:         chatName,
		ChatType:         msg.ChatType,
		SenderOpenID:     msg.SenderOpenID,
		SenderName:       senderName,
		IsOwner:          isOwner,
		TriggerMessageID: msg.MessageID,
		TriggerText:      cleanText,
		Route:            "work",
		Status:           msgStatus,
		ReplyText:        replyText,
		Note:             execNote,
		ModelLabel:       workModelLabel,
		WorkID:           item.WorkID,
		Backend:          item.Backend,
		SessionID:        sessID,
		DurationMs:       time.Since(t0).Milliseconds(),
	})
}

// UpdateWorkSessionModel updates the engine/model override for a single work item.
func (r *Router) UpdateWorkSessionModel(workID, engine, model, effort string) (*store.WorkItem, error) {
	item, err := r.store.GetWorkItem(workID)
	if err != nil || item == nil {
		return nil, fmt.Errorf("未找到事项 %s", workID)
	}
	eng := config.NormalizeEngine(engine, item.Engine)
	mdl := strings.TrimSpace(model)
	if mdl == "" {
		mdl = config.DefaultModelForEngine(eng)
	}
	rc := item.RawContext
	if rc == nil {
		rc = map[string]any{}
	}
	rc["session_override"] = map[string]any{
		"engine":     eng,
		"model":      mdl,
		"effort":     effort,
		"updated_at": float64(time.Now().Unix()),
	}
	return r.store.UpdateWorkItem(workID, store.WorkItemPatch{
		Engine:     &eng,
		RawContext: rc,
	})
}

// OrcaAvailable reports whether the optional Orca CLI is installed on this machine.
func (r *Router) OrcaAvailable() bool {
	return r.orca != nil && r.orca.Available()
}

// BuildHandoffContext returns the portable handoff prompt (with millisecond git diff --stat)
// so any user can continue a work item in Cursor, Claude Code, Codex, Antigravity, or Terminal
// without requiring Orca.
func (r *Router) BuildHandoffContext(workID string) (string, string, error) {
	item, err := r.store.GetWorkItem(workID)
	if err != nil || item == nil {
		return "", "", fmt.Errorf("未找到事项 %s", workID)
	}
	bot, _ := r.cfg.BotByID(item.BotID)
	wtRoot := r.cfg.BotWorktreesDir(bot.BotID)
	wtKey := item.WorktreeKey
	if wtKey == "" {
		wtKey = item.WorkID
	}
	wtCtx, _ := sandbox.PrepareWorktree(wtRoot, wtKey, bot.WorkspaceRoot, item.Title+"\n"+item.Summary)
	prompt := buildFastTakeoverPrompt(item, wtCtx, bot.WorkspaceRoot)
	sbRoot := filepath.Join(wtRoot, sandbox.SanitizeKey(wtKey))
	return prompt, sbRoot, nil
}

// TakeoverInOrca on-demand opens Orca, prepares isolated worktree under the bot's `work` dir,
// injects millisecond `git diff --stat` + fast turn-1 confirmation prompt, and launches an Orca Chat.
func (r *Router) TakeoverInOrca(ctx context.Context, workID, engine, model, effort string) (map[string]any, error) {
	item, err := r.store.GetWorkItem(workID)
	if err != nil || item == nil {
		return nil, fmt.Errorf("未找到事项 %s", workID)
	}
	bot, _ := r.cfg.BotByID(item.BotID)
	rc := item.RawContext
	if rc == nil {
		rc = map[string]any{}
	}
	effEng, effMdl, effEff, _ := resolveSessionModel(bot, "write", rc)
	if engine != "" {
		effEng = config.NormalizeEngine(engine, effEng)
	}
	if model != "" {
		effMdl = model
	}
	if effort != "" {
		effEff = effort
	}

	wtRoot := r.cfg.BotWorktreesDir(bot.BotID)
	wtKey := item.WorktreeKey
	if wtKey == "" {
		wtKey = item.WorkID
	}
	wtCtx, _ := sandbox.PrepareWorktree(wtRoot, wtKey, bot.WorkspaceRoot, item.Title+"\n"+item.Summary)
	_ = sandbox.WritePendingKey(wtRoot, wtKey)

	if err := r.orca.EnsureOpen(ctx); err != nil {
		return nil, err
	}

	handoffPrompt := buildFastTakeoverPrompt(item, wtCtx, bot.WorkspaceRoot)
	orcaSID, err := r.orca.LaunchChat(ctx, takeover.LaunchParams{
		WorktreeDir: bot.WorkExecProject,
		Engine:      effEng,
		Model:       effMdl,
		Effort:      effEff,
		Title:       fmt.Sprintf("[接管·%s] %s", item.WorkID, item.Title),
		Prompt:      handoffPrompt,
		Focus:       true,
	})
	if err != nil {
		return nil, err
	}
	_ = sandbox.BindSessionKey(wtRoot, orcaSID, wtKey)

	rc["takeover_orca_session_id"] = orcaSID
	rc["taken_over_at"] = float64(time.Now().Unix())
	rc["session_override"] = map[string]any{
		"engine": effEng,
		"model":  effMdl,
		"effort": effEff,
	}
	if wtCtx != nil {
		rc["isolated_worktree"] = wtCtx
	}
	taken := true
	st := "taken_over"
	updated, err := r.store.UpdateWorkItem(workID, store.WorkItemPatch{
		Status:     &st,
		TakenOver:  &taken,
		Engine:     &effEng,
		RawContext: rc,
	})
	if err != nil {
		return nil, err
	}
	sbRoot := filepath.Join(wtRoot, sandbox.SanitizeKey(wtKey))
	return map[string]any{
		"ok":              true,
		"work_id":         workID,
		"orca_session_id": orcaSID,
		"worktree_dir":    sbRoot,
		"work_item":       updated,
	}, nil
}

// ReleaseTakeover automatically reads recent Orca discussion via `orca agent read`,
// saves it into `handoff_return_note`, and clears `taken_over` via ForceReleaseTakeover.
func (r *Router) ReleaseTakeover(ctx context.Context, workID string) (map[string]any, error) {
	item, err := r.store.GetWorkItem(workID)
	if err != nil || item == nil {
		return nil, fmt.Errorf("未找到事项 %s", workID)
	}
	rc := item.RawContext
	if rc == nil {
		rc = map[string]any{}
	}
	orcaSID, _ := rc["takeover_orca_session_id"].(string)
	pulled := ""
	if orcaSID != "" {
		pulled = r.orca.ReadSessionSummary(ctx, orcaSID, 12)
	}
	if pulled != "" {
		rc["handoff_return_note"] = "【来自 Orca 接管期间的对话记录】\n" + pulled
		turns := extractTurns(rc)
		turns = append(turns, map[string]any{
			"sender_name":  "Owner",
			"trigger_text": "在 Orca 中接管处理并交回",
			"reply_text":   pulled,
			"ts":           float64(time.Now().Unix()),
		})
		rc["turns"] = turns
	}
	delete(rc, "takeover_orca_session_id")
	delete(rc, "taken_over_at")

	st := "completed"
	sum := "已由主人交回继续托管"
	if pulled != "" {
		sum = "已自动同步 Orca 讨论结论并交回继续托管"
	}
	updated, err := r.store.UpdateWorkItem(workID, store.WorkItemPatch{
		Status:               &st,
		Summary:              &sum,
		ForceReleaseTakeover: true,
		RawContext:           rc,
	})
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"ok":               true,
		"work_id":          workID,
		"synced_from_orca": pulled != "",
		"work_item":        updated,
	}, nil
}

func resolveSessionModel(bot config.BotConfig, access string, rc map[string]any) (engine, model, effort string, fast bool) {
	if access == "write" {
		engine, model, effort, fast = bot.WriteAgent, bot.WriteModel, bot.WriteEffort, bot.WriteFast
	} else {
		engine, model, effort, fast = bot.ReadAgent, bot.ReadModel, bot.ReadEffort, bot.ReadFast
	}
	if ovr, ok := rc["session_override"].(map[string]any); ok {
		if e, _ := ovr["engine"].(string); e != "" {
			engine = config.NormalizeEngine(e, engine)
		}
		if m, _ := ovr["model"].(string); m != "" {
			model = m
		}
		if ef, _ := ovr["effort"].(string); ef != "" {
			effort = ef
		}
	}
	if model == "" {
		model = config.DefaultModelForEngine(engine)
	}
	return engine, model, effort, fast
}

func resolveEngineSessionAndDelta(rc map[string]any, eng string) (nativeSID string, deltaPrefix string) {
	turns := extractTurns(rc)
	lastSynced := 0
	if es, ok := rc["engine_sessions"].(map[string]any); ok {
		if entry, ok := es[eng].(map[string]any); ok {
			nativeSID, _ = entry["native_thread_id"].(string)
			if n, ok := entry["last_turn_count"].(float64); ok {
				lastSynced = int(n)
			}
		}
	}
	var parts []string
	if len(turns) > lastSynced {
		start := lastSynced
		if len(turns)-start > 6 {
			start = len(turns) - 6
		}
		var lines []string
		for _, t := range turns[start:] {
			q, _ := t["trigger_text"].(string)
			a, _ := t["reply_text"].(string)
			lines = append(lines, fmt.Sprintf("- 提问：%s\n  回复：%s", q, a))
		}
		if len(lines) > 0 {
			parts = append(parts, "【前置对话同步】\n"+strings.Join(lines, "\n"))
		}
	}
	if handoff, ok := rc["handoff_return_note"].(string); ok && strings.TrimSpace(handoff) != "" {
		parts = append(parts, handoff)
	}
	return nativeSID, strings.Join(parts, "\n\n")
}

func buildWorkPrompt(cleanText, quotedText string, attachments []feishu.Attachment, senderName string, wtCtx *sandbox.WorktreeContext, workRoot, deltaPrefix string) string {
	var sb strings.Builder
	if wtCtx != nil {
		sb.WriteString(sandbox.FormatWorktreeInstructions(wtCtx, workRoot))
	}
	if deltaPrefix != "" {
		sb.WriteString(deltaPrefix)
		sb.WriteString("\n\n")
	}
	if strings.TrimSpace(quotedText) != "" {
		sb.WriteString("【被引用消息】\n")
		sb.WriteString(strings.TrimSpace(quotedText))
		sb.WriteString("\n\n")
	}
	if len(attachments) > 0 {
		sb.WriteString("【用户随消息附带的本地图片/文件，可直接读取查看】\n")
		for _, a := range attachments {
			if a.LocalPath != "" {
				sb.WriteString(fmt.Sprintf("- [%s] %s → `%s`\n", a.Type, a.Name, a.LocalPath))
			}
		}
		sb.WriteString("\n")
	}
	sb.WriteString(fmt.Sprintf("来自 %s 的请求：\n%s", senderName, cleanText))
	return sb.String()
}

func buildFastTakeoverPrompt(item *store.WorkItem, wtCtx *sandbox.WorktreeContext, workRoot string) string {
	var sb strings.Builder
	if wtCtx != nil {
		sb.WriteString(sandbox.FormatWorktreeInstructions(wtCtx, workRoot))
	}
	sb.WriteString(fmt.Sprintf("请接管继续处理飞书事项 `%s`：%s\n\n### 事项上下文\n", item.WorkID, item.Title))
	sb.WriteString(fmt.Sprintf("- **来源会话**：%s\n", item.SourceChatName))
	if wtCtx != nil {
		sb.WriteString(fmt.Sprintf("- **隔离工作目录**：`%s`\n", wtCtx.SandboxRoot))
		for _, repo := range wtCtx.PreparedRepos {
			sb.WriteString(fmt.Sprintf("- **隔离仓库**：`%s` → `%s`（分支：`%s`，改动文件数：%d）\n",
				repo.RelPath, repo.WorktreePath, repo.Branch, repo.ChangedCount))
			if repo.DiffStat != "" {
				sb.WriteString("  ```text\n  " + strings.ReplaceAll(repo.DiffStat, "\n", "\n  ") + "\n  ```\n")
			}
		}
	}
	turns := extractTurns(item.RawContext)
	if len(turns) > 0 {
		sb.WriteString("\n### 历史对话与已有结论\n")
		start := 0
		if len(turns) > 8 {
			start = len(turns) - 8
		}
		for i, t := range turns[start:] {
			q, _ := t["trigger_text"].(string)
			a, _ := t["reply_text"].(string)
			sb.WriteString(fmt.Sprintf("**第 %d 轮提问**：%s\n**回复结论**：%s\n\n", i+1, q, a))
		}
	}
	sb.WriteString("【仅本轮确认】无需调用工具或读取文件，请用 1–2 句话简短确认已收到上述背景、改动清单与隔离目录约束，随后等待我的下一步指令（从下一轮起按我的指令正常查阅或修改隔离目录中的代码）。")
	return sb.String()
}

func extractTurns(rc map[string]any) []map[string]any {
	if rc == nil {
		return nil
	}
	raw, ok := rc["turns"].([]any)
	if !ok {
		if direct, ok2 := rc["turns"].([]map[string]any); ok2 {
			return direct
		}
		return nil
	}
	out := make([]map[string]any, 0, len(raw))
	for _, it := range raw {
		if m, ok := it.(map[string]any); ok {
			out = append(out, m)
		}
	}
	return out
}
