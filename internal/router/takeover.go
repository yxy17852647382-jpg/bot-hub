package router

import (
	"context"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/agent-bridge/bot-hub/internal/agent"
	"github.com/agent-bridge/bot-hub/internal/config"
	"github.com/agent-bridge/bot-hub/internal/im"
	"github.com/agent-bridge/bot-hub/internal/store"
	"github.com/agent-bridge/bot-hub/internal/takeover"
)

// OrcaAvailable reports whether the optional Orca CLI is installed on this machine.
func (r *Router) OrcaAvailable() bool {
	return r.orca != nil && r.orca.Available()
}

// BuildHandoffContext returns the portable handoff prompt so any user can continue a work item
// in Cursor, Claude Code, Codex, Antigravity, or Terminal without requiring Orca.
func (r *Router) BuildHandoffContext(workID string) (string, string, error) {
	item, err := r.store.GetWorkItem(workID)
	if err != nil || item == nil {
		return "", "", fmt.Errorf("未找到事项 %s", workID)
	}
	bot, ok := r.cfg.BotByID(item.BotID)
	workRoot := item.ProjectPath
	if ok && bot.WorkspaceRoot != "" {
		workRoot = bot.WorkspaceRoot
	}
	return r.buildFastTakeoverPrompt(item, workRoot), workRoot, nil
}

// TakeoverInOrca on-demand opens Orca in the bot's workspace root and launches an Orca Chat with full context.
func (r *Router) TakeoverInOrca(ctx context.Context, workID, engine, model, effort string) (map[string]any, error) {
	lock := r.workLock(workID)
	lock.Lock()
	defer lock.Unlock()

	item, err := r.store.GetWorkItem(workID)
	if err != nil || item == nil {
		return nil, fmt.Errorf("未找到事项 %s", workID)
	}
	if item.Status == "closed" {
		return nil, fmt.Errorf("话题已关闭，无法接管")
	}
	if groups, e := r.store.GroupWorks("", "", workID); e != nil || len(groups) > 0 {
		return nil, fmt.Errorf("请先停止等待群内协作结果，再接管该工作")
	}
	bot, ok := r.cfg.BotByID(item.BotID)
	if !ok {
		return nil, fmt.Errorf("事项关联的机器人 %q 已不存在", item.BotID)
	}
	rc := item.RawContext
	if rc == nil {
		rc = map[string]any{}
	}
	if existingSID, _ := rc["takeover_orca_session_id"].(string); item.TakenOver && strings.TrimSpace(existingSID) != "" {
		targetDir := bot.WorkspaceRoot
		if targetDir == "" {
			targetDir = bot.ConsultProject
		}
		resp := map[string]any{
			"ok":              true,
			"reused":          true,
			"work_id":         workID,
			"orca_session_id": strings.TrimSpace(existingSID),
			"workspace_dir":   targetDir,
			"work_item":       item,
		}
		if focusErr := r.orca.FocusSession(ctx, strings.TrimSpace(existingSID)); focusErr != nil {
			resp["focus_warning"] = focusErr.Error()
		}
		return resp, nil
	}

	r.closeWorkScopes(item.BotID, item.SourceChatID, item.WorkID)

	effEng, effMdl, effEff, _ := resolveSessionModel(bot, item.Access, rc)
	if strings.TrimSpace(engine) != "" {
		newEng := config.NormalizeEngine(engine, effEng)
		if newEng != effEng && strings.TrimSpace(model) == "" {
			effMdl = config.DefaultModelForEngine(newEng)
		}
		effEng = newEng
	}
	if strings.TrimSpace(model) != "" {
		effMdl = strings.TrimSpace(model)
	}
	if strings.TrimSpace(effort) != "" {
		effEff = strings.TrimSpace(effort)
	}

	if err := r.orca.EnsureOpen(ctx); err != nil {
		return nil, err
	}

	targetDir := bot.WorkspaceRoot
	if targetDir == "" {
		targetDir = bot.ConsultProject
	}
	orcaSID, err := r.orca.LaunchChat(ctx, takeover.LaunchParams{
		WorktreeDir: targetDir,
		Engine:      effEng,
		Model:       effMdl,
		Effort:      effEff,
		Title:       fmt.Sprintf("[接管·%s] %s", item.WorkID, item.Title),
		Prompt:      r.buildFastTakeoverPrompt(item, targetDir),
		Focus:       true,
	})
	if err != nil {
		return nil, err
	}

	rc["takeover_orca_session_id"] = orcaSID
	rc["taken_over_at"] = float64(time.Now().Unix())
	taken := true
	st := "taken_over"
	updated, err := r.store.UpdateWorkItem(workID, store.WorkItemPatch{
		Status:     &st,
		TakenOver:  &taken,
		RawContext: rc,
	})
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"ok":              true,
		"work_id":         workID,
		"orca_session_id": orcaSID,
		"workspace_dir":   targetDir,
		"work_item":       updated,
	}, nil
}

// 后台和交回前共用同一同步路径。每个事项在工作锁内复核当前关联，不读取其他个人会话。
func (r *Router) syncOrca(ctx context.Context, item *store.WorkItem) (bool, error) {
	id, _ := item.RawContext["takeover_orca_session_id"].(string)
	if !item.TakenOver || id == "" || !r.OrcaAvailable() {
		return false, fmt.Errorf("未找到可读的 Orca 接管会话")
	}
	page, err := r.orca.ReadSession(ctx, id)
	if err != nil {
		return false, err
	}
	for i, text := range page.Lines {
		page.Lines[i] = r.RedactReviewText(text)
	}
	return page.Working, r.store.AppendHandoff(item.WorkID, id, page.Lines, page.Limited, page.Shortened)
}

func (r *Router) SyncTakeovers(ctx context.Context) {
	ticker := time.NewTicker(20 * time.Second)
	defer ticker.Stop()
	for ctx.Err() == nil {
		ids, err := r.store.ActiveTakeovers()
		if err != nil {
			log.Printf("无法读取接管列表：%v", err)
		}
		for _, id := range ids {
			if ctx.Err() != nil {
				return
			}
			lock := r.workLock(id)
			if !lock.TryLock() {
				continue
			}
			if item, err := r.store.GetWorkItem(id); err == nil && item != nil && item.TakenOver {
				if _, e := r.syncOrca(ctx, item); e != nil && ctx.Err() == nil {
					log.Printf("同步接管事项 %s 失败：%v", id, e)
				}
			}
			lock.Unlock()
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (r *Router) ReleaseTakeover(ctx context.Context, workID string) (map[string]any, error) {
	lock := r.workLock(workID)
	lock.Lock()
	defer lock.Unlock()

	item, err := r.store.GetWorkItem(workID)
	if err != nil || item == nil {
		return nil, fmt.Errorf("未找到事项 %s", workID)
	}
	if item.Status == "closed" {
		return nil, fmt.Errorf("话题已关闭，无法交回托管")
	}
	if !item.TakenOver {
		return nil, fmt.Errorf("事项未由 Orca 接管")
	}

	r.closeWorkScopes(item.BotID, item.SourceChatID, item.WorkID)

	rc := item.RawContext
	if rc == nil {
		rc = map[string]any{}
	}
	orcaSID, _ := rc["takeover_orca_session_id"].(string)
	working, err := r.syncOrca(ctx, item)
	if err != nil {
		return nil, fmt.Errorf("仍由 Orca 接管，%w", err)
	}
	if working {
		return nil, fmt.Errorf("Orca 仍在处理或等待确认，暂未交回")
	}
	pulled, partial, err := r.store.HandoffNote(workID, orcaSID)
	if err != nil {
		return nil, err
	}
	rc["handoff_return_note"] = pulled
	delete(rc, "takeover_orca_session_id")
	delete(rc, "taken_over_at")

	st := "done"
	sum := "已同步 Orca 处理记录，交回机器人"
	if partial {
		sum = "已交回机器人，Orca 记录有缺口或截断，请核实"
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
		"synced_from_orca": true,
		"sync_partial":     partial,
		"work_item":        updated,
	}, nil
}

func (r *Router) buildFastTakeoverPrompt(item *store.WorkItem, workRoot string) string {
	var sb strings.Builder
	sb.WriteString(fmt.Sprintf("请接管继续处理事项 `%s`：%s\n\n### 事项上下文\n", item.WorkID, item.Title))
	sb.WriteString(fmt.Sprintf("- **来源会话**：%s\n", item.SourceChatName))
	if workRoot != "" {
		sb.WriteString(fmt.Sprintf("- **工作区目录**：`%s`\n", workRoot))
	}
	if history := r.handoffHistory(item); history != "" {
		sb.WriteString("\n### 历史对话与已有结论\n" + history + "\n")
	}
	if h, _ := item.RawContext["handoff_return_note"].(string); h != "" {
		sb.WriteString("\n" + h + "\n")
	}
	sb.WriteString("【仅本轮确认】无需调用工具或读取文件，请用 1–2 句话简短确认已收到上述背景，随后等待我的下一步指令。")
	return sb.String()
}

func (r *Router) recordTakenOver(bot config.BotConfig, msg im.IncomingMessage, in agent.Input, cleanText string, attachments []im.Attachment, existing *store.WorkItem) {
	existingRoute := "read"
	if existing.Access == "write" {
		existingRoute = "write"
	}
	_ = r.saveTurn(store.MessageRecord{
		BotID:            bot.BotID,
		ChatID:           msg.ChatID,
		ChatName:         in.ChatName,
		ChatType:         msg.ChatType,
		SenderOpenID:     msg.SenderOpenID,
		SenderName:       in.SenderName,
		IsOwner:          in.IsOwner,
		TriggerMessageID: msg.MessageID,
		TriggerText:      r.RedactReviewText(cleanText),
		Route:            existingRoute,
		CreatedAt:        messageTime(msg),
		ThreadKey:        conversationThread(msg),
		Status:           "taken_over",
		Backend:          "orca",
		WorkID:           existing.WorkID,
		Note:             formatExecutionNote(existingRoute, "", "事项已转 Orca 接管，暂停群内自动回复", ""),
	}, attachments)
}
