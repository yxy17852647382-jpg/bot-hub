package router

import (
	"crypto/sha256"
	"fmt"
	"strings"
	"time"

	"github.com/agent-bridge/bot-hub/internal/config"
	"github.com/agent-bridge/bot-hub/internal/executor"
	"github.com/agent-bridge/bot-hub/internal/im"
	"github.com/agent-bridge/bot-hub/internal/store"
)

// UpdateWorkSessionModel updates the engine/model override for a single work item.
func (r *Router) UpdateWorkSessionModel(workID, engine, model, effort string) (*store.WorkItem, error) {
	lock := r.workLock(workID)
	lock.Lock()
	defer lock.Unlock()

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
		"access":     item.Access,
		"engine":     eng,
		"model":      mdl,
		"effort":     effort,
		"updated_at": float64(time.Now().Unix()),
	}
	if eng != item.Engine || eng != config.EngineCodex {
		r.closeWorkScopes(item.BotID, item.SourceChatID, item.WorkID)
	}
	return r.store.UpdateWorkItem(workID, store.WorkItemPatch{
		Engine:     &eng,
		RawContext: rc,
	})
}

func resolveSessionModel(bot config.BotConfig, access string, rc map[string]any) (engine, model, effort string, fast bool) {
	if access == "write" {
		engine, model, effort, fast = bot.WriteAgent, bot.WriteModel, bot.WriteEffort, bot.WriteFast
	} else {
		engine, model, effort, fast = bot.ReadAgent, bot.ReadModel, bot.ReadEffort, bot.ReadFast
	}
	if ovr, ok := rc["session_override"].(map[string]any); ok && ovr["access"] == access {
		if e, _ := ovr["engine"].(string); e != "" {
			newEng := config.NormalizeEngine(e, engine)
			if newEng != engine {
				model = config.DefaultModelForEngine(newEng)
			}
			engine = newEng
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

// 执行环境按身份、权限、目录、角色和原生引擎能力隔离。禁止从 CLI 的“最近会话”推断。
func (r *Router) nativeKey(bot config.BotConfig, msg im.IncomingMessage, req executor.RunRequest) string {
	key := []string{
		"private-runtime", bot.Platform, bot.AppID, bot.BotID, bot.OwnerOpenID, bot.ConsultProject,
		msg.ChatID, msg.ChatType, msg.SenderType, msg.SenderOpenID, msg.ConversationID,
		req.SessionKey, req.WorkDir, req.WorkRoot, req.Access, req.Engine, req.BindingModel(), req.RoleKey,
		fmt.Sprint(req.IsOwner, req.Restricted, bot.EnableRead, bot.EnableWrite),
		strings.Join(r.cfg.ExecutionPrivacyPaths(), "\n"), fmt.Sprint(r.cfg.BinariesSnapshot()),
	}
	return fmt.Sprintf("%x", sha256.Sum256([]byte(strings.Join(key, "\x00"))))
}
