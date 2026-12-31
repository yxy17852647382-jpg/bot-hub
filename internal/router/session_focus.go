package router

import (
	"fmt"
	"github.com/agent-bridge/bot-hub/internal/session"
	"regexp"
	"strconv"
	"strings"

	"github.com/agent-bridge/bot-hub/internal/config"
	"github.com/agent-bridge/bot-hub/internal/im"
	"github.com/agent-bridge/bot-hub/internal/store"
)

func sessionThread(msg im.IncomingMessage) string {
	if msg.ChatType == "p2p" {
		return ""
	}
	if msg.RootID != "" {
		return msg.RootID
	}
	return msg.ThreadID
}

func (r *Router) FocusWork(botID, workID, actor string) error {
	w, err := r.store.GetWorkItem(workID)
	if err != nil || w == nil || w.BotID != botID || actor == "" || w.RequesterOpenID != actor || w.TakenOver || w.Status == "closed" {
		return fmt.Errorf("仅能选择本人可继续的工作")
	}
	scope := r.workScope(w)
	m := r.store.Sessions
	c, err := m.ForWork(scope, workID)
	if err != nil {
		return err
	}
	if c == nil {
		c, err = m.Ensure(scope, w.Title)
		if err != nil {
			return err
		}
		if err = m.ImportWork(c, w.WorkID); err != nil {
			return err
		}
	} else if c.Archived {
		return fmt.Errorf("该工作所属会话已归档")
	}
	if err = m.Bind(scope, c.ID, workID, true); err != nil {
		return err
	}
	if !c.Active {
		if _, err = m.Switch(scope, c.ID); err != nil {
			return err
		}
	}
	r.store.Publish("work_item_updated", workID)
	return nil
}

// 只共享同一话题的工作归属。追加、停止、审批和执行权限仍核对真人身份。
func (r *Router) scopedWork(msg im.IncomingMessage, w *store.WorkItem) bool {
	if w == nil || w.Status == "closed" || w.BotID != msg.BotID || w.SourceChatID != msg.ChatID || msg.SenderOpenID == "" || (sessionThread(msg) == "" && w.RequesterOpenID != msg.SenderOpenID) {
		return false
	}
	if msg.ChatType == "p2p" {
		return w.VisibilityScope == "owner_only"
	}
	if w.VisibilityScope != "work_internal" {
		return false
	}
	if thread := sessionThread(msg); thread != "" {
		return w.SourceThreadKey == thread
	}
	return r.store.IsMainChatWork(w.WorkID)
}

// matchWork 移植并精简自 cc-connect (commit 1d319c8, core/engine.go matchSession)，MIT License。
// 按序号（1-based，对应 /list 输出）、完整工作编号、唯一编号前缀、唯一标题匹配当前范围事项；
// 移除上游自定义别名、本地前缀兼容与摘要子串模糊包含，多条命中返回 ambiguous 由上层提示指定编号。
func matchWork(items []store.WorkItem, query string) (matched *store.WorkItem, ambiguous bool) {
	if len(items) == 0 || query == "" {
		return nil, false
	}
	// 1. 按列表序号选择 (1-based, matching /list output)
	if idx, err := strconv.Atoi(query); err == nil && idx >= 1 && idx <= len(items) {
		return &items[idx-1], false
	}
	// 2. 精确匹配事项编号
	for i := range items {
		if items[i].WorkID == query {
			return &items[i], false
		}
	}
	// 3. 匹配唯一编号前缀
	var found *store.WorkItem
	for i := range items {
		if strings.HasPrefix(items[i].WorkID, query) {
			if found != nil {
				return nil, true
			}
			found = &items[i]
		}
	}
	if found != nil {
		return found, false
	}
	// 4. 按完整标题匹配，忽略大小写和多余空格
	normQuery := strings.Join(strings.Fields(query), " ")
	for i := range items {
		title := strings.Join(strings.Fields(items[i].Title), " ")
		if title != "" && strings.EqualFold(title, normQuery) {
			if found != nil {
				return nil, true
			}
			found = &items[i]
		}
	}
	return found, false
}

func (r *Router) sessionCommand(bot config.BotConfig, msg im.IncomingMessage, action, id string) string {
	if msg.ChatID == "" || msg.SenderOpenID == "" || im.IsBotSender(msg.SenderType, msg.SenderOpenID) {
		return "仅限任务发起人本人查看或切换会话事项。"
	}
	msg.BotID = bot.BotID
	dm := msg.ChatType == "p2p"
	thread := sessionThread(msg)
	switch action {
	case "switch":
		query := strings.TrimSpace(id)
		items, _ := r.store.SessionWorks(bot.BotID, msg.ChatID, thread, msg.SenderOpenID, dm, 6)
		item, ambiguous := matchWork(items, query)
		if ambiguous {
			return "匹配到多个事项，请指定完整事项编号（如 W-...）。"
		}
		// 有效完整编号超过前 6 项列表时，回退精确查找并执行同等范围与权限校验。
		if item == nil && strings.HasPrefix(query, "W-") {
			item, _ = r.store.GetWorkItem(query)
		}
		if item == nil || !r.scopedWork(msg, item) || r.FocusWork(bot.BotID, item.WorkID, msg.SenderOpenID) != nil {
			return "请在原对话中选择自己可继续的事项。"
		}
		return fmt.Sprintf("已切回 `%s`（%s），可直接继续提问。", item.WorkID, truncateRunes(strings.Join(strings.Fields(item.Title), " "), 20))
	case "list":
		items, _ := r.store.SessionWorks(bot.BotID, msg.ChatID, thread, msg.SenderOpenID, dm, 6)
		if len(items) == 0 {
			return "当前范围内没有可续接的事项。"
		}
		currentID := ""
		if cur := r.sessionWork(bot, msg); cur != nil {
			currentID = cur.WorkID
		}
		var b strings.Builder
		b.WriteString("使用 /switch 加序号、事项编号或唯一标题可切回以下工作")
		for i, item := range items {
			mark := ""
			if item.WorkID == currentID {
				mark = " [当前]"
			}
			fmt.Fprintf(&b, "\n%d. `%s` %s%s", i+1, item.WorkID, truncateRunes(strings.Join(strings.Fields(item.Title), " "), 24), mark)
		}
		return b.String()
	default:
		return "不支持的会话指令。"
	}
}

// 只覆盖本会话指定权限的执行模型。主模型、其他会话和机器人配置不变。
func (r *Router) withModels(bot config.BotConfig, sc session.Scope, id string) config.BotConfig {
	if sc.Actor == "" || sc.Actor != bot.OwnerOpenID || !strings.HasSuffix(sc.Source, ":p2p") {
		return bot
	}
	overrides, err := r.store.Sessions.Models(sc, id)
	if err != nil {
		return bot
	}
	if x, ok := overrides["read"]; ok {
		if bot.ReadAgent != x.Engine {
			bot.ReadEffort, bot.ReadFast = "", false
		}
		bot.ReadAgent, bot.ReadModel = x.Engine, x.Model
	}
	if x, ok := overrides["write"]; ok {
		if bot.WriteAgent != x.Engine {
			bot.WriteEffort, bot.WriteFast = "", false
		}
		bot.WriteAgent, bot.WriteModel = x.Engine, x.Model
	}
	return bot
}

var modelName = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_./:-]{0,127}$`)

func (r *Router) modelCommand(bot config.BotConfig, msg im.IncomingMessage, arg string) string {
	if msg.ChatType != "p2p" || msg.SenderOpenID == "" || msg.SenderOpenID != bot.OwnerOpenID {
		return "仅主人私聊可设置会话模型。"
	}
	const usage = "使用 /model 查看，/model read 或 write 后接模型名（可用 引擎:模型名），/model reset read 或 write 恢复默认。"
	sc := botScope(bot, msg)
	m := r.store.Sessions
	c, err := m.Ensure(sc, "模型设置")
	if err != nil {
		return "未能定位当前会话。"
	}
	a := strings.Fields(arg)
	if len(a) > 0 {
		if len(a) != 2 {
			return usage
		}
		lane := a[0]
		var x session.ModelChoice
		if lane == "reset" {
			lane = a[1]
		} else {
			x.Engine = bot.ReadAgent
			if lane == "write" {
				x.Engine = bot.WriteAgent
			}
			x.Model = a[1]
			if pre, name, ok := strings.Cut(a[1], ":"); ok {
				x.Engine = config.NormalizeEngine(pre, "invalid")
				x.Model = name
			}
			if !modelName.MatchString(x.Model) || x.Engine == "invalid" {
				return usage
			}
		}
		if lane != "read" && lane != "write" {
			return usage
		}
		if err = m.SetModel(sc, c.ID, lane, x); err != nil {
			return "模型设置未保存。"
		}
	}
	b := r.withModels(bot, sc, c.ID)
	status := fmt.Sprintf("当前会话 %s\n主模型 %s / %s\n只读 %s / %s\n写入 %s / %s", c.ID, b.RouterAgent, b.RouterModel, b.ReadAgent, b.ReadModel, b.WriteAgent, b.WriteModel)
	if c.WorkID != "" {
		if w, e := r.store.GetWorkItem(c.WorkID); e == nil && r.scopedWork(msg, w) && w.RawContext["session_override"] != nil {
			eng, model, _, _ := resolveSessionModel(b, w.Access, w.RawContext)
			status += fmt.Sprintf("\n事项 %s 单独设置 · %s / %s", c.WorkID, eng, model)
		}
	}
	return status + "\n设置从下一轮生效，权限不变。"
}

func (r *Router) background(bot config.BotConfig, msg im.IncomingMessage, work string) string {
	sc := botScope(bot, msg)
	items, err := r.store.Background(sc, msg.SenderOpenID, work)
	if err != nil {
		return "暂时无法查看后台任务。"
	}
	if len(items) == 0 {
		return "当前范围内没有匹配的任务。"
	}
	var lines []string
	seen := map[string]bool{}
	for _, x := range items {
		if x.Approval == "" && seen[x.WorkID] {
			continue
		}
		seen[x.WorkID] = true
		position := "后台"
		if x.Active {
			position = "前台"
		}
		label := map[string]string{"pending_approval": "待审批", "running": "执行中", "done": "已完成", "cancelled": "已停止", "failed": "异常", "taken_over": "人工接管"}[x.Status]
		if label == "" {
			label = x.Status
		}
		row := fmt.Sprintf("#%d · %s · %s · %s\n%s", x.Number, position, label, x.WorkID, truncateRunes(x.Title, 60))
		if x.Approval != "" {
			row += "\n审批单 " + x.Approval + "，仅主人可在原审批卡或审批中心处理。"
		}
		if work != "" && x.Summary != "" {
			row += "\n" + r.RedactReviewText(truncateRunes(x.Summary, 300))
		}
		lines = append(lines, row)
	}
	return strings.Join(lines, "\n\n") + "\n\n/bg show W-编号 查看，/fg #会话号 切回，/bg stop W-编号 停止。/bg history 浏览历史。"
}
