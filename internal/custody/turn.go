package custody

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/agent-bridge/bot-hub/internal/config"
	"github.com/agent-bridge/bot-hub/internal/dingtalk"
	"github.com/agent-bridge/bot-hub/internal/executor"
	"github.com/agent-bridge/bot-hub/internal/feishu"
	"github.com/agent-bridge/bot-hub/internal/im"
	"github.com/agent-bridge/bot-hub/internal/store"
)

type personalPlan struct {
	Owner       string
	AllowCasual bool
	Attachments []im.Attachment
	Decision    executor.RouteDecision
	Workspace   string
}

func topic(chatType, sender, root, parent string) string {
	if chatType == "p2p" {
		return ""
	}
	if root == "" {
		root = parent
	}
	if root == "" {
		return "sender:" + sender
	}
	return "thread:" + root + "|" + sender
}

func inTopic(key, sender, owner, mid, root, parent string) bool {
	if key == "" {
		return true
	}
	if strings.HasPrefix(key, "sender:") {
		return key == "sender:"+sender && root == "" && parent == ""
	}
	thread, from, _ := strings.Cut(strings.TrimPrefix(key, "thread:"), "|")
	return (sender == owner || sender == from) && (mid == thread || root == thread || parent == thread)
}

func filterFeishuHistory(history []feishu.UserSearchMessage, latest feishu.UserSearchMessage, owner string) []feishu.UserSearchMessage {
	key := topic(latest.ChatType, latest.SenderOpenID, latest.RootID, latest.ParentID)
	out := history[:0]
	for _, h := range history {
		if inTopic(key, h.SenderOpenID, owner, h.MessageID, h.RootID, h.ParentID) {
			out = append(out, h)
		}
	}
	return out
}

func (m *Manager) ownerMessage(chat, chatType, root, parent string, ms int64) {
	if chatType == "p2p" {
		m.store.OwnerReplied(chat, "", ms)
		return
	}
	if root == "" && parent == "" {
		return
	}
	m.store.OwnerRepliedToMessage(chat, root, parent, ms)
}

func (m *Manager) reconcileDrafts(ctx context.Context, tok, brand, owner string) {
	if owner == "" {
		return
	}
	pending, err := m.store.ListPersonalDrafts("pending", 80)
	if err != nil {
		return
	}
	checked := map[string]bool{}
	for _, d := range pending {
		if checked[d.ChatID] || strings.HasPrefix(d.ChatID, "dt:") {
			continue
		}
		checked[d.ChatID] = true
		history, err := m.oauth.ListChatMessagesAsUser(ctx, tok, brand, d.ChatID, 15)
		if err != nil {
			continue
		}
		for i := len(history) - 1; i >= 0; i-- {
			h := history[i]
			if h.SenderOpenID == owner {
				m.ownerMessage(d.ChatID, d.ChatType, h.RootID, h.ParentID, h.CreateTimeMs)
				if d.ChatType == "p2p" {
					break
				}
			}
		}
	}
}

func (m *Manager) enqueue(d store.PersonalDraft, ids []string, p personalPlan) (bool, error) {
	if d.SourceMS <= 0 {
		d.SourceMS = time.Now().UnixMilli()
	}
	data, err := json.Marshal(p)
	if err != nil {
		return false, err
	}
	d.PlanJSON = string(data)
	added, err := m.store.EnqueuePersonal(d, ids)
	if added {
		m.WakePersonal()
	}
	return added, err
}

func (m *Manager) WakePersonal() {
	select {
	case m.wake <- struct{}{}:
	default:
	}
}

func (m *Manager) startWorkers(ctx context.Context) {
	if err := m.store.RecoverPersonal(); err != nil {
		log.Printf("恢复托管队列失败：%v", err)
		return
	}
	for range 2 {
		go func() {
			tick := time.NewTicker(15 * time.Second)
			defer tick.Stop()
			for ctx.Err() == nil {
				d, err := m.store.NextPersonal()
				if err != nil {
					log.Printf("领取托管任务失败：%v", err)
				}
				if d == nil {
					select {
					case <-ctx.Done():
						return
					case <-m.wake:
					case <-tick.C:
						_ = m.store.ResumePersonalWrites()
					}
					continue
				}
				if err = m.process(ctx, d); err != nil && ctx.Err() == nil {
					d.ErrorText = err.Error()
					if d.Status != "pending" {
						_ = m.store.AdvancePersonal(d, "failed")
					}
				}
			}
		}()
	}
}

func (m *Manager) currentBot(d *store.PersonalDraft, p personalPlan) (config.BotConfig, error) {
	platform := im.PlatformFeishu
	if strings.HasPrefix(d.ChatID, "dt:") {
		platform = im.PlatformDingTalk
	}
	bot, ok := m.cfg.BotByID(d.BotID)
	pc := m.store.GetPersonalConfigFor(platform)
	if !m.cfg.Policy.Enabled || !pc.Enabled || !ok || !bot.IsEnabled() || im.NormalizePlatform(bot.Platform) != platform || (d.ChatType == "p2p" && !pc.DMEnabled) || (d.ChatType != "p2p" && !pc.GroupAtEnabled) {
		return bot, fmt.Errorf("托管或机器人已停用")
	}
	rules, err := m.store.ListPersonalRulesFor(platform)
	if err != nil {
		return bot, err
	}
	mode, id := pc.DefaultDMMode, pc.DefaultBotID
	if d.ChatType != "p2p" {
		mode = pc.DefaultGroupMode
	}
	for _, rule := range rules {
		if rule.ChatID == d.ChatID || (d.ChatType == "p2p" && rule.TargetOpenID != "" && rule.TargetOpenID == d.SenderOpenID) {
			if rule.Mode != "" {
				mode = rule.Mode
			}
			if rule.BotID != "" {
				id = rule.BotID
			}
			if rule.ChatID == d.ChatID {
				break
			}
		}
	}
	target, ok := m.resolvePlatformBot(platform, id)
	if !ok || target.BotID != d.BotID || (mode != d.Mode && !(mode == "auto_reply" && d.Mode == "approval")) || mode == "ignore" || (p.Workspace != "" && p.Workspace != bot.WorkspaceRoot) {
		return bot, fmt.Errorf("托管规则或工作区已变化")
	}
	if d.ChatType != "p2p" && m.shouldYieldToBot(platform, strings.TrimPrefix(d.ChatID, "dt:"), d.TriggerMessageID, d.TriggerText, nil) {
		return bot, fmt.Errorf("机器人已受理")
	}
	return bot, nil
}

// 下发操作和投递前核对本人身份及新消息，不能从排队时的上下文推断仍然有效。
func (m *Manager) fresh(ctx context.Context, d *store.PersonalDraft, owner string) error {
	if owner == "" || d.SenderOpenID == "" || owner == d.SenderOpenID {
		return fmt.Errorf("无法核对消息身份")
	}
	if strings.HasPrefix(d.ChatID, "dt:") {
		if st := m.DingTalkAccountStatus(ctx); !st.LoggedIn || st.UserID != owner {
			return fmt.Errorf("钉钉账号已变化")
		}
		if d.Status == "pending" || d.Status == "writing" {
			history, err := dingtalk.DWSRecent(ctx, dingtalk.DetectDWSBinary(m.cfg), strings.TrimPrefix(d.ChatID, "dt:"), d.SenderOpenID, d.ChatType == "p2p")
			if err != nil {
				return fmt.Errorf("未能核对钉钉原会话")
			}
			found := false
			for _, h := range history {
				if h.MessageID == d.TriggerMessageID {
					found = true
				}
				if h.CreateMs > d.SourceMS && (h.SenderID == owner || h.SenderID == d.SenderOpenID) && (h.ParentID == d.TriggerMessageID || inTopic(d.TopicKey, h.SenderID, owner, h.MessageID, h.RootID, h.ParentID)) {
					m.store.OwnerReplied(d.ChatID, d.TopicKey, h.CreateMs)
					return fmt.Errorf("原会话已有后续消息")
				}
			}
			if !found {
				return fmt.Errorf("未在钉钉近期消息中确认原消息，已停止操作")
			}
		}
	} else {
		bot, ok := m.oauthBot()
		if !ok {
			return fmt.Errorf("飞书账号未绑定")
		}
		tok, brand, err := m.oauth.ValidAccessToken(ctx, bot.AppID, bot.AppSecret)
		if err != nil {
			return fmt.Errorf("飞书授权不可用")
		}
		if snap := m.oauth.TokenSnapshot(); snap == nil || snap.OpenID != owner {
			return fmt.Errorf("飞书账号已变化")
		}
		history, err := m.oauth.ListChatMessagesAsUser(ctx, tok, brand, d.ChatID, 30)
		if err != nil {
			return fmt.Errorf("未能核对原会话")
		}
		found := false
		for _, h := range history {
			if h.MessageID == d.TriggerMessageID {
				found = true
			}
			if h.CreateTimeMs <= d.SourceMS || (h.ParentID != d.TriggerMessageID && h.RootID != d.TriggerMessageID && !inTopic(d.TopicKey, h.SenderOpenID, owner, h.MessageID, h.RootID, h.ParentID)) {
				continue
			}
			if h.SenderOpenID == owner || h.SenderOpenID == d.SenderOpenID {
				m.store.OwnerReplied(d.ChatID, d.TopicKey, h.CreateTimeMs)
				return fmt.Errorf("原会话已有后续消息")
			}
		}
		if !found && !m.oauth.MessageAvailable(ctx, tok, brand, d.ChatID, d.TriggerMessageID) {
			return fmt.Errorf("无法确认原消息仍有效")
		}
	}
	current, err := m.store.GetPersonalDraft(d.DraftID)
	if err != nil || current == nil || current.Status != d.Status {
		return fmt.Errorf("原请求已失效")
	}
	return nil
}

func (m *Manager) followup(d *store.PersonalDraft) (string, error) {
	if d.TodoID != "" {
		return d.TodoID, nil
	}
	t, err := m.store.CreateTodo(store.Todo{BotID: d.BotID, Title: d.TopicTitle,
		Note:         fmt.Sprintf("来自个人托管 · %s（%s）\n%s\n%s", d.SenderName, d.ChatName, d.TriggerText, d.DraftText),
		SourceChatID: d.ChatID, SourceChatName: d.ChatName, SourceChatType: d.ChatType, TriggerMessageID: d.TriggerMessageID})
	return t.TodoID, err
}

func (m *Manager) process(ctx context.Context, d *store.PersonalDraft) error {
	var p personalPlan
	if err := json.Unmarshal([]byte(d.PlanJSON), &p); err != nil {
		return err
	}
	bot, err := m.currentBot(d, p)
	if err != nil {
		return err
	}
	in := executor.ClassifyInput{Personal: true, AllowCasual: p.AllowCasual, ChatID: d.ChatID, ChatName: d.ChatName,
		SenderName: d.SenderName, IsP2P: d.ChatType == "p2p", Text: d.TriggerText, RecentContext: d.ContextPreview, Attachments: p.Attachments}
	if d.RouteKind == "" {
		p.Decision = m.router.RouteTurn(ctx, bot, in)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if p.Decision.Route == "" {
			return m.store.AdvancePersonal(d, "ignored")
		}
		p.Workspace = bot.WorkspaceRoot
		data, err := json.Marshal(p)
		if err != nil {
			return err
		}
		d.PlanJSON = string(data)
		d.RouteKind = p.Decision.Route
		d.TopicTitle = p.Decision.Title
		if d.TopicTitle == "" {
			d.TopicTitle = truncateRunesCustody(d.TriggerText, 60)
		}
	}
	dec := p.Decision
	if d.RouteKind != dec.Route || !dec.Personal {
		return fmt.Errorf("托管计划不匹配")
	}
	if err = m.fresh(ctx, d, p.Owner); err != nil {
		return err
	}
	if d.Mode == "todo" || d.Mode == "draft_todo" {
		d.TodoID, err = m.followup(d)
		if err != nil {
			return err
		}
		if d.Mode == "todo" {
			return m.store.AdvancePersonal(d, "todo")
		}
	}
	if d.IsExternal && dec.Route != "casual" {
		dec.Blocked = "这条消息来自外部会话，未访问内部工作资源。"
	}
	if dec.Route == "write" && dec.Blocked == "" && d.WriteID == "" {
		return m.requestWrite(ctx, d, bot, dec.Target)
	}
	status := "working"
	if d.WriteID != "" {
		a, err := m.store.GetApproval(d.WriteID)
		if err != nil || a == nil || a.Status != "approved" || a.ActionType != "personal_write" || a.BotID != bot.BotID || a.TriggerMessageID != d.TriggerMessageID || a.ChatID != d.ChatID || a.RequesterOpenID != d.SenderOpenID || dec.Route != "write" || a.Payload["target"] != dec.Target {
			return fmt.Errorf("写入审批与当前请求不符")
		}
		status = "writing"
	}
	if status == "writing" && dec.Blocked != "" {
		return fmt.Errorf("写入条件已改变")
	}
	if err = m.store.AdvancePersonal(d, status); err != nil {
		return err
	}
	d.DraftText, d.AnalysisSummary, err = m.router.ExecutePersonal(ctx, bot, in, dec, d.WriteID, func() error {
		freshBot, e := m.currentBot(d, p)
		if e != nil {
			return e
		}
		if !freshBot.EnableWrite {
			return fmt.Errorf("写入权限已停用")
		}
		return m.fresh(ctx, d, p.Owner)
	})
	if d.WriteID != "" {
		result := d.DraftText
		if err != nil {
			result = err.Error()
		}
		_ = m.store.UpdateApprovalResult(d.WriteID, "", result)
	}
	if err != nil {
		return err
	}
	if _, err = m.currentBot(d, p); err != nil {
		return err
	}
	if err = m.fresh(ctx, d, p.Owner); err != nil {
		return err
	}
	if d.TodoID != "" {
		note := d.TriggerText + "\n\n" + d.DraftText
		_ = m.store.UpdateTodo(d.TodoID, nil, &note, nil, nil, nil)
	}
	auto := d.Mode == "auto_reply" && !d.IsExternal && dec.Route == "casual" && !dec.Clarify && dec.Blocked == ""
	if d.Mode == "auto_reply" && !auto {
		d.Mode = "approval"
	}
	if err = m.store.AdvancePersonal(d, "pending"); err != nil {
		return err
	}
	if auto {
		return m.SendApprovedDraft(ctx, d.DraftID, "")
	}
	if c := m.router.BotClient(bot.BotID); c != nil && bot.OwnerOpenID != "" {
		card := m.router.DraftCard(d, "pending")
		_, err = c.SendCard(ctx, "open_id", bot.OwnerOpenID, card)
		if err != nil {
			log.Printf("托管草稿 %s 通知未送达，请在控制台查看", d.DraftID)
		}
	}
	return nil
}

func (m *Manager) requestWrite(ctx context.Context, d *store.PersonalDraft, bot config.BotConfig, target string) error {
	ttl := bot.ActionTTLSeconds
	if ttl <= 0 {
		ttl = m.cfg.Policy.ApprovalTTLSeconds
	}
	if ttl <= 0 {
		ttl = 1800
	}
	appr, err := m.store.RequestPersonalWrite(d, store.Approval{
		BotID: bot.BotID, ActionType: "personal_write", Access: "write", Summary: d.TopicTitle,
		RequesterOpenID: d.SenderOpenID, RequesterName: d.SenderName, ChatID: d.ChatID, ChatName: d.ChatName,
		TriggerMessageID: d.TriggerMessageID, RiskReason: "同意后仅执行指定操作，结果先交给你确认。操作范围：" + target,
		Payload:   map[string]any{"clean_text": d.TriggerText, "target": target, "draft_id": d.DraftID},
		ExpiresAt: float64(time.Now().Unix() + int64(ttl)),
	})
	if err != nil {
		return err
	}
	if c := m.router.BotClient(bot.BotID); c != nil && bot.OwnerOpenID != "" {
		card := feishu.BuildApprovalCard(appr.ActionID, appr.ActionType, d.SenderName, d.ChatName, d.TopicTitle, d.TriggerText+"\n\n"+appr.RiskReason, "pending")
		if mid, err := c.SendCard(ctx, "open_id", bot.OwnerOpenID, card); err == nil {
			_ = m.store.UpdateApprovalCard(appr.ActionID, mid)
		}
	}
	return nil
}
