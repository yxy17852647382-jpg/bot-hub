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

type personalPolicy struct {
	bot         config.BotConfig
	mode        string
	allowCasual bool
}

// 群聊和私聊共用同一套匹配顺序。具体会话优先于联系人规则和平台默认值。
func (m *Manager) policyFor(pc store.PersonalCustodyConfig, rules []store.PersonalCustodyRule, platform, chat, kind, sender string) personalPolicy {
	id, mode, casual := pc.DefaultBotID, pc.DefaultDMMode, pc.DMAllowCasual
	if kind != "p2p" {
		mode, casual = pc.DefaultGroupMode, pc.GroupAllowCasual
	}
	var match *store.PersonalCustodyRule
	for i := range rules {
		r := &rules[i]
		if r.ChatID == chat {
			match = r
			break
		}
		if kind == "p2p" && r.ChatType == "p2p" && sender != "" && r.TargetOpenID == sender {
			match = r
		}
	}
	if match != nil {
		if match.Mode != "" {
			mode = match.Mode
		}
		if match.BotID != "" {
			id = match.BotID
		}
		casual = match.AllowCasual
	}
	bot, _ := m.resolvePlatformBot(platform, id)
	return personalPolicy{bot: bot, mode: mode, allowCasual: casual}
}

// 只信任平台返回的账号提及和本人提及索引，消息正文不授予执行权限。
func groupSilence(msg im.IncomingMessage, direct, atAll, ignoreAll bool, ownerIDs ...string) string {
	if msg.ChatType == "p2p" || im.MentionsID(msg.Mentions, ownerIDs...) {
		return ""
	}
	for _, mt := range msg.Mentions {
		if mt.OpenID == "all" || mt.Key == "@_all" {
			atAll = true
		}
	}
	if atAll && ignoreAll {
		return im.RuleSilence("忽略 @所有人", "未单独点名本人")
	}
	if direct && !atAll {
		return ""
	}
	if len(msg.Mentions) > 0 && !atAll {
		return im.RuleSilence("群聊未点名本人", "消息提及了其他成员，仅记录到对话审查")
	}
	return im.RuleSilence("群聊未点名本人", "普通群消息仅记录到对话审查")
}

func (m *Manager) receivePersonal(pc store.PersonalCustodyConfig, rules []store.PersonalCustodyRule, msg im.IncomingMessage, silence string) (personalPolicy, bool, error) {
	chat, mid := msg.ChatID, msg.MessageID
	if msg.Platform == im.PlatformDingTalk {
		chat = "dt:" + chat
		mid = "dt:" + mid
	}
	if m.store.IsPersonalMessageSeen(mid) {
		return personalPolicy{}, false, nil
	}
	p := m.policyFor(pc, rules, msg.Platform, chat, msg.ChatType, msg.SenderOpenID)
	if msg.SenderOpenID != "" && (msg.SenderOpenID == p.bot.BotOpenID || msg.SenderOpenID == p.bot.AppID) {
		return p, false, nil
	}
	if _, _, err := m.router.Receive(msg, p.bot, "personal"); err != nil {
		return p, false, err
	}
	var note string
	switch {
	case strings.EqualFold(msg.SenderType, "system"):
		note = im.RuleSilence("系统通知", "当前消息无需回复")
	case silence != "":
		note = silence
	case strings.TrimSpace(msg.Text) == "":
		note = im.RuleSilence("消息内容检查", "消息没有可处理的正文或附件")
	case msg.ChatType != "p2p" && m.shouldYieldToBot(msg.Platform, msg.ChatID, msg.MessageID, msg.Mentions):
		note = im.RuleSilence("机器人优先", "消息已交由群内机器人处理，个人托管不重复回复")
	case p.mode == "" || p.mode == "ignore":
		note = im.RuleSilence("不处理", "当前会话不参与个人托管")
	case !pc.Enabled || !m.cfg.Policy.Enabled || (msg.ChatType == "p2p" && !pc.DMEnabled) || (msg.ChatType != "p2p" && !pc.GroupAtEnabled):
		note = im.RuleSilence("托管开关", "当前会话未开启托管或已暂停处理")
	case p.bot.BotID == "" || !p.bot.IsEnabled():
		note = im.RuleSilence("机器人可用性", "没有已启用的托管机器人")
	default:
		return p, true, nil
	}
	return p, false, m.store.FinishPersonalReceipt(p.bot.BotID, chat, msg.ChatType, []string{mid}, "silent", note)
}

type personalPlan struct {
	ThreadID      string `json:",omitempty"`
	RecipientName string `json:",omitempty"`
	OwnerName     string `json:",omitempty"`
	SenderIsBot   bool
	Owner         string
	AllowCasual   bool
	Attachments   []im.Attachment
	Decision      executor.RouteDecision
	Workspace     string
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

// 私聊按对话匹配。群里仅把明确回复原消息的本人发言视为已经答复。
func ownerReply(chatType, trigger, root, parent string) bool {
	if chatType == "p2p" {
		return true
	}
	if parent != "" {
		return parent == trigger
	}
	return root != "" && root == trigger
}

func filterFeishuHistory(history []feishu.UserSearchMessage, latest feishu.UserSearchMessage, owner string) []feishu.UserSearchMessage {
	key := topic(latest.ChatType, latest.SenderOpenID, latest.RootID, latest.ParentID)
	out := history[:0]
	for _, h := range history {
		if h.ParentID == latest.MessageID || inTopic(key, h.SenderOpenID, owner, h.MessageID, h.RootID, h.ParentID) {
			out = append(out, h)
		}
	}
	return out
}

func (m *Manager) ownerMessage(chat, chatType, root, parent string, ms int64) {
	if chatType == "p2p" {
		m.store.ClosePersonalBefore(chat, "", ms, true)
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

// 飞书旧版消息有时只有用户编号。只在托管开启时校对最近记录，查看审查页无需访问外部接口。
func (m *Manager) syncSenderNames(ctx context.Context) {
	if !m.store.GetPersonalConfig().Enabled {
		return
	}
	snap := m.oauth.TokenSnapshot()
	if snap == nil || snap.OpenID == "" || snap.ExpiresAt < time.Now().Unix() {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	drafts, _ := m.store.ListPersonalDrafts("", 40)
	seen := map[string]bool{}
	for _, d := range drafts {
		if d.SourceMS <= 0 || strings.HasPrefix(d.ChatID, "dt:") || (d.SenderName != "" && d.SenderName != d.SenderOpenID) || seen[d.SenderOpenID] {
			continue
		}
		var p personalPlan
		if json.Unmarshal([]byte(d.PlanJSON), &p) != nil || p.Owner != snap.OpenID {
			continue
		}
		seen[d.SenderOpenID] = true
		name := m.oauth.MessageSender(ctx, snap.AccessToken, snap.Brand, d.ChatID, d.TriggerMessageID, d.SenderOpenID)
		m.store.FillPersonalSender(d, name)
	}
}

func (m *Manager) startWorkers(ctx context.Context) {
	if err := m.store.RecoverPersonal(); err != nil {
		log.Printf("恢复托管队列失败：%v", err)
		return
	}
	go m.syncSenderNames(ctx)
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
					} else {
						log.Printf("个人托管草稿 %s 自动处理未完成：%v", d.DraftID, err)
						_ = m.store.UpdatePersonalDraftStatus(d.DraftID, "pending", "", "", err.Error())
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
	policy := m.policyFor(pc, rules, platform, d.ChatID, d.ChatType, d.SenderOpenID)
	if policy.bot.BotID != d.BotID || (policy.mode != d.Mode && !(policy.mode == "auto_reply" && d.Mode == "approval")) || policy.mode == "ignore" || (p.Workspace != "" && p.Workspace != bot.WorkspaceRoot) {
		return bot, fmt.Errorf("托管规则或工作区已变化")
	}
	if d.ChatType != "p2p" && m.shouldYieldToBot(platform, strings.TrimPrefix(d.ChatID, "dt:"), d.TriggerMessageID, nil) {
		return bot, fmt.Errorf("机器人已受理")
	}
	return bot, nil
}

// 下发操作和投递前核对本人身份及新消息，不能从排队时的上下文推断仍然有效。
func (m *Manager) fresh(ctx context.Context, d *store.PersonalDraft, owner, thread string) error {
	if owner == "" || d.SenderOpenID == "" || owner == d.SenderOpenID {
		return fmt.Errorf("无法核对消息身份")
	}
	// 两端返回顺序可能不同，用原请求后的第一条相关消息判断结束原因。
	var nextMS int64
	var byOwner bool
	observe := func(sender, mid, root, parent string, ms int64) {
		if ms <= d.SourceMS || (nextMS > 0 && ms >= nextMS) {
			return
		}
		if sender == owner {
			if !ownerReply(d.ChatType, d.TriggerMessageID, root, parent) {
				return
			}
		} else if sender != d.SenderOpenID || (parent != d.TriggerMessageID && !inTopic(d.TopicKey, sender, owner, mid, root, parent)) {
			return
		}
		nextMS, byOwner = ms, sender == owner
	}
	if strings.HasPrefix(d.ChatID, "dt:") {
		st := m.DingTalkAccountStatus(ctx)
		if !st.LoggedIn || st.UserID != owner {
			return fmt.Errorf("钉钉账号已变化")
		}
		bin := dingtalk.DetectDWSBinary(m.cfg)
		dtOwnerOpenID := dingtalk.QueryDWSSelfOpenID(ctx, bin, st.CorpID, st.UserID)
		if isDingTalkOwnerSender(d.SenderOpenID, owner, dtOwnerOpenID) {
			return fmt.Errorf("无法核对消息身份")
		}
		if d.Status == "pending" || d.Status == "writing" {
			openID, err := dingtalk.DWSOwnerID(ctx, bin, st)
			if err != nil {
				return err
			}
			history, err := dingtalk.DWSConversation(ctx, bin, strings.TrimPrefix(d.ChatID, "dt:"), d.SenderOpenID, d.ChatType == "p2p", thread)
			if err != nil {
				return fmt.Errorf("未能核对钉钉原会话")
			}
			found := false
			for _, h := range history {
				if h.SenderID == openID || isDingTalkOwnerSender(h.SenderID, owner, dtOwnerOpenID) {
					h.SenderID = owner
				}
				if h.MessageID == d.TriggerMessageID {
					found = true
				}
				observe(h.SenderID, h.MessageID, h.RootID, h.ParentID, h.CreateMs)
			}
			if !found && nextMS == 0 {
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
		history, err := m.oauth.ListConversationAsUser(ctx, tok, brand, d.ChatID, thread, 30, 0)
		if err != nil {
			return fmt.Errorf("未能核对原会话")
		}
		found := false
		for _, h := range history {
			if h.MessageID == d.TriggerMessageID {
				found = true
			}
			observe(h.SenderOpenID, h.MessageID, h.RootID, h.ParentID, h.CreateTimeMs)
		}
		if !found && nextMS == 0 && !m.oauth.MessageAvailable(ctx, tok, brand, d.ChatID, d.TriggerMessageID) {
			return fmt.Errorf("无法确认原消息仍有效")
		}
	}
	if nextMS > 0 {
		m.store.ClosePersonalBefore(d.ChatID, d.TopicKey, nextMS, byOwner)
		return fmt.Errorf("原会话已有后续消息")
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
	ownerName := strings.TrimSpace(p.OwnerName)
	if ownerName == "" {
		ownerName = strings.TrimSpace(bot.OwnerName)
	}
	in := executor.ClassifyInput{Personal: true, AllowCasual: p.AllowCasual, ChatID: d.ChatID, ChatName: d.ChatName,
		OwnerName: ownerName, IsMentioned: d.ChatType != "p2p",
		SenderIsBot: p.SenderIsBot, SenderID: d.SenderOpenID,
		SenderName: d.SenderName, IsP2P: d.ChatType == "p2p", Text: d.TriggerText, RecentContext: d.ContextPreview, Attachments: p.Attachments}
	if d.RouteKind == "" {
		in.RecipientName = p.RecipientName
		p.Decision = m.router.RouteTurn(ctx, bot, in)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if p.Decision.Route == "" {
			d.AnalysisSummary = p.Decision.Reason
			if p.Decision.Outcome == "failed" {
				d.ErrorText = p.Decision.Reason
				return m.store.AdvancePersonal(d, "failed")
			}
			d.RouteKind = p.Decision.SilentIntent
			return m.store.AdvancePersonal(d, "silent")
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
	if err = m.fresh(ctx, d, p.Owner, p.ThreadID); err != nil {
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
	d.DraftText, d.AnalysisSummary, err = m.router.ExecutePersonal(ctx, bot, in, dec, d.WriteID, func(engine, modelLabel string) error {
		freshBot, e := m.currentBot(d, p)
		if e != nil {
			return e
		}
		if dec.Route == "write" {
			if !freshBot.EnableWrite {
				return fmt.Errorf("写入权限已停用")
			}
			if err := m.fresh(ctx, d, p.Owner, p.ThreadID); err != nil {
				return err
			}
		} else if !freshBot.EnableRead {
			return fmt.Errorf("读取权限已停用")
		}
		return m.store.StartPersonalWork(d, engine, modelLabel)
	})
	if d.WriteID != "" {
		result := d.DraftText
		if err != nil {
			result = err.Error()
		}
		_ = m.store.UpdateApprovalResult(d.WriteID, d.WorkID, result)
	}
	if err != nil {
		return err
	}
	if _, err = m.currentBot(d, p); err != nil {
		return err
	}
	if err = m.fresh(ctx, d, p.Owner, p.ThreadID); err != nil {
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
