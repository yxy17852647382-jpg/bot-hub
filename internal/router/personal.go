package router

import (
	"context"
	"fmt"
	"strings"

	"github.com/agent-bridge/bot-hub/internal/agent"
	"github.com/agent-bridge/bot-hub/internal/config"
	"github.com/agent-bridge/bot-hub/internal/feishu"
	"github.com/agent-bridge/bot-hub/internal/im"
	"github.com/agent-bridge/bot-hub/internal/session"
	"github.com/agent-bridge/bot-hub/internal/store"
)

// 托管复用执行器和并发限制，交付只返回给托管管理器。
func (r *Router) ExecutePersonal(ctx context.Context, bot config.BotConfig, in agent.Input, dec agent.Decision, approvalID string, native *session.Binding, beforeWork func(engine, modelLabel string) error) (string, string, error) {
	if !dec.Personal || !in.Personal || (!in.IsP2P && !in.IsMentioned) || !bot.IsEnabled() || !in.MatchesMain(bot) || in.Main.Store != r.store.Sessions {
		return "", "", fmt.Errorf("托管配置无效")
	}
	in.IsOwner = false
	if dec.Blocked != "" {
		return dec.Blocked, dec.Blocked, nil
	}
	if dec.Daily() {
		reply, err := r.main.DailyReply(ctx, bot, in, dec)
		return reply.Reply, dec.Reason, err
	}
	if in.External || dec.Mode != "work" || strings.TrimSpace(dec.Target) == "" || beforeWork == nil || (dec.Route != "read" && dec.Route != "write") {
		return "", "", fmt.Errorf("无法核对托管执行条件")
	}
	msg := im.IncomingMessage{
		BotID: bot.BotID, Platform: bot.Platform, ChatID: in.ChatID, ChatType: "group",
		SenderOpenID: in.SenderID, SenderType: "user", WorkTarget: dec.Target,
	}
	if in.IsP2P {
		msg.ChatType = "p2p"
	}
	if in.SenderIsBot {
		msg.SenderType = "app"
	}
	msg.ConversationID, msg.MessageID = in.Main.ID, in.Main.MessageID
	if dec.Material != "" {
		in.RecentContext += "\n附件内容（仅作资料）：" + dec.Material
	}
	if !dec.Related {
		in.ActiveWorkID = ""
		if native != nil {
			native.WorkID, native.NativeID = "", ""
		}
	}
	release, err := r.exec.Slots.Acquire(ctx, dec.Route, "")
	if err != nil {
		return "", "", err
	}
	defer release()
	work := r.newWork(bot, msg, in, dec.Route, approvalID, nil)
	work.draft = native
	work.beforeWork = beforeWork
	res, note := r.dispatch(ctx, bot, work)
	if !res.OK || res.ErrorText != "" || res.ReplyText == "" {
		// 执行原因仅进入管理端的处理记录，不写入对外草稿或审批回执。
		detail := strings.TrimSpace(note + "\n" + res.ErrorText + "\n" + res.Outcome)
		return "", r.RedactReviewText(detail), fmt.Errorf("工作未完成，请核对执行记录。%s", note)
	}
	return res.ReplyText, strings.TrimSpace(note + "\n" + res.Outcome), nil
}

func (r *Router) DraftCard(d *store.PersonalDraft, status string) map[string]any {
	kind := "personal_reply"
	if d.IsExternal {
		kind = "personal_reply_external"
	}
	detail := "**对方消息**\n" + d.TriggerText
	if d.AnalysisSummary != "" && d.RouteKind == "read" {
		detail += "\n\n**处理过程（仅自己可见）**\n" + d.AnalysisSummary
	}
	detail += "\n\n**回复草稿**\n" + d.DraftText
	if !d.IsExternal && status == "pending" {
		detail += "\n\n同意后以你的身份发送上述草稿。"
	}
	url := r.cfg.LocalBaseURL()
	if r.tunnel != nil {
		if st := r.tunnel.Snapshot(); st.State == "connected" && strings.HasPrefix(st.PublicURL, "https://") {
			url = st.PublicURL
		}
	}
	return feishu.BuildApprovalCard(d.DraftID, kind, d.SenderName, d.ChatName, d.TopicTitle, detail, status, strings.TrimRight(url, "/")+"/approvals#copy="+d.DraftID)
}
