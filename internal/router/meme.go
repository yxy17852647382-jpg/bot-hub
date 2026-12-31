package router

import (
	"context"
	"os"
	"path/filepath"
	"time"

	"github.com/agent-bridge/bot-hub/internal/agent"
	"github.com/agent-bridge/bot-hub/internal/config"
	"github.com/agent-bridge/bot-hub/internal/executor"
	"github.com/agent-bridge/bot-hub/internal/feishu"
	"github.com/agent-bridge/bot-hub/internal/im"
	"github.com/agent-bridge/bot-hub/internal/session"
	"github.com/google/uuid"
)

func (r *Router) canDeliver(b config.BotConfig, client im.Client, msg im.IncomingMessage) (config.BotConfig, bool) {
	live, ok := r.cfg.BotByID(b.BotID)
	if !ok || !live.IsEnabled() || !r.cfg.PolicySnapshot().Enabled || live.Platform != b.Platform || live.AppID != b.AppID ||
		live.RoleKey() != b.RoleKey() || client == nil || r.BotClient(b.BotID) != client || r.isRecalled(msg.MessageID) {
		return live, false
	}
	if msg.ChatType == "group" {
		role := live.GroupFor(msg.ChatID).Role
		if r.groupGate(live, msg, role) != "" {
			return live, false
		}
		if !isBotMentioned(msg, live) && agent.GroupScope(role) == "follow" && agent.GroupScope(b.GroupFor(msg.ChatID).Role) != "follow" {
			return live, false
		}
	}
	return live, true
}

// 只接受本轮候选，以平台回执确认送达。失败说明可用于审查和纯图片请求的反馈。
func (r *Router) deliverMeme(ctx context.Context, b config.BotConfig, client im.Client, msg im.IncomingMessage, source executor.RunRequest, reply, term string) (string, string) {
	if term == "" || msg.Recovered || msg.DeliverFiles || len(msg.Assignments) > 0 || im.IsBotSender(msg.SenderType, msg.SenderOpenID) {
		return "", "本轮不支持发送表情包。"
	}
	// 选图保留取消信号，不额外发送排队回执。
	ctx, cancel := context.WithTimeout(session.WithWait(ctx, nil), 15*time.Second)
	defer cancel()
	allowed := func() bool {
		live, ok := r.canDeliver(b, client, msg)
		return ok && ctx.Err() == nil && (agent.Input{IsP2P: msg.ChatType == "p2p", GroupRole: live.GroupFor(msg.ChatID).Role}).Relaxed()
	}
	if !allowed() {
		return "", "本轮已停止配图。"
	}
	dir, err := os.MkdirTemp(r.cfg.RuntimeDir(), "meme-")
	if err != nil {
		return "", "暂时无法准备表情包。"
	}
	defer os.RemoveAll(dir)
	items := feishu.SearchMemes(ctx, r.cfg, filepath.Join(r.cfg.Service.BotHubRoot, "memes"), dir, term)
	if len(items) == 0 {
		return "", "这次没能获取到可用的表情包。"
	}
	if !allowed() {
		return "", "本轮已停止配图。"
	}
	choices := map[string]string{}
	paths := map[string]string{}
	for _, v := range items {
		id := uuid.NewString()[:8]
		choices[id] = v.Name
		paths[id] = v.Path
	}
	id := r.main.SelectMeme(ctx, b, source, term, reply, choices)
	path, ok := paths[id]
	if !ok {
		return "", "这次没选到合适的表情包。"
	}
	if !allowed() {
		return "", "本轮已停止配图。"
	}
	sent, err := client.UploadAndSendImage(ctx, path, msg.MessageID, msg.ChatID, msg.ChatType == "group" && messageThread(msg) != "")
	if err != nil || sent == "" {
		return "", "表情包发送未确认，暂不重复发送。"
	}
	return sent, "已发送表情包"
}
