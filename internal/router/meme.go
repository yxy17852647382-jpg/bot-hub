package router

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/agent-bridge/bot-hub/internal/agent"
	"github.com/agent-bridge/bot-hub/internal/config"
	"github.com/agent-bridge/bot-hub/internal/feishu"
	"github.com/agent-bridge/bot-hub/internal/im"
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

type memeDelivery struct {
	lastID               string
	available, confirmed int
	note                 string
}

// 按本轮关键词顺序逐张发送，收到平台回执才计入送达。
func (r *Router) deliverMemes(ctx context.Context, b config.BotConfig, client im.Client, msg im.IncomingMessage, terms []string) memeDelivery {
	if len(terms) == 0 || msg.Recovered || msg.DeliverFiles || len(msg.Assignments) > 0 || im.IsBotSender(msg.SenderType, msg.SenderOpenID) {
		return memeDelivery{note: "本轮不支持发送表情包。"}
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	allowed := func() bool {
		live, ok := r.canDeliver(b, client, msg)
		return ok && ctx.Err() == nil && (agent.Input{IsP2P: msg.ChatType == "p2p", GroupRole: live.GroupFor(msg.ChatID).Role}).Relaxed()
	}
	if !allowed() {
		return memeDelivery{note: "本轮已停止配图。"}
	}
	dir, err := os.MkdirTemp(r.cfg.RuntimeDir(), "meme-")
	if err != nil {
		return memeDelivery{note: "暂时无法准备表情包。"}
	}
	defer os.RemoveAll(dir)
	paths := feishu.SearchMemes(ctx, r.cfg, filepath.Join(r.cfg.Service.BotHubRoot, "memes"), dir, terms)
	if len(paths) == 0 {
		return memeDelivery{note: "这次没能获取到可用的表情包。"}
	}
	result := memeDelivery{available: len(paths)}
	inThread := msg.ChatType == "group"
	for i, path := range paths {
		if !allowed() {
			result.note = fmt.Sprintf("本轮已停止配图，已确认发送 %d/%d 张。", i, len(paths))
			return result
		}
		sent, err := client.UploadAndSendImage(ctx, path, msg.MessageID, msg.ChatID, inThread)
		if err != nil || sent == "" {
			result.note = fmt.Sprintf("表情包已确认发送 %d/%d 张，第 %d 张未确认，暂不重复发送。", i, len(paths), i+1)
			return result
		}
		result.lastID = sent
		result.confirmed++
	}
	result.note = fmt.Sprintf("已发送 %d 张表情包", result.confirmed)
	return result
}
