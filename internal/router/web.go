package router

import (
	"context"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/agent-bridge/bot-hub/internal/config"
	"github.com/agent-bridge/bot-hub/internal/im"
	"github.com/agent-bridge/bot-hub/internal/store"
	"github.com/agent-bridge/bot-hub/internal/tunnel"
)

func (r *Router) SetTunnelManager(tm *tunnel.Manager) { r.tunnel = tm }

// 仅由主人私聊指令调用。已主动关闭的公网访问始终保持关闭。
func (r *Router) buildOwnerWebSummary(ctx context.Context) string {
	cc := r.cfg.ConsoleSnapshot()
	localURL := cc.LocalBaseURL()
	remoteLine := "已关闭，可在控制台「系统配置 → 远程 Web 访问」中开启"
	if cc.TunnelEnabled && r.tunnel != nil {
		s := r.tunnel.WebStatus(ctx)
		switch {
		case !s.Enabled:
		case s.RetryAt > 0:
			remoteLine = s.LastError
		case s.State == "connected" && s.PublicURL != "":
			remoteLine = s.PublicURL + "（已连接）"
		case s.State == "connected":
			remoteLine = "固定隧道已连接，请在系统配置中填写访问域名"
		case s.State == "installing":
			remoteLine = "正在安装隧道组件，请稍后再查"
		case s.State == "error":
			remoteLine = "暂时无法连接，请在系统配置中查看隧道状态"
		default:
			remoteLine = "正在检查或恢复原连接，请稍后再查"
		}
	}
	return fmt.Sprintf("BotHub Web 控制台访问信息：\n本地地址: %s\n远程域名: %s\nWeb Key: %s\n\n提示: 登录后保持 400 天有效并随访问自动续期；可在「系统配置」或终端执行 bot-hub web --set-key <新密码> 自定义修改。", localURL, remoteLine, cc.WebKey)
}

func sendPlainReplyOrDM(ctx context.Context, client im.Client, msg im.IncomingMessage, text string) error {
	if client == nil {
		return fmt.Errorf("bot client unavailable")
	}
	if msg.MessageID != "" {
		if _, err := client.ReplyPlainText(ctx, msg.MessageID, text, false); err == nil {
			return nil
		}
	}
	if client.Platform() == im.PlatformDingTalk {
		target := strings.TrimSpace(msg.SenderOpenID)
		if target == "" {
			target = strings.TrimSpace(msg.ChatID)
		}
		_, err := client.SendPlainText(ctx, "open_id", target, text)
		return err
	}
	_, err := client.SendPlainText(ctx, "chat_id", msg.ChatID, text)
	return err
}

func (r *Router) replyOwnerWebInfo(ctx context.Context, bot config.BotConfig, client im.Client, msg im.IncomingMessage, review store.MessageRecord) {
	if ctx == nil {
		ctx = context.Background()
	}
	sendCtx, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()

	fullReply := r.buildOwnerWebSummary(sendCtx)
	review.Status, review.Note = "done", "已私聊发送控制台访问信息，凭据不保留"
	if err := sendPlainReplyOrDM(sendCtx, client, msg, fullReply); err != nil {
		review.Status, review.Note = "failed", "控制台访问指令回复失败"
		log.Printf("控制台私聊回复失败，机器人 %s", bot.BotID)
	} else {
		review.RepliedAt = deliveryTime(nil)
	}
	r.finishReview(review)
}

// NotifyQuickTunnelReady delivers a plain-text owner DM per bound platform (at most 1 primary/connected bot
// per platform, never reusing OpenIDs across distinct apps), retrying only platforms still connecting at startup.
func (r *Router) NotifyQuickTunnelReady(ctx context.Context, pubURL string) {
	pubURL = strings.TrimSpace(pubURL)
	if pubURL == "" {
		return
	}
	text := fmt.Sprintf("BotHub 远程控制台临时域名已连接就绪:\n%s\n\n(如需查看登录密钥，可在此私聊发送 /web)", pubURL)
	sentPlatforms := make(map[string]bool)

	for attempt := 0; attempt < 8; attempt++ {
		if ctx.Err() != nil || !r.cfg.TunnelNotifyOwnerEnabled() {
			return
		}
		if r.tunnel != nil {
			s := r.tunnel.Snapshot()
			if s.Mode != "quick" || s.State != "connected" || s.PublicURL != pubURL {
				return
			}
		}

		bots := r.cfg.BotsSnapshot()
		wantedPlatforms := make(map[string][]config.BotConfig)
		for _, b := range bots {
			if !b.IsEnabled() || strings.TrimSpace(b.OwnerOpenID) == "" {
				continue
			}
			plat := im.NormalizePlatform(b.Platform)
			if b.IsPrimary {
				wantedPlatforms[plat] = append([]config.BotConfig{b}, wantedPlatforms[plat]...)
			} else {
				wantedPlatforms[plat] = append(wantedPlatforms[plat], b)
			}
		}
		if len(wantedPlatforms) == 0 {
			return
		}

		pendingCount := 0
		for plat, candidates := range wantedPlatforms {
			if sentPlatforms[plat] {
				continue
			}
			delivered := false
			for _, bot := range candidates {
				client := r.BotClient(bot.BotID)
				if client == nil || !client.IsConnected() {
					continue
				}
				sendCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
				_, err := client.SendPlainText(sendCtx, "open_id", strings.TrimSpace(bot.OwnerOpenID), text)
				cancel()
				if err == nil {
					sentPlatforms[plat] = true
					delivered = true
					break
				}
			}
			if !delivered {
				pendingCount++
			}
		}

		if pendingCount == 0 {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(3 * time.Second):
		}
	}
}
