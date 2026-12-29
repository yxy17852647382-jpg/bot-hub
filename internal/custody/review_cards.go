package custody

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/agent-bridge/bot-hub/internal/feishu"
	"github.com/agent-bridge/bot-hub/internal/store"
)

// 刷新独立于增量收信和待办队列，不推进游标，不调用模型，也不产生新的审查记录。
func (m *Manager) watchReviewCards(ctx context.Context) {
	if err := m.store.QueueReviewCards(); err != nil {
		log.Printf("准备审查卡片补录失败：%v", err)
	}
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	for ctx.Err() == nil {
		links, err := m.store.DueReviewCards()
		if err != nil {
			log.Printf("查询待刷新卡片失败：%v", err)
		}
		if len(links) > 0 {
			batch, cancel := context.WithTimeout(ctx, 30*time.Second)
			if err := m.RefreshReviewCards(batch, links, true); err != nil && ctx.Err() == nil {
				log.Print("部分飞书审查卡片未更新，保留上次内容")
			}
			cancel()
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (m *Manager) RefreshReviewCards(ctx context.Context, links []store.ReviewLink, auto bool) error {
	var ids []string
	for _, l := range links {
		if l.Source == "personal" {
			ids = append(ids, l.MessageID)
		}
	}
	cards := make(map[string]feishu.ReviewCard)
	if len(ids) > 0 {
		if b, ok := m.oauthBot(); ok && m.oauth.Status().LoggedIn && (!auto || m.store.GetPersonalConfig().Enabled) {
			if tok, brand, err := m.oauth.ValidAccessToken(ctx, b.AppID, b.AppSecret); err == nil {
				items, _ := m.oauth.ReviewCards(ctx, tok, brand, ids)
				for _, item := range items {
					cards[item.MessageID] = item
				}
			}
		}
	}
	var failures []error
	for _, l := range links {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		card := cards[l.MessageID]
		if l.Source == "bot" {
			if c, ok := m.router.BotClient(l.BotID).(*feishu.BotClient); ok && c != nil {
				card, _ = c.ReviewCard(ctx, l.MessageID)
			} else {
				card = feishu.ReviewCard{}
			}
		}
		if err := m.saveReviewCard(l, card, auto); err != nil {
			failures = append(failures, err)
		}
	}
	return errors.Join(failures...)
}

func (m *Manager) saveReviewCard(link store.ReviewLink, card feishu.ReviewCard, auto bool) error {
	if card.MessageID != link.MessageID || card.ChatID != link.ChatID {
		card = feishu.ReviewCard{}
	}
	text := strings.TrimSpace(card.Text)
	if strings.Contains(text, "请升级至最新版本客户端") || strings.HasPrefix(text, "Please upgrade to the latest version") {
		text = ""
	}
	if card.Deleted {
		text = "消息已撤回"
		card.UpdatedMS = time.Now().UnixMilli()
	}
	if text == "" {
		if auto {
			if err := m.store.SaveReviewCard(link, "", 0, true, false); err != nil {
				return err
			}
		}
		return fmt.Errorf("没有可用的卡片正文")
	}
	link.RootID, link.ParentID, link.ThreadID = card.RootID, card.ParentID, card.ThreadID
	// 进行中的卡片有限重查。已完成的历史卡片一次补录即可，仍可在详情手动刷新。
	finished := true
	lower := strings.ToLower(text)
	for _, hint := range []string{"思考中", "执行中", "处理中", "排查中", "分析中", "生成中", "加载中", "正在", "请稍候", "请稍等", "进行中", "运行中", "排查进度", "loading", "processing"} {
		if strings.Contains(lower, hint) {
			finished = false
			break
		}
	}
	return m.store.SaveReviewCard(link, m.router.RedactReviewText(text), card.UpdatedMS, auto, finished)
}
