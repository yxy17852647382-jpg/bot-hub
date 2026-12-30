package im

import (
	"context"
	"sync"
	"time"
)

const (
	progressDelay    = 4 * time.Second
	progressInterval = 1500 * time.Millisecond
	progressTimeout  = 8 * time.Second
)

// ProgressCardClient 为可选扩展接口，供支持原帖回复进度卡片并同卡片就地更新的平台（如飞书）按需实现。
// 不污染统一 Client 接口；不支持或未就绪的平台不进入进度卡逻辑。
type ProgressCardClient interface {
	SupportsProgressCard() bool
	ReplyProgressCard(ctx context.Context, messageID, stageText string, replyInThread bool) (cardMessageID string, ambiguous bool, err error)
	UpdateProgressCard(ctx context.Context, cardMessageID, stageText string) error
	FinishProgressCard(ctx context.Context, replyToMessageID, cardMessageID, finalText string) error
}

// Progress 管理单次会话中用户可见的工作阶段进度卡片与同卡片终态交付。
// 延迟启动、合并节流与定时器回收逻辑裁剪移植自上游 cc-connect core/streaming.go (MIT License)。
type Progress struct {
	ctx       context.Context
	adapter   ProgressCardClient
	messageID string
	inThread  bool
	startedAt time.Time

	mu         sync.Mutex
	opMu       sync.Mutex // 单会话串行化外部卡片 I/O，不持有状态锁，亦无跨会话全局锁
	timer      *time.Timer
	stageText  string
	lastSent   string
	lastSentAt time.Time
	cardID     string
	ambiguous  bool // 发送状态未知（如网络超时），禁止盲重试或由外部再发第二条正文
	degraded   bool
	closed     bool
}

// NewProgress 创建工作进度管理器；未启用客户端、空 messageID 或不支持进度卡的平台安全降级为无操作。
func NewProgress(ctx context.Context, c Client, messageID string, inThread bool) *Progress {
	if ctx == nil {
		ctx = context.Background()
	}
	p := &Progress{
		ctx:       ctx,
		messageID: messageID,
		inThread:  inThread,
		startedAt: time.Now(),
	}
	if c == nil || messageID == "" {
		p.degraded = true
		return p
	}
	adapter, ok := c.(ProgressCardClient)
	if !ok || !adapter.SupportsProgressCard() {
		p.degraded = true
		return p
	}
	p.adapter = adapter
	go func() {
		<-ctx.Done()
		p.Close()
	}()
	return p
}

// Preview 只接收已经脱敏的最终正文前缀。不在 CLI 读事件的协程上等待网络。
func (p *Progress) Preview(text string) {
	if p == nil || text == "" {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || p.degraded || p.ambiguous || p.ctx.Err() != nil {
		return
	}
	p.stageText = text
	delay := max(time.Duration(0), progressInterval-time.Since(p.lastSentAt))
	if p.cardID == "" {
		delay = max(delay, progressDelay-time.Since(p.startedAt))
	}
	p.scheduleFlushLocked(delay)
}

func (p *Progress) CanPreview() bool { return p != nil && p.adapter != nil }

// Stage 接收真实阶段事件（"working","tool_start","tool_done","reviewing","writing","verifying"），
// 仅映射为精简用户态阶段文案，绝不透出工具原始命令、日志或中间草稿。
// 短任务（<=4s）延迟不发卡，保持原普通回复体验。
func (p *Progress) Stage(stage string) {
	if p == nil {
		return
	}
	label := stageDisplayText(stage)
	if label == "" {
		return
	}

	p.mu.Lock()
	if p.closed || p.degraded || p.ambiguous || p.ctx.Err() != nil {
		p.mu.Unlock()
		return
	}
	if label == p.stageText {
		p.mu.Unlock()
		return
	}
	p.stageText = label

	// 距启动不足 4 秒时延迟触发；若 4 秒内 Finish/Close 则取消定时器，不发任何卡片
	if p.cardID == "" {
		if wait := progressDelay - time.Since(p.startedAt); wait > 0 {
			p.scheduleFlushLocked(wait)
			p.mu.Unlock()
			return
		}
	}

	if !p.lastSentAt.IsZero() {
		if elapsed := time.Since(p.lastSentAt); elapsed < progressInterval {
			p.scheduleFlushLocked(progressInterval - elapsed)
			p.mu.Unlock()
			return
		}
	}

	p.cancelTimerLocked()
	p.mu.Unlock()

	p.flush()
}

// scheduleFlushLocked 合并节流定时器调度（裁剪移植自 cc-connect core/streaming.go scheduleFlushLocked, MIT License）。
func (p *Progress) scheduleFlushLocked(delay time.Duration) {
	if p.timer != nil {
		return
	}
	p.timer = time.AfterFunc(delay, func() {
		p.mu.Lock()
		p.timer = nil
		stop := p.closed || p.degraded || p.ambiguous || p.ctx.Err() != nil
		p.mu.Unlock()
		if stop {
			return
		}
		p.flush()
	})
}

// cancelTimerLocked 停止并清理待触发定时器（裁剪移植自 cc-connect core/streaming.go cancelTimerLocked, MIT License）。
func (p *Progress) cancelTimerLocked() {
	if p.timer != nil {
		p.timer.Stop()
		p.timer = nil
	}
}

// flush 串行执行卡片创建或更新（裁剪移植自 cc-connect core/streaming.go flushLocked, MIT License，改为锁外带超时 I/O）。
func (p *Progress) flush() {
	p.opMu.Lock()
	defer p.opMu.Unlock()

	p.mu.Lock()
	if p.closed || p.degraded || p.ambiguous || p.ctx.Err() != nil {
		p.mu.Unlock()
		return
	}
	text := p.stageText
	if text == "" || text == p.lastSent {
		p.mu.Unlock()
		return
	}
	cardID := p.cardID
	adapter := p.adapter
	msgID := p.messageID
	inThread := p.inThread
	reqCtx := p.ctx
	p.mu.Unlock()

	ctx, cancel := context.WithTimeout(reqCtx, progressTimeout)
	defer cancel()

	if cardID == "" {
		mid, ambiguous, err := adapter.ReplyProgressCard(ctx, msgID, text, inThread)
		p.mu.Lock()
		defer p.mu.Unlock()
		if err != nil || mid == "" {
			if ambiguous {
				// 发送状态未知，标记 ambiguous 禁止盲重试与二次补发正文
				p.ambiguous = true
			} else {
				p.degraded = true
			}
			p.cancelTimerLocked()
			return
		}
		p.cardID = mid
		p.lastSent = text
		p.lastSentAt = time.Now()
		if !p.closed && p.stageText != "" && p.stageText != p.lastSent {
			p.scheduleFlushLocked(progressInterval)
		}
		return
	}

	if err := adapter.UpdateProgressCard(ctx, cardID, text); err != nil {
		return
	}
	p.mu.Lock()
	p.lastSent = text
	p.lastSentAt = time.Now()
	if !p.closed && p.stageText != "" && p.stageText != p.lastSent {
		p.scheduleFlushLocked(progressInterval)
	}
	p.mu.Unlock()
}

// Finish 锁定终态并在已有进度卡片时用最终正文同卡片覆盖交付。
// handled=false 仅在从未发送过任何预览卡片、可安全走原有正常回复链路时成立；
// 一旦预览卡片已确认创建（或首次发送处于未知状态），handled 恒为 true，防止向群内发出第二条重复正文。
func (p *Progress) Finish(text string) (mid string, handled bool, err error) {
	if p == nil {
		return "", false, nil
	}
	p.mu.Lock()
	p.closed = true
	p.cancelTimerLocked()
	p.mu.Unlock()

	p.opMu.Lock()
	defer p.opMu.Unlock()

	p.mu.Lock()
	cardID := p.cardID
	ambiguous := p.ambiguous
	adapter := p.adapter
	replyTo := p.messageID
	p.mu.Unlock()

	if cardID == "" {
		if ambiguous {
			return "", true, context.DeadlineExceeded
		}
		return "", false, nil
	}

	// 使用独立超时上下文完成终态覆盖，确保紧邻收尾时也能可靠落盘到同卡片
	ctx, cancel := context.WithTimeout(context.Background(), progressTimeout)
	defer cancel()

	if err := adapter.FinishProgressCard(ctx, replyTo, cardID, text); err != nil {
		return cardID, true, err
	}
	return cardID, true, nil
}

// Close 立即停止定时器并封闭后续迟到阶段事件，不覆盖任何已达成的终态。
func (p *Progress) Close() {
	if p == nil {
		return
	}
	p.mu.Lock()
	p.closed = true
	p.cancelTimerLocked()
	p.mu.Unlock()
}

func stageDisplayText(stage string) string {
	switch stage {
	case "queued":
		return "补充已排队，将在当前任务结束后处理。"
	case "supplement":
		return "补充已加入当前任务。"
	case "working":
		return "⏳ 正在分析处理…"
	case "tool_start":
		return "🔧 正在执行操作…"
	case "tool_done":
		return "📊 已完成步骤，继续整理…"
	case "reviewing":
		return "🔎 正在核对结果…"
	case "writing":
		return "✍️ 正在执行修改…"
	case "verifying":
		return "✅ 正在校验结果…"
	default:
		return ""
	}
}
