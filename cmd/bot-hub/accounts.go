package main

import (
	"context"
	"log"
	"sync"
	"time"

	"github.com/agent-bridge/bot-hub/internal/config"
	"github.com/agent-bridge/bot-hub/internal/dingtalk"
	"github.com/agent-bridge/bot-hub/internal/feishu"
	"github.com/agent-bridge/bot-hub/internal/im"
	"github.com/agent-bridge/bot-hub/internal/weixin"
)

// reconnectDelay 定义平台长连接意外断开后的重连退避间隔。
const reconnectDelay = 5 * time.Second

// botRuntimeHooks 抽象账号管理器对外部路由、预热与配置存储的窄依赖接口。
type botRuntimeHooks struct {
	Prewarm    func(ctx context.Context, bot config.BotConfig)
	Register   func(botID string, client im.Client)
	Unregister func(botID string)
	BotByID    func(botID string) (config.BotConfig, bool)
	SaveBot    func(bot config.BotConfig)
}

// botAccountFactory 负责按平台配置实例化对应的 IM 客户端，与连接生命周期分离。
// 裁剪移植自 cc-connect 平台注册与工厂分发思路（core/registry.go，MIT License）。
type botAccountFactory struct{}

func newBotAccountFactory() *botAccountFactory {
	return &botAccountFactory{}
}

// Create 根据机器人配置创建对应的飞书或钉钉客户端实例。
func (f *botAccountFactory) Create(bot config.BotConfig) (im.Client, *feishu.BotClient, bool) {
	if !bot.IsEnabled() || bot.AppID == "" || bot.AppSecret == "" {
		return nil, nil, false
	}
	if im.NormalizePlatform(bot.Platform) == im.PlatformWeixin {
		return weixin.NewBotClient(bot.BotID, bot.AppID, bot.AppSecret), nil, true
	}
	if im.NormalizePlatform(bot.Platform) == im.PlatformDingTalk {
		dt := dingtalk.NewBotClient(bot.BotID, bot.AppID, bot.AppSecret, bot.RobotCode, bot.CardTemplateID)
		return dt, nil, true
	}
	fs := feishu.NewBotClient(bot.BotID, bot.AppID, bot.AppSecret, bot.Brand)
	return fs, fs, true
}

// accountSlot 维护单个机器人账号在运行期的当前连接代数与退出完成信号。
type accountSlot struct {
	gen    uint64
	cancel context.CancelFunc
	done   chan struct{}
}

// botAccountManager 管理所有机器人账号的连接生命周期，支持热更新、停用与统一排空退出。
// 裁剪移植自 cc-connect 引擎平台动态热添加/替换生命周期管理（core/engine.go AddPlatform，MIT License）。
type botAccountManager struct {
	change  sync.Mutex // 账号替换与注销串行，连接循环之间不持有该锁。
	baseCtx context.Context
	factory *botAccountFactory
	hooks   botRuntimeHooks

	mu     sync.Mutex
	closed bool
	slots  map[string]*accountSlot
}

func newBotAccountManager(baseCtx context.Context, factory *botAccountFactory, hooks botRuntimeHooks) *botAccountManager {
	if factory == nil {
		factory = newBotAccountFactory()
	}
	return &botAccountManager{
		baseCtx: baseCtx,
		factory: factory,
		hooks:   hooks,
		slots:   make(map[string]*accountSlot),
	}
}

// RegisterSync 在启动阶段同步注册所有可用机器人客户端，但不立即启动 WS 收信循环。
// 这样可在端口就绪、注册完出站客户端后先执行 RecoverInbound，再统一打开入站长连接。
func (m *botAccountManager) RegisterSync(bots []config.BotConfig) []func() {
	starters := make([]func(), 0, len(bots))
	seen := make(map[string]struct{}, len(bots))
	for _, bot := range bots {
		id := config.SanitizeBotID(bot.BotID)
		if id == "" {
			continue
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		starter := m.prepareInitial(id, bot)
		if starter != nil {
			starters = append(starters, starter)
		}
	}
	return starters
}

// prepareInitial 为启动期账号分配首个连接槽位并立即完成路由客户端注册，返回启动长连接的闭包。
func (m *botAccountManager) prepareInitial(id string, bot config.BotConfig) func() {
	client, fsClient, ok := m.factory.Create(bot)
	if !ok {
		return nil
	}

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil
	}
	runCtx, cancel := context.WithCancel(m.baseCtx)
	done := make(chan struct{})
	slot := &accountSlot{
		gen:    1,
		cancel: cancel,
		done:   done,
	}
	m.slots[id] = slot
	gen := slot.gen
	m.mu.Unlock()

	if m.hooks.Register != nil {
		m.hooks.Register(bot.BotID, client)
	}

	ready := make(chan struct{})
	go func() {
		select {
		case <-ready:
			m.runSession(id, gen, bot, client, fsClient, runCtx, done)
		case <-runCtx.Done():
			close(done)
		}
	}()
	return func() { close(ready) }
}

// Apply 处理单个机器人配置的启动或热更新：
// 同一账号先取消并等待旧连接完全退出，再切换注册新客户端与新连接，防止并发双连与过期回调覆盖。
func (m *botAccountManager) Apply(bot config.BotConfig) {
	id := config.SanitizeBotID(bot.BotID)
	if id == "" {
		return
	}
	if !bot.IsEnabled() || bot.AppID == "" || bot.AppSecret == "" {
		m.Stop(bot.BotID)
		return
	}

	client, fsClient, ok := m.factory.Create(bot)
	if !ok {
		m.Stop(bot.BotID)
		return
	}

	m.change.Lock()
	defer m.change.Unlock()
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	var prevCancel context.CancelFunc
	var prevDone chan struct{}
	nextGen := uint64(1)
	if prev, exists := m.slots[id]; exists {
		nextGen = prev.gen + 1
		prevCancel = prev.cancel
		prevDone = prev.done
	}
	// 先占位记录最新代数，待旧连接退出后再挂载新 cancel/done。
	placeholder := &accountSlot{gen: nextGen}
	m.slots[id] = placeholder
	m.mu.Unlock()

	if prevCancel != nil {
		prevCancel()
	}
	if prevDone != nil {
		<-prevDone
	}

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	cur, exists := m.slots[id]
	if !exists || cur.gen != nextGen {
		// 等待旧连接退出期间已有更新的 Apply/Stop 抢占该账号，直接放弃过期切换。
		m.mu.Unlock()
		return
	}
	runCtx, cancel := context.WithCancel(m.baseCtx)
	done := make(chan struct{})
	cur.cancel = cancel
	cur.done = done
	m.mu.Unlock()

	if m.hooks.Register != nil {
		m.hooks.Register(bot.BotID, client)
	}
	go m.runSession(id, nextGen, bot, client, fsClient, runCtx, done)
}

// Stop 停止并注销指定机器人账号，阻塞等待其连接协程退出后再移除路由客户端。
func (m *botAccountManager) Stop(botID string) {
	m.change.Lock()
	defer m.change.Unlock()
	id := config.SanitizeBotID(botID)
	if id == "" {
		return
	}

	m.mu.Lock()
	var prevCancel context.CancelFunc
	var prevDone chan struct{}
	nextGen := uint64(1)
	if prev, exists := m.slots[id]; exists {
		nextGen = prev.gen + 1
		prevCancel = prev.cancel
		prevDone = prev.done
		// 保留递增代数占位，阻止并发在途的旧 Apply 回写覆盖。
		m.slots[id] = &accountSlot{gen: nextGen}
	}
	m.mu.Unlock()

	if prevCancel != nil {
		prevCancel()
	}
	if prevDone != nil {
		<-prevDone
	}

	m.mu.Lock()
	if cur, exists := m.slots[id]; exists && cur.gen == nextGen && cur.done == nil {
		delete(m.slots, id)
		if m.hooks.Unregister != nil {
			m.hooks.Unregister(id)
		}
	}
	m.mu.Unlock()
}

// StopAll 关闭账号管理器，取消所有活跃机器人长连接并等待其退出，停止接收新入站消息。
func (m *botAccountManager) StopAll() {
	m.change.Lock()
	defer m.change.Unlock()
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	m.closed = true
	dones := make([]chan struct{}, 0, len(m.slots))
	ids := make([]string, 0, len(m.slots))
	for id, slot := range m.slots {
		slot.gen++
		if slot.cancel != nil {
			slot.cancel()
		}
		if slot.done != nil {
			dones = append(dones, slot.done)
		}
		ids = append(ids, id)
	}
	m.slots = make(map[string]*accountSlot)
	m.mu.Unlock()

	for _, done := range dones {
		<-done
	}
	if m.hooks.Unregister != nil {
		for _, id := range ids {
			m.hooks.Unregister(id)
		}
	}
}

// isCurrentGeneration 校验指定账号与代数是否仍是当前有效实例，用于拦截过期异步回调。
func (m *botAccountManager) isCurrentGeneration(id string, gen uint64) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return false
	}
	cur, ok := m.slots[id]
	return ok && cur.gen == gen && cur.done != nil
}

// runSession 执行单代机器人会话：零 token 预热、飞书身份校准（防过期覆盖）与断线重连循环。
func (m *botAccountManager) runSession(
	id string,
	gen uint64,
	bot config.BotConfig,
	client im.Client,
	fsClient *feishu.BotClient,
	ctx context.Context,
	done chan struct{},
) {
	defer close(done)

	if m.hooks.Prewarm != nil {
		m.hooks.Prewarm(ctx, bot)
	}

	if fsClient != nil {
		go m.resolveFeishuIdentity(id, gen, bot, fsClient, ctx)
	}

	for {
		if ctx.Err() != nil {
			return
		}
		if err := client.StartWS(ctx); err != nil && ctx.Err() == nil {
			log.Printf("[%s:%s] ws exited: %v; reconnecting in %s", client.Platform(), bot.BotID, err, reconnectDelay)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(reconnectDelay):
		}
	}
}

// resolveFeishuIdentity 异步拉取飞书机器人真实 open_id，写回前校验连接代数与凭据一致性，防止过期身份覆盖新配置。
func (m *botAccountManager) resolveFeishuIdentity(
	id string,
	gen uint64,
	snapshot config.BotConfig,
	cl *feishu.BotClient,
	ctx context.Context,
) {
	infoCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	realOpenID, _, err := cl.FetchBotOpenID(infoCtx)
	if err != nil || realOpenID == "" || ctx.Err() != nil {
		return
	}
	if !m.isCurrentGeneration(id, gen) {
		return
	}
	if m.hooks.BotByID == nil || m.hooks.SaveBot == nil {
		return
	}
	latest, ok := m.hooks.BotByID(snapshot.BotID)
	if !ok {
		return
	}
	// 仅当代数仍有效且 AppID/AppSecret 未被更新时才写回 open_id。
	if !m.isCurrentGeneration(id, gen) || latest.AppID != snapshot.AppID || latest.AppSecret != snapshot.AppSecret {
		return
	}
	if latest.BotOpenID != realOpenID {
		latest.BotOpenID = realOpenID
		m.hooks.SaveBot(latest)
	}
}
