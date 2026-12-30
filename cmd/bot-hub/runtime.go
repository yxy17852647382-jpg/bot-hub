package main

import (
	"context"
	"fmt"
	"log"
	"os/signal"
	"path/filepath"
	"sync"
	"syscall"

	"github.com/agent-bridge/bot-hub/internal/config"
	"github.com/agent-bridge/bot-hub/internal/console"
	"github.com/agent-bridge/bot-hub/internal/custody"
	"github.com/agent-bridge/bot-hub/internal/executor"
	"github.com/agent-bridge/bot-hub/internal/im"
	"github.com/agent-bridge/bot-hub/internal/router"
	"github.com/agent-bridge/bot-hub/internal/scheduler"
	"github.com/agent-bridge/bot-hub/internal/service"
	"github.com/agent-bridge/bot-hub/internal/store"
	"github.com/agent-bridge/bot-hub/internal/takeover"
	"github.com/agent-bridge/bot-hub/internal/tunnel"
)

// serveRuntime 统一编排 bot-hub 单进程服务装配、启动顺序与分层优雅停机生命周期。
// 裁剪移植自 cc-connect 服务装配与优雅停机编排思路（cmd/cc-connect/main.go & core/engine.go Stop，MIT License）。
type serveRuntime struct {
	cfg    *config.Config
	dbPath string

	ctx        context.Context
	stopSignal context.CancelFunc

	st         *store.Store
	execEngine *executor.DirectExecutor
	rt         *router.Router
	cm         *custody.Manager
	sc         *scheduler.Scheduler
	tm         *tunnel.Manager
	accounts   *botAccountManager
	srv        *console.Server

	stopOnce   sync.Once
	background sync.WaitGroup
}

// buildServeRuntime 按依赖拓扑完成存储、执行引擎、路由、托管、调度、隧道、账号管理器与 Web 控制台装配。
func buildServeRuntime(cfg *config.Config, version string) (*serveRuntime, error) {
	if err := cfg.EnsureDirs(); err != nil {
		return nil, err
	}
	service.EnsureDefaultAutoStart(cfg)
	if err := cfg.EnsurePersisted(); err != nil {
		return nil, fmt.Errorf("persist initial config: %w", err)
	}

	dbPath := filepath.Join(cfg.Service.StateDir, "bridge.sqlite3")
	st, err := store.Open(dbPath)
	if err != nil {
		return nil, err
	}

	ctx, stopSignal := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)

	execEngine := executor.NewDirectExecutor(cfg)
	orca := takeover.NewOrcaClient(cfg)
	rt := router.New(cfg, st, execEngine, orca)
	rt.SetBaseContext(ctx)

	cm := custody.NewManager(cfg, st, rt)
	sc := scheduler.New(cfg, st, execEngine, rt)
	sc.SetPersonalSender(cm)

	tm := tunnel.NewManager(
		cfg,
		func(ts tunnel.Status) {
			st.Publish("tunnel", ts)
		},
		func(tCtx context.Context, pubURL string) {
			rt.NotifyQuickTunnelReady(tCtx, pubURL)
		},
	)
	rt.SetTunnelManager(tm)

	accounts := newBotAccountManager(ctx, newBotAccountFactory(), botRuntimeHooks{
		Prewarm: func(bCtx context.Context, bot config.BotConfig) {
			execEngine.PrewarmBot(bCtx, bot)
		},
		Register: func(botID string, client im.Client) {
			rt.RegisterBotClient(botID, client)
		},
		Unregister: func(botID string) {
			rt.UnregisterBotClient(botID)
		},
		BotByID: func(botID string) (config.BotConfig, bool) {
			return cfg.BotByID(botID)
		},
		SaveBot: func(bot config.BotConfig) {
			_, _ = cfg.SaveBot(bot, nil)
		},
	})

	srv, err := console.NewServer(cfg, st, rt, cm, sc, accounts.Apply)
	if err != nil {
		stopSignal()
		execEngine.Close()
		_ = st.Close()
		return nil, err
	}
	srv.SetTunnelManager(tm)
	srv.SetVersion(version)
	srv.SetOnBotDeleted(accounts.Stop)
	srv.SetOnRestartSignal(stopSignal)

	return &serveRuntime{
		cfg:        cfg,
		dbPath:     dbPath,
		ctx:        ctx,
		stopSignal: stopSignal,
		st:         st,
		execEngine: execEngine,
		rt:         rt,
		cm:         cm,
		sc:         sc,
		tm:         tm,
		accounts:   accounts,
		srv:        srv,
	}, nil
}

// Run 按严格时序启动运行期组件：
// 1. 监听端口（防止多实例冲突污染在途状态）
// 2. 清理上次中断回执并同步注册所有机器人出站客户端
// 3. 在开启新入站连接前恢复持久化入站队列（rt.RecoverInbound）
// 4. 启动机器人长连接、个人托管、定时调度、公网隧道与 Web 控制台
func (r *serveRuntime) Run() error {
	defer r.Shutdown()

	ln, err := r.srv.Listen()
	if err != nil {
		return err
	}

	if err := r.bootstrapBeforeServing(); err != nil {
		_ = ln.Close()
		return err
	}

	r.background.Go(func() { r.rt.SyncTakeovers(r.ctx) })
	log.Printf("bot-hub %s serving console at http://%s (state=%s)", Version, ln.Addr().String(), r.dbPath)
	serveErr := r.srv.Serve(r.ctx, ln)

	r.Shutdown()
	if r.srv.RestartRequested() {
		return service.RestartCurrentDaemon(r.cfg)
	}
	return serveErr
}

// bootstrapBeforeServing 在监听成功后完成客户端注册、入站恢复及各接入子系统启动。
func (r *serveRuntime) bootstrapBeforeServing() error {
	if err := r.st.CloseInterruptedReceipts(); err != nil {
		return fmt.Errorf("恢复消息审查记录失败：%w", err)
	}

	// 先同步注册所有已启用机器人的客户端，确保恢复阶段具备出站发送能力，同时暂不接收新 WS 入站。
	wsStarters := r.accounts.RegisterSync(r.cfg.BotsSnapshot())

	if err := r.rt.RecoverInbound(); err != nil {
		return fmt.Errorf("恢复入站队列失败：%w", err)
	}

	for _, startWS := range wsStarters {
		startWS()
	}

	r.cm.Start(r.ctx)
	if err := r.sc.Start(); err != nil {
		log.Printf("WARN: scheduler start failed: %v", err)
	}
	r.tm.Start(r.ctx)
	return nil
}

// Shutdown 按逆向依赖分层优雅停机：
// 先取消根信号、停止收信入口（隧道、机器人 WS）与定时调度，再排空路由队列，最后关闭执行引擎与 SQLite 数据库。
func (r *serveRuntime) Shutdown() {
	r.stopOnce.Do(func() {
		if r.stopSignal != nil {
			r.stopSignal()
		}
		r.background.Wait()
		if r.tm != nil {
			r.tm.Stop()
		}
		if r.accounts != nil {
			r.accounts.StopAll()
		}
		if r.sc != nil {
			r.sc.Stop()
		}
		if r.rt != nil {
			r.rt.Shutdown()
		}
		if r.execEngine != nil {
			r.execEngine.Close()
		}
		if r.st != nil {
			_ = r.st.Close()
		}
	})
}
