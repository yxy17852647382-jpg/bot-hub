package executor

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/agent-bridge/bot-hub/internal/config"
)

const (
	defaultPoolMaxSessions = 16
	prewarmHeadroom        = 4 // reserve at least 4 slots for real user traffic
	defaultWorkIdleTTL     = 30 * time.Minute
	defaultConsultIdleTTL  = 30 * time.Minute
	defaultReapInterval    = 60 * time.Second
	defaultCancelGrace     = 3 * time.Second
	defaultResetGrace      = 2 * time.Second
	defaultPrewarmTimeout  = 20 * time.Second
)

type startEntry struct {
	id     uint64
	botID  string
	cancel context.CancelFunc
}

type managedSession struct {
	key        string
	standbyKey string
	botID      string
	scopeKey   string
	engine     string
	sess       AgentSession

	// 1-slot cancellable turn semaphore (replaces uninterruptible sync.Mutex).
	sem chan struct{}

	metaMu   sync.Mutex
	turns    int
	maxTurns int
	idleTTL  time.Duration
	lastUsed time.Time

	closed    atomic.Bool
	closeOnce sync.Once
	closedCh  chan struct{}
}

func newManagedSession(key, standbyKey, botID, scopeKey, engine string, sess AgentSession, maxTurns int, idleTTL time.Duration) *managedSession {
	return &managedSession{
		key:        key,
		standbyKey: standbyKey,
		botID:      botID,
		scopeKey:   scopeKey,
		engine:     engine,
		sess:       sess,
		sem:        make(chan struct{}, 1),
		maxTurns:   maxTurns,
		idleTTL:    idleTTL,
		lastUsed:   time.Now(),
		closedCh:   make(chan struct{}),
	}
}

func (ms *managedSession) acquireTurn(ctx context.Context) error {
	select {
	case ms.sem <- struct{}{}:
		if ctx.Err() != nil {
			<-ms.sem
			return ctx.Err()
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (ms *managedSession) tryAcquireTurn() bool {
	select {
	case ms.sem <- struct{}{}:
		return true
	default:
		return false
	}
}

func (ms *managedSession) releaseTurn() {
	select {
	case <-ms.sem:
	default:
	}
}

// forceClose terminates the underlying process without acquiring ms.sem,
// preventing any AB-BA deadlock between an active Run and an external /new, CloseBot, or CloseAll.
func (ms *managedSession) forceClose(onDone func()) {
	ms.closeOnce.Do(func() {
		ms.closed.Store(true)
		if ms.sess != nil {
			_ = ms.sess.Close()
		}
		if onDone != nil {
			onDone()
		}
		close(ms.closedCh)
	})
}

// SessionManager is the universal persistent-session substrate shared by all CLI engines.
// Aligned with cc-connect's interactive session lifecycle, it provides:
//   - strict per-boundary isolation keys (engine, bot, scope, access, owner, workspace, model/effort/fast)
//   - atomic singleflight startup + deadlock-free teardown barriers per session key
//   - cancellable per-session turn serialization
//   - soft Turn cancellation (CancelTurn) before falling back to process teardown
//   - long idle TTL + LRU eviction + bot/global epoch invalidation + zero-token prewarming
type SessionManager struct {
	cfg        *config.Config
	drivers    map[string]AgentDriver
	baseCtx    context.Context
	baseCancel context.CancelFunc

	mu                sync.Mutex
	sessions          map[string]*managedSession
	standby           map[string]*managedSession
	inFlightStateless map[*managedSession]struct{} // active stateless runs tracked for CloseBot/ResetAll/CloseAll
	statelessStarts   map[uint64]startEntry        // in-flight stateless cold starts tracked for capacity & cancellation
	starting          map[string]chan struct{}     // in-flight cold starts by session key
	closing           map[string]chan struct{}     // in-flight teardowns by session key (always points to ms.closedCh)
	warming           map[string]startEntry        // in-flight standby prewarms by standby key
	nextStartID       uint64
	botEpoch          map[string]uint64 // bumped on CloseBot to reject late-finishing spawns
	globalEpoch       uint64            // bumped on ResetAll (e.g. privacy/proxy/binary config update)
	stopCh            chan struct{}
	stopped           bool
}

func NewSessionManager(cfg *config.Config, drivers ...AgentDriver) *SessionManager {
	dm := make(map[string]AgentDriver, len(drivers))
	for _, d := range drivers {
		if d != nil {
			dm[d.Engine()] = d
		}
	}
	baseCtx, baseCancel := context.WithCancel(context.Background())
	m := &SessionManager{
		cfg:               cfg,
		drivers:           dm,
		baseCtx:           baseCtx,
		baseCancel:        baseCancel,
		sessions:          make(map[string]*managedSession),
		standby:           make(map[string]*managedSession),
		inFlightStateless: make(map[*managedSession]struct{}),
		statelessStarts:   make(map[uint64]startEntry),
		starting:          make(map[string]chan struct{}),
		closing:           make(map[string]chan struct{}),
		warming:           make(map[string]startEntry),
		botEpoch:          make(map[string]uint64),
		stopCh:            make(chan struct{}),
	}
	go m.reapLoop()
	return m
}

func buildSessionKey(spec SessionSpec) string {
	return strings.Join([]string{
		spec.Engine,
		config.SanitizeBotID(spec.BotID),
		spec.ScopeKey,
		spec.RoleKey,
		spec.Access,
		fmt.Sprintf("owner=%t/restricted=%t", spec.IsOwner, spec.Restricted),
		spec.WorkDir,
		spec.WorkRoot,
		spec.Model,
		spec.Effort,
		fmt.Sprintf("fast=%t", spec.Fast),
		fmt.Sprintf("ephem=%t", spec.Ephemeral),
	}, "|")
}

func buildStandbyKey(spec SessionSpec) string {
	return strings.Join([]string{
		spec.Engine,
		config.SanitizeBotID(spec.BotID),
		spec.RoleKey,
		spec.Access,
		fmt.Sprintf("owner=%t/restricted=%t", spec.IsOwner, spec.Restricted),
		spec.WorkDir,
		spec.WorkRoot,
		spec.Model,
		spec.Effort,
		fmt.Sprintf("fast=%t", spec.Fast),
		fmt.Sprintf("ephem=%t", spec.Ephemeral),
	}, "|")
}

func (m *SessionManager) totalReservedLocked() int {
	return len(m.sessions) + len(m.standby) + len(m.inFlightStateless) + len(m.statelessStarts) + len(m.starting) + len(m.warming)
}

// detachAndRegisterCloseLocked removes ms from m.sessions (if still present) and atomically registers
// ms.closedCh as the teardown barrier for ms.key while holding m.mu.
func (m *SessionManager) detachAndRegisterCloseLocked(ms *managedSession) func() {
	if ms == nil {
		return nil
	}
	if ms.key != "" {
		if cur, ok := m.sessions[ms.key]; ok && cur == ms {
			delete(m.sessions, ms.key)
		}
		m.closing[ms.key] = ms.closedCh
		k := ms.key
		ch := ms.closedCh
		return func() {
			m.mu.Lock()
			if m.closing[k] == ch {
				delete(m.closing, k)
			}
			m.mu.Unlock()
		}
	}
	return nil
}

func (m *SessionManager) closeDetached(ms *managedSession, cleanup func()) {
	if ms == nil {
		return
	}
	ms.forceClose(cleanup)
}

func (m *SessionManager) reapLoop() {
	ticker := time.NewTicker(defaultReapInterval)
	defer ticker.Stop()
	for {
		select {
		case <-m.stopCh:
			return
		case <-ticker.C:
			m.reapIdle()
		}
	}
}

func (m *SessionManager) reapIdle() {
	now := time.Now()
	type victim struct {
		ms      *managedSession
		cleanup func()
	}
	var stale []victim

	m.mu.Lock()
	for _, ms := range m.sessions {
		if ms.tryAcquireTurn() {
			ms.metaMu.Lock()
			expired := ms.closed.Load() || !ms.sess.Alive() || (ms.idleTTL > 0 && now.Sub(ms.lastUsed) > ms.idleTTL)
			ms.metaMu.Unlock()
			if expired {
				cb := m.detachAndRegisterCloseLocked(ms)
				stale = append(stale, victim{ms: ms, cleanup: cb})
			}
			ms.releaseTurn()
		}
	}
	for k, ms := range m.standby {
		if ms.tryAcquireTurn() {
			ms.metaMu.Lock()
			expired := ms.closed.Load() || !ms.sess.Alive() || (ms.idleTTL > 0 && now.Sub(ms.lastUsed) > ms.idleTTL)
			ms.metaMu.Unlock()
			if expired {
				delete(m.standby, k)
				stale = append(stale, victim{ms: ms})
			}
			ms.releaseTurn()
		}
	}
	m.mu.Unlock()

	for _, v := range stale {
		m.closeDetached(v.ms, v.cleanup)
	}
}

// Prewarm starts a zero-token standby session in the background if capacity allows and one is not already warm.
func (m *SessionManager) Prewarm(ctx context.Context, spec SessionSpec) {
	m.prewarmInternal(ctx, spec, 0, 0, false)
}

func (m *SessionManager) prewarmInternal(ctx context.Context, spec SessionSpec, expectedGlobal, expectedBot uint64, checkEpoch bool) {
	drv, ok := m.drivers[spec.Engine]
	if !ok || strings.TrimSpace(spec.Binary) == "" {
		return
	}
	sbKey := buildStandbyKey(spec)
	botID := config.SanitizeBotID(spec.BotID)

	m.mu.Lock()
	if m.stopped {
		m.mu.Unlock()
		return
	}
	if checkEpoch && (m.globalEpoch != expectedGlobal || m.botEpoch[botID] != expectedBot) {
		m.mu.Unlock()
		return
	}
	if _, exists := m.warming[sbKey]; exists {
		m.mu.Unlock()
		return
	}
	if existing, exists := m.standby[sbKey]; exists && !existing.closed.Load() && existing.sess != nil && existing.sess.Alive() {
		m.mu.Unlock()
		return
	}
	if m.totalReservedLocked() >= defaultPoolMaxSessions-prewarmHeadroom {
		m.mu.Unlock()
		return
	}
	gEpoch := m.globalEpoch
	bEpoch := m.botEpoch[botID]
	warmCtx, warmCancel := context.WithTimeout(ctx, defaultPrewarmTimeout)
	m.nextStartID++
	warmID := m.nextStartID
	m.warming[sbKey] = startEntry{id: warmID, botID: botID, cancel: warmCancel}
	m.mu.Unlock()

	go func() {
		defer warmCancel()
		defer func() {
			m.mu.Lock()
			if cur, exists := m.warming[sbKey]; exists && cur.id == warmID {
				delete(m.warming, sbKey)
			}
			m.mu.Unlock()
		}()

		spec.NativeSession = ""
		sess, err := drv.StartSession(warmCtx, spec)
		if err != nil {
			return
		}
		ttl := spec.IdleTTL
		if ttl == 0 {
			ttl = defaultConsultIdleTTL
		}
		ms := newManagedSession("", sbKey, botID, "", spec.Engine, sess, spec.MaxTurns, ttl)

		m.mu.Lock()
		if m.stopped || m.globalEpoch != gEpoch || m.botEpoch[botID] != bEpoch || warmCtx.Err() != nil {
			m.mu.Unlock()
			ms.forceClose(nil)
			return
		}
		prev := m.standby[sbKey]
		m.standby[sbKey] = ms
		m.mu.Unlock()

		if prev != nil {
			prev.forceClose(nil)
		}
	}()
}

// ResetAll closes every active and standby session and bumps globalEpoch so late-finishing
// starts using outdated privacy/proxy/binary configs cannot enter the pool.
func (m *SessionManager) ResetAll() {
	type victim struct {
		ms      *managedSession
		cleanup func()
	}
	var all []victim
	var cancels []context.CancelFunc

	m.mu.Lock()
	m.globalEpoch++
	for _, ms := range m.sessions {
		cb := m.detachAndRegisterCloseLocked(ms)
		all = append(all, victim{ms: ms, cleanup: cb})
	}
	for k, ms := range m.standby {
		delete(m.standby, k)
		all = append(all, victim{ms: ms})
	}
	for ms := range m.inFlightStateless {
		delete(m.inFlightStateless, ms)
		all = append(all, victim{ms: ms})
	}
	for id, ent := range m.statelessStarts {
		delete(m.statelessStarts, id)
		cancels = append(cancels, ent.cancel)
	}
	for k, ent := range m.warming {
		delete(m.warming, k)
		cancels = append(cancels, ent.cancel)
	}
	m.mu.Unlock()

	for _, fn := range cancels {
		fn()
	}
	for _, v := range all {
		m.closeDetached(v.ms, v.cleanup)
	}
}

// CloseAll permanently stops the manager and terminates every active and standby session.
func (m *SessionManager) CloseAll() {
	type victim struct {
		ms      *managedSession
		cleanup func()
	}
	var all []victim
	var cancels []context.CancelFunc

	m.mu.Lock()
	if m.stopped {
		m.mu.Unlock()
		return
	}
	m.stopped = true
	m.globalEpoch++
	close(m.stopCh)
	m.baseCancel()
	for _, ms := range m.sessions {
		cb := m.detachAndRegisterCloseLocked(ms)
		all = append(all, victim{ms: ms, cleanup: cb})
	}
	for k, ms := range m.standby {
		delete(m.standby, k)
		all = append(all, victim{ms: ms})
	}
	for ms := range m.inFlightStateless {
		delete(m.inFlightStateless, ms)
		all = append(all, victim{ms: ms})
	}
	for id, ent := range m.statelessStarts {
		delete(m.statelessStarts, id)
		cancels = append(cancels, ent.cancel)
	}
	for k, ent := range m.warming {
		delete(m.warming, k)
		cancels = append(cancels, ent.cancel)
	}
	m.mu.Unlock()

	for _, fn := range cancels {
		fn()
	}
	for _, v := range all {
		m.closeDetached(v.ms, v.cleanup)
	}
}

// CloseBot terminates all active and standby sessions belonging to a specific bot
// and bumps botEpoch so any concurrent start/prewarm for that bot is rejected on completion.
func (m *SessionManager) CloseBot(botID string) {
	id := config.SanitizeBotID(botID)
	type victim struct {
		ms      *managedSession
		cleanup func()
	}
	var victims []victim
	var cancels []context.CancelFunc

	m.mu.Lock()
	m.botEpoch[id]++
	for _, ms := range m.sessions {
		if ms.botID == id {
			cb := m.detachAndRegisterCloseLocked(ms)
			victims = append(victims, victim{ms: ms, cleanup: cb})
		}
	}
	for k, ms := range m.standby {
		if ms.botID == id {
			delete(m.standby, k)
			victims = append(victims, victim{ms: ms})
		}
	}
	for ms := range m.inFlightStateless {
		if ms.botID == id {
			delete(m.inFlightStateless, ms)
			victims = append(victims, victim{ms: ms})
		}
	}
	for sid, ent := range m.statelessStarts {
		if ent.botID == id {
			delete(m.statelessStarts, sid)
			cancels = append(cancels, ent.cancel)
		}
	}
	for k, ent := range m.warming {
		if ent.botID == id {
			delete(m.warming, k)
			cancels = append(cancels, ent.cancel)
		}
	}
	m.mu.Unlock()

	for _, fn := range cancels {
		fn()
	}
	for _, v := range victims {
		m.closeDetached(v.ms, v.cleanup)
	}
}

// HasLiveSession reports whether an active, reusable in-memory session is currently alive
// for the exact boundary key so callers know whether prior turns are already in memory.
func (m *SessionManager) HasLiveSession(spec SessionSpec) bool {
	if strings.TrimSpace(spec.ScopeKey) == "" {
		return false
	}
	key := buildSessionKey(spec)
	m.mu.Lock()
	ms, ok := m.sessions[key]
	m.mu.Unlock()
	if !ok || ms == nil || ms.closed.Load() || ms.sess == nil || !ms.sess.Alive() {
		return false
	}
	if spec.NativeSession != "" {
		if curSID := ms.sess.CurrentSessionID(); curSID != "" && curSID != spec.NativeSession {
			return false
		}
	}
	ms.metaMu.Lock()
	reachedCap := ms.maxTurns > 0 && ms.turns >= ms.maxTurns
	ms.metaMu.Unlock()
	return !reachedCap
}

// 按完整作用域或会话前缀关闭执行器。
func (m *SessionManager) closeScope(botID, prefix string, exact bool) {
	id := config.SanitizeBotID(botID)
	type victim struct {
		ms      *managedSession
		cleanup func()
	}
	var victims []victim

	m.mu.Lock()
	for _, ms := range m.sessions {
		if ms.botID == id && (ms.scopeKey == prefix || (!exact && strings.HasPrefix(ms.scopeKey, prefix))) {
			cb := m.detachAndRegisterCloseLocked(ms)
			victims = append(victims, victim{ms: ms, cleanup: cb})
		}
	}
	m.mu.Unlock()

	for _, v := range victims {
		m.closeDetached(v.ms, v.cleanup)
	}
}

// evictOneIdleLocked removes one idle standby or active session when the pool is at capacity.
// Caller must hold m.mu; returned victim must be closed after releasing m.mu.
func (m *SessionManager) evictOneIdleLocked() (*managedSession, func()) {
	if m.totalReservedLocked() < defaultPoolMaxSessions {
		return nil, nil
	}
	var oldestStandbyKey string
	var oldestStandby *managedSession
	var oldestStandbyTime time.Time
	for k, ms := range m.standby {
		if ms.tryAcquireTurn() {
			ms.metaMu.Lock()
			lu := ms.lastUsed
			ms.metaMu.Unlock()
			if oldestStandby == nil || lu.Before(oldestStandbyTime) {
				if oldestStandby != nil {
					oldestStandby.releaseTurn()
				}
				oldestStandby = ms
				oldestStandbyKey = k
				oldestStandbyTime = lu
			} else {
				ms.releaseTurn()
			}
		}
	}
	if oldestStandby != nil {
		delete(m.standby, oldestStandbyKey)
		oldestStandby.releaseTurn()
		return oldestStandby, nil
	}

	var oldest *managedSession
	var oldestTime time.Time
	for _, ms := range m.sessions {
		if ms.tryAcquireTurn() {
			ms.metaMu.Lock()
			lu := ms.lastUsed
			ms.metaMu.Unlock()
			if oldest == nil || lu.Before(oldestTime) {
				if oldest != nil {
					oldest.releaseTurn()
				}
				oldest = ms
				oldestTime = lu
			} else {
				ms.releaseTurn()
			}
		}
	}
	if oldest != nil {
		cb := m.detachAndRegisterCloseLocked(oldest)
		oldest.releaseTurn()
		return oldest, cb
	}
	return nil, nil
}

// acquire returns a locked (turn-acquired) managedSession for key, serializing concurrent cold starts
// and waiting for any in-flight teardown on the same key.
func (m *SessionManager) acquire(ctx context.Context, key, sbKey string, spec SessionSpec) (*managedSession, bool, error) {
	botID := config.SanitizeBotID(spec.BotID)

	for {
		if ctx.Err() != nil {
			return nil, false, ctx.Err()
		}

		m.mu.Lock()
		if m.stopped {
			m.mu.Unlock()
			return nil, false, fmt.Errorf("session manager closed")
		}

		// Wait if the same key is currently closing or starting (atomic under m.mu).
		if closeCh := m.closing[key]; closeCh != nil {
			m.mu.Unlock()
			select {
			case <-closeCh:
				continue
			case <-ctx.Done():
				return nil, false, ctx.Err()
			}
		}
		if startCh := m.starting[key]; startCh != nil {
			m.mu.Unlock()
			select {
			case <-startCh:
				continue
			case <-ctx.Done():
				return nil, false, ctx.Err()
			}
		}

		// 1. Check existing active session for this exact boundary key.
		if ms, ok := m.sessions[key]; ok {
			m.mu.Unlock()
			if err := ms.acquireTurn(ctx); err != nil {
				return nil, false, err
			}
			curSID := ""
			if ms.sess != nil {
				curSID = ms.sess.CurrentSessionID()
			}
			ms.metaMu.Lock()
			reachedCap := ms.maxTurns > 0 && ms.turns >= ms.maxTurns
			ms.metaMu.Unlock()

			needReplace := ms.closed.Load() ||
				ms.sess == nil ||
				!ms.sess.Alive() ||
				reachedCap ||
				(spec.NativeSession != "" && curSID != "" && curSID != spec.NativeSession)
			if !needReplace {
				ms.metaMu.Lock()
				ms.lastUsed = time.Now()
				ms.metaMu.Unlock()
				return ms, true, nil
			}
			m.mu.Lock()
			cb := m.detachAndRegisterCloseLocked(ms)
			m.mu.Unlock()
			ms.releaseTurn()
			m.closeDetached(ms, cb)
			continue
		}

		// 首次调用可领取权限和持久化模式完全相同的空会话。按原生 ID 恢复必须独立启动。
		canClaimStandby := spec.NativeSession == "" && (spec.Ephemeral || spec.Restricted && spec.Access == "consult")
		if canClaimStandby {
			if sb, ok := m.standby[sbKey]; ok {
				delete(m.standby, sbKey)
				if !sb.closed.Load() && sb.sess != nil && sb.sess.Alive() {
					sb.key = key
					sb.scopeKey = spec.ScopeKey
					sb.metaMu.Lock()
					sb.maxTurns = spec.MaxTurns
					sb.idleTTL = spec.IdleTTL
					sb.lastUsed = time.Now()
					sb.metaMu.Unlock()
					// Claim turn slot synchronously while still holding m.mu so no concurrent caller steals first turn.
					_ = sb.tryAcquireTurn()
					m.sessions[key] = sb
					m.mu.Unlock()
					return sb, true, nil
				}
				m.mu.Unlock()
				sb.forceClose(nil)
				continue
			}
		}

		// 3. Reserve singleflight startup slot for this key under m.mu.
		drv, ok := m.drivers[spec.Engine]
		if !ok {
			m.mu.Unlock()
			return nil, false, fmt.Errorf("未注册引擎 %q 的常驻会话驱动", spec.Engine)
		}
		evictMS, evictCB := m.evictOneIdleLocked()
		startCh := make(chan struct{})
		m.starting[key] = startCh
		gEpoch := m.globalEpoch
		bEpoch := m.botEpoch[botID]
		m.mu.Unlock()

		if evictMS != nil {
			go m.closeDetached(evictMS, evictCB)
		}

		sess, err := drv.StartSession(ctx, spec)
		if err != nil {
			m.mu.Lock()
			delete(m.starting, key)
			close(startCh)
			m.mu.Unlock()
			return nil, false, err
		}

		ttl := spec.IdleTTL
		if ttl == 0 {
			ttl = defaultWorkIdleTTL
		}
		ms := newManagedSession(key, sbKey, botID, spec.ScopeKey, spec.Engine, sess, spec.MaxTurns, ttl)
		_ = ms.tryAcquireTurn()

		m.mu.Lock()
		delete(m.starting, key)
		staleEpoch := m.stopped || m.globalEpoch != gEpoch || m.botEpoch[botID] != bEpoch || ctx.Err() != nil
		if staleEpoch {
			close(startCh)
			m.mu.Unlock()
			ms.releaseTurn()
			ms.forceClose(nil)
			if ctx.Err() != nil {
				return nil, false, ctx.Err()
			}
			return nil, false, fmt.Errorf("会话在启动期间因配置变更或机器人停用被取消")
		}
		m.sessions[key] = ms
		close(startCh)
		m.mu.Unlock()
		return ms, false, nil
	}
}

// Run executes a single turn through the persistent session substrate, handling deadlock-free teardown,
// soft cancellation on timeout/stop, strict terminal semantics, and safe retry (never replaying sent writes).
func (m *SessionManager) Run(parentCtx context.Context, runCtx context.Context, spec SessionSpec, in TurnInput) RunResult {
	t0 := time.Now()
	res := RunResult{
		Engine: spec.Engine,
		Model:  spec.Model,
	}
	if spec.IdleTTL == 0 {
		if spec.Access == "consult" {
			spec.IdleTTL = defaultConsultIdleTTL
		} else {
			spec.IdleTTL = defaultWorkIdleTTL
		}
	}
	if spec.Stateless || (strings.TrimSpace(spec.ScopeKey) == "" && strings.TrimSpace(spec.NativeSession) == "") {
		spec.Stateless = true
		spec.NativeSession = ""
		return m.runStateless(parentCtx, runCtx, t0, spec, in)
	}
	if strings.TrimSpace(spec.ScopeKey) == "" {
		spec.ScopeKey = "sid:" + spec.NativeSession
	}
	key := buildSessionKey(spec)
	sbKey := buildStandbyKey(spec)

	for attempt := 0; attempt < 2; attempt++ {
		ms, reused, err := m.acquire(runCtx, key, sbKey, spec)
		if err != nil {
			res.DurationMs = time.Since(t0).Milliseconds()
			if parentCtx.Err() == context.Canceled {
				res.ErrorText = "任务已手动取消"
			} else if runCtx.Err() == context.DeadlineExceeded {
				res.ErrorText = "等待或启动常驻会话超时"
			} else {
				res.ErrorText = fmt.Sprintf("%s 启动失败: %v", spec.Engine, err)
			}
			return res
		}

		out, turnErr := ms.sess.SendTurn(runCtx, in)
		res.ResumeRejected = spec.Engine == config.EngineCodex && spec.NativeSession != "" && turnErr != nil && !out.RequestSent && strings.Contains(out.ErrText, "resume")
		if runCtx.Err() != nil {
			cancelCtx, cancel := context.WithTimeout(context.Background(), defaultCancelGrace)
			cErr := ms.sess.CancelTurn(cancelCtx)
			cancel()

			keepAlive := cErr == nil && !errors.Is(cErr, ErrCancelUnsupported) && !ms.closed.Load() && ms.sess.Alive()
			if keepAlive {
				ms.metaMu.Lock()
				ms.lastUsed = time.Now()
				ms.metaMu.Unlock()
				ms.releaseTurn()
			} else {
				m.mu.Lock()
				cb := m.detachAndRegisterCloseLocked(ms)
				m.mu.Unlock()
				ms.releaseTurn()
				m.closeDetached(ms, cb)
			}

			res.DurationMs = time.Since(t0).Milliseconds()
			if sid := strings.TrimSpace(out.NativeSessionID); sid != "" {
				res.NativeSession = sid
				res.SessionID = fmt.Sprintf("direct:%s:%s", spec.Engine, sid)
			}
			if parentCtx.Err() == context.Canceled {
				res.ErrorText = "任务已手动取消"
			} else {
				timeoutSec := int(time.Since(t0).Seconds())
				if timeoutSec <= 0 {
					timeoutSec = 1
				}
				res.ErrorText = fmt.Sprintf("执行超时（超过 %ds）", timeoutSec)
				if partial := RedactSecrets(strings.TrimSpace(out.Reply), m.cfg); partial != "" {
					res.ReplyText = partial + fmt.Sprintf("\n\n[执行超时（超过 %ds），以上为已输出内容]", timeoutSec)
				}
			}
			return res
		}

		if out.ProcessDead || turnErr != nil {
			m.mu.Lock()
			cb := m.detachAndRegisterCloseLocked(ms)
			m.mu.Unlock()
			ms.releaseTurn()
			m.closeDetached(ms, cb)

			// Only transparently respawn if the dead process failed BEFORE the prompt was sent
			// (never replay a turn that may already have caused side effects, and never mask native resume failures).
			if reused && attempt == 0 && !out.RequestSent && runCtx.Err() == nil && spec.NativeSession == "" && !IsStaleSessionError(out.ErrText) {
				continue
			}
			errMsg := strings.TrimSpace(out.ErrText)
			if errMsg == "" && turnErr != nil {
				errMsg = turnErr.Error()
			}
			if errMsg == "" {
				errMsg = fmt.Sprintf("%s 进程提前退出", spec.Engine)
			}
			if len(errMsg) > 600 {
				errMsg = errMsg[:600]
			}
			res.DurationMs = time.Since(t0).Milliseconds()
			if sid := strings.TrimSpace(out.NativeSessionID); sid != "" {
				res.NativeSession = sid
				res.SessionID = fmt.Sprintf("direct:%s:%s", spec.Engine, sid)
			}
			if partial := RedactSecrets(strings.TrimSpace(out.Reply), m.cfg); partial != "" {
				res.ReplyText = partial
			}
			res.ErrorText = fmt.Sprintf("%s 执行失败: %s", spec.Engine, errMsg)
			return res
		}

		ms.metaMu.Lock()
		ms.turns++
		ms.lastUsed = time.Now()
		reachedCap := ms.maxTurns > 0 && ms.turns >= ms.maxTurns
		ms.metaMu.Unlock()

		sid := strings.TrimSpace(out.NativeSessionID)
		if sid == "" {
			sid = ms.sess.CurrentSessionID()
		}
		if sid == "" {
			sid = spec.NativeSession
		}

		if reachedCap || out.Interrupted {
			m.mu.Lock()
			cb := m.detachAndRegisterCloseLocked(ms)
			m.mu.Unlock()
			ms.releaseTurn()
			m.closeDetached(ms, cb)
		} else {
			ms.releaseTurn()
		}

		res.DurationMs = time.Since(t0).Milliseconds()
		res.NativeSession = sid
		if sid != "" {
			res.SessionID = fmt.Sprintf("direct:%s:%s", spec.Engine, sid)
		}

		// Strict terminal semantics: any error or interrupted status must NEVER report OK=true
		// even if partial reply text was already streamed.
		if out.Interrupted {
			if partial := RedactSecrets(strings.TrimSpace(out.Reply), m.cfg); partial != "" {
				res.ReplyText = partial
			}
			res.ErrorText = "任务已中断"
			return res
		}
		if strings.TrimSpace(out.ErrText) != "" {
			errMsg := strings.TrimSpace(out.ErrText)
			if len(errMsg) > 600 {
				errMsg = errMsg[:600]
			}
			if partial := RedactSecrets(strings.TrimSpace(out.Reply), m.cfg); partial != "" {
				res.ReplyText = partial
			}
			res.ErrorText = fmt.Sprintf("%s 返回错误: %s", spec.Engine, errMsg)
			return res
		}

		res.Usage = out.Usage
		res.ReplyText = RedactSecrets(strings.TrimSpace(out.Reply), m.cfg)
		res.OK = true
		return res
	}

	res.DurationMs = time.Since(t0).Milliseconds()
	res.ErrorText = fmt.Sprintf("%s 会话重建失败", spec.Engine)
	return res
}

// acquireStateless claims a zero-history standby process (or starts a fresh one) and tracks it in
// m.inFlightStateless / m.statelessStarts so CloseBot / ResetAll / CloseAll can always terminate it cleanly.
func (m *SessionManager) acquireStateless(ctx context.Context, sbKey string, spec SessionSpec, gEpoch, bEpoch uint64) (*managedSession, bool, error) {
	botID := config.SanitizeBotID(spec.BotID)
	for {
		if ctx.Err() != nil {
			return nil, false, ctx.Err()
		}
		m.mu.Lock()
		if m.stopped {
			m.mu.Unlock()
			return nil, false, fmt.Errorf("session manager closed")
		}
		if m.globalEpoch != gEpoch || m.botEpoch[botID] != bEpoch {
			m.mu.Unlock()
			return nil, false, fmt.Errorf("无状态会话因配置变更或机器人停用被取消")
		}
		if sb, ok := m.standby[sbKey]; ok {
			delete(m.standby, sbKey)
			if !sb.closed.Load() && sb.sess != nil && sb.sess.Alive() {
				sb.metaMu.Lock()
				sb.idleTTL = spec.IdleTTL
				sb.lastUsed = time.Now()
				sb.metaMu.Unlock()
				m.inFlightStateless[sb] = struct{}{}
				m.mu.Unlock()
				return sb, true, nil
			}
			m.mu.Unlock()
			sb.forceClose(nil)
			continue
		}

		drv, ok := m.drivers[spec.Engine]
		if !ok {
			m.mu.Unlock()
			return nil, false, fmt.Errorf("未注册引擎 %q 的常驻会话驱动", spec.Engine)
		}
		evictMS, evictCB := m.evictOneIdleLocked()
		startCtx, startCancel := context.WithCancel(ctx)
		m.nextStartID++
		startID := m.nextStartID
		m.statelessStarts[startID] = startEntry{id: startID, botID: botID, cancel: startCancel}
		m.mu.Unlock()

		if evictMS != nil {
			go m.closeDetached(evictMS, evictCB)
		}

		sess, err := drv.StartSession(startCtx, spec)
		startCancel()
		if err != nil {
			m.mu.Lock()
			delete(m.statelessStarts, startID)
			m.mu.Unlock()
			return nil, false, err
		}
		ms := newManagedSession("", sbKey, botID, "", spec.Engine, sess, 0, spec.IdleTTL)

		m.mu.Lock()
		delete(m.statelessStarts, startID)
		if m.stopped || m.globalEpoch != gEpoch || m.botEpoch[botID] != bEpoch || ctx.Err() != nil {
			m.mu.Unlock()
			ms.forceClose(nil)
			if ctx.Err() != nil {
				return nil, false, ctx.Err()
			}
			return nil, false, fmt.Errorf("无状态会话在启动期间因配置变更或机器人停用被取消")
		}
		m.inFlightStateless[ms] = struct{}{}
		m.mu.Unlock()
		return ms, false, nil
	}
}

// finishStateless removes ms from inFlightStateless and either returns a clean reusable process
// (e.g. Codex app-server after thread/unsubscribe outside m.mu) to m.standby[sbKey] or terminates it.
func (m *SessionManager) finishStateless(ms *managedSession, sbKey, botID string, gEpoch, bEpoch uint64, allowReturn bool) {
	if ms == nil {
		return
	}

	m.mu.Lock()
	canTryRecycle := allowReturn &&
		!m.stopped &&
		m.globalEpoch == gEpoch &&
		m.botEpoch[botID] == bEpoch &&
		!ms.closed.Load() &&
		ms.sess != nil &&
		ms.sess.SupportsStatelessReuse() &&
		m.standby[sbKey] == nil
	if !canTryRecycle {
		delete(m.inFlightStateless, ms)
		m.mu.Unlock()
		ms.forceClose(nil)
		return
	}
	// Keep ms in inFlightStateless while ResetStateless RPC runs outside m.mu so any concurrent
	// CloseBot / ResetAll / CloseAll immediately terminates ms and unblocks the RPC.
	m.mu.Unlock()

	resetCtx, cancel := context.WithTimeout(context.Background(), defaultResetGrace)
	resetOK := ms.sess.ResetStateless(resetCtx)
	cancel()

	m.mu.Lock()
	delete(m.inFlightStateless, ms)
	if resetOK &&
		!m.stopped &&
		m.globalEpoch == gEpoch &&
		m.botEpoch[botID] == bEpoch &&
		!ms.closed.Load() &&
		ms.sess != nil &&
		ms.sess.Alive() &&
		m.standby[sbKey] == nil {
		ms.metaMu.Lock()
		ms.lastUsed = time.Now()
		ms.metaMu.Unlock()
		m.standby[sbKey] = ms
		m.mu.Unlock()
		return
	}
	m.mu.Unlock()
	ms.forceClose(nil)
}

// runStateless executes a single zero-history turn uniformly across all three engines:
//   - Codex: claims warm standby, runs in a fresh ephemeral thread, unsubscribes/resets thread state
//     and returns the live process to standby.
//   - AGY / Claude: claims zero-history standby, immediately rolls a background replenishment if AutoReplenish is set,
//     and closes the consumed process after the turn so zero history ever leaks to subsequent calls.
func (m *SessionManager) runStateless(parentCtx, runCtx context.Context, t0 time.Time, spec SessionSpec, in TurnInput) RunResult {
	res := RunResult{
		Engine: spec.Engine,
		Model:  spec.Model,
	}
	sbKey := buildStandbyKey(spec)
	botID := config.SanitizeBotID(spec.BotID)

	// Pin (globalEpoch, botEpoch) once so retry attempt 1 or AutoReplenish never resurrects a process
	// after a concurrent CloseBot / ResetAll.
	m.mu.Lock()
	if m.stopped {
		m.mu.Unlock()
		res.DurationMs = time.Since(t0).Milliseconds()
		res.ErrorText = "session manager closed"
		return res
	}
	gEpoch := m.globalEpoch
	bEpoch := m.botEpoch[botID]
	m.mu.Unlock()

	for attempt := 0; attempt < 2; attempt++ {
		ms, reused, err := m.acquireStateless(runCtx, sbKey, spec, gEpoch, bEpoch)
		if err != nil {
			res.DurationMs = time.Since(t0).Milliseconds()
			if parentCtx.Err() == context.Canceled {
				res.ErrorText = "任务已手动取消"
			} else if runCtx.Err() == context.DeadlineExceeded {
				res.ErrorText = "等待或启动无状态会话超时"
			} else {
				res.ErrorText = fmt.Sprintf("%s 启动失败: %v", spec.Engine, err)
			}
			return res
		}

		// For single-session CLIs (SupportsStatelessReuse() == false), kick off rolling standby
		// replenishment in parallel with this turn when AutoReplenish is enabled.
		inProcessReusable := ms.sess.SupportsStatelessReuse()
		if !inProcessReusable && spec.AutoReplenish {
			m.prewarmInternal(m.baseCtx, spec, gEpoch, bEpoch, true)
		}

		out, turnErr := ms.sess.SendTurn(runCtx, in)
		if runCtx.Err() != nil {
			cancelCtx, cancel := context.WithTimeout(context.Background(), defaultCancelGrace)
			cErr := ms.sess.CancelTurn(cancelCtx)
			cancel()

			keepAlive := inProcessReusable && cErr == nil && !errors.Is(cErr, ErrCancelUnsupported) && !ms.closed.Load() && ms.sess.Alive()
			m.finishStateless(ms, sbKey, botID, gEpoch, bEpoch, keepAlive)

			res.DurationMs = time.Since(t0).Milliseconds()
			if sid := strings.TrimSpace(out.NativeSessionID); sid != "" {
				res.NativeSession = sid
				res.SessionID = fmt.Sprintf("direct:%s:%s", spec.Engine, sid)
			}
			if parentCtx.Err() == context.Canceled {
				res.ErrorText = "任务已手动取消"
			} else {
				timeoutSec := int(time.Since(t0).Seconds())
				if timeoutSec <= 0 {
					timeoutSec = 1
				}
				res.ErrorText = fmt.Sprintf("执行超时（超过 %ds）", timeoutSec)
				if partial := RedactSecrets(strings.TrimSpace(out.Reply), m.cfg); partial != "" {
					res.ReplyText = partial + fmt.Sprintf("\n\n[执行超时（超过 %ds），以上为已输出内容]", timeoutSec)
				}
			}
			return res
		}

		if out.ProcessDead || turnErr != nil {
			m.finishStateless(ms, sbKey, botID, gEpoch, bEpoch, false)
			if reused && attempt == 0 && !out.RequestSent && runCtx.Err() == nil {
				continue
			}
			errMsg := strings.TrimSpace(out.ErrText)
			if errMsg == "" && turnErr != nil {
				errMsg = turnErr.Error()
			}
			if errMsg == "" {
				errMsg = fmt.Sprintf("%s 进程提前退出", spec.Engine)
			}
			if len(errMsg) > 600 {
				errMsg = errMsg[:600]
			}
			res.DurationMs = time.Since(t0).Milliseconds()
			if sid := strings.TrimSpace(out.NativeSessionID); sid != "" {
				res.NativeSession = sid
				res.SessionID = fmt.Sprintf("direct:%s:%s", spec.Engine, sid)
			}
			if partial := RedactSecrets(strings.TrimSpace(out.Reply), m.cfg); partial != "" {
				res.ReplyText = partial
			}
			res.ErrorText = fmt.Sprintf("%s 执行失败: %s", spec.Engine, errMsg)
			return res
		}

		cleanDone := !out.Interrupted && strings.TrimSpace(out.ErrText) == ""
		m.finishStateless(ms, sbKey, botID, gEpoch, bEpoch, inProcessReusable && cleanDone)

		res.DurationMs = time.Since(t0).Milliseconds()
		if sid := strings.TrimSpace(out.NativeSessionID); sid != "" {
			res.NativeSession = sid
			res.SessionID = fmt.Sprintf("direct:%s:%s", spec.Engine, sid)
		}
		if out.Interrupted {
			if partial := RedactSecrets(strings.TrimSpace(out.Reply), m.cfg); partial != "" {
				res.ReplyText = partial
			}
			res.ErrorText = "任务已中断"
			return res
		}
		if strings.TrimSpace(out.ErrText) != "" {
			errMsg := strings.TrimSpace(out.ErrText)
			if len(errMsg) > 600 {
				errMsg = errMsg[:600]
			}
			if partial := RedactSecrets(strings.TrimSpace(out.Reply), m.cfg); partial != "" {
				res.ReplyText = partial
			}
			res.ErrorText = fmt.Sprintf("%s 返回错误: %s", spec.Engine, errMsg)
			return res
		}

		res.Usage = out.Usage
		res.ReplyText = RedactSecrets(strings.TrimSpace(out.Reply), m.cfg)
		res.OK = true
		return res
	}

	res.DurationMs = time.Since(t0).Milliseconds()
	res.ErrorText = fmt.Sprintf("%s 无状态会话重建失败", spec.Engine)
	return res
}
