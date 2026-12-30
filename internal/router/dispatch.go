package router

import (
	"context"
	"crypto/sha256"
	"fmt"
	"log"
	"strings"

	"github.com/agent-bridge/bot-hub/internal/agent"
	"github.com/agent-bridge/bot-hub/internal/config"
	"github.com/agent-bridge/bot-hub/internal/executor"
	"github.com/agent-bridge/bot-hub/internal/im"
	"github.com/agent-bridge/bot-hub/internal/session"
	"github.com/agent-bridge/bot-hub/internal/store"
)

// 任一身份、权限、执行目录、角色或模型变化都会得到不同的绑定。禁止从 CLI 的“最近会话”推断。
func (r *Router) nativeKey(bot config.BotConfig, msg im.IncomingMessage, req executor.RunRequest) string {
	key := []string{
		bot.Platform, bot.AppID, bot.BotID, bot.OwnerOpenID, bot.ConsultProject,
		msg.ChatID, msg.ChatType, msg.SenderType, msg.SenderOpenID, msg.ConversationID,
		req.SessionKey, req.WorkDir, req.WorkRoot, req.Access, req.Engine, req.Model, req.Effort, req.RoleKey,
		fmt.Sprint(req.Fast, req.IsOwner, req.Restricted, bot.EnableRead, bot.EnableWrite),
		strings.Join(r.cfg.ExecutionPrivacyPaths(), "\n"), fmt.Sprint(r.cfg.BinariesSnapshot()),
	}
	return fmt.Sprintf("%x", sha256.Sum256([]byte(strings.Join(key, "\x00"))))
}

// 两种入口共用同一个执行计划。机器人关联工作记录，个人托管在代发原文后才提交会话绑定。
type workRun struct {
	in         agent.Input
	msg        im.IncomingMessage
	base       executor.RunRequest
	approval   string
	item       *store.WorkItem
	turn       *activeTurn
	progress   *im.Progress
	draft      *session.Binding
	beforeWork func(engine, modelLabel string) error
}

func (r *Router) newWork(bot config.BotConfig, msg im.IncomingMessage, in agent.Input, access, approval string, item *store.WorkItem) workRun {
	var rc map[string]any
	if item != nil {
		rc = item.RawContext
	}
	eng, mdl, eff, fast := resolveSessionModel(bot, access, rc)
	req := executor.RunRequest{
		BotID: bot.BotID, ChatID: msg.ChatID, ChatType: msg.ChatType, Engine: eng, Model: mdl, Effort: eff, Fast: fast,
		Access: access, IsOwner: !in.Personal && in.IsOwner, WorkRoot: bot.WorkspaceRoot, WorkDir: bot.WorkspaceRoot,
		Images: im.ImagePaths(in.Attachments), Timeout: r.workTimeout(),
	}
	if in.Personal {
		req.SessionKey = "personal:work:" + msg.ConversationID
	} else if item != nil {
		req.SessionKey = fmt.Sprintf("%sactor:%s:access:%s:owner:%t", workScopePrefix(msg.ChatID, item.WorkID), msg.SenderOpenID, access, req.IsOwner)
		req.RoleKey = bot.RoleKey()
	}
	return workRun{base: req, in: in, msg: msg, approval: approval, item: item}
}

func (r *Router) dispatch(ctx context.Context, bot config.BotConfig, work workRun) (executor.RunResult, string) {
	sessions := r.store.Sessions
	in, msg, base := work.in, work.msg, work.base
	turn, w, approval, progress := work.turn, work.item, work.approval, work.progress
	sid := msg.ConversationID

	fail := func(reason string) executor.RunResult {
		return executor.RunResult{ErrorText: reason, ReplyText: reason}
	}
	if in.External || !in.MatchesMain(bot) || msg.SenderOpenID == "" || strings.TrimSpace(base.WorkRoot) == "" || (base.Access != "read" && base.Access != "write") ||
		(base.Access == "read" && !bot.EnableRead) || (base.Access == "write" && (!bot.EnableWrite || !base.IsOwner && approval == "")) ||
		(in.Personal && (work.beforeWork == nil || w != nil || base.IsOwner)) || (!in.Personal && w == nil) {
		return fail("当前没有相应的工作权限。"), "工作范围无效"
	}
	scope := in.Main.Scope
	if in.Main.Store != sessions || in.Main.ID != sid || in.Main.MessageID != msg.MessageID ||
		(work.draft != nil && work.draft.ConversationID != sid) {
		return fail("工作会话不匹配。"), "工作会话不匹配"
	}
	if len(msg.RelayTargets) > 0 {
		return r.relay(ctx, bot, work)
	}
	release, err := r.AcquireLane(ctx, base.Access)
	if err != nil {
		return fail("等待执行时结束。"), "等待执行时结束"
	}
	defer release()
	allowed := func() bool {
		if ctx.Err() != nil || (!in.Personal && r.isRecalled(msg.MessageID)) {
			return false
		}
		current, ok := r.cfg.BotByID(bot.BotID)
		if !ok || !current.IsEnabled() || current.Platform != bot.Platform || current.AppID != bot.AppID ||
			current.ConsultProject != bot.ConsultProject || current.WorkspaceRoot != bot.WorkspaceRoot ||
			current.OwnerOpenID != bot.OwnerOpenID || current.EnableRead != bot.EnableRead || current.EnableWrite != bot.EnableWrite ||
			(!in.Personal && current.RoleKey() != bot.RoleKey()) {
			return false
		}
		c, err := sessions.Get(scope, sid)
		return err == nil && c != nil && !c.Archived
	}
	// 每个入口按原身份复查审批。托管回调同时确认原消息未撤回、本人尚未接手。
	authorize := func() error {
		if !allowed() {
			return fmt.Errorf("任务已取消或执行范围已变更")
		}
		if in.Personal {
			return work.beforeWork(base.Engine, formatModelLabel(base.Engine, base.Model, base.Effort, base.Fast))
		}
		if base.Access == "write" && !base.IsOwner && !r.validApproval(approval, bot, msg, w, w.WorkID == store.WriteWorkID(approval)) {
			return fmt.Errorf("写入审批已失效")
		}
		return nil
	}
	if err := authorize(); err != nil {
		return fail(err.Error()), err.Error()
	}
	var note string
	run := func(ctx context.Context, stage, prev string) executor.RunResult {
		if !allowed() {
			return fail("当前请求或执行范围已变更，未继续操作。")
		}
		req := base
		auth := approval
		access := stage
		if stage == "inspect" || stage == "verify" {
			access = "read"
			auth = ""
			req.Access = "read"
			req.Engine, req.Model, req.Effort, req.Fast = resolveSessionModel(bot, "read", nil)
			req.SessionKey = ""
			req.Stateless = true
		}
		if access == "read" && !bot.EnableRead {
			return fail("当前未启用只读能力。")
		}
		req.PersistSession = !req.Stateless && (access == "read" || base.IsOwner && approval == "")
		if in.Personal {
			req.PersistSession = req.PersistSession && work.draft != nil
			req.Stateless = !req.PersistSession
		}
		key := r.nativeKey(bot, msg, req)
		var after float64
		if req.PersistSession {
			req.SessionKey += ":binding:" + key
			if in.Personal {
				// 原生会话可能接收未送出的草稿，不能跨草稿复用存活进程。
				d := work.draft
				if d.Key != key {
					d.Key, d.NativeID = key, ""
				}
				req.NativeSession = d.NativeID
				if req.NativeSession == "" && d.WorkID != "" {
					id, e := sessions.TakePersonalBinding(d.ConversationID, d.WorkID, key)
					if e != nil {
						return fail("无法核对上一轮已送达的记录。")
					}
					req.NativeSession = id
				}
				req.SessionKey += ":" + store.NewRecordID()
				defer r.exec.CloseScope(bot.BotID, req.SessionKey)
			} else {
				b, e := sessions.LoadBinding(sid, w.WorkID, key)
				if e != nil {
					return fail("原生会话归属无法确认，本轮未执行。")
				}
				req.NativeSession = b.NativeID
				if b.NativeID == "" {
					r.exec.CloseScope(bot.BotID, req.SessionKey)
				} else if access == "read" && r.exec.HasLiveWorkSession(req) {
					after = b.SyncedAt
				}
			}
		}
		if access == "write" {
			if base.Access != "write" {
				return fail("缺少本轮写入授权。")
			}
			if w != nil {
				if err := sessions.Invalidate("", w.WorkID); err != nil {
					return fail("原执行环境无法安全失效，写入未启动。")
				}
				r.exec.CloseScopePrefix(bot.BotID, workScopePrefix(msg.ChatID, w.WorkID))
			}
		}
		if progress != nil {
			progress.Stage(map[string]string{"inspect": "reviewing", "verify": "verifying", "write": "writing", "read": "working"}[stage])
			req.OnProgress = progress.Stage
			if progress.CanPreview() && !in.Personal && !msg.InspectFirst && !msg.VerifyAfter && approval == "" {
				req.OnAnswer = progress.Preview
			}
		}
		if turn != nil && approval == "" && (stage == "read" || stage == "write" && base.IsOwner) {
			req.OnSteer = func(send executor.Steer) {
				r.runMu.Lock()
				defer r.runMu.Unlock()
				turn.steerAccess = access
				turn.steer = nil
				if send != nil {
					turn.steer = func(c context.Context, text string, images []string) executor.SteerStatus {
						if !allowed() || ctx.Err() != nil {
							return executor.SteerRejected
						}
						return send(c, text, images)
					}
				}
			}
		}
		execute := func() executor.RunResult {
			history, e := sessions.Delta(scope, sid, in.ActiveWorkID, in.Text, after)
			if e != nil {
				return fail("原会话历史无法核对，已暂停。")
			}
			if w != nil {
				if h, _ := w.RawContext["handoff_return_note"].(string); h != "" {
					history += "\n" + h
				}
			}
			req.Prompt = in.WorkPrompt(bot.Name, msg.WorkTarget, stage, auth, history, prev)
			if access == "write" && (msg.InspectFirst || !in.Personal) {
				if err := authorize(); err != nil {
					return fail(err.Error())
				}
			} else if !allowed() {
				return fail("执行范围已变化，未继续操作。")
			}
			return r.runWork(ctx, req)
		}
		res := execute()
		resumeFailed := req.NativeSession != "" && (executor.IsStaleSessionError(res.ErrorText) || res.ResumeRejected)
		if !res.OK && allowed() && resumeFailed && (access == "read" || res.ResumeRejected) {
			if w != nil {
				r.closeWorkScopes(bot.BotID, msg.ChatID, w.WorkID)
			} else {
				r.exec.CloseScope(bot.BotID, req.SessionKey)
			}
			req.NativeSession = ""
			after = 0
			res = execute()
			note = "原生会话不可用，已从可见记录重建"
		} else if res.OK && req.NativeSession != "" && after == 0 {
			note = "已恢复原生会话"
		}
		if res.OK && req.PersistSession && res.NativeSession != "" && allowed() {
			if in.Personal {
				work.draft.NativeID = res.NativeSession
			} else if err := sessions.SaveBinding(session.Binding{ConversationID: sid, WorkID: w.WorkID, Key: key, NativeID: res.NativeSession, SyncedAt: messageTime(msg)}); err != nil {
				log.Printf("保存原生绑定失败：%v", err)
			}
		}
		return res
	}
	if turn != nil {
		in.Main.Supplements = func() string {
			r.runMu.Lock()
			defer r.runMu.Unlock()
			return strings.Join(turn.supplements, "\n")
		}
	}
	res, path := r.main.Execute(ctx, bot, in, agent.Plan{ReadOnly: base.Access == "read", Inspect: msg.InspectFirst, Verify: msg.VerifyAfter, Approved: approval != ""}, run)
	if note != "" {
		path += " · " + note
	}
	return res, path
}
