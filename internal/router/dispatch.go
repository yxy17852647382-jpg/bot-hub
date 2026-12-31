package router

import (
	"context"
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

// 两种入口共用同一个执行计划。机器人关联工作记录，个人托管在代发原文后才提交会话绑定。
type workRun struct {
	answer     *agent.Decision
	in         agent.Input
	msg        im.IncomingMessage
	base       executor.RunRequest
	approval   string
	item       *store.WorkItem
	turn       *activeTurn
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

// 执行与文件回传共用同一项身份、权限和工作区检查。
func (r *Router) currentWorkBot(bot config.BotConfig, personal bool) (config.BotConfig, bool) {
	current, ok := r.cfg.BotByID(bot.BotID)
	return current, ok && current.IsEnabled() && current.Platform == bot.Platform && current.AppID == bot.AppID &&
		current.ConsultProject == bot.ConsultProject && current.WorkspaceRoot == bot.WorkspaceRoot &&
		current.OwnerOpenID == bot.OwnerOpenID && current.EnableRead == bot.EnableRead && current.EnableWrite == bot.EnableWrite &&
		(personal || current.RoleKey() == bot.RoleKey())
}

func (r *Router) dispatch(ctx context.Context, bot config.BotConfig, work workRun) (executor.RunResult, string) {
	sessions := r.store.Sessions
	in, msg, base := work.in, work.msg, work.base
	turn, w, approval := work.turn, work.item, work.approval
	sid := msg.ConversationID

	fail := func(reason string) executor.RunResult {
		return executor.RunResult{ErrorText: reason, ReplyText: reason}
	}
	if msg.DeliverFiles && in.OutputDir == "" {
		return fail("无法创建临时交付目录，本轮未执行。"), "文件交付准备失败"
	}
	if in.External && work.answer == nil || !in.MatchesMain(bot) || msg.SenderOpenID == "" || strings.TrimSpace(base.WorkRoot) == "" || (base.Access != "read" && base.Access != "write") ||
		(base.Access == "read" && !bot.EnableRead && work.answer == nil) || (base.Access == "write" && (!bot.EnableWrite || !base.IsOwner && approval == "")) ||
		(in.Personal && (work.beforeWork == nil || w != nil || base.IsOwner)) || (!in.Personal && w == nil) {
		return fail("当前没有相应的工作权限。"), "工作范围无效"
	}
	scope := in.Main.Scope
	if in.Main.Store != sessions || in.Main.ID != sid || in.Main.MessageID != msg.MessageID ||
		(work.draft != nil && work.draft.ConversationID != sid) {
		return fail("工作会话不匹配。"), "工作会话不匹配"
	}
	allowed := func() bool {
		if ctx.Err() != nil || (!in.Personal && r.isRecalled(msg.MessageID)) {
			return false
		}
		if _, ok := r.currentWorkBot(bot, in.Personal); !ok {
			return false
		}
		c, err := sessions.Get(scope, sid)
		if !in.Personal && (!r.cfg.PolicySnapshot().Enabled || r.groupGate(bot, msg, bot.GroupFor(msg.ChatID).Role) != "") {
			return false
		}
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
	defer session.Track(ctx, "run")()
	if work.answer != nil {
		if base.Access != "read" {
			return fail("普通答复不能写入。"), "执行权限不匹配"
		}
		if err := authorize(); err != nil {
			return fail(err.Error()), err.Error()
		}
		if !in.Personal || !in.External {
			visible, e := sessions.Context(scope, sid, "", in.Text, 3000)
			if e != nil {
				return fail("无法核对可见历史。"), "读取会话历史失败"
			}
			in.WorkContext = visible
		}
		reply, err := r.main.Answer(ctx, bot, in, *work.answer)
		if err != nil {
			return fail(err.Error()), "只读答复未完成"
		}
		if !allowed() {
			return fail("会话或身份已变化。"), "已停止"
		}
		return executor.RunResult{OK: true, ReplyText: reply.Reply, Outcome: reply.Reply, Engine: bot.ReadAgent, Model: bot.ReadModel}, "只读答复"
	}
	ctx, cancel := context.WithTimeout(ctx, r.workTimeout())
	defer cancel()
	if err := authorize(); err != nil {
		return fail(err.Error()), err.Error()
	}
	req, access := base, base.Access
	var note string
	run := func() executor.RunResult {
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
					r.closeWorkScopes(bot.BotID, msg.ChatID, w.WorkID)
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
		if turn != nil && approval == "" && !msg.DeliverFiles && (access == "read" || access == "write" && base.IsOwner) {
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
				if h, _ := w.RawContext["handoff_return_note"].(string); h != "" && w.RequesterOpenID == msg.SenderOpenID {
					history += "\n" + h
				}
				results, e := r.store.WorkResults(bot.BotID, msg.ChatID, msg.SenderOpenID, w.WorkID, in.Text, in.IsOwner)
				if e != nil {
					return fail("工作成果无法核对，未执行。")
				}
				history += results
			} else if in.Personal && in.ActiveWorkID != "" {
				detail, e := r.store.PersonalWorkResult(bot.BotID, in.ChatID, in.SenderID, in.ActiveWorkID)
				if e != nil {
					return fail("无法核对上轮工作成果。")
				}
				history += detail
			}
			req.Prompt = in.WorkPrompt(bot.Name, msg.WorkTarget, access, approval, history)
			if access == "write" && !in.Personal {
				if err := authorize(); err != nil {
					return fail(err.Error())
				}
			} else if !allowed() {
				return fail("执行范围已变化，未继续操作。")
			}
			result := agent.WorkResult(r.runWork(ctx, req))
			// JSON 解码可能还原被转义的敏感字面量，拆分后再检查两个交付面。
			result.ReplyText = r.RedactReviewText(result.ReplyText)
			result.Outcome = r.RedactReviewText(result.Outcome)
			return result
		}
		res := execute()
		resumeFailed := req.NativeSession != "" && (executor.IsStaleSessionError(res.ErrorText) || res.ResumeRejected)
		if !res.OK && !res.TimedOut && allowed() && resumeFailed && (access == "read" || res.ResumeRejected) {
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
			session.ReportUsage(ctx, res.Usage.Tokens, res.Usage.Window)
			if in.Personal {
				work.draft.NativeID = res.NativeSession
			} else if err := sessions.SaveBinding(session.Binding{ConversationID: sid, WorkID: w.WorkID, Key: key, NativeID: res.NativeSession, SyncedAt: messageTime(msg)}); err != nil {
				log.Printf("保存原生绑定失败：%v", err)
			}
		}
		return res
	}
	res := run()
	if note == "" {
		note = map[string]string{"read": "读取排查", "write": "授权写入"}[access]
	}
	if !res.OK {
		if res.TimedOut {
			note += " · 执行超时"
		}
		res.ReplyText = "本轮排查未完成，暂时无法确认结论。"
		if access == "write" {
			res.ReplyText = "本轮未能确认写入结果，请先核对实际状态，勿重复操作。"
		}
	}
	return res, note
}
