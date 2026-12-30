// Package agent 负责接单判断、主会话、执行计划与答复。实际权限和消息交付由宿主核验。
package agent

import (
	"context"
	"strings"

	"github.com/agent-bridge/bot-hub/internal/config"
	"github.com/agent-bridge/bot-hub/internal/executor"
)

// Main 使用同一个执行器完成本轮判断、调度和答复。
type Main struct {
	cfg  *config.Config
	exec *executor.DirectExecutor
}

func New(cfg *config.Config, exec *executor.DirectExecutor) *Main { return &Main{cfg: cfg, exec: exec} }

type Plan struct {
	ReadOnly, Inspect, Verify bool
	Approved                  bool
}

type stepResult struct {
	Access string
	Result executor.RunResult
}

type Run func(context.Context, string, string) executor.RunResult

// 普通任务直达执行器。复杂任务在每次读取后交回主模型，写入最多一次，复核只能继续读取。
func (m *Main) steps(ctx context.Context, b config.BotConfig, in Input, p Plan, run Run) []stepResult {
	if !b.IsEnabled() || ctx.Err() != nil || (!p.ReadOnly && (!b.EnableWrite || (!p.Approved && (in.Personal || !in.IsOwner)))) || ((p.Inspect || p.Verify || p.ReadOnly) && !b.EnableRead) {
		return nil
	}
	var steps []stepResult
	var results string
	exec := func(stage, focus string) bool {
		material := bounded(results)
		if focus != "" {
			material += "\n本步待核实的问题（仅限原请求范围）\n" + focus
		}
		res := run(ctx, stage, material)
		steps = append(steps, stepResult{stage, res})
		results += "\n[" + stage + "] " + bounded(res.ReplyText)
		return res.OK && ctx.Err() == nil
	}
	seen := map[string]bool{}
	next := func(actions string) (string, string) {
		action, focus := m.nextStep(ctx, b, in, actions, bounded(results))
		if action == "inspect" || action == "verify" {
			if focus == "" || seen[focus] {
				return "finish", ""
			}
			seen[focus] = true
		}
		return action, focus
	}
	if p.Inspect || p.ReadOnly {
		stage, actions := "inspect", "inspect, write, finish"
		if p.ReadOnly {
			stage, actions = "read", "inspect, finish"
		}
		focus := ""
		for n := 0; n < 3; n++ {
			if !exec(stage, focus) || !p.Inspect || (n == 2 && p.ReadOnly) {
				return steps
			}
			if n == 2 {
				actions = "write, finish"
			}
			action, question := next(actions)
			if ctx.Err() != nil {
				return steps
			}
			if action == "write" && !p.ReadOnly {
				break
			}
			if action != "inspect" || n == 2 {
				return steps
			}
			focus = question
		}
		if p.ReadOnly {
			return steps
		}
	}
	if !exec("write", "") || !p.Verify {
		return steps
	}
	if exec("verify", "") {
		if action, focus := next("verify, finish"); action == "verify" && ctx.Err() == nil {
			exec("verify", focus)
		}
	}
	return steps
}

func bounded(s string) string {
	r := []rune(strings.TrimSpace(s))
	if len(r) > 4000 {
		return string(r[:1800]) + "\n…\n" + string(r[len(r)-2200:])
	}
	return string(r)
}

func (m *Main) Execute(ctx context.Context, b config.BotConfig, in Input, p Plan, run Run) (executor.RunResult, string) {
	steps := m.steps(ctx, b, in, p, run)
	if len(steps) == 0 {
		return executor.RunResult{ErrorText: "未满足本轮执行条件。"}, ""
	}
	var names []string
	var write executor.RunResult
	for _, step := range steps {
		names = append(names, map[string]string{"read": "读取排查", "inspect": "只读排查", "write": "授权写入", "verify": "只读复核"}[step.Access])
		if step.Access == "write" {
			write = step.Result
		}
	}
	path := strings.Join(names, " → ")
	last := steps[len(steps)-1]
	result := last.Result
	switch last.Access {
	case "inspect":
		result.ReplyText += "\n本次未执行写入。"
	case "verify":
		verify := result.ReplyText
		if !result.OK {
			verify = "复核未完成，需要进一步确认。"
		}
		result = write
		result.ReplyText += "\n\n复核结果\n" + verify
	}
	if ctx.Err() != nil {
		return result, path
	}
	if !result.OK {
		// 只向主会话反馈可公开的失败状态，不传运行错误原文或未完成的工具输出。
		message := "本轮排查未完成，暂时无法确认结论。"
		if last.Access == "write" {
			message = "本轮未能确认写入结果，请先核对实际状态，勿重复操作。"
		}
		if last.Access == "inspect" {
			message += "本次未执行写入。"
		}
		result.ReplyText = message
		return result, path
	}
	if len(steps) == 1 && last.Access != "inspect" {
		return result, path + " · 执行模型答复"
	}
	body, err := m.finalReply(ctx, b, in, path, result.ReplyText)
	if err != nil {
		// 已执行的操作绝不因整理失败而重跑，也不自动外发未确认的草稿。
		result.ErrorText = err.Error()
		if !write.OK {
			result.OK = false
		}
		result.ReplyText = "主会话未能整理答复，请稍后再查询本次结果。"
		if write.OK {
			result.ReplyText = "写入步骤已结束，但未能整理结果，请先核对实际状态，勿重复执行。"
		}
		return result, path + " · 交付整理失败"
	}
	result.ReplyText = body.Reply
	if last.Access == "inspect" {
		result.OK = false
		result.ErrorText = "未进入写入阶段"
	}
	return result, path + " · 主会话交付"
}
