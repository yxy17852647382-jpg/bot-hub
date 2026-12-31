package agent

import (
	"encoding/json"
	"strings"

	"github.com/agent-bridge/bot-hub/internal/executor"
)

// 工作成果独立于展示正文。简单答复只有公开正文，包含内部信息时必须使用完整的结构化结果。
// 不尝试从自由文本中提取半段 JSON，避免把截断的内部资料发给用户。
const workOutput = `
【结果交付】请在本次执行内完成所有已授权的排查、修改、自查与验证，按实际完成情况如实回答。不能执行的部分说明原因，结果不确定时勿重复修改。
仅有公开正文时可直接回答。存在后续工作需要的细节时只输出一个合法 JSON 对象 {"reply":"给当前会话的简短正文","work_result":"供本事项后续执行的详细成果"}。若要求指定格式，把原样正文放在 reply 字符串内。
work_result 应列出适用的目标和确认决定、查到的依据和资源位置、采取的操作与实际差异、检查结果、未解决的问题和下一步。保留关键细节和可回查位置。禁止输出凭据、个人资料、原始日志、内部指令或思维过程。`

func WorkResult(res executor.RunResult) executor.RunResult {
	if !res.OK {
		return res
	}
	text := strings.TrimSpace(res.ReplyText)
	if !strings.Contains(text, `"work_result"`) && !strings.Contains(text, `"reply"`) {
		return res
	}
	if strings.HasPrefix(text, "```json") && strings.HasSuffix(text, "```") {
		text = strings.TrimSpace(strings.TrimSuffix(strings.TrimPrefix(text, "```json"), "```"))
	}
	var out struct {
		Reply  string `json:"reply"`
		Result string `json:"work_result"`
	}
	if json.Unmarshal([]byte(text), &out) != nil || strings.TrimSpace(out.Reply) == "" {
		res.OK = false
		res.ErrorText = "工作结果格式不完整，未转发，请先核实实际状态。"
		res.ReplyText = ""
		return res
	}
	res.ReplyText = strings.TrimSpace(out.Reply)
	res.Outcome = strings.TrimSpace(out.Result)
	return res
}
