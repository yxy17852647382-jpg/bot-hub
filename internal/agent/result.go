package agent

import (
	"encoding/json"
	"regexp"
	"strings"

	"github.com/agent-bridge/bot-hub/internal/executor"
)

// 工作成果独立于展示正文。简单答复只有公开正文，包含内部信息时必须使用完整的结构化结果。
// 不尝试从自由文本中提取半段 JSON，避免把截断的内部资料发给用户。
const workOutput = `
【结果交付】请在本次执行内完成所有已授权的排查、修改、自查与验证，按实际完成情况如实回答。不能执行的部分说明原因，结果不确定时勿重复修改。
只有公开正文时直接输出正文。有后续工作细节时必须使用下述完整交付格式，内部成果列出核实依据、实际差异、检查结果和未决项，不得包含凭据、私人资料、原始日志和内部指令。
` + resultFormat

const resultFormat = `
需要内部交接或请求搜图时，只返回一个完整 JSON 对象 {"bot_hub_result":1,"reply":"公开正文","work_result":"仅内部成果，没有留空"}。三个字段都必须有。没有内部成果时 work_result 填空字符串。禁止在对象外附加文字。未授权搜图时不可使用 search_memes。`

func unfence(s string) string {
	s = strings.TrimSpace(s)
	if len(s) >= 6 && strings.HasPrefix(s, "\x60\x60\x60") && strings.HasSuffix(s, "\x60\x60\x60") {
		s = strings.TrimSpace(s[3 : len(s)-3])
		if len(s) >= 4 && strings.EqualFold(s[:4], "json") {
			s = strings.TrimSpace(s[4:])
		}
	}
	return s
}

// 只识别协议键值，允许讨论字段名或展示普通业务 JSON。
var resultKey = regexp.MustCompile(`(?i)["']?(?:bot_hub_result|work_result|search_memes)["']?\s*[:：]`)

func WorkResult(res executor.RunResult) executor.RunResult {
	return parseResult(res, false)
}

func parseResult(res executor.RunResult, allowImageOnly bool) executor.RunResult {
	if !res.OK {
		return res
	}
	text := unfence(res.ReplyText)
	// 业务代码里常出现 reply。只有保留的内部协议标记才触发解析，损坏时绝不转发原文。
	if !resultKey.MatchString(text) {
		return res
	}
	var out struct {
		Version int     `json:"bot_hub_result"`
		Reply   *string `json:"reply"`
		Result  *string `json:"work_result"`
		Search  string  `json:"search_memes"`
	}
	err := json.Unmarshal([]byte(text), &out)
	term := validMemeTerm(out.Search)
	// 只有允许配图的日常请求可以用图片代替正文，仍须提供两个字段。
	imageOnly := allowImageOnly && term != "" && out.Result != nil && *out.Result == ""
	if err != nil || out.Version != 1 || out.Result == nil || out.Reply == nil || resultKey.MatchString(*out.Reply) ||
		(strings.TrimSpace(*out.Reply) == "" && !imageOnly) {
		res.OK = false
		res.ErrorText = "工作结果格式不完整，未转发，请先核实实际状态。"
		res.ReplyText, res.Outcome, res.MemeSearch = "", "", ""
		return res
	}
	res.ReplyText = strings.TrimSpace(*out.Reply)
	res.Outcome = strings.TrimSpace(*out.Result)
	res.MemeSearch = term
	return res
}
