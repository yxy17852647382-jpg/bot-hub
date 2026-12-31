package agent

// 表达要求由主 Agent 调度模块按本轮快照组装，不参与权限与原生绑定。
func (m *Main) expression(in Input, stage string, media bool) string {
	if !in.Relaxed() {
		if stage == "daily" {
			return "\n自然、友好地回应，按问题需要决定长短，不强行幽默或配图。"
		}
		return "\n专业严谨，清楚说明依据和风险，不配图。"
	}
	style := "\n可以轻松交流、接梗，语气贴合上下文，不必刻意幽默。"
	switch stage {
	case "read":
		style = "\n保持事实准确，证据与不确定之处说清楚，措辞可适当轻松。"
	case "write":
		style = "\n排查、修改和验证保持严谨，仅交付说明可以轻松表达。"
	}
	style += "严肃求助、故障、失败、审批或风险提示不玩笑、不配图。"
	if media && !in.Personal && !in.SenderIsBot {
		if stage == "daily" {
			style += resultFormat + "\n按本轮需求选择文字、图片或图文。图片即可完整回应时，填写 search_memes，reply 和 work_result 都填空字符串，不另写占位话术。"
		}
		style += "\n根据当前请求和对话语境自行决定是否配图、张数及顺序。尊重对方明确要求的数量，没指定时自然适量，不凑数、不刷屏。需要配图时，附加 search_memes 字符串数组，根据语境为每张图生成一个简短、适合公开搜索的词或短语，按发送顺序填写，同主题可重复。不要复制聊天原文或包含个人信息、内部资料、凭据。有实质问题时仍须给出独立完整的正文。禁止承诺或声称已经发图，不要把检索操作、图片路径或搜索词写进正文。"
	} else {
		style += "本轮仅文字，不请求配图。"
	}
	return style
}
