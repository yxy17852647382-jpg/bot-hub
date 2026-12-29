package feishu

import (
	"fmt"
)

// BuildApprovalCard builds the unified Feishu interactive approval card sent to the owner's DM window.
// Supports approval categories:
//   - "work_write": 写入审批
//   - "personal_reply": 个人回复审批
//   - "personal_reply_external": 个人回复草稿（外部会话，飞书接口限制代发，仅支持复制手动回复）
func BuildApprovalCard(
	actionID string,
	actionType string,
	requesterName string,
	chatName string,
	summary string,
	detail string,
	status string, copyURL ...string,
) map[string]any {
	typeLabel := "写入审批"
	headerColor := "orange"
	isExternalPersonal := actionType == "personal_reply_external"
	if actionType == "personal_reply" {
		typeLabel = "个人回复审批"
		headerColor = "blue"
	} else if isExternalPersonal {
		typeLabel = "个人回复草稿 · 外部会话"
		headerColor = "yellow"
	}
	statusText := "待审批"
	if isExternalPersonal && status == "pending" {
		statusText = "请复制后手动发送"
	}
	switch status {
	case "approved":
		statusText = "已同意"
		if actionType == "personal_reply" {
			statusText = "已发送"
		}
		headerColor = "green"
	case "silent":
		statusText = "静默"
		headerColor = "grey"
	case "ignored":
		statusText = "已忽略"
		headerColor = "grey"
	case "rejected":
		statusText = "已拒绝"
		headerColor = "red"
	case "todo":
		statusText = "已收入跟进"
		headerColor = "turquoise"
	}

	body := fmt.Sprintf("**审批单**：`%s`\n**类型**：%s\n**来源**：%s · %s\n**摘要**：%s",
		actionID, typeLabel, requesterName, chatName, summary)
	if isExternalPersonal {
		body += "\n\n> ⚠️ **外部会话 · 飞书接口限制代发**：受飞书官方跨租户限制，个人账号无法通过接口代发消息，请直接复制下方草稿去飞书手动回复。"
	}
	if detail != "" {
		body += "\n\n---\n" + detail
	}

	elements := []any{
		map[string]any{
			"tag":     "markdown",
			"content": body,
		},
	}

	if status == "pending" {
		var actions []any
		add := func(label, style, decision string) {
			btn := map[string]any{"tag": "button", "type": style, "text": map[string]any{"tag": "plain_text", "content": label}}
			if decision == "copy" {
				btn["url"] = copyURL[0]
			} else {
				btn["value"] = map[string]any{"op": "approval_decide", "action_id": actionID, "decision": decision}
			}
			actions = append(actions, btn)
		}
		if !isExternalPersonal {
			add("同意", "primary", "approve")
		}
		if isExternalPersonal || actionType == "personal_reply" {
			if len(copyURL) > 0 {
				add("复制草稿", "default", "copy")
			}
			add("静默", "default", "ignore")
			add("收入跟进", "default", "todo")
		} else {
			add("拒绝", "danger", "reject")
		}
		elements = append(elements, map[string]any{
			"tag":     "action",
			"actions": actions,
		})
	} else {
		elements = append(elements, map[string]any{
			"tag": "note",
			"elements": []any{
				map[string]any{"tag": "plain_text", "content": "状态：" + statusText},
			},
		})
	}

	return map[string]any{
		"config": map[string]any{
			"wide_screen_mode": true,
		},
		"header": map[string]any{
			"template": headerColor,
			"title": map[string]any{
				"tag":     "plain_text",
				"content": fmt.Sprintf("[%s] %s", typeLabel, statusText),
			},
		},
		"elements": elements,
		"_meta": map[string]any{
			"action_id":      actionID,
			"action_type":    actionType,
			"requester_name": requesterName,
			"chat_name":      chatName,
			"summary":        summary,
			"detail":         detail,
			"status":         status,
		},
	}
}
