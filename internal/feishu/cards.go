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
	status string, // "pending" | "approved" | "manual_sent" | "rejected" | "todo"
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
		statusText = "已批准执行"
		headerColor = "green"
	case "manual_sent":
		statusText = "已手动回复"
		headerColor = "green"
	case "rejected":
		statusText = "已拒绝"
		headerColor = "red"
	case "todo":
		statusText = "已转为待办"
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
		if isExternalPersonal {
			actions = []any{
				map[string]any{
					"tag":  "button",
					"type": "primary",
					"text": map[string]any{"tag": "plain_text", "content": "已手动回复"},
					"value": map[string]any{
						"op":        "approval_decide",
						"action_id": actionID,
						"decision":  "manual_sent",
					},
				},
				map[string]any{
					"tag":  "button",
					"type": "default",
					"text": map[string]any{"tag": "plain_text", "content": "转为待办"},
					"value": map[string]any{
						"op":        "approval_decide",
						"action_id": actionID,
						"decision":  "todo",
					},
				},
				map[string]any{
					"tag":  "button",
					"type": "danger",
					"text": map[string]any{"tag": "plain_text", "content": "忽略"},
					"value": map[string]any{
						"op":        "approval_decide",
						"action_id": actionID,
						"decision":  "reject",
					},
				},
			}
		} else {
			approveLabel := "批准执行"
			if actionType == "personal_reply" {
				approveLabel = "确认代发"
			}
			actions = []any{
				map[string]any{
					"tag":  "button",
					"type": "primary",
					"text": map[string]any{"tag": "plain_text", "content": approveLabel},
					"value": map[string]any{
						"op":        "approval_decide",
						"action_id": actionID,
						"decision":  "approve",
					},
				},
				map[string]any{
					"tag":  "button",
					"type": "danger",
					"text": map[string]any{"tag": "plain_text", "content": "拒绝"},
					"value": map[string]any{
						"op":        "approval_decide",
						"action_id": actionID,
						"decision":  "reject",
					},
				},
			}
			if actionType == "personal_reply" {
				actions = append(actions, map[string]any{
					"tag":  "button",
					"type": "default",
					"text": map[string]any{"tag": "plain_text", "content": "转为待办"},
					"value": map[string]any{
						"op":        "approval_decide",
						"action_id": actionID,
						"decision":  "todo",
					},
				})
			}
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
