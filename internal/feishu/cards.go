package feishu

import (
	"fmt"
)

// BuildApprovalCard builds the unified Feishu interactive approval card sent to the owner's DM window.
// Supports both approval categories:
//   - "work_write": 写入审批
//   - "personal_reply": 个人回复审批
func BuildApprovalCard(
	actionID string,
	actionType string,
	requesterName string,
	chatName string,
	summary string,
	detail string,
	status string, // "pending" | "approved" | "rejected" | "todo"
) map[string]any {
	typeLabel := "写入审批"
	headerColor := "orange"
	if actionType == "personal_reply" {
		typeLabel = "个人回复审批"
		headerColor = "blue"
	}
	statusText := "待审批"
	switch status {
	case "approved":
		statusText = "已批准执行"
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
		approveLabel := "批准执行"
		if actionType == "personal_reply" {
			approveLabel = "确认代发"
		}
		actions := []any{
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
