package router

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/agent-bridge/bot-hub/internal/config"
	"github.com/agent-bridge/bot-hub/internal/feishu"
	"github.com/agent-bridge/bot-hub/internal/im"
	"github.com/agent-bridge/bot-hub/internal/store"
)

// 钉钉文字审批和按钮点击共用同一套权限与原单校验。
func (r *Router) textApproval(ctx context.Context, bot config.BotConfig, msg im.IncomingMessage) string {
	reply := approvalReply(bot, msg)
	if reply == nil {
		return ""
	}
	id := strings.ToUpper(reply[2])
	if id == "" {
		var err error
		id, err = r.store.PendingCardAction(bot.BotID, msg.ParentID)
		if err != nil {
			return "无法确认原审批单，请使用完整单号或到审批中心处理。"
		}
	}
	if id != "" {
		decision := "approve"
		switch strings.ToLower(reply[1]) {
		case "拒绝", "驳回", "reject":
			decision = "reject"
		case "静默", "忽略":
			decision = "ignore"
		case "收入跟进":
			decision = "todo"
		}
		note, _ := r.HandleCardAction(ctx, im.CardAction{
			BotID: bot.BotID, OperatorOpenID: msg.SenderOpenID, MessageID: msg.ParentID,
			ActionValue: map[string]any{"op": "approval_decide", "action_id": id, "decision": decision},
		})
		return id + " " + note
	}
	return ""
}

func (r *Router) requestWriteApproval(
	ctx context.Context,
	bot config.BotConfig,
	client im.Client,
	msg im.IncomingMessage,
	cleanText, quotedText, chatContext string,
	attachments []im.Attachment,
	senderName, chatName, title, existingWorkID string,
	existingWorkUpdatedAt float64,
) {
	ttlSec := bot.ActionTTLSeconds
	if ttlSec <= 0 {
		ttlSec = r.cfg.Policy.ApprovalTTLSeconds
	}
	if ttlSec <= 0 {
		ttlSec = 86400
	}
	payload := map[string]any{
		"approved_app": bot.AppID, "approved_owner": bot.OwnerOpenID, "from_main_chat": msg.MainChatOrigin, "approved_root": bot.WorkspaceRoot, "conversation_id": msg.ConversationID, "memory_decision": msg.MemoryDecision, "inspect_first": msg.InspectFirst, "verify_after": msg.VerifyAfter,
		"deliver_files":    msg.DeliverFiles,
		"work_target":      msg.WorkTarget,
		"clean_text":       cleanText,
		"quoted_text":      quotedText,
		"chat_context":     chatContext,
		"attachments":      attachments,
		"sender_name":      senderName,
		"chat_name":        chatName,
		"chat_type":        msg.ChatType,
		"sender_type":      msg.SenderType,
		"mentioned":        isBotMentioned(msg, bot),
		"received_at_ms":   msg.CreateTimeMs,
		"root_id":          msg.RootID,
		"parent_id":        msg.ParentID,
		"thread_id":        msg.ThreadID,
		"existing_work_id": existingWorkID,
		"title":            title,
	}
	if existingWorkID != "" {
		payload["existing_work_updated_at"] = existingWorkUpdatedAt
	}
	summary := title
	if msg.DeliverFiles {
		summary += "（含回传文件到原会话）"
	}
	appr, err := r.store.CreateApproval(store.Approval{
		BotID:            bot.BotID,
		ActionType:       "work_write",
		RequesterOpenID:  msg.SenderOpenID,
		RequesterName:    senderName,
		ChatID:           msg.ChatID,
		ChatName:         chatName,
		TriggerMessageID: msg.MessageID,
		Summary:          summary,
		Access:           "write",
		WorkID:           existingWorkID,
		RiskReason:       fmt.Sprintf("非本人发起写入修改，需要主人审批确认后在工作区（%s）执行", bot.WorkspaceRoot),
		Payload:          payload,
		ExpiresAt:        float64(time.Now().Add(time.Duration(ttlSec) * time.Second).Unix()),
	})
	if err != nil {
		return
	}

	notice := fmt.Sprintf("涉及代码或配置写入，已提交审批单 `%s`，批准后将在机器人工作区执行。", appr.ActionID)
	_ = r.saveTurn(store.MessageRecord{
		BotID:            bot.BotID,
		ChatID:           msg.ChatID,
		ChatName:         chatName,
		ChatType:         msg.ChatType,
		SenderOpenID:     msg.SenderOpenID,
		SenderName:       senderName,
		TriggerMessageID: msg.MessageID,
		TriggerText:      r.RedactReviewText(cleanText),
		Route:            "write",
		RecordID:         appr.ActionID,
		CreatedAt:        messageTime(msg),
		ThreadKey:        conversationThread(msg),
		Status:           "pending_approval",
		Backend:          "local",
		ReplyText:        notice,
		Note:             formatExecutionNote("write", "", "非本人发起写入修改，已提交审批 "+appr.ActionID, ""),
		ApprovalID:       appr.ActionID,
		WorkID:           existingWorkID,
	}, attachments)
	_, _ = r.replyHelper(ctx, client, msg, notice, msg.ChatType != "p2p")
	// Send interactive approval card directly to owner's Bot DM window
	notifyCard := r.cfg.PolicySnapshot().ApprovalNotifyMode != "off"
	if bot.NotifyOwnerDM != nil {
		notifyCard = *bot.NotifyOwnerDM
	}
	if client != nil && bot.OwnerOpenID != "" && notifyCard {
		card := feishu.BuildApprovalCard(
			appr.ActionID,
			"work_write",
			senderName,
			chatName,
			summary,
			cleanText,
			"pending",
		)
		if cardMID, err := client.SendCard(ctx, "open_id", bot.OwnerOpenID, card); err == nil && cardMID != "" {
			_ = r.store.UpdateApprovalCard(appr.ActionID, cardMID)
		}
	}

}

func (r *Router) HandleCardAction(ctx context.Context, act im.CardAction) (string, map[string]any) {
	op, _ := act.ActionValue["op"].(string)
	if op != "approval_decide" {
		return "", nil
	}
	actionID, _ := act.ActionValue["action_id"].(string)
	decision, _ := act.ActionValue["decision"].(string)
	bot, ok := r.cfg.BotByID(act.BotID)
	if !ok || !bot.IsEnabled() {
		return "目标机器人不存在", nil
	}
	if bot.OwnerOpenID == "" || act.OperatorOpenID != bot.OwnerOpenID {
		return "仅主人本人可审批操作", nil
	}
	if strings.HasPrefix(actionID, "D-") && r.personalApprover != nil {
		d, err := r.store.GetPersonalDraft(actionID)
		if err != nil || d == nil || d.BotID != bot.BotID || (d.Status != "pending" && d.Status != "approval_needed") {
			return "该草稿已处理或不存在", nil
		}
		var status string
		switch decision {
		case "approve", "approved":
			if d.IsExternal {
				return "当前会话仅支持复制草稿后手动回复", nil
			}
			if err := r.personalApprover.SendApprovedDraft(ctx, actionID, ""); err != nil {
				return "发送失败：" + err.Error(), nil
			}
			status = "approved"
		case "todo":
			if _, err := r.personalApprover.ConvertDraftToTodo(ctx, actionID); err != nil {
				return "转待办失败：" + err.Error(), nil
			}
			status = "todo"
		case "reject", "ignore":
			if err := r.personalApprover.IgnoreDraft(ctx, actionID); err != nil {
				return "静默处理失败：" + err.Error(), nil
			}
			status = "silent"
		default:
			return "未知操作", nil
		}
		return "已处理", r.DraftCard(d, status)
	}
	original, err := r.store.GetApproval(actionID)
	if err != nil || original == nil || original.BotID != bot.BotID {
		return "审批单不存在", nil
	}
	appr, ok, err := r.DecideApproval(ctx, actionID, decision, act.OperatorOpenID)
	if err != nil {
		return "处理失败：" + err.Error(), nil
	}
	if !ok || appr == nil {
		return "该审批单已处理或不存在", nil
	}
	detail, _ := appr.Payload["clean_text"].(string)
	if detail == "" {
		detail, _ = appr.Payload["draft_text"].(string)
	}
	card := feishu.BuildApprovalCard(
		appr.ActionID,
		appr.ActionType,
		appr.RequesterName,
		appr.ChatName,
		appr.Summary,
		detail,
		appr.Status,
	)
	return "已处理", card
}

func (r *Router) DecideApproval(ctx context.Context, actionID, decision, decidedBy string) (*store.Approval, bool, error) {
	appr, err := r.store.GetApproval(actionID)
	if err != nil || appr == nil {
		return nil, false, fmt.Errorf("未找到审批单 %s", actionID)
	}
	if appr.ActionType != "work_write" && appr.ActionType != "personal_write" {
		return nil, false, fmt.Errorf("不是写入审批单")
	}
	var newStatus string
	switch decision {
	case "approve", "approved":
		newStatus = "approved"
	case "reject", "rejected":
		newStatus = "rejected"
	case "ignore", "ignored":
		newStatus = "ignored"
	default:
		return nil, false, fmt.Errorf("无效的审批操作")
	}
	updated, changed, err := r.store.DecideApproval(actionID, newStatus, decidedBy, "", "")
	if err == nil && !changed && updated != nil && updated.Status == "pending" && newStatus == "approved" {
		return updated, false, fmt.Errorf("同一消息的另一入口已批准相同目标的写入，请核对执行结果后忽略此单")
	}
	if err != nil || !changed {
		return updated, changed, err
	}
	if appr.ActionType == "personal_write" {
		if err := r.store.ResumePersonalWrites(); err != nil {
			return updated, true, err
		}
		if newStatus == "approved" && r.personalApprover != nil {
			r.personalApprover.WakePersonal()
		}
	}
	if appr.ActionType == "work_write" && newStatus != "approved" {
		r.store.CancelPendingWrite(actionID)
	}

	// Update interactive card if triggered from Web Console
	if appr.CardMessageID != "" {
		if client := r.BotClient(appr.BotID); client != nil && !(newStatus == "ignored" && client.Platform() == im.PlatformDingTalk) {
			detail, _ := appr.Payload["clean_text"].(string)
			if detail == "" {
				detail, _ = appr.Payload["draft_text"].(string)
			}
			_ = client.UpdateCard(ctx, appr.CardMessageID, feishu.BuildApprovalCard(
				appr.ActionID, appr.ActionType, appr.RequesterName, appr.ChatName, appr.Summary, detail, newStatus,
			))
		}
	}

	// 忽略只结束本次申请，不执行、不通知发起人，不触发钉钉审批回执。
	if newStatus == "ignored" {
		return updated, true, nil
	}
	// 托管写入只恢复原计划，机器人写入才在原会话回发结果。
	if appr.ActionType == "work_write" {
		bot, ok := r.cfg.BotByID(appr.BotID)
		if !ok {
			r.store.CancelPendingWrite(actionID)
			return updated, true, fmt.Errorf("审批单关联的机器人 %q 已不存在", appr.BotID)
		}
		client := r.BotClient(bot.BotID)
		cleanText, _ := appr.Payload["clean_text"].(string)
		quotedText, _ := appr.Payload["quoted_text"].(string)
		chatContext, _ := appr.Payload["chat_context"].(string)
		chatType, _ := appr.Payload["chat_type"].(string)
		senderType, _ := appr.Payload["sender_type"].(string)
		mentioned, _ := appr.Payload["mentioned"].(bool)
		receivedAt, _ := appr.Payload["received_at_ms"].(float64)
		rootID, _ := appr.Payload["root_id"].(string)
		parentID, _ := appr.Payload["parent_id"].(string)
		threadID, _ := appr.Payload["thread_id"].(string)
		existingWorkID, _ := appr.Payload["existing_work_id"].(string)
		if existingWorkID == "" {
			existingWorkID = appr.WorkID
		}
		title, _ := appr.Payload["title"].(string)
		atts := decodePayloadAttachments(appr.Payload["attachments"])
		var existing *store.WorkItem
		if existingWorkID != "" {
			existing, _ = r.store.GetWorkItem(existingWorkID)
			if newStatus == "approved" {
				if existing == nil || existing.BotID != bot.BotID || existing.SourceChatID != appr.ChatID || existing.TakenOver || existing.Status == "closed" || existing.Status == "failed" {
					r.store.CancelPendingWrite(actionID)
					return updated, true, fmt.Errorf("事项不可继续，未执行写入")
				}
				if expectedVer, hasVer := appr.Payload["existing_work_updated_at"].(float64); hasVer && expectedVer > 0 && existing.UpdatedAt != expectedVer {
					r.store.CancelPendingWrite(actionID)
					return updated, true, fmt.Errorf("关联事项在待审批期间已更新，请基于最新进度重新发起写入申请")
				}
			}
		}
		if newStatus == "approved" && (!bot.IsEnabled() || !bot.EnableWrite) {
			r.store.CancelPendingWrite(actionID)
			return updated, true, fmt.Errorf("写入能力已关闭")
		}
		msg := im.IncomingMessage{
			Platform:     im.NormalizePlatform(bot.Platform),
			BotID:        bot.BotID,
			MessageID:    appr.TriggerMessageID,
			CreateTimeMs: int64(receivedAt),
			RootID:       rootID,
			ParentID:     parentID,
			ThreadID:     threadID,
			ChatID:       appr.ChatID,
			ChatType:     chatType,
			SenderOpenID: appr.RequesterOpenID,
			SenderType:   senderType,
			ToBot:        mentioned,
			Text:         cleanText,
		}
		msg.ConversationID, _ = appr.Payload["conversation_id"].(string)
		msg.WorkTarget, _ = appr.Payload["work_target"].(string)
		msg.MemoryDecision, _ = appr.Payload["memory_decision"].(string)
		msg.MainChatOrigin, _ = appr.Payload["from_main_chat"].(bool)
		msg.InspectFirst, _ = appr.Payload["inspect_first"].(bool)
		msg.VerifyAfter, _ = appr.Payload["verify_after"].(bool)
		msg.DeliverFiles, _ = appr.Payload["deliver_files"].(bool)
		mention := formatRequesterMention(bot.Platform, chatType, appr.RequesterOpenID, appr.RequesterName)
		if newStatus == "rejected" {
			go func() {
				notice := fmt.Sprintf("%s审批单 `%s` 未获批准，本次写入请求已取消。", mention, appr.ActionID)
				_, _ = r.replyHelper(r.baseCtx, client, msg, notice, chatType != "p2p")
			}()
		} else if newStatus == "approved" {
			if r.isRecalled(appr.TriggerMessageID) {
				r.store.CancelPendingWrite(actionID)
				return updated, true, fmt.Errorf("原请求消息已撤回，未执行写入")
			}
			go func() {
				notice := fmt.Sprintf("%s审批单 `%s` 已通过，已排队执行，完成后会回复结果。", mention, appr.ActionID)
				_, _ = r.replyHelper(r.baseCtx, client, msg, notice, chatType != "p2p")
				r.executeWorkTurn(r.baseCtx, nil, bot, client, msg, cleanText, quotedText, chatContext, atts, appr.RequesterName, appr.ChatName, false, "write", title, existing, fmt.Sprintf("主人已批准写入审批单 %s，进入工作区执行", appr.ActionID), appr.ActionID)
			}()
		}
	}
	return updated, true, nil
}

func formatRequesterMention(platform, chatType, openID, name string) string {
	if chatType == "p2p" {
		return ""
	}
	oid := strings.TrimSpace(openID)
	display := strings.TrimSpace(name)
	if im.NormalizePlatform(platform) == im.PlatformFeishu && oid != "" {
		if display == "" {
			display = "请求人"
		}
		return fmt.Sprintf(`<at user_id="%s">%s</at> `, oid, display)
	}
	if display != "" && !isRawPlatformID(display) {
		return "@" + display + " "
	}
	return ""
}

func decodePayloadAttachments(raw any) []im.Attachment {
	arr, ok := raw.([]any)
	if !ok || len(arr) == 0 {
		return nil
	}
	out := make([]im.Attachment, 0, len(arr))
	for _, it := range arr {
		m, ok := it.(map[string]any)
		if !ok {
			continue
		}
		a := im.Attachment{}
		a.Type, _ = m["type"].(string)
		a.Key, _ = m["key"].(string)
		a.Name, _ = m["name"].(string)
		a.LocalPath, _ = m["local_path"].(string)
		if a.LocalPath != "" {
			out = append(out, a)
		}
	}
	return out
}

// 免模板审批只接受已绑定主人的私聊。引用文本、编号后缀和待办数量都不能定位审批目标。
func approvalReply(bot config.BotConfig, msg im.IncomingMessage) []string {
	if bot.Platform != im.PlatformDingTalk || msg.Platform != bot.Platform || msg.ChatType != "p2p" ||
		msg.SenderType != "user" || im.IsBotSender(msg.SenderType, msg.SenderOpenID) {
		return nil
	}
	m := approvalReplyRe.FindStringSubmatch(strings.TrimSpace(msg.Text))
	if m == nil || m[2] == "" && (msg.ParentID == "" || bot.OwnerOpenID == "" || bot.OwnerOpenID != msg.SenderOpenID) {
		return nil
	}
	return m
}
