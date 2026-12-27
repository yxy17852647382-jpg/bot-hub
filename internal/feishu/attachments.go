package feishu

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/agent-bridge/bot-hub/internal/im"
	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

const maxAttachmentBytes = 20 << 20 // 20 MB safety cap

type Attachment = im.Attachment

var safeFileRe = regexp.MustCompile(`[^a-zA-Z0-9._\-\p{Han}]+`)

func sanitizeFilename(name string) string {
	name = filepath.Base(strings.TrimSpace(name))
	name = safeFileRe.ReplaceAllString(name, "_")
	name = strings.Trim(name, "._")
	if name == "" {
		return "attachment"
	}
	if len(name) > 80 {
		name = name[:80]
	}
	return name
}

// ExtractMediaRefs extracts all image_keys and file_keys from a Feishu message (image, file, or rich-text post).
func ExtractMediaRefs(msgType, contentRaw string) []Attachment {
	var obj map[string]any
	if err := json.Unmarshal([]byte(contentRaw), &obj); err != nil {
		return nil
	}
	var refs []Attachment
	switch msgType {
	case "image":
		if k, ok := obj["image_key"].(string); ok && k != "" {
			refs = append(refs, Attachment{Type: "image", Key: k, Name: k + ".png"})
		}
	case "file":
		if k, ok := obj["file_key"].(string); ok && k != "" {
			fn, _ := obj["file_name"].(string)
			if fn == "" {
				fn = k
			}
			refs = append(refs, Attachment{Type: "file", Key: k, Name: sanitizeFilename(fn)})
		}
	case "post":
		// Unwrap locale wrapper ({"zh_cn":{"content":[...]}}) when present
		postObj := obj
		if _, hasContent := postObj["content"]; !hasContent {
			for _, loc := range []string{"zh_cn", "en_us", "ja_jp"} {
				if sub, ok := obj[loc].(map[string]any); ok {
					postObj = sub
					break
				}
			}
		}
		if content, ok := postObj["content"].([]any); ok {
			idx := 0
			for _, row := range content {
				arr, ok := row.([]any)
				if !ok {
					continue
				}
				for _, elem := range arr {
					em, ok := elem.(map[string]any)
					if !ok {
						continue
					}
					if tag, _ := em["tag"].(string); tag == "img" {
						if k, ok := em["image_key"].(string); ok && k != "" {
							idx++
							refs = append(refs, Attachment{Type: "image", Key: k, Name: fmt.Sprintf("img_%d_%s.png", idx, k[:min(8, len(k))])})
						}
					}
				}
			}
		}
	}
	return refs
}

// DownloadAttachments downloads all images/files referenced in a Feishu message into destDir/<messageID>/.
func (c *BotClient) DownloadAttachments(ctx context.Context, messageID, msgType, contentRaw, destRoot string) []Attachment {
	if c == nil || c.api == nil || messageID == "" {
		return nil
	}
	refs := ExtractMediaRefs(msgType, contentRaw)
	if len(refs) == 0 {
		return nil
	}
	dir := filepath.Join(destRoot, sanitizeFilename(messageID))
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil
	}
	var out []Attachment
	for _, ref := range refs {
		resType := "image"
		if ref.Type == "file" {
			resType = "file"
		}
		req := larkim.NewGetMessageResourceReqBuilder().
			MessageId(messageID).
			FileKey(ref.Key).
			Type(resType).
			Build()
		resp, err := c.api.Im.MessageResource.Get(ctx, req)
		if err != nil || !resp.Success() || resp.File == nil {
			continue
		}
		target := filepath.Join(dir, sanitizeFilename(ref.Name))
		tmpTarget := target + ".tmp"
		f, err := os.OpenFile(tmpTarget, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
		if err != nil {
			continue
		}
		n, copyErr := io.Copy(f, io.LimitReader(resp.File, maxAttachmentBytes+1))
		_ = f.Close()
		if copyErr != nil || n > maxAttachmentBytes {
			_ = os.Remove(tmpTarget)
			continue
		}
		if err := os.Rename(tmpTarget, target); err != nil {
			_ = os.Remove(tmpTarget)
			continue
		}
		ref.LocalPath = target
		out = append(out, ref)
	}
	return out
}

// GetMessageDetail fetches a single Feishu message by message_id (used to retrieve quoted parent message text).
func (c *BotClient) GetMessageDetail(ctx context.Context, messageID string) (text string, msgType string, contentRaw string, err error) {
	if c == nil || c.api == nil || messageID == "" {
		return "", "", "", fmt.Errorf("client or message_id empty")
	}
	req := larkim.NewGetMessageReqBuilder().
		MessageId(messageID).
		CardMsgContentType("raw_card_content").
		UserIdType("open_id").
		Build()
	resp, err := c.api.Im.Message.Get(ctx, req)
	if err != nil {
		return "", "", "", err
	}
	if !resp.Success() || resp.Data == nil || len(resp.Data.Items) == 0 || resp.Data.Items[0] == nil {
		return "", "", "", fmt.Errorf("feishu get message failed (%d): %s", resp.Code, resp.Msg)
	}
	it := resp.Data.Items[0]
	if it.Deleted != nil && *it.Deleted {
		return "", "", "", nil
	}
	msgType = strPtr(it.MsgType)
	if it.Body != nil {
		contentRaw = strPtr(it.Body.Content)
	}
	var mentions []Mention
	for _, m := range it.Mentions {
		if m != nil {
			mentions = append(mentions, Mention{Key: strPtr(m.Key), OpenID: strPtr(m.Id), Name: strPtr(m.Name)})
		}
	}
	text = extractMessageText(msgType, contentRaw, mentions)
	return text, msgType, contentRaw, nil
}

// GetReplyChain 沿 parent_id 递归向上拉取引用回复链（带环检测与深度上限），按时间正序返回，
// 并下载链路中最近一条带图片/文件消息的附件。
func (c *BotClient) GetReplyChain(ctx context.Context, parentID string, maxDepth int, destRoot string) ([]im.HistoryMessage, []Attachment, error) {
	if c == nil || c.api == nil || strings.TrimSpace(parentID) == "" {
		return nil, nil, nil
	}
	if maxDepth <= 0 {
		maxDepth = 6
	}
	visited := make(map[string]struct{}, maxDepth)
	var rev []im.HistoryMessage
	var atts []Attachment
	curID := strings.TrimSpace(parentID)

	var firstErr error
	for depth := 0; depth < maxDepth && curID != ""; depth++ {
		if _, seen := visited[curID]; seen {
			break
		}
		visited[curID] = struct{}{}

		req := larkim.NewGetMessageReqBuilder().
			MessageId(curID).
			CardMsgContentType("raw_card_content").
			UserIdType("open_id").
			Build()
		resp, err := c.api.Im.Message.Get(ctx, req)
		if err != nil {
			if depth == 0 {
				firstErr = err
			}
			break
		}
		if !resp.Success() || resp.Data == nil || len(resp.Data.Items) == 0 || resp.Data.Items[0] == nil {
			if depth == 0 {
				firstErr = fmt.Errorf("feishu get message failed (%d): %s", resp.Code, resp.Msg)
			}
			break
		}
		it := resp.Data.Items[0]
		if it.Deleted != nil && *it.Deleted {
			curID = strings.TrimSpace(strPtr(it.ParentId))
			continue
		}
		hm, contentRaw := c.toHistoryMessage(ctx, it)
		if strings.TrimSpace(hm.Text) != "" {
			rev = append(rev, hm)
		}
		if len(atts) == 0 && destRoot != "" && (hm.MessageType == "image" || hm.MessageType == "file" || hm.MessageType == "post") {
			if downloaded := c.DownloadAttachments(ctx, hm.MessageID, hm.MessageType, contentRaw, destRoot); len(downloaded) > 0 {
				atts = downloaded
			}
		}
		curID = strings.TrimSpace(hm.ParentID)
	}

	// 反转为时间正序（最早的引用在前）
	for i, j := 0, len(rev)-1; i < j; i, j = i+1, j-1 {
		rev[i], rev[j] = rev[j], rev[i]
	}
	return rev, atts, firstErr
}

// ListRecentMessages 调用飞书 GET /open-apis/im/v1/messages 按容器（thread 或 chat）回溯最近消息。
// 遇到缺少 im:message.group_msg 等权限错误时记录 24h 冷却并静默降级返回空列表。
func (c *BotClient) ListRecentMessages(ctx context.Context, containerType, containerID string, limit int) ([]im.HistoryMessage, error) {
	if c == nil || c.api == nil || strings.TrimSpace(containerID) == "" {
		return nil, nil
	}
	if containerType != "thread" {
		containerType = "chat"
	}
	if limit <= 0 {
		limit = 15
	}
	if limit > 50 {
		limit = 50
	}

	denyKey := containerType + ":" + containerID
	if until, ok := c.listDenyUntil.Load(denyKey); ok {
		if ts, ok2 := until.(time.Time); ok2 && time.Now().Before(ts) {
			return nil, nil
		}
		c.listDenyUntil.Delete(denyKey)
	}

	req := larkim.NewListMessageReqBuilder().
		ContainerIdType(containerType).
		ContainerId(containerID).
		SortType("ByCreateTimeDesc").
		PageSize(limit).
		CardMsgContentType("raw_card_content").
		Build()
	resp, err := c.api.Im.Message.List(ctx, req)
	if err != nil {
		return nil, err
	}
	if !resp.Success() {
		if isFeishuPermissionErr(resp.Code, resp.Msg) {
			c.listDenyUntil.Store(denyKey, time.Now().Add(24*time.Hour))
			log.Printf("[feishu:%s] list messages permission denied (%s/%s code=%d), cooling down 24h", c.BotID, containerType, containerID, resp.Code)
			return nil, nil
		}
		return nil, fmt.Errorf("feishu list messages failed (%d): %s", resp.Code, resp.Msg)
	}
	if resp.Data == nil || len(resp.Data.Items) == 0 {
		return nil, nil
	}

	var rev []im.HistoryMessage
	for _, it := range resp.Data.Items {
		if it == nil || (it.Deleted != nil && *it.Deleted) {
			continue
		}
		hm, _ := c.toHistoryMessage(ctx, it)
		if strings.TrimSpace(hm.Text) == "" {
			continue
		}
		rev = append(rev, hm)
	}
	// ByCreateTimeDesc 返回倒序，反转为时间正序
	for i, j := 0, len(rev)-1; i < j; i, j = i+1, j-1 {
		rev[i], rev[j] = rev[j], rev[i]
	}
	return rev, nil
}

func (c *BotClient) toHistoryMessage(ctx context.Context, it *larkim.Message) (im.HistoryMessage, string) {
	msgType := strPtr(it.MsgType)
	contentRaw := ""
	if it.Body != nil {
		contentRaw = strPtr(it.Body.Content)
	}
	var mentions []Mention
	for _, m := range it.Mentions {
		if m != nil {
			mentions = append(mentions, Mention{Key: strPtr(m.Key), OpenID: strPtr(m.Id), Name: strPtr(m.Name)})
		}
	}
	text := extractMessageText(msgType, contentRaw, mentions)
	senderID := ""
	senderType := ""
	senderName := ""
	if it.Sender != nil {
		senderID = strPtr(it.Sender.Id)
		senderType = strPtr(it.Sender.SenderType)
	}
	if senderType == "app" {
		senderName = "机器人"
	} else if senderID != "" {
		// 优先命中本地缓存，避免历史拉取触发大量慢速联系人查询
		if v, ok := c.nameCache.Load(senderID); ok {
			senderName = v.(string)
		} else {
			rCtx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
			senderName = c.ResolveUserName(rCtx, senderID)
			cancel()
		}
	}
	if senderName == "" {
		senderName = senderID
	}
	return im.HistoryMessage{
		MessageID:    strPtr(it.MessageId),
		ParentID:     strPtr(it.ParentId),
		RootID:       strPtr(it.RootId),
		ThreadID:     strPtr(it.ThreadId),
		SenderID:     senderID,
		SenderName:   senderName,
		SenderType:   senderType,
		MessageType:  msgType,
		Text:         text,
		CreateTimeMs: parseCreateTimeMs(strPtr(it.CreateTime)),
	}, contentRaw
}

func isFeishuPermissionErr(code int, msg string) bool {
	switch code {
	case 230027, 99991672, 99991663, 230002:
		return true
	}
	low := strings.ToLower(msg)
	return strings.Contains(low, "permission") ||
		strings.Contains(low, "scope") ||
		strings.Contains(low, "forbidden") ||
		strings.Contains(low, "group_msg") ||
		strings.Contains(low, "no access")
}

// UploadAndSendImage uploads a local image (PNG/JPG/GIF/WEBP) to Feishu and sends/replies it as an image message.
func (c *BotClient) UploadAndSendImage(ctx context.Context, imagePath, replyMessageID, chatID string, inThread bool) (string, error) {
	if c == nil || c.api == nil {
		return "", fmt.Errorf("feishu api client not initialized")
	}
	f, err := os.Open(imagePath)
	if err != nil {
		return "", err
	}
	defer f.Close()

	upReq := larkim.NewCreateImageReqBuilder().
		Body(larkim.NewCreateImageReqBodyBuilder().
			ImageType("message").
			Image(f).
			Build()).
		Build()
	upResp, err := c.api.Im.Image.Create(ctx, upReq)
	if err != nil {
		return "", err
	}
	if !upResp.Success() || upResp.Data == nil || strPtr(upResp.Data.ImageKey) == "" {
		return "", fmt.Errorf("feishu upload image failed (%d): %s", upResp.Code, upResp.Msg)
	}
	imgKey := strPtr(upResp.Data.ImageKey)
	contentBytes, _ := json.Marshal(map[string]string{"image_key": imgKey})

	if replyMessageID != "" {
		req := larkim.NewReplyMessageReqBuilder().
			MessageId(replyMessageID).
			Body(larkim.NewReplyMessageReqBodyBuilder().
				MsgType(larkim.MsgTypeImage).
				Content(string(contentBytes)).
				ReplyInThread(inThread).
				Build()).
			Build()
		resp, err := c.api.Im.Message.Reply(ctx, req)
		if err == nil && resp.Success() && resp.Data != nil {
			return strPtr(resp.Data.MessageId), nil
		}
	}
	req := larkim.NewCreateMessageReqBuilder().
		ReceiveIdType("chat_id").
		Body(larkim.NewCreateMessageReqBodyBuilder().
			ReceiveId(chatID).
			MsgType(larkim.MsgTypeImage).
			Content(string(contentBytes)).
			Build()).
		Build()
	resp, err := c.api.Im.Message.Create(ctx, req)
	if err != nil {
		return "", err
	}
	if !resp.Success() {
		return "", fmt.Errorf("feishu send image failed (%d): %s", resp.Code, resp.Msg)
	}
	if resp.Data != nil {
		return strPtr(resp.Data.MessageId), nil
	}
	return "", nil
}
