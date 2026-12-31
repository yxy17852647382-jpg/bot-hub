package feishu

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/agent-bridge/bot-hub/internal/im"
	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

type Attachment = im.Attachment

func sanitizeFilename(name string) string {
	return im.SanitizeFilename(name)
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
	case "file", "media":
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

type resourceStreamFetcher func(ctx context.Context, messageID, fileKey, resType string) (io.ReadCloser, error)

// downloadAttachmentsWith is the shared Feishu media download pipeline reused by both
// Bot (tenant_access_token) and Personal Custody (user_access_token) identities.
func downloadAttachmentsWith(ctx context.Context, messageID, msgType, contentRaw, destRoot string, fetch resourceStreamFetcher) []Attachment {
	if strings.TrimSpace(messageID) == "" || strings.TrimSpace(destRoot) == "" || fetch == nil {
		return nil
	}
	refs := ExtractMediaRefs(msgType, contentRaw)
	if len(refs) == 0 {
		return nil
	}
	dir := filepath.Join(destRoot, im.SanitizeFilename(messageID))
	var out []Attachment
	for _, ref := range refs[:min(len(refs), 6)] {
		if ctx.Err() != nil {
			break
		}
		dir := filepath.Join(dir, im.SanitizeFilename(ref.Key))
		existingPath := filepath.Join(dir, im.SanitizeFilename(ref.Name))
		if st, statErr := os.Stat(existingPath); statErr == nil && !st.IsDir() && st.Size() > 0 && st.Size() <= im.MaxAttachmentBytes {
			ref.LocalPath = existingPath
			out = append(out, ref)
			continue
		}
		resType := "image"
		if ref.Type == "file" {
			resType = "file"
		}
		rc, err := fetch(ctx, messageID, ref.Key, resType)
		if err != nil || rc == nil {
			continue
		}
		target, saveErr := im.SaveAttachmentStream(dir, ref.Name, rc)
		_ = rc.Close()
		if saveErr != nil {
			continue
		}
		ref.LocalPath = target
		out = append(out, ref)
	}
	return out
}

// DownloadAttachments downloads all images/files referenced in a Feishu message into destRoot/<messageID>/.
func (c *BotClient) DownloadAttachments(ctx context.Context, messageID, msgType, contentRaw, destRoot string) []Attachment {
	if c == nil || c.api == nil {
		return nil
	}
	return downloadAttachmentsWith(ctx, messageID, msgType, contentRaw, filepath.Join(destRoot, "bot", im.SanitizeFilename(c.BotID)), func(ctx context.Context, mid, fileKey, resType string) (io.ReadCloser, error) {
		req := larkim.NewGetMessageResourceReqBuilder().
			MessageId(mid).
			FileKey(fileKey).
			Type(resType).
			Build()
		resp, err := c.api.Im.MessageResource.Get(ctx, req)
		if err != nil || !resp.Success() || resp.File == nil {
			if err != nil {
				return nil, err
			}
			return nil, fmt.Errorf("feishu bot resource get failed (%d): %s", resp.Code, resp.Msg)
		}
		if rc, ok := resp.File.(io.ReadCloser); ok {
			return rc, nil
		}
		return io.NopCloser(resp.File), nil
	})
}

func (c *BotClient) getMessage(ctx context.Context, messageID string) (*larkim.Message, error) {
	if c == nil || c.api == nil || messageID == "" {
		return nil, fmt.Errorf("client or message_id empty")
	}
	req := larkim.NewGetMessageReqBuilder().
		MessageId(messageID).
		CardMsgContentType("raw_card_content").
		UserIdType("open_id").
		Build()
	resp, err := c.api.Im.Message.Get(ctx, req)
	if err != nil {
		return nil, err
	}
	if !resp.Success() || resp.Data == nil || len(resp.Data.Items) == 0 || resp.Data.Items[0] == nil {
		return nil, fmt.Errorf("feishu get message failed (%d): %s", resp.Code, resp.Msg)
	}
	it := resp.Data.Items[0]
	if it.Deleted != nil && *it.Deleted {
		return nil, nil
	}
	return it, nil
}

// 按飞书返回的实际位置生成跳转链接。首条回复发出前可能只有群内位置。
func (c *BotClient) MessageLink(ctx context.Context, chatID, messageID string) string {
	it, err := c.getMessage(ctx, messageID)
	if err != nil || it == nil || strPtr(it.ChatId) != chatID || strPtr(it.MessageId) != messageID {
		return ""
	}
	if link := strPtr(it.MessageAppLink); strings.HasPrefix(link, "https://applink.feishu.cn/") || strings.HasPrefix(link, "https://applink.larksuite.com/") {
		return link
	}
	chat := ChatAppLink(c.Brand, chatID)
	if chat == "" {
		return ""
	}
	if thread := strPtr(it.ThreadId); thread != "" {
		if pos, e := strconv.Atoi(strPtr(it.ThreadMessagePosition)); e == nil && pos >= -1 {
			base, _, _ := strings.Cut(chat, "/client/")
			values := url.Values{"open_chat_id": {chatID}, "open_thread_id": {thread}, "openchatid": {chatID}, "openthreadid": {thread}, "thread_position": {strconv.Itoa(pos)}}
			return base + "/client/thread/open?" + values.Encode()
		}
	}
	if pos, e := strconv.Atoi(strPtr(it.MessagePosition)); e == nil && pos >= 0 {
		return chat + "&position=" + strconv.Itoa(pos)
	}
	return ""
}

func (c *BotClient) GetMessageDetail(ctx context.Context, messageID string) (text string, msgType string, contentRaw string, err error) {
	it, err := c.getMessage(ctx, messageID)
	if err != nil || it == nil {
		return "", "", "", err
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
			WithSenderName(true).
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
		hm, contentRaw := c.toHistoryMessage(it)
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

// ListRecentMessages 调用飞书 GET /open-apis/im/v1/messages 按容器回溯本轮之前的消息。
// 遇到缺少 im:message.group_msg 等权限错误时记录 24h 冷却并静默降级返回空列表。
func (c *BotClient) ListRecentMessages(ctx context.Context, containerType, containerID string, limit int, beforeMs int64) ([]im.HistoryMessage, error) {
	if c == nil || c.api == nil || strings.TrimSpace(containerID) == "" || beforeMs <= 0 {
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

	builder := larkim.NewListMessageReqBuilder().
		ContainerIdType(containerType).
		ContainerId(containerID).
		WithSenderName(true).
		SortType("ByCreateTimeDesc").
		PageSize(min(limit+1, 50)).
		CardMsgContentType("raw_card_content")
	// 群聊接口只支持秒级截止，话题接口不支持时间范围。两者都按毫秒严格过滤。
	if containerType == "chat" {
		builder.EndTime(strconv.FormatInt(beforeMs/1000+1, 10))
	}
	var rev []im.HistoryMessage
	// 排队期间的新消息可能占满首页，有限翻页查找更早的记录。
	for page := 0; page < 3 && len(rev) < limit; page++ {
		resp, err := c.api.Im.Message.List(ctx, builder.Build())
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
			break
		}
		for _, it := range resp.Data.Items {
			if it == nil || (it.Deleted != nil && *it.Deleted) {
				continue
			}
			created := parseCreateTimeMs(strPtr(it.CreateTime))
			if created <= 0 || created >= beforeMs {
				continue
			}
			hm, _ := c.toHistoryMessage(it)
			if strings.TrimSpace(hm.Text) != "" || len(ExtractMediaRefs(hm.MessageType, hm.ContentRaw)) > 0 {
				rev = append(rev, hm)
			}
			if len(rev) == limit {
				break
			}
		}
		if resp.Data.HasMore == nil || !*resp.Data.HasMore || strPtr(resp.Data.PageToken) == "" {
			break
		}
		builder.PageToken(*resp.Data.PageToken)
	}
	// ByCreateTimeDesc 返回倒序，反转为时间正序
	for i, j := 0, len(rev)-1; i < j; i, j = i+1, j-1 {
		rev[i], rev[j] = rev[j], rev[i]
	}
	return rev, nil
}

func (c *BotClient) toHistoryMessage(it *larkim.Message) (im.HistoryMessage, string) {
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
	text := historyText(msgType, contentRaw, mentions)
	var senderID, senderType, senderName string
	if it.Sender != nil {
		senderID = strPtr(it.Sender.Id)
		senderType = strPtr(it.Sender.SenderType)
		senderName = strPtr(it.Sender.SenderName)
	}
	if senderName == "" && senderID != "" {
		if v, ok := c.nameCache.Load(senderID); ok {
			senderName, _ = v.(string)
		}
	}
	var updated int64
	if it.Updated != nil && *it.Updated {
		updated = parseCreateTimeMs(strPtr(it.UpdateTime))
	}
	return im.HistoryMessage{
		ContentRaw: contentRaw, Mentions: mentions,
		UpdatedMS:    updated,
		ChatID:       strPtr(it.ChatId),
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
		// 原消息的回复可能已经送达，不能改发到群里或重复发送。
		if err != nil {
			return "", err
		}
		if !resp.Success() || resp.Data == nil || strPtr(resp.Data.MessageId) == "" {
			return "", fmt.Errorf("飞书图片回复未确认（%d）", resp.Code)
		}
		return strPtr(resp.Data.MessageId), nil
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

// 改编自 cc-connect platform/feishu/thread_files.go（MIT）。从最新向前扫描到该发起人上次有效点名。
// 调用者只传入通过当前身份查到的会话记录。显式引用和本轮附件由入口优先处理。
func PriorMedia(msg im.IncomingMessage, items []im.HistoryMessage, after, before int64, skip map[string]struct{}, recipients ...string) []im.HistoryMessage {
	if msg.SenderOpenID == "" || before <= 0 || im.IsBotSender(msg.SenderType, msg.SenderOpenID) {
		return nil
	}
	items = slices.Clone(items)
	slices.SortStableFunc(items, func(a, b im.HistoryMessage) int {
		if a.CreateTimeMs > b.CreateTimeMs {
			return -1
		}
		if a.CreateTimeMs < b.CreateTimeMs {
			return 1
		}
		return 0
	})
	var picked []im.HistoryMessage
	seen := map[string]bool{}
	for _, h := range items {
		if h.MessageID == "" || h.ChatID != msg.ChatID || h.SenderID != msg.SenderOpenID || h.CreateTimeMs >= before || h.CreateTimeMs <= after || h.UpdatedMS >= before || !msg.InHistory(h) || h.SenderType == "system" || im.IsBotSender(h.SenderType, h.SenderID) {
			continue
		}
		if im.MentionsID(h.Mentions, recipients...) || strings.TrimSpace(h.Text) == "/new" {
			break
		}
		if _, ok := skip[h.MessageID]; ok || seen[h.MessageID] || len(ExtractMediaRefs(h.MessageType, h.ContentRaw)) == 0 {
			continue
		}
		if len(h.Mentions) > 0 {
			continue
		}
		seen[h.MessageID] = true
		picked = append(picked, h)
		if len(picked) >= 6 {
			break
		}
	}
	slices.Reverse(picked)
	return picked
}

// SDK 会从 Reader.Name 取 multipart 文件名，和 file_name 字段保持一致。
type namedUpload struct {
	io.Reader
	name string
}

func (f namedUpload) Name() string { return f.name }

// SendFile 上传后只回复触发消息。原消息失效或平台未确认时，不改发到群。
func (c *BotClient) SendFile(ctx context.Context, src im.IncomingMessage, file im.FileAttachment) (string, error) {
	if c.api == nil || src.BotID != c.BotID || src.MessageID == "" {
		return "", fmt.Errorf("无法确认飞书原消息")
	}
	kind := larkim.CreateFileFileTypeStream
	switch strings.ToLower(filepath.Ext(file.Name)) {
	case ".pdf":
		kind = larkim.CreateFileFileTypePdf
	case ".doc", ".docx":
		kind = larkim.CreateFileFileTypeDoc
	case ".xls", ".xlsx", ".csv":
		kind = larkim.CreateFileFileTypeXls
	case ".ppt", ".pptx":
		kind = larkim.CreateFileFileTypePpt
	}
	body := larkim.NewCreateFileReqBodyBuilder().FileType(kind).FileName(file.Name).File(namedUpload{bytes.NewReader(file.Data), file.Name}).Build()
	resp, err := c.api.Im.File.Create(ctx, larkim.NewCreateFileReqBuilder().Body(body).Build())
	if err != nil || !resp.Success() || resp.Data == nil || strPtr(resp.Data.FileKey) == "" {
		return "", fmt.Errorf("飞书文件上传未确认")
	}
	raw, _ := json.Marshal(map[string]string{"file_key": *resp.Data.FileKey})
	mid, code, _, err := c.sendReplyRaw(ctx, src.MessageID, "file", string(raw), src.ChatType == "group")
	if err != nil || code != 0 || mid == "" {
		return "", fmt.Errorf("飞书文件回复未确认")
	}
	return mid, nil
}
