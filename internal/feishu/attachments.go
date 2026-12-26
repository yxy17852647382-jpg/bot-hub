package feishu

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

const maxAttachmentBytes = 20 << 20 // 20 MB safety cap

type Attachment struct {
	Type      string `json:"type"` // "image" | "file"
	Key       string `json:"key"`
	Name      string `json:"name"`
	LocalPath string `json:"local_path"`
}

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
		if content, ok := obj["content"].([]any); ok {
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
		f, err := os.OpenFile(target, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
		if err != nil {
			continue
		}
		_, copyErr := io.Copy(f, io.LimitReader(resp.File, maxAttachmentBytes))
		_ = f.Close()
		if copyErr != nil {
			_ = os.Remove(target)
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
	req := larkim.NewGetMessageReqBuilder().MessageId(messageID).Build()
	resp, err := c.api.Im.Message.Get(ctx, req)
	if err != nil {
		return "", "", "", err
	}
	if !resp.Success() || resp.Data == nil || len(resp.Data.Items) == 0 || resp.Data.Items[0] == nil {
		return "", "", "", fmt.Errorf("feishu get message failed (%d): %s", resp.Code, resp.Msg)
	}
	it := resp.Data.Items[0]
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
