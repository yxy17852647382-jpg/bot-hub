package router

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/agent-bridge/bot-hub/internal/config"
	"github.com/agent-bridge/bot-hub/internal/im"
)

// 只取本轮目录的顶层成品，不解析模型回复中的路径，也不递归工作区。
var deliveryName = regexp.MustCompile(`(?i)^[\p{L}\p{N}][\p{L}\p{N} ._()（）-]*\.(pdf|docx?|xlsx?|pptx?|csv|tsv|txt|md|json|html|png|jpe?g|webp|gif)$`)

func (r *Router) readDelivery(root *os.Root) ([]im.FileAttachment, string) {
	dir, err := root.Open(".")
	if err != nil {
		return nil, "无法读取本轮交付目录，未回传文件。"
	}
	defer dir.Close()
	names, err := dir.Readdirnames(im.MaxDeliveryFiles + 1)
	if err != nil && err != io.EOF {
		return nil, "无法读取本轮交付目录，未回传文件。"
	}
	if len(names) == 0 {
		return nil, ""
	}
	if len(names) > im.MaxDeliveryFiles {
		return nil, fmt.Sprintf("本轮文件超过 %d 个，未回传。", im.MaxDeliveryFiles)
	}
	slices.Sort(names)
	var files []im.FileAttachment
	remaining := int64(im.MaxAttachmentBytes)
	const rejected = "文件不符合回传要求，未发送。"
	for _, name := range names {
		if !deliveryName.MatchString(name) || strings.EqualFold(name, "ROLE.md") || r.RedactReviewText(name) != name {
			return nil, rejected
		}
		info, err := root.Lstat(name)
		if err != nil || !info.Mode().IsRegular() || info.Size() == 0 {
			return nil, rejected
		}
		if info.Size() > remaining {
			return nil, fmt.Sprintf("文件总大小超过 %d MiB，未发送。", im.MaxAttachmentBytes>>20)
		}
		f, err := root.OpenFile(name, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
		if err != nil {
			return nil, rejected
		}
		stat, err := f.Stat()
		if err != nil || !os.SameFile(info, stat) || stat.Sys().(*syscall.Stat_t).Nlink != 1 {
			f.Close()
			return nil, rejected
		}
		data, err := io.ReadAll(io.LimitReader(f, info.Size()+1))
		f.Close()
		if err != nil || int64(len(data)) != info.Size() {
			return nil, rejected
		}
		text := string(data)
		if r.RedactReviewText(text) != text || strings.Contains(text, root.Name()) {
			return nil, "文件中包含敏感信息或内部路径，未发送。"
		}
		remaining -= int64(len(data))
		files = append(files, im.FileAttachment{Name: name, Data: data})
	}
	return files, ""
}

// 只在工作结果已提交后调用。先核对整批文件，再逐个确认，失败或结果不明时不重发。
func (r *Router) deliverFiles(ctx context.Context, b config.BotConfig, client im.Client, m im.IncomingMessage, root *os.Root) (string, bool) {
	files, problem := r.readDelivery(root)
	if problem != "" || len(files) == 0 {
		return problem, false
	}
	sender, ok := client.(im.FileSender)
	if !ok || m.Recovered || im.IsBotSender(m.SenderType, m.SenderOpenID) || m.MessageID == "" || m.BotID != b.BotID ||
		m.Platform != client.Platform() || m.ChatID == "" || m.SenderOpenID == "" || (m.ChatType != "p2p" && m.ChatType != "group") {
		return "无法确认原会话，未回传文件。", false
	}
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	var sent []string
	for _, file := range files {
		live, valid := r.currentWorkBot(b, false)
		if !valid || !r.cfg.PolicySnapshot().Enabled || r.BotClient(b.BotID) != client ||
			r.groupGate(live, m, live.GroupFor(m.ChatID).Role) != "" || ctx.Err() != nil || r.isRecalled(m.MessageID) {
			return fmt.Sprintf("已停止回传，已确认 %d/%d 个文件。", len(sent), len(files)), false
		}
		mid, err := sender.SendFile(ctx, m, file)
		if err != nil || mid == "" {
			return fmt.Sprintf("文件回传仅确认 %d/%d 个，请核对原会话，未重复发送。", len(sent), len(files)), false
		}
		sent = append(sent, file.Name)
	}
	return "已回传文件 " + strings.Join(sent, "、"), true
}

// 执行器可能返回本地下载链接，临时交付路径不进入消息、摘要或会话历史。
func withoutDeliveryPath(text, dir string) string {
	if dir == "" {
		return text
	}
	var lines []string
	for _, line := range strings.Split(text, "\n") {
		if !strings.Contains(line, filepath.Base(dir)) {
			lines = append(lines, line)
		}
	}
	return strings.TrimSpace(strings.Join(lines, "\n"))
}
