package dingtalk

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/agent-bridge/bot-hub/internal/config"
	"github.com/agent-bridge/bot-hub/internal/im"
	"github.com/google/uuid"
	qrcode "github.com/skip2/go-qrcode"
)

type DWSAccountStatus struct {
	Installed        bool   `json:"installed"`
	BinPath          string `json:"bin_path,omitempty"`
	Version          string `json:"version,omitempty"`
	LoggedIn         bool   `json:"logged_in"`
	UserName         string `json:"user_name,omitempty"`
	OrgName          string `json:"org_name,omitempty"`
	CorpID           string `json:"corp_id,omitempty"`
	UserID           string `json:"user_id,omitempty"`
	OpenDingTalkID   string `json:"open_dingtalk_id,omitempty"`
	RefreshExpiresAt string `json:"refresh_expires_at,omitempty"`
	Error            string `json:"error,omitempty"`
}

type DWSLoginSession struct {
	ID           string            `json:"id"`
	Status       string            `json:"status"` // "pending" | "qr_ready" | "succeeded" | "failed"
	VerifyURL    string            `json:"verify_url,omitempty"`
	UserCode     string            `json:"user_code,omitempty"`
	QRPNGDataURI string            `json:"qr_png_data_uri,omitempty"`
	Error        string            `json:"error,omitempty"`
	Account      *DWSAccountStatus `json:"account,omitempty"`
}

type DWSChatItem struct {
	ChatID   string `json:"chat_id"`
	ChatType string `json:"chat_type"` // "p2p" | "group"
	Name     string `json:"name"`
	Muted    bool   `json:"muted,omitempty"`
}

type DWSMessage struct {
	ThreadID         string
	RootID, ParentID string
	MessageID        string
	ChatID           string
	ChatType         string // "p2p" | "group"
	ChatName         string
	SenderType       string
	SenderID         string
	SenderName       string
	MessageType      string
	HasMedia         bool
	AtAll            bool
	Mentions         []im.Mention
	Text             string
	CreateMs         int64
}

var (
	urlExtractRe  = regexp.MustCompile(`https?://[^\s"'<>]+`)
	codeExtractRe = regexp.MustCompile(`\b([A-Z0-9]{4}-[A-Z0-9]{4}|[A-Z0-9]{6,10})\b`)

	dwsSelfOpenIDMu    sync.RWMutex
	dwsSelfOpenIDCache = map[string]string{}
)

func DetectDWSBinary(cfg *config.Config) string {
	if cfg != nil {
		bins := cfg.BinariesSnapshot()
		if strings.TrimSpace(bins.Dws) != "" {
			p := config.ExpandPath(bins.Dws)
			if st, err := os.Stat(p); err == nil && !st.IsDir() {
				return p
			}
		}
	}
	home, _ := os.UserHomeDir()
	return config.DetectBinary(
		"dws",
		filepath.Join(home, ".local", "bin", "dws"),
		"/opt/homebrew/bin/dws",
		"/usr/local/bin/dws",
	)
}

func runDWS(ctx context.Context, bin string, args ...string) ([]byte, error) {
	if bin == "" {
		return nil, fmt.Errorf("未安装钉钉官方 CLI (dws)，请在「环境依赖」点击一键安装")
	}
	cmd := exec.CommandContext(ctx, bin, args...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		msg := extractDWSErrorMessage(string(out))
		if msg == "" {
			msg = err.Error()
		}
		return out, fmt.Errorf("%s", msg)
	}
	return out, nil
}

// QueryDWSStatus probes local dws installation and logged-in DingTalk account info.
func QueryDWSStatus(ctx context.Context, bin string) DWSAccountStatus {
	st := DWSAccountStatus{
		Installed: bin != "",
		BinPath:   bin,
	}
	if bin == "" {
		return st
	}
	vCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if out, err := exec.CommandContext(vCtx, bin, "--version").CombinedOutput(); err == nil {
		st.Version = strings.TrimSpace(strings.Split(strings.TrimSpace(string(out)), "\n")[0])
	}

	sCtx, sCancel := context.WithTimeout(ctx, 6*time.Second)
	defer sCancel()
	raw, err := runDWS(sCtx, bin, "auth", "status", "--format", "json")
	if err != nil {
		return st
	}
	var obj map[string]any
	if json.Unmarshal(extractJSONPayload(raw), &obj) != nil {
		return st
	}
	logged := boolField(obj, "authenticated") || boolField(obj, "logged_in") || boolField(obj, "loggedIn")
	if !logged {
		if strField(obj, "status") == "authenticated" || strField(obj, "status") == "logged_in" {
			logged = true
		}
	}
	// Check both snake_case (dws v1.x) and camelCase fields across versions
	userObj := firstMap(obj, "user", "profile", "account", "data")
	name := firstNonEmpty(
		strField(obj, "user_name"), strField(obj, "userName"), strField(obj, "name"),
		strField(userObj, "user_name"), strField(userObj, "name"), strField(userObj, "nick"), strField(userObj, "userName"),
	)
	uid := firstNonEmpty(
		strField(obj, "user_id"), strField(obj, "userId"), strField(obj, "union_id"), strField(obj, "unionId"),
		strField(userObj, "user_id"), strField(userObj, "userId"), strField(userObj, "staff_id"), strField(userObj, "staffId"), strField(userObj, "open_id"), strField(userObj, "openId"),
	)
	org := firstNonEmpty(
		strField(obj, "corp_name"), strField(obj, "org_name"), strField(obj, "orgName"), strField(obj, "corpName"),
		strField(userObj, "corp_name"), strField(userObj, "org_name"), strField(userObj, "orgName"), strField(userObj, "corpName"),
	)
	corpID := firstNonEmpty(strField(obj, "corp_id"), strField(obj, "corpId"), strField(userObj, "corp_id"), strField(userObj, "corpId"))
	refreshExp := firstNonEmpty(strField(obj, "refresh_expires_at"), strField(obj, "refreshExpiresAt"), strField(obj, "expires_at"))
	if name != "" || uid != "" {
		logged = true
	}
	st.LoggedIn = logged
	st.UserName = name
	st.UserID = uid
	st.OrgName = org
	st.CorpID = corpID
	st.RefreshExpiresAt = refreshExp
	return st
}

func parseDWSSelfOpenDingTalkID(raw []byte, corpID, userID string) string {
	data := extractJSONPayload(raw)
	var obj map[string]any
	if json.Unmarshal(data, &obj) != nil {
		dec := json.NewDecoder(bytes.NewReader(data))
		if dec.Decode(&obj) != nil || obj == nil {
			return ""
		}
	}
	var entries []map[string]any
	if list, ok := obj["result"].([]any); ok {
		for _, elem := range list {
			if m, ok := elem.(map[string]any); ok {
				entries = append(entries, m)
			}
		}
	} else if m := firstMap(obj, "result", "data"); m != nil {
		entries = append(entries, m)
	} else {
		entries = append(entries, obj)
	}
	fallback := ""
	for _, entry := range entries {
		emp := firstMap(entry, "orgEmployeeModel", "employee", "user")
		if emp == nil {
			emp = entry
		}
		openID := firstNonEmpty(strField(emp, "openDingTalkId"), strField(emp, "openDingtalkId"), strField(entry, "openDingTalkId"), strField(entry, "openDingtalkId"))
		if openID == "" {
			continue
		}
		if fallback == "" {
			fallback = openID
		}
		cMatch := corpID == "" || strings.EqualFold(strField(emp, "corpId"), corpID)
		uMatch := userID == "" || strField(emp, "userId") == userID
		if cMatch && uMatch {
			return openID
		}
	}
	return fallback
}

// QueryDWSSelfOpenID resolves and caches the current DingTalk account's openDingTalkId
// (used as senderId in `dws chat message list-all` / `list`), which differs from staff user_id.
func QueryDWSSelfOpenID(ctx context.Context, bin, corpID, userID string) string {
	if bin == "" {
		return ""
	}
	key := bin + "|" + strings.TrimSpace(corpID) + "|" + strings.TrimSpace(userID)
	dwsSelfOpenIDMu.RLock()
	cached := dwsSelfOpenIDCache[key]
	dwsSelfOpenIDMu.RUnlock()
	if cached != "" {
		return cached
	}
	qCtx, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()
	raw, err := runDWS(qCtx, bin, "contact", "user", "get-self", "--format", "json")
	if err != nil {
		return ""
	}
	openID := parseDWSSelfOpenDingTalkID(raw, strings.TrimSpace(corpID), strings.TrimSpace(userID))
	if openID != "" {
		dwsSelfOpenIDMu.Lock()
		dwsSelfOpenIDCache[key] = openID
		dwsSelfOpenIDMu.Unlock()
	}
	return openID
}

// DWSLoginManager manages concurrent `dws auth login --device` QR sessions.
type DWSLoginManager struct {
	mu       sync.RWMutex
	sessions map[string]*DWSLoginSession
}

func NewDWSLoginManager() *DWSLoginManager {
	return &DWSLoginManager{sessions: make(map[string]*DWSLoginSession)}
}

func (lm *DWSLoginManager) StartLogin(bin string) (*DWSLoginSession, error) {
	if bin == "" {
		return nil, fmt.Errorf("未安装钉钉官方 CLI (dws)，请先在「环境依赖」点击一键安装")
	}
	id := "dws-" + strings.ReplaceAll(uuid.New().String(), "-", "")[:10]
	sess := &DWSLoginSession{ID: id, Status: "pending"}
	lm.mu.Lock()
	lm.sessions[id] = sess
	lm.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	cmd := exec.CommandContext(ctx, bin, "auth", "login", "--device")
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		cancel()
		return nil, err
	}
	cmd.Stderr = cmd.Stdout
	if err := cmd.Start(); err != nil {
		cancel()
		return nil, fmt.Errorf("启动 dws 登录失败: %w", err)
	}

	readyCh := make(chan struct{}, 1)
	go func() {
		defer cancel()
		sc := bufio.NewScanner(stdout)
		sc.Buffer(make([]byte, 0, 64*1024), 512*1024)
		var lines []string
		for sc.Scan() {
			line := strings.TrimSpace(sc.Text())
			if line == "" {
				continue
			}
			lines = append(lines, line)
			if u := urlExtractRe.FindString(line); u != "" && strings.Contains(u, "dingtalk") {
				var qrURI string
				if pngBytes, qErr := qrcode.Encode(u, qrcode.Medium, 260); qErr == nil {
					qrURI = "data:image/png;base64," + base64.StdEncoding.EncodeToString(pngBytes)
				}
				lm.mu.Lock()
				if sess.VerifyURL == "" {
					sess.VerifyURL = u
					sess.QRPNGDataURI = qrURI
					sess.Status = "qr_ready"
					select {
					case readyCh <- struct{}{}:
					default:
					}
				}
				lm.mu.Unlock()
			}
			if m := codeExtractRe.FindString(line); m != "" && (strings.Contains(strings.ToLower(line), "code") || strings.Contains(line, "验证码")) {
				lm.mu.Lock()
				if sess.UserCode == "" {
					sess.UserCode = m
				}
				lm.mu.Unlock()
			}
		}
		waitErr := cmd.Wait()
		acc := QueryDWSStatus(context.Background(), bin)
		lm.mu.Lock()
		if waitErr == nil || acc.LoggedIn {
			sess.Status = "succeeded"
			sess.Account = &acc
		} else {
			sess.Status = "failed"
			fullOut := strings.Join(lines, "\n")
			errMsg := extractDWSErrorMessage(fullOut)
			if errMsg != "" {
				sess.Error = errMsg
			} else {
				sess.Error = waitErr.Error()
			}
		}
		lm.mu.Unlock()
		select {
		case readyCh <- struct{}{}:
		default:
		}
	}()

	select {
	case <-readyCh:
	case <-time.After(10 * time.Second):
	}
	cp, _ := lm.GetSession(id)
	return cp, nil
}

func (lm *DWSLoginManager) GetSession(id string) (*DWSLoginSession, bool) {
	lm.mu.RLock()
	defer lm.mu.RUnlock()
	s, ok := lm.sessions[id]
	if !ok {
		return nil, false
	}
	cp := *s
	return &cp, true
}

func DWSLogout(ctx context.Context, bin string) error {
	if bin == "" {
		return nil
	}
	_, err := runDWS(ctx, bin, "auth", "logout")
	return err
}

func parseDWSChatItems(raw []byte, forceChatType string) []DWSChatItem {
	items := extractArrayPayload(raw)
	out := make([]DWSChatItem, 0, len(items))
	seen := map[string]bool{}
	for _, it := range items {
		cid := firstNonEmpty(strField(it, "openConversationId"), strField(it, "conversationId"), strField(it, "chatId"), strField(it, "id"))
		if cid == "" || seen[cid] {
			continue
		}
		seen[cid] = true
		name := firstNonEmpty(strField(it, "title"), strField(it, "name"), strField(it, "conversationTitle"), cid)
		ct := forceChatType
		if ct == "" {
			ct = "group"
			rawType := strings.ToLower(firstNonEmpty(strField(it, "conversationType"), strField(it, "chatType"), strField(it, "type")))
			if rawType == "1" || rawType == "single" || rawType == "p2p" || rawType == "dm" || rawType == "direct" {
				ct = "p2p"
			}
		}
		out = append(out, DWSChatItem{
			ChatID:   cid,
			ChatType: ct,
			Name:     name,
			Muted:    it["notificationOff"] == float64(1) || boolField(it, "notificationOff") || boolField(it, "muted") || boolField(it, "isMuted") || boolField(it, "doNotDisturb"),
		})
	}
	return out
}

func DWSListConversations(ctx context.Context, bin string) ([]DWSChatItem, error) {
	// 钉钉 im/list_all_conversations 满页时可能不返回可用 nextCursor，带 --page-all 会触发 chat_list_incomplete 报错；
	// 改为单页拉取最大窗口 100 条，并在返回 partial 结果时保留已解析会话。
	raw, err := runDWS(ctx, bin, "chat", "+chat-list", "--types", "group,p2p", "--page-size", "100", "--format", "json")
	out := parseDWSChatItems(raw, "")
	if err != nil {
		if len(out) > 0 {
			return out, nil
		}
		return nil, err
	}
	return out, nil
}

func DWSSearchGroups(ctx context.Context, bin, query string) ([]DWSChatItem, error) {
	q := strings.TrimSpace(query)
	if q == "" {
		return nil, nil
	}
	raw, err := runDWS(ctx, bin, "chat", "+chat-search", "--query", q, "--limit", "50", "--format", "json")
	out := parseDWSChatItems(raw, "group")
	if err != nil {
		if len(out) > 0 {
			return out, nil
		}
		return nil, err
	}
	return out, nil
}

func DWSSearchUsers(ctx context.Context, bin, query string) ([]DWSChatItem, error) {
	q := strings.TrimSpace(query)
	if q == "" {
		return nil, nil
	}
	raw, err := runDWS(ctx, bin, "contact", "+search-user", "--query", q, "--format", "json")
	if err != nil {
		return nil, err
	}
	items := extractArrayPayload(raw)
	out := make([]DWSChatItem, 0, len(items))
	seen := map[string]bool{}
	for _, it := range items {
		uid := firstNonEmpty(strField(it, "openDingTalkId"), strField(it, "userId"), strField(it, "staffId"), strField(it, "id"))
		if uid == "" || seen[uid] {
			continue
		}
		seen[uid] = true
		name := firstNonEmpty(strField(it, "name"), strField(it, "nick"), strField(it, "userName"), uid)
		out = append(out, DWSChatItem{
			ChatID:   "user:" + uid,
			ChatType: "p2p",
			Name:     name,
		})
	}
	return out, nil
}

func dwsMessageRef(it map[string]any) DWSMessage {
	msg := DWSMessage{
		ThreadID:  strField(it, "openConvThreadId"),
		MessageID: firstNonEmpty(strField(it, "openMessageId"), strField(it, "messageId"), strField(it, "msgId"), strField(it, "id")),
		RootID:    firstNonEmpty(strField(it, "openConvThreadId"), strField(it, "rootMessageId"), strField(it, "threadId")),
		ParentID:  firstNonEmpty(strField(it, "parentMessageId"), strField(firstMap(it, "quotedMessage"), "messageId")),
		SenderID:  firstNonEmpty(strField(it, "senderId"), strField(it, "senderOpenDingTalkId"), strField(it, "senderStaffId"), strField(it, "senderOpenId")),
		CreateMs:  parseDWSCreateMs(it),
	}
	msg.ChatID = firstNonEmpty(strField(it, "openConversationId"), strField(it, "conversationId"), strField(it, "chatId"))
	msg.SenderType = strField(it, "senderType")
	msg.SenderName = firstNonEmpty(strField(it, "senderName"), strField(it, "senderNick"), strField(it, "sender"), msg.SenderID)
	msg.ChatName = firstNonEmpty(strField(it, "conversationTitle"), strField(it, "chatName"), strField(it, "title"), msg.ChatID)
	msg.MessageType, msg.HasMedia = detectDWSMedia(it)
	msg.Text = firstNonEmpty(strField(it, "text"), strField(it, "content"), strField(it, "summary"), strField(firstMap(it, "content"), "text"))
	if msg.Text == "" && msg.HasMedia {
		if msg.MessageType == "file" {
			msg.Text = "[文件]"
		} else {
			msg.Text = "[图片]"
		}
	}
	return msg
}

// 登录信息使用员工 ID，消息可能使用同一账号的开放 ID。仅在当前组织内映射。
func DWSOwnerID(ctx context.Context, bin string, st DWSAccountStatus) (string, error) {
	raw, err := runDWS(ctx, bin, "contact", "user", "get-self", "--format", "json")
	if err != nil {
		return "", err
	}
	var resp struct {
		Result []struct {
			OrgEmployeeModel struct{ CorpID, UserID, OpenDingTalkID string }
		}
	}
	if err = json.Unmarshal(extractJSONPayload(raw), &resp); err != nil {
		return "", err
	}
	for _, user := range resp.Result {
		u := user.OrgEmployeeModel
		if u.UserID != "" && u.UserID == st.UserID && u.CorpID == st.CorpID && u.OpenDingTalkID != "" {
			return u.OpenDingTalkID, nil
		}
	}
	return "", fmt.Errorf("未能核对钉钉当前组织的本人身份")
}

// 翻页不完整时不能把缺失的提及当作普通群消息，也不能推进游标。
func dwsPage(ctx context.Context, bin string, args ...string) ([]map[string]any, error) {
	raw, err := runDWS(ctx, bin, append(args, "--format", "json")...)
	if err != nil {
		return nil, err
	}
	var obj map[string]any
	if err = json.Unmarshal(extractJSONPayload(raw), &obj); err != nil {
		return nil, err
	}
	page := firstMap(obj, "paging")
	if page == nil {
		page = obj
	}
	if obj["success"] == false || page["complete"] != true || page["messagesComplete"] == false || boolField(page, "truncated") || boolField(page, "partial") || boolField(page, "hasMore") {
		return nil, fmt.Errorf("钉钉 %s 返回数据不完整", args[1])
	}
	return extractArrayPayload(raw), nil
}

func DWSListMessages(ctx context.Context, bin string, start, end time.Time) ([]DWSMessage, error) {
	items, err := dwsPage(ctx, bin, "chat", "message", "list-all", "--start", start.Format(time.DateTime), "--end", end.Format(time.DateTime), "--page-all", "--no-reactions")
	if err != nil {
		return nil, err
	}
	out := make([]DWSMessage, 0, len(items))
	seen := map[string]bool{}
	for _, it := range items {
		msg := dwsMessageRef(it)

		if msg.MessageID == "" || msg.ChatID == "" || msg.CreateMs <= 0 {
			return nil, fmt.Errorf("钉钉消息缺少标识或时间")
		}
		if seen[msg.MessageID] {
			continue
		}
		seen[msg.MessageID] = true
		if dm, ok := it["singleChat"].(bool); ok {
			msg.ChatType = "group"
			if dm {
				msg.ChatType = "p2p"
			}
		} else {
			switch strings.ToLower(fmt.Sprint(it["conversationType"])) {
			case "1", "single", "direct", "p2p":
				msg.ChatType = "p2p"
			case "2", "group":
				msg.ChatType = "group"
			default:
				return nil, fmt.Errorf("钉钉未返回会话类型")
			}
		}
		msg.AtAll = boolField(it, "atAll") || boolField(it, "isAtAll")
		users, _ := it["atUsers"].([]any)
		for _, entry := range users {
			u, _ := entry.(map[string]any)
			id := firstNonEmpty(strField(u, "staffId"), strField(u, "openDingTalkId"), strField(u, "userId"), strField(u, "dingtalkId"))
			if id != "" {
				msg.Mentions = append(msg.Mentions, im.Mention{OpenID: id, Name: strField(u, "name")})
			}
		}
		out = append(out, msg)
	}
	return out, nil
}

func DWSAtMe(ctx context.Context, bin string, start time.Time) (map[string]bool, error) {
	items, err := dwsPage(ctx, bin, "chat", "+at-me", "--start", start.Format(time.RFC3339), "--page-all", "--no-reactions")
	if err != nil {
		return nil, err
	}
	direct := make(map[string]bool, len(items))
	for _, it := range items {
		id := dwsMessageRef(it).MessageID
		if id == "" {
			return nil, fmt.Errorf("钉钉提及缺少消息标识")
		}
		direct[id] = !boolField(it, "atAll") && !boolField(it, "isAtAll")
	}
	return direct, nil
}

// 只读取已收录卡片的展示内容，不下载资源或触发交互。
func DWSReviewCards(ctx context.Context, bin string, ids []string) ([]im.ReviewCard, error) {
	items, err := dwsPage(ctx, bin, "chat", "+messages-mget", "--msg-ids", strings.Join(ids, ","), "--no-reactions", "--no-threads")
	if err != nil {
		return nil, err
	}
	var cards []im.ReviewCard
	for _, it := range items {
		deleted := boolField(it, "recalled") || boolField(it, "deleted")
		if !deleted && !strings.EqualFold(strField(it, "messageType"), "interactiveCard") {
			continue
		}
		ref := dwsMessageRef(it)
		cid := firstNonEmpty(strField(it, "openConversationId"), strField(it, "conversationId"))
		cards = append(cards, im.ReviewCard{
			MessageID: ref.MessageID, ChatID: "dt:" + cid, RootID: ref.RootID, ParentID: ref.ParentID,
			Text: strField(it, "text"), Deleted: deleted, UpdatedMS: parseDWSTime(it["updateTime"]),
		})
	}
	return cards, nil
}

// 读取目标会话，用于上下文与审批前的消息有效性检查。
func DWSConversation(ctx context.Context, bin, cid, sender string, dm bool, thread string) ([]DWSMessage, error) {
	args := []string{"chat", "message", "list"}
	switch {
	case dm && strings.HasPrefix(cid, "user:"):
		args = append(args, "--open-dingtalk-id", strings.TrimPrefix(cid, "user:"))
	case dm:
		args = append(args, "--user", sender)
	case thread != "":
		args = []string{"chat", "thread", "list-replies", "--conversation-id", cid, "--topic-id", thread}
	default:
		args = append(args, "--conversation-id", cid)
	}
	raw, err := runDWS(ctx, bin, append(args, "--limit", "30", "--format", "json")...)
	if err != nil {
		return nil, err
	}
	var out []DWSMessage
	for _, it := range extractArrayPayload(raw) {
		if boolField(it, "recalled") || boolField(it, "deleted") {
			continue
		}
		msg := dwsMessageRef(it)
		if msg.ChatID != "" && msg.ChatID != cid && !strings.HasPrefix(cid, "user:") {
			continue
		}
		msg.ChatID = cid
		if thread != "" && !dm {
			if msg.ThreadID != "" && msg.ThreadID != thread {
				continue
			}
			msg.ThreadID, msg.RootID = thread, thread
		}
		out = append(out, msg)
	}
	return out, nil
}

func DWSSendMessage(ctx context.Context, bin, chatID, replyMsgID, text string) (string, error) {
	chatID = strings.TrimSpace(chatID)
	text = strings.TrimSpace(text)
	if chatID == "" || text == "" {
		return "", fmt.Errorf("chat_id and text required")
	}
	var args []string
	if replyMsgID != "" {
		args = []string{"chat", "+messages-reply", "--message-id", replyMsgID, "--content", text, "--yes", "--format", "json"}
		if strings.HasPrefix(chatID, "user:") {
			args = append(args, "--open-dingtalk-id", strings.TrimPrefix(chatID, "user:"))
		} else {
			args = append(args, "--group", chatID)
		}
	} else if strings.HasPrefix(chatID, "user:") {
		args = []string{"chat", "+messages-send", "--as", "user", "--user", strings.TrimPrefix(chatID, "user:"), "--text", text, "--yes", "--format", "json"}
	} else {
		args = []string{"chat", "+messages-send", "--as", "user", "--chat-id", chatID, "--text", text, "--yes", "--format", "json"}
	}
	raw, err := runDWS(ctx, bin, args...)
	if err != nil {
		return "", err
	}
	var obj map[string]any
	if json.Unmarshal(extractJSONPayload(raw), &obj) == nil {
		if mid := firstNonEmpty(strField(obj, "openMessageId"), strField(obj, "messageId"), strField(obj, "id")); mid != "" {
			return mid, nil
		}
	}
	return fmt.Sprintf("dws_%d", time.Now().UnixNano()), nil
}

// detectDWSMedia inspects a raw dws message JSON object to identify its normalized type
// and whether it carries non-empty downloadable media/file resource identifiers.
func detectDWSMedia(it map[string]any) (msgType string, hasMedia bool) {
	if it == nil {
		return "", false
	}
	rawType := strings.ToLower(firstNonEmpty(
		strField(it, "messageType"),
		strField(it, "msgType"),
		strField(it, "contentType"),
		strField(it, "type"),
	))
	switch rawType {
	case "image", "picture", "img", "photo":
		return "image", true
	case "file", "space_file", "ding_file":
		return "file", true
	case "richtext", "rich_text", "mixed":
		msgType = "richText"
	default:
		msgType = rawType
	}
	foundFile := false
	foundImg := false
	var walk func(v any)
	walk = func(v any) {
		switch x := v.(type) {
		case map[string]any:
			for k, val := range x {
				kl := strings.ToLower(strings.TrimSpace(k))
				if s, ok := val.(string); ok && strings.TrimSpace(s) != "" {
					switch kl {
					case "fileid", "file_id":
						foundFile = true
					case "mediaid", "media_id", "downloadcode", "download_code", "photourl", "picurl":
						foundImg = true
					}
				} else {
					walk(val)
				}
			}
		case []any:
			for _, elem := range x {
				walk(elem)
			}
		}
	}
	walk(it)
	if foundFile || foundImg {
		if msgType == "" {
			if foundFile && !foundImg {
				msgType = "file"
			} else {
				msgType = "image"
			}
		}
		return msgType, true
	}
	txt := strings.TrimSpace(firstNonEmpty(strField(it, "text"), strField(it, "summary"), strField(it, "content")))
	if strings.Contains(txt, "[图片]") || strings.Contains(txt, "[文件]") {
		if strings.Contains(txt, "[文件]") && !strings.Contains(txt, "[图片]") {
			return "file", true
		}
		return "image", true
	}
	return msgType, false
}

// DWSDownloadMessageResources batch-downloads all media/file resources referenced by the given
// DingTalk openMsgIds into destRoot using official `dws chat +messages-mget --download-resources`.
func DWSDownloadMessageResources(ctx context.Context, bin string, msgIDs []string, destRoot string) []im.Attachment {
	if bin == "" || len(msgIDs) == 0 || strings.TrimSpace(destRoot) == "" {
		return nil
	}
	var cleanIDs []string
	seenID := map[string]struct{}{}
	for _, raw := range msgIDs {
		id := strings.TrimSpace(raw)
		if id == "" {
			continue
		}
		if _, ok := seenID[id]; ok {
			continue
		}
		seenID[id] = struct{}{}
		cleanIDs = append(cleanIDs, id)
		if len(cleanIDs) >= 10 {
			break
		}
	}
	if len(cleanIDs) == 0 {
		return nil
	}
	dirKey := "dt_" + im.SanitizeFilename(cleanIDs[len(cleanIDs)-1])
	destDir := filepath.Join(destRoot, dirKey)
	if err := os.MkdirAll(destDir, 0o700); err != nil {
		return nil
	}

	dlCtx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	cmd := exec.CommandContext(dlCtx, bin,
		"chat", "+messages-mget",
		"--msg-ids", strings.Join(cleanIDs, ","),
		"--download-resources",
		"--output-dir", ".",
		"--overwrite",
		"--no-reactions",
		"--no-threads",
		"--yes",
		"--format", "json",
	)
	cmd.Dir = destDir
	raw, _ := cmd.CombinedOutput()

	cleanDest := filepath.Clean(destDir)
	var out []im.Attachment
	seenPath := map[string]struct{}{}
	addFile := func(localPath, key, name, hintType string) {
		p := strings.TrimSpace(localPath)
		if p == "" {
			return
		}
		if !filepath.IsAbs(p) {
			p = filepath.Join(cleanDest, p)
		}
		p = filepath.Clean(p)
		// Strictly confine accepted paths inside destDir so unrelated metadata paths in JSON are ignored.
		rel, relErr := filepath.Rel(cleanDest, p)
		if relErr != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			return
		}
		st, err := os.Stat(p)
		if err != nil || st.IsDir() || st.Size() == 0 || st.Size() > im.MaxAttachmentBytes {
			return
		}
		if _, ok := seenPath[p]; ok {
			return
		}
		seenPath[p] = struct{}{}
		if strings.TrimSpace(name) == "" {
			name = filepath.Base(p)
		}
		out = append(out, im.Attachment{
			Type:      im.InferAttachmentType(name, hintType),
			Key:       strings.TrimSpace(key),
			Name:      name,
			LocalPath: p,
		})
	}

	// 1. Parse structured download ledger returned by dws JSON output (recursive walk handles versioned envelopes)
	var parsed any
	if json.Unmarshal(extractJSONPayload(raw), &parsed) == nil && parsed != nil {
		var walk func(v any)
		walk = func(v any) {
			switch x := v.(type) {
			case map[string]any:
				lp := firstNonEmpty(
					strField(x, "localPath"), strField(x, "local_path"),
					strField(x, "savedPath"), strField(x, "saved_path"),
					strField(x, "outputPath"), strField(x, "output_path"),
					strField(x, "filePath"), strField(x, "file_path"),
					strField(x, "path"),
				)
				if lp != "" && !strings.HasPrefix(lp, "http://") && !strings.HasPrefix(lp, "https://") {
					key := firstNonEmpty(strField(x, "resourceId"), strField(x, "mediaId"), strField(x, "fileId"), strField(x, "key"))
					name := firstNonEmpty(strField(x, "fileName"), strField(x, "name"))
					hint := firstNonEmpty(strField(x, "resourceType"), strField(x, "mediaType"), strField(x, "type"))
					addFile(lp, key, name, hint)
				}
				for _, child := range x {
					walk(child)
				}
			case []any:
				for _, item := range x {
					walk(item)
				}
			}
		}
		walk(parsed)
	}

	// 2. Fallback: scan destDir for any downloaded files even if dws ledger field names vary across versions
	if len(out) == 0 {
		_ = filepath.WalkDir(destDir, func(path string, d os.DirEntry, err error) error {
			if err != nil || d.IsDir() {
				return nil
			}
			if strings.HasSuffix(d.Name(), ".tmp") || strings.HasPrefix(d.Name(), ".") {
				return nil
			}
			addFile(path, d.Name(), d.Name(), "")
			return nil
		})
	}
	return out
}

func extractDWSErrorMessage(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	// Decode all JSON objects in output and inspect the last error/message object
	var best string
	for i := 0; i < len(s); i++ {
		if s[i] != '{' {
			continue
		}
		dec := json.NewDecoder(strings.NewReader(s[i:]))
		var obj map[string]any
		if dec.Decode(&obj) == nil && obj != nil {
			errObj := firstMap(obj, "error")
			msg := firstNonEmpty(
				strField(errObj, "message"),
				strField(errObj, "msg"),
				strField(errObj, "detail"),
				strField(obj, "message"),
				strField(obj, "error"),
				strField(obj, "msg"),
			)
			hint := firstNonEmpty(strField(errObj, "hint"), strField(errObj, "suggestion"), strField(obj, "hint"))
			code := firstNonEmpty(strField(errObj, "code"), strField(obj, "code"))
			if msg != "" {
				if hint != "" && !strings.Contains(msg, hint) {
					msg = msg + "（" + hint + "）"
				}
				if code != "" && !strings.Contains(msg, code) {
					msg = "[" + code + "] " + msg
				}
				best = msg
			}
		}
	}
	if best != "" {
		return best
	}
	// Fallback: last non-brace/non-empty line
	lines := strings.Split(s, "\n")
	for i := len(lines) - 1; i >= 0; i-- {
		ln := strings.TrimSpace(lines[i])
		if ln != "" && ln != "{" && ln != "}" && ln != "[" && ln != "]" {
			if len(ln) > 300 {
				ln = ln[:300]
			}
			return ln
		}
	}
	if len(s) > 300 {
		s = s[:300]
	}
	return s
}

func extractJSONPayload(raw []byte) []byte {
	s := strings.TrimSpace(string(raw))
	if idx := strings.IndexAny(s, "{["); idx >= 0 {
		return []byte(s[idx:])
	}
	return raw
}

func extractArrayPayload(raw []byte) []map[string]any {
	data := extractJSONPayload(raw)
	var arr []map[string]any
	if json.Unmarshal(data, &arr) == nil {
		return arr
	}
	var obj map[string]any
	if json.Unmarshal(data, &obj) != nil {
		dec := json.NewDecoder(bytes.NewReader(data))
		if dec.Decode(&obj) != nil || obj == nil {
			return nil
		}
	}
	if result := firstMap(obj, "result"); result != nil {
		obj = result
	}
	// list-all 按会话返回消息，保留外层会话类型才能区分私聊与群背景。
	if groups, ok := obj["conversationMessagesList"].([]any); ok {
		for _, item := range groups {
			group, _ := item.(map[string]any)
			messages, _ := group["messages"].([]any)
			for _, entry := range messages {
				msg, ok := entry.(map[string]any)
				if !ok {
					continue
				}
				for _, key := range []string{"openConversationId", "conversationId", "conversationType", "conversationTitle", "chatType", "chatId", "singleChat", "title"} {
					if msg[key] == nil {
						msg[key] = group[key]
					}
				}
				arr = append(arr, msg)
			}
		}
		return arr
	}
	for _, k := range []string{"messages", "replies", "items", "users", "conversations", "chats", "data", "list", "results"} {
		if rawList, ok := obj[k].([]any); ok && len(rawList) > 0 {
			out := make([]map[string]any, 0, len(rawList))
			for _, elem := range rawList {
				if m, ok := elem.(map[string]any); ok {
					out = append(out, m)
				}
			}
			return out
		}
		if sub, ok := obj[k].(map[string]any); ok {
			for _, sk := range []string{"items", "users", "messages", "replies", "conversations", "chats", "list"} {
				if rawList, ok := sub[sk].([]any); ok {
					out := make([]map[string]any, 0, len(rawList))
					for _, elem := range rawList {
						if m, ok := elem.(map[string]any); ok {
							out = append(out, m)
						}
					}
					return out
				}
			}
		}
	}
	return nil
}

func firstMap(m map[string]any, keys ...string) map[string]any {
	for _, k := range keys {
		if sub, ok := m[k].(map[string]any); ok {
			return sub
		}
	}
	return nil
}

func strField(m map[string]any, key string) string {
	if m == nil {
		return ""
	}
	if s, ok := m[key].(string); ok {
		return strings.TrimSpace(s)
	}
	return ""
}

func boolField(m map[string]any, key string) bool {
	if m == nil {
		return false
	}
	if b, ok := m[key].(bool); ok {
		return b
	}
	return false
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

func parseDWSCreateMs(m map[string]any) int64 {
	for _, k := range []string{"createAt", "createTime", "createdAt", "timestamp", "sendTime"} {
		if ms := parseDWSTime(m[k]); ms > 0 {
			return ms
		}
	}
	return 0
}

func parseDWSTime(v any) int64 {
	switch x := v.(type) {
	case float64:
		n := int64(x)
		if n > 0 && n < 1e12 {
			return n * 1000
		}
		if n > 0 {
			return n
		}
	case string:
		s := strings.TrimSpace(x)
		if n, err := strconv.ParseInt(s, 10, 64); err == nil && n > 0 {
			if n < 1e12 {
				return n * 1000
			}
			return n
		}
		if t, err := time.ParseInLocation(time.DateTime, s, time.Local); err == nil {
			return t.UnixMilli()
		}
		if t, err := time.Parse(time.RFC3339, s); err == nil {
			return t.UnixMilli()
		}
	}
	return 0
}
