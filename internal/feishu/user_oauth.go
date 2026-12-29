package feishu

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/agent-bridge/bot-hub/internal/im"
	qrcode "github.com/skip2/go-qrcode"
)

// UserOAuthToken stores the owner's Feishu personal OAuth token and profile locally (0600).
type UserOAuthToken struct {
	AppID            string `json:"app_id"`
	Brand            string `json:"brand"` // "feishu" | "lark"
	AccessToken      string `json:"access_token"`
	RefreshToken     string `json:"refresh_token"`
	Scope            string `json:"scope"`
	ExpiresAt        int64  `json:"expires_at"`
	RefreshExpiresAt int64  `json:"refresh_expires_at"`
	OpenID           string `json:"open_id"`
	UnionID          string `json:"union_id,omitempty"`
	UserName         string `json:"user_name"`
	EnName           string `json:"en_name,omitempty"`
	AvatarURL        string `json:"avatar_url,omitempty"`
	Email            string `json:"email,omitempty"`
	UpdatedAt        int64  `json:"updated_at"`
}

// UserAccountStatus is the sanitized personal Feishu account view returned to the Web Console.
type UserAccountStatus struct {
	LoggedIn         bool   `json:"logged_in"`
	UserName         string `json:"user_name,omitempty"`
	EnName           string `json:"en_name,omitempty"`
	OpenID           string `json:"open_id,omitempty"`
	UnionID          string `json:"union_id,omitempty"`
	AvatarURL        string `json:"avatar_url,omitempty"`
	Email            string `json:"email,omitempty"`
	Brand            string `json:"brand,omitempty"`
	AppID            string `json:"app_id,omitempty"`
	ExpiresAt        string `json:"expires_at,omitempty"`
	RefreshExpiresAt string `json:"refresh_expires_at,omitempty"`
}

type UserDeviceAuthSession struct {
	ID           string             `json:"id"`
	Status       string             `json:"status"` // "qr_ready" | "polling" | "succeeded" | "failed"
	VerifyURL    string             `json:"verify_url,omitempty"`
	UserCode     string             `json:"user_code,omitempty"`
	QRPNGDataURI string             `json:"qr_png_data_uri,omitempty"`
	ExpiresIn    int                `json:"expires_in,omitempty"`
	Error        string             `json:"error,omitempty"`
	Account      *UserAccountStatus `json:"account,omitempty"`
}

// UserOAuthStore manages pure-Go Feishu personal OAuth tokens (zero lark-cli / Node dependency).
type UserOAuthStore struct {
	path string
	mu   sync.RWMutex
	tok  *UserOAuthToken
	http *http.Client
}

func NewUserOAuthStore(stateDir string) *UserOAuthStore {
	s := &UserOAuthStore{
		path: filepath.Join(stateDir, "personal_oauth.json"),
		http: &http.Client{Timeout: 20 * time.Second},
	}
	s.load()
	return s
}

func (s *UserOAuthStore) load() {
	raw, err := os.ReadFile(s.path)
	if err != nil {
		return
	}
	var t UserOAuthToken
	if json.Unmarshal(raw, &t) == nil && t.AccessToken != "" {
		s.tok = &t
	}
}

func (s *UserOAuthStore) saveLocked(t *UserOAuthToken) error {
	if err := os.MkdirAll(filepath.Dir(s.path), 0o700); err != nil {
		return err
	}
	if t == nil {
		s.tok = nil
		_ = os.Remove(s.path)
		return nil
	}
	t.UpdatedAt = time.Now().Unix()
	raw, err := json.MarshalIndent(t, "", "  ")
	if err != nil {
		return err
	}
	tmp := s.path + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return err
	}
	if err := os.Rename(tmp, s.path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	s.tok = t
	return nil
}

func (s *UserOAuthStore) Logout() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.saveLocked(nil)
}

func (s *UserOAuthStore) Status() UserAccountStatus {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.tok == nil || s.tok.AccessToken == "" {
		return UserAccountStatus{LoggedIn: false}
	}
	now := time.Now().Unix()
	if s.tok.RefreshExpiresAt > 0 && now >= s.tok.RefreshExpiresAt {
		return UserAccountStatus{LoggedIn: false}
	}
	st := UserAccountStatus{
		LoggedIn:  true,
		UserName:  s.tok.UserName,
		EnName:    s.tok.EnName,
		OpenID:    s.tok.OpenID,
		UnionID:   s.tok.UnionID,
		AvatarURL: s.tok.AvatarURL,
		Email:     s.tok.Email,
		Brand:     s.tok.Brand,
		AppID:     s.tok.AppID,
	}
	if s.tok.ExpiresAt > 0 {
		st.ExpiresAt = time.Unix(s.tok.ExpiresAt, 0).Format(time.RFC3339)
	}
	if s.tok.RefreshExpiresAt > 0 {
		st.RefreshExpiresAt = time.Unix(s.tok.RefreshExpiresAt, 0).Format(time.RFC3339)
	}
	return st
}

func (s *UserOAuthStore) TokenSnapshot() *UserOAuthToken {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.tok == nil {
		return nil
	}
	cp := *s.tok
	return &cp
}

func oauthDomains(brand string) (accountsBase, openBase string) {
	if strings.EqualFold(strings.TrimSpace(brand), "lark") {
		return "https://accounts.larksuite.com", "https://open.larksuite.com"
	}
	return "https://accounts.feishu.cn", "https://open.feishu.cn"
}

// StartDeviceAuth starts Feishu's official RFC 8628 User Device Authorization flow (zero redirect URL required).
func (s *UserOAuthStore) StartDeviceAuth(ctx context.Context, appID, appSecret, brand string) (deviceCode, verifyURL, userCode, qrDataURI string, interval, expiresIn int, err error) {
	if strings.TrimSpace(appID) == "" || strings.TrimSpace(appSecret) == "" {
		return "", "", "", "", 0, 0, fmt.Errorf("请先绑定至少一个带 App ID 与 App Secret 的飞书机器人")
	}
	accountsBase, _ := oauthDomains(brand)
	scope := strings.Join(DefaultUserScopes, " ")
	form := url.Values{
		"client_id": {strings.TrimSpace(appID)},
		"scope":     {scope},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, accountsBase+"/oauth/v1/device_authorization", strings.NewReader(form.Encode()))
	if err != nil {
		return "", "", "", "", 0, 0, err
	}
	basic := base64.StdEncoding.EncodeToString([]byte(strings.TrimSpace(appID) + ":" + strings.TrimSpace(appSecret)))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Authorization", "Basic "+basic)

	resp, err := s.http.Do(req)
	if err != nil {
		return "", "", "", "", 0, 0, err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	var parsed struct {
		DeviceCode              string `json:"device_code"`
		UserCode                string `json:"user_code"`
		VerificationURI         string `json:"verification_uri"`
		VerificationURIComplete string `json:"verification_uri_complete"`
		ExpiresIn               int    `json:"expires_in"`
		Interval                int    `json:"interval"`
		Error                   string `json:"error"`
		ErrorDescription        string `json:"error_description"`
	}
	_ = json.Unmarshal(raw, &parsed)
	if resp.StatusCode != http.StatusOK || parsed.DeviceCode == "" {
		msg := parsed.ErrorDescription
		if msg == "" {
			msg = parsed.Error
		}
		if msg == "" {
			msg = fmt.Sprintf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
		}
		return "", "", "", "", 0, 0, fmt.Errorf("发起个人飞书扫码授权失败：%s", msg)
	}
	verifyURL = parsed.VerificationURIComplete
	if verifyURL == "" {
		verifyURL = parsed.VerificationURI
	}
	if png, qErr := qrcode.Encode(verifyURL, qrcode.Medium, 240); qErr == nil {
		qrDataURI = "data:image/png;base64," + base64.StdEncoding.EncodeToString(png)
	}
	interval = parsed.Interval
	if interval < 2 {
		interval = 5
	}
	expiresIn = parsed.ExpiresIn
	if expiresIn <= 0 {
		expiresIn = 600
	}
	return parsed.DeviceCode, verifyURL, parsed.UserCode, qrDataURI, interval, expiresIn, nil
}

// PollDeviceToken polls until the user confirms authorization on Feishu, fetches profile, and persists 0600 token.
func (s *UserOAuthStore) PollDeviceToken(ctx context.Context, appID, appSecret, brand, deviceCode string, intervalSec, expiresIn int) (*UserOAuthToken, error) {
	_, openBase := oauthDomains(brand)
	if intervalSec < 2 {
		intervalSec = 5
	}
	deadline := time.Now().Add(time.Duration(expiresIn) * time.Second)
	for time.Now().Before(deadline) {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Duration(intervalSec) * time.Second):
		}
		form := url.Values{
			"grant_type":    {"urn:ietf:params:oauth:grant-type:device_code"},
			"device_code":   {deviceCode},
			"client_id":     {strings.TrimSpace(appID)},
			"client_secret": {strings.TrimSpace(appSecret)},
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, openBase+"/open-apis/authen/v2/oauth/token", strings.NewReader(form.Encode()))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		resp, err := s.http.Do(req)
		if err != nil {
			continue
		}
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		_ = resp.Body.Close()
		var tr struct {
			AccessToken           string `json:"access_token"`
			RefreshToken          string `json:"refresh_token"`
			ExpiresIn             int64  `json:"expires_in"`
			RefreshTokenExpiresIn int64  `json:"refresh_token_expires_in"`
			Scope                 string `json:"scope"`
			Error                 string `json:"error"`
			ErrorDescription      string `json:"error_description"`
		}
		_ = json.Unmarshal(raw, &tr)
		if tr.AccessToken != "" {
			now := time.Now().Unix()
			tok := &UserOAuthToken{
				AppID:            strings.TrimSpace(appID),
				Brand:            brand,
				AccessToken:      tr.AccessToken,
				RefreshToken:     tr.RefreshToken,
				Scope:            tr.Scope,
				ExpiresAt:        now + tr.ExpiresIn,
				RefreshExpiresAt: now + tr.RefreshTokenExpiresIn,
			}
			_ = s.enrichUserInfo(ctx, openBase, tok)
			s.mu.Lock()
			err = s.saveLocked(tok)
			s.mu.Unlock()
			return tok, err
		}
		switch tr.Error {
		case "authorization_pending":
			continue
		case "slow_down":
			intervalSec += 2
			continue
		case "access_denied":
			return nil, fmt.Errorf("用户拒绝了授权")
		case "expired_token", "invalid_grant":
			return nil, fmt.Errorf("二维码已过期，请重新生成")
		default:
			if tr.ErrorDescription != "" {
				return nil, fmt.Errorf("%s", tr.ErrorDescription)
			}
		}
	}
	return nil, fmt.Errorf("扫码授权超时")
}

func (s *UserOAuthStore) enrichUserInfo(ctx context.Context, openBase string, tok *UserOAuthToken) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, openBase+"/open-apis/authen/v1/user_info", nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+tok.AccessToken)
	resp, err := s.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	var parsed struct {
		Code int `json:"code"`
		Data struct {
			Name      string `json:"name"`
			EnName    string `json:"en_name"`
			AvatarURL string `json:"avatar_url"`
			OpenID    string `json:"open_id"`
			UnionID   string `json:"union_id"`
			Email     string `json:"email"`
		} `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&parsed); err != nil {
		return err
	}
	if parsed.Code == 0 {
		tok.UserName = strings.TrimSpace(parsed.Data.Name)
		tok.EnName = strings.TrimSpace(parsed.Data.EnName)
		tok.AvatarURL = strings.TrimSpace(parsed.Data.AvatarURL)
		tok.OpenID = strings.TrimSpace(parsed.Data.OpenID)
		tok.UnionID = strings.TrimSpace(parsed.Data.UnionID)
		tok.Email = strings.TrimSpace(parsed.Data.Email)
	}
	return nil
}

// ValidAccessToken returns a valid user_access_token, refreshing automatically if near expiry.
func (s *UserOAuthStore) ValidAccessToken(ctx context.Context, appID, appSecret string) (string, string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.tok == nil || s.tok.AccessToken == "" {
		return "", "", fmt.Errorf("尚未授权登录个人飞书账号")
	}
	now := time.Now().Unix()
	if s.tok.ExpiresAt == 0 || now < s.tok.ExpiresAt-300 {
		return s.tok.AccessToken, s.tok.Brand, nil
	}
	if s.tok.RefreshToken == "" {
		return "", "", fmt.Errorf("个人飞书授权已过期，请重新扫码登录")
	}
	_, openBase := oauthDomains(s.tok.Brand)
	form := url.Values{
		"grant_type":    {"refresh_token"},
		"refresh_token": {s.tok.RefreshToken},
		"client_id":     {strings.TrimSpace(appID)},
		"client_secret": {strings.TrimSpace(appSecret)},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, openBase+"/open-apis/authen/v2/oauth/token", strings.NewReader(form.Encode()))
	if err != nil {
		return "", "", err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := s.http.Do(req)
	if err != nil {
		return "", "", err
	}
	defer resp.Body.Close()
	var tr struct {
		AccessToken           string `json:"access_token"`
		RefreshToken          string `json:"refresh_token"`
		ExpiresIn             int64  `json:"expires_in"`
		RefreshTokenExpiresIn int64  `json:"refresh_token_expires_in"`
		ErrorDescription      string `json:"error_description"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&tr)
	if tr.AccessToken == "" {
		return "", "", fmt.Errorf("自动刷新个人授权失败（%s），请重新扫码登录", tr.ErrorDescription)
	}
	s.tok.AccessToken = tr.AccessToken
	if tr.RefreshToken != "" {
		s.tok.RefreshToken = tr.RefreshToken
	}
	if tr.ExpiresIn > 0 {
		s.tok.ExpiresAt = now + tr.ExpiresIn
	}
	if tr.RefreshTokenExpiresIn > 0 {
		s.tok.RefreshExpiresAt = now + tr.RefreshTokenExpiresIn
	}
	_ = s.saveLocked(s.tok)
	return s.tok.AccessToken, s.tok.Brand, nil
}

// --- Pure-Go Feishu User OpenAPI calls (replacing lark-cli completely) ---

type UserChatItem struct {
	ChatID   string
	ChatType string // "p2p" | "group"
	Name     string
	OpenID   string
}

func (s *UserOAuthStore) doUserJSON(ctx context.Context, method, fullURL, token string, body any) (map[string]any, error) {
	var rdr io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		rdr = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, fullURL, rdr)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	if body != nil {
		req.Header.Set("Content-Type", "application/json; charset=utf-8")
	}
	resp, err := s.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	if code, ok := out["code"].(float64); ok && int(code) != 0 {
		msg, _ := out["msg"].(string)
		return out, fmt.Errorf("feishu api code=%d: %s", int(code), msg)
	}
	return out, nil
}

func (s *UserOAuthStore) ListUserChats(ctx context.Context, token, brand string) ([]UserChatItem, error) {
	_, openBase := oauthDomains(brand)
	out := make([]UserChatItem, 0, 100)
	seen := map[string]bool{}
	pageToken := ""
	for page := 0; page < 5; page++ {
		u := openBase + "/open-apis/im/v1/chats?user_id_type=open_id&page_size=100"
		if pageToken != "" {
			u += "&page_token=" + url.QueryEscape(pageToken)
		}
		res, err := s.doUserJSON(ctx, http.MethodGet, u, token, nil)
		if err != nil {
			if len(out) > 0 {
				break
			}
			return nil, err
		}
		data, _ := res["data"].(map[string]any)
		items, _ := data["items"].([]any)
		for _, it := range items {
			m, ok := it.(map[string]any)
			if !ok {
				continue
			}
			cid, _ := m["chat_id"].(string)
			name, _ := m["name"].(string)
			ct, _ := m["chat_mode"].(string)
			if ct != "p2p" {
				ct = "group"
			}
			if cid != "" && !seen[cid] {
				seen[cid] = true
				out = append(out, UserChatItem{ChatID: cid, ChatType: ct, Name: name})
			}
		}
		hasMore, _ := data["has_more"].(bool)
		nextToken, _ := data["page_token"].(string)
		if !hasMore || strings.TrimSpace(nextToken) == "" {
			break
		}
		pageToken = strings.TrimSpace(nextToken)
	}
	return out, nil
}

func (s *UserOAuthStore) SearchUsers(ctx context.Context, token, brand, query string) ([]UserChatItem, error) {
	_, openBase := oauthDomains(brand)
	u := openBase + "/open-apis/search/v1/user?query=" + url.QueryEscape(query) + "&page_size=20"
	res, err := s.doUserJSON(ctx, http.MethodGet, u, token, nil)
	if err != nil {
		return nil, err
	}
	data, _ := res["data"].(map[string]any)
	users, _ := data["users"].([]any)
	out := make([]UserChatItem, 0, len(users))
	for _, it := range users {
		m, ok := it.(map[string]any)
		if !ok {
			continue
		}
		oid, _ := m["open_id"].(string)
		name, _ := m["name"].(string)
		if oid != "" {
			out = append(out, UserChatItem{
				ChatID:   "open:" + oid,
				ChatType: "p2p",
				Name:     name,
				OpenID:   oid,
			})
		}
	}
	return out, nil
}

type UserSearchMessage struct {
	RootID, ParentID string
	MessageID        string
	ChatID           string
	ChatType         string
	ChatName         string
	SenderOpenID     string
	SenderName       string
	SenderType       string
	MessageType      string
	ContentRaw       string
	Text             string
	Mentions         []Mention
	CreateTimeMs     int64
}

func (s *UserOAuthStore) SearchPersonalMessages(ctx context.Context, token, brand, chatType, ownerOpenID string, isAtMe bool, since time.Time) ([]UserSearchMessage, error) {
	_, openBase := oauthDomains(brand)
	u := openBase + "/open-apis/search/v2/message?user_id_type=open_id&page_size=25"
	reqBody := map[string]any{
		"query":      "",
		"start_time": strconv.FormatInt(since.Unix(), 10),
		"end_time":   strconv.FormatInt(time.Now().Unix()+5, 10),
	}
	if chatType == "p2p" {
		reqBody["chat_type"] = "p2p_chat"
	} else {
		reqBody["chat_type"] = "group_chat"
	}
	if isAtMe && ownerOpenID != "" {
		reqBody["at_chatter_ids"] = []string{ownerOpenID}
	}
	res, err := s.doUserJSON(ctx, http.MethodPost, u, token, reqBody)
	if err != nil {
		return nil, err
	}
	data, _ := res["data"].(map[string]any)
	rawIDs, _ := data["items"].([]any)
	out := make([]UserSearchMessage, 0, len(rawIDs))
	for _, rawID := range rawIDs {
		mid, _ := rawID.(string)
		if strings.TrimSpace(mid) == "" {
			continue
		}
		detail, err := s.getMessageDetailAsUser(ctx, token, openBase, mid, chatType)
		if err == nil && detail != nil {
			out = append(out, *detail)
		}
	}
	return out, nil
}

func (s *UserOAuthStore) MessageSender(ctx context.Context, token, brand, chatID, mid, uid string) string {
	_, base := oauthDomains(brand)
	msg, err := s.getMessageDetailAsUser(ctx, token, base, mid, "")
	if err != nil || msg == nil || msg.ChatID != chatID || msg.SenderOpenID != uid {
		return ""
	}
	return msg.SenderName
}

func (s *UserOAuthStore) MessageAvailable(ctx context.Context, token, brand, chatID, mid string) bool {
	_, base := oauthDomains(brand)
	h, err := s.getMessageDetailAsUser(ctx, token, base, mid, "")
	return err == nil && h != nil && h.ChatID == chatID
}

func (s *UserOAuthStore) getMessageDetailAsUser(ctx context.Context, token, openBase, messageID, fallbackChatType string) (*UserSearchMessage, error) {
	u := openBase + "/open-apis/im/v1/messages/" + url.PathEscape(messageID) + "?user_id_type=open_id&with_sender_name=true"
	res, err := s.doUserJSON(ctx, http.MethodGet, u, token, nil)
	if err != nil {
		return nil, err
	}
	data, _ := res["data"].(map[string]any)
	items, _ := data["items"].([]any)
	if len(items) == 0 {
		return nil, fmt.Errorf("empty message detail")
	}
	m, ok := items[0].(map[string]any)
	if !ok {
		return nil, fmt.Errorf("invalid message item")
	}
	if deleted, _ := m["deleted"].(bool); deleted {
		return nil, nil
	}
	chatID, _ := m["chat_id"].(string)
	msgType, _ := m["msg_type"].(string)
	bodyMap, _ := m["body"].(map[string]any)
	contentRaw, _ := bodyMap["content"].(string)
	var mentions []Mention
	if rawMentions, ok := m["mentions"].([]any); ok {
		for _, item := range rawMentions {
			mm, ok := item.(map[string]any)
			if !ok {
				continue
			}
			key, _ := mm["key"].(string)
			name, _ := mm["name"].(string)
			oid, _ := mm["id"].(string)
			if oid == "" {
				if idMap, ok := mm["id"].(map[string]any); ok {
					oid, _ = idMap["open_id"].(string)
				}
			}
			mentions = append(mentions, Mention{Key: key, OpenID: oid, Name: name})
		}
	}
	text := extractMessageText(msgType, contentRaw, mentions)

	senderMap, _ := m["sender"].(map[string]any)
	senderID, _ := senderMap["id"].(string)
	senderType, _ := senderMap["sender_type"].(string)
	senderName, _ := senderMap["sender_name"].(string)
	createMs := parseFeishuTimestampMs(m["create_time"])
	root, _ := m["root_id"].(string)
	parent, _ := m["parent_id"].(string)
	return &UserSearchMessage{
		MessageID: messageID,
		RootID:    root, ParentID: parent,
		ChatID:       chatID,
		ChatType:     fallbackChatType,
		ChatName:     chatID,
		SenderOpenID: senderID,
		SenderName:   senderName,
		SenderType:   senderType,
		MessageType:  msgType,
		ContentRaw:   contentRaw,
		Text:         text,
		Mentions:     mentions,
		CreateTimeMs: createMs,
	}, nil
}

func parseFeishuTimestampMs(v any) int64 {
	switch x := v.(type) {
	case string:
		n, err := strconv.ParseInt(strings.TrimSpace(x), 10, 64)
		if err != nil {
			return 0
		}
		if n > 0 && n < 1e12 {
			return n * 1000
		}
		return n
	case float64:
		n := int64(x)
		if n > 0 && n < 1e12 {
			return n * 1000
		}
		return n
	}
	return 0
}

// ListChatMessagesAsUser fetches the most recent bidirectional messages in a chat using user_access_token,
// returning them in chronological (oldest-first) order for context injection and owner-reply detection.
func (s *UserOAuthStore) ListChatMessagesAsUser(ctx context.Context, token, brand, chatID string, limit int) ([]UserSearchMessage, error) {
	cid := strings.TrimSpace(chatID)
	if cid == "" || strings.HasPrefix(cid, "open:") || strings.HasPrefix(cid, "dt:") {
		return nil, nil
	}
	if limit <= 0 || limit > 30 {
		limit = 15
	}
	_, openBase := oauthDomains(brand)
	u := fmt.Sprintf("%s/open-apis/im/v1/messages?container_id_type=chat&container_id=%s&page_size=%d&sort_type=ByCreateTimeDesc",
		openBase, url.QueryEscape(cid), limit)
	res, err := s.doUserJSON(ctx, http.MethodGet, u, token, nil)
	if err != nil {
		return nil, err
	}
	data, _ := res["data"].(map[string]any)
	rawItems, _ := data["items"].([]any)
	out := make([]UserSearchMessage, 0, len(rawItems))
	for i := len(rawItems) - 1; i >= 0; i-- {
		m, ok := rawItems[i].(map[string]any)
		if !ok {
			continue
		}
		if deleted, _ := m["deleted"].(bool); deleted {
			continue
		}
		mid, _ := m["message_id"].(string)
		msgType, _ := m["msg_type"].(string)
		bodyMap, _ := m["body"].(map[string]any)
		contentRaw, _ := bodyMap["content"].(string)
		var mentions []Mention
		if rawMentions, ok := m["mentions"].([]any); ok {
			for _, item := range rawMentions {
				mm, ok := item.(map[string]any)
				if !ok {
					continue
				}
				key, _ := mm["key"].(string)
				name, _ := mm["name"].(string)
				oid, _ := mm["id"].(string)
				if oid == "" {
					if idMap, ok := mm["id"].(map[string]any); ok {
						oid, _ = idMap["open_id"].(string)
					}
				}
				mentions = append(mentions, Mention{Key: key, OpenID: oid, Name: name})
			}
		}
		text := strings.TrimSpace(extractMessageText(msgType, contentRaw, mentions))
		if text == "" && len(ExtractMediaRefs(msgType, contentRaw)) == 0 {
			continue
		}
		if text == "" {
			if msgType == "file" {
				text = "[文件]"
			} else {
				text = "[图片]"
			}
		}
		senderMap, _ := m["sender"].(map[string]any)
		senderID, _ := senderMap["id"].(string)
		senderType, _ := senderMap["sender_type"].(string)
		root, _ := m["root_id"].(string)
		parent, _ := m["parent_id"].(string)
		out = append(out, UserSearchMessage{
			RootID: root, ParentID: parent,
			MessageID:    mid,
			ChatID:       cid,
			SenderOpenID: senderID,
			SenderName:   senderID,
			SenderType:   senderType,
			MessageType:  msgType,
			ContentRaw:   contentRaw,
			Text:         text,
			Mentions:     mentions,
			CreateTimeMs: parseFeishuTimestampMs(m["create_time"]),
		})
	}
	return out, nil
}

// DownloadAttachmentsAsUser downloads images/files referenced in a Feishu message using the
// owner's personal user_access_token, sharing the same extraction and atomic save pipeline as BotClient.
func (s *UserOAuthStore) DownloadAttachmentsAsUser(ctx context.Context, token, brand, messageID, msgType, contentRaw, destRoot string) []Attachment {
	if s == nil || strings.TrimSpace(token) == "" {
		return nil
	}
	_, openBase := oauthDomains(brand)
	return downloadAttachmentsWith(ctx, messageID, msgType, contentRaw, destRoot, func(ctx context.Context, mid, fileKey, resType string) (io.ReadCloser, error) {
		u := fmt.Sprintf("%s/open-apis/im/v1/messages/%s/resources/%s?type=%s",
			openBase, url.PathEscape(mid), url.PathEscape(fileKey), url.QueryEscape(resType))
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Authorization", "Bearer "+token)
		resp, err := s.http.Do(req)
		if err != nil {
			return nil, err
		}
		if resp.StatusCode >= 300 {
			_ = resp.Body.Close()
			return nil, fmt.Errorf("feishu user resource HTTP %d", resp.StatusCode)
		}
		ct := strings.ToLower(strings.TrimSpace(resp.Header.Get("Content-Type")))
		if strings.Contains(ct, "application/json") {
			raw, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
			_ = resp.Body.Close()
			return nil, fmt.Errorf("feishu user resource api error: %s", strings.TrimSpace(string(raw)))
		}
		return resp.Body, nil
	})
}

type UserChatMeta struct {
	ChatID   string
	ChatMode string
	Name     string
	External bool
}

func (s *UserOAuthStore) GetChatMetaAsUser(ctx context.Context, token, brand, chatID string) (UserChatMeta, error) {
	cid := strings.TrimSpace(chatID)
	if cid == "" || strings.HasPrefix(cid, "open:") || strings.HasPrefix(cid, "dt:") {
		return UserChatMeta{ChatID: cid}, nil
	}
	_, openBase := oauthDomains(brand)
	u := openBase + "/open-apis/im/v1/chats/" + url.PathEscape(cid)
	res, err := s.doUserJSON(ctx, http.MethodGet, u, token, nil)
	if err != nil {
		return UserChatMeta{ChatID: cid}, err
	}
	data, _ := res["data"].(map[string]any)
	mode, _ := data["chat_mode"].(string)
	name, _ := data["name"].(string)
	ext, _ := data["external"].(bool)
	return UserChatMeta{
		ChatID:   cid,
		ChatMode: mode,
		Name:     strings.TrimSpace(name),
		External: ext,
	}, nil
}

// ChatAppLink returns the official Feishu/Lark AppLink that opens a joined chat in the client.
func ChatAppLink(brand, chatID string) string {
	cid := strings.TrimSpace(chatID)
	if cid == "" || !strings.HasPrefix(cid, "oc_") {
		return ""
	}
	host := "applink.feishu.cn"
	if strings.EqualFold(strings.TrimSpace(brand), "lark") {
		host = "applink.larksuite.com"
	}
	return "https://" + host + "/client/chat/open?openChatId=" + url.QueryEscape(cid)
}

// IsExternalChatPermError reports whether a Feishu OpenAPI error is caused by the platform's
// cross-tenant external chat restriction for user_access_token (230027 / 230038).
func IsExternalChatPermError(err error) bool {
	if err == nil {
		return false
	}
	s := strings.ToLower(err.Error())
	return strings.Contains(s, "no permission to operate external chats") ||
		strings.Contains(s, "cross tenant p2p chat operate forbid") ||
		strings.Contains(s, "code=230038") ||
		(strings.Contains(s, "code=230027") && strings.Contains(s, "external"))
}

func (s *UserOAuthStore) SendMessageAsUser(ctx context.Context, token, brand, chatID, targetOpenID, text string) (string, error) {
	_, openBase := oauthDomains(brand)
	receiveType := "chat_id"
	receiveID := chatID
	if receiveID == "" || strings.HasPrefix(receiveID, "open:") {
		receiveType = "open_id"
		receiveID = targetOpenID
		if receiveID == "" {
			receiveID = strings.TrimPrefix(chatID, "open:")
		}
	}
	if receiveID == "" {
		return "", fmt.Errorf("缺少目标会话 ID")
	}
	u := openBase + "/open-apis/im/v1/messages?receive_id_type=" + receiveType
	if ShouldRenderMarkdown(text) {
		if postJSON, ok := BuildMarkdownPostJSON(text); ok {
			if res, err := s.doUserJSON(ctx, http.MethodPost, u, token, map[string]any{
				"receive_id": receiveID,
				"msg_type":   "post",
				"content":    postJSON,
			}); err != nil {
				return "", err
			} else {
				if data, ok := res["data"].(map[string]any); ok {
					if mid, ok := data["message_id"].(string); ok {
						return mid, nil
					}
				}
				return "", nil
			}
		}
	}
	contentJSON, _ := json.Marshal(map[string]string{"text": text})
	res, err := s.doUserJSON(ctx, http.MethodPost, u, token, map[string]any{
		"receive_id": receiveID,
		"msg_type":   "text",
		"content":    string(contentJSON),
	})
	if err != nil {
		return "", err
	}
	if data, ok := res["data"].(map[string]any); ok {
		if mid, ok := data["message_id"].(string); ok {
			return mid, nil
		}
	}
	return "", nil
}

// ReplyMessageAsUser replies directly to a specific message as the authorized personal user.
func (s *UserOAuthStore) ReplyMessageAsUser(ctx context.Context, token, brand, messageID, text string) (string, error) {
	mid := strings.TrimSpace(messageID)
	if mid == "" {
		return "", fmt.Errorf("缺少目标消息 ID")
	}
	_, openBase := oauthDomains(brand)
	u := openBase + "/open-apis/im/v1/messages/" + url.PathEscape(mid) + "/reply"
	if ShouldRenderMarkdown(text) {
		if postJSON, ok := BuildMarkdownPostJSON(text); ok {
			if res, err := s.doUserJSON(ctx, http.MethodPost, u, token, map[string]any{
				"msg_type": "post",
				"content":  postJSON,
			}); err != nil {
				return "", err
			} else {
				if data, ok := res["data"].(map[string]any); ok {
					if rmid, ok := data["message_id"].(string); ok {
						return rmid, nil
					}
				}
				return "", nil
			}
		}
	}
	contentJSON, _ := json.Marshal(map[string]string{"text": text})
	res, err := s.doUserJSON(ctx, http.MethodPost, u, token, map[string]any{
		"msg_type": "text",
		"content":  string(contentJSON),
	})
	if err != nil {
		return "", err
	}
	if data, ok := res["data"].(map[string]any); ok {
		if rmid, ok := data["message_id"].(string); ok {
			return rmid, nil
		}
	}
	return "", nil
}

// ResolveGroupMentionsAsUser converts plain-text @Name mentions in a personal group reply
// into real Feishu <at user_id="ou_...">Name</at> tags using the group's users[] and bots[].
func (s *UserOAuthStore) ResolveGroupMentionsAsUser(ctx context.Context, token, brand, chatID, selfOpenID, text string) string {
	cid := strings.TrimSpace(chatID)
	if cid == "" || strings.HasPrefix(cid, "open:") || strings.HasPrefix(cid, "dt:") || !strings.Contains(text, "@") {
		return text
	}
	_, openBase := oauthDomains(brand)
	roster := make(map[string]string)
	pageToken := ""
	for page := 0; page < 3; page++ {
		u := openBase + "/open-apis/im/v1/chats/" + url.PathEscape(cid) + "/members/list?member_id_type=open_id&page_size=100"
		if pageToken != "" {
			u += "&page_token=" + url.QueryEscape(pageToken)
		}
		res, err := s.doUserJSON(ctx, http.MethodGet, u, token, nil)
		if err != nil {
			break
		}
		data, _ := res["data"].(map[string]any)
		for _, bucket := range []string{"users", "bots"} {
			items, _ := data[bucket].([]any)
			for _, it := range items {
				m, ok := it.(map[string]any)
				if !ok {
					continue
				}
				id, _ := m["member_id"].(string)
				name, _ := m["name"].(string)
				id = strings.TrimSpace(id)
				name = strings.TrimSpace(name)
				if id != "" && name != "" && id != selfOpenID && !strings.HasPrefix(name, "ou_") {
					roster[name] = id
				}
			}
		}
		hasMore, _ := data["has_more"].(bool)
		nextToken, _ := data["page_token"].(string)
		if !hasMore || strings.TrimSpace(nextToken) == "" {
			break
		}
		pageToken = strings.TrimSpace(nextToken)
	}
	if len(roster) == 0 {
		return text
	}
	rewritten, _ := im.RewriteMentions(text, roster, func(name, id string) string {
		return fmt.Sprintf(`<at user_id="%s">%s</at>`, id, name)
	})
	return rewritten
}
