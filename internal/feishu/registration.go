package feishu

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/larksuite/oapi-sdk-go/v3/scene/registration"
	qrcode "github.com/skip2/go-qrcode"
)

// DefaultBotScopes lists the complete Feishu tenant permissions required by bot-hub:
// messaging, card updates/recalls, A2A bot-to-bot @mentions, reactions, attachments,
// chat sync, sender lookup, and read-only Feishu docs/wiki access.
var DefaultBotScopes = []string{
	"application:bot.basic_info:read",
	"im:chat",
	"im:chat:read",
	"im:chat:readonly",
	"im:chat.access_event.bot_p2p_chat:read",
	"im:chat.members:bot_access",
	"im:message",
	"im:message:readonly",
	"im:message:send_as_bot",
	"im:message:update",
	"im:message:recall",
	"im:message.group_msg",
	"im:message.group_msg.include_bot:read",
	"im:message.group_at_msg:readonly",
	"im:message.group_at_msg.include_bot:readonly",
	"im:message.p2p_msg:readonly",
	"im:message.pins:read",
	"im:message.reactions:read",
	"im:message.reactions:write_only",
	"im:resource",
	"cardkit:card:read",
	"cardkit:card:write",
	"contact:contact.base:readonly",
	"contact:user.base:readonly",
	"contact:user.employee_id:readonly",
	"docx:document:readonly",
	"wiki:node:read",
	"drive:drive.metadata:readonly",
}

// DefaultUserScopes lists the user-identity scopes needed for optional personal Feishu
// message custody (lark-cli --as user: chat list, incremental DM/@me search, contact
// search, send-as-user replies, and read-only docs/wiki access).
var DefaultUserScopes = []string{
	"offline_access",
	"auth:user.id:read",
	"contact:user.basic_profile:readonly",
	"contact:user:search",
	"im:chat:read",
	"im:chat.members:read",
	"im:message",
	"im:message:readonly",
	"im:message.p2p_msg:get_as_user",
	"im:message.group_msg:get_as_user",
	"im:message.send_as_user",
	"im:message.reactions:read",
	"im:message.reactions:write_only",
	"im:resource",
	"search:message",
	"docx:document:readonly",
	"wiki:node:retrieve",
	"drive:drive.metadata:readonly",
}

// DefaultBotEvents lists the Feishu long-connection event subscriptions pre-bound on creation.
var DefaultBotEvents = []string{
	"im.message.receive_v1",
	"im.message.recalled_v1",
	"im.chat.access_event.bot_p2p_chat_entered_v1",
}

// DefaultBotCallbacks lists interactive card callbacks pre-bound on creation.
var DefaultBotCallbacks = []string{
	"card.action.trigger",
}

// BulkPermissionsJSON returns the Feishu Open Platform Developer Console bulk-import JSON payload
// as a zero-friction fallback when enterprise admins restrict QR self-registration.
func BulkPermissionsJSON() string {
	payload := map[string]any{
		"scopes": map[string]any{
			"tenant": DefaultBotScopes,
			"user":   DefaultUserScopes,
		},
	}
	b, _ := json.MarshalIndent(payload, "", "  ")
	return string(b)
}

type QRRegistrationParams struct {
	BotName    string
	BotDesc    string
	Brand      string // "feishu" (default) or "lark"
	CreateOnly bool
	AppID      string // optional: re-authorize / update an existing app
	OnQRCode   func(info QRReadyInfo)
	OnStatus   func(status string, interval int)
}

type QRReadyInfo struct {
	URL        string `json:"url"`
	ExpireIn   int    `json:"expire_in"`
	ASCII      string `json:"ascii"`
	PNGDataURI string `json:"png_data_uri"`
}

type QRRegistrationResult struct {
	AppID       string `json:"app_id"`
	AppSecret   string `json:"app_secret"`
	OwnerOpenID string `json:"owner_open_id"`
	Brand       string `json:"brand"`
}

// RegisterBotViaQR executes Feishu/Lark's official RFC 8628 Device Authorization flow
// to create a bot app, enable bot capability, configure all required scopes/events/callbacks,
// and return (AppID, AppSecret, OwnerOpenID, Brand) in a single scan.
func RegisterBotViaQR(ctx context.Context, params QRRegistrationParams) (*QRRegistrationResult, error) {
	name := strings.TrimSpace(params.BotName)
	if name == "" {
		name = "{user}的 AI 助手"
	}
	desc := strings.TrimSpace(params.BotDesc)
	if desc == "" {
		desc = "个人 AI 研发与协作助手"
	}

	domain := "https://accounts.feishu.cn"
	if strings.EqualFold(strings.TrimSpace(params.Brand), "lark") {
		domain = "https://accounts.larksuite.com"
	}

	opts := &registration.Options{
		Source:     "bot-hub",
		Domain:     domain,
		LarkDomain: "https://accounts.larksuite.com",
		CreateOnly: params.CreateOnly,
		AppID:      strings.TrimSpace(params.AppID),
		AppPreset: &registration.AppPreset{
			Name: name,
			Desc: desc,
		},
		Addons: &registration.AppAddons{
			Scopes: registration.AppAddonsScopes{
				Tenant: DefaultBotScopes,
				User:   DefaultUserScopes,
			},
			Events: registration.AppAddonsEvents{
				Items: registration.AppAddonsEventItems{
					Tenant: DefaultBotEvents,
				},
			},
			Callbacks: registration.AppAddonsCallbacks{
				Items: DefaultBotCallbacks,
			},
		},
		OnQRCode: func(info *registration.QRCodeInfo) {
			if params.OnQRCode == nil || info == nil {
				return
			}
			ascii := ""
			pngURI := ""
			if q, err := qrcode.New(info.URL, qrcode.Medium); err == nil {
				ascii = q.ToSmallString(false)
				if pngBytes, err := q.PNG(256); err == nil {
					pngURI = "data:image/png;base64," + base64.StdEncoding.EncodeToString(pngBytes)
				}
			}
			params.OnQRCode(QRReadyInfo{
				URL:        info.URL,
				ExpireIn:   info.ExpireIn,
				ASCII:      ascii,
				PNGDataURI: pngURI,
			})
		},
		OnStatusChange: func(info *registration.StatusChangeInfo) {
			if params.OnStatus != nil && info != nil {
				params.OnStatus(info.Status, info.Interval)
			}
		},
	}

	res, err := registration.RegisterApp(ctx, opts)
	if err != nil {
		return nil, fmt.Errorf("feishu qr registration failed: %w", err)
	}
	out := &QRRegistrationResult{
		AppID:     res.ClientID,
		AppSecret: res.ClientSecret,
		Brand:     "feishu",
	}
	if res.UserInfo != nil {
		out.OwnerOpenID = res.UserInfo.OpenID
		if res.UserInfo.TenantBrand != "" {
			out.Brand = res.UserInfo.TenantBrand
		}
	}
	return out, nil
}
