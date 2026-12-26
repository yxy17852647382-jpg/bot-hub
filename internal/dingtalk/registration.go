package dingtalk

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	qrcode "github.com/skip2/go-qrcode"
)

const (
	defaultRegistrationBaseURL = "https://oapi.dingtalk.com"
	defaultRegistrationSource  = "openClaw"
)

type QRReadyInfo struct {
	VerificationURL string `json:"verification_url"`
	UserCode        string `json:"user_code"`
	DeviceCode      string `json:"device_code"`
	QRDataURI       string `json:"qr_data_uri"`
	ASCII           string `json:"ascii"`
	ExpiresIn       int    `json:"expires_in"`
}

type QRRegistrationResult struct {
	ClientID     string `json:"client_id"`
	ClientSecret string `json:"client_secret"`
}

type QRRegistrationParams struct {
	BaseURL  string
	Source   string
	OnQRCode func(QRReadyInfo)
	OnStatus func(string)
}

func registrationBaseURL(override string) string {
	if s := strings.TrimSpace(override); s != "" {
		return strings.TrimRight(s, "/")
	}
	if s := strings.TrimSpace(os.Getenv("DINGTALK_REGISTRATION_BASE_URL")); s != "" {
		return strings.TrimRight(s, "/")
	}
	return defaultRegistrationBaseURL
}

func registrationSource(override string) string {
	if s := strings.TrimSpace(override); s != "" {
		return s
	}
	if s := strings.TrimSpace(os.Getenv("DINGTALK_REGISTRATION_SOURCE")); s != "" {
		return s
	}
	return defaultRegistrationSource
}

func postRegJSON(ctx context.Context, client *http.Client, endpoint string, payload map[string]any) (map[string]any, error) {
	b, _ := json.Marshal(payload)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(b))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, err
	}
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, fmt.Errorf("invalid dingtalk response (HTTP %d): %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	if code, ok := out["errcode"].(float64); !ok || int(code) != 0 {
		msg, _ := out["errmsg"].(string)
		if msg == "" {
			msg = string(raw)
		}
		return out, fmt.Errorf("dingtalk registration error (%v): %s", out["errcode"], msg)
	}
	return out, nil
}

// RegisterBotViaQR performs DingTalk's official QR-code one-click bot creation flow:
//   POST /app/registration/init  -> nonce
//   POST /app/registration/begin -> device_code + verification_uri_complete
//   POST /app/registration/poll  -> client_id + client_secret
func RegisterBotViaQR(ctx context.Context, params QRRegistrationParams) (*QRRegistrationResult, error) {
	base := registrationBaseURL(params.BaseURL)
	src := registrationSource(params.Source)
	httpClient := &http.Client{Timeout: 20 * time.Second}

	if params.OnStatus != nil {
		params.OnStatus("正在向钉钉开放平台请求扫码创建二维码...")
	}

	initResp, err := postRegJSON(ctx, httpClient, base+"/app/registration/init", map[string]any{
		"source": src,
	})
	if err != nil {
		return nil, fmt.Errorf("初始化钉钉扫码创建失败：%w", err)
	}
	nonce := strAny(initResp["nonce"])
	if nonce == "" {
		return nil, fmt.Errorf("钉钉初始化响应缺少 nonce")
	}

	beginResp, err := postRegJSON(ctx, httpClient, base+"/app/registration/begin", map[string]any{
		"nonce": nonce,
	})
	if err != nil {
		return nil, fmt.Errorf("生成钉钉二维码失败：%w", err)
	}
	deviceCode := strAny(beginResp["device_code"])
	verifyURL := strAny(beginResp["verification_uri_complete"])
	if verifyURL == "" {
		verifyURL = strAny(beginResp["verification_uri"])
	}
	userCode := strAny(beginResp["user_code"])
	expiresIn := intAny(beginResp["expires_in"], 600)
	interval := intAny(beginResp["interval"], 3)
	if interval < 2 {
		interval = 2
	}
	if deviceCode == "" || verifyURL == "" {
		return nil, fmt.Errorf("钉钉二维码响应缺少 device_code 或授权链接")
	}

	var dataURI, ascii string
	if pngBytes, qErr := qrcode.Encode(verifyURL, qrcode.Medium, 280); qErr == nil {
		dataURI = "data:image/png;base64," + base64.StdEncoding.EncodeToString(pngBytes)
	}
	if qr, qErr := qrcode.New(verifyURL, qrcode.Low); qErr == nil {
		ascii = qr.ToSmallString(false)
	}

	if params.OnQRCode != nil {
		params.OnQRCode(QRReadyInfo{
			VerificationURL: verifyURL,
			UserCode:        userCode,
			DeviceCode:      deviceCode,
			QRDataURI:       dataURI,
			ASCII:           ascii,
			ExpiresIn:       expiresIn,
		})
	}
	if params.OnStatus != nil {
		params.OnStatus("请用手机钉钉扫码，选择企业并点击「一键创建机器人」...")
	}

	deadline := time.Now().Add(time.Duration(expiresIn) * time.Second)
	var retrySince time.Time
	const retryWindow = 90 * time.Second

	for time.Now().Before(deadline) {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Duration(interval) * time.Second):
		}

		pollResp, pErr := postRegJSON(ctx, httpClient, base+"/app/registration/poll", map[string]any{
			"device_code": deviceCode,
		})
		if pErr != nil {
			if retrySince.IsZero() {
				retrySince = time.Now()
			}
			if time.Since(retrySince) < retryWindow {
				continue
			}
			return nil, fmt.Errorf("轮询钉钉扫码结果失败：%w", pErr)
		}

		status := strings.ToUpper(strAny(pollResp["status"]))
		switch status {
		case "WAITING", "PENDING", "":
			retrySince = time.Time{}
			continue
		case "SUCCESS":
			cid := strAny(pollResp["client_id"])
			csec := strAny(pollResp["client_secret"])
			if cid == "" || csec == "" {
				return nil, fmt.Errorf("钉钉扫码授权成功，但未返回 client_id / client_secret")
			}
			return &QRRegistrationResult{
				ClientID:     cid,
				ClientSecret: csec,
			}, nil
		case "FAIL":
			reason := strAny(pollResp["fail_reason"])
			if reason == "" {
				reason = "授权失败或企业管理员未开启建应用权限"
			}
			return nil, fmt.Errorf("钉钉扫码创建失败：%s", reason)
		case "EXPIRED":
			return nil, fmt.Errorf("钉钉二维码已过期，请重新生成")
		default:
			if retrySince.IsZero() {
				retrySince = time.Now()
			}
			if time.Since(retrySince) >= retryWindow {
				return nil, fmt.Errorf("钉钉返回未知状态：%s", status)
			}
		}
	}
	return nil, fmt.Errorf("钉钉扫码超时，请重试")
}

func strAny(v any) string {
	if s, ok := v.(string); ok {
		return strings.TrimSpace(s)
	}
	return ""
}

func intAny(v any, def int) int {
	if f, ok := v.(float64); ok && int(f) > 0 {
		return int(f)
	}
	return def
}
