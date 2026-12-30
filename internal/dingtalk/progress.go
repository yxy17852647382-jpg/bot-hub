// 钉钉官方 AI 卡片协议裁剪自 cc-connect platform/dingtalk/card.go (1d319c8, MIT)。
// 审批模板与进度模板独立，阶段更新只接收统一进度管理器的公开文案。
package dingtalk

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/agent-bridge/bot-hub/internal/im"
)

const progressTemplate = "02fcf2f4-5e02-4a85-b672-46d1f715543e.schema"

var _ im.ProgressCardClient = (*BotClient)(nil)

func (c *BotClient) SupportsProgressCard() bool { return c.RobotCode != "" }

func progressData(status, text string) map[string]any {
	return map[string]any{"cardParamMap": map[string]string{
		"flowStatus": status, "msgContent": text, "staticMsgContent": "",
		"sys_full_json_obj": `{"order":["msgContent"]}`,
		"config":            `{"autoLayout":true,"enableForward":false}`,
	}}
}

// 布尔返回值表示平台可能已经收到了请求，调用方不能重新投递。
func (c *BotClient) progressRequest(ctx context.Context, method, path string, payload map[string]any) (bool, error) {
	token, err := c.getAccessToken(ctx)
	if err != nil {
		return false, err
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return false, err
	}
	req, err := http.NewRequestWithContext(ctx, method, apiBaseURL+"/v1.0/card/"+path, bytes.NewReader(data))
	if err != nil {
		return false, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-acs-dingtalk-access-token", token)
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return true, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return resp.StatusCode >= 500 || resp.StatusCode == 408, fmt.Errorf("钉钉进度卡请求失败 HTTP %d", resp.StatusCode)
	}
	var res struct {
		Success        *bool           `json:"success"`
		Result         json.RawMessage `json:"result"`
		CardInstanceID string          `json:"cardInstanceId"`
		OutTrackID     string          `json:"outTrackId"`
	}
	if err = json.NewDecoder(io.LimitReader(resp.Body, 32<<10)).Decode(&res); err != nil {
		return true, err
	}
	if res.Success != nil && !*res.Success || string(res.Result) == "false" {
		return false, fmt.Errorf("钉钉拒绝更新进度卡")
	}
	if res.Success == nil && string(res.Result) != "true" && res.CardInstanceID == "" && res.OutTrackID == "" {
		var created struct{ CardInstanceID, OutTrackID string }
		if json.Unmarshal(res.Result, &created) != nil || created.CardInstanceID == "" && created.OutTrackID == "" {
			return true, fmt.Errorf("钉钉进度卡未确认")
		}
	}
	return true, nil
}

func (c *BotClient) ReplyProgressCard(ctx context.Context, mid, text string, _ bool) (string, bool, error) {
	v, ok := c.msgHooks.Load(mid)
	h, _ := v.(cachedWebhook)
	if !ok || h.Threaded || !time.Now().Before(h.ExpiresAt) {
		return "", false, fmt.Errorf("保留钉钉原话题回复")
	}
	id := "progress_" + rand.Text()
	param := map[string]any{"cardTemplateId": progressTemplate, "outTrackId": id, "callbackType": "STREAM", "userIdType": 1, "cardData": progressData("2", text)}
	switch {
	case h.ChatType == "group" && h.ChatID != "":
		param["openSpaceId"] = "dtv1.card//IM_GROUP." + h.ChatID
		param["imGroupOpenDeliverModel"] = map[string]string{"robotCode": c.RobotCode}
	case h.ChatType == "p2p" && h.StaffID != "":
		param["openSpaceId"] = "dtv1.card//IM_ROBOT." + h.StaffID
		param["imRobotOpenDeliverModel"] = map[string]string{"spaceType": "IM_ROBOT", "robotCode": c.RobotCode}
	default:
		return "", false, fmt.Errorf("钉钉卡片目标不可确认")
	}
	possible, err := c.progressRequest(ctx, http.MethodPost, "instances/createAndDeliver", param)
	if err != nil && !possible {
		return "", false, err
	}
	// 创建回执不确定时仍只按本次 outTrackId 更新，禁止另发一条正文。
	return id, false, nil
}

func (c *BotClient) stream(ctx context.Context, id, text string, final bool) error {
	_, err := c.progressRequest(ctx, http.MethodPut, "streaming", map[string]any{
		"outTrackId": id, "key": "msgContent", "content": text, "isFull": true, "isFinalize": final, "isError": false, "guid": rand.Text(),
	})
	return err
}

func (c *BotClient) UpdateProgressCard(ctx context.Context, id, text string) error {
	return c.stream(ctx, id, text, false)
}
func (c *BotClient) FinishProgressCard(ctx context.Context, _, id, text string) error {
	// 最终内容在状态切换时一并写入，即使流式接口失败也可在同一张卡上收尾。
	streamCtx, stop := context.WithTimeout(ctx, 3*time.Second)
	_ = c.stream(streamCtx, id, text, true)
	stop()
	_, err := c.progressRequest(ctx, http.MethodPut, "instances", map[string]any{"outTrackId": id, "cardData": progressData("3", text), "cardUpdateOptions": map[string]bool{"updateCardDataByKey": true}})
	return err
}
