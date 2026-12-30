package dingtalk

import "testing"

func TestParseDWSChatItemsPartialMultiJSON(t *testing.T) {
	raw := []byte(`{
  "items": [
    {
      "openConversationId": "cidGroup1",
      "name": "研发沟通群",
      "conversationType": "group",
      "muted": false
    },
    {
      "openConversationId": "cidDM1",
      "name": "张三",
      "conversationType": "direct",
      "isMuted": true
    }
  ],
  "partial": true
}
{
  "error": {
    "message": "会话列表分页未完成：成功读取 1 页，存在 1 个失败项"
  }
}`)

	got := parseDWSChatItems(raw, "")
	if len(got) != 2 {
		t.Fatalf("expected 2 items, got %d: %+v", len(got), got)
	}
	if got[0].ChatID != "cidGroup1" || got[0].ChatType != "group" || got[0].Name != "研发沟通群" || got[0].Muted {
		t.Fatalf("unexpected first item: %+v", got[0])
	}
	if got[1].ChatID != "cidDM1" || got[1].ChatType != "p2p" || got[1].Name != "张三" || !got[1].Muted {
		t.Fatalf("unexpected second item: %+v", got[1])
	}
}

func TestParseDWSChatItemsSearchChats(t *testing.T) {
	raw := []byte(`{
  "chats": [
    {
      "openConversationId": "cidSearch1",
      "title": "项目冲刺群",
      "name": "项目冲刺群"
    },
    {
      "openConversationId": "cidSearch1",
      "title": "项目冲刺群"
    }
  ]
}`)

	got := parseDWSChatItems(raw, "group")
	if len(got) != 1 {
		t.Fatalf("expected 1 deduplicated group, got %d: %+v", len(got), got)
	}
	if got[0].ChatID != "cidSearch1" || got[0].ChatType != "group" || got[0].Name != "项目冲刺群" {
		t.Fatalf("unexpected search item: %+v", got[0])
	}
}

func TestParseDWSSelfOpenDingTalkID(t *testing.T) {
	raw := []byte(`{
  "result": [
    {
      "orgEmployeeModel": {
        "corpId": "dingOtherCorp",
        "openDingTalkId": "DOtherOpenID",
        "userId": "99999"
      }
    },
    {
      "orgEmployeeModel": {
        "corpId": "ding44eb7f525598e362",
        "openDingTalkId": "DRguEDXwQqSl1Kzii2t03RPV4v1mG6VRQg",
        "userId": "17512637716777076"
      }
    }
  ],
  "success": true
}`)

	if got := parseDWSSelfOpenDingTalkID(raw, "ding44eb7f525598e362", "17512637716777076"); got != "DRguEDXwQqSl1Kzii2t03RPV4v1mG6VRQg" {
		t.Fatalf("expected matching org openDingTalkId, got %q", got)
	}
	if got := parseDWSSelfOpenDingTalkID(raw, "", ""); got != "DOtherOpenID" {
		t.Fatalf("expected first fallback openDingTalkId, got %q", got)
	}
}
