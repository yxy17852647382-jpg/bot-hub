package executor

import (
	"strings"
	"testing"
)

func TestBuildPersonalClassifySceneIncludesOwnerAndMention(t *testing.T) {
	scene := buildPersonalClassifyScene(ClassifyInput{
		Personal:    true,
		AllowCasual: true,
		OwnerName:   "周飞5",
		IsP2P:       false,
		IsMentioned: true,
	})
	if !strings.Contains(scene, "被托管的本人姓名是「周飞5」，消息中 @周飞5 即指本人。") {
		t.Fatalf("expected owner name hint in scene, got: %s", scene)
	}
	if !strings.Contains(scene, "当前群消息已由系统确认明确 @ 了本人") {
		t.Fatalf("expected group @me hint in scene, got: %s", scene)
	}
	if strings.Contains(scene, "纯寒暄和非工作闲聊不回应") {
		t.Fatalf("unexpected disallow-casual hint when AllowCasual=true: %s", scene)
	}

	dmScene := buildPersonalClassifyScene(ClassifyInput{
		Personal:    true,
		AllowCasual: false,
		OwnerName:   "周飞5",
		IsP2P:       true,
		IsMentioned: false,
	})
	if strings.Contains(dmScene, "当前群消息已由系统确认明确 @ 了本人") {
		t.Fatalf("unexpected group @me hint for p2p: %s", dmScene)
	}
	if !strings.Contains(dmScene, "纯寒暄和非工作闲聊不回应") {
		t.Fatalf("expected disallow-casual hint when AllowCasual=false: %s", dmScene)
	}
}
