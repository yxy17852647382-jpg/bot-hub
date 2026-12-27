package assets

import "embed"

//go:embed console_ui.html
var ConsoleUIHTML []byte

//go:embed favicon.svg
var FaviconSVG []byte

//go:embed favicon.png
var FaviconPNG []byte

//go:embed avatars/*.png
var AvatarsFS embed.FS

//go:embed dingtalk_approval_template.json
var DingTalkApprovalCardTemplate []byte
