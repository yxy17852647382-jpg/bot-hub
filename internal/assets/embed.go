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
