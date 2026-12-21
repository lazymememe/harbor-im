package api

import "embed"

//go:embed openapi.json
var OpenAPI []byte

//go:embed assistant.html
var AssistantHTML []byte

//go:embed chat/index.html
var ChatHTML []byte

//go:embed chat/chat.css chat/chat.js chat/harbor-logo.png chat/harbor-logo-dark.png chat/harbor-icon.png
var ChatAssets embed.FS
