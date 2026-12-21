package im

type Route struct {
	Method, Path, Op string
	Public           bool
}

// Routes describes API contracts for OpenAPI generation and WebSocket dispatch.
// HTTP endpoints bind named handlers explicitly in http_routes.go.
// Routes require authentication unless Public is explicitly set to true.
var Routes = []Route{
	// Authentication
	{Method: "POST", Path: "/v1/auth/register", Op: "auth.register", Public: true},
	{Method: "POST", Path: "/v1/auth/login", Op: "auth.login", Public: true},
	{Method: "POST", Path: "/v1/auth/refresh", Op: "auth.refresh", Public: true},
	{Method: "POST", Path: "/v1/auth/logout", Op: "auth.logout"},

	// Users
	{Method: "GET", Path: "/v1/users/me", Op: "user.me"},
	{Method: "PATCH", Path: "/v1/users/me", Op: "user.update"},
	{Method: "GET", Path: "/v1/users", Op: "user.search"},

	// Devices
	{Method: "GET", Path: "/v1/devices", Op: "device.list"},
	{Method: "DELETE", Path: "/v1/devices/{session_id}", Op: "device.revoke"},
	{Method: "PUT", Path: "/v1/devices/current/push", Op: "device.push"},

	// Friends and friend requests
	{Method: "GET", Path: "/v1/friends", Op: "friend.list"},
	{Method: "GET", Path: "/v1/friend-requests", Op: "friend.requests"},
	{Method: "POST", Path: "/v1/friend-requests", Op: "friend.request"},
	{Method: "POST", Path: "/v1/friend-requests/{user_id}/response", Op: "friend.respond"},
	{Method: "DELETE", Path: "/v1/friends/{user_id}", Op: "friend.delete"},
	{Method: "PATCH", Path: "/v1/friends/{user_id}", Op: "friend.remark"},

	// Blocks
	{Method: "GET", Path: "/v1/blocks", Op: "block.list"},
	{Method: "PUT", Path: "/v1/blocks/{user_id}", Op: "block.set"},

	// Presence
	{Method: "GET", Path: "/v1/users/{user_id}/presence", Op: "presence.get"},

	// Conversations
	{Method: "POST", Path: "/v1/conversations/direct", Op: "conversation.direct"},
	{Method: "GET", Path: "/v1/conversations", Op: "conversation.list"},
	{Method: "GET", Path: "/v1/conversations/{conversation_id}", Op: "conversation.get"},
	{Method: "PATCH", Path: "/v1/conversations/{conversation_id}", Op: "conversation.settings"},
	{Method: "POST", Path: "/v1/conversations/{conversation_id}/clear", Op: "conversation.clear"},

	// Groups and membership
	{Method: "POST", Path: "/v1/groups", Op: "group.create"},
	{Method: "PATCH", Path: "/v1/groups/{conversation_id}", Op: "group.update"},
	{Method: "DELETE", Path: "/v1/groups/{conversation_id}", Op: "group.dissolve"},
	{Method: "GET", Path: "/v1/groups/{conversation_id}/members", Op: "group.members"},
	{Method: "POST", Path: "/v1/groups/{conversation_id}/invitations", Op: "group.invite"},
	{Method: "POST", Path: "/v1/groups/{conversation_id}/applications", Op: "group.apply"},
	{Method: "GET", Path: "/v1/groups/{conversation_id}/applications", Op: "group.requests"},
	{Method: "POST", Path: "/v1/groups/{conversation_id}/applications/{user_id}/response", Op: "group.approve"},
	{Method: "POST", Path: "/v1/groups/{conversation_id}/leave", Op: "group.leave"},
	{Method: "DELETE", Path: "/v1/groups/{conversation_id}/members/{user_id}", Op: "group.remove"},
	{Method: "PUT", Path: "/v1/groups/{conversation_id}/members/{user_id}/role", Op: "group.role"},
	{Method: "PUT", Path: "/v1/groups/{conversation_id}/members/{user_id}/mute", Op: "group.member_mute"},
	{Method: "PUT", Path: "/v1/groups/{conversation_id}/mute", Op: "group.mute"},
	{Method: "POST", Path: "/v1/groups/{conversation_id}/transfer", Op: "group.transfer"},

	// Messages
	{Method: "POST", Path: "/v1/conversations/{conversation_id}/messages", Op: "message.send"},
	{Method: "GET", Path: "/v1/conversations/{conversation_id}/messages", Op: "message.history"},
	{Method: "GET", Path: "/v1/conversations/{conversation_id}/search", Op: "message.search"},
	{Method: "GET", Path: "/v1/conversations/{conversation_id}/messages/{seq}", Op: "message.get"},
	{Method: "DELETE", Path: "/v1/conversations/{conversation_id}/messages/{seq}", Op: "message.delete"},
	{Method: "POST", Path: "/v1/conversations/{conversation_id}/messages/{seq}/recall", Op: "message.recall"},

	// Read and delivery receipts
	{Method: "POST", Path: "/v1/conversations/{conversation_id}/read", Op: "receipt.read"},
	{Method: "POST", Path: "/v1/conversations/{conversation_id}/delivered", Op: "receipt.delivered"},
	{Method: "GET", Path: "/v1/conversations/{conversation_id}/messages/{seq}/receipts", Op: "receipt.list"},

	// Synchronization
	{Method: "GET", Path: "/v1/sync/events", Op: "sync.events"},
	{Method: "GET", Path: "/v1/sync/snapshot", Op: "sync.snapshot"},

	// Files
	{Method: "POST", Path: "/v1/files", Op: "file.initiate"},
	{Method: "GET", Path: "/v1/files/{file_id}", Op: "file.metadata"},

	// Notifications
	{Method: "GET", Path: "/v1/notifications", Op: "notification.list"},
}
