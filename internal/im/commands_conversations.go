package im

// CreateDirectConversationCommand contains only the parameters for conversation.direct.
type CreateDirectConversationCommand struct {
	UserID int64 `json:"user_id,omitempty"`
}

// ListConversationsCommand contains only the parameters for conversation.list.
type ListConversationsCommand struct {
	Cursor string `json:"cursor,omitempty"`
	Limit  int64  `json:"limit,omitempty"`
	// After only preserves invalid_cursor errors for legacy numeric cursors.
	After int64 `json:"after,omitempty"`
}

// GetConversationCommand contains only the parameters for conversation.get.
type GetConversationCommand struct {
	ConversationID int64 `json:"conversation_id,omitempty"`
}

// UpdateConversationSettingsCommand contains only the parameters for conversation.settings.
type UpdateConversationSettingsCommand struct {
	Pinned         *bool `json:"pinned,omitempty"`
	DND            *bool `json:"dnd,omitempty"`
	Hidden         *bool `json:"hidden,omitempty"`
	ConversationID int64 `json:"conversation_id,omitempty"`
}

// ClearConversationCommand contains only the parameters for conversation.clear.
type ClearConversationCommand struct {
	ConversationID int64 `json:"conversation_id,omitempty"`
}
