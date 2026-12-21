package im

// ListMessagesCommand contains only the parameters for message.history.
type ListMessagesCommand struct {
	Before         int64 `json:"before,omitempty"`
	Limit          int64 `json:"limit,omitempty"`
	ConversationID int64 `json:"conversation_id,omitempty"`
}

// SearchMessagesCommand contains only the parameters for message.search.
type SearchMessagesCommand struct {
	Query          string `json:"query,omitempty"`
	Before         int64  `json:"before,omitempty"`
	Limit          int64  `json:"limit,omitempty"`
	ConversationID int64  `json:"conversation_id,omitempty"`
}

// GetMessageCommand contains only the parameters for message.get.
type GetMessageCommand struct {
	ConversationID int64 `json:"conversation_id,omitempty"`
	Seq            int64 `json:"seq,omitempty"`
}

// DeleteMessageCommand contains only the parameters for message.delete.
type DeleteMessageCommand struct {
	ConversationID int64 `json:"conversation_id,omitempty"`
	Seq            int64 `json:"seq,omitempty"`
}

// RecallMessageCommand contains only the parameters for message.recall.
type RecallMessageCommand struct {
	ConversationID int64 `json:"conversation_id,omitempty"`
	Seq            int64 `json:"seq,omitempty"`
}

// MarkReadCommand contains only the parameters for receipt.read.
type MarkReadCommand struct {
	Seq            int64 `json:"seq,omitempty"`
	ConversationID int64 `json:"conversation_id,omitempty"`
}

// MarkDeliveredCommand contains only the parameters for receipt.delivered.
type MarkDeliveredCommand struct {
	Seq            int64 `json:"seq,omitempty"`
	ConversationID int64 `json:"conversation_id,omitempty"`
}

// ListReceiptsCommand contains only the parameters for receipt.list.
type ListReceiptsCommand struct {
	After          int64 `json:"after,omitempty"`
	Limit          int64 `json:"limit,omitempty"`
	ConversationID int64 `json:"conversation_id,omitempty"`
	Seq            int64 `json:"seq,omitempty"`
}
