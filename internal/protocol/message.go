package protocol

type MessageACK struct {
	Status         string `json:"status"`
	Duplicate      bool   `json:"duplicate"`
	ConversationID int64  `json:"conversation_id"`
	Seq            int64  `json:"seq"`
	MessageID      int64  `json:"message_id"`
}
