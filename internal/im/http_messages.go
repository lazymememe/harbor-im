package im

import "net/http"

type SendMessageRequest struct {
	ClientMsgID string  `json:"client_msg_id"`
	Kind        string  `json:"kind"`
	Text        string  `json:"text"`
	FileID      string  `json:"file_id"`
	ReplySeq    int64   `json:"reply_seq"`
	Mentions    []int64 `json:"mentions"`
	MentionAll  bool    `json:"mention_all"`
}

func (g *Gateway) handleSendMessage(r *http.Request) (any, error) {
	if err := validateQuery(r); err != nil {
		return nil, err
	}
	var req SendMessageRequest
	if err := decodeJSONBody(r, &req); err != nil {
		return nil, err
	}
	conversationID, err := pathID(r, "conversation_id")
	if err != nil {
		return nil, err
	}
	return g.SendMessage(r.Context(), bearer(r), SendMessageCommand{
		ClientMsgID:    req.ClientMsgID,
		Kind:           req.Kind,
		Text:           req.Text,
		FileID:         req.FileID,
		ReplySeq:       req.ReplySeq,
		Mentions:       req.Mentions,
		MentionAll:     req.MentionAll,
		ConversationID: conversationID,
	})
}

func (g *Gateway) handleListMessages(r *http.Request) (any, error) {
	if err := validateQuery(r, "before", "limit"); err != nil {
		return nil, err
	}
	conversationID, err := pathID(r, "conversation_id")
	if err != nil {
		return nil, err
	}
	before, err := queryInt(r, "before")
	if err != nil {
		return nil, err
	}
	limit, err := queryInt(r, "limit")
	if err != nil {
		return nil, err
	}
	return g.ListMessages(r.Context(), bearer(r), ListMessagesCommand{
		ConversationID: conversationID,
		Before:         before,
		Limit:          limit,
	})
}

func (g *Gateway) handleSearchMessages(r *http.Request) (any, error) {
	if err := validateQuery(r, "query", "before", "limit"); err != nil {
		return nil, err
	}
	conversationID, err := pathID(r, "conversation_id")
	if err != nil {
		return nil, err
	}
	query := r.URL.Query().Get("query")
	before, err := queryInt(r, "before")
	if err != nil {
		return nil, err
	}
	limit, err := queryInt(r, "limit")
	if err != nil {
		return nil, err
	}
	return g.SearchMessages(r.Context(), bearer(r), SearchMessagesCommand{
		ConversationID: conversationID,
		Query:          query,
		Before:         before,
		Limit:          limit,
	})
}

func (g *Gateway) handleGetMessage(r *http.Request) (any, error) {
	if err := validateQuery(r); err != nil {
		return nil, err
	}
	conversationID, err := pathID(r, "conversation_id")
	if err != nil {
		return nil, err
	}
	seq, err := pathID(r, "seq")
	if err != nil {
		return nil, err
	}
	return g.GetMessage(r.Context(), bearer(r), GetMessageCommand{ConversationID: conversationID, Seq: seq})
}

func (g *Gateway) handleDeleteMessage(r *http.Request) (any, error) {
	if err := validateQuery(r); err != nil {
		return nil, err
	}
	conversationID, err := pathID(r, "conversation_id")
	if err != nil {
		return nil, err
	}
	seq, err := pathID(r, "seq")
	if err != nil {
		return nil, err
	}
	return g.DeleteMessage(r.Context(), bearer(r), DeleteMessageCommand{ConversationID: conversationID, Seq: seq})
}

func (g *Gateway) handleRecallMessage(r *http.Request) (any, error) {
	if err := validateQuery(r); err != nil {
		return nil, err
	}
	if err := decodeJSONBody(r, &struct{}{}); err != nil {
		return nil, err
	}
	conversationID, err := pathID(r, "conversation_id")
	if err != nil {
		return nil, err
	}
	seq, err := pathID(r, "seq")
	if err != nil {
		return nil, err
	}
	return g.RecallMessage(r.Context(), bearer(r), RecallMessageCommand{ConversationID: conversationID, Seq: seq})
}

type MarkReadRequest struct {
	Seq int64 `json:"seq"`
}

func (g *Gateway) handleMarkRead(r *http.Request) (any, error) {
	if err := validateQuery(r); err != nil {
		return nil, err
	}
	var req MarkReadRequest
	if err := decodeJSONBody(r, &req); err != nil {
		return nil, err
	}
	conversationID, err := pathID(r, "conversation_id")
	if err != nil {
		return nil, err
	}
	return g.MarkRead(r.Context(), bearer(r), MarkReadCommand{Seq: req.Seq, ConversationID: conversationID})
}

type MarkDeliveredRequest struct {
	Seq int64 `json:"seq"`
}

func (g *Gateway) handleMarkDelivered(r *http.Request) (any, error) {
	if err := validateQuery(r); err != nil {
		return nil, err
	}
	var req MarkDeliveredRequest
	if err := decodeJSONBody(r, &req); err != nil {
		return nil, err
	}
	conversationID, err := pathID(r, "conversation_id")
	if err != nil {
		return nil, err
	}
	return g.MarkDelivered(r.Context(), bearer(r), MarkDeliveredCommand{Seq: req.Seq, ConversationID: conversationID})
}

func (g *Gateway) handleListReceipts(r *http.Request) (any, error) {
	if err := validateQuery(r, "after", "limit"); err != nil {
		return nil, err
	}
	conversationID, err := pathID(r, "conversation_id")
	if err != nil {
		return nil, err
	}
	seq, err := pathID(r, "seq")
	if err != nil {
		return nil, err
	}
	after, err := queryInt(r, "after")
	if err != nil {
		return nil, err
	}
	limit, err := queryInt(r, "limit")
	if err != nil {
		return nil, err
	}
	return g.ListReceipts(r.Context(), bearer(r), ListReceiptsCommand{
		ConversationID: conversationID,
		Seq:            seq,
		After:          after,
		Limit:          limit,
	})
}
