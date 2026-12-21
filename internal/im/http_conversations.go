package im

import "net/http"

type CreateDirectConversationRequest struct {
	UserID int64 `json:"user_id"`
}

func (g *Gateway) handleCreateDirectConversation(r *http.Request) (any, error) {
	if err := validateQuery(r); err != nil {
		return nil, err
	}
	var req CreateDirectConversationRequest
	if err := decodeJSONBody(r, &req); err != nil {
		return nil, err
	}
	return g.CreateDirectConversation(r.Context(), bearer(r), CreateDirectConversationCommand(req))
}

func (g *Gateway) handleListConversations(r *http.Request) (any, error) {
	if err := validateQuery(r, "cursor", "limit"); err != nil {
		return nil, err
	}
	cursor := r.URL.Query().Get("cursor")
	limit, err := queryInt(r, "limit")
	if err != nil {
		return nil, err
	}
	return g.ListConversations(r.Context(), bearer(r), ListConversationsCommand{Cursor: cursor, Limit: limit})
}

func (g *Gateway) handleGetConversation(r *http.Request) (any, error) {
	if err := validateQuery(r); err != nil {
		return nil, err
	}
	conversationID, err := pathID(r, "conversation_id")
	if err != nil {
		return nil, err
	}
	return g.GetConversation(r.Context(), bearer(r), GetConversationCommand{ConversationID: conversationID})
}

type UpdateConversationSettingsRequest struct {
	Pinned *bool `json:"pinned"`
	DND    *bool `json:"dnd"`
	Hidden *bool `json:"hidden"`
}

func (g *Gateway) handleUpdateConversationSettings(r *http.Request) (any, error) {
	if err := validateQuery(r); err != nil {
		return nil, err
	}
	var req UpdateConversationSettingsRequest
	if err := decodeJSONBody(r, &req); err != nil {
		return nil, err
	}
	conversationID, err := pathID(r, "conversation_id")
	if err != nil {
		return nil, err
	}
	return g.UpdateConversationSettings(r.Context(), bearer(r), UpdateConversationSettingsCommand{
		Pinned:         req.Pinned,
		DND:            req.DND,
		Hidden:         req.Hidden,
		ConversationID: conversationID,
	})
}

func (g *Gateway) handleClearConversation(r *http.Request) (any, error) {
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
	return g.ClearConversation(r.Context(), bearer(r), ClearConversationCommand{ConversationID: conversationID})
}
