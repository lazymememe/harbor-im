package im

import "net/http"

type CreateGroupRequest struct {
	Name string `json:"name"`
}

func (g *Gateway) handleCreateGroup(r *http.Request) (any, error) {
	if err := validateQuery(r); err != nil {
		return nil, err
	}
	var req CreateGroupRequest
	if err := decodeJSONBody(r, &req); err != nil {
		return nil, err
	}
	return g.CreateGroup(r.Context(), bearer(r), CreateGroupCommand(req))
}

type UpdateGroupRequest struct {
	Name         string `json:"name"`
	Announcement string `json:"announcement"`
}

func (g *Gateway) handleUpdateGroup(r *http.Request) (any, error) {
	if err := validateQuery(r); err != nil {
		return nil, err
	}
	var req UpdateGroupRequest
	if err := decodeJSONBody(r, &req); err != nil {
		return nil, err
	}
	conversationID, err := pathID(r, "conversation_id")
	if err != nil {
		return nil, err
	}
	return g.UpdateGroup(r.Context(), bearer(r), UpdateGroupCommand{
		Name:           req.Name,
		Announcement:   req.Announcement,
		ConversationID: conversationID,
	})
}

func (g *Gateway) handleDissolveGroup(r *http.Request) (any, error) {
	if err := validateQuery(r); err != nil {
		return nil, err
	}
	conversationID, err := pathID(r, "conversation_id")
	if err != nil {
		return nil, err
	}
	return g.DissolveGroup(r.Context(), bearer(r), DissolveGroupCommand{ConversationID: conversationID})
}

func (g *Gateway) handleListGroupMembers(r *http.Request) (any, error) {
	if err := validateQuery(r, "after", "limit"); err != nil {
		return nil, err
	}
	conversationID, err := pathID(r, "conversation_id")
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
	return g.ListGroupMembers(r.Context(), bearer(r), ListGroupMembersCommand{
		ConversationID: conversationID,
		After:          after,
		Limit:          limit,
	})
}

type InviteGroupMemberRequest struct {
	UserID int64 `json:"user_id"`
}

func (g *Gateway) handleInviteGroupMember(r *http.Request) (any, error) {
	if err := validateQuery(r); err != nil {
		return nil, err
	}
	var req InviteGroupMemberRequest
	if err := decodeJSONBody(r, &req); err != nil {
		return nil, err
	}
	conversationID, err := pathID(r, "conversation_id")
	if err != nil {
		return nil, err
	}
	return g.InviteGroupMember(r.Context(), bearer(r), InviteGroupMemberCommand{UserID: req.UserID, ConversationID: conversationID})
}

func (g *Gateway) handleApplyToGroup(r *http.Request) (any, error) {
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
	return g.ApplyToGroup(r.Context(), bearer(r), ApplyToGroupCommand{ConversationID: conversationID})
}

func (g *Gateway) handleListGroupApplications(r *http.Request) (any, error) {
	if err := validateQuery(r, "after", "limit"); err != nil {
		return nil, err
	}
	conversationID, err := pathID(r, "conversation_id")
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
	return g.ListGroupApplications(r.Context(), bearer(r), ListGroupApplicationsCommand{
		ConversationID: conversationID,
		After:          after,
		Limit:          limit,
	})
}

type RespondGroupApplicationRequest struct {
	Decision string `json:"decision"`
}

func (g *Gateway) handleRespondGroupApplication(r *http.Request) (any, error) {
	if err := validateQuery(r); err != nil {
		return nil, err
	}
	var req RespondGroupApplicationRequest
	if err := decodeJSONBody(r, &req); err != nil {
		return nil, err
	}
	conversationID, err := pathID(r, "conversation_id")
	if err != nil {
		return nil, err
	}
	userID, err := pathID(r, "user_id")
	if err != nil {
		return nil, err
	}
	return g.RespondGroupApplication(r.Context(), bearer(r), RespondGroupApplicationCommand{
		Decision:       req.Decision,
		ConversationID: conversationID,
		UserID:         userID,
	})
}

func (g *Gateway) handleLeaveGroup(r *http.Request) (any, error) {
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
	return g.LeaveGroup(r.Context(), bearer(r), LeaveGroupCommand{ConversationID: conversationID})
}

func (g *Gateway) handleRemoveGroupMember(r *http.Request) (any, error) {
	if err := validateQuery(r); err != nil {
		return nil, err
	}
	conversationID, err := pathID(r, "conversation_id")
	if err != nil {
		return nil, err
	}
	userID, err := pathID(r, "user_id")
	if err != nil {
		return nil, err
	}
	return g.RemoveGroupMember(r.Context(), bearer(r), RemoveGroupMemberCommand{ConversationID: conversationID, UserID: userID})
}

type UpdateGroupRoleRequest struct {
	Role string `json:"role"`
}

func (g *Gateway) handleUpdateGroupRole(r *http.Request) (any, error) {
	if err := validateQuery(r); err != nil {
		return nil, err
	}
	var req UpdateGroupRoleRequest
	if err := decodeJSONBody(r, &req); err != nil {
		return nil, err
	}
	conversationID, err := pathID(r, "conversation_id")
	if err != nil {
		return nil, err
	}
	userID, err := pathID(r, "user_id")
	if err != nil {
		return nil, err
	}
	return g.UpdateGroupRole(r.Context(), bearer(r), UpdateGroupRoleCommand{
		Role:           req.Role,
		ConversationID: conversationID,
		UserID:         userID,
	})
}

type MuteGroupMemberRequest struct {
	Seconds int64 `json:"seconds"`
}

func (g *Gateway) handleMuteGroupMember(r *http.Request) (any, error) {
	if err := validateQuery(r); err != nil {
		return nil, err
	}
	var req MuteGroupMemberRequest
	if err := decodeJSONBody(r, &req); err != nil {
		return nil, err
	}
	conversationID, err := pathID(r, "conversation_id")
	if err != nil {
		return nil, err
	}
	userID, err := pathID(r, "user_id")
	if err != nil {
		return nil, err
	}
	return g.MuteGroupMember(r.Context(), bearer(r), MuteGroupMemberCommand{
		Seconds:        req.Seconds,
		ConversationID: conversationID,
		UserID:         userID,
	})
}

type MuteGroupRequest struct {
	Enabled bool `json:"enabled"`
}

func (g *Gateway) handleMuteGroup(r *http.Request) (any, error) {
	if err := validateQuery(r); err != nil {
		return nil, err
	}
	var req MuteGroupRequest
	if err := decodeJSONBody(r, &req); err != nil {
		return nil, err
	}
	conversationID, err := pathID(r, "conversation_id")
	if err != nil {
		return nil, err
	}
	return g.MuteGroup(r.Context(), bearer(r), MuteGroupCommand{Enabled: req.Enabled, ConversationID: conversationID})
}

type TransferGroupRequest struct {
	UserID int64 `json:"user_id"`
}

func (g *Gateway) handleTransferGroup(r *http.Request) (any, error) {
	if err := validateQuery(r); err != nil {
		return nil, err
	}
	var req TransferGroupRequest
	if err := decodeJSONBody(r, &req); err != nil {
		return nil, err
	}
	conversationID, err := pathID(r, "conversation_id")
	if err != nil {
		return nil, err
	}
	return g.TransferGroup(r.Context(), bearer(r), TransferGroupCommand{UserID: req.UserID, ConversationID: conversationID})
}
