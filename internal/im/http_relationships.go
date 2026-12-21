package im

import "net/http"

func (g *Gateway) handleListFriends(r *http.Request) (any, error) {
	if err := validateQuery(r, "after", "limit"); err != nil {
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
	return g.ListFriends(r.Context(), bearer(r), ListFriendsCommand{After: after, Limit: limit})
}

func (g *Gateway) handleListFriendRequests(r *http.Request) (any, error) {
	if err := validateQuery(r, "before_created_at", "before_sender_id", "limit"); err != nil {
		return nil, err
	}
	beforeSenderID, err := queryInt(r, "before_sender_id")
	if err != nil {
		return nil, err
	}
	limit, err := queryInt(r, "limit")
	if err != nil {
		return nil, err
	}
	return g.ListFriendRequests(r.Context(), bearer(r), ListFriendRequestsCommand{
		BeforeCreatedAt: r.URL.Query().Get("before_created_at"),
		BeforeSenderID:  beforeSenderID,
		Limit:           limit,
	})
}

type RequestFriendRequest struct {
	UserID int64 `json:"user_id"`
}

func (g *Gateway) handleRequestFriend(r *http.Request) (any, error) {
	if err := validateQuery(r); err != nil {
		return nil, err
	}
	var req RequestFriendRequest
	if err := decodeJSONBody(r, &req); err != nil {
		return nil, err
	}
	return g.RequestFriend(r.Context(), bearer(r), RequestFriendCommand(req))
}

type RespondFriendRequestRequest struct {
	Decision string `json:"decision"`
}

func (g *Gateway) handleRespondFriendRequest(r *http.Request) (any, error) {
	if err := validateQuery(r); err != nil {
		return nil, err
	}
	var req RespondFriendRequestRequest
	if err := decodeJSONBody(r, &req); err != nil {
		return nil, err
	}
	userID, err := pathID(r, "user_id")
	if err != nil {
		return nil, err
	}
	return g.RespondFriendRequest(r.Context(), bearer(r), RespondFriendRequestCommand{Decision: req.Decision, UserID: userID})
}

func (g *Gateway) handleDeleteFriend(r *http.Request) (any, error) {
	if err := validateQuery(r); err != nil {
		return nil, err
	}
	userID, err := pathID(r, "user_id")
	if err != nil {
		return nil, err
	}
	return g.DeleteFriend(r.Context(), bearer(r), DeleteFriendCommand{UserID: userID})
}

type UpdateFriendRemarkRequest struct {
	Remark string `json:"remark"`
}

func (g *Gateway) handleUpdateFriendRemark(r *http.Request) (any, error) {
	if err := validateQuery(r); err != nil {
		return nil, err
	}
	var req UpdateFriendRemarkRequest
	if err := decodeJSONBody(r, &req); err != nil {
		return nil, err
	}
	userID, err := pathID(r, "user_id")
	if err != nil {
		return nil, err
	}
	return g.UpdateFriendRemark(r.Context(), bearer(r), UpdateFriendRemarkCommand{Remark: req.Remark, UserID: userID})
}

func (g *Gateway) handleListBlocks(r *http.Request) (any, error) {
	if err := validateQuery(r, "after", "limit"); err != nil {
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
	return g.ListBlocks(r.Context(), bearer(r), ListBlocksCommand{After: after, Limit: limit})
}

type SetBlockRequest struct {
	Enabled bool `json:"enabled"`
}

func (g *Gateway) handleSetBlock(r *http.Request) (any, error) {
	if err := validateQuery(r); err != nil {
		return nil, err
	}
	var req SetBlockRequest
	if err := decodeJSONBody(r, &req); err != nil {
		return nil, err
	}
	userID, err := pathID(r, "user_id")
	if err != nil {
		return nil, err
	}
	return g.SetBlock(r.Context(), bearer(r), SetBlockCommand{Enabled: req.Enabled, UserID: userID})
}

func (g *Gateway) handleGetPresence(r *http.Request) (any, error) {
	if err := validateQuery(r); err != nil {
		return nil, err
	}
	userID, err := pathID(r, "user_id")
	if err != nil {
		return nil, err
	}
	return g.GetPresence(r.Context(), bearer(r), GetPresenceCommand{UserID: userID})
}
