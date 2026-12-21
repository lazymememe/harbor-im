package im

// ListFriendsCommand contains only the parameters for friend.list.
type ListFriendsCommand struct {
	After int64 `json:"after,omitempty"`
	Limit int64 `json:"limit,omitempty"`
}

// ListFriendRequestsCommand contains only the parameters for friend.requests.
type ListFriendRequestsCommand struct {
	BeforeCreatedAt string `json:"before_created_at,omitempty"`
	BeforeSenderID  int64  `json:"before_sender_id,omitempty"`
	Limit           int64  `json:"limit,omitempty"`
}

// RequestFriendCommand contains only the parameters for friend.request.
type RequestFriendCommand struct {
	UserID int64 `json:"user_id,omitempty"`
}

// RespondFriendRequestCommand contains only the parameters for friend.respond.
type RespondFriendRequestCommand struct {
	Decision string `json:"decision,omitempty"`
	UserID   int64  `json:"user_id,omitempty"`
}

// DeleteFriendCommand contains only the parameters for friend.delete.
type DeleteFriendCommand struct {
	UserID int64 `json:"user_id,omitempty"`
}

// UpdateFriendRemarkCommand contains only the parameters for friend.remark.
type UpdateFriendRemarkCommand struct {
	Remark string `json:"remark,omitempty"`
	UserID int64  `json:"user_id,omitempty"`
}

// ListBlocksCommand contains only the parameters for block.list.
type ListBlocksCommand struct {
	After int64 `json:"after,omitempty"`
	Limit int64 `json:"limit,omitempty"`
}

// SetBlockCommand contains only the parameters for block.set.
type SetBlockCommand struct {
	Enabled bool  `json:"enabled,omitempty"`
	UserID  int64 `json:"user_id,omitempty"`
}

// GetPresenceCommand contains only the parameters for presence.get.
type GetPresenceCommand struct {
	UserID int64 `json:"user_id,omitempty"`
}
