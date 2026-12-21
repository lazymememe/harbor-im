package im

// CreateGroupCommand contains only the parameters for group.create.
type CreateGroupCommand struct {
	Name string `json:"name,omitempty"`
}

// UpdateGroupCommand contains only the parameters for group.update.
type UpdateGroupCommand struct {
	Name           string `json:"name,omitempty"`
	Announcement   string `json:"announcement,omitempty"`
	ConversationID int64  `json:"conversation_id,omitempty"`
}

// DissolveGroupCommand contains only the parameters for group.dissolve.
type DissolveGroupCommand struct {
	ConversationID int64 `json:"conversation_id,omitempty"`
}

// ListGroupMembersCommand contains only the parameters for group.members.
type ListGroupMembersCommand struct {
	After          int64 `json:"after,omitempty"`
	Limit          int64 `json:"limit,omitempty"`
	ConversationID int64 `json:"conversation_id,omitempty"`
}

// InviteGroupMemberCommand contains only the parameters for group.invite.
type InviteGroupMemberCommand struct {
	UserID         int64 `json:"user_id,omitempty"`
	ConversationID int64 `json:"conversation_id,omitempty"`
}

// ApplyToGroupCommand contains only the parameters for group.apply.
type ApplyToGroupCommand struct {
	ConversationID int64 `json:"conversation_id,omitempty"`
}

// ListGroupApplicationsCommand contains only the parameters for group.requests.
type ListGroupApplicationsCommand struct {
	After          int64 `json:"after,omitempty"`
	Limit          int64 `json:"limit,omitempty"`
	ConversationID int64 `json:"conversation_id,omitempty"`
}

// RespondGroupApplicationCommand contains only the parameters for group.approve.
type RespondGroupApplicationCommand struct {
	Decision       string `json:"decision,omitempty"`
	ConversationID int64  `json:"conversation_id,omitempty"`
	UserID         int64  `json:"user_id,omitempty"`
}

// LeaveGroupCommand contains only the parameters for group.leave.
type LeaveGroupCommand struct {
	ConversationID int64 `json:"conversation_id,omitempty"`
}

// RemoveGroupMemberCommand contains only the parameters for group.remove.
type RemoveGroupMemberCommand struct {
	ConversationID int64 `json:"conversation_id,omitempty"`
	UserID         int64 `json:"user_id,omitempty"`
}

// UpdateGroupRoleCommand contains only the parameters for group.role.
type UpdateGroupRoleCommand struct {
	Role           string `json:"role,omitempty"`
	ConversationID int64  `json:"conversation_id,omitempty"`
	UserID         int64  `json:"user_id,omitempty"`
}

// MuteGroupMemberCommand contains only the parameters for group.member_mute.
type MuteGroupMemberCommand struct {
	Seconds        int64 `json:"seconds,omitempty"`
	ConversationID int64 `json:"conversation_id,omitempty"`
	UserID         int64 `json:"user_id,omitempty"`
}

// MuteGroupCommand contains only the parameters for group.mute.
type MuteGroupCommand struct {
	Enabled        bool  `json:"enabled,omitempty"`
	ConversationID int64 `json:"conversation_id,omitempty"`
}

// TransferGroupCommand contains only the parameters for group.transfer.
type TransferGroupCommand struct {
	UserID         int64 `json:"user_id,omitempty"`
	ConversationID int64 `json:"conversation_id,omitempty"`
}
