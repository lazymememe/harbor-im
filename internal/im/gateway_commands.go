package im

import "context"

func (g *Gateway) Register(ctx context.Context, command RegisterCommand) (any, error) {
	return g.remote.Register(ctx, command)
}

func (g *Gateway) Login(ctx context.Context, command LoginCommand) (any, error) {
	return g.remote.Login(ctx, command)
}

func (g *Gateway) RefreshToken(ctx context.Context, command RefreshTokenCommand) (any, error) {
	return g.remote.RefreshToken(ctx, command)
}

func (g *Gateway) Logout(ctx context.Context, access string, command LogoutCommand) (any, error) {
	return g.remote.Logout(ctx, access, command)
}

func (g *Gateway) GetProfile(ctx context.Context, access string, command GetProfileCommand) (any, error) {
	return g.remote.GetProfile(ctx, access, command)
}

func (g *Gateway) UpdateProfile(ctx context.Context, access string, command UpdateProfileCommand) (any, error) {
	return g.remote.UpdateProfile(ctx, access, command)
}

func (g *Gateway) SearchUsers(ctx context.Context, access string, command SearchUsersCommand) (any, error) {
	return g.remote.SearchUsers(ctx, access, command)
}

func (g *Gateway) ListDevices(ctx context.Context, access string, command ListDevicesCommand) (any, error) {
	return g.remote.ListDevices(ctx, access, command)
}

func (g *Gateway) RevokeDevice(ctx context.Context, access string, command RevokeDeviceCommand) (any, error) {
	return g.remote.RevokeDevice(ctx, access, command)
}

func (g *Gateway) UpdatePushToken(ctx context.Context, access string, command UpdatePushTokenCommand) (any, error) {
	return g.remote.UpdatePushToken(ctx, access, command)
}

func (g *Gateway) ListFriends(ctx context.Context, access string, command ListFriendsCommand) (any, error) {
	return g.remote.ListFriends(ctx, access, command)
}

func (g *Gateway) ListFriendRequests(ctx context.Context, access string, command ListFriendRequestsCommand) (any, error) {
	return g.remote.ListFriendRequests(ctx, access, command)
}

func (g *Gateway) RequestFriend(ctx context.Context, access string, command RequestFriendCommand) (any, error) {
	return g.remote.RequestFriend(ctx, access, command)
}

func (g *Gateway) RespondFriendRequest(ctx context.Context, access string, command RespondFriendRequestCommand) (any, error) {
	return g.remote.RespondFriendRequest(ctx, access, command)
}

func (g *Gateway) DeleteFriend(ctx context.Context, access string, command DeleteFriendCommand) (any, error) {
	return g.remote.DeleteFriend(ctx, access, command)
}

func (g *Gateway) UpdateFriendRemark(ctx context.Context, access string, command UpdateFriendRemarkCommand) (any, error) {
	return g.remote.UpdateFriendRemark(ctx, access, command)
}

func (g *Gateway) ListBlocks(ctx context.Context, access string, command ListBlocksCommand) (any, error) {
	return g.remote.ListBlocks(ctx, access, command)
}

func (g *Gateway) SetBlock(ctx context.Context, access string, command SetBlockCommand) (any, error) {
	return g.remote.SetBlock(ctx, access, command)
}

func (g *Gateway) GetPresence(ctx context.Context, access string, command GetPresenceCommand) (any, error) {
	return g.remote.GetPresence(ctx, access, command)
}

func (g *Gateway) CreateDirectConversation(ctx context.Context, access string, command CreateDirectConversationCommand) (any, error) {
	return g.remote.CreateDirectConversation(ctx, access, command)
}

func (g *Gateway) ListConversations(ctx context.Context, access string, command ListConversationsCommand) (any, error) {
	return g.remote.ListConversations(ctx, access, command)
}

func (g *Gateway) GetConversation(ctx context.Context, access string, command GetConversationCommand) (any, error) {
	return g.remote.GetConversation(ctx, access, command)
}

func (g *Gateway) UpdateConversationSettings(ctx context.Context, access string, command UpdateConversationSettingsCommand) (any, error) {
	return g.remote.UpdateConversationSettings(ctx, access, command)
}

func (g *Gateway) ClearConversation(ctx context.Context, access string, command ClearConversationCommand) (any, error) {
	return g.remote.ClearConversation(ctx, access, command)
}

func (g *Gateway) CreateGroup(ctx context.Context, access string, command CreateGroupCommand) (any, error) {
	return g.remote.CreateGroup(ctx, access, command)
}

func (g *Gateway) UpdateGroup(ctx context.Context, access string, command UpdateGroupCommand) (any, error) {
	return g.remote.UpdateGroup(ctx, access, command)
}

func (g *Gateway) DissolveGroup(ctx context.Context, access string, command DissolveGroupCommand) (any, error) {
	return g.remote.DissolveGroup(ctx, access, command)
}

func (g *Gateway) ListGroupMembers(ctx context.Context, access string, command ListGroupMembersCommand) (any, error) {
	return g.remote.ListGroupMembers(ctx, access, command)
}

func (g *Gateway) InviteGroupMember(ctx context.Context, access string, command InviteGroupMemberCommand) (any, error) {
	return g.remote.InviteGroupMember(ctx, access, command)
}

func (g *Gateway) ApplyToGroup(ctx context.Context, access string, command ApplyToGroupCommand) (any, error) {
	return g.remote.ApplyToGroup(ctx, access, command)
}

func (g *Gateway) ListGroupApplications(ctx context.Context, access string, command ListGroupApplicationsCommand) (any, error) {
	return g.remote.ListGroupApplications(ctx, access, command)
}

func (g *Gateway) RespondGroupApplication(ctx context.Context, access string, command RespondGroupApplicationCommand) (any, error) {
	return g.remote.RespondGroupApplication(ctx, access, command)
}

func (g *Gateway) LeaveGroup(ctx context.Context, access string, command LeaveGroupCommand) (any, error) {
	return g.remote.LeaveGroup(ctx, access, command)
}

func (g *Gateway) RemoveGroupMember(ctx context.Context, access string, command RemoveGroupMemberCommand) (any, error) {
	return g.remote.RemoveGroupMember(ctx, access, command)
}

func (g *Gateway) UpdateGroupRole(ctx context.Context, access string, command UpdateGroupRoleCommand) (any, error) {
	return g.remote.UpdateGroupRole(ctx, access, command)
}

func (g *Gateway) MuteGroupMember(ctx context.Context, access string, command MuteGroupMemberCommand) (any, error) {
	return g.remote.MuteGroupMember(ctx, access, command)
}

func (g *Gateway) MuteGroup(ctx context.Context, access string, command MuteGroupCommand) (any, error) {
	return g.remote.MuteGroup(ctx, access, command)
}

func (g *Gateway) TransferGroup(ctx context.Context, access string, command TransferGroupCommand) (any, error) {
	return g.remote.TransferGroup(ctx, access, command)
}

func (g *Gateway) SendMessage(ctx context.Context, access string, command SendMessageCommand) (any, error) {
	return g.remote.SendMessage(ctx, access, command)
}

func (g *Gateway) ListMessages(ctx context.Context, access string, command ListMessagesCommand) (any, error) {
	return g.remote.ListMessages(ctx, access, command)
}

func (g *Gateway) SearchMessages(ctx context.Context, access string, command SearchMessagesCommand) (any, error) {
	return g.remote.SearchMessages(ctx, access, command)
}

func (g *Gateway) GetMessage(ctx context.Context, access string, command GetMessageCommand) (any, error) {
	return g.remote.GetMessage(ctx, access, command)
}

func (g *Gateway) DeleteMessage(ctx context.Context, access string, command DeleteMessageCommand) (any, error) {
	return g.remote.DeleteMessage(ctx, access, command)
}

func (g *Gateway) RecallMessage(ctx context.Context, access string, command RecallMessageCommand) (any, error) {
	return g.remote.RecallMessage(ctx, access, command)
}

func (g *Gateway) MarkRead(ctx context.Context, access string, command MarkReadCommand) (any, error) {
	return g.remote.MarkRead(ctx, access, command)
}

func (g *Gateway) MarkDelivered(ctx context.Context, access string, command MarkDeliveredCommand) (any, error) {
	return g.remote.MarkDelivered(ctx, access, command)
}

func (g *Gateway) ListReceipts(ctx context.Context, access string, command ListReceiptsCommand) (any, error) {
	return g.remote.ListReceipts(ctx, access, command)
}

func (g *Gateway) SyncEvents(ctx context.Context, access string, command SyncEventsCommand) (any, error) {
	return g.remote.SyncEvents(ctx, access, command)
}

func (g *Gateway) SyncSnapshot(ctx context.Context, access string, command SyncSnapshotCommand) (any, error) {
	return g.remote.SyncSnapshot(ctx, access, command)
}

func (g *Gateway) InitiateFile(ctx context.Context, access string, command InitiateFileCommand) (any, error) {
	return g.remote.InitiateFile(ctx, access, command)
}

func (g *Gateway) GetFileMetadata(ctx context.Context, access string, command GetFileMetadataCommand) (any, error) {
	return g.remote.GetFileMetadata(ctx, access, command)
}

func (g *Gateway) ListNotifications(ctx context.Context, access string, command ListNotificationsCommand) (any, error) {
	return g.remote.ListNotifications(ctx, access, command)
}

func (g *Gateway) ClaimFileUpload(ctx context.Context, access string, command ClaimFileUploadCommand) (any, error) {
	return g.remote.ClaimFileUpload(ctx, access, command)
}

func (g *Gateway) ResetFileUpload(ctx context.Context, access string, command ResetFileUploadCommand) (any, error) {
	return g.remote.ResetFileUpload(ctx, access, command)
}

func (g *Gateway) CompleteFileUpload(ctx context.Context, access string, command CompleteFileUploadCommand) (any, error) {
	return g.remote.CompleteFileUpload(ctx, access, command)
}

func (g *Gateway) AuthorizeFileDownload(ctx context.Context, access string, command AuthorizeFileDownloadCommand) (any, error) {
	return g.remote.AuthorizeFileDownload(ctx, access, command)
}
