package im

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"

	pb "harbor-im/api/rpc"
)

// callRemote marshals one statically typed command onto the existing generic RPC.
// The operation name is fixed by each named method; callers never supply it.
func callRemote[T any](ctx context.Context, r *remoteBusiness, access, op string, command T) (any, error) {
	payload, err := json.Marshal(command)
	if err != nil {
		return nil, err
	}
	out, err := r.client.Execute(ctx, &pb.ExecuteRequest{AccessToken: access, Operation: op, InputJson: payload})
	if err != nil {
		return nil, rpcTransportError(err)
	}
	if err = fromRPCFault(out.Fault); err != nil {
		return nil, err
	}
	var value any
	decoder := json.NewDecoder(bytes.NewReader(out.ResultJson))
	decoder.UseNumber()
	if err = decoder.Decode(&value); err != nil {
		return nil, errors.New("invalid backend response")
	}
	return restoreRPCValue(value), nil
}

func (r *remoteBusiness) Register(ctx context.Context, command RegisterCommand) (any, error) {
	return callRemote(ctx, r, "", "auth.register", command)
}

func (r *remoteBusiness) Login(ctx context.Context, command LoginCommand) (any, error) {
	return callRemote(ctx, r, "", "auth.login", command)
}

func (r *remoteBusiness) RefreshToken(ctx context.Context, command RefreshTokenCommand) (any, error) {
	return callRemote(ctx, r, "", "auth.refresh", command)
}

func (r *remoteBusiness) Logout(ctx context.Context, access string, command LogoutCommand) (any, error) {
	return callRemote(ctx, r, access, "auth.logout", command)
}

func (r *remoteBusiness) GetProfile(ctx context.Context, access string, command GetProfileCommand) (any, error) {
	return callRemote(ctx, r, access, "user.me", command)
}

func (r *remoteBusiness) UpdateProfile(ctx context.Context, access string, command UpdateProfileCommand) (any, error) {
	return callRemote(ctx, r, access, "user.update", command)
}

func (r *remoteBusiness) SearchUsers(ctx context.Context, access string, command SearchUsersCommand) (any, error) {
	return callRemote(ctx, r, access, "user.search", command)
}

func (r *remoteBusiness) ListDevices(ctx context.Context, access string, command ListDevicesCommand) (any, error) {
	return callRemote(ctx, r, access, "device.list", command)
}

func (r *remoteBusiness) RevokeDevice(ctx context.Context, access string, command RevokeDeviceCommand) (any, error) {
	return callRemote(ctx, r, access, "device.revoke", command)
}

func (r *remoteBusiness) UpdatePushToken(ctx context.Context, access string, command UpdatePushTokenCommand) (any, error) {
	return callRemote(ctx, r, access, "device.push", command)
}

func (r *remoteBusiness) ListFriends(ctx context.Context, access string, command ListFriendsCommand) (any, error) {
	return callRemote(ctx, r, access, "friend.list", command)
}

func (r *remoteBusiness) ListFriendRequests(ctx context.Context, access string, command ListFriendRequestsCommand) (any, error) {
	return callRemote(ctx, r, access, "friend.requests", command)
}

func (r *remoteBusiness) RequestFriend(ctx context.Context, access string, command RequestFriendCommand) (any, error) {
	return callRemote(ctx, r, access, "friend.request", command)
}

func (r *remoteBusiness) RespondFriendRequest(ctx context.Context, access string, command RespondFriendRequestCommand) (any, error) {
	return callRemote(ctx, r, access, "friend.respond", command)
}

func (r *remoteBusiness) DeleteFriend(ctx context.Context, access string, command DeleteFriendCommand) (any, error) {
	return callRemote(ctx, r, access, "friend.delete", command)
}

func (r *remoteBusiness) UpdateFriendRemark(ctx context.Context, access string, command UpdateFriendRemarkCommand) (any, error) {
	return callRemote(ctx, r, access, "friend.remark", command)
}

func (r *remoteBusiness) ListBlocks(ctx context.Context, access string, command ListBlocksCommand) (any, error) {
	return callRemote(ctx, r, access, "block.list", command)
}

func (r *remoteBusiness) SetBlock(ctx context.Context, access string, command SetBlockCommand) (any, error) {
	return callRemote(ctx, r, access, "block.set", command)
}

func (r *remoteBusiness) GetPresence(ctx context.Context, access string, command GetPresenceCommand) (any, error) {
	return callRemote(ctx, r, access, "presence.get", command)
}

func (r *remoteBusiness) CreateDirectConversation(ctx context.Context, access string, command CreateDirectConversationCommand) (any, error) {
	return callRemote(ctx, r, access, "conversation.direct", command)
}

func (r *remoteBusiness) ListConversations(ctx context.Context, access string, command ListConversationsCommand) (any, error) {
	return callRemote(ctx, r, access, "conversation.list", command)
}

func (r *remoteBusiness) GetConversation(ctx context.Context, access string, command GetConversationCommand) (any, error) {
	return callRemote(ctx, r, access, "conversation.get", command)
}

func (r *remoteBusiness) UpdateConversationSettings(ctx context.Context, access string, command UpdateConversationSettingsCommand) (any, error) {
	return callRemote(ctx, r, access, "conversation.settings", command)
}

func (r *remoteBusiness) ClearConversation(ctx context.Context, access string, command ClearConversationCommand) (any, error) {
	return callRemote(ctx, r, access, "conversation.clear", command)
}

func (r *remoteBusiness) CreateGroup(ctx context.Context, access string, command CreateGroupCommand) (any, error) {
	return callRemote(ctx, r, access, "group.create", command)
}

func (r *remoteBusiness) UpdateGroup(ctx context.Context, access string, command UpdateGroupCommand) (any, error) {
	return callRemote(ctx, r, access, "group.update", command)
}

func (r *remoteBusiness) DissolveGroup(ctx context.Context, access string, command DissolveGroupCommand) (any, error) {
	return callRemote(ctx, r, access, "group.dissolve", command)
}

func (r *remoteBusiness) ListGroupMembers(ctx context.Context, access string, command ListGroupMembersCommand) (any, error) {
	return callRemote(ctx, r, access, "group.members", command)
}

func (r *remoteBusiness) InviteGroupMember(ctx context.Context, access string, command InviteGroupMemberCommand) (any, error) {
	return callRemote(ctx, r, access, "group.invite", command)
}

func (r *remoteBusiness) ApplyToGroup(ctx context.Context, access string, command ApplyToGroupCommand) (any, error) {
	return callRemote(ctx, r, access, "group.apply", command)
}

func (r *remoteBusiness) ListGroupApplications(ctx context.Context, access string, command ListGroupApplicationsCommand) (any, error) {
	return callRemote(ctx, r, access, "group.requests", command)
}

func (r *remoteBusiness) RespondGroupApplication(ctx context.Context, access string, command RespondGroupApplicationCommand) (any, error) {
	return callRemote(ctx, r, access, "group.approve", command)
}

func (r *remoteBusiness) LeaveGroup(ctx context.Context, access string, command LeaveGroupCommand) (any, error) {
	return callRemote(ctx, r, access, "group.leave", command)
}

func (r *remoteBusiness) RemoveGroupMember(ctx context.Context, access string, command RemoveGroupMemberCommand) (any, error) {
	return callRemote(ctx, r, access, "group.remove", command)
}

func (r *remoteBusiness) UpdateGroupRole(ctx context.Context, access string, command UpdateGroupRoleCommand) (any, error) {
	return callRemote(ctx, r, access, "group.role", command)
}

func (r *remoteBusiness) MuteGroupMember(ctx context.Context, access string, command MuteGroupMemberCommand) (any, error) {
	return callRemote(ctx, r, access, "group.member_mute", command)
}

func (r *remoteBusiness) MuteGroup(ctx context.Context, access string, command MuteGroupCommand) (any, error) {
	return callRemote(ctx, r, access, "group.mute", command)
}

func (r *remoteBusiness) TransferGroup(ctx context.Context, access string, command TransferGroupCommand) (any, error) {
	return callRemote(ctx, r, access, "group.transfer", command)
}

func (r *remoteBusiness) ListMessages(ctx context.Context, access string, command ListMessagesCommand) (any, error) {
	return callRemote(ctx, r, access, "message.history", command)
}

func (r *remoteBusiness) SearchMessages(ctx context.Context, access string, command SearchMessagesCommand) (any, error) {
	return callRemote(ctx, r, access, "message.search", command)
}

func (r *remoteBusiness) GetMessage(ctx context.Context, access string, command GetMessageCommand) (any, error) {
	return callRemote(ctx, r, access, "message.get", command)
}

func (r *remoteBusiness) DeleteMessage(ctx context.Context, access string, command DeleteMessageCommand) (any, error) {
	return callRemote(ctx, r, access, "message.delete", command)
}

func (r *remoteBusiness) RecallMessage(ctx context.Context, access string, command RecallMessageCommand) (any, error) {
	return callRemote(ctx, r, access, "message.recall", command)
}

func (r *remoteBusiness) MarkRead(ctx context.Context, access string, command MarkReadCommand) (any, error) {
	return callRemote(ctx, r, access, "receipt.read", command)
}

func (r *remoteBusiness) MarkDelivered(ctx context.Context, access string, command MarkDeliveredCommand) (any, error) {
	return callRemote(ctx, r, access, "receipt.delivered", command)
}

func (r *remoteBusiness) ListReceipts(ctx context.Context, access string, command ListReceiptsCommand) (any, error) {
	return callRemote(ctx, r, access, "receipt.list", command)
}

func (r *remoteBusiness) SyncSnapshot(ctx context.Context, access string, command SyncSnapshotCommand) (any, error) {
	return callRemote(ctx, r, access, "sync.snapshot", command)
}

func (r *remoteBusiness) InitiateFile(ctx context.Context, access string, command InitiateFileCommand) (any, error) {
	return callRemote(ctx, r, access, "file.initiate", command)
}

func (r *remoteBusiness) GetFileMetadata(ctx context.Context, access string, command GetFileMetadataCommand) (any, error) {
	return callRemote(ctx, r, access, "file.metadata", command)
}

func (r *remoteBusiness) ListNotifications(ctx context.Context, access string, command ListNotificationsCommand) (any, error) {
	return callRemote(ctx, r, access, "notification.list", command)
}

func (r *remoteBusiness) ClaimFileUpload(ctx context.Context, access string, command ClaimFileUploadCommand) (any, error) {
	return callRemote(ctx, r, access, "file.claim", command)
}

func (r *remoteBusiness) ResetFileUpload(ctx context.Context, access string, command ResetFileUploadCommand) (any, error) {
	return callRemote(ctx, r, access, "file.reset", command)
}

func (r *remoteBusiness) CompleteFileUpload(ctx context.Context, access string, command CompleteFileUploadCommand) (any, error) {
	return callRemote(ctx, r, access, "file.complete", command)
}

func (r *remoteBusiness) AuthorizeFileDownload(ctx context.Context, access string, command AuthorizeFileDownloadCommand) (any, error) {
	return callRemote(ctx, r, access, "file.download", command)
}
