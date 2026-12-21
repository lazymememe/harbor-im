package im

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
)

type accountOperations interface {
	Register(context.Context, RegisterCommand) (any, error)
	Login(context.Context, LoginCommand) (any, error)
	RefreshToken(context.Context, RefreshTokenCommand) (any, error)
	Logout(context.Context, string, LogoutCommand) (any, error)
	GetProfile(context.Context, string, GetProfileCommand) (any, error)
	UpdateProfile(context.Context, string, UpdateProfileCommand) (any, error)
	SearchUsers(context.Context, string, SearchUsersCommand) (any, error)
	ListDevices(context.Context, string, ListDevicesCommand) (any, error)
	RevokeDevice(context.Context, string, RevokeDeviceCommand) (any, error)
	UpdatePushToken(context.Context, string, UpdatePushTokenCommand) (any, error)
}

type relationshipOperations interface {
	ListFriends(context.Context, string, ListFriendsCommand) (any, error)
	ListFriendRequests(context.Context, string, ListFriendRequestsCommand) (any, error)
	RequestFriend(context.Context, string, RequestFriendCommand) (any, error)
	RespondFriendRequest(context.Context, string, RespondFriendRequestCommand) (any, error)
	DeleteFriend(context.Context, string, DeleteFriendCommand) (any, error)
	UpdateFriendRemark(context.Context, string, UpdateFriendRemarkCommand) (any, error)
	ListBlocks(context.Context, string, ListBlocksCommand) (any, error)
	SetBlock(context.Context, string, SetBlockCommand) (any, error)
	GetPresence(context.Context, string, GetPresenceCommand) (any, error)
}

type conversationsOperations interface {
	CreateDirectConversation(context.Context, string, CreateDirectConversationCommand) (any, error)
	ListConversations(context.Context, string, ListConversationsCommand) (any, error)
	GetConversation(context.Context, string, GetConversationCommand) (any, error)
	UpdateConversationSettings(context.Context, string, UpdateConversationSettingsCommand) (any, error)
	ClearConversation(context.Context, string, ClearConversationCommand) (any, error)
}

type groupsOperations interface {
	CreateGroup(context.Context, string, CreateGroupCommand) (any, error)
	UpdateGroup(context.Context, string, UpdateGroupCommand) (any, error)
	DissolveGroup(context.Context, string, DissolveGroupCommand) (any, error)
	ListGroupMembers(context.Context, string, ListGroupMembersCommand) (any, error)
	InviteGroupMember(context.Context, string, InviteGroupMemberCommand) (any, error)
	ApplyToGroup(context.Context, string, ApplyToGroupCommand) (any, error)
	ListGroupApplications(context.Context, string, ListGroupApplicationsCommand) (any, error)
	RespondGroupApplication(context.Context, string, RespondGroupApplicationCommand) (any, error)
	LeaveGroup(context.Context, string, LeaveGroupCommand) (any, error)
	RemoveGroupMember(context.Context, string, RemoveGroupMemberCommand) (any, error)
	UpdateGroupRole(context.Context, string, UpdateGroupRoleCommand) (any, error)
	MuteGroupMember(context.Context, string, MuteGroupMemberCommand) (any, error)
	MuteGroup(context.Context, string, MuteGroupCommand) (any, error)
	TransferGroup(context.Context, string, TransferGroupCommand) (any, error)
}

type messagesOperations interface {
	SendMessage(context.Context, string, SendMessageCommand) (any, error)
	ListMessages(context.Context, string, ListMessagesCommand) (any, error)
	SearchMessages(context.Context, string, SearchMessagesCommand) (any, error)
	GetMessage(context.Context, string, GetMessageCommand) (any, error)
	DeleteMessage(context.Context, string, DeleteMessageCommand) (any, error)
	RecallMessage(context.Context, string, RecallMessageCommand) (any, error)
	MarkRead(context.Context, string, MarkReadCommand) (any, error)
	MarkDelivered(context.Context, string, MarkDeliveredCommand) (any, error)
	ListReceipts(context.Context, string, ListReceiptsCommand) (any, error)
}

type syncOperations interface {
	SyncEvents(context.Context, string, SyncEventsCommand) (any, error)
	SyncSnapshot(context.Context, string, SyncSnapshotCommand) (any, error)
}

type filesOperations interface {
	InitiateFile(context.Context, string, InitiateFileCommand) (any, error)
	GetFileMetadata(context.Context, string, GetFileMetadataCommand) (any, error)
	ClaimFileUpload(context.Context, string, ClaimFileUploadCommand) (any, error)
	ResetFileUpload(context.Context, string, ResetFileUploadCommand) (any, error)
	CompleteFileUpload(context.Context, string, CompleteFileUploadCommand) (any, error)
	AuthorizeFileDownload(context.Context, string, AuthorizeFileDownloadCommand) (any, error)
}

type notificationOperations interface {
	ListNotifications(context.Context, string, ListNotificationsCommand) (any, error)
}

// operationTarget is used only at JSON protocol boundaries.
type operationTarget interface {
	accountOperations
	relationshipOperations
	conversationsOperations
	groupsOperations
	messagesOperations
	syncOperations
	filesOperations
	notificationOperations
}

var errInvalidCommand = errors.New("invalid command")

// decodeCommand validates the specific contract before invoking any business method.
func decodeCommand[T any](data json.RawMessage) (T, error) {
	var command T
	if len(data) > maxJSONBody {
		return command, errInvalidCommand
	}
	data = bytes.TrimSpace(data)
	if len(data) == 0 {
		data = []byte("{}")
	}
	if len(data) > maxJSONBody || data[0] != '{' {
		return command, errInvalidCommand
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&command); err != nil {
		return command, errInvalidCommand
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return command, errInvalidCommand
	}
	return command, nil
}
func decodeAndCall[T any](data json.RawMessage, call func(T) (any, error)) (any, error) {
	command, err := decodeCommand[T](data)
	if err != nil {
		return nil, err
	}
	return call(command)
}

// dispatchOperation translates a wire operation into an operation-specific command.
// HTTP handlers and business implementations call named methods directly.
func dispatchOperation(ctx context.Context, target operationTarget, access, op string, data json.RawMessage) (any, error) {
	switch op {

	case "auth.register":
		return decodeAndCall(data, func(command RegisterCommand) (any, error) { return target.Register(ctx, command) })

	case "auth.login":
		return decodeAndCall(data, func(command LoginCommand) (any, error) { return target.Login(ctx, command) })

	case "auth.refresh":
		return decodeAndCall(data, func(command RefreshTokenCommand) (any, error) { return target.RefreshToken(ctx, command) })

	case "auth.logout":
		return decodeAndCall(data, func(command LogoutCommand) (any, error) { return target.Logout(ctx, access, command) })

	case "user.me":
		return decodeAndCall(data, func(command GetProfileCommand) (any, error) { return target.GetProfile(ctx, access, command) })

	case "user.update":
		return decodeAndCall(data, func(command UpdateProfileCommand) (any, error) { return target.UpdateProfile(ctx, access, command) })

	case "user.search":
		return decodeAndCall(data, func(command SearchUsersCommand) (any, error) { return target.SearchUsers(ctx, access, command) })

	case "device.list":
		return decodeAndCall(data, func(command ListDevicesCommand) (any, error) { return target.ListDevices(ctx, access, command) })

	case "device.revoke":
		return decodeAndCall(data, func(command RevokeDeviceCommand) (any, error) { return target.RevokeDevice(ctx, access, command) })

	case "device.push":
		return decodeAndCall(data, func(command UpdatePushTokenCommand) (any, error) { return target.UpdatePushToken(ctx, access, command) })

	case "friend.list":
		return decodeAndCall(data, func(command ListFriendsCommand) (any, error) { return target.ListFriends(ctx, access, command) })

	case "friend.requests":
		return decodeAndCall(data, func(command ListFriendRequestsCommand) (any, error) {
			return target.ListFriendRequests(ctx, access, command)
		})

	case "friend.request":
		return decodeAndCall(data, func(command RequestFriendCommand) (any, error) { return target.RequestFriend(ctx, access, command) })

	case "friend.respond":
		return decodeAndCall(data, func(command RespondFriendRequestCommand) (any, error) {
			return target.RespondFriendRequest(ctx, access, command)
		})

	case "friend.delete":
		return decodeAndCall(data, func(command DeleteFriendCommand) (any, error) { return target.DeleteFriend(ctx, access, command) })

	case "friend.remark":
		return decodeAndCall(data, func(command UpdateFriendRemarkCommand) (any, error) {
			return target.UpdateFriendRemark(ctx, access, command)
		})

	case "block.list":
		return decodeAndCall(data, func(command ListBlocksCommand) (any, error) { return target.ListBlocks(ctx, access, command) })

	case "block.set":
		return decodeAndCall(data, func(command SetBlockCommand) (any, error) { return target.SetBlock(ctx, access, command) })

	case "presence.get":
		return decodeAndCall(data, func(command GetPresenceCommand) (any, error) { return target.GetPresence(ctx, access, command) })

	case "conversation.direct":
		return decodeAndCall(data, func(command CreateDirectConversationCommand) (any, error) {
			return target.CreateDirectConversation(ctx, access, command)
		})

	case "conversation.list":
		return decodeAndCall(data, func(command ListConversationsCommand) (any, error) {
			return target.ListConversations(ctx, access, command)
		})

	case "conversation.get":
		return decodeAndCall(data, func(command GetConversationCommand) (any, error) { return target.GetConversation(ctx, access, command) })

	case "conversation.settings":
		return decodeAndCall(data, func(command UpdateConversationSettingsCommand) (any, error) {
			return target.UpdateConversationSettings(ctx, access, command)
		})

	case "conversation.clear":
		return decodeAndCall(data, func(command ClearConversationCommand) (any, error) {
			return target.ClearConversation(ctx, access, command)
		})

	case "group.create":
		return decodeAndCall(data, func(command CreateGroupCommand) (any, error) { return target.CreateGroup(ctx, access, command) })

	case "group.update":
		return decodeAndCall(data, func(command UpdateGroupCommand) (any, error) { return target.UpdateGroup(ctx, access, command) })

	case "group.dissolve":
		return decodeAndCall(data, func(command DissolveGroupCommand) (any, error) { return target.DissolveGroup(ctx, access, command) })

	case "group.members":
		return decodeAndCall(data, func(command ListGroupMembersCommand) (any, error) {
			return target.ListGroupMembers(ctx, access, command)
		})

	case "group.invite":
		return decodeAndCall(data, func(command InviteGroupMemberCommand) (any, error) {
			return target.InviteGroupMember(ctx, access, command)
		})

	case "group.apply":
		return decodeAndCall(data, func(command ApplyToGroupCommand) (any, error) { return target.ApplyToGroup(ctx, access, command) })

	case "group.requests":
		return decodeAndCall(data, func(command ListGroupApplicationsCommand) (any, error) {
			return target.ListGroupApplications(ctx, access, command)
		})

	case "group.approve":
		return decodeAndCall(data, func(command RespondGroupApplicationCommand) (any, error) {
			return target.RespondGroupApplication(ctx, access, command)
		})

	case "group.leave":
		return decodeAndCall(data, func(command LeaveGroupCommand) (any, error) { return target.LeaveGroup(ctx, access, command) })

	case "group.remove":
		return decodeAndCall(data, func(command RemoveGroupMemberCommand) (any, error) {
			return target.RemoveGroupMember(ctx, access, command)
		})

	case "group.role":
		return decodeAndCall(data, func(command UpdateGroupRoleCommand) (any, error) { return target.UpdateGroupRole(ctx, access, command) })

	case "group.member_mute":
		return decodeAndCall(data, func(command MuteGroupMemberCommand) (any, error) { return target.MuteGroupMember(ctx, access, command) })

	case "group.mute":
		return decodeAndCall(data, func(command MuteGroupCommand) (any, error) { return target.MuteGroup(ctx, access, command) })

	case "group.transfer":
		return decodeAndCall(data, func(command TransferGroupCommand) (any, error) { return target.TransferGroup(ctx, access, command) })

	case "message.send":
		return decodeAndCall(data, func(command SendMessageCommand) (any, error) { return target.SendMessage(ctx, access, command) })

	case "message.history":
		return decodeAndCall(data, func(command ListMessagesCommand) (any, error) { return target.ListMessages(ctx, access, command) })

	case "message.search":
		return decodeAndCall(data, func(command SearchMessagesCommand) (any, error) { return target.SearchMessages(ctx, access, command) })

	case "message.get":
		return decodeAndCall(data, func(command GetMessageCommand) (any, error) { return target.GetMessage(ctx, access, command) })

	case "message.delete":
		return decodeAndCall(data, func(command DeleteMessageCommand) (any, error) { return target.DeleteMessage(ctx, access, command) })

	case "message.recall":
		return decodeAndCall(data, func(command RecallMessageCommand) (any, error) { return target.RecallMessage(ctx, access, command) })

	case "receipt.read":
		return decodeAndCall(data, func(command MarkReadCommand) (any, error) { return target.MarkRead(ctx, access, command) })

	case "receipt.delivered":
		return decodeAndCall(data, func(command MarkDeliveredCommand) (any, error) { return target.MarkDelivered(ctx, access, command) })

	case "receipt.list":
		return decodeAndCall(data, func(command ListReceiptsCommand) (any, error) { return target.ListReceipts(ctx, access, command) })

	case "sync.events":
		return decodeAndCall(data, func(command SyncEventsCommand) (any, error) { return target.SyncEvents(ctx, access, command) })

	case "sync.snapshot":
		return decodeAndCall(data, func(command SyncSnapshotCommand) (any, error) { return target.SyncSnapshot(ctx, access, command) })

	case "file.initiate":
		return decodeAndCall(data, func(command InitiateFileCommand) (any, error) { return target.InitiateFile(ctx, access, command) })

	case "file.metadata":
		return decodeAndCall(data, func(command GetFileMetadataCommand) (any, error) { return target.GetFileMetadata(ctx, access, command) })

	case "notification.list":
		return decodeAndCall(data, func(command ListNotificationsCommand) (any, error) {
			return target.ListNotifications(ctx, access, command)
		})

	case "file.claim":
		return decodeAndCall(data, func(command ClaimFileUploadCommand) (any, error) { return target.ClaimFileUpload(ctx, access, command) })

	case "file.reset":
		return decodeAndCall(data, func(command ResetFileUploadCommand) (any, error) { return target.ResetFileUpload(ctx, access, command) })

	case "file.complete":
		return decodeAndCall(data, func(command CompleteFileUploadCommand) (any, error) {
			return target.CompleteFileUpload(ctx, access, command)
		})

	case "file.download":
		return decodeAndCall(data, func(command AuthorizeFileDownloadCommand) (any, error) {
			return target.AuthorizeFileDownload(ctx, access, command)
		})

	default:
		return nil, &Fault{Status: 404, Code: "not_found", Message: "unknown operation"}
	}
}
