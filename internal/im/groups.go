package im

import (
	"context"
	"database/sql"
	"fmt"
	"time"
)

// CreateGroup handles group creation.
func (s *Service) CreateGroup(ctx context.Context, access string, in CreateGroupCommand) (any, error) {
	return s.withActor(ctx, access, sql.LevelReadCommitted, func(t *Tx, a Actor) any {
		require(bounded(in.Name, 1, 100), 400, "invalid_input", "group name required (max 100)")
		r := t.exec("INSERT INTO conversations(kind,name,owner_id) VALUES('group',?,?)", in.Name, a.UserID)
		cid, e := r.LastInsertId()
		must(e)
		t.exec("INSERT INTO members(conversation_id,user_id,role) VALUES(?,?,'owner')", cid, a.UserID)
		t.audit(a.UserID, "group.create", fmt.Sprint(cid))
		t.emit([]int64{a.UserID}, "conversation.changed", M{"conversation_id": cid})
		return M{"id": cid}
	})
}

// UpdateGroup executes group.update.
func (s *Service) UpdateGroup(ctx context.Context, access string, in UpdateGroupCommand) (any, error) {
	return s.withActor(ctx, access, sql.LevelReadCommitted, func(t *Tx, a Actor) any {
		_, m := t.groupConversation(in.ConversationID, a.UserID)

		audience := t.audience(in.ConversationID)

		require(m.CanManage(), 403, "forbidden", "manager required")
		require(bounded(in.Name, 1, 100) && bounded(in.Announcement, 0, 2000), 400, "invalid_input", "invalid group metadata")
		t.exec("UPDATE conversations SET name=?,announcement=? WHERE id=?", in.Name, in.Announcement, in.ConversationID)

		return t.finishGroupChange(a, audience, in.ConversationID, int64(0), "group.update")
	})
}

// DissolveGroup executes group.dissolve.
func (s *Service) DissolveGroup(ctx context.Context, access string, in DissolveGroupCommand) (any, error) {
	return s.withActor(ctx, access, sql.LevelReadCommitted, func(t *Tx, a Actor) any {
		_, m := t.groupConversation(in.ConversationID, a.UserID)

		audience := t.audience(in.ConversationID)

		require(m.Role == Owner, 403, "forbidden", "owner required")
		t.exec("UPDATE conversations SET dissolved=1 WHERE id=?", in.ConversationID)
		t.exec("UPDATE members SET active=0 WHERE conversation_id=?", in.ConversationID)

		return t.finishGroupChange(a, audience, in.ConversationID, int64(0), "group.dissolve")
	})
}

// ListGroupMembers executes group.members.
func (s *Service) ListGroupMembers(ctx context.Context, access string, in ListGroupMembersCommand) (any, error) {
	return s.withActor(ctx, access, sql.LevelRepeatableRead, func(t *Tx, a Actor) any {
		t.groupConversation(in.ConversationID, a.UserID)

		return t.rows("SELECT m.user_id,u.display_name,u.avatar_id,m.role,m.joined_seq,m.read_seq,m.muted_until FROM members m JOIN users u ON u.id=m.user_id WHERE m.conversation_id=? AND m.active=1 AND m.user_id>? ORDER BY m.user_id LIMIT ?", in.ConversationID, in.After, limit(in.Limit))
	})
}

// InviteGroupMember executes group.invite.
func (s *Service) InviteGroupMember(ctx context.Context, access string, in InviteGroupMemberCommand) (any, error) {
	return s.withActor(ctx, access, sql.LevelReadCommitted, func(t *Tx, a Actor) any {
		c, m := t.groupConversation(in.ConversationID, a.UserID)

		audience := t.audience(in.ConversationID)

		require(m.CanManage(), 403, "forbidden", "manager required")
		require(in.UserID > 0, 400, "invalid_input", "user_id required")
		require(t.count("SELECT COUNT(*) FROM users WHERE id=?", in.UserID) == 1, 404, "not_found", "user not found")

		require(t.friends(a.UserID, in.UserID) && !t.blocked(a.UserID, in.UserID), 403, "forbidden", "invite requires unblocked friendship")

		t.addGroupMember(c, in.UserID)
		audience = append(audience, in.UserID)

		return t.finishGroupChange(a, audience, in.ConversationID, in.UserID, "group.invite")
	})
}

// ApplyToGroup executes group.apply.
func (s *Service) ApplyToGroup(ctx context.Context, access string, in ApplyToGroupCommand) (any, error) {
	return s.withActor(ctx, access, sql.LevelReadCommitted, func(t *Tx, a Actor) any {
		c := t.one("SELECT * FROM conversations WHERE id=? AND kind='group' AND dissolved=0 FOR UPDATE", in.ConversationID)
		require(c != nil, 404, "not_found", "group not found")
		require(t.count("SELECT COUNT(*) FROM members WHERE conversation_id=? AND user_id=? AND active=1", in.ConversationID, a.UserID) == 0, 409, "already_member", "already a member")
		t.exec("INSERT INTO group_requests VALUES(?,?,'pending') ON DUPLICATE KEY UPDATE status='pending'", in.ConversationID, a.UserID)
		admins := t.rows("SELECT user_id FROM members WHERE conversation_id=? AND active=1 AND role IN ('owner','admin')", in.ConversationID)
		ids := []int64{a.UserID}
		for _, m := range admins {
			ids = append(ids, number(m["user_id"]))
		}
		t.emit(ids, "group.requested", M{"conversation_id": in.ConversationID, "user_id": a.UserID})
		return M{"requested": true}
	})
}

// ListGroupApplications executes group.requests.
func (s *Service) ListGroupApplications(ctx context.Context, access string, in ListGroupApplicationsCommand) (any, error) {
	return s.withActor(ctx, access, sql.LevelRepeatableRead, func(t *Tx, a Actor) any {
		_, m := t.groupConversation(in.ConversationID, a.UserID)

		require(m.CanManage(), 403, "forbidden", "manager required")
		return t.rows("SELECT user_id,status FROM group_requests WHERE conversation_id=? AND user_id>? ORDER BY user_id LIMIT ?", in.ConversationID, in.After, limit(in.Limit))
	})
}

// RespondGroupApplication executes group.approve.
func (s *Service) RespondGroupApplication(ctx context.Context, access string, in RespondGroupApplicationCommand) (any, error) {
	return s.withActor(ctx, access, sql.LevelReadCommitted, func(t *Tx, a Actor) any {
		c, m := t.groupConversation(in.ConversationID, a.UserID)

		audience := t.audience(in.ConversationID)

		require(m.CanManage(), 403, "forbidden", "manager required")
		require(in.UserID > 0, 400, "invalid_input", "user_id required")
		require(t.count("SELECT COUNT(*) FROM users WHERE id=?", in.UserID) == 1, 404, "not_found", "user not found")

		require(in.Decision == "accept" || in.Decision == "reject", 400, "invalid_input", "decision must be accept or reject")
		require(t.count("SELECT COUNT(*) FROM group_requests WHERE conversation_id=? AND user_id=? AND status='pending'", in.ConversationID, in.UserID) == 1, 404, "not_found", "pending application not found")
		t.exec("UPDATE group_requests SET status=? WHERE conversation_id=? AND user_id=?", in.Decision, in.ConversationID, in.UserID)
		if in.Decision == "reject" {
			t.audit(a.UserID, "group.approve", fmt.Sprintf("%d/%d", in.ConversationID, in.UserID))
			notify := []int64{in.UserID}
			for _, r := range t.rows("SELECT user_id FROM members WHERE conversation_id=? AND active=1 AND role IN ('owner','admin')", in.ConversationID) {
				notify = append(notify, number(r["user_id"]))
			}
			t.emit(notify, "group.application.changed", M{"conversation_id": in.ConversationID})
			return M{"rejected": true}
		}

		t.addGroupMember(c, in.UserID)
		audience = append(audience, in.UserID)

		return t.finishGroupChange(a, audience, in.ConversationID, in.UserID, "group.approve")
	})
}

// LeaveGroup executes group.leave.
func (s *Service) LeaveGroup(ctx context.Context, access string, in LeaveGroupCommand) (any, error) {
	return s.withActor(ctx, access, sql.LevelReadCommitted, func(t *Tx, a Actor) any {
		_, m := t.groupConversation(in.ConversationID, a.UserID)

		audience := t.audience(in.ConversationID)

		require(m.Role != Owner, 409, "owner_transfer_required", "transfer ownership or dissolve group first")
		t.exec("UPDATE members SET active=0 WHERE conversation_id=? AND user_id=?", in.ConversationID, a.UserID)

		return t.finishGroupChange(a, audience, in.ConversationID, int64(0), "group.leave")
	})
}

// RemoveGroupMember executes group.remove.
func (s *Service) RemoveGroupMember(ctx context.Context, access string, in RemoveGroupMemberCommand) (any, error) {
	return s.withActor(ctx, access, sql.LevelReadCommitted, func(t *Tx, a Actor) any {
		_, m := t.groupConversation(in.ConversationID, a.UserID)

		audience := t.audience(in.ConversationID)

		require(m.CanManage(), 403, "forbidden", "manager required")
		target := t.one("SELECT * FROM members WHERE conversation_id=? AND user_id=? AND active=1", in.ConversationID, in.UserID)
		require(target != nil, 404, "not_found", "member not found")
		require(in.UserID != a.UserID, 400, "invalid_input", "target must be another member")

		require(str(target["role"]) != "owner" && (m.Role == Owner || str(target["role"]) == "member"), 403, "forbidden", "cannot manage equal or higher role")

		t.exec("UPDATE members SET active=0 WHERE conversation_id=? AND user_id=?", in.ConversationID, in.UserID)

		return t.finishGroupChange(a, audience, in.ConversationID, in.UserID, "group.remove")
	})
}

// UpdateGroupRole executes group.role.
func (s *Service) UpdateGroupRole(ctx context.Context, access string, in UpdateGroupRoleCommand) (any, error) {
	return s.withActor(ctx, access, sql.LevelReadCommitted, func(t *Tx, a Actor) any {
		_, m := t.groupConversation(in.ConversationID, a.UserID)

		audience := t.audience(in.ConversationID)

		require(m.CanManage(), 403, "forbidden", "manager required")
		target := t.one("SELECT * FROM members WHERE conversation_id=? AND user_id=? AND active=1", in.ConversationID, in.UserID)
		require(target != nil, 404, "not_found", "member not found")
		require(in.UserID != a.UserID, 400, "invalid_input", "target must be another member")

		require(str(target["role"]) != "owner" && (m.Role == Owner || str(target["role"]) == "member"), 403, "forbidden", "cannot manage equal or higher role")

		require(m.Role == Owner && (in.Role == "admin" || in.Role == "member"), 403, "forbidden", "owner may assign admin or member")
		t.exec("UPDATE members SET role=? WHERE conversation_id=? AND user_id=?", in.Role, in.ConversationID, in.UserID)

		return t.finishGroupChange(a, audience, in.ConversationID, in.UserID, "group.role")
	})
}

// MuteGroupMember executes group.member_mute.
func (s *Service) MuteGroupMember(ctx context.Context, access string, in MuteGroupMemberCommand) (any, error) {
	return s.withActor(ctx, access, sql.LevelReadCommitted, func(t *Tx, a Actor) any {
		_, m := t.groupConversation(in.ConversationID, a.UserID)

		audience := t.audience(in.ConversationID)

		require(m.CanManage(), 403, "forbidden", "manager required")
		target := t.one("SELECT * FROM members WHERE conversation_id=? AND user_id=? AND active=1", in.ConversationID, in.UserID)
		require(target != nil, 404, "not_found", "member not found")
		require(in.UserID != a.UserID, 400, "invalid_input", "target must be another member")

		require(str(target["role"]) != "owner" && (m.Role == Owner || str(target["role"]) == "member"), 403, "forbidden", "cannot manage equal or higher role")

		require(in.Seconds >= 0 && in.Seconds <= 30*86400, 400, "invalid_input", "mute duration must be 0-2592000 seconds")
		t.exec("UPDATE members SET muted_until=? WHERE conversation_id=? AND user_id=?", time.Now().UTC().Add(time.Duration(in.Seconds)*time.Second), in.ConversationID, in.UserID)

		return t.finishGroupChange(a, audience, in.ConversationID, in.UserID, "group.member_mute")
	})
}

// MuteGroup executes group.mute.
func (s *Service) MuteGroup(ctx context.Context, access string, in MuteGroupCommand) (any, error) {
	return s.withActor(ctx, access, sql.LevelReadCommitted, func(t *Tx, a Actor) any {
		_, m := t.groupConversation(in.ConversationID, a.UserID)

		audience := t.audience(in.ConversationID)

		require(m.CanManage(), 403, "forbidden", "manager required")
		t.exec("UPDATE conversations SET muted=? WHERE id=?", in.Enabled, in.ConversationID)

		return t.finishGroupChange(a, audience, in.ConversationID, int64(0), "group.mute")
	})
}

// TransferGroup executes group.transfer.
func (s *Service) TransferGroup(ctx context.Context, access string, in TransferGroupCommand) (any, error) {
	return s.withActor(ctx, access, sql.LevelReadCommitted, func(t *Tx, a Actor) any {
		_, m := t.groupConversation(in.ConversationID, a.UserID)

		audience := t.audience(in.ConversationID)

		require(m.CanManage(), 403, "forbidden", "manager required")
		target := t.one("SELECT * FROM members WHERE conversation_id=? AND user_id=? AND active=1", in.ConversationID, in.UserID)
		require(target != nil, 404, "not_found", "member not found")
		require(in.UserID != a.UserID, 400, "invalid_input", "target must be another member")

		require(m.Role == Owner, 403, "forbidden", "owner required")
		t.exec("UPDATE members SET role='member' WHERE conversation_id=? AND user_id=?", in.ConversationID, a.UserID)
		t.exec("UPDATE members SET role='owner' WHERE conversation_id=? AND user_id=?", in.ConversationID, in.UserID)
		t.exec("UPDATE conversations SET owner_id=? WHERE id=?", in.UserID, in.ConversationID)

		return t.finishGroupChange(a, audience, in.ConversationID, in.UserID, "group.transfer")
	})
}

func (t *Tx) groupConversation(conversationID, userID int64) (Conversation, Membership) {
	c, m := t.conversation(conversationID, userID)
	require(c.Kind == Group, 400, "invalid_input", "group required")
	return c, m
}
func (t *Tx) addGroupMember(c Conversation, userID int64) {
	require(t.count("SELECT COUNT(*) FROM members WHERE conversation_id=? AND active=1", c.ID) < 500, 409, "group_full", "maximum 500 active members")
	require(t.count("SELECT COUNT(*) FROM members WHERE conversation_id=? AND user_id=? AND active=1", c.ID, userID) == 0, 409, "already_member", "already a member")
	t.exec(`INSERT INTO members(conversation_id,user_id,role,joined_seq,clear_seq,read_seq,delivered_seq) VALUES(?,?,'member',?,?,?,?) ON DUPLICATE KEY UPDATE active=1,role='member',joined_seq=VALUES(joined_seq),clear_seq=VALUES(clear_seq),read_seq=VALUES(read_seq),delivered_seq=VALUES(delivered_seq),muted_until=NULL,hidden=0`, c.ID, userID, c.Seq, c.Seq, c.Seq, c.Seq)
}
func (t *Tx) finishGroupChange(actor Actor, audience []int64, conversationID, userID int64, action string) M {
	t.audit(actor.UserID, action, fmt.Sprintf("%d/%d", conversationID, userID))
	t.emit(audience, "group.changed", M{"conversation_id": conversationID, "user_id": userID, "action": action})
	return M{"updated": true}
}
