package im

import (
	"context"
	"database/sql"
	"fmt"
	"time"
)

func (t *Tx) lockPair(a, b int64) {
	require(a > 0 && b > 0 && a != b, 400, "invalid_input", "two different users required")
	lock := " FOR UPDATE"
	if t.readOnly {
		lock = ""
	}
	rows := t.rows("SELECT id FROM users WHERE id IN (?,?) ORDER BY id"+lock, min(a, b), max(a, b))
	require(len(rows) == 2, 404, "not_found", "user not found")
}
func (t *Tx) blocked(a, b int64) bool {
	return t.count("SELECT COUNT(*) FROM blocks WHERE (user_id=? AND peer_id=?) OR (user_id=? AND peer_id=?)", a, b, b, a) > 0
}

func (t *Tx) friends(a, b int64) bool {
	return t.count("SELECT COUNT(*) FROM friendships WHERE user_id=? AND peer_id=?", a, b) == 1
}

// ListFriends executes friend.list.
func (s *Service) ListFriends(ctx context.Context, access string, in ListFriendsCommand) (any, error) {
	return s.withActor(ctx, access, sql.LevelRepeatableRead, func(t *Tx, a Actor) any {
		u := a.UserID

		return t.rows("SELECT f.peer_id,f.remark,u.username,u.display_name,u.avatar_id FROM friendships f JOIN users u ON u.id=f.peer_id WHERE f.user_id=? AND f.peer_id>? ORDER BY f.peer_id LIMIT ?", u, in.After, limit(in.Limit))
	})
}

// ListFriendRequests executes friend.requests.
func (s *Service) ListFriendRequests(ctx context.Context, access string, in ListFriendRequestsCommand) (any, error) {
	return s.withActor(ctx, access, sql.LevelRepeatableRead, func(t *Tx, a Actor) any {
		query := "SELECT sender_id,recipient_id,status,created_at FROM friend_requests WHERE recipient_id=?"
		args := []any{a.UserID}
		if in.BeforeCreatedAt != "" || in.BeforeSenderID != 0 {
			before, err := time.Parse(time.RFC3339Nano, in.BeforeCreatedAt)
			require(err == nil && in.BeforeSenderID > 0, 400, "invalid_cursor", "before_created_at and before_sender_id are required together")
			before = before.UTC()
			require(before.Year() >= 1000 && before.Year() <= 9999 && before.Nanosecond()%1000 == 0,
				400, "invalid_cursor", "before_created_at must be a database timestamp with at most microsecond precision")
			query += " AND (created_at<? OR (created_at=? AND sender_id<?))"
			args = append(args, before, before, in.BeforeSenderID)
		}
		query += " ORDER BY created_at DESC,sender_id DESC LIMIT ?"
		return t.rows(query, append(args, limit(in.Limit))...)
	})
}

// RequestFriend executes friend.request.
func (s *Service) RequestFriend(ctx context.Context, access string, in RequestFriendCommand) (any, error) {
	return s.withActor(ctx, access, sql.LevelReadCommitted, func(t *Tx, a Actor) any {
		u, v := a.UserID, in.UserID

		t.lockPair(u, v)

		require(!t.blocked(u, v), 403, "blocked", "request unavailable")
		require(!t.friends(u, v), 409, "already_friends", "already friends")
		t.exec("INSERT INTO friend_requests(sender_id,recipient_id,status) VALUES(?,?,'pending') ON DUPLICATE KEY UPDATE status='pending',created_at=UTC_TIMESTAMP(6)", u, v)
		t.emit([]int64{u, v}, "friend.requested", M{"user_id": u, "peer_id": v})

		return M{"updated": true}
	})
}

// RespondFriendRequest executes friend.respond.
func (s *Service) RespondFriendRequest(ctx context.Context, access string, in RespondFriendRequestCommand) (any, error) {
	return s.withActor(ctx, access, sql.LevelReadCommitted, func(t *Tx, a Actor) any {
		u, v := a.UserID, in.UserID

		t.lockPair(u, v)

		require(in.Decision == "accept" || in.Decision == "reject", 400, "invalid_input", "decision must be accept or reject")
		r := t.one("SELECT status FROM friend_requests WHERE sender_id=? AND recipient_id=? FOR UPDATE", v, u)
		require(r != nil && str(r["status"]) == "pending", 404, "not_found", "pending request not found")
		if in.Decision == "accept" {
			require(!t.blocked(u, v), 403, "blocked", "request unavailable")
			t.exec("INSERT IGNORE INTO friendships(user_id,peer_id) VALUES(?,?),(?,?)", u, v, v, u)
		}
		t.exec("UPDATE friend_requests SET status=? WHERE sender_id=? AND recipient_id=?", in.Decision, v, u)
		t.emit([]int64{u, v}, "friend.changed", M{"user_id": u, "peer_id": v})

		return M{"updated": true}
	})
}

// DeleteFriend executes friend.delete.
func (s *Service) DeleteFriend(ctx context.Context, access string, in DeleteFriendCommand) (any, error) {
	return s.withActor(ctx, access, sql.LevelReadCommitted, func(t *Tx, a Actor) any {
		u, v := a.UserID, in.UserID

		t.lockPair(u, v)

		t.exec("DELETE FROM friendships WHERE (user_id=? AND peer_id=?) OR (user_id=? AND peer_id=?)", u, v, v, u)
		t.emit([]int64{u, v}, "friend.changed", M{"user_id": u, "peer_id": v})

		return M{"updated": true}
	})
}

// UpdateFriendRemark executes friend.remark.
func (s *Service) UpdateFriendRemark(ctx context.Context, access string, in UpdateFriendRemarkCommand) (any, error) {
	return s.withActor(ctx, access, sql.LevelReadCommitted, func(t *Tx, a Actor) any {
		u, v := a.UserID, in.UserID

		t.lockPair(u, v)

		require(bounded(in.Remark, 0, 80), 400, "invalid_input", "remark too long")
		require(t.friends(u, v), 404, "not_found", "friend not found")
		t.exec("UPDATE friendships SET remark=? WHERE user_id=? AND peer_id=?", in.Remark, u, v)
		t.emit([]int64{u}, "friend.changed", M{"peer_id": v})

		return M{"updated": true}
	})
}

// ListBlocks executes block.list.
func (s *Service) ListBlocks(ctx context.Context, access string, in ListBlocksCommand) (any, error) {
	return s.withActor(ctx, access, sql.LevelRepeatableRead, func(t *Tx, a Actor) any {
		u := a.UserID

		return t.rows("SELECT peer_id FROM blocks WHERE user_id=? AND peer_id>? ORDER BY peer_id LIMIT ?", u, in.After, limit(in.Limit))
	})
}

// SetBlock executes block.set.
func (s *Service) SetBlock(ctx context.Context, access string, in SetBlockCommand) (any, error) {
	return s.withActor(ctx, access, sql.LevelReadCommitted, func(t *Tx, a Actor) any {
		u, v := a.UserID, in.UserID

		t.lockPair(u, v)

		if in.Enabled {
			t.exec("INSERT IGNORE INTO blocks VALUES(?,?)", u, v)
		} else {
			t.exec("DELETE FROM blocks WHERE user_id=? AND peer_id=?", u, v)
		}
		t.emit([]int64{u}, "block.changed", M{"peer_id": v})

		return M{"updated": true}
	})
}

// GetPresence executes presence.get.
func (s *Service) GetPresence(ctx context.Context, access string, in GetPresenceCommand) (any, error) {
	return s.withActor(ctx, access, sql.LevelRepeatableRead, func(t *Tx, a Actor) any {
		u, v := a.UserID, in.UserID

		t.lockPair(u, v)

		require(t.friends(u, v) && !t.blocked(u, v), 403, "forbidden", "presence visible to unblocked friends only")
		n, e := s.Redis.ZCount(t.ctx, s.key(fmt.Sprintf("im:online:%d", v)), fmt.Sprint(time.Now().Unix()), "+inf").Result()
		must(e)
		return M{"user_id": v, "online": n > 0, "approximate": true}
	})
}
