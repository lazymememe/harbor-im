package im

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
)

// Empty polls dominate idle WebSocket traffic. One statement validates both
// the live session and user cursor in the same MySQL read view. No cached
// identity is trusted, and pending events still use the normal snapshot path.
func (s *Service) idleSync(ctx context.Context, access string, after int64) (M, bool, error) {
	var high, low int64
	var err error
	if s.syncLookups != nil {
		high, low, err = s.syncLookups.lookup(ctx, access)
	} else {
		err = s.DB.QueryRowContext(ctx, `SELECT u.event_seq,u.event_floor FROM sessions a JOIN users u ON u.id=a.user_id WHERE a.access_hash=? AND a.revoked=0 AND a.access_expires>UTC_TIMESTAMP(6)`, digest(access)).Scan(&high, &low)
	}
	if errors.Is(err, sql.ErrNoRows) {
		return nil, true, &Fault{Status: 401, Code: "unauthorized", Message: "session expired or revoked"}
	}
	if err != nil {
		return nil, true, err
	}
	if after < low || after > high {
		return nil, true, &Fault{Status: 410, Code: "cursor_expired", Message: "discard cached state and recover using GET /v1/sync/snapshot"}
	}
	if after != high {
		return nil, false, nil
	}
	return M{"events": []M{}, "next_cursor": after, "high_watermark": high, "has_more": false}, true, nil
}

// SyncEvents executes sync.events.
func (s *Service) SyncEvents(ctx context.Context, access string, in SyncEventsCommand) (any, error) {
	if len(access) != 64 {
		return nil, &Fault{Status: 401, Code: "unauthorized", Message: "valid bearer token required"}
	}
	if !in.preferPage {
		if result, handled, err := s.idleSync(ctx, access, in.After); handled || err != nil {
			return result, err
		}
	}
	// Recheck the live session, both cursor bounds and the page in one read
	// view. A session can be revoked or cleanup can advance the floor between
	// idleSync and this query. The outer join preserves an authorized empty page.
	raw, err := s.DB.QueryContext(ctx, `SELECT u.event_seq,u.event_floor,e.seq,e.kind,e.data,e.created_at
		FROM sessions a JOIN users u ON u.id=a.user_id
		LEFT JOIN events e ON e.user_id=u.id AND e.seq>? AND e.seq<=u.event_seq AND ?>=u.event_floor
		WHERE a.access_hash=? AND a.revoked=0 AND a.access_expires>UTC_TIMESTAMP(6)
		ORDER BY e.seq LIMIT ?`, in.After, in.After, digest(access), limit(in.Limit))
	if err != nil {
		return nil, err
	}
	page, err := scanSQLRows(raw)
	if err != nil {
		return nil, err
	}
	if len(page) == 0 {
		return nil, &Fault{Status: 401, Code: "unauthorized", Message: "session expired or revoked"}
	}
	high, low := number(page[0]["event_seq"]), number(page[0]["event_floor"])
	if in.After < low || in.After > high {
		return nil, &Fault{Status: 410, Code: "cursor_expired", Message: "discard cached state and recover using GET /v1/sync/snapshot"}
	}
	next := in.After
	events := make([]M, 0, len(page))
	for _, row := range page {
		if row["seq"] == nil {
			break
		}
		delete(row, "event_seq")
		delete(row, "event_floor")
		var data M
		decoder := json.NewDecoder(strings.NewReader(str(row["data"])))
		decoder.UseNumber()
		if err := decoder.Decode(&data); err != nil {
			return nil, err
		}
		row["data"], row["event_id"] = data, row["seq"]
		next = number(row["seq"])
		events = append(events, row)
	}
	return M{"events": events, "next_cursor": next, "high_watermark": high, "has_more": next < high}, nil
}

// SyncSnapshot executes sync.snapshot.
// The cursor and metadata must come from the same snapshot so catch-up starts
// at the point represented by the returned state.
func (s *Service) SyncSnapshot(ctx context.Context, access string, in SyncSnapshotCommand) (any, error) {
	return s.withActor(ctx, access, sql.LevelRepeatableRead, func(t *Tx, a Actor) any {
		u := t.one("SELECT id,username,display_name,bio,avatar_id,event_seq FROM users WHERE id=?", a.UserID)
		return M{
			"cursor":          u["event_seq"],
			"user":            u,
			"conversations":   s.conversationList(t, a.UserID, 0, 2147483647, true),
			"friends":         t.rows("SELECT peer_id,remark FROM friendships WHERE user_id=?", a.UserID),
			"friend_requests": t.rows("SELECT * FROM friend_requests WHERE sender_id=? OR recipient_id=?", a.UserID, a.UserID),
			"blocks":          t.rows("SELECT peer_id FROM blocks WHERE user_id=?", a.UserID),
			"devices":         t.rows("SELECT id,device_id,device_name,revoked,access_expires,refresh_expires FROM sessions WHERE user_id=?", a.UserID),
			"group_requests":  t.rows("SELECT r.* FROM group_requests r WHERE r.user_id=? OR EXISTS(SELECT 1 FROM members m JOIN conversations c ON c.id=m.conversation_id WHERE m.conversation_id=r.conversation_id AND m.user_id=? AND m.active=1 AND m.role IN ('owner','admin') AND c.dissolved=0)", a.UserID, a.UserID),
			"recovery":        "replace local metadata; discard cached histories and reload authorized histories; then sync from cursor",
		}
	})
}
