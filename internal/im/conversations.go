package im

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"time"
)

// conversationList is the internal ID-ordered scan for snapshots and exact lookups.
func (s *Service) conversationList(t *Tx, u int64, after, n int64, all bool) []M {
	hidden := " AND m.hidden=0"
	if all {
		hidden = ""
	}
	return t.rows(`SELECT c.id,c.kind,c.name,c.announcement,c.owner_id,c.seq,c.muted,m.role,m.joined_seq,m.clear_seq,m.read_seq,m.delivered_seq,m.pinned,m.dnd,m.hidden,
 peer.id AS peer_id,peer.display_name AS peer_display_name,
 (SELECT COUNT(*) FROM messages msg WHERE msg.conversation_id=c.id AND msg.seq>GREATEST(m.read_seq,m.joined_seq,m.clear_seq) AND msg.sender_id<>m.user_id AND msg.recalled=0 AND NOT EXISTS(SELECT 1 FROM message_deletions d WHERE d.user_id=m.user_id AND d.message_id=msg.id)) AS unread
 FROM members m JOIN conversations c ON c.id=m.conversation_id
 LEFT JOIN members other ON c.kind='direct' AND other.conversation_id=c.id AND other.user_id<>m.user_id AND other.active=1
 LEFT JOIN users peer ON peer.id=other.user_id
 WHERE m.user_id=? AND m.active=1 AND c.dissolved=0 AND c.id>?`+
		hidden+` ORDER BY c.id LIMIT ?`, u, after, n)
}

// Cursor ordering: pinned DESC, last message activity DESC, conversation ID DESC.
// A revision prevents silent page omissions when activity/pins/membership change.
type ConversationCursor struct {
	Version  int       `json:"v"`
	UserID   int64     `json:"u"`
	Revision int64     `json:"r"`
	Pinned   int64     `json:"p"`
	Activity time.Time `json:"a"`
	ID       int64     `json:"i"`
}

type ConversationPage struct {
	Items      []M    `json:"items"`
	NextCursor string `json:"next_cursor"`
	HasMore    bool   `json:"has_more"`
	Revision   int64  `json:"revision"`
}

func decodeConversationCursor(raw string) (ConversationCursor, error) {
	var c ConversationCursor
	if len(raw) > 1024 {
		return c, &Fault{Status: 400, Code: "invalid_cursor", Message: "conversation cursor too long"}
	}
	b, err := base64.RawURLEncoding.DecodeString(raw)
	if err != nil {
		return c, &Fault{Status: 400, Code: "invalid_cursor", Message: "invalid conversation cursor"}
	}
	d := json.NewDecoder(strings.NewReader(string(b)))
	d.DisallowUnknownFields()
	if err = d.Decode(&c); err != nil || c.Version != 1 || c.ID <= 0 || c.UserID <= 0 || c.Revision < 0 || (c.Pinned != 0 && c.Pinned != 1) || c.Activity.IsZero() {
		return c, &Fault{Status: 400, Code: "invalid_cursor", Message: "invalid conversation cursor"}
	}
	var extra any
	if err = d.Decode(&extra); err != io.EOF {
		return c, &Fault{Status: 400, Code: "invalid_cursor", Message: "invalid trailing cursor data"}
	}
	return c, nil
}

func (s *Service) sortedConversations(t *Tx, uid int64, in ListConversationsCommand) ConversationPage {
	require(in.After == 0, 400, "invalid_cursor", "conversation lists now use cursor instead of numeric after")
	rev := t.count("SELECT conversation_revision FROM users WHERE id=?", uid)
	query := `SELECT c.id,c.kind,c.name,c.announcement,c.owner_id,c.seq,c.muted,c.activity_at,m.role,m.joined_seq,m.clear_seq,m.read_seq,m.delivered_seq,m.pinned,m.dnd,m.hidden,
 peer.id AS peer_id,peer.display_name AS peer_display_name,
 (SELECT COUNT(*) FROM messages msg WHERE msg.conversation_id=c.id AND msg.seq>GREATEST(m.read_seq,m.joined_seq,m.clear_seq) AND msg.sender_id<>m.user_id AND msg.recalled=0 AND NOT EXISTS(SELECT 1 FROM message_deletions d WHERE d.user_id=m.user_id AND d.message_id=msg.id)) AS unread
 FROM members m JOIN conversations c ON c.id=m.conversation_id
 LEFT JOIN members other ON c.kind='direct' AND other.conversation_id=c.id AND other.user_id<>m.user_id AND other.active=1
 LEFT JOIN users peer ON peer.id=other.user_id
 WHERE m.user_id=? AND m.active=1 AND m.hidden=0 AND c.dissolved=0`
	args := []any{uid}
	if in.Cursor != "" {
		cursor, err := decodeConversationCursor(in.Cursor)
		if err != nil {
			panic(err)
		}
		require(cursor.UserID == uid, 400, "invalid_cursor", "cursor belongs to another account")
		require(cursor.Revision == rev, 409, "list_changed", "conversation order changed; restart pagination")
		query += ` AND (m.pinned<? OR (m.pinned=? AND (c.activity_at<? OR (c.activity_at=? AND c.id<?))))`
		args = append(args, cursor.Pinned, cursor.Pinned, cursor.Activity, cursor.Activity, cursor.ID)
	}
	n := limit(in.Limit)
	query += " ORDER BY m.pinned DESC,c.activity_at DESC,c.id DESC LIMIT ?"
	args = append(args, n+1)
	rows := t.rows(query, args...)
	page := ConversationPage{Items: rows, Revision: rev}
	if int64(len(rows)) > n {
		page.HasMore = true
		page.Items = rows[:n]
		last := page.Items[n-1]
		c := ConversationCursor{
			Version:  1,
			UserID:   uid,
			Revision: rev,
			Pinned:   number(last["pinned"]),
			Activity: last["activity_at"].(time.Time),
			ID:       number(last["id"]),
		}
		page.NextCursor = base64.RawURLEncoding.EncodeToString([]byte(encoded(c)))
	}
	return page
}

// CreateDirectConversation executes conversation.direct.
func (s *Service) CreateDirectConversation(ctx context.Context, access string, in CreateDirectConversationCommand) (any, error) {
	return s.withActor(ctx, access, sql.LevelReadCommitted, func(t *Tx, a Actor) any {
		t.lockPair(a.UserID, in.UserID)
		require(t.friends(a.UserID, in.UserID) && !t.blocked(a.UserID, in.UserID), 403, "forbidden", "unblocked friendship required")
		key := fmt.Sprintf("%d:%d", min(a.UserID, in.UserID), max(a.UserID, in.UserID))
		r := t.one("SELECT id FROM conversations WHERE pair_key=?", key)
		if r != nil {
			return r
		}
		res := t.exec("INSERT INTO conversations(kind,pair_key,owner_id) VALUES('direct',?,?)", key, a.UserID)
		cid, e := res.LastInsertId()
		must(e)
		t.exec("INSERT INTO members(conversation_id,user_id,role) VALUES(?,?,'member'),(?,?,'member')", cid, a.UserID, cid, in.UserID)
		t.emit([]int64{a.UserID, in.UserID}, "conversation.changed", M{"conversation_id": cid})
		return M{"id": cid}
	})
}

// ListConversations executes conversation.list.
func (s *Service) ListConversations(ctx context.Context, access string, in ListConversationsCommand) (any, error) {
	return s.withActor(ctx, access, sql.LevelRepeatableRead, func(t *Tx, a Actor) any {
		return s.sortedConversations(t, a.UserID, in)
	})
}

// GetConversation executes conversation.get.
func (s *Service) GetConversation(ctx context.Context, access string, in GetConversationCommand) (any, error) {
	return s.withActor(ctx, access, sql.LevelRepeatableRead, func(t *Tx, a Actor) any {
		t.conversation(in.ConversationID, a.UserID)

		out := s.conversationList(t, a.UserID, in.ConversationID-1, 1, true)
		require(len(out) == 1 && number(out[0]["id"]) == in.ConversationID, 404, "not_found", "conversation not found")
		return out[0]
	})
}

// UpdateConversationSettings executes conversation.settings.
func (s *Service) UpdateConversationSettings(ctx context.Context, access string, in UpdateConversationSettingsCommand) (any, error) {
	return s.withActor(ctx, access, sql.LevelReadCommitted, func(t *Tx, a Actor) any {
		t.conversation(in.ConversationID, a.UserID)

		for column, value := range map[string]*bool{"pinned": in.Pinned, "dnd": in.DND, "hidden": in.Hidden} {
			if value != nil {
				t.exec("UPDATE members SET "+column+"=? WHERE conversation_id=? AND user_id=?", *value, in.ConversationID, a.UserID)
			}
		}

		t.emit([]int64{a.UserID}, "conversation.changed", M{"conversation_id": in.ConversationID})
		return M{"updated": true}
	})
}

// ClearConversation executes conversation.clear.
func (s *Service) ClearConversation(ctx context.Context, access string, in ClearConversationCommand) (any, error) {
	return s.withActor(ctx, access, sql.LevelReadCommitted, func(t *Tx, a Actor) any {
		c, _ := t.conversation(in.ConversationID, a.UserID)

		t.exec("UPDATE members SET clear_seq=? WHERE conversation_id=? AND user_id=?", c.Seq, in.ConversationID, a.UserID)

		t.emit([]int64{a.UserID}, "conversation.changed", M{"conversation_id": in.ConversationID})
		return M{"updated": true}
	})
}
