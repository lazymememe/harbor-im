package im

import (
	"database/sql"
	"errors"
	"time"
)

type ConversationKind string

const (
	Direct ConversationKind = "direct"
	Group  ConversationKind = "group"
)

type MemberRole string

const (
	Owner  MemberRole = "owner"
	Admin  MemberRole = "admin"
	Member MemberRole = "member"
)

type Conversation struct {
	ID               int64
	Kind             ConversationKind
	OwnerID, Seq     int64
	Muted, Dissolved bool
}

type Membership struct {
	UserID                                     int64
	Role                                       MemberRole
	JoinedSeq, ClearSeq, ReadSeq, DeliveredSeq int64
	MutedUntil                                 *time.Time
}

func (m Membership) CanManage() bool     { return m.Role == Owner || m.Role == Admin }
func (m Membership) HistoryFloor() int64 { return max(m.JoinedSeq, m.ClearSeq) }
func (m Membership) IsMuted(now time.Time) bool {
	return m.MutedUntil != nil && m.MutedUntil.After(now)
}

// conversation checks authorization in the same snapshot as the requested data.
// Only mutating operations acquire an exclusive conversation lock.
func (t *Tx) conversation(cid, uid int64) (Conversation, Membership) {
	c := t.loadConversation(cid)
	m, ok := t.membership(cid, uid)
	require(ok, 403, "forbidden", "active membership required")
	return c, m
}

func (t *Tx) loadConversation(cid int64) Conversation {
	lock := " FOR UPDATE"
	if t.readOnly {
		lock = ""
	}
	var c Conversation
	err := t.tx.QueryRowContext(t.ctx, "SELECT id,kind,owner_id,seq,muted,dissolved FROM conversations WHERE id=?"+lock, cid).Scan(&c.ID, &c.Kind, &c.OwnerID, &c.Seq, &c.Muted, &c.Dissolved)
	if isMissing(err) {
		fail(404, "not_found", "conversation not found")
	}
	must(err)
	require(!c.Dissolved, 404, "not_found", "conversation not found")
	return c
}

func (t *Tx) membership(cid, uid int64) (Membership, bool) {
	var m Membership
	err := t.tx.QueryRowContext(t.ctx, "SELECT user_id,role,joined_seq,clear_seq,read_seq,delivered_seq,muted_until FROM members WHERE conversation_id=? AND user_id=? AND active=1", cid, uid).Scan(&m.UserID, &m.Role, &m.JoinedSeq, &m.ClearSeq, &m.ReadSeq, &m.DeliveredSeq, &m.MutedUntil)
	if isMissing(err) {
		return m, false
	}
	must(err)
	return m, true
}

// SendMessageCommand contains only message business inputs, never caller identity.
type SendMessageCommand struct {
	ConversationID int64   `json:"conversation_id"`
	ClientMsgID    string  `json:"client_msg_id"`
	Kind           string  `json:"kind"`
	Text           string  `json:"text"`
	FileID         string  `json:"file_id"`
	ReplySeq       int64   `json:"reply_seq"`
	Mentions       []int64 `json:"mentions"`
	MentionAll     bool    `json:"mention_all"`
}

type MessageACK struct {
	Status         string `json:"status"`
	Duplicate      bool   `json:"duplicate"`
	ConversationID int64  `json:"conversation_id"`
	Seq            int64  `json:"seq"`
	MessageID      int64  `json:"message_id"`
}

func (ack MessageACK) wire() M {
	return M{
		"status":          ack.Status,
		"duplicate":       ack.Duplicate,
		"conversation_id": ack.ConversationID,
		"seq":             ack.Seq,
		"message_id":      ack.MessageID,
	}
}

func isMissing(err error) bool { return errors.Is(err, sql.ErrNoRows) }
