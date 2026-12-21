package im

import (
	"context"
	"database/sql"
	"time"
)

type QueueKind string

const (
	OutboxQueue QueueKind = "outbox"
	PushQueue   QueueKind = "push_jobs"
)
const taskLease = 30 * time.Second

func (k QueueKind) maxAttempts() int64 {
	if k == OutboxQueue {
		return 12
	}
	return 8
}

func (k QueueKind) table() string {
	switch k {
	case OutboxQueue, PushQueue:
		return string(k)
	default:
		panic("unknown internal queue kind")
	}
}

// Lease is an ownership token, not a database lock held during network I/O.
// Every completion is fenced by Token, so a timed-out worker cannot finish a
// task that has since been cancelled or reclaimed by another worker.
type Lease struct {
	Kind                       QueueKind
	ID, Attempts               int64
	Token                      string
	UserID, EventSeq           int64
	SessionID                  string
	ConversationID, MessageSeq int64
}

func (s *Service) claimTask(ctx context.Context, kind QueueKind) (*Lease, error) {
	v, err := s.transact(ctx, sql.LevelReadCommitted, func(t *Tx) any {
		table := kind.table()
		r := t.one("SELECT * FROM " + table + " WHERE (status='pending' AND available_at<=UTC_TIMESTAMP(6)) OR (status='processing' AND lease_until<=UTC_TIMESTAMP(6)) ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED")
		if r == nil {
			return (*Lease)(nil)
		}
		if number(r["attempts"]) >= kind.maxAttempts() {
			t.exec("UPDATE "+table+" SET status='failed',lease_token='',lease_until=NULL,last_error='attempts_exhausted' WHERE id=?", r["id"])
			return (*Lease)(nil)
		}
		l := &Lease{
			Kind:           kind,
			ID:             number(r["id"]),
			Attempts:       number(r["attempts"]) + 1,
			Token:          id(),
			UserID:         number(r["user_id"]),
			EventSeq:       number(r["event_seq"]),
			SessionID:      str(r["session_id"]),
			ConversationID: number(r["conversation_id"]),
			MessageSeq:     number(r["message_seq"]),
		}
		t.exec("UPDATE "+table+" SET status='processing',attempts=?,lease_token=?,lease_until=? WHERE id=?", l.Attempts, l.Token, time.Now().UTC().Add(taskLease), l.ID)
		return l
	})
	if err != nil {
		return nil, err
	}
	return v.(*Lease), nil
}

func (s *Service) finishTask(ctx context.Context, l *Lease, status, reason string) error {
	if status == "pending" && l.Attempts >= l.Kind.maxAttempts() {
		status = "failed"
	}
	_, err := s.DB.ExecContext(ctx, "UPDATE "+l.Kind.table()+" SET status=?,last_error=?,available_at=?,lease_token='',lease_until=NULL WHERE id=? AND status='processing' AND lease_token=?", status, reason, time.Now().UTC().Add(retryDelay(l.Attempts)), l.ID, l.Token)
	return err
}

type PushTarget struct {
	Notification Notification
	Version      int64
}

func (s *Service) pushTarget(ctx context.Context, l *Lease) (*PushTarget, error) {
	v, err := s.transact(ctx, sql.LevelRepeatableRead, func(t *Tx) any {
		if t.count("SELECT COUNT(*) FROM push_jobs WHERE id=? AND status='processing' AND lease_token=?", l.ID, l.Token) == 0 {
			return (*PushTarget)(nil)
		}
		session := t.one("SELECT user_id,push_token,push_version FROM sessions WHERE id=? AND revoked=0 AND push_disabled=0 AND push_token<>'' AND refresh_expires>UTC_TIMESTAMP(6)", l.SessionID)
		if session == nil {
			return (*PushTarget)(nil)
		}
		uid := number(session["user_id"])
		m, ok := t.membership(l.ConversationID, uid)
		if !ok || m.ReadSeq >= l.MessageSeq || m.HistoryFloor() >= l.MessageSeq {
			return (*PushTarget)(nil)
		}
		c := t.one("SELECT c.kind,c.dissolved,m.dnd FROM conversations c JOIN members m ON m.conversation_id=c.id AND m.user_id=? WHERE c.id=?", uid, l.ConversationID)
		if c == nil || flag(c["dissolved"]) || flag(c["dnd"]) {
			return (*PushTarget)(nil)
		}
		msg := t.one("SELECT id,sender_id FROM messages WHERE conversation_id=? AND seq=? AND recalled=0 AND created_at>UTC_TIMESTAMP(6)-INTERVAL 7 DAY", l.ConversationID, l.MessageSeq)
		if msg == nil {
			return (*PushTarget)(nil)
		}
		sender := number(msg["sender_id"])
		if (str(c["kind"]) == "direct" && (!t.friends(uid, sender) || t.blocked(uid, sender))) || t.count("SELECT COUNT(*) FROM message_deletions WHERE user_id=? AND message_id=?", uid, msg["id"]) > 0 {
			return (*PushTarget)(nil)
		}
		return &PushTarget{Notification: Notification{
			JobID:          l.ID,
			SessionID:      l.SessionID,
			Token:          str(session["push_token"]),
			ConversationID: l.ConversationID,
			Seq:            l.MessageSeq,
		}, Version: number(session["push_version"])}
	})
	if err != nil {
		return nil, err
	}
	return v.(*PushTarget), nil
}

func (s *Service) disableInvalidTarget(ctx context.Context, l *Lease, target *PushTarget) error {
	_, err := s.transact(ctx, sql.LevelReadCommitted, func(t *Tx) any {
		// Match device.push lock order: session before queue row. A changed token
		// version must never be disabled by an old provider response.
		session := t.one("SELECT push_version FROM sessions WHERE id=? FOR UPDATE", l.SessionID)
		job := t.one("SELECT status,lease_token FROM push_jobs WHERE id=? FOR UPDATE", l.ID)
		if job == nil || str(job["status"]) != "processing" || str(job["lease_token"]) != l.Token {
			return nil
		}
		if session != nil && number(session["push_version"]) == target.Version {
			t.exec("UPDATE sessions SET push_disabled=1 WHERE id=?", l.SessionID)
			t.exec("UPDATE push_jobs SET status='invalid',lease_token='',lease_until=NULL WHERE id=?", l.ID)
		} else {
			t.exec("UPDATE push_jobs SET status='pending',attempts=0,available_at=UTC_TIMESTAMP(6),lease_token='',lease_until=NULL,last_error='push_token_rotated' WHERE id=?", l.ID)
		}
		return nil
	})
	return err
}
