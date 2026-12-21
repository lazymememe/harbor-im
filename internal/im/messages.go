package im

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"
)

func messagePublic(r M) M { result, err := decodeMessage(r); must(err); return result }
func decodeMessage(r M) (M, error) {
	delete(r, "fingerprint")
	var mentions []int64
	if err := json.Unmarshal([]byte(str(r["mentions"])), &mentions); err != nil {
		return nil, err
	}
	if mentions == nil {
		mentions = []int64{}
	}
	r["mentions"] = mentions
	return r, nil
}

// SendMessage executes message.send.
func (s *Service) SendMessage(ctx context.Context, access string, in SendMessageCommand) (any, error) {
	started := time.Now()
	defer func() { s.Metrics.Latency.Observe(time.Since(started).Seconds()) }()
	if s.sendBatches != nil {
		return s.sendBatches.send(ctx, access, in)
	}
	return s.sendMessageSingle(ctx, access, in)
}

func (s *Service) sendMessageSingle(ctx context.Context, access string, in SendMessageCommand) (any, error) {
	return s.withActor(ctx, access, sql.LevelReadCommitted, func(t *Tx, a Actor) any {
		c, m := t.conversation(in.ConversationID, a.UserID) //先查群聊是否禁言是否解散

		return s.sendMessage(t, a, c, m, in).wire()
	})
}

// ListMessages executes message.history.
func (s *Service) ListMessages(ctx context.Context, access string, in ListMessagesCommand) (any, error) {
	return s.withActor(ctx, access, sql.LevelRepeatableRead, func(t *Tx, a Actor) any {
		return s.messageHistory(t, a, in.ConversationID, in.Before, in.Limit, nil)
	})
}

// SearchMessages executes message.search.
func (s *Service) SearchMessages(ctx context.Context, access string, in SearchMessagesCommand) (any, error) {
	return s.withActor(ctx, access, sql.LevelRepeatableRead, func(t *Tx, a Actor) any {
		return s.messageHistory(t, a, in.ConversationID, in.Before, in.Limit, &in.Query)
	})
}

// DeleteMessage executes message.delete.
func (s *Service) DeleteMessage(ctx context.Context, access string, in DeleteMessageCommand) (any, error) {
	return s.withActor(ctx, access, sql.LevelReadCommitted, func(t *Tx, a Actor) any {
		_, m := t.conversation(in.ConversationID, a.UserID)
		f := m.HistoryFloor()

		msg := t.one("SELECT * FROM messages WHERE conversation_id=? AND seq=? AND seq>?", in.ConversationID, in.Seq, f)
		require(msg != nil, 404, "not_found", "message not found")

		t.exec("INSERT IGNORE INTO message_deletions VALUES(?,?)", a.UserID, msg["id"])
		t.emit([]int64{a.UserID}, "message.deleted", M{"conversation_id": in.ConversationID, "seq": in.Seq})

		return M{"updated": true}
	})
}

// RecallMessage executes message.recall.
func (s *Service) RecallMessage(ctx context.Context, access string, in RecallMessageCommand) (any, error) {
	return s.withActor(ctx, access, sql.LevelReadCommitted, func(t *Tx, a Actor) any {
		c, m := t.conversation(in.ConversationID, a.UserID)
		f := m.HistoryFloor()

		msg := t.one("SELECT * FROM messages WHERE conversation_id=? AND seq=? AND seq>?", in.ConversationID, in.Seq, f)
		require(msg != nil, 404, "not_found", "message not found")

		own := number(msg["sender_id"]) == a.UserID
		admin := c.Kind == Group && m.CanManage() && s.Config.AdminRecall
		require(own || admin, 403, "forbidden", "cannot recall another sender's message")
		require(admin || time.Since(msg["created_at"].(time.Time)) <= s.Config.RecallWindow, 409, "recall_expired", "recall window expired")
		if !flag(msg["recalled"]) {
			t.exec("UPDATE messages SET recalled=1,text='',file_id='',mentions=JSON_ARRAY(),reply_seq=0,mention_all=0 WHERE id=?", msg["id"])
			t.emit(t.audience(in.ConversationID), "message.recalled", M{"conversation_id": in.ConversationID, "seq": in.Seq})
			if admin && !own {
				t.audit(a.UserID, "message.recall", fmt.Sprintf("%d/%d", in.ConversationID, in.Seq))
			}
		}

		return M{"updated": true}
	})
}

// MarkRead executes receipt.read.
func (s *Service) MarkRead(ctx context.Context, access string, in MarkReadCommand) (any, error) {
	return s.withActor(ctx, access, sql.LevelReadCommitted, func(t *Tx, a Actor) any {
		c, m := t.conversation(in.ConversationID, a.UserID)
		f := m.HistoryFloor()

		require(in.Seq > f && in.Seq <= c.Seq && t.count("SELECT COUNT(*) FROM messages x WHERE x.conversation_id=? AND x.seq=? AND NOT EXISTS(SELECT 1 FROM message_deletions d WHERE d.user_id=? AND d.message_id=x.id)", in.ConversationID, in.Seq, a.UserID) == 1, 400, "invalid_cursor", "cursor must reference a visible message")

		t.exec("UPDATE members SET read_seq=GREATEST(read_seq,?),delivered_seq=GREATEST(delivered_seq,?) WHERE conversation_id=? AND user_id=?", in.Seq, in.Seq, in.ConversationID, a.UserID)

		t.exec("INSERT INTO device_receipts VALUES(?,?,?) ON DUPLICATE KEY UPDATE delivered_seq=GREATEST(delivered_seq,VALUES(delivered_seq))", a.SessionID, in.ConversationID, in.Seq)
		t.emit(t.audience(in.ConversationID), "receipt.changed", M{"conversation_id": in.ConversationID, "user_id": a.UserID})
		return t.one("SELECT read_seq,delivered_seq FROM members WHERE conversation_id=? AND user_id=?", in.ConversationID, a.UserID)
	})
}

// MarkDelivered executes receipt.delivered.
func (s *Service) MarkDelivered(ctx context.Context, access string, in MarkDeliveredCommand) (any, error) {
	return s.withActor(ctx, access, sql.LevelReadCommitted, func(t *Tx, a Actor) any {
		c, m := t.conversation(in.ConversationID, a.UserID)
		f := m.HistoryFloor()

		require(in.Seq > f && in.Seq <= c.Seq && t.count("SELECT COUNT(*) FROM messages x WHERE x.conversation_id=? AND x.seq=? AND NOT EXISTS(SELECT 1 FROM message_deletions d WHERE d.user_id=? AND d.message_id=x.id)", in.ConversationID, in.Seq, a.UserID) == 1, 400, "invalid_cursor", "cursor must reference a visible message")

		t.exec("UPDATE members SET delivered_seq=GREATEST(delivered_seq,?) WHERE conversation_id=? AND user_id=?", in.Seq, in.ConversationID, a.UserID)

		t.exec("INSERT INTO device_receipts VALUES(?,?,?) ON DUPLICATE KEY UPDATE delivered_seq=GREATEST(delivered_seq,VALUES(delivered_seq))", a.SessionID, in.ConversationID, in.Seq)
		t.emit(t.audience(in.ConversationID), "receipt.changed", M{"conversation_id": in.ConversationID, "user_id": a.UserID})
		return t.one("SELECT read_seq,delivered_seq FROM members WHERE conversation_id=? AND user_id=?", in.ConversationID, a.UserID)
	})
}

// ListReceipts executes receipt.list.
func (s *Service) ListReceipts(ctx context.Context, access string, in ListReceiptsCommand) (any, error) {
	return s.withActor(ctx, access, sql.LevelRepeatableRead, func(t *Tx, a Actor) any {
		c, m := t.conversation(in.ConversationID, a.UserID)
		f := m.HistoryFloor()

		require(in.Seq > f && in.Seq <= c.Seq, 400, "invalid_cursor", "message out of visible range")
		return M{"members": t.rows("SELECT user_id,read_seq,delivered_seq FROM members WHERE conversation_id=? AND active=1 AND joined_seq<? AND user_id>? ORDER BY user_id LIMIT ?", in.ConversationID, in.Seq, in.After, limit(in.Limit)), "read_count": t.count("SELECT COUNT(*) FROM members WHERE conversation_id=? AND active=1 AND joined_seq<? AND read_seq>=? AND user_id<>(SELECT sender_id FROM messages WHERE conversation_id=? AND seq=?)", in.ConversationID, in.Seq, in.Seq, in.ConversationID, in.Seq)}
	})
}

// messageHistory reads only the member's visible range in the current snapshot.
func (s *Service) messageHistory(t *Tx, a Actor, conversationID, before, n int64, search *string) []M {
	c, m := t.conversation(conversationID, a.UserID)
	if before <= 0 {
		before = c.Seq + 1
	}
	query := `SELECT x.id,x.conversation_id,x.seq,x.sender_id,x.client_msg_id,x.kind,x.text,x.file_id,x.reply_seq,x.mentions,x.mention_all,x.recalled,x.created_at FROM messages x WHERE x.conversation_id=? AND x.seq>? AND x.seq<? AND NOT EXISTS(SELECT 1 FROM message_deletions d WHERE d.user_id=? AND d.message_id=x.id)`
	args := []any{conversationID, m.HistoryFloor(), before, a.UserID}
	if search != nil {
		require(bounded(*search, 1, 100), 400, "invalid_input", "query must be 1-100 characters")
		query += " AND x.recalled=0 AND x.text LIKE ?"
		args = append(args, "%"+escapeLike(*search)+"%")
	}
	query += " ORDER BY x.seq DESC LIMIT ?"
	args = append(args, limit(n))
	rows := t.rows(query, args...)
	for _, row := range rows {
		messagePublic(row)
	}
	return rows
}

func (s *Service) GetMessage(ctx context.Context, access string, in GetMessageCommand) (any, error) {
	return s.readMessage(ctx, access, in.ConversationID, in.Seq)
}
