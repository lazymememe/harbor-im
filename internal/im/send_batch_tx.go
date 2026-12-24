package im

import (
	"context"
	"database/sql"
	"strings"
	"time"
)

type messageKey struct {
	userID   int64
	clientID string
}

type stagedMessage struct {
	command       SendMessageCommand
	senderID, seq int64
	fingerprint   []byte
}

type batchMessageResult struct {
	ack MessageACK
	err error
}

// Business faults are isolated to the request while validation is read-only.
// SQL failures and unexpected panics must still abort the entire transaction.
func messageValidation(fn func()) (err error) {
	defer func() {
		if p := recover(); p != nil {
			if fault, ok := p.(*Fault); ok {
				err = fault
			} else {
				panic(p)
			}
		}
	}()
	fn()
	return nil
}

func (s *Service) sendMessageBatch(ctx context.Context, batch []messageSendRequest) []messageSendResult {
	value, err := s.transact(ctx, sql.LevelReadCommitted, func(t *Tx) any {
		return t.stageMessageBatch(batch)
	})
	results := make([]messageSendResult, len(batch))
	if err != nil {
		for i := range results {
			results[i].err = err
		}
		return results
	}
	for i, result := range value.([]batchMessageResult) {
		results[i].err = result.err
		if result.err == nil {
			results[i].value = result.ack.wire()
		}
	}
	return results
}

func (t *Tx) stageMessageBatch(batch []messageSendRequest) []batchMessageResult {
	results := make([]batchMessageResult, len(batch))
	actors := make([]Actor, len(batch))
	// Acquire session locks before the conversation, just like a single send.
	// Auth results are scoped to this transaction and never cached across batches.
	valid := false
	for i, request := range batch {
		results[i].err = messageValidation(func() { actors[i] = t.authenticate(request.access) })
		valid = valid || results[i].err == nil
	}
	if !valid {
		return results
	}
	cid := batch[0].command.ConversationID
	var conversation Conversation
	if err := messageValidation(func() { conversation = t.loadConversation(cid) }); err != nil {
		for i := range results {
			if results[i].err == nil {
				results[i].err = err
			}
		}
		return results
	}
	persistedSeq := conversation.Seq
	staged := make([]stagedMessage, 0, len(batch))
	byKey := make(map[messageKey]stagedMessage, len(batch))
	members := make(map[int64]Membership, len(batch))
	var audience []int64
	var hidden bool
	for i, request := range batch {
		if results[i].err != nil {
			continue
		}
		actor := actors[i]
		results[i].err = messageValidation(func() {
			member, found := members[actor.UserID]
			if !found {
				member, found = t.membership(cid, actor.UserID)
				require(found, 403, "forbidden", "active membership required")
				members[actor.UserID] = member
			}
			cmd := normalizeMessage(request.command)
			fp := messageFingerprint(cmd)
			key := messageKey{actor.UserID, cmd.ClientMsgID}
			if previous, found := byKey[key]; found {
				// The original and its retry get the same database ID after insertion.
				results[i].ack = messageDuplicateACK(cid, previous.seq, 0, previous.fingerprint, fp)
				return
			}
			existing := t.one("SELECT id,seq,fingerprint FROM messages WHERE conversation_id=? AND sender_id=? AND client_msg_id=?", cid, actor.UserID, cmd.ClientMsgID)
			if existing != nil {
				results[i].ack = messageDuplicateACK(cid, number(existing["seq"]), number(existing["id"]), []byte(str(existing["fingerprint"])), fp)
				return
			}
			if audience == nil {
				audience, hidden = t.messageAudience(cid)
			}
			t.validateNewMessage(actor, conversation, member, cmd, audience, persistedSeq)
			conversation.Seq++
			message := stagedMessage{command: cmd, senderID: actor.UserID, seq: conversation.Seq, fingerprint: fp}
			staged = append(staged, message)
			byKey[key] = message
			results[i].ack = MessageACK{Status: "server_received", ConversationID: cid, Seq: message.seq}
		})
	}
	if len(staged) == 0 {
		return results
	}
	t.persistMessageBatch(conversation, staged, audience, hidden)
	// AUTO_INCREMENT values need not be adjacent (different conversations and
	// rollbacks can introduce gaps). Read IDs using the real unique sequence.
	ids := make(map[int64]int64, len(staged))
	for _, row := range t.rows("SELECT id,seq FROM messages WHERE conversation_id=? AND seq>? AND seq<=?", cid, persistedSeq, conversation.Seq) {
		ids[number(row["seq"])] = number(row["id"])
	}
	for i := range results {
		if results[i].err == nil && results[i].ack.MessageID == 0 {
			mid, found := ids[results[i].ack.Seq]
			if !found {
				must(sql.ErrNoRows)
			}
			results[i].ack.MessageID = mid
		}
	}
	return results
}

func (t *Tx) persistMessageBatch(c Conversation, messages []stagedMessage, audience []int64, hidden bool) {
	args := make([]any, 0, len(messages)*11)
	values := make([]string, len(messages))
	for i, message := range messages {
		values[i] = "(?,?,?,?,?,?,?,?,?,?,?)"
		args = append(args, messageInsertArgs(message.command, message.senderID, message.seq, message.fingerprint)...)
	}
	t.exec("UPDATE conversations SET seq=?,activity_at=UTC_TIMESTAMP(6) WHERE id=?", c.Seq, c.ID)
	t.exec("INSERT INTO messages(conversation_id,seq,sender_id,client_msg_id,fingerprint,kind,text,file_id,reply_seq,mentions,mention_all) VALUES"+strings.Join(values, ","), args...)
	if hidden {
		t.exec("UPDATE members SET hidden=0 WHERE conversation_id=? AND active=1 AND hidden=1", c.ID)
	}
	t.emitMessageBatch(c.ID, messages, audience)
	// Scan eligible devices once for the whole batch, excluding each sender.
	selects := make([]string, len(messages))
	args = args[:0]
	for i, message := range messages {
		selects[i] = "SELECT ? AS message_seq, ? AS sender_id"
		args = append(args, message.seq, message.senderID)
	}
	t.exec(`INSERT IGNORE INTO push_jobs(session_id,conversation_id,message_seq)
		SELECT s.id,m.conversation_id,b.message_seq FROM members m JOIN sessions s ON s.user_id=m.user_id
		CROSS JOIN (`+strings.Join(selects, " UNION ALL ")+`) b
		WHERE m.conversation_id=? AND m.active=1 AND m.dnd=0 AND m.user_id<>b.sender_id AND s.revoked=0 AND s.refresh_expires>UTC_TIMESTAMP(6) AND s.push_token<>'' AND s.push_disabled=0`, append(args, c.ID)...)
}

func (t *Tx) emitMessageBatch(cid int64, messages []stagedMessage, audience []int64) {
	// Audience is already sorted and unique under the conversation lock (the
	// group size limit is 500). Each user receives a contiguous event range.
	count := len(messages)
	ids := make([]any, len(audience))
	for i, user := range audience {
		ids[i] = user
	}
	where := " WHERE u.id IN (" + strings.TrimSuffix(strings.Repeat("?,", len(ids)), ",") + ")"
	affected, err := t.exec("UPDATE users u SET event_seq=event_seq+?,conversation_revision=conversation_revision+?"+where, append([]any{count, count}, ids...)...).RowsAffected()
	must(err)
	if affected != int64(len(ids)) {
		must(sql.ErrNoRows)
	}
	selects := make([]string, count)
	args := make([]any, 0, count*2)
	for i, message := range messages {
		selects[i] = "SELECT ? AS event_offset, ? AS event_data"
		args = append(args, i+1, encoded(M{"conversation_id": cid, "seq": message.seq}))
	}
	derived := " FROM users u CROSS JOIN (" + strings.Join(selects, " UNION ALL ") + ") b" + where
	t.exec("INSERT INTO events(user_id,seq,kind,data) SELECT u.id,u.event_seq-?+b.event_offset,'message.created',b.event_data"+derived, append(append([]any{count}, args...), ids...)...)
	if !t.directOutbox {
		t.exec("INSERT INTO outbox(user_id,event_seq) SELECT u.id,u.event_seq-?+b.event_offset"+derived+" ORDER BY u.id,b.event_offset", append(append([]any{count}, args...), ids...)...)
		return
	}
	if t.outboxToken == "" {
		t.outboxToken = id()
	}
	t.exec("INSERT INTO outbox(user_id,event_seq,status,attempts,lease_token,lease_until) SELECT u.id,u.event_seq-?+b.event_offset,'processing',1,?,?"+derived+" ORDER BY u.id,b.event_offset", append(append([]any{count, t.outboxToken, time.Now().UTC().Add(taskLease)}, args...), ids...)...)
	for _, row := range t.rows("SELECT u.id,u.event_seq FROM users u"+where+" ORDER BY u.id", ids...) {
		high := number(row["event_seq"])
		for offset := range count {
			seq := high - int64(count-1-offset)
			t.outboxTasks = append(t.outboxTasks, outboxDirectTask{UserID: number(row["id"]), Cursor: seq})
		}
	}
}
