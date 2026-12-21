package im

import (
	"bytes"
	"slices"
	"sort"
	"strings"
	"time"
)

// The fingerprint is over normalized logical content, never client timestamps.
func normalizeMessage(in SendMessageCommand) SendMessageCommand {
	require(clientIDRE.MatchString(in.ClientMsgID), 400, "invalid_input", "client_msg_id must be 1-64 ASCII identifier characters")
	require(in.Kind == "text" || in.Kind == "image" || in.Kind == "file" || in.Kind == "voice", 400, "invalid_input", "unsupported message kind")
	require(bounded(in.Text, 0, 4000) && in.ReplySeq >= 0 && len(in.Mentions) <= 100, 400, "invalid_input", "invalid message content")
	if in.Kind == "text" {
		require(strings.TrimSpace(in.Text) != "" && in.FileID == "", 400, "invalid_input", "text message requires text and no file")
	} else {
		require(len(in.FileID) == 32, 400, "invalid_input", "attachment file_id required")
	}
	in.Mentions = append([]int64(nil), in.Mentions...)
	sort.Slice(in.Mentions, func(i, j int) bool { return in.Mentions[i] < in.Mentions[j] })
	out := []int64{}
	for _, u := range in.Mentions {
		require(u > 0, 400, "invalid_input", "invalid mention")
		if len(out) == 0 || out[len(out)-1] != u {
			out = append(out, u)
		}
	}
	in.Mentions = out
	return in
}

func messageFingerprint(in SendMessageCommand) []byte {
	return digest(encoded(M{
		"kind":        in.Kind,
		"text":        in.Text,
		"file_id":     in.FileID,
		"reply_seq":   in.ReplySeq,
		"mentions":    in.Mentions,
		"mention_all": in.MentionAll,
	}))
}

// sendMessage runs entirely inside the send transaction. The transport cannot
// send its ACK until that transaction commits successfully.
func (s *Service) sendMessage(t *Tx, a Actor, c Conversation, m Membership, cmd SendMessageCommand) MessageACK {
	cmd = normalizeMessage(cmd)
	fp := messageFingerprint(cmd)
	existing := t.one("SELECT id,seq,fingerprint FROM messages WHERE conversation_id=? AND sender_id=? AND client_msg_id=?", cmd.ConversationID, a.UserID, cmd.ClientMsgID)
	if existing != nil {
		return messageDuplicateACK(cmd.ConversationID, number(existing["seq"]), number(existing["id"]), []byte(str(existing["fingerprint"])), fp)
	}
	audience, hidden := t.messageAudience(c.ID)
	t.validateNewMessage(a, c, m, cmd, audience, c.Seq)
	seq := c.Seq + 1
	t.exec("UPDATE conversations SET seq=?,activity_at=UTC_TIMESTAMP(6) WHERE id=?", seq, cmd.ConversationID)
	r := t.exec("INSERT INTO messages(conversation_id,seq,sender_id,client_msg_id,fingerprint,kind,text,file_id,reply_seq,mentions,mention_all) VALUES(?,?,?,?,?,?,?,?,?,?,?)", messageInsertArgs(cmd, a.UserID, seq, fp)...)
	mid, e := r.LastInsertId()
	must(e)
	if hidden {
		t.exec("UPDATE members SET hidden=0 WHERE conversation_id=? AND active=1 AND hidden=1", cmd.ConversationID)
	}
	t.emit(audience, "message.created", M{"conversation_id": cmd.ConversationID, "seq": seq})
	// One deduplicated job per eligible device. Worker checks presence and current permissions again.
	t.exec(`INSERT IGNORE INTO push_jobs(session_id,conversation_id,message_seq) SELECT s.id,?,? FROM members m JOIN sessions s ON s.user_id=m.user_id WHERE m.conversation_id=? AND m.active=1 AND m.dnd=0 AND m.user_id<>? AND s.revoked=0 AND s.refresh_expires>UTC_TIMESTAMP(6) AND s.push_token<>'' AND s.push_disabled=0`, cmd.ConversationID, seq, cmd.ConversationID, a.UserID)
	return MessageACK{Status: "server_received", ConversationID: cmd.ConversationID, Seq: seq, MessageID: mid}
}

func messageDuplicateACK(cid, seq, mid int64, existing, fingerprint []byte) MessageACK {
	require(bytes.Equal(existing, fingerprint), 409, "idempotency_conflict", "client_msg_id already used with different content")
	return MessageACK{Status: "server_received", Duplicate: true, ConversationID: cid, Seq: seq, MessageID: mid}
}

func messageInsertArgs(cmd SendMessageCommand, userID, seq int64, fp []byte) []any {
	return []any{cmd.ConversationID, seq, userID, cmd.ClientMsgID, fp, cmd.Kind, cmd.Text, cmd.FileID, cmd.ReplySeq, encoded(cmd.Mentions), cmd.MentionAll}
}

func (t *Tx) messageAudience(cid int64) ([]int64, bool) {
	// Membership and visibility changes take the same conversation lock. Reuse
	// this ordered snapshot for recipient selection and mention validation.
	rows := t.rows("SELECT user_id,hidden FROM members WHERE conversation_id=? AND active=1 ORDER BY user_id", cid)
	audience := make([]int64, len(rows))
	var hidden bool
	for i, row := range rows {
		audience[i] = number(row["user_id"])
		hidden = hidden || flag(row["hidden"])
	}
	return audience, hidden
}

// persistedSeq is the conversation high watermark before the batch. Earlier
// validated messages in this same transaction occupy (persistedSeq, c.Seq].
func (t *Tx) validateNewMessage(a Actor, c Conversation, m Membership, cmd SendMessageCommand, audience []int64, persistedSeq int64) {
	if c.Kind == Direct {
		require(len(audience) == 2, 403, "forbidden", "direct conversation requires two active members")
		peer := audience[0]
		if peer == a.UserID {
			peer = audience[1]
		}
		t.lockPair(a.UserID, peer)
		allowed := t.count(`SELECT EXISTS(SELECT 1 FROM friendships WHERE user_id=? AND peer_id=?)
			AND NOT EXISTS(SELECT 1 FROM blocks WHERE (user_id=? AND peer_id=?) OR (user_id=? AND peer_id=?))`,
			a.UserID, peer, a.UserID, peer, peer, a.UserID)
		require(allowed == 1, 403, "forbidden", "unblocked friendship required")
	}
	if c.Kind == Group {
		require(!c.Muted || m.CanManage(), 403, "muted", "group is muted")
		require(!m.IsMuted(time.Now()), 403, "muted", "member is muted")
	}
	require(!cmd.MentionAll || (c.Kind == Group && m.CanManage()), 403, "forbidden", "mention_all requires group manager")
	for _, u := range cmd.Mentions {
		_, member := slices.BinarySearch(audience, u)
		require(member, 400, "invalid_mention", "mentioned user is not active member")
	}
	if cmd.ReplySeq > 0 {
		staged := cmd.ReplySeq > persistedSeq && cmd.ReplySeq <= c.Seq
		require(cmd.ReplySeq > m.HistoryFloor() && (staged || t.count("SELECT COUNT(*) FROM messages x WHERE x.conversation_id=? AND x.seq=? AND x.recalled=0 AND NOT EXISTS(SELECT 1 FROM message_deletions d WHERE d.user_id=? AND d.message_id=x.id)", cmd.ConversationID, cmd.ReplySeq, a.UserID) == 1), 400, "invalid_reply", "reply target inaccessible")
	}
	if cmd.FileID != "" {
		file := t.one("SELECT * FROM files WHERE id=? AND owner_id=? AND status='ready' FOR UPDATE", cmd.FileID, a.UserID)
		require(file != nil, 400, "invalid_file", "file must be your completed upload")
		mime := str(file["mime"])
		require(cmd.Kind != "image" || strings.HasPrefix(mime, "image/"), 400, "invalid_file", "image type required")
		require(cmd.Kind != "voice" || strings.HasPrefix(mime, "audio/"), 400, "invalid_file", "audio type required")
	}
}
