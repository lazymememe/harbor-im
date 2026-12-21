package im

import "context"

// Authentication, membership, visibility and the body share one statement's
// read view. LEFT JOINs preserve the existing 401/403/404 error precedence.
// No gateway identity or cached permissions replace the live bearer token.
func (s *Service) readMessage(ctx context.Context, access string, conversationID, seq int64) (M, error) {
	if len(access) != 64 {
		return nil, &Fault{Status: 401, Code: "unauthorized", Message: "valid bearer token required"}
	}
	rows, err := s.DB.QueryContext(ctx, `SELECT
 CASE WHEN c.id IS NULL OR c.dissolved<>0 THEN 1
      WHEN m.user_id IS NULL THEN 2
      WHEN x.id IS NULL THEN 3
      WHEN d.message_id IS NOT NULL THEN 4 ELSE 0 END AS read_state,
 x.id,x.conversation_id,x.seq,x.sender_id,x.client_msg_id,x.kind,x.text,x.file_id,x.reply_seq,x.mentions,x.mention_all,x.recalled,x.created_at
 FROM sessions a
 LEFT JOIN conversations c ON c.id=?
 LEFT JOIN members m ON m.conversation_id=c.id AND m.user_id=a.user_id AND m.active=1
 LEFT JOIN messages x ON x.conversation_id=c.id AND x.seq=? AND x.seq>GREATEST(m.joined_seq,m.clear_seq)
 LEFT JOIN message_deletions d ON d.user_id=a.user_id AND d.message_id=x.id
 WHERE a.access_hash=? AND a.revoked=0 AND a.access_expires>UTC_TIMESTAMP(6)`, conversationID, seq, digest(access))
	if err != nil {
		return nil, err
	}
	data, err := scanSQLRows(rows)
	if err != nil {
		return nil, err
	}
	if len(data) == 0 {
		return nil, &Fault{Status: 401, Code: "unauthorized", Message: "session expired or revoked"}
	}
	message := data[0]
	switch number(message["read_state"]) {
	case 1:
		return nil, &Fault{Status: 404, Code: "not_found", Message: "conversation not found"}
	case 2:
		return nil, &Fault{Status: 403, Code: "forbidden", Message: "active membership required"}
	case 3:
		return nil, &Fault{Status: 404, Code: "not_found", Message: "message not found"}
	case 4:
		return nil, &Fault{Status: 404, Code: "not_found", Message: "message deleted"}
	}
	delete(message, "read_state")
	return decodeMessage(message)
}
