package im

import (
	"context"
	"database/sql"
	"time"
)

const (
	cleanupBatchSize  = 500
	cleanupUserLimit  = 1000
	cleanupMaxBatches = 100
)

func (s *Service) Cleanup(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	cutoff := time.Now().UTC().Add(-s.Config.EventRetention)
	if err := s.cleanupEvents(ctx, cutoff); err != nil {
		return err
	}

	// Single-table DELETE supports LIMIT. The correlated checks preserve the
	// original eligibility rules without an unbounded multi-table DELETE.
	for _, query := range []string{
		`DELETE FROM outbox WHERE status='done' AND EXISTS
			(SELECT 1 FROM users u WHERE u.id=outbox.user_id AND outbox.event_seq<=u.event_floor) LIMIT ?`,
		`DELETE FROM local_notifications WHERE created_at<UTC_TIMESTAMP(6)-INTERVAL 30 DAY LIMIT ?`,
		`DELETE FROM audit_events WHERE created_at<UTC_TIMESTAMP(6)-INTERVAL 180 DAY LIMIT ?`,
		`DELETE FROM push_jobs WHERE status IN ('done','cancelled','invalid') AND EXISTS
			(SELECT 1 FROM messages m WHERE m.conversation_id=push_jobs.conversation_id AND m.seq=push_jobs.message_seq
			  AND m.created_at<UTC_TIMESTAMP(6)-INTERVAL 30 DAY) LIMIT ?`,
	} {
		for range cleanupMaxBatches {
			result, err := s.DB.ExecContext(ctx, query, cleanupBatchSize)
			if err != nil {
				return err
			}
			deleted, err := result.RowsAffected()
			if err != nil {
				return err
			}
			if deleted < cleanupBatchSize {
				break
			}
		}
	}
	return s.CleanupFiles(ctx)
}

func (s *Service) cleanupEvents(ctx context.Context, cutoff time.Time) error {
	// Each candidate has an expired first retained event. Oldest first lets the
	// next run continue if there are more candidates than this run's budget.
	rows, err := s.DB.QueryContext(ctx, `SELECT e.user_id FROM events e JOIN users u
		ON u.id=e.user_id AND e.seq=u.event_floor+1
		WHERE e.created_at<? ORDER BY e.created_at,e.user_id LIMIT ?`, cutoff, cleanupUserLimit)
	if err != nil {
		return err
	}
	users, err := scanSQLRows(rows)
	if err != nil {
		return err
	}
	for _, user := range users {
		uid := number(user["user_id"])
		_, err := s.transact(ctx, sql.LevelReadCommitted, func(t *Tx) any {
			row := t.one("SELECT event_floor FROM users WHERE id=? FOR UPDATE", uid)
			if row == nil {
				return nil
			}
			floor := number(row["event_floor"])
			end := floor
			for _, event := range t.rows("SELECT seq,created_at<? AS expired FROM events WHERE user_id=? AND seq>? ORDER BY seq LIMIT ?", cutoff, uid, floor, cleanupBatchSize) {
				seq := number(event["seq"])
				if seq != end+1 || !flag(event["expired"]) {
					break
				}
				end = seq
			}
			if end > floor {
				t.exec("DELETE FROM events WHERE user_id=? AND seq>? AND seq<=?", uid, floor, end)
				t.exec("UPDATE users SET event_floor=? WHERE id=?", end, uid)
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	return nil
}
