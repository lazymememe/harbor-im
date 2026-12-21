package im

import (
	"context"
	"database/sql"
)

// ListNotifications handles notification pagination.
func (s *Service) ListNotifications(ctx context.Context, access string, in ListNotificationsCommand) (any, error) {
	return s.withActor(ctx, access, sql.LevelRepeatableRead, func(t *Tx, a Actor) any {
		return t.rows("SELECT n.* FROM local_notifications n JOIN sessions s ON s.id=n.session_id WHERE s.user_id=? AND n.job_id>? ORDER BY n.job_id LIMIT ?", a.UserID, in.After, limit(in.Limit))
	})
}
