package im

import (
	"context"
	"database/sql"
)

// withActor shares transaction and authentication mechanics, never business dispatch.
func (s *Service) withActor(ctx context.Context, access string, iso sql.IsolationLevel, fn func(*Tx, Actor) any) (any, error) {
	return s.transact(ctx, iso, func(t *Tx) any { return fn(t, t.authenticate(access)) })
}
