package im

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// Pre-batch WorkPush, retained only for reproducible before/after measurements.
func (s *Service) benchmarkPushSingle(ctx context.Context, p PushProvider) (bool, error) {
	l, err := s.claimTask(ctx, PushQueue)
	if err != nil || l == nil {
		return false, err
	}
	target, err := s.pushTarget(ctx, l)
	if err != nil {
		return true, err
	}
	if target == nil {
		return true, s.finishTask(ctx, l, "cancelled", "")
	}
	online, err := s.Redis.ZCount(ctx, s.key(fmt.Sprintf("im:device:%s", l.SessionID)), fmt.Sprint(time.Now().Unix()), "+inf").Result()
	if err == nil && online > 0 {
		// Being online is not a failed delivery attempt. Defer without consuming budget.
		_, err = s.DB.ExecContext(ctx, "UPDATE push_jobs SET status='pending',attempts=GREATEST(attempts-1,0),available_at=?,lease_token='',lease_until=NULL WHERE id=? AND status='processing' AND lease_token=?", time.Now().UTC().Add(30*time.Second), l.ID, l.Token)
		return true, err
	}
	if err == nil {
		sendCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		err = p.Send(sendCtx, target.Notification)
		cancel()
	}
	if err == nil {
		return true, s.finishTask(ctx, l, "done", "")
	}
	if errors.Is(err, ErrInvalidDevice) {
		return true, s.disableInvalidTarget(ctx, l, target)
	}
	s.Metrics.Failures.Inc()
	return true, s.finishTask(ctx, l, "pending", "push_failed")
}
