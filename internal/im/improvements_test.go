package im

import (
	"context"
	"database/sql/driver"
	"encoding/base64"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"

	"harbor-im/migrations"
)

type pushFunc func(context.Context, Notification) error

func (f pushFunc) Send(ctx context.Context, n Notification) error { return f(ctx, n) }

func TestTypedQueriesUseReadSnapshots(t *testing.T) {
	for _, query := range []struct {
		name string
		run  func(*Service) (any, error)
	}{
		{"friends", func(s *Service) (any, error) {
			return s.ListFriends(context.Background(), strings.Repeat("a", 64), ListFriendsCommand{})
		}},
		{"blocks", func(s *Service) (any, error) {
			return s.ListBlocks(context.Background(), strings.Repeat("a", 64), ListBlocksCommand{})
		}},
		{"devices", func(s *Service) (any, error) {
			return s.ListDevices(context.Background(), strings.Repeat("a", 64), ListDevicesCommand{})
		}},
	} {
		t.Run(query.name, func(t *testing.T) {
			db := &outboxTestDB{}
			db.queryRows = func(query string) ([]string, [][]driver.Value) {
				if strings.HasPrefix(query, "SELECT id,user_id,access_expires FROM sessions") {
					return []string{"id", "user_id", "access_expires"}, [][]driver.Value{{"session", int64(4), time.Now().Add(time.Hour)}}
				}
				return []string{"id"}, nil
			}
			s := outboxTestService(t, db, func(context.Context, []kafka.Message) error { return nil })
			if _, err := query.run(s); err != nil {
				t.Fatal(err)
			}
			if db.beginCount != 1 {
				t.Fatalf("expected one read transaction, got %d", db.beginCount)
			}
			for _, call := range db.queries {
				if strings.Contains(call.query, "FOR SHARE") || strings.Contains(call.query, "FOR UPDATE") {
					t.Fatal("read query acquired writer lock", call.query)
				}
			}
		})
	}
}

func TestNormalizationDoesNotMutateCaller(t *testing.T) {
	mentions := []int64{8, 2, 8}
	normalizeMessage(SendMessageCommand{ClientMsgID: "id", Kind: "text", Text: "hello", Mentions: mentions})
	if mentions[0] != 8 || mentions[1] != 2 {
		t.Fatal("normalization mutated caller-owned memory")
	}
}

func TestConversationCursorValidation(t *testing.T) {
	for _, raw := range []string{"bad!", strings.Repeat("x", 1025), base64.RawURLEncoding.EncodeToString([]byte(`{"v":99}`))} {
		if _, err := decodeConversationCursor(raw); err == nil {
			t.Fatal("invalid cursor accepted")
		}
	}
}

func testImprovements(t *testing.T, s *Service) {
	ctx := context.Background()
	t.Run("ReadSnapshotDoesNotBlockWriterAndRevocationApplies", func(t *testing.T) {
		a, b := user(t, s), user(t, s)
		cid := direct(t, s, a, b)
		send(t, s, a, cid, "visible at snapshot")
		tx, err := s.DB.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		if _, err = tx.Exec("UPDATE conversations SET name=name WHERE id=?", cid); err != nil {
			t.Fatal(err)
		}
		if _, err = tx.Exec("UPDATE members SET active=0 WHERE conversation_id=? AND user_id=?", cid, b.uid); err != nil {
			t.Fatal(err)
		}
		readCtx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
		defer cancel()
		rows, err := s.ListMessages(readCtx, b.access, ListMessagesCommand{ConversationID: cid})
		if err != nil || len(rows.([]M)) != 1 {
			t.Fatal("read blocked on writer or saw uncommitted removal", err)
		}
		message, err := s.GetMessage(readCtx, b.access, GetMessageCommand{ConversationID: cid, Seq: 1})
		if err != nil || str(message.(M)["text"]) != "visible at snapshot" {
			t.Fatal("point read blocked or saw uncommitted removal", err)
		}
		if err = tx.Commit(); err != nil {
			t.Fatal(err)
		}
		fault(t, s, b, "message.history", ListMessagesCommand{ConversationID: cid}, 403)
		fault(t, s, b, "message.get", GetMessageCommand{ConversationID: cid, Seq: 1}, 403)
	})
	t.Run("SortedConversationCursorAndConcurrentChange", func(t *testing.T) {
		a := user(t, s)
		ids := []int64{}
		for i := 0; i < 3; i++ {
			ids = append(ids, number(call(t, s, a, "group.create", CreateGroupCommand{Name: fmt.Sprint("sort-", i)}).(M)["id"]))
		}
		// Fixed distinct times make the sort assertion independent of CPU speed.
		for i, cid := range ids {
			if _, err := s.DB.Exec("UPDATE conversations SET activity_at=? WHERE id=?", time.Date(2026, 1, 1, i, 0, 0, 0, time.UTC), cid); err != nil {
				t.Fatal(err)
			}
		}
		yes := true
		call(t, s, a, "conversation.settings", UpdateConversationSettingsCommand{ConversationID: ids[0], Pinned: &yes})
		first := call(t, s, a, "conversation.list", ListConversationsCommand{Limit: 1}).(ConversationPage)
		if len(first.Items) != 1 || number(first.Items[0]["id"]) != ids[0] || !first.HasMore || first.NextCursor == "" {
			t.Fatal("pin order/page", first)
		}
		second := call(t, s, a, "conversation.list", ListConversationsCommand{Cursor: first.NextCursor, Limit: 1}).(ConversationPage)
		if number(second.Items[0]["id"]) != ids[2] {
			t.Fatal("recent activity order")
		}
		third := call(t, s, a, "conversation.list", ListConversationsCommand{Cursor: second.NextCursor, Limit: 1}).(ConversationPage)
		if number(third.Items[0]["id"]) != ids[1] || third.HasMore {
			t.Fatal("keyset omitted or repeated conversation")
		}
		send(t, s, a, ids[1], "moves conversation")
		fault(t, s, a, "conversation.list", ListConversationsCommand{Cursor: first.NextCursor}, 409)
		fresh := call(t, s, a, "conversation.list", ListConversationsCommand{}).(ConversationPage)
		if number(fresh.Items[1]["id"]) != ids[1] {
			t.Fatal("message did not update activity")
		}
		other := user(t, s)
		fault(t, s, other, "conversation.list", ListConversationsCommand{Cursor: first.NextCursor}, 400)
		fault(t, s, a, "conversation.list", ListConversationsCommand{After: ids[0]}, 400)
	})
	t.Run("DisablePushCancelsQueuedAndFencesInflight", func(t *testing.T) {
		a, b := user(t, s), user(t, s)
		cid := direct(t, s, a, b)
		call(t, s, b, "device.push", UpdatePushTokenCommand{PushToken: "local"})
		send(t, s, a, cid, "queued")
		call(t, s, b, "device.push", UpdatePushTokenCommand{PushToken: ""})
		send(t, s, a, cid, "disabled")
		var count int
		if err := s.DB.QueryRow("SELECT COUNT(*) FROM push_jobs WHERE session_id=?", b.sid).Scan(&count); err != nil || count != 1 {
			t.Fatal("disabled device acquired new jobs", count, err)
		}
		var state string
		if err := s.DB.QueryRow("SELECT status FROM push_jobs WHERE session_id=?", b.sid).Scan(&state); err != nil || state != "cancelled" {
			t.Fatal("pending job not cancelled", state, err)
		}
		call(t, s, b, "device.push", UpdatePushTokenCommand{PushToken: "old"})
		send(t, s, a, cid, "in flight")
		entered, release := make(chan struct{}), make(chan struct{})
		done := make(chan error, 1)
		go func() {
			_, err := s.WorkPush(ctx, pushFunc(func(c context.Context, n Notification) error {
				close(entered)
				select {
				case <-release:
					return ErrInvalidDevice
				case <-c.Done():
					return c.Err()
				}
			}))
			done <- err
		}()
		select {
		case <-entered:
		case <-time.After(5 * time.Second):
			t.Fatal("provider not entered")
		}
		disableCtx, cancel := context.WithTimeout(ctx, time.Second)
		_, err := s.UpdatePushToken(disableCtx, b.access, UpdatePushTokenCommand{PushToken: ""})
		cancel()
		close(release)
		if err != nil {
			t.Fatal("provider held SQL locks and blocked push disable", err)
		}
		if err = <-done; err != nil {
			t.Fatal(err)
		}
		if err = s.DB.QueryRow("SELECT status FROM push_jobs WHERE session_id=? ORDER BY id DESC LIMIT 1", b.sid).Scan(&state); err != nil || state != "cancelled" {
			t.Fatal("stale provider completion overwrote cancellation", state, err)
		}
	})
	t.Run("RotatedTokenSurvivesOldInvalidResponse", func(t *testing.T) {
		a, b := user(t, s), user(t, s)
		cid := direct(t, s, a, b)
		call(t, s, b, "device.push", UpdatePushTokenCommand{PushToken: "old"})
		send(t, s, a, cid, "rotate")
		entered, release := make(chan struct{}), make(chan struct{})
		done := make(chan error, 1)
		go func() {
			_, err := s.WorkPush(ctx, pushFunc(func(c context.Context, n Notification) error {
				close(entered)
				select {
				case <-release:
					return ErrInvalidDevice
				case <-c.Done():
					return c.Err()
				}
			}))
			done <- err
		}()
		select {
		case <-entered:
		case <-time.After(5 * time.Second):
			t.Fatal("provider not entered")
		}
		call(t, s, b, "device.push", UpdatePushTokenCommand{PushToken: "new"})
		close(release)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		var disabled bool
		if err := s.DB.QueryRow("SELECT push_disabled FROM sessions WHERE id=?", b.sid).Scan(&disabled); err != nil || disabled {
			t.Fatal("old response disabled new token", err)
		}
		if _, err := s.WorkPush(ctx, LocalProvider{DB: s.DB}); err != nil {
			t.Fatal(err)
		}
		if len(call(t, s, b, "notification.list", ListNotificationsCommand{}).([]M)) != 1 {
			t.Fatal("new token was not retried")
		}
	})
	t.Run("LeaseRecoveryFencesOldWorker", func(t *testing.T) {
		a, b := user(t, s), user(t, s)
		cid := direct(t, s, a, b)
		call(t, s, b, "device.push", UpdatePushTokenCommand{PushToken: "local"})
		send(t, s, a, cid, "recover lease")
		old, err := s.claimTask(ctx, PushQueue)
		if err != nil || old == nil {
			t.Fatal(err)
		}
		if _, err = s.DB.Exec("UPDATE push_jobs SET lease_until=UTC_TIMESTAMP(6)-INTERVAL 1 SECOND WHERE id=?", old.ID); err != nil {
			t.Fatal(err)
		}
		current, err := s.claimTask(ctx, PushQueue)
		if err != nil || current == nil || current.ID != old.ID || current.Token == old.Token {
			t.Fatal("expired lease not reclaimed", err)
		}
		if err = s.finishTask(ctx, old, "done", ""); err != nil {
			t.Fatal(err)
		}
		var state string
		if err = s.DB.QueryRow("SELECT status FROM push_jobs WHERE id=?", old.ID).Scan(&state); err != nil || state != "processing" {
			t.Fatal("stale worker finished new lease", state, err)
		}
		if err = s.finishTask(ctx, current, "done", ""); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("ConcurrentWorkersClaimOneLease", func(t *testing.T) {
		a, b := user(t, s), user(t, s)
		cid := direct(t, s, a, b)
		call(t, s, b, "device.push", UpdatePushTokenCommand{PushToken: "local"})
		send(t, s, a, cid, "one owner")
		leases := make(chan *Lease, 12)
		errs := make(chan error, 12)
		var wg sync.WaitGroup
		for i := 0; i < 12; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				lease, err := s.claimTask(ctx, PushQueue)
				if err != nil {
					errs <- err
				} else if lease != nil {
					leases <- lease
				}
			}()
		}
		wg.Wait()
		close(leases)
		close(errs)
		for err := range errs {
			t.Error(err)
		}
		var claimed *Lease
		n := 0
		for lease := range leases {
			claimed = lease
			n++
		}
		if n != 1 {
			t.Fatal("expected one lease owner", n)
		}
		target, err := s.pushTarget(ctx, claimed)
		if err != nil || target == nil {
			t.Fatal(err)
		}
		if err = (LocalProvider{DB: s.DB}).Send(ctx, target.Notification); err != nil {
			t.Fatal(err)
		}
		if err = s.finishTask(ctx, claimed, "done", ""); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("SlowPushDoesNotStallOutbox", func(t *testing.T) {
		a, b := user(t, s), user(t, s)
		cid := direct(t, s, a, b)
		call(t, s, b, "device.push", UpdatePushTokenCommand{PushToken: "slow"})
		send(t, s, a, cid, "slow provider")
		workerCtx, stop := context.WithCancel(ctx)
		defer stop()
		entered := make(chan struct{}, 1)
		done := make(chan error, 1)
		go func() {
			done <- s.RunWorker(workerCtx, pushFunc(func(c context.Context, n Notification) error {
				select {
				case entered <- struct{}{}:
				default:
				}
				<-c.Done()
				return c.Err()
			}))
		}()
		select {
		case <-entered:
		case <-time.After(5 * time.Second):
			t.Fatal("provider not entered")
		}
		send(t, s, a, cid, "outbox continues")
		eventually(t, func() bool {
			var state string
			err := s.DB.QueryRow("SELECT status FROM outbox WHERE user_id=? ORDER BY event_seq DESC LIMIT 1", b.uid).Scan(&state)
			return err == nil && state == "done"
		})
		stop()
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("worker did not stop")
		}
		call(t, s, b, "device.push", UpdatePushTokenCommand{PushToken: ""})
	})
	t.Run("MigrationReplayAndPartialDDLRecovery", func(t *testing.T) {
		if err := s.Migrate(ctx); err != nil {
			t.Fatal("repeat migration", err)
		}
		// Simulate crash after DDL commit but before v2 journal/version completion.
		if _, err := s.DB.Exec("DELETE FROM schema_migrations WHERE version=2"); err != nil {
			t.Fatal(err)
		}
		if _, err := s.DB.Exec("DELETE FROM schema_migration_steps WHERE version=2 AND step IN (0,1,3,4,5)"); err != nil {
			t.Fatal(err)
		}
		if err := s.Migrate(ctx); err != nil {
			t.Fatal("partial migration recovery", err)
		}
		var versions int
		if err := s.DB.QueryRow("SELECT COUNT(*) FROM schema_migrations").Scan(&versions); err != nil || versions != len(migrations.Ordered) {
			t.Fatal("migration versions", versions, err)
		}
	})
}
