package im

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	"image/png"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	dto "github.com/prometheus/client_model/go"
)

type testCommands = operationTarget

type testUser struct {
	uid                            int64
	access, refresh, sid, username string
}

func call(t *testing.T, s testCommands, u testUser, op string, in any) any {
	t.Helper()
	ctx, c := context.WithTimeout(context.Background(), 20*time.Second)
	defer c()
	v, e := executeTestOperation(ctx, s, u.access, op, in)
	if e != nil {
		t.Fatalf("%s: %v", op, e)
	}
	return v
}

func fault(t *testing.T, s testCommands, u testUser, op string, in any, status int) {
	t.Helper()
	_, e := executeTestOperation(context.Background(), s, u.access, op, in)
	var f *Fault
	if !errors.As(e, &f) || f.Status != status {
		t.Fatalf("%s expected %d, got %v", op, status, e)
	}
}

func user(t *testing.T, s testCommands) testUser {
	t.Helper()
	name := "t_" + id()[:16]
	r := call(t, s, testUser{}, "auth.register", RegisterCommand{Username: name, Password: "correct-horse-battery", DisplayName: name, DeviceID: "one", DeviceName: "test"}).(M)
	return testUser{number(r["user_id"]), str(r["access_token"]), str(r["refresh_token"]), str(r["session_id"]), name}
}

func befriend(t *testing.T, s testCommands, a, b testUser) {
	t.Helper()
	call(t, s, a, "friend.request", RequestFriendCommand{UserID: b.uid})
	call(t, s, b, "friend.respond", RespondFriendRequestCommand{UserID: a.uid, Decision: "accept"})
}

func direct(t *testing.T, s testCommands, a, b testUser) int64 {
	t.Helper()
	befriend(t, s, a, b)
	return number(call(t, s, a, "conversation.direct", CreateDirectConversationCommand{UserID: b.uid}).(M)["id"])
}

func send(t *testing.T, s testCommands, u testUser, cid int64, txt string) int64 {
	t.Helper()
	r := call(t, s, u, "message.send", SendMessageCommand{ConversationID: cid, ClientMsgID: id(), Kind: "text", Text: txt}).(M)
	return number(r["seq"])
}

func eventually(t *testing.T, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(30 * time.Millisecond)
	}
	t.Fatal("condition not reached")
}

func TestIntegration(t *testing.T) {
	if os.Getenv("HARBOR_INTEGRATION") != "1" {
		t.Skip("set HARBOR_INTEGRATION=1 with dedicated MySQL *_test database, Redis and MinIO")
	}
	c := LoadConfig()
	c.Namespace = "test-" + id()
	c.KafkaBrokers = env("HARBOR_KAFKA_BROKERS", "127.0.0.1:19092")
	c.KafkaTopic = "harbor-im.test-" + id()
	c.S3Bucket = "harbor-test"
	if !strings.Contains(c.DSN, "/harbor_test?") {
		t.Fatal("integration DSN must use isolated harbor_test database")
	}
	s, e := Open(c)
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	ctx := context.Background()
	if e = s.Migrate(ctx); e != nil {
		t.Fatal(e)
	}
	if e = s.InitKafka(ctx); e != nil {
		t.Fatal(e)
	}
	// This suite owns only the explicitly named harbor_test database. Reset it so
	// retry jobs and rate keys from an earlier run cannot affect assertions.
	conn, err := s.DB.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var database string
	if err = conn.QueryRowContext(ctx, "SELECT DATABASE()").Scan(&database); err != nil || database != "harbor_test" {
		t.Fatal("unsafe test database")
	}
	if _, err = conn.ExecContext(ctx, "SET FOREIGN_KEY_CHECKS=0"); err != nil {
		t.Fatal(err)
	}
	for _, table := range []string{
		"local_notifications",
		"push_jobs",
		"outbox",
		"events",
		"audit_events",
		"device_receipts",
		"message_deletions",
		"messages",
		"files",
		"group_requests",
		"members",
		"conversations",
		"blocks",
		"friend_requests",
		"friendships",
		"sessions",
		"users",
	} {
		if _, err = conn.ExecContext(ctx, "TRUNCATE TABLE "+table); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = conn.ExecContext(ctx, "SET FOREIGN_KEY_CHECKS=1"); err != nil {
		t.Fatal(err)
	}
	conn.Close()

	t.Run("OutboxBatch", func(t *testing.T) { testOutboxBatch(t, s) })

	t.Run("FriendRequestsNewestFirstAcrossPages", func(t *testing.T) {
		recipient := user(t, s)
		other := user(t, s)
		const newest = "2026-01-02 03:04:05.123456"
		const older = "2026-01-01 03:04:05.123455"
		_, err := s.DB.Exec(`INSERT INTO friend_requests(sender_id,recipient_id,status,created_at)
			VALUES (1,?,'pending',?), (2,?,'accept',?), (3,?,'reject',?), (4,?,'pending',?)`,
			recipient.uid, newest, recipient.uid, older, recipient.uid, older, other.uid, newest)
		if err != nil {
			t.Fatal(err)
		}
		first := call(t, s, recipient, "friend.requests", ListFriendRequestsCommand{Limit: 2}).([]M)
		if len(first) != 2 || number(first[0]["sender_id"]) != 1 || str(first[0]["status"]) != "pending" ||
			number(first[1]["sender_id"]) != 3 || str(first[1]["status"]) != "reject" {
			t.Fatalf("unexpected first page: %v", first)
		}
		last := first[1]
		second := call(t, s, recipient, "friend.requests", ListFriendRequestsCommand{
			BeforeCreatedAt: last["created_at"].(time.Time).Format(time.RFC3339Nano),
			BeforeSenderID:  number(last["sender_id"]),
			Limit:           2,
		}).([]M)
		if len(second) != 1 || number(second[0]["sender_id"]) != 2 || str(second[0]["status"]) != "accept" {
			t.Fatalf("unexpected second page: %v", second)
		}
		fault(t, s, recipient, "friend.requests", ListFriendRequestsCommand{BeforeSenderID: 3}, 400)
	})

	t.Run("IdleSyncKeepsLiveAuthorizationAndCursor", func(t *testing.T) {
		var isolation string
		if err := s.DB.QueryRow("SELECT @@SESSION.transaction_isolation").Scan(&isolation); err != nil || isolation != "REPEATABLE-READ" {
			t.Fatal("authorized read connection has no consistent snapshot", isolation, err)
		}
		u := user(t, s)
		checkIdentity := func(u testUser, denied bool) {
			t.Helper()
			actor, err := s.Authenticate(ctx, u.access)
			if denied {
				var f *Fault
				if !errors.As(err, &f) || f.Status != 401 || actor.UserID != 0 || actor.SessionID != "" {
					t.Fatal("stale read identity accepted", err)
				}
			} else if err != nil || actor.UserID != u.uid || actor.SessionID != u.sid || !actor.Expires.After(time.Now()) {
				t.Fatal("live identity changed", actor, err)
			}
		}
		checkIdentity(u, false)
		initial := call(t, s, u, "sync.events", SyncEventsCommand{}).(M)
		cursor := number(initial["next_cursor"])
		empty := call(t, s, u, "sync.events", SyncEventsCommand{After: cursor}).(M)
		if len(empty["events"].([]M)) != 0 || number(empty["next_cursor"]) != cursor {
			t.Fatal("idle cursor changed", empty)
		}
		call(t, s, u, "user.update", UpdateProfileCommand{DisplayName: "updated idle user"})
		pending := call(t, s, u, "sync.events", SyncEventsCommand{After: cursor}).(M)
		if len(pending["events"].([]M)) != 1 || str(pending["events"].([]M)[0]["kind"]) != "profile.changed" {
			t.Fatal("pending event missing", pending)
		}
		cursor = number(pending["next_cursor"])
		if _, err := s.DB.Exec("UPDATE users SET event_floor=event_seq WHERE id=?", u.uid); err != nil {
			t.Fatal(err)
		}
		fault(t, s, u, "sync.events", SyncEventsCommand{After: cursor - 1}, 410)
		fault(t, s, u, "sync.events", SyncEventsCommand{After: cursor + 1}, 410)
		call(t, s, u, "sync.events", SyncEventsCommand{After: cursor})
		rotated := call(t, s, testUser{}, "auth.refresh", RefreshTokenCommand{RefreshToken: u.refresh}).(M)
		checkIdentity(u, true)
		fault(t, s, u, "sync.events", SyncEventsCommand{After: cursor}, 401)
		u.access = str(rotated["access_token"])
		checkIdentity(u, false)
		call(t, s, u, "sync.events", SyncEventsCommand{After: cursor})
		call(t, s, u, "device.revoke", RevokeDeviceCommand{SessionID: u.sid})
		checkIdentity(u, true)
		fault(t, s, u, "sync.events", SyncEventsCommand{After: cursor}, 401)
		fault(t, s, u, "message.get", GetMessageCommand{ConversationID: 0, Seq: 1}, 401)
		v := user(t, s)
		latest := call(t, s, v, "sync.events", SyncEventsCommand{}).(M)
		if _, err := s.DB.Exec("UPDATE sessions SET access_expires=UTC_TIMESTAMP(6)-INTERVAL 1 SECOND WHERE id=?", v.sid); err != nil {
			t.Fatal(err)
		}
		checkIdentity(v, true)
		fault(t, s, v, "sync.events", SyncEventsCommand{After: number(latest["next_cursor"])}, 401)
		fault(t, s, v, "message.get", GetMessageCommand{ConversationID: 0, Seq: 1}, 401)
	})

	t.Run("SQLParametersRoundTrip", func(t *testing.T) {
		a, b := user(t, s), user(t, s)
		cid := direct(t, s, a, b)
		text := "中文 🛟 ' \" \\ \x00 ; SELECT 'still message text' --"
		in := SendMessageCommand{ConversationID: cid, ClientMsgID: id(), Kind: "text", Text: text}
		ack := call(t, s, a, "message.send", in).(M)
		retry := call(t, s, a, "message.send", in).(M)
		if number(retry["message_id"]) != number(ack["message_id"]) || !flag(retry["duplicate"]) {
			t.Fatal("binary fingerprint did not survive parameter binding", ack, retry)
		}
		message := call(t, s, b, "message.get", GetMessageCommand{ConversationID: cid, Seq: number(ack["seq"])}).(M)
		if str(message["text"]) != text {
			t.Fatalf("message parameter changed: got %q, want %q", message["text"], text)
		}
	})

	t.Run("AuthRotationRevocationAndProfile", func(t *testing.T) {
		a := user(t, s)
		r := call(t, s, testUser{}, "auth.refresh", RefreshTokenCommand{RefreshToken: a.refresh}).(M)
		fault(t, s, a, "user.me", GetProfileCommand{}, 401)
		fault(t, s, testUser{}, "auth.refresh", RefreshTokenCommand{RefreshToken: a.refresh}, 401)
		a.access = str(r["access_token"])
		call(t, s, a, "user.update", UpdateProfileCommand{DisplayName: "Alice", Bio: "private profile"})
		call(t, s, a, "auth.logout", LogoutCommand{})
		fault(t, s, a, "user.me", GetProfileCommand{}, 401)
	})
	t.Run("ConcurrentDirectDedupAndBlock", func(t *testing.T) {
		a, b := user(t, s), user(t, s)
		befriend(t, s, a, b)
		ids := make(chan int64, 24)
		errs := make(chan error, 24)
		var wg sync.WaitGroup
		for i := 0; i < 24; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				r, e := s.CreateDirectConversation(ctx, a.access, CreateDirectConversationCommand{UserID: b.uid})
				if e != nil {
					errs <- e
					return
				}
				ids <- number(r.(M)["id"])
			}()
		}
		wg.Wait()
		close(ids)
		close(errs)
		for e := range errs {
			t.Error(e)
		}
		var cid int64
		for n := range ids {
			if cid != 0 && n != cid {
				t.Error("duplicate direct conversation")
			}
			cid = n
		}
		call(t, s, b, "block.set", SetBlockCommand{UserID: a.uid, Enabled: true})
		fault(t, s, a, "message.send", SendMessageCommand{ConversationID: cid, ClientMsgID: id(), Kind: "text", Text: "blocked"}, 403)
		call(t, s, a, "friend.delete", DeleteFriendCommand{UserID: b.uid})
		fault(t, s, a, "friend.request", RequestFriendCommand{UserID: b.uid}, 403)
		call(t, s, b, "block.set", SetBlockCommand{UserID: a.uid, Enabled: false})
		call(t, s, a, "friend.request", RequestFriendCommand{UserID: b.uid})
		call(t, s, b, "friend.respond", RespondFriendRequestCommand{UserID: a.uid, Decision: "reject"})
	})
	t.Run("ConcurrentIdempotencySequenceAndUnread", func(t *testing.T) {
		a, b, outsider := user(t, s), user(t, s), user(t, s)
		cid := direct(t, s, a, b)
		in := SendMessageCommand{ConversationID: cid, ClientMsgID: id(), Kind: "text", Text: "原子消息 hello"}
		var wg sync.WaitGroup
		errs := make(chan error, 40)
		seqs := make(chan int64, 40)
		for i := 0; i < 20; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				r, e := s.SendMessage(ctx, a.access, in)
				if e != nil {
					errs <- e
					return
				}
				seqs <- number(r.(M)["seq"])
			}()
		}
		wg.Wait()
		close(seqs)
		for n := range seqs {
			if n != 1 {
				t.Errorf("retry produced sequence %d", n)
			}
		}
		in.Text = "different"
		fault(t, s, a, "message.send", in, 409)
		seqs = make(chan int64, 20)
		for i := 0; i < 20; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				r, e := s.SendMessage(ctx, a.access, SendMessageCommand{ConversationID: cid, ClientMsgID: id(), Kind: "text", Text: "parallel"})
				if e != nil {
					errs <- e
					return
				}
				seqs <- number(r.(M)["seq"])
			}()
		}
		wg.Wait()
		close(seqs)
		close(errs)
		for e := range errs {
			t.Error(e)
		}
		nums := []int{}
		for n := range seqs {
			nums = append(nums, int(n))
		}
		sort.Ints(nums)
		if len(nums) != 20 {
			t.Fatal("lost concurrent sends")
		}
		for i, n := range nums {
			if n != i+2 {
				t.Error("sequence gap or duplicate", nums)
			}
		}
		conv := call(t, s, b, "conversation.get", GetConversationCommand{ConversationID: cid}).(M)
		if number(conv["unread"]) != 21 {
			t.Fatal("wrong unread", conv)
		}
		call(t, s, b, "receipt.read", MarkReadCommand{ConversationID: cid, Seq: 15})
		call(t, s, b, "receipt.read", MarkReadCommand{ConversationID: cid, Seq: 3})
		conv = call(t, s, b, "conversation.get", GetConversationCommand{ConversationID: cid}).(M)
		if number(conv["read_seq"]) != 15 || number(conv["unread"]) != 6 {
			t.Fatal("read cursor regressed", conv)
		}
		fault(t, s, b, "receipt.read", MarkReadCommand{ConversationID: cid, Seq: 999}, 400)
		fault(t, s, outsider, "message.history", ListMessagesCommand{ConversationID: cid}, 403)
		fault(t, s, outsider, "message.get", GetMessageCommand{ConversationID: cid, Seq: 1}, 403)
		fault(t, s, outsider, "message.search", SearchMessagesCommand{ConversationID: cid, Query: "hello"}, 403)
		found := call(t, s, b, "message.search", SearchMessagesCommand{ConversationID: cid, Query: "原子"}).([]M)
		if len(found) != 1 {
			t.Fatal("search failed")
		}
		call(t, s, b, "message.delete", DeleteMessageCommand{ConversationID: cid, Seq: 21})
		conv = call(t, s, b, "conversation.get", GetConversationCommand{ConversationID: cid}).(M)
		if number(conv["unread"]) != 5 {
			t.Fatal("personal deletion unread")
		}
		call(t, s, a, "message.get", GetMessageCommand{ConversationID: cid, Seq: 21})
		fault(t, s, b, "message.get", GetMessageCommand{ConversationID: cid, Seq: 21}, 404)
		call(t, s, b, "conversation.clear", ClearConversationCommand{ConversationID: cid})
		if len(call(t, s, b, "message.history", ListMessagesCommand{ConversationID: cid}).([]M)) != 0 {
			t.Fatal("clear not applied")
		}
		fault(t, s, b, "message.get", GetMessageCommand{ConversationID: cid, Seq: 1}, 404)
		call(t, s, a, "message.get", GetMessageCommand{ConversationID: cid, Seq: 1})
		if len(call(t, s, a, "message.history", ListMessagesCommand{ConversationID: cid}).([]M)) != 21 {
			t.Fatal("cleared another user's history")
		}
		fault(t, s, b, "receipt.read", MarkReadCommand{ConversationID: cid, Seq: 21}, 400)
	})
	t.Run("TransactionRollbackBeforeACK", func(t *testing.T) {
		a, b := user(t, s), user(t, s)
		cid := direct(t, s, a, b)
		var original int64
		if e := s.DB.QueryRow("SELECT event_seq FROM users WHERE id=?", a.uid).Scan(&original); e != nil {
			t.Fatal(e)
		}
		if _, e := s.DB.Exec("UPDATE users SET event_seq=9223372036854775807 WHERE id=?", a.uid); e != nil {
			t.Fatal(e)
		}
		_, e := s.SendMessage(ctx, a.access, SendMessageCommand{ConversationID: cid, ClientMsgID: "rollback", Kind: "text", Text: "must not commit"})
		if e == nil {
			t.Fatal("ACK returned despite event write failure")
		}
		if _, e := s.DB.Exec("UPDATE users SET event_seq=? WHERE id=?", original, a.uid); e != nil {
			t.Fatal(e)
		}
		var seq, count int64
		if e := s.DB.QueryRow("SELECT seq FROM conversations WHERE id=?", cid).Scan(&seq); e != nil {
			t.Fatal(e)
		}
		if e := s.DB.QueryRow("SELECT COUNT(*) FROM messages WHERE conversation_id=?", cid).Scan(&count); e != nil {
			t.Fatal(e)
		}
		if seq != 0 || count != 0 {
			t.Fatal("partial message transaction committed")
		}
	})
	t.Run("GroupRolesHistoryMentionsAndRemoval", func(t *testing.T) {
		owner, admin, member, late := user(t, s), user(t, s), user(t, s), user(t, s)
		befriend(t, s, owner, admin)
		befriend(t, s, owner, member)
		cid := number(call(t, s, owner, "group.create", CreateGroupCommand{Name: "group"}).(M)["id"])
		call(t, s, owner, "group.invite", InviteGroupMemberCommand{ConversationID: cid, UserID: admin.uid})
		call(t, s, owner, "group.invite", InviteGroupMemberCommand{ConversationID: cid, UserID: member.uid})
		call(t, s, owner, "group.role", UpdateGroupRoleCommand{ConversationID: cid, UserID: admin.uid, Role: "admin"})
		seq := send(t, s, owner, cid, "old history")
		call(t, s, late, "group.apply", ApplyToGroupCommand{ConversationID: cid})
		call(t, s, admin, "group.approve", RespondGroupApplicationCommand{ConversationID: cid, UserID: late.uid, Decision: "accept"})
		if len(call(t, s, late, "message.history", ListMessagesCommand{ConversationID: cid}).([]M)) != 0 {
			t.Fatal("new member saw old history")
		}
		fault(t, s, late, "message.get", GetMessageCommand{ConversationID: cid, Seq: seq}, 404)
		fault(t, s, late, "message.send", SendMessageCommand{ConversationID: cid, ClientMsgID: id(), Kind: "text", Text: "reply", ReplySeq: seq}, 400)
		fault(t, s, admin, "group.remove", RemoveGroupMemberCommand{ConversationID: cid, UserID: owner.uid}, 403)
		fault(t, s, member, "group.update", UpdateGroupCommand{ConversationID: cid, Name: "hijack"}, 403)
		fault(t, s, member, "message.send", SendMessageCommand{ConversationID: cid, ClientMsgID: id(), Kind: "text", Text: "ping", MentionAll: true}, 403)
		call(t, s, owner, "group.mute", MuteGroupCommand{ConversationID: cid, Enabled: true})
		fault(t, s, member, "message.send", SendMessageCommand{ConversationID: cid, ClientMsgID: id(), Kind: "text", Text: "muted"}, 403)
		send(t, s, admin, cid, "admin can speak")
		call(t, s, owner, "group.mute", MuteGroupCommand{ConversationID: cid, Enabled: false})
		call(t, s, admin, "group.member_mute", MuteGroupMemberCommand{ConversationID: cid, UserID: member.uid, Seconds: 60})
		fault(t, s, member, "message.send", SendMessageCommand{ConversationID: cid, ClientMsgID: id(), Kind: "text", Text: "muted"}, 403)
		call(t, s, admin, "group.member_mute", MuteGroupMemberCommand{ConversationID: cid, UserID: member.uid, Seconds: 0})
		seq = send(t, s, member, cid, "recalled by admin")
		call(t, s, admin, "message.recall", RecallMessageCommand{ConversationID: cid, Seq: seq})
		msg := call(t, s, late, "message.get", GetMessageCommand{ConversationID: cid, Seq: seq}).(M)
		if !flag(msg["recalled"]) || str(msg["text"]) != "" {
			t.Fatal("recall not applied")
		}
		call(t, s, admin, "group.remove", RemoveGroupMemberCommand{ConversationID: cid, UserID: late.uid})
		fault(t, s, late, "message.history", ListMessagesCommand{ConversationID: cid}, 403)
		fault(t, s, late, "message.get", GetMessageCommand{ConversationID: cid, Seq: seq}, 403)
		fault(t, s, late, "message.search", SearchMessagesCommand{ConversationID: cid, Query: "admin"}, 403)
		events := call(t, s, late, "sync.events", SyncEventsCommand{}).(M)["events"].([]M)
		found := false
		for _, ev := range events {
			if str(ev["kind"]) == "group.changed" {
				found = true
			}
		}
		if !found {
			t.Fatal("missing membership sync")
		}
		call(t, s, owner, "group.transfer", TransferGroupCommand{ConversationID: cid, UserID: admin.uid})
		call(t, s, owner, "group.leave", LeaveGroupCommand{ConversationID: cid})
		call(t, s, admin, "group.dissolve", DissolveGroupCommand{ConversationID: cid})
		fault(t, s, member, "message.history", ListMessagesCommand{ConversationID: cid}, 404)
		fault(t, s, member, "message.get", GetMessageCommand{ConversationID: cid, Seq: seq}, 404)
		fault(t, s, late, "message.get", GetMessageCommand{ConversationID: cid, Seq: seq}, 404)
	})
	t.Run("OutboxFailureRecoveryAndRetention", func(t *testing.T) {
		a, b := user(t, s), user(t, s)
		cid := direct(t, s, a, b)
		seq := send(t, s, a, cid, "durable despite kafka failure")
		bad := c
		bad.KafkaBrokers = "127.0.0.1:1"
		broken, e := Open(bad)
		if e != nil {
			t.Fatal(e)
		}
		defer broken.Close()
		if _, e = broken.WorkOutbox(ctx); e != nil {
			t.Fatal(e)
		}
		var failures int
		if e = s.DB.QueryRow("SELECT COUNT(*) FROM outbox WHERE attempts>0 AND last_error='kafka_publish_failed'").Scan(&failures); e != nil || failures == 0 {
			t.Fatal("failure not persisted", e)
		}
		call(t, s, b, "message.get", GetMessageCommand{ConversationID: cid, Seq: seq})
		ev := call(t, s, b, "sync.events", SyncEventsCommand{}).(M)
		if len(ev["events"].([]M)) == 0 {
			t.Fatal("no durable events")
		}
		_, e = s.DB.Exec("UPDATE outbox SET available_at=UTC_TIMESTAMP(6) WHERE status='pending'")
		if e != nil {
			t.Fatal(e)
		}
		for i := 0; i < 1000; i++ {
			worked, e := s.WorkOutbox(ctx)
			if e != nil {
				t.Fatal(e)
			}
			if !worked {
				break
			}
		}
		var state string
		if e = s.DB.QueryRow("SELECT status FROM outbox WHERE user_id=? ORDER BY event_seq DESC LIMIT 1", b.uid).Scan(&state); e != nil || state != "done" {
			t.Fatal("outbox not recovered", state, e)
		}
		_, e = s.DB.Exec("UPDATE events SET created_at=UTC_TIMESTAMP(6)-INTERVAL 31 DAY WHERE user_id=?", b.uid)
		if e != nil {
			t.Fatal(e)
		}
		if e = s.Cleanup(ctx); e != nil {
			t.Fatal(e)
		}
		fault(t, s, b, "sync.events", SyncEventsCommand{After: 0}, 410)
		snap := call(t, s, b, "sync.snapshot", SyncSnapshotCommand{}).(M)
		call(t, s, b, "sync.events", SyncEventsCommand{After: number(snap["cursor"])})
	})
	t.Run("FileOwnershipAccessContentAndCleanup", func(t *testing.T) {
		gateway, _ := testGateway(t, s, c, "files")
		if e = s.Objects.Ensure(ctx); e != nil {
			t.Fatal(e)
		}
		a, b, cuser := user(t, s), user(t, s), user(t, s)
		cid := direct(t, s, a, b)
		content := []byte("hello private file\n")
		r := call(t, s, a, "file.initiate", InitiateFileCommand{Name: "hello.txt", MIME: "text/plain", Size: int64(len(content))}).(M)
		fid := str(r["file_id"])
		if _, e = gateway.Upload(ctx, a.access, fid, bytes.NewReader(content)); e != nil {
			t.Fatal(e)
		}
		fault(t, s, b, "file.metadata", GetFileMetadataCommand{FileID: fid}, 403)
		fault(t, s, b, "message.send", SendMessageCommand{ConversationID: cid, ClientMsgID: id(), Kind: "file", FileID: fid}, 400)
		r = call(t, s, a, "message.send", SendMessageCommand{ConversationID: cid, ClientMsgID: id(), Kind: "file", FileID: fid}).(M)
		_, body, e := gateway.Download(ctx, b.access, fid)
		if e != nil {
			t.Fatal(e)
		}
		got, e := io.ReadAll(body)
		body.Close()
		if e != nil || !bytes.Equal(got, content) {
			t.Fatal("download mismatch")
		}
		fault(t, s, cuser, "file.metadata", GetFileMetadataCommand{FileID: fid}, 403)
		call(t, s, a, "message.recall", RecallMessageCommand{ConversationID: cid, Seq: number(r["seq"])})
		fault(t, s, b, "file.metadata", GetFileMetadataCommand{FileID: fid}, 403)

		// Actual PNG and WAV bytes exercise image/avatar/voice MIME validation.
		var pngBytes bytes.Buffer
		if err := png.Encode(&pngBytes, image.NewRGBA(image.Rect(0, 0, 2, 2))); err != nil {
			t.Fatal(err)
		}
		imageID := str(call(t, s, a, "file.initiate", InitiateFileCommand{Name: "avatar.png", MIME: "image/png", Size: int64(pngBytes.Len())}).(M)["file_id"])
		if _, err := gateway.Upload(ctx, a.access, imageID, bytes.NewReader(pngBytes.Bytes())); err != nil {
			t.Fatal(err)
		}
		call(t, s, a, "user.update", UpdateProfileCommand{DisplayName: "Avatar owner", AvatarID: imageID})
		call(t, s, cuser, "file.metadata", GetFileMetadataCommand{FileID: imageID})
		imageSeq := number(call(t, s, a, "message.send", SendMessageCommand{ConversationID: cid, ClientMsgID: id(), Kind: "image", FileID: imageID, Mentions: []int64{b.uid}}).(M)["seq"])
		reply := call(t, s, b, "message.send", SendMessageCommand{ConversationID: cid, ClientMsgID: id(), Kind: "text", Text: "quoted", ReplySeq: imageSeq, Mentions: []int64{a.uid}}).(M)
		msg := call(t, s, b, "message.get", GetMessageCommand{ConversationID: cid, Seq: number(reply["seq"])}).(M)
		if number(msg["reply_seq"]) != imageSeq || len(msg["mentions"].([]int64)) != 1 {
			t.Fatal("reply/mentions mismatch")
		}
		wav := make([]byte, 52)
		copy(wav, "RIFF")
		binary.LittleEndian.PutUint32(wav[4:8], 44)
		copy(wav[8:], "WAVEfmt ")
		binary.LittleEndian.PutUint32(wav[16:20], 16)
		binary.LittleEndian.PutUint16(wav[20:22], 1)
		binary.LittleEndian.PutUint16(wav[22:24], 1)
		binary.LittleEndian.PutUint32(wav[24:28], 8000)
		binary.LittleEndian.PutUint32(wav[28:32], 16000)
		binary.LittleEndian.PutUint16(wav[32:34], 2)
		binary.LittleEndian.PutUint16(wav[34:36], 16)
		copy(wav[36:], "data")
		binary.LittleEndian.PutUint32(wav[40:44], 8)
		voiceID := str(call(t, s, a, "file.initiate", InitiateFileCommand{Name: "voice.wav", MIME: "audio/wave", Size: int64(len(wav))}).(M)["file_id"])
		if _, err := gateway.Upload(ctx, a.access, voiceID, bytes.NewReader(wav)); err != nil {
			t.Fatal(err)
		}
		call(t, s, a, "message.send", SendMessageCommand{ConversationID: cid, ClientMsgID: id(), Kind: "voice", FileID: voiceID})
		fault(t, s, a, "file.initiate", InitiateFileCommand{Name: "oversize.bin", MIME: "application/octet-stream", Size: 21 << 20}, 400)
		bad := str(call(t, s, a, "file.initiate", InitiateFileCommand{Name: "fake.png", MIME: "image/png", Size: 5}).(M)["file_id"])
		if _, e = gateway.Upload(ctx, a.access, bad, strings.NewReader("hello")); e == nil {
			t.Fatal("spoofed image accepted")
		}
		if _, e = gateway.Upload(ctx, b.access, bad, strings.NewReader("hello")); e == nil {
			t.Fatal("another user uploaded file")
		}
		_, e = s.DB.Exec("UPDATE files SET created_at=UTC_TIMESTAMP(6)-INTERVAL 2 DAY WHERE id IN (?,?)", fid, bad)
		if e != nil {
			t.Fatal(e)
		}
		if e = s.CleanupFiles(ctx); e != nil {
			t.Fatal(e)
		}
		fault(t, s, a, "file.metadata", GetFileMetadataCommand{FileID: fid}, 404)
	})
	t.Run("PersistentNotificationDedupRetryInvalid", func(t *testing.T) {
		a, b := user(t, s), user(t, s)
		cid := direct(t, s, a, b)
		call(t, s, b, "device.push", UpdatePushTokenCommand{PushToken: "local-device"})
		seq := send(t, s, a, cid, "notify")
		p := LocalProvider{DB: s.DB}
		for i := 0; i < 100; i++ {
			ok, e := s.WorkPush(ctx, p)
			if e != nil {
				t.Fatal(e)
			}
			if !ok {
				break
			}
		}
		rows := call(t, s, b, "notification.list", ListNotificationsCommand{}).([]M)
		if len(rows) != 1 || number(rows[0]["message_seq"]) != seq {
			t.Fatal("local notification missing", rows)
		}
		n := Notification{JobID: number(rows[0]["job_id"]), SessionID: b.sid, Token: "local-device", ConversationID: cid, Seq: seq}
		if e = p.Send(ctx, n); e != nil {
			t.Fatal(e)
		}
		if len(call(t, s, b, "notification.list", ListNotificationsCommand{}).([]M)) != 1 {
			t.Fatal("duplicate notification")
		}
		call(t, s, b, "device.push", UpdatePushTokenCommand{PushToken: "retry"})
		send(t, s, a, cid, "transient")
		if _, e = s.WorkPush(ctx, p); e != nil {
			t.Fatal(e)
		}
		var attempts int
		if e = s.DB.QueryRow("SELECT attempts FROM push_jobs WHERE session_id=? ORDER BY id DESC LIMIT 1", b.sid).Scan(&attempts); e != nil || attempts != 1 {
			t.Fatal("retry missing", attempts, e)
		}

		if _, e = s.DB.Exec("UPDATE push_jobs SET attempts=7,available_at=UTC_TIMESTAMP(6) WHERE session_id=? AND status='pending'", b.sid); e != nil {
			t.Fatal(e)
		}
		if _, e = s.WorkPush(ctx, p); e != nil {
			t.Fatal(e)
		}
		var terminal string
		if e = s.DB.QueryRow("SELECT status FROM push_jobs WHERE session_id=? ORDER BY id DESC LIMIT 1", b.sid).Scan(&terminal); e != nil || terminal != "failed" {
			t.Fatal("retry exhaustion not recorded", terminal, e)
		}
		call(t, s, b, "device.push", UpdatePushTokenCommand{PushToken: "invalid"})
		send(t, s, a, cid, "invalid")
		if _, e = s.WorkPush(ctx, p); e != nil {
			t.Fatal(e)
		}
		var disabled bool
		if e = s.DB.QueryRow("SELECT push_disabled FROM sessions WHERE id=?", b.sid).Scan(&disabled); e != nil || !disabled {
			t.Fatal("invalid device not disabled", e)
		}
	})

	t.Run("ConversationSettingsPaginationPresenceAndRecallWindow", func(t *testing.T) {
		a, b, other := user(t, s), user(t, s), user(t, s)
		cid := direct(t, s, a, b)
		call(t, s, a, "friend.remark", UpdateFriendRemarkCommand{UserID: b.uid, Remark: "teammate"})
		friends := call(t, s, a, "friend.list", ListFriendsCommand{}).([]M)
		if len(friends) != 1 || str(friends[0]["remark"]) != "teammate" {
			t.Fatal("friend remark")
		}
		online := call(t, s, a, "presence.get", GetPresenceCommand{UserID: b.uid}).(M)
		if flag(online["online"]) {
			t.Fatal("offline user reported online")
		}
		fault(t, s, other, "presence.get", GetPresenceCommand{UserID: b.uid}, 403)
		yes := true
		call(t, s, b, "conversation.settings", UpdateConversationSettingsCommand{ConversationID: cid, Pinned: &yes, DND: &yes, Hidden: &yes})
		if len(call(t, s, b, "conversation.list", ListConversationsCommand{}).(ConversationPage).Items) != 0 {
			t.Fatal("hidden conversation listed")
		}
		for i := 0; i < 3; i++ {
			send(t, s, a, cid, "pagination")
		}
		list := call(t, s, b, "conversation.list", ListConversationsCommand{}).(ConversationPage).Items
		if len(list) != 1 || !flag(list[0]["pinned"]) || !flag(list[0]["dnd"]) {
			t.Fatal("settings not retained or new message failed to unhide")
		}
		page := call(t, s, b, "message.history", ListMessagesCommand{ConversationID: cid, Limit: 2}).([]M)
		next := call(t, s, b, "message.history", ListMessagesCommand{ConversationID: cid, Before: number(page[1]["seq"]), Limit: 2}).([]M)
		if len(page) != 2 || len(next) != 1 || number(next[0]["seq"]) != 1 {
			t.Fatal("history pagination overlap")
		}
		if _, e := s.DB.Exec("UPDATE messages SET created_at=UTC_TIMESTAMP(6)-INTERVAL 5 MINUTE WHERE conversation_id=? AND seq=1", cid); e != nil {
			t.Fatal(e)
		}
		fault(t, s, a, "message.recall", RecallMessageCommand{ConversationID: cid, Seq: 1}, 409)
		fault(t, s, b, "message.recall", RecallMessageCommand{ConversationID: cid, Seq: 2}, 403)
		if len(call(t, s, a, "device.list", ListDevicesCommand{}).([]M)) == 0 {
			t.Fatal("devices missing")
		}
		r := call(t, s, a, "user.search", SearchUsersCommand{Query: b.username}).([]M)
		if len(r) != 1 || r[0]["password_hash"] != nil || r[0]["bio"] != nil {
			t.Fatal("search exposure")
		}
	})
	t.Run("HTTPValidationAndLoginRateLimit", func(t *testing.T) {
		cx, stop := context.WithCancel(ctx)
		defer stop()
		gateway, _ := testGateway(t, s, c, "http-validation")
		handler, hub := gateway.Handler(cx)
		srv := httptest.NewServer(handler)
		defer srv.Close()
		defer hub.Shutdown()
		a := user(t, s)
		f := request(t, srv.URL, "POST", "/v1/files", a.access, M{"name": "http.txt", "mime": "text/plain", "size": 5}, 200)["data"].(map[string]any)
		reqUp, _ := http.NewRequest("PUT", srv.URL+str(f["upload_path"]), strings.NewReader("hello"))
		reqUp.Header.Set("Authorization", "Bearer "+a.access)
		resUp, errUp := http.DefaultClient.Do(reqUp)
		if errUp != nil {
			t.Fatal(errUp)
		}
		resUp.Body.Close()
		if resUp.StatusCode != 200 {
			t.Fatal("HTTP upload failed", resUp.StatusCode)
		}
		reqDown, _ := http.NewRequest("GET", srv.URL+str(f["upload_path"]), nil)
		reqDown.Header.Set("Authorization", "Bearer "+a.access)
		resDown, errDown := http.DefaultClient.Do(reqDown)
		if errDown != nil {
			t.Fatal(errDown)
		}
		raw, errDown := io.ReadAll(resDown.Body)
		resDown.Body.Close()
		if errDown != nil || string(raw) != "hello" || resDown.StatusCode != 200 || !strings.HasPrefix(resDown.Header.Get("Content-Disposition"), "attachment") {
			t.Fatal("HTTP download failed")
		}
		request(t, srv.URL, "GET", "/readyz", "", nil, 200)
		request(t, srv.URL, "PATCH", "/v1/users/me", a.access, M{"display_name": "x", "sender_id": a.uid}, 400)
		request(t, srv.URL, "GET", "/v1/conversations?after=bad", a.access, nil, 400)
		name := "missing_" + id()[:12]
		for i := 0; i < 10; i++ {
			request(t, srv.URL, "POST", "/v1/auth/login", "", M{"username": name, "password": "wrong-password-long", "device_id": "test", "device_name": "test"}, 401)
		}
		request(t, srv.URL, "POST", "/v1/auth/login", "", M{"username": name, "password": "wrong-password-long", "device_id": "test", "device_name": "test"}, 429)
		req, _ := http.NewRequest("GET", srv.URL+"/v1/users/me", nil)
		req.Header.Set("Origin", "https://evil.invalid")
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != 403 {
			t.Fatal("CORS allowed foreign origin")
		}
	})
	t.Run("SQLBatchEvents", func(t *testing.T) { testSQLBatchEvents(t, s) })
	t.Run("V2Improvements", func(t *testing.T) { testImprovements(t, s) })
	t.Run("PythonAssistant", func(t *testing.T) { testPythonAssistant(t, s, c) })
	if distributedEnabled() {
		t.Run("KafkaGRPC", func(t *testing.T) { testDistributed(t, c) })
	}
	t.Run("HTTPWebSocketMultiInstanceAndRecovery", func(t *testing.T) { testRealtime(t, s, c) })
}

func request(t *testing.T, base, method, path, access string, body any, status int) M {
	t.Helper()
	var rdr io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rdr = bytes.NewReader(b)
	}
	req, e := http.NewRequest(method, base+path, rdr)
	if e != nil {
		t.Fatal(e)
	}
	if access != "" {
		req.Header.Set("Authorization", "Bearer "+access)
	}
	req.Header.Set("Content-Type", "application/json")
	res, e := http.DefaultClient.Do(req)
	if e != nil {
		t.Fatal(e)
	}
	defer res.Body.Close()
	var out M
	if e = json.NewDecoder(res.Body).Decode(&out); e != nil {
		t.Fatal(e)
	}
	if res.StatusCode != status {
		t.Fatalf("%s %s expected %d got %d %v", method, path, status, res.StatusCode, out)
	}
	return out
}

func ws(t *testing.T, base string, u testUser, after int64) *websocket.Conn {
	t.Helper()
	c, _, e := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(base, "http")+"/v1/ws", nil)
	if e != nil {
		t.Fatal(e)
	}
	if e = c.WriteJSON(Envelope{Version: 1, Op: "auth", RequestID: "auth", AccessToken: u.access, After: after}); e != nil {
		t.Fatal(e)
	}
	_ = c.SetReadDeadline(time.Now().Add(8 * time.Second))
	var r M
	if e = c.ReadJSON(&r); e != nil || str(r["type"]) != "ack" {
		t.Fatal("ws auth", r, e)
	}
	return c
}

func readUntil(t *testing.T, c *websocket.Conn, fn func(M) bool) M {
	t.Helper()
	_ = c.SetReadDeadline(time.Now().Add(8 * time.Second))
	for {
		var m M
		if e := c.ReadJSON(&m); e != nil {
			t.Fatal("ws read", e)
		}
		if fn(m) {
			return m
		}
	}
}

func eventKind(kind string) func(M) bool {
	return func(m M) bool {
		ev, _ := m["event"].(map[string]any)
		return str(m["type"]) == "event" && str(ev["kind"]) == kind
	}
}

func testRealtime(t *testing.T, s *Service, c Config) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	gateway, c := testGateway(t, s, c, "realtime-one")
	h1, hub1 := gateway.Handler(ctx)
	api1 := httptest.NewServer(h1)
	defer api1.Close()
	defer hub1.Shutdown()
	c2 := c
	if c2.KafkaGroup != "" {
		c2.KafkaGroup += "-second"
	}
	s2, e := OpenGateway(c2)
	if e != nil {
		t.Fatal(e)
	}
	defer s2.Close()
	h2, hub2 := s2.Handler(ctx)
	api2 := httptest.NewServer(h2)
	defer api2.Close()
	defer hub2.Shutdown()
	a, b, outsider := user(t, s), user(t, s), user(t, s)
	cid := direct(t, s, a, b)
	br := call(t, s, testUser{}, "auth.login", LoginCommand{Username: b.username, Password: "correct-horse-battery", DeviceID: "two", DeviceName: "second"}).(M)
	b2 := b
	b2.access = str(br["access_token"])
	b2.sid = str(br["session_id"])
	wb := ws(t, api2.URL, b, 0)
	defer wb.Close()
	wb2 := ws(t, api1.URL, b2, 0)
	defer wb2.Close()
	wa := ws(t, api1.URL, a, 0)
	defer wa.Close()
	workerCtx, workerCancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = s.RunWorker(workerCtx, LocalProvider{DB: s.DB})
	}()
	defer func() {
		workerCancel()
		<-done
	}()
	if e = wa.WriteJSON(Envelope{
		Version:   1,
		RequestID: "send",
		Op:        "message.send",
		Data:      rawCommand(t, SendMessageCommand{ConversationID: cid, ClientMsgID: "ws-id", Kind: "text", Text: "cross instance"}),
	}); e != nil {
		t.Fatal(e)
	}
	ack := readUntil(t, wa, func(m M) bool { return str(m["request_id"]) == "send" })
	if str(ack["type"]) != "ack" {
		t.Fatal(ack)
	}
	ev := readUntil(t, wb, eventKind("message.created"))
	readUntil(t, wb2, eventKind("message.created"))
	if s.kafka != nil {
		eventually(t, func() bool {
			first, second := new(dto.Metric), new(dto.Metric)
			_ = gateway.Metrics.KafkaConsumed.Write(first)
			_ = s2.Metrics.KafkaConsumed.Write(second)
			return first.GetCounter().GetValue() > 0 && second.GetCounter().GetValue() > 0
		})
	}

	// Removed operations must be rejected rather than acknowledged or broadcast.
	if e = wa.WriteJSON(Envelope{Version: 1, RequestID: "typing-removed", Op: "typing", Data: rawCommand(t, M{"conversation_id": cid})}); e != nil {
		t.Fatal(e)
	}
	rejected := readUntil(t, wa, func(m M) bool { return str(m["request_id"]) == "typing-removed" })
	if str(rejected["type"]) != "error" || str(rejected["error"].(map[string]any)["code"]) != "unknown_operation" {
		t.Fatal("removed typing operation accepted", rejected)
	}
	cursor := number(ev["event_id"])
	request(t, api1.URL, "POST", fmt.Sprintf("/v1/conversations/%d/read", cid), b.access, M{"seq": 1}, 200)
	readUntil(t, wb2, eventKind("receipt.changed"))
	// Duplicate hints must not invent another durable event.
	_ = s.kafka.Publish(ctx, b.uid, cursor)
	countBefore := call(t, s, b, "sync.events", SyncEventsCommand{After: cursor}).(M)["high_watermark"]
	_ = s.kafka.Publish(ctx, b.uid, cursor)
	countAfter := call(t, s, b, "sync.events", SyncEventsCommand{After: cursor}).(M)["high_watermark"]
	if number(countBefore) != number(countAfter) {
		t.Fatal("duplicate hint mutated durable events")
	}
	wb.Close()
	hub2.Shutdown()
	api2.Close()
	seq := send(t, s, a, cid, "offline after node exit")
	call(t, s, a, "message.recall", RecallMessageCommand{ConversationID: cid, Seq: seq})
	reconnected := ws(t, api1.URL, b, cursor)
	defer reconnected.Close()
	readUntil(t, reconnected, eventKind("message.recalled"))
	request(t, api1.URL, "GET", fmt.Sprintf("/v1/conversations/%d/messages", cid), outsider.access, nil, 403)
	// HTTP and WS enforce the same changing group membership.
	gid := number(call(t, s, a, "group.create", CreateGroupCommand{Name: "ws permissions"}).(M)["id"])
	call(t, s, a, "group.invite", InviteGroupMemberCommand{ConversationID: gid, UserID: b.uid})
	call(t, s, a, "group.remove", RemoveGroupMemberCommand{ConversationID: gid, UserID: b.uid})
	_ = wb2.WriteJSON(Envelope{
		Version:   1,
		RequestID: "removed",
		Op:        "message.send",
		Data:      rawCommand(t, SendMessageCommand{ConversationID: gid, ClientMsgID: id(), Kind: "text", Text: "denied"}),
	})
	denied := readUntil(t, wb2, func(m M) bool { return str(m["request_id"]) == "removed" })
	if str(denied["type"]) != "error" {
		t.Fatal("removed websocket member can send")
	}
	// Deterministic backpressure exercises real connection closure without relying on kernel buffer sizes.
	slowConn, _, e := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(api1.URL, "http")+"/v1/ws", nil)
	if e != nil {
		t.Fatal(e)
	}
	slowCtx, slowCancel := context.WithCancel(ctx)
	slow := &socket{conn: slowConn, ctx: slowCtx, cancel: slowCancel, send: make(chan any, 1)}
	if !hub1.enqueue(slow, M{"first": true}) || hub1.enqueue(slow, M{"second": true}) {
		t.Fatal("queue did not enforce bound")
	}
	select {
	case <-slowCtx.Done():
	default:
		t.Fatal("slow socket not cancelled")
	}
	slowConn.Close()
	// Authenticated frame limit and origin checks.
	huge := ws(t, api1.URL, a, 0)
	_ = huge.WriteMessage(websocket.TextMessage, bytes.Repeat([]byte("x"), 70000))
	_ = huge.SetReadDeadline(time.Now().Add(2 * time.Second))
	for {
		_, _, e = huge.ReadMessage()
		if e != nil {
			break
		}
	}
	huge.Close()
	_, resp, e := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(api1.URL, "http")+"/v1/ws", http.Header{"Origin": []string{"https://evil.invalid"}})
	if e == nil || resp.StatusCode != 403 {
		t.Fatal("bad origin accepted")
	}
	for i := 0; i < 2; i++ {
		if e = gateway.Rate(ctx, "test-"+a.username, 2, time.Minute); e != nil {
			t.Fatal(e)
		}
	}
	if e = gateway.Rate(ctx, "test-"+a.username, 2, time.Minute); e == nil {
		t.Fatal("rate limit not enforced")
	}
	call(t, s, b, "device.revoke", RevokeDeviceCommand{SessionID: b2.sid})
	_ = wb2.SetReadDeadline(time.Now().Add(3 * time.Second))
	for {
		_, _, e = wb2.ReadMessage()
		if e != nil {
			break
		}
	}
	fault(t, s, b2, "user.me", GetProfileCommand{}, 401)
	// Expiration is checked by the idle connection's periodic session revalidation.
	_, e = s.DB.Exec("UPDATE sessions SET access_expires=UTC_TIMESTAMP(6)-INTERVAL 1 SECOND WHERE id=?", a.sid)
	if e != nil {
		t.Fatal(e)
	}
	_ = wa.SetReadDeadline(time.Now().Add(3 * time.Second))
	for {
		_, _, e = wa.ReadMessage()
		if e != nil {
			break
		}
	}
	var read int64
	if e = s.DB.QueryRow("SELECT read_seq FROM members WHERE conversation_id=? AND user_id=?", cid, b.uid).Scan(&read); e != nil || read != 1 {
		t.Fatal("read state mismatch", e)
	}
	var deviceRead int64
	if e = s.DB.QueryRow("SELECT delivered_seq FROM device_receipts WHERE conversation_id=? AND session_id=?", cid, b.sid).Scan(&deviceRead); e != nil || deviceRead != 1 {
		t.Fatal("device receipt missing", e)
	}
}

// All HTTP/WS tests use the one production topology: Gateway -> TCP gRPC -> Service.
func testGateway(t *testing.T, s *Service, c Config, group string) (*Gateway, Config) {
	t.Helper()
	applyTestClientTLS(t, &c)
	s.Config.GRPCCA, s.Config.GRPCCert, s.Config.GRPCKey = c.GRPCCA, c.GRPCCert, c.GRPCKey
	server, err := s.NewRPCServer()
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		listener.Close()
		<-done
	})
	c.GRPCBackend = listener.Addr().String()
	c.KafkaGroup = group
	c.DSN = ""
	g, err := OpenGateway(c)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(g.Close)
	return g, c
}

// Tests may exercise the same JSON contract as the two protocol adapters, while
// production HTTP and service code call the statically typed methods directly.
func executeTestOperation(ctx context.Context, target operationTarget, access, op string, command any) (any, error) {
	raw, err := json.Marshal(command)
	if err != nil {
		return nil, err
	}
	return dispatchOperation(ctx, target, access, op, raw)
}
func rawCommand(t *testing.T, command any) json.RawMessage {
	t.Helper()
	raw, err := json.Marshal(command)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}
