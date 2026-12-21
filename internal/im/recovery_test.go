package im

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"io"
	"os"
	"testing"
)

// The client keeps its session, last acknowledged cursor and expected digest
// outside the two stores being restored. The file lives in a private temp dir.
type recoveryClient struct {
	Member, Outsider                       string
	Conversation, Cursor, TextSeq, FileSeq int64
	FileID, Text                           string
	Digest                                 [sha256.Size]byte
}

func TestRecovery(t *testing.T) {
	phase := os.Getenv("HARBOR_RECOVERY_PHASE")
	if phase == "" {
		t.Skip("run make recovery with disposable stores")
	}
	cfg := LoadConfig()
	s, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ctx := context.Background()
	g, _ := testGateway(t, s, cfg, "recovery")
	path := os.Getenv("HARBOR_RECOVERY_CLIENT")
	var client recoveryClient
	switch phase {
	case "seed":
		if err := s.Migrate(ctx); err != nil {
			t.Fatal(err)
		}
		if err := s.Objects.Ensure(ctx); err != nil {
			t.Fatal(err)
		}
		a, b, outsider := user(t, s), user(t, s), user(t, s)
		client.Member, client.Outsider = b.access, outsider.access
		client.Conversation = direct(t, s, a, b)
		client.Cursor = number(call(t, s, b, "sync.events", SyncEventsCommand{}).(M)["next_cursor"])
		client.Text = "restore " + id()
		client.TextSeq = send(t, s, a, client.Conversation, client.Text)
		content := []byte("private attachment " + id())
		client.Digest = sha256.Sum256(content)
		f := call(t, s, a, "file.initiate", InitiateFileCommand{Name: "restore.txt", MIME: "text/plain", Size: int64(len(content))}).(M)
		client.FileID = str(f["file_id"])
		if _, err := g.Upload(ctx, a.access, client.FileID, bytes.NewReader(content)); err != nil {
			t.Fatal(err)
		}
		client.FileSeq = number(call(t, s, a, "message.send", SendMessageCommand{ConversationID: client.Conversation, ClientMsgID: id(), Kind: "file", FileID: client.FileID}).(M)["seq"])
		raw, err := json.Marshal(client)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, raw, 0600); err != nil {
			t.Fatal(err)
		}
	case "verify":
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(raw, &client); err != nil {
			t.Fatal(err)
		}
		b, other := testUser{access: client.Member}, testUser{access: client.Outsider}
		cursor := client.Cursor
		for _, seq := range []int64{client.TextSeq, client.FileSeq} {
			page := call(t, s, b, "sync.events", SyncEventsCommand{After: cursor, Limit: 1}).(M)
			events := page["events"].([]M)
			if len(events) != 1 || str(events[0]["kind"]) != "message.created" || number(events[0]["event_id"]) != cursor+1 {
				t.Fatal("missing offline event")
			}
			data := events[0]["data"].(M)
			if number(data["conversation_id"]) != client.Conversation || number(data["seq"]) != seq {
				t.Fatal("offline event points to wrong message")
			}
			cursor = number(page["next_cursor"])
			cmd := GetMessageCommand{ConversationID: client.Conversation, Seq: seq}
			msg := call(t, s, b, "message.get", cmd).(M)
			if seq == client.TextSeq && str(msg["text"]) != client.Text || seq == client.FileSeq && str(msg["file_id"]) != client.FileID {
				t.Fatal("restored message mismatch")
			}
			fault(t, s, other, "message.get", cmd, 403)
		}
		page := call(t, s, b, "sync.events", SyncEventsCommand{After: cursor}).(M)
		if len(page["events"].([]M)) != 0 || number(page["next_cursor"]) != cursor {
			t.Fatal("unexpected replay after catch-up")
		}
		fault(t, g, other, "file.download", AuthorizeFileDownloadCommand{FileID: client.FileID}, 403)
		_, body, err := g.Download(ctx, b.access, client.FileID)
		if err != nil {
			t.Fatal(err)
		}
		defer body.Close()
		content, err := io.ReadAll(body)
		if err != nil || sha256.Sum256(content) != client.Digest {
			t.Fatal("attachment SHA-256 mismatch")
		}
	default:
		t.Fatal("unknown recovery phase")
	}
}
