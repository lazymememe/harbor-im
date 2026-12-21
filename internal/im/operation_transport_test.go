package im

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
)

type typedCommandCapture struct {
	operationTarget
	called  string
	command any
}

func (c *typedCommandCapture) Login(_ context.Context, command LoginCommand) (any, error) {
	c.called = "login"
	c.command = command
	return M{"ok": true}, nil
}
func (c *typedCommandCapture) SendMessage(_ context.Context, _ string, command SendMessageCommand) (any, error) {
	c.called = "send"
	c.command = command
	return M{"ok": true}, nil
}
func (c *typedCommandCapture) SyncEvents(_ context.Context, _ string, command SyncEventsCommand) (any, error) {
	c.called = "sync"
	c.command = command
	return M{"ok": true}, nil
}
func (c *typedCommandCapture) GetMessage(_ context.Context, _ string, command GetMessageCommand) (any, error) {
	c.called = "get"
	c.command = command
	return M{"ok": true}, nil
}
func (c *typedCommandCapture) UpdateConversationSettings(_ context.Context, _ string, command UpdateConversationSettingsCommand) (any, error) {
	c.called = "settings"
	c.command = command
	return M{"ok": true}, nil
}

func TestProtocolDispatchUsesOperationSpecificCommands(t *testing.T) {
	no := false
	for _, tc := range []struct {
		op, body, method string
		want             any
	}{
		{"auth.login", `{"username":"alice","password":"secret","device_id":"phone","device_name":"Phone"}`, "login", LoginCommand{Username: "alice", Password: "secret", DeviceID: "phone", DeviceName: "Phone"}},
		{"message.send", `{"conversation_id":8,"client_msg_id":"device-1","kind":"text","text":"hello"}`, "send", SendMessageCommand{ConversationID: 8, ClientMsgID: "device-1", Kind: "text", Text: "hello"}},
		{"sync.events", `{"after":9007199254740993,"limit":200}`, "sync", SyncEventsCommand{After: 9007199254740993, Limit: 200}},
		{"conversation.settings", `{"conversation_id":8,"dnd":false}`, "settings", UpdateConversationSettingsCommand{ConversationID: 8, DND: &no}},
	} {
		t.Run(tc.op, func(t *testing.T) {
			target := &typedCommandCapture{}
			if _, err := dispatchOperation(context.Background(), target, "access", tc.op, json.RawMessage(tc.body)); err != nil {
				t.Fatal(err)
			}
			if target.called != tc.method || !reflect.DeepEqual(target.command, tc.want) {
				t.Fatalf("wrong dispatch: %s %+v", target.called, target.command)
			}
		})
	}
}

func TestProtocolRejectsCrossOperationAndIdentityFields(t *testing.T) {
	for _, tc := range []struct{ op, body string }{
		{"auth.login", `{"username":"alice","text":"foreign message field"}`},
		{"message.send", `{"conversation_id":8,"username":"foreign login field"}`},
		{"message.get", `{"conversation_id":8,"seq":1,"user_id":12}`},
		{"message.send", `{"conversation_id":8,"sender_id":12}`},
		{"sync.events", `{"after":9223372036854775808}`},
		{"sync.events", `{"after":1} {}`},
		{"sync.events", `null`},
		{"sync.events", `[]`},
		{"sync.events", strings.Repeat(" ", maxJSONBody+1)},
	} {
		t.Run(tc.op+"/"+tc.body[:min(len(tc.body), 30)], func(t *testing.T) {
			target := &typedCommandCapture{}
			_, err := dispatchOperation(context.Background(), target, "access", tc.op, json.RawMessage(tc.body))
			if !errors.Is(err, errInvalidCommand) || target.called != "" {
				t.Fatalf("invalid command reached business method: %s %v", target.called, err)
			}
		})
	}
}
