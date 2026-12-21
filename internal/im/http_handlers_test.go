package im

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"

	pb "harbor-im/api/rpc"
)

type httpCaptureBusiness struct {
	pb.BusinessClient
	operation, access string
	input             json.RawMessage
	calls             int
}

func (b *httpCaptureBusiness) Execute(_ context.Context, req *pb.ExecuteRequest, _ ...grpc.CallOption) (*pb.ExecuteResponse, error) {
	b.calls++
	b.operation, b.access = req.Operation, req.AccessToken
	b.input = append(json.RawMessage(nil), req.InputJson...)
	return &pb.ExecuteResponse{ResultJson: []byte(`{"updated":true}`)}, nil
}

func (b *httpCaptureBusiness) SendMessage(_ context.Context, req *pb.SendMessageRequest, _ ...grpc.CallOption) (*pb.SendMessageResponse, error) {
	b.calls++
	b.operation, b.access = "message.send", req.AccessToken
	b.input, _ = json.Marshal(SendMessageCommand{
		ConversationID: req.ConversationId,
		ClientMsgID:    req.ClientMsgId,
		Kind:           req.Kind,
		Text:           req.Text,
		FileID:         req.FileId,
		ReplySeq:       req.ReplySeq,
		Mentions:       req.Mentions,
		MentionAll:     req.MentionAll,
	})
	return &pb.SendMessageResponse{Status: "server_received", ConversationId: req.ConversationId, Seq: 4, MessageId: 9}, nil
}

func (b *httpCaptureBusiness) SyncEvents(_ context.Context, req *pb.SyncEventsRequest, _ ...grpc.CallOption) (*pb.SyncEventsResponse, error) {
	b.calls++
	b.operation, b.access = "sync.events", req.AccessToken
	b.input, _ = json.Marshal(SyncEventsCommand{After: req.After, Limit: req.Limit})
	return &pb.SyncEventsResponse{NextCursor: req.After, HighWatermark: req.After}, nil
}

func (b *httpCaptureBusiness) Authenticate(context.Context, *pb.AuthenticateRequest, ...grpc.CallOption) (*pb.AuthenticateResponse, error) {
	return &pb.AuthenticateResponse{Fault: &pb.Fault{HttpStatus: 401, Code: "unauthorized", Message: "session expired or revoked"}}, nil
}

func TestHTTPHandlersMapOnlyTheirOwnParameters(t *testing.T) {
	yes, no := true, false
	tests := []struct {
		name, method, path, pattern, body, op string
		handler                               func(*Gateway) apiEndpoint
		want                                  any
	}{
		{
			"send",
			"POST",
			"/v1/conversations/8/messages",
			"POST /v1/conversations/{conversation_id}/messages",
			`{"client_msg_id":"device-1","kind":"text","text":"hello","reply_seq":3,"mentions":[12],"mention_all":true}`,
			"message.send",
			func(g *Gateway) apiEndpoint { return g.handleSendMessage },
			SendMessageCommand{
				ConversationID: 8,
				ClientMsgID:    "device-1",
				Kind:           "text",
				Text:           "hello",
				ReplySeq:       3,
				Mentions:       []int64{12},
				MentionAll:     true,
			},
		},
		{
			"friend request pagination",
			"GET",
			"/v1/friend-requests?before_created_at=2026-01-01T03:04:05.123455Z&before_sender_id=17&limit=20",
			"GET /v1/friend-requests",
			"",
			"friend.requests",
			func(g *Gateway) apiEndpoint { return g.handleListFriendRequests },
			ListFriendRequestsCommand{BeforeCreatedAt: "2026-01-01T03:04:05.123455Z", BeforeSenderID: 17, Limit: 20},
		},
		{
			"history",
			"GET",
			"/v1/conversations/8/messages?before=100&limit=20",
			"GET /v1/conversations/{conversation_id}/messages",
			"",
			"message.history",
			func(g *Gateway) apiEndpoint { return g.handleListMessages },
			ListMessagesCommand{ConversationID: 8, Before: 100, Limit: 20},
		},
		{
			"approval",
			"POST",
			"/v1/groups/8/applications/12/response",
			"POST /v1/groups/{conversation_id}/applications/{user_id}/response",
			`{"decision":"accept"}`,
			"group.approve",
			func(g *Gateway) apiEndpoint { return g.handleRespondGroupApplication },
			RespondGroupApplicationCommand{ConversationID: 8, UserID: 12, Decision: "accept"},
		},
		{
			"settings",
			"PATCH",
			"/v1/conversations/8",
			"PATCH /v1/conversations/{conversation_id}",
			`{"pinned":true,"dnd":false}`,
			"conversation.settings",
			func(g *Gateway) apiEndpoint { return g.handleUpdateConversationSettings },
			UpdateConversationSettingsCommand{ConversationID: 8, Pinned: &yes, DND: &no},
		},
		{
			"device",
			"DELETE",
			"/v1/devices/session-1",
			"DELETE /v1/devices/{session_id}",
			"",
			"device.revoke",
			func(g *Gateway) apiEndpoint { return g.handleRevokeDevice },
			RevokeDeviceCommand{SessionID: "session-1"},
		},
		{
			"search",
			"GET",
			"/v1/users?query=alice&after=2&limit=10",
			"GET /v1/users",
			"",
			"user.search",
			func(g *Gateway) apiEndpoint { return g.handleSearchUsers },
			SearchUsersCommand{Query: "alice", After: 2, Limit: 10},
		},
		{
			"sync",
			"GET",
			"/v1/sync/events?after=9007199254740993&limit=200",
			"GET /v1/sync/events",
			"",
			"sync.events",
			func(g *Gateway) apiEndpoint { return g.handleSyncEvents },
			SyncEventsCommand{After: 9007199254740993, Limit: 200},
		},
		{
			"file",
			"POST",
			"/v1/files",
			"POST /v1/files",
			`{"name":"notes.txt","mime":"text/plain","size":5}`,
			"file.initiate",
			func(g *Gateway) apiEndpoint { return g.handleInitiateFile },
			InitiateFileCommand{Name: "notes.txt", MIME: "text/plain", Size: 5},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			backend := &httpCaptureBusiness{}
			g := &Gateway{remote: &remoteBusiness{client: backend}}
			mux := http.NewServeMux()
			// Decode/dispatch tests bypass authentication, which the integration suite
			// exercises with real Redis and RPC. Path matching still uses the real mux.
			mux.HandleFunc(tc.pattern, g.apiHandler(tc.handler(g)))
			req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
			req.Header.Set("Authorization", "Bearer token")
			out := httptest.NewRecorder()
			mux.ServeHTTP(out, req)
			got := reflect.New(reflect.TypeOf(tc.want))
			if err := json.Unmarshal(backend.input, got.Interface()); err != nil {
				t.Fatal(err)
			}
			if out.Code != 200 || backend.calls != 1 || backend.operation != tc.op || backend.access != "token" || !reflect.DeepEqual(got.Elem().Interface(), tc.want) {
				t.Fatalf("status=%d body=%s operation=%s input=%+v", out.Code, out.Body, backend.operation, backend.input)
			}
		})
	}
}

func TestHTTPRejectsForeignFieldsAndInvalidParametersBeforeDispatch(t *testing.T) {
	tests := []struct {
		name, method, path, pattern, body string
		handler                           func(*Gateway) apiEndpoint
	}{
		{
			"foreign body field",
			"POST",
			"/v1/conversations/8/messages",
			"POST /v1/conversations/{conversation_id}/messages",
			`{"client_msg_id":"x","kind":"text","text":"hello","password":"foreign"}`,
			func(g *Gateway) apiEndpoint { return g.handleSendMessage },
		},
		{
			"path ID in body",
			"POST",
			"/v1/conversations/8/messages",
			"POST /v1/conversations/{conversation_id}/messages",
			`{"conversation_id":9,"kind":"text"}`,
			func(g *Gateway) apiEndpoint { return g.handleSendMessage },
		},
		{
			"foreign query field",
			"GET",
			"/v1/conversations?after=bad",
			"GET /v1/conversations",
			"",
			func(g *Gateway) apiEndpoint { return g.handleListConversations },
		},
		{
			"negative page",
			"GET",
			"/v1/conversations/8/messages?before=-1",
			"GET /v1/conversations/{conversation_id}/messages",
			"",
			func(g *Gateway) apiEndpoint { return g.handleListMessages },
		},
		{
			"overflow page",
			"GET",
			"/v1/conversations/8/messages?limit=9223372036854775808",
			"GET /v1/conversations/{conversation_id}/messages",
			"",
			func(g *Gateway) apiEndpoint { return g.handleListMessages },
		},
		{
			"invalid path",
			"GET",
			"/v1/conversations/bad/messages",
			"GET /v1/conversations/{conversation_id}/messages",
			"",
			func(g *Gateway) apiEndpoint { return g.handleListMessages },
		},
		{
			"zero path",
			"GET",
			"/v1/conversations/0/messages",
			"GET /v1/conversations/{conversation_id}/messages",
			"",
			func(g *Gateway) apiEndpoint { return g.handleListMessages },
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			backend := &httpCaptureBusiness{}
			g := &Gateway{remote: &remoteBusiness{client: backend}}
			mux := http.NewServeMux()
			mux.HandleFunc(tc.pattern, g.apiHandler(tc.handler(g)))
			out := httptest.NewRecorder()
			mux.ServeHTTP(out, httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body)))
			if out.Code != 400 || backend.calls != 0 {
				t.Fatalf("status=%d backend calls=%d", out.Code, backend.calls)
			}
		})
	}
}

func TestHTTPJSONBodyBoundaries(t *testing.T) {
	tests := []struct {
		name, body string
		want       int
	}{
		{"valid", `{"username":"alice","password":"secret"}`, 0},
		{"empty", "", 0},
		{"foreign", `{"username":"alice","text":"not a login field"}`, 400},
		{"null", `null`, 400}, {"array", `[]`, 400}, {"malformed", `{"username":`, 400},
		{"multiple", `{} {}`, 400}, {"trailing", `{} garbage`, 400},
		{"at limit", `{}` + strings.Repeat(" ", maxJSONBody-2), 0},
		{"above limit", `{}` + strings.Repeat(" ", maxJSONBody-1), 413},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest("POST", "/", strings.NewReader(tc.body))
			req.ContentLength = -1
			err := decodeJSONBody(req, &LoginRequest{})
			var fault *Fault
			if tc.want == 0 {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			if !errors.As(err, &fault) || fault.Status != tc.want {
				t.Fatalf("got %v, want %d", err, tc.want)
			}
		})
	}
}

func TestHTTPRouteRegistryHasExplicitHandlers(t *testing.T) {
	g := &Gateway{}
	mux := http.NewServeMux()
	g.registerAPIRoutes(mux)
	for _, rt := range Routes {
		path := rt.Path
		for _, name := range []string{"conversation_id", "user_id", "seq"} {
			path = strings.ReplaceAll(path, "{"+name+"}", "8")
		}
		path = strings.ReplaceAll(path, "{session_id}", "session-1")
		path = strings.ReplaceAll(path, "{file_id}", "file-1")
		_, pattern := mux.Handler(httptest.NewRequest(rt.Method, path, nil))
		if pattern != rt.Method+" "+rt.Path {
			t.Errorf("missing or shadowed %s %s: %s", rt.Method, rt.Path, pattern)
		}
	}
}

func TestHTTPMiddlewareRejectsUnauthorizedAndOwnsRequestLifetime(t *testing.T) {
	backend := &httpCaptureBusiness{}
	g := &Gateway{remote: &remoteBusiness{client: backend}}
	called := false
	out := httptest.NewRecorder()
	g.authenticatedAPI(func(*http.Request) (any, error) {
		called = true
		return nil, nil
	})(out, httptest.NewRequest("GET", "/", nil))
	if out.Code != 401 || called {
		t.Fatal("unauthorized request reached handler", out.Code)
	}
	var ctx context.Context
	out = httptest.NewRecorder()
	g.apiHandler(func(r *http.Request) (any, error) {
		ctx = r.Context()
		deadline, ok := ctx.Deadline()
		if !ok || time.Until(deadline) > 15*time.Second {
			t.Error("missing request deadline")
		}
		return M{"updated": true}, nil
	})(out, httptest.NewRequest("GET", "/", nil))
	if out.Code != 200 || out.Header().Get("Content-Type") != "application/json" || ctx.Err() != context.Canceled {
		t.Fatal("response or context lifecycle changed")
	}
	raw, _ := io.ReadAll(out.Result().Body)
	if strings.TrimSpace(string(raw)) != `{"data":{"updated":true}}` {
		t.Fatal(string(raw))
	}
}
