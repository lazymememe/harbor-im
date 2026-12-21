package im

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// Opt-in cross-language test: real gRPC/MySQL/Redis/Kafka + a Python process;
// only the paid model provider is replaced with a local HTTP server.
func testPythonAssistant(t *testing.T, s *Service, c Config) {
	python := os.Getenv("HARBOR_ASSISTANT_PYTHON")
	if python == "" {
		t.Skip("set HARBOR_ASSISTANT_PYTHON to a Python executable with assistant requirements installed")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a, b, outsider := user(t, s), user(t, s), user(t, s)
	cid := direct(t, s, a, b)
	const olderText = "星河项目的报价是 3000 元。"
	olderSeq := send(t, s, a, cid, olderText)
	for i := range 29 {
		send(t, s, a, cid, fmt.Sprintf("进度更新 %d", i+1))
	}
	lastSeq := send(t, s, a, cid, "上次说的报价是多少？")
	var modelCalls atomic.Int64
	model := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		modelCalls.Add(1)
		if r.Header.Get("Authorization") != "Bearer integration-test-key" {
			t.Error("model credentials mixed with user token")
		}
		var input struct {
			Messages []struct {
				Content string `json:"content"`
			} `json:"messages"`
		}
		if err := json.NewDecoder(r.Body).Decode(&input); err != nil || len(input.Messages) != 2 {
			t.Error("invalid model request", err)
			w.WriteHeader(500)
			return
		}
		var payload M
		if err := json.Unmarshal([]byte(input.Messages[1].Content), &payload); err != nil {
			t.Error(err)
			return
		}
		if number(payload["current_user_id"]) != b.uid || strings.Contains(input.Messages[1].Content, b.access) {
			t.Error("incorrect perspective or leaked token")
		}
		history, _ := payload["retrieved_history"].([]any)
		if len(history) != 1 {
			t.Errorf("expected one older message, got %d", len(history))
		} else if row, _ := history[0].(map[string]any); number(row["seq"]) != olderSeq || str(row["text"]) != olderText {
			t.Error("retrieved context did not include the matching older message")
		}
		prefix := "回复"
		if str(payload["mode"]) == "polish" {
			prefix = "润色"
		}
		content := encoded(M{"decision": "answer", "candidates": []M{{"text": prefix + "一"}, {"text": prefix + "二"}, {"text": prefix + "三"}}})
		writeJSON(w, 200, M{"choices": []M{{"finish_reason": "stop", "message": M{"content": content}}}})
	}))
	defer model.Close()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	fd, err := listener.(*net.TCPListener).File()
	if err != nil {
		t.Fatal(err)
	}
	defer fd.Close()
	c.AssistantURL = "http://" + listener.Addr().String()
	gateway, _ := testGateway(t, s, c, "assistant-test")
	h, hub := gateway.Handler(ctx)
	api := httptest.NewServer(h)
	defer api.Close()
	defer hub.Shutdown()
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(python, "-m", "uvicorn", "assistant.app:app", "--fd", "3", "--no-access-log", "--log-level", "error")
	cmd.Dir = root
	cmd.ExtraFiles = []*os.File{fd}
	cmd.Env = append(os.Environ(), "IM_BASE_URL="+api.URL, "LLM_BASE_URL="+model.URL,
		"LLM_API_KEY=integration-test-key", "LLM_MODEL=integration-test", "LLM_RESPONSE_FORMAT=json_schema")
	cmd.Stdout, cmd.Stderr = io.Discard, io.Discard
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	}()
	probe := &http.Client{Timeout: 300 * time.Millisecond}
	eventually(t, func() bool {
		response, e := probe.Get(c.AssistantURL + "/healthz")
		if e != nil {
			return false
		}
		defer response.Body.Close()
		return response.StatusCode == 200
	})
	path := fmt.Sprintf("/v1/conversations/%d/suggestions", cid)
	request(t, api.URL, "POST", path, "", M{"draft": ""}, 401)
	request(t, api.URL, "POST", path, outsider.access, M{"draft": ""}, 403)
	if modelCalls.Load() != 0 {
		t.Fatal("unauthorized request reached model")
	}
	for _, mode := range []string{"reply", "polish"} {
		draft := ""
		if mode == "polish" {
			draft = "请再确认一下之前的报价。"
		}
		result := request(t, api.URL, "POST", path, b.access, M{"draft": draft}, 200)["data"].(map[string]any)
		if str(result["mode"]) != mode || len(result["candidates"].([]any)) != 3 {
			t.Fatal(result)
		}
	}
	conv := call(t, s, b, "conversation.get", GetConversationCommand{ConversationID: cid}).(M)
	if number(conv["seq"]) != lastSeq || number(conv["read_seq"]) != 0 || number(conv["delivered_seq"]) != 0 {
		t.Fatal("suggestions changed messages or receipts", conv)
	}
	if modelCalls.Load() != 2 {
		t.Fatal("incorrect model calls", modelCalls.Load())
	}
	// Explicit selection + existing send endpoint remains the only write path.
	result := request(t, api.URL, "POST", fmt.Sprintf("/v1/conversations/%d/messages", cid), b.access,
		M{"client_msg_id": "chosen-assistant-candidate", "kind": "text", "text": "回复一"}, 200)
	if number(result["data"].(map[string]any)["seq"]) != lastSeq+1 {
		t.Fatal(result)
	}
}
