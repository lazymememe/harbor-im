package im

import (
	"bytes"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"harbor-im/api"
)

func TestMessageFingerprint(t *testing.T) {
	a := normalizeMessage(SendMessageCommand{ClientMsgID: "retry-1", Kind: "text", Text: "hello", Mentions: []int64{9, 2, 9}})
	b := normalizeMessage(SendMessageCommand{ClientMsgID: "different-id", Kind: "text", Text: "hello", Mentions: []int64{2, 9}})
	if !bytes.Equal(messageFingerprint(a), messageFingerprint(b)) {
		t.Fatal("normalized equivalent content differs")
	}
	b.Text = "changed"
	if bytes.Equal(messageFingerprint(a), messageFingerprint(b)) {
		t.Fatal("changed content has same fingerprint")
	}
}

func TestMessageValidation(t *testing.T) {
	for _, in := range []SendMessageCommand{
		{ClientMsgID: "x", Kind: "text"},
		{ClientMsgID: "x", Kind: "image"},
		{ClientMsgID: "bad id", Kind: "text", Text: "ok"},
		{ClientMsgID: "x", Kind: "text", Text: "ok", Mentions: []int64{-1}},
		{ClientMsgID: "x", Kind: "unsupported", Text: "ok"},
	} {
		func() {
			defer func() {
				if _, ok := recover().(*Fault); !ok {
					t.Error("invalid input was not rejected")
				}
			}()
			normalizeMessage(in)
		}()
	}
}

func TestRetryAndVisibility(t *testing.T) {
	if retryDelay(1) != 2*time.Second || retryDelay(100) != time.Hour {
		t.Fatal("retry cap")
	}
	if (Membership{JoinedSeq: 8, ClearSeq: 3}).HistoryFloor() != 8 {
		t.Fatal("history floor")
	}
	if escapeLike(`a%_\b`) != `a\%\_\\b` {
		t.Fatal("LIKE wildcard not escaped")
	}
}

func TestProxyIdentity(t *testing.T) {
	r := &http.Request{RemoteAddr: "192.0.2.10:1234", Header: http.Header{"X-Real-Ip": []string{"203.0.113.9"}}}
	s := &Gateway{}
	if s.clientIP(r) != "192.0.2.10" {
		t.Fatal("trusted unconfigured header")
	}
	s.Config.TrustedProxyCIDRs = "192.0.2.10/32"
	if s.clientIP(r) != "203.0.113.9" {
		t.Fatal("trusted proxy not honored")
	}
	r.Header.Set("X-Real-IP", "bad")
	if s.clientIP(r) != "192.0.2.10" {
		t.Fatal("invalid forwarded address accepted")
	}
}

func TestOpenAPIRouteCoverage(t *testing.T) {
	var spec struct {
		Paths map[string]map[string]struct {
			OperationID string `json:"operationId"`
		} `json:"paths"`
	}
	if err := json.Unmarshal(api.OpenAPI, &spec); err != nil {
		t.Fatal(err)
	}
	for _, route := range Routes {
		if got := spec.Paths[route.Path][strings.ToLower(route.Method)].OperationID; got != route.Op {
			t.Errorf("route %s %s missing or stale in OpenAPI", route.Method, route.Path)
		}
	}
}
