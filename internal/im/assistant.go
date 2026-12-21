package im

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"harbor-im/api"
)

type suggestionInput struct {
	ConversationID int64  `json:"conversation_id"`
	Draft          string `json:"draft"`
}

var assistantHTTP = &http.Client{
	Timeout:       45 * time.Second,
	CheckRedirect: func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse },
}

// Suggestions are private drafts, not messages. This route deliberately lives
// outside message mutations: model I/O has no SQL transaction or WS ACK.
func (g *Gateway) registerAssistant(mux *http.ServeMux) {
	mux.HandleFunc("GET /assistant", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write(api.AssistantHTML)
	})
	mux.HandleFunc("POST /v1/conversations/{conversation_id}/suggestions", g.handleSuggestions)
}

func (g *Gateway) handleSuggestions(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 45*time.Second)
	defer cancel()
	cid, err := strconv.ParseInt(r.PathValue("conversation_id"), 10, 64)
	if err != nil || cid <= 0 || cid == int64(^uint64(0)>>1) {
		g.writeError(w, r, &Fault{Status: 400, Code: "invalid_input", Message: "valid conversation_id required"})
		return
	}
	var body *struct {
		Draft string `json:"draft"`
	}
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 65536))
	d.DisallowUnknownFields()
	if err = d.Decode(&body); err != nil || body == nil {
		g.writeError(w, r, &Fault{Status: 400, Code: "invalid_json", Message: "JSON object with optional draft required"})
		return
	}
	if err = d.Decode(new(any)); err != io.EOF || !bounded(body.Draft, 0, 4000) {
		g.writeError(w, r, &Fault{Status: 400, Code: "invalid_input", Message: "draft must be at most 4000 characters; only one JSON object allowed"})
		return
	}
	access := bearer(r)
	a, err := g.Authenticate(ctx, access)
	if err == nil {
		err = g.Rate(ctx, fmt.Sprintf("assistant:%d", a.UserID), 10, time.Minute)
	}
	if err == nil {
		// Authorize the resource even when the Python service is unavailable.
		_, err = g.ListMessages(ctx, access, ListMessagesCommand{ConversationID: cid, Limit: 1})
	}
	if err != nil {
		g.writeError(w, r, err)
		return
	}
	out, err := g.suggestions(ctx, access, suggestionInput{cid, body.Draft})
	if err != nil {
		g.writeError(w, r, err)
		return
	}
	writeJSON(w, 200, M{"data": out})
}

func (g *Gateway) suggestions(ctx context.Context, access string, in suggestionInput) (json.RawMessage, error) {
	if g.Config.AssistantURL == "" {
		return nil, &Fault{Status: 503, Code: "assistant_not_configured", Message: "智能助手未启用，请配置 ASSISTANT_URL"}
	}
	data, err := json.Marshal(in)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, "POST", strings.TrimRight(g.Config.AssistantURL, "/")+"/v1/suggestions", bytes.NewReader(data))
	if err != nil {
		return nil, &Fault{Status: 503, Code: "assistant_unavailable", Message: "智能助手地址配置无效"}
	}
	req.Header.Set("Authorization", "Bearer "+access)
	req.Header.Set("Content-Type", "application/json")
	response, err := assistantHTTP.Do(req)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return nil, &Fault{Status: 504, Code: "assistant_timeout", Message: "生成超时，请稍后重试"}
		}
		return nil, &Fault{Status: 503, Code: "assistant_unavailable", Message: "智能助手暂时不可用"}
	}
	defer response.Body.Close()
	var envelope struct {
		Data  json.RawMessage `json:"data"`
		Error *Fault          `json:"error"`
	}
	d := json.NewDecoder(io.LimitReader(response.Body, 128<<10))
	if err = d.Decode(&envelope); err != nil {
		return nil, &Fault{Status: 502, Code: "invalid_assistant_response", Message: "智能助手响应无效"}
	}
	if err = d.Decode(new(any)); err != io.EOF {
		return nil, &Fault{Status: 502, Code: "invalid_assistant_response", Message: "智能助手响应无效"}
	}
	if response.StatusCode != 200 {
		switch response.StatusCode {
		case 400, 401, 403, 404, 409, 422, 429, 502, 503, 504:
			if envelope.Error != nil && bounded(envelope.Error.Code, 1, 80) && bounded(envelope.Error.Message, 1, 300) {
				envelope.Error.Status = response.StatusCode
				return nil, envelope.Error
			}
		}
		return nil, &Fault{Status: 502, Code: "assistant_error", Message: "智能助手调用失败"}
	}
	if len(envelope.Data) == 0 || string(envelope.Data) == "null" {
		return nil, &Fault{Status: 502, Code: "invalid_assistant_response", Message: "智能助手响应无效"}
	}
	return envelope.Data, nil
}
