package client

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"

	"harbor-im/internal/protocol"
)

// Decode checks required fields, including explicit nulls, before decoding a payload.
func Decode(raw json.RawMessage, path string, dst any, required ...string) error {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	for _, key := range required {
		if v := fields[key]; v == nil || bytes.Equal(v, []byte("null")) {
			return fmt.Errorf("%s.%s: missing or null", path, key)
		}
	}
	if err := json.Unmarshal(raw, dst); err != nil {
		var te *json.UnmarshalTypeError
		if errors.As(err, &te) && te.Field != "" {
			path += "." + te.Field
		}
		return fmt.Errorf("%s: %w", path, err)
	}
	return nil
}

type idResponse struct {
	ID int64 `json:"id"`
}

type authResponse struct {
	Token     string `json:"access_token"`
	UserID    int64  `json:"user_id"`
	SessionID string `json:"session_id"`
}

type Event struct {
	Kind string          `json:"kind"`
	Data json.RawMessage `json:"data"`
}

type Frame struct {
	Type      string          `json:"type"`
	RequestID string          `json:"request_id"`
	Data      json.RawMessage `json:"data"`
	EventID   *int64          `json:"event_id"`
	Event     *Event          `json:"event"`
	Error     json.RawMessage `json:"error"`
}

func (f Frame) Validate() error {
	switch f.Type {
	case "":
		return fmt.Errorf("websocket.type: missing or empty")
	case "ack":
		if f.RequestID == "" {
			return fmt.Errorf("websocket.request_id: missing or empty")
		}
	case "error":
	case "event":
		if f.EventID == nil {
			return fmt.Errorf("websocket.event_id: missing or null")
		}
		if f.Event == nil || f.Event.Kind == "" {
			return fmt.Errorf("websocket.event.kind: missing or empty")
		}
	default:
		return fmt.Errorf("websocket.type: unexpected frame type")
	}
	return nil
}

func responseError(raw json.RawMessage) error {
	var fault struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	}
	if err := Decode(raw, "error", &fault, "code"); err != nil {
		return err
	}
	return fmt.Errorf("%s: %s", fault.Code, fault.Message)
}

func (f Frame) AckError() error {
	if f.Type == "error" {
		return responseError(f.Error)
	}
	if f.Type != "ack" {
		return fmt.Errorf("websocket.type: expected ack")
	}
	return nil
}

func MessageACK(raw json.RawMessage) (protocol.MessageACK, error) {
	var ack protocol.MessageACK
	if err := Decode(raw, "data", &ack, "status", "message_id", "seq", "conversation_id"); err != nil {
		return ack, err
	}
	if ack.Status != "server_received" {
		return ack, fmt.Errorf("data.status: expected server_received")
	}
	return ack, nil
}

func DecodeResponse(res *http.Response) (json.RawMessage, error) {
	var envelope struct {
		Data  json.RawMessage `json:"data"`
		Error json.RawMessage `json:"error"`
	}
	if err := json.NewDecoder(res.Body).Decode(&envelope); err != nil {
		return nil, fmt.Errorf("HTTP %d: %w", res.StatusCode, err)
	}
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("HTTP %d: %w", res.StatusCode, responseError(envelope.Error))
	}
	if envelope.Data == nil {
		return nil, fmt.Errorf("HTTP response missing data")
	}
	return envelope.Data, nil
}

func ResponseID(raw json.RawMessage, err error) (int64, error) {
	if err != nil {
		return 0, err
	}
	var result idResponse
	err = Decode(raw, "data", &result, "id")
	return result.ID, err
}

func (f Frame) AuthError() error {
	if err := f.AckError(); err != nil {
		return fmt.Errorf("websocket auth: %w", err)
	}
	if f.RequestID != "auth" {
		return fmt.Errorf("websocket auth.request_id: expected auth")
	}
	var result struct {
		Authenticated bool `json:"authenticated"`
	}
	if err := Decode(f.Data, "auth.data", &result, "authenticated"); err != nil {
		return err
	}
	if !result.Authenticated {
		return fmt.Errorf("auth.data.authenticated: expected true")
	}
	return nil
}
