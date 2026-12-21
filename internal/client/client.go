package client

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/gorilla/websocket"
)

type M map[string]any

// Client is the HTTP and WebSocket client used by the demo and load tools.
type Client struct {
	Base, Token string
	HTTP        *http.Client
	UserID      int64
	SessionID   string
}

// New constructs a client with bounded HTTP request timeouts.
func New(base string) *Client {
	return &Client{Base: strings.TrimRight(base, "/"), HTTP: &http.Client{Timeout: 20 * time.Second}}
}

func (c *Client) Do(method, path string, in any) (data json.RawMessage, err error) {
	var body io.Reader
	if in != nil {
		b, e := json.Marshal(in)
		if e != nil {
			return nil, e
		}
		body = bytes.NewReader(b)
	}
	r, e := http.NewRequest(method, c.Base+path, body)
	if e != nil {
		return nil, e
	}
	r.Header.Set("Content-Type", "application/json")
	if c.Token != "" {
		r.Header.Set("Authorization", "Bearer "+c.Token)
	}
	res, e := c.HTTP.Do(r)
	if e != nil {
		return nil, e
	}
	defer func() {
		if closeErr := res.Body.Close(); closeErr != nil {
			err = errors.Join(err, closeErr)
		}
	}()
	data, err = DecodeResponse(res)
	if err != nil {
		return nil, fmt.Errorf("%s %s: %w", method, path, err)
	}
	return data, nil
}

func (c *Client) Register(name string) error {
	r, e := c.Do("POST", "/v1/auth/register", M{
		"username":     name,
		"password":     "demo-password-change-me",
		"display_name": name,
		"device_id":    "cli",
		"device_name":  "CLI",
	})
	if e != nil {
		return e
	}
	return c.set(r)
}

func (c *Client) Login(name, device string) error {
	r, e := c.Do("POST", "/v1/auth/login", M{"username": name, "password": "demo-password-change-me", "device_id": device, "device_name": "CLI"})
	if e != nil {
		return e
	}
	return c.set(r)
}

func (c *Client) set(raw json.RawMessage) error {
	var auth authResponse
	if err := Decode(raw, "auth.data", &auth, "access_token", "user_id", "session_id"); err != nil {
		return err
	}
	c.Token, c.UserID, c.SessionID = auth.Token, auth.UserID, auth.SessionID
	return nil
}

func (c *Client) WS(after int64) (*websocket.Conn, error) {
	w, _, e := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(c.Base, "http")+"/v1/ws", nil)
	if e != nil {
		return nil, e
	}
	e = w.WriteJSON(M{"v": 1, "op": "auth", "request_id": "auth", "access_token": c.Token, "after": after})
	if e != nil {
		return nil, errors.Join(e, w.Close())
	}
	var ack Frame
	ack, e = Read(w, func(f Frame) bool { return f.RequestID == "auth" })
	if e == nil {
		e = ack.AuthError()
	}
	if e != nil {
		return nil, errors.Join(e, w.Close())
	}
	return w, nil
}

func ReadFrame(w *websocket.Conn) (Frame, error) {
	var f Frame
	if err := w.ReadJSON(&f); err != nil {
		return f, fmt.Errorf("websocket frame: %w", err)
	}
	return f, f.Validate()
}

func Read(w *websocket.Conn, match func(Frame) bool) (Frame, error) {
	if err := w.SetReadDeadline(time.Now().Add(10 * time.Second)); err != nil {
		return Frame{}, err
	}
	for {
		f, err := ReadFrame(w)
		if err != nil {
			return f, err
		}
		if f.Type == "error" && (f.RequestID == "" || match(f)) {
			return f, f.AckError()
		}
		if match(f) {
			return f, nil
		}
	}
}

func EventKind(kind string) func(Frame) bool {
	return func(f Frame) bool { return f.Type == "event" && f.Event.Kind == kind }
}
