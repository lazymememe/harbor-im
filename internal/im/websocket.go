package im

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/redis/go-redis/v9"
)

type Envelope struct {
	Version     int             `json:"v"`
	RequestID   string          `json:"request_id,omitempty"`
	Op          string          `json:"op,omitempty"`
	AccessToken string          `json:"access_token,omitempty"`
	After       int64           `json:"after,omitempty"`
	Data        json.RawMessage `json:"data,omitempty"`
}

type socket struct {
	conn   *websocket.Conn
	actor  Actor
	access string
	id     string
	send   chan any
	wake   chan struct{}
	ctx    context.Context
	cancel context.CancelFunc
}

type queuedFrame struct {
	payload  any
	enqueued time.Time
}

type Hub struct {
	s                 *Gateway
	mu                sync.Mutex
	clients           map[int64]map[*socket]struct{}
	closed            bool
	allowedOps        map[string]bool
	wsWriteBufferPool sync.Pool
}

func NewHub(s *Gateway) *Hub {
	allowed := map[string]bool{}
	for _, rt := range Routes {
		if !rt.Public && rt.Op != "auth.logout" {
			allowed[rt.Op] = true
		}
	}
	return &Hub{s: s, clients: make(map[int64]map[*socket]struct{}), allowedOps: allowed, wsWriteBufferPool: sync.Pool{}}
}

func (h *Hub) enqueue(c *socket, v any) bool {
	select {
	case <-c.ctx.Done():
		return false
	default:
	}
	select {
	case c.send <- queuedFrame{payload: v, enqueued: time.Now()}:
		return true
	default:
		h.s.Metrics.Slow.Inc()
		c.cancel()
		_ = c.conn.Close()
		return false
	}
}

// register enforces the connection limit on this gateway.
func (h *Hub) register(c *socket) (accepted, closed bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return false, true
	}
	uid := c.actor.UserID
	sockets := h.clients[uid]
	if len(sockets) >= 16 {
		return false, false
	}
	if sockets == nil {
		sockets = make(map[*socket]struct{})
		h.clients[uid] = sockets
	}
	sockets[c] = struct{}{}
	return true, false
}

func (h *Hub) unregister(c *socket) {
	h.mu.Lock()
	defer h.mu.Unlock()
	uid := c.actor.UserID
	delete(h.clients[uid], c)
	if len(h.clients[uid]) == 0 {
		delete(h.clients, uid)
	}
}

func (h *Hub) wakeUser(uid int64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for c := range h.clients[uid] {
		select {
		case c.wake <- struct{}{}:
		default:
		}
	}
}

func (h *Hub) Shutdown() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.closed = true
	for _, sockets := range h.clients {
		for c := range sockets {
			c.cancel()
			_ = c.conn.Close()
		}
	}
	h.clients = nil
}

func (h *Hub) Run(ctx context.Context) {
	var wg sync.WaitGroup

	wg.Add(2)

	go func() {
		defer wg.Done()
		h.consumeKafka(ctx)
	}()

	go func() {
		defer wg.Done()
		h.consumeGatewayEvents(ctx)
	}()

	<-ctx.Done()

	h.Shutdown()
	wg.Wait()
}

func (h *Hub) presence(c *socket) {
	ctx, cancel := context.WithTimeout(c.ctx, 2*time.Second)
	defer cancel()
	pipe := h.s.Redis.Pipeline()
	for _, key := range []string{h.s.key(fmt.Sprintf("im:online:%d", c.actor.UserID)), h.s.key("im:device:" + c.actor.SessionID)} {
		pipe.ZRemRangeByScore(ctx, key, "-inf", fmt.Sprint(time.Now().Unix()-1))
		pipe.ZAdd(ctx, key, redis.Z{Score: float64(time.Now().Add(45 * time.Second).Unix()), Member: c.id})
		pipe.Expire(ctx, key, 90*time.Second)
	}
	// Reuse the presence round trip for the routing lease.
	h.s.routes.refresh(
		ctx,
		pipe,
		c.actor.UserID,
		h.s.instanceID,
		c.id,
	)
	_, _ = pipe.Exec(ctx)
}

func (h *Hub) ServeWS(w http.ResponseWriter, r *http.Request) {
	ip := h.s.clientIP(r)
	if e := h.s.Rate(r.Context(), "ws-ip:"+ip, 60, time.Minute); e != nil {
		h.s.writeError(w, r, e)
		return
	}

	up := websocket.Upgrader{
		CheckOrigin:      func(r *http.Request) bool { return h.s.originAllowed(r.Header.Get("Origin")) },
		ReadBufferSize:   4096,
		WriteBufferSize:  4096,
		WriteBufferPool:  &h.wsWriteBufferPool,
		HandshakeTimeout: 5 * time.Second,
	}
	conn, e := up.Upgrade(w, r, nil)
	if e != nil {
		return
	}
	defer conn.Close()
	conn.SetReadLimit(65536)
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	var first Envelope
	if conn.ReadJSON(&first) != nil {
		return
	}
	if first.Version != 1 || first.Op != "auth" {
		_ = conn.WriteJSON(M{"v": 1, "type": "error", "error": M{"code": "auth_required"}})
		return
	}
	a, e := h.s.Authenticate(r.Context(), first.AccessToken)
	if e != nil {
		_ = conn.WriteJSON(M{"v": 1, "type": "error", "error": M{"code": "unauthorized"}})
		return
	}
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	c := &socket{
		conn:   conn,
		actor:  a,
		access: first.AccessToken,
		id:     id(),
		send:   make(chan any, h.s.Config.QueueSize),
		wake:   make(chan struct{}, 1),
		ctx:    ctx,
		cancel: cancel,
	}
	if accepted, closed := h.register(c); !accepted {
		if !closed {
			_ = conn.WriteJSON(M{"v": 1, "type": "error", "error": M{"code": "connection_limit"}})
		}
		return
	}
	h.s.Metrics.Connections.Inc()
	defer func() {
		cancel()
		h.unregister(c)
		h.s.Metrics.Connections.Dec()
		cleanup, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = h.s.routes.remove(
			cleanup,
			a.UserID,
			h.s.instanceID,
			c.id,
		)
		for _, key := range []string{h.s.key(fmt.Sprintf("im:online:%d", a.UserID)), h.s.key("im:device:" + a.SessionID)} {
			_ = h.s.Redis.ZRem(cleanup, key, c.id).Err()
		}
	}()
	h.enqueue(c, M{"v": 1, "type": "ack", "request_id": first.RequestID, "data": M{"authenticated": true, "expires_at": a.Expires}})
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		h.writer(c)
	}()
	go func() {
		defer wg.Done()
		h.events(c, first.After)
	}()
	defer func() {
		cancel()
		_ = conn.Close()
		// Stop presence renewal before the earlier defer removes the route.
		wg.Wait()
	}()
	_ = conn.SetReadDeadline(time.Now().Add(60 * time.Second))
	conn.SetPongHandler(func(string) error { return conn.SetReadDeadline(time.Now().Add(60 * time.Second)) })
	for {
		var req Envelope
		if e := conn.ReadJSON(&req); e != nil {
			return
		}
		if req.Version != 1 || !bounded(req.RequestID, 1, 64) {
			h.enqueue(c, M{"v": 1, "type": "error", "request_id": req.RequestID, "error": M{"code": "invalid_envelope"}})
			continue
		}
		opCtx, opCancel := context.WithTimeout(ctx, 15*time.Second)
		e := h.s.Rate(opCtx, fmt.Sprintf("user:%d", a.UserID), 1000, time.Minute)
		var out any
		if e == nil {
			if req.Op == "ping" {
				_, e = h.s.Authenticate(opCtx, c.access)
				out = M{"pong": true}
			} else if h.allowedOps[req.Op] {
				out, e = dispatchOperation(opCtx, h.s, c.access, req.Op, req.Data)
			} else {
				e = &Fault{Status: 400, Code: "unknown_operation", Message: "operation not supported"}
			}
		}
		opCancel()
		if errors.Is(e, errInvalidCommand) {
			e = &Fault{Status: 400, Code: "invalid_input", Message: "invalid command"}
		}
		if e != nil {
			var f *Fault
			if !errors.As(e, &f) {
				f = &Fault{Status: 500, Code: "internal", Message: "operation failed"}
			}
			h.enqueue(c, M{"v": 1, "type": "error", "request_id": req.RequestID, "error": f})
			if f.Status == 401 {
				return
			}
		} else {
			h.enqueue(c, M{"v": 1, "type": "ack", "request_id": req.RequestID, "data": out})
		}
	}
}

func (h *Hub) writer(c *socket) {
	ticker := time.NewTicker(20 * time.Second)
	defer ticker.Stop()
	defer c.cancel()
	defer c.conn.Close()
	for {
		select {
		case <-c.ctx.Done():
			return
		case v := <-c.send:
			if frame, ok := v.(queuedFrame); ok {
				h.s.Metrics.WriteQueueLatency.Observe(time.Since(frame.enqueued).Seconds())
				v = frame.payload
			}
			_ = c.conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
			if c.conn.WriteJSON(v) != nil {
				return
			}
		case <-ticker.C:
			_ = c.conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
			if c.conn.WriteMessage(websocket.PingMessage, nil) != nil {
				return
			}
		}
	}
}

func (h *Hub) events(c *socket, cursor int64) {
	// Poll even without a wakeup so a missed hint cannot strand durable events.
	interval := time.Second
	tick := time.NewTicker(interval)
	defer tick.Stop()
	presence := time.NewTicker(15 * time.Second)
	defer presence.Stop()
	h.presence(c)
	preferPage := false
	for {
		timeout := 5 * time.Second
		ctx, cancel := context.WithTimeout(c.ctx, timeout)
		started := time.Now()
		v, e := h.s.SyncEvents(ctx, c.access, SyncEventsCommand{After: cursor, Limit: 200, preferPage: preferPage})
		preferPage = false
		h.s.Metrics.SyncLatency.Observe(time.Since(started).Seconds())
		cancel()
		if e != nil {
			h.s.Metrics.SyncErrors.Inc()
			var f *Fault
			if errors.As(e, &f) && (f.Status == 401 || f.Status == 410) {
				h.enqueue(c, M{"v": 1, "type": "error", "error": f})
				c.cancel()
				_ = c.conn.Close()
				return
			}
		} else {
			data := v.(M)
			for _, ev := range data["events"].([]M) {
				if created, err := time.Parse(time.RFC3339Nano, str(ev["created_at"])); err == nil {
					h.s.Metrics.EventAge.Observe(max(0, time.Since(created).Seconds()))
				}
				if !h.enqueue(c, M{"v": 1, "type": "event", "event_id": ev["event_id"], "event": ev}) {
					return
				}
				cursor = number(ev["seq"])
			}
			if flag(data["has_more"]) {
				preferPage = true
				select {
				case <-presence.C:
					h.presence(c)
				default:
				}
				continue
			}
		}
		select {
		case <-c.ctx.Done():
			return
		case <-c.wake:
			preferPage = true
		case <-tick.C:
		case <-presence.C:
			h.presence(c)
		}
	}
}
