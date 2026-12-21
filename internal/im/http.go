package im

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"mime"
	"net"
	"net/http"
	"net/netip"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"harbor-im/api"
)

var limitScript = redis.NewScript(`local n=redis.call('INCR',KEYS[1]); if n==1 then redis.call('PEXPIRE',KEYS[1],ARGV[1]) end; return n`)

func (g *Gateway) Rate(ctx context.Context, key string, n int64, window time.Duration) error {
	count, e := limitScript.Run(ctx, g.Redis, []string{g.key("im:rate:" + key)}, window.Milliseconds()).Int64()
	if e != nil {
		return &Fault{Status: 503, Code: "rate_limit_unavailable", Message: "rate limiter unavailable"}
	}
	if count > n {
		return &Fault{Status: 429, Code: "rate_limited", Message: "too many requests"}
	}
	return nil
}

func bearer(r *http.Request) string {
	h := r.Header.Get("Authorization")
	if strings.HasPrefix(h, "Bearer ") {
		return strings.TrimPrefix(h, "Bearer ")
	}
	return ""
}

func (g *Gateway) originAllowed(origin string) bool {
	if origin == "" {
		return true
	}
	for _, v := range strings.Split(g.Config.Origins, ",") {
		if origin == strings.TrimSpace(v) {
			return true
		}
	}
	return false
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func (g *Gateway) writeError(w http.ResponseWriter, r *http.Request, e error) {
	var f *Fault
	if !errors.As(e, &f) {
		f = &Fault{Status: 500, Code: "internal", Message: "internal error"}
		g.Log.Error("request failed", "request_id", w.Header().Get("X-Request-ID"), "path", r.URL.Path, "error_class", errorClass(e))
	}
	if f.Status == 429 {
		w.Header().Set("Retry-After", "60")
	}
	writeJSON(w, f.Status, M{"error": f, "request_id": w.Header().Get("X-Request-ID")})
}

func (g *Gateway) Handler(ctx context.Context) (http.Handler, *Hub) {
	mux := g.OperationalHandler().(*http.ServeMux)
	g.registerAssistant(mux)
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/chat", http.StatusTemporaryRedirect)
	})
	mux.HandleFunc("GET /chat", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Content-Security-Policy", "default-src 'self'; connect-src 'self'; base-uri 'none'; frame-ancestors 'none'; form-action 'self'")
		_, _ = w.Write(api.ChatHTML)
	})
	chatAssets, err := fs.Sub(api.ChatAssets, "chat")
	if err != nil {
		panic(err)
	}
	mux.Handle("GET /chat/assets/", http.StripPrefix("/chat/assets/", http.FileServerFS(chatAssets)))
	mux.HandleFunc("GET /openapi.json", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(api.OpenAPI)
	})
	hub := NewHub(g)
	go hub.Run(ctx)
	mux.HandleFunc("GET /v1/ws", hub.ServeWS)
	g.registerAPIRoutes(mux)
	mux.HandleFunc("PUT /v1/files/{file_id}/content", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 60*time.Second)
		defer cancel()
		a, e := g.Authenticate(ctx, bearer(r))
		if e == nil {
			e = g.Rate(ctx, fmt.Sprintf("upload:%d", a.UserID), 30, time.Minute)
		}
		if e != nil {
			g.writeError(w, r, e)
			return
		}
		v, e := g.Upload(ctx, bearer(r), r.PathValue("file_id"), http.MaxBytesReader(w, r.Body, g.Config.MaxFile+1))
		if e != nil {
			g.writeError(w, r, e)
			return
		}
		writeJSON(w, 200, M{"data": v})
	})
	mux.HandleFunc("GET /v1/files/{file_id}/content", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 60*time.Second)
		defer cancel()
		a, e := g.Authenticate(ctx, bearer(r))
		if e == nil {
			e = g.Rate(ctx, fmt.Sprintf("download:%d", a.UserID), 120, time.Minute)
		}
		if e != nil {
			g.writeError(w, r, e)
			return
		}
		f, body, e := g.Download(ctx, bearer(r), r.PathValue("file_id"))
		if e != nil {
			g.writeError(w, r, e)
			return
		}
		defer body.Close()
		w.Header().Set("Content-Type", str(f["mime"]))
		w.Header().Set("Content-Disposition", mime.FormatMediaType("attachment", map[string]string{"filename": str(f["name"])}))
		w.Header().Set("Content-Length", str(f["size"]))
		_, _ = io.Copy(w, body)
	})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Request-ID", id())
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Cache-Control", "no-store")
		defer func() {
			if p := recover(); p != nil {
				g.Log.Error("request panic", "request_id", w.Header().Get("X-Request-ID"))
				g.writeError(w, r, errors.New("panic"))
			}
		}()
		origin := r.Header.Get("Origin")
		if !g.originAllowed(origin) {
			g.writeError(w, r, &Fault{Status: 403, Code: "origin_denied", Message: "origin not allowed"})
			return
		}
		if origin != "" {
			w.Header().Set("Access-Control-Allow-Origin", origin)
			w.Header().Set("Vary", "Origin")
			w.Header().Set("Access-Control-Allow-Headers", "Authorization,Content-Type")
			w.Header().Set("Access-Control-Allow-Methods", "GET,POST,PUT,PATCH,DELETE,OPTIONS")
		}
		if r.Method == "OPTIONS" {
			w.WriteHeader(204)
			return
		}
		if r.ContentLength > 65536 && !strings.HasSuffix(r.URL.Path, "/content") {
			g.writeError(w, r, &Fault{Status: 413, Code: "too_large", Message: "request too large"})
			return
		}
		mux.ServeHTTP(w, r)
	}), hub
}

// Forwarded identity is accepted only from explicitly trusted network peers.
func (g *Gateway) clientIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	remote, err := netip.ParseAddr(host)
	if err != nil {
		return host
	}
	for _, cidr := range strings.Split(g.Config.TrustedProxyCIDRs, ",") {
		prefix, err := netip.ParsePrefix(strings.TrimSpace(cidr))
		if err == nil && prefix.Contains(remote) {
			if forwarded, err := netip.ParseAddr(r.Header.Get("X-Real-IP")); err == nil {
				return forwarded.String()
			}
		}
	}
	return remote.String()
}
