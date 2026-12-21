package im

import (
	"context"
	"fmt"
	"net/http"
	"time"
)

type apiEndpoint func(*http.Request) (any, error)

// apiHandler owns request lifetime and the common JSON response envelope.
func (g *Gateway) apiHandler(next apiEndpoint) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
		defer cancel()
		out, err := next(r.WithContext(ctx))
		if err != nil {
			g.writeError(w, r, err)
			return
		}
		writeJSON(w, http.StatusOK, M{"data": out})
	}
}

func (g *Gateway) authenticatedAPI(next apiEndpoint) http.HandlerFunc {
	return g.apiHandler(func(r *http.Request) (any, error) {
		actor, err := g.Authenticate(r.Context(), bearer(r))
		if err != nil {
			return nil, err
		}
		if err := g.Rate(r.Context(), fmt.Sprintf("user:%d", actor.UserID), 1000, time.Minute); err != nil {
			return nil, err
		}
		return next(r)
	})
}

func (g *Gateway) publicAPI(next apiEndpoint) http.HandlerFunc {
	return g.apiHandler(func(r *http.Request) (any, error) {
		if err := g.Rate(r.Context(), "auth-ip:"+g.clientIP(r), 30, time.Minute); err != nil {
			return nil, err
		}
		return next(r)
	})
}

func (g *Gateway) limitAuthAccount(r *http.Request, username string) error {
	return g.Rate(r.Context(), "auth-account:"+fmt.Sprintf("%x", digest(username)), 10, time.Minute)
}
