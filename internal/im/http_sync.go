package im

import "net/http"

func (g *Gateway) handleSyncEvents(r *http.Request) (any, error) {
	if err := validateQuery(r, "after", "limit"); err != nil {
		return nil, err
	}
	after, err := queryInt(r, "after")
	if err != nil {
		return nil, err
	}
	limit, err := queryInt(r, "limit")
	if err != nil {
		return nil, err
	}
	return g.SyncEvents(r.Context(), bearer(r), SyncEventsCommand{After: after, Limit: limit})
}

func (g *Gateway) handleSyncSnapshot(r *http.Request) (any, error) {
	if err := validateQuery(r); err != nil {
		return nil, err
	}
	return g.SyncSnapshot(r.Context(), bearer(r), SyncSnapshotCommand{})
}

func (g *Gateway) handleListNotifications(r *http.Request) (any, error) {
	if err := validateQuery(r, "after", "limit"); err != nil {
		return nil, err
	}
	after, err := queryInt(r, "after")
	if err != nil {
		return nil, err
	}
	limit, err := queryInt(r, "limit")
	if err != nil {
		return nil, err
	}
	return g.ListNotifications(r.Context(), bearer(r), ListNotificationsCommand{After: after, Limit: limit})
}
