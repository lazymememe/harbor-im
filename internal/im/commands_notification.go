package im

// ListNotificationsCommand contains only the parameters for notification.list.
type ListNotificationsCommand struct {
	After int64 `json:"after,omitempty"`
	Limit int64 `json:"limit,omitempty"`
}
