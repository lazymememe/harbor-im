package im

// SyncEventsCommand contains only the parameters for sync.events.
type SyncEventsCommand struct {
	preferPage bool  // Internal scheduling hint from a gateway that has pending work.
	After      int64 `json:"after,omitempty"`
	Limit      int64 `json:"limit,omitempty"`
}

// SyncSnapshotCommand contains only the parameters for sync.snapshot.
type SyncSnapshotCommand struct {
}
