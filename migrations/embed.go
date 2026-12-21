package migrations

import "embed"

//go:embed *.sql
var Files embed.FS

// Ordered is append-only. Never edit a migration already applied to a database.
var Ordered = []string{"001_init.sql", "002_delivery_and_lists.sql", "003_message_log.sql", "004_friend_request_order.sql"}

//go:embed 001_init.sql
var Initial string
