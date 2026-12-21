ALTER TABLE users ADD COLUMN conversation_revision BIGINT NOT NULL DEFAULT 0;
ALTER TABLE conversations ADD COLUMN activity_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6);
UPDATE conversations c SET activity_at=COALESCE((SELECT MAX(m.created_at) FROM messages m WHERE m.conversation_id=c.id),c.created_at);
ALTER TABLE sessions ADD COLUMN push_version BIGINT NOT NULL DEFAULT 0;
ALTER TABLE outbox ADD COLUMN lease_token VARCHAR(32) NOT NULL DEFAULT '', ADD COLUMN lease_until DATETIME(6) NULL, ADD INDEX outbox_lease(status,lease_until,id);
ALTER TABLE push_jobs ADD COLUMN lease_token VARCHAR(32) NOT NULL DEFAULT '', ADD COLUMN lease_until DATETIME(6) NULL, ADD INDEX push_lease(status,lease_until,id);
