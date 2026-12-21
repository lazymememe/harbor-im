CREATE TABLE IF NOT EXISTS message_log_control (
 id INT PRIMARY KEY, mode VARCHAR(12) NOT NULL, generation VARCHAR(100) NOT NULL DEFAULT '',
 archive_offset BIGINT NOT NULL DEFAULT 0
) ENGINE=InnoDB;
INSERT INTO message_log_control(id,mode) SELECT 1,'mysql' WHERE NOT EXISTS(SELECT 1 FROM message_log_control WHERE id=1);
