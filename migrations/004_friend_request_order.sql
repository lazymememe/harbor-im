ALTER TABLE friend_requests ADD INDEX friend_request_order (recipient_id,created_at DESC,sender_id DESC);
