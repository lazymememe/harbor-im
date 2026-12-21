package im

import (
	"context"
	"database/sql"
	"errors"
	"net/http"
	"path/filepath"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

type Objects struct {
	Client *s3.Client
	Bucket string
	slots  chan struct{}
}

func NewObjects(c Config) *Objects {
	return &Objects{
		Client: s3.New(s3.Options{
			Region:           c.S3Region,
			Credentials:      credentials.NewStaticCredentialsProvider(c.S3Key, c.S3Secret, ""),
			BaseEndpoint:     aws.String(c.S3Endpoint),
			UsePathStyle:     true,
			HTTPClient:       &http.Client{Timeout: 60 * time.Second},
			RetryMaxAttempts: 2,
		}),
		Bucket: c.S3Bucket,
		slots:  make(chan struct{}, 4),
	}
}

func (o *Objects) Ensure(ctx context.Context) error {
	_, e := o.Client.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: &o.Bucket})
	if e == nil {
		return nil
	}
	_, e = o.Client.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: &o.Bucket})
	return e
}

func (o *Objects) Ready(ctx context.Context) error {
	_, e := o.Client.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: &o.Bucket})
	return e
}

func allowedMIME(s string) bool {
	switch s {
	case "image/png", "image/jpeg", "image/gif", "image/webp", "application/pdf", "text/plain", "application/octet-stream", "audio/mpeg", "audio/wave", "audio/ogg":
		return true
	}
	return false
}

func InitStorage(ctx context.Context, c Config) error {
	if err := validateStorageConfig(c); err != nil {
		return err
	}
	return NewObjects(c).Ensure(ctx)
}

func (s *Service) CleanupFiles(ctx context.Context) error {
	// Claim under the same file row lock used by message/profile references. External
	// deletion occurs after commit and is idempotently retried for deleting rows.
	v, e := s.transact(ctx, sql.LevelReadCommitted, func(t *Tx) any {
		rows := t.rows(`SELECT id,object_key FROM files WHERE status='deleting' OR (created_at<UTC_TIMESTAMP(6)-INTERVAL 1 DAY AND NOT EXISTS(SELECT 1 FROM messages WHERE file_id=files.id) AND NOT EXISTS(SELECT 1 FROM users WHERE avatar_id=files.id)) ORDER BY created_at LIMIT 50 FOR UPDATE SKIP LOCKED`)
		for _, r := range rows {
			t.exec("UPDATE files SET status='deleting' WHERE id=?", r["id"])
		}
		return rows
	})
	if e != nil {
		return e
	}
	var failures []error
	for _, r := range v.([]M) {
		_, e = s.Objects.Client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: &s.Objects.Bucket, Key: aws.String(str(r["object_key"]))})
		if e == nil {
			_, e = s.DB.ExecContext(ctx, "DELETE FROM files WHERE id=? AND status='deleting'", r["id"])
		}
		if e != nil {
			failures = append(failures, e)
		}
	}
	return errors.Join(failures...)
}

// InitiateFile executes file.initiate.
func (s *Service) InitiateFile(ctx context.Context, access string, in InitiateFileCommand) (any, error) {
	return s.withActor(ctx, access, sql.LevelReadCommitted, func(t *Tx, a Actor) any {
		require(bounded(in.Name, 1, 180) && filepath.Base(in.Name) == in.Name && !strings.ContainsAny(in.Name, "\x00\r\n\\"), 400, "invalid_input", "invalid file name")
		require(in.Size > 0 && in.Size <= s.Config.MaxFile && allowedMIME(in.MIME), 400, "invalid_file", "file must be 1-20MiB with an allowed MIME type")
		t.one("SELECT id FROM users WHERE id=? FOR UPDATE", a.UserID)
		require(t.count("SELECT COUNT(*) FROM files WHERE owner_id=? AND status IN ('pending','uploading')", a.UserID) < 20, 429, "upload_quota", "too many incomplete uploads")
		fid := id()
		t.exec("INSERT INTO files(id,owner_id,name,mime,size,object_key,status) VALUES(?,?,?,?,?,?,'pending')", fid, a.UserID, in.Name, in.MIME, in.Size, "private/"+fid)
		return M{"file_id": fid, "upload_path": "/v1/files/" + fid + "/content", "method": "PUT", "expires_in": 86400}
	})
}

// GetFileMetadata executes file.metadata.
func (s *Service) GetFileMetadata(ctx context.Context, access string, in GetFileMetadataCommand) (any, error) {
	return s.withActor(ctx, access, sql.LevelRepeatableRead, func(t *Tx, a Actor) any {
		lock := " FOR UPDATE"
		if t.readOnly {
			lock = ""
		}
		f := t.one("SELECT * FROM files WHERE id=?"+lock, in.FileID)
		require(f != nil, 404, "not_found", "file not found")

		require(str(f["status"]) == "ready", 404, "not_found", "file not ready")
		allowed := number(f["owner_id"]) == a.UserID || t.count("SELECT COUNT(*) FROM users WHERE avatar_id=?", in.FileID) > 0
		if !allowed {
			allowed = t.count(`SELECT COUNT(*) FROM messages x JOIN members m ON m.conversation_id=x.conversation_id JOIN conversations c ON c.id=x.conversation_id WHERE x.file_id=? AND x.recalled=0 AND m.user_id=? AND m.active=1 AND c.dissolved=0 AND x.seq>GREATEST(m.joined_seq,m.clear_seq) AND NOT EXISTS(SELECT 1 FROM message_deletions d WHERE d.user_id=? AND d.message_id=x.id)`, in.FileID, a.UserID, a.UserID) > 0
		}
		require(allowed, 403, "forbidden", "file is not accessible")

		delete(f, "object_key")
		return f
	})
}

// ClaimFileUpload executes file.claim.
func (s *Service) ClaimFileUpload(ctx context.Context, access string, in ClaimFileUploadCommand) (any, error) {
	return s.withActor(ctx, access, sql.LevelReadCommitted, func(t *Tx, a Actor) any {
		lock := " FOR UPDATE"
		if t.readOnly {
			lock = ""
		}
		f := t.one("SELECT * FROM files WHERE id=?"+lock, in.FileID)
		require(f != nil, 404, "not_found", "file not found")

		require(number(f["owner_id"]) == a.UserID, 403, "forbidden", "file owner required")
		require(str(f["status"]) == "pending" && time.Since(f["created_at"].(time.Time)) < 24*time.Hour, 409, "upload_state", "upload is not pending or has expired")
		t.exec("UPDATE files SET status='uploading' WHERE id=?", in.FileID)
		return f
	})
}

// ResetFileUpload executes file.reset.
func (s *Service) ResetFileUpload(ctx context.Context, access string, in ResetFileUploadCommand) (any, error) {
	return s.withActor(ctx, access, sql.LevelReadCommitted, func(t *Tx, a Actor) any {
		lock := " FOR UPDATE"
		if t.readOnly {
			lock = ""
		}
		f := t.one("SELECT * FROM files WHERE id=?"+lock, in.FileID)
		require(f != nil, 404, "not_found", "file not found")

		require(number(f["owner_id"]) == a.UserID, 403, "forbidden", "file owner required")
		t.exec("UPDATE files SET status='pending' WHERE id=? AND status='uploading'", in.FileID)
		return M{"file_id": in.FileID}
	})
}

// CompleteFileUpload executes file.complete.
func (s *Service) CompleteFileUpload(ctx context.Context, access string, in CompleteFileUploadCommand) (any, error) {
	return s.withActor(ctx, access, sql.LevelReadCommitted, func(t *Tx, a Actor) any {
		lock := " FOR UPDATE"
		if t.readOnly {
			lock = ""
		}
		f := t.one("SELECT * FROM files WHERE id=?"+lock, in.FileID)
		require(f != nil, 404, "not_found", "file not found")

		require(number(f["owner_id"]) == a.UserID && str(f["status"]) == "uploading", 409, "upload_state", "upload cannot be completed")
		t.exec("UPDATE files SET status='ready' WHERE id=?", in.FileID)
		return M{"file_id": in.FileID, "ready": true}
	})
}

// AuthorizeFileDownload executes file.download.
func (s *Service) AuthorizeFileDownload(ctx context.Context, access string, in AuthorizeFileDownloadCommand) (any, error) {
	return s.withActor(ctx, access, sql.LevelRepeatableRead, func(t *Tx, a Actor) any {
		lock := " FOR UPDATE"
		if t.readOnly {
			lock = ""
		}
		f := t.one("SELECT * FROM files WHERE id=?"+lock, in.FileID)
		require(f != nil, 404, "not_found", "file not found")

		require(str(f["status"]) == "ready", 404, "not_found", "file not ready")
		allowed := number(f["owner_id"]) == a.UserID || t.count("SELECT COUNT(*) FROM users WHERE avatar_id=?", in.FileID) > 0
		if !allowed {
			allowed = t.count(`SELECT COUNT(*) FROM messages x JOIN members m ON m.conversation_id=x.conversation_id JOIN conversations c ON c.id=x.conversation_id WHERE x.file_id=? AND x.recalled=0 AND m.user_id=? AND m.active=1 AND c.dissolved=0 AND x.seq>GREATEST(m.joined_seq,m.clear_seq) AND NOT EXISTS(SELECT 1 FROM message_deletions d WHERE d.user_id=? AND d.message_id=x.id)`, in.FileID, a.UserID, a.UserID) > 0
		}
		require(allowed, 403, "forbidden", "file is not accessible")

		return f
	})
}
