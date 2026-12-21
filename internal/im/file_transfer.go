package im

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"mime"
	"net/http"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

func (g *Gateway) Upload(ctx context.Context, access, fid string, body io.Reader) (any, error) {
	select {
	case g.Objects.slots <- struct{}{}:
		defer func() { <-g.Objects.slots }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	v, e := g.ClaimFileUpload(ctx, access, ClaimFileUploadCommand{FileID: fid})
	if e != nil {
		return nil, e
	}
	f := v.(M)
	buf, e := io.ReadAll(io.LimitReader(body, g.Config.MaxFile+1))
	if e == nil && int64(len(buf)) != number(f["size"]) {
		e = &Fault{Status: 400, Code: "invalid_file", Message: "actual size differs from declared size"}
	}
	if e == nil {
		detected, _, _ := mime.ParseMediaType(http.DetectContentType(buf))
		declared := str(f["mime"])
		if detected == "application/ogg" && declared == "audio/ogg" {
			detected = "audio/ogg"
		}
		if declared != "application/octet-stream" && detected != declared {
			e = &Fault{Status: 400, Code: "invalid_file", Message: fmt.Sprintf("detected type %s differs from declared type", detected)}
		}
	}
	if e == nil {
		_, e = g.Objects.Client.PutObject(ctx, &s3.PutObjectInput{
			Bucket:        &g.Objects.Bucket,
			Key:           aws.String(str(f["object_key"])),
			Body:          bytes.NewReader(buf),
			ContentLength: aws.Int64(int64(len(buf))),
			ContentType:   aws.String(str(f["mime"])),
		})
	}
	if e != nil {
		resetCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_, resetErr := g.ResetFileUpload(resetCtx, access, ResetFileUploadCommand{FileID: fid})
		if resetErr != nil {
			g.Log.Error("upload reset failed", "file_id", fid)
		}
		return nil, e
	}
	return g.CompleteFileUpload(ctx, access, CompleteFileUploadCommand{FileID: fid})
}

func (g *Gateway) Download(ctx context.Context, access, fid string) (M, io.ReadCloser, error) {
	v, e := g.AuthorizeFileDownload(ctx, access, AuthorizeFileDownloadCommand{FileID: fid})
	if e != nil {
		return nil, nil, e
	}
	f := v.(M)
	o, e := g.Objects.Client.GetObject(ctx, &s3.GetObjectInput{Bucket: &g.Objects.Bucket, Key: aws.String(str(f["object_key"]))})
	if e != nil {
		return nil, nil, e
	}
	return f, o.Body, nil
}
