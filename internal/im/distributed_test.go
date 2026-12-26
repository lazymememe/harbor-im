package im

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"

	pb "harbor-im/api/rpc"
	"harbor-im/pkg/rpcsecurity"
)

func TestRPCIntegerPrecisionAndShapes(t *testing.T) {
	var v any
	d := json.NewDecoder(strings.NewReader(`{"events":[{"event_id":9007199254740993}],"empty":[]}`))
	d.UseNumber()
	if err := d.Decode(&v); err != nil {
		t.Fatal(err)
	}
	m := restoreRPCValue(v).(M)
	if number(m["events"].([]M)[0]["event_id"]) != 9007199254740993 {
		t.Fatal("integer precision lost")
	}
	if _, ok := m["empty"].([]M); !ok {
		t.Fatal("empty query result shape changed")
	}
}

func TestKafkaConfigurationRejectedBeforeStartup(t *testing.T) {
	for _, c := range []Config{
		{KafkaBrokers: "127.0.0.1:19092", KafkaTopic: ""},
		{KafkaBrokers: "127.0.0.1:19092,", KafkaTopic: "events"},
		{KafkaBrokers: "invalid", KafkaTopic: "events"},
	} {
		if _, err := Open(c); err == nil || !strings.Contains(err.Error(), "KAFKA_") {
			t.Fatal("invalid Kafka configuration was not rejected before dependency initialization", err)
		}
	}
}

func TestGatewayRequiresRemoteAndDoesNotOpenSQL(t *testing.T) {
	c := Config{
		GRPCBackend:  "127.0.0.1:1",
		GRPCSecret:   strings.Repeat("a", 32),
		KafkaBrokers: "127.0.0.1:1",
		KafkaTopic:   "test",
		KafkaGroup:   "unit",
		S3Key:        "test",
		S3Secret:     "test",
		DSN:          "this is not a valid mysql DSN",
	}
	applyTestClientTLS(t, &c)
	gateway, err := OpenGateway(c)
	if err != nil {
		t.Fatal("gateway should not parse or use SQL credentials", err)
	}
	defer gateway.Close()
	if gateway.Config.DSN != "" {
		t.Fatal("gateway retained SQL credentials")
	}
	c.GRPCBackend = ""
	if g, err := OpenGateway(c); err == nil {
		g.Close()
		t.Fatal("missing RPC configuration enabled a local execution path")
	}
	c.GRPCBackend = "127.0.0.1:1"
	c.KafkaBrokers = ""
	if g, err := OpenGateway(c); err == nil {
		g.Close()
		t.Fatal("missing Kafka configuration enabled Redis event publishing")
	}
}

// Publish from a fresh client before consumer startup can mask a leader readiness race.
func testKafkaImmediatePublish(t *testing.T, c Config) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	c.KafkaTopic += "-immediate-" + id()
	if err := InitKafka(ctx, c); err != nil {
		t.Fatal(err)
	}
	events := newKafkaEvents(c)
	defer events.Close()
	for uid := int64(1001); uid <= 1003; uid++ {
		if err := events.Publish(ctx, uid, 1); err != nil {
			t.Fatal(err)
		}
	}
}

func testDistributed(t *testing.T, base Config) {
	c := base
	c.KafkaBrokers = env("HARBOR_KAFKA_BROKERS", "127.0.0.1:19092")
	c.KafkaTopic = "harbor-im.test-" + id()
	c.KafkaGroup = "gateway-one"
	c.GRPCSecret = token()
	business, err := Open(c)
	if err != nil {
		t.Fatal(err)
	}
	defer business.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err = business.InitKafka(ctx); err != nil {
		t.Fatal(err)
	}
	t.Run("KafkaImmediatePublish", func(t *testing.T) {
		testKafkaImmediatePublish(t, c)
	})
	applyTestServerTLS(t, &c)
	business.Config = c
	server, err := business.NewRPCServer()
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	serverDone := make(chan error, 1)
	go func() { serverDone <- server.Serve(listener) }()
	defer func() {
		server.Stop()
		listener.Close()
		<-serverDone
	}()
	c.GRPCBackend = listener.Addr().String()
	c.DSN = "" // The production gateway must work with no database credentials.
	applyTestClientTLS(t, &c)
	gateway, err := OpenGateway(c)
	if err != nil {
		t.Fatal(err)
	}
	defer gateway.Close()

	t.Run("ServiceAuthenticationAndMalformedCommand", func(t *testing.T) {
		tlsConfig, err := rpcsecurity.NewClientTLS(c.GRPCCA, c.GRPCCert, c.GRPCKey, c.GRPCServerName)
		if err != nil {
			t.Fatal(err)
		}
		conn, err := grpc.NewClient(c.GRPCBackend, grpc.WithTransportCredentials(credentials.NewTLS(tlsConfig)))
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		client := pb.NewBusinessClient(conn)
		authenticated := ctx
		if _, err = client.Execute(authenticated, &pb.ExecuteRequest{Operation: "message.send", InputJson: []byte(`{}`)}); status.Code(err) != codes.InvalidArgument {
			t.Fatal("generic Execute accepted a typed operation", err)
		}

		if _, err = client.Execute(authenticated, &pb.ExecuteRequest{Operation: "auth.register", InputJson: []byte(`{"unknown":1}`)}); status.Code(err) != codes.InvalidArgument {
			t.Fatal("invalid command accepted", err)
		}
		deadline, stop := context.WithDeadline(ctx, time.Now().Add(-time.Second))
		defer stop()
		if _, err = gateway.GetProfile(deadline, "", GetProfileCommand{}); err == nil {
			t.Fatal("deadline not propagated")
		}
	})
	t.Run("KafkaBroadcastConsumerRestartAndDuplicates", func(t *testing.T) {
		uid := int64(9223372036854775700)
		type consumer struct {
			events chan EventHint
			stop   context.CancelFunc
			done   chan error
		}
		start := func(group string) consumer {
			cctx, stop := context.WithCancel(ctx)
			v := consumer{make(chan EventHint, 16), stop, make(chan error, 1)}
			go func() {
				v.done <- business.kafka.Consume(cctx, group, func(_ context.Context, h EventHint) error {
					if h.UserID == uid {
						v.events <- h
					}
					return nil
				})
			}()
			return v
		}
		first, second := start("broadcast-a"), start("broadcast-b")
		defer func() {
			first.stop()
			second.stop()
			<-first.done
			<-second.done
		}()
		receive := func(ch chan EventHint, cursor int64) {
			t.Helper()
			timer := time.NewTimer(20 * time.Second)
			defer timer.Stop()
			for {
				select {
				case h := <-ch:
					if h.Cursor == cursor {
						return
					}
				case <-timer.C:
					t.Fatal("consumer did not receive broadcast", cursor)
				}
			}
		}
		if err = business.kafka.Publish(ctx, uid, 1); err != nil {
			t.Fatal(err)
		}
		receive(first.events, 1)
		receive(second.events, 1)
		first.stop()
		<-first.done
		first = start("broadcast-a")
		if err = business.kafka.Publish(ctx, uid, 2); err != nil {
			t.Fatal(err)
		}
		receive(first.events, 2)
		receive(second.events, 2)
		// Duplicate publication is allowed; it remains a hint, not a new DB event.
		if err = business.kafka.Publish(ctx, uid, 2); err != nil {
			t.Fatal(err)
		}
		receive(first.events, 2)
		receive(second.events, 2)
	})
	t.Run("KafkaTargetedGatewayRouting", func(t *testing.T) { testKafkaTargetedGatewayRouting(t, c) })
	t.Run("KafkaBatchedGatewayRouting", func(t *testing.T) {
		batched := c
		batched.KafkaRouteBatching = true
		testKafkaTargetedGatewayRouting(t, batched)
	})
	t.Run("KafkaRoutingFailureReplaysHint", func(t *testing.T) { testKafkaRoutingFailureReplay(t, business.kafka) })
	t.Run("KafkaBatchFailureReplaysAllHints", func(t *testing.T) { testKafkaBatchFailureReplay(t, business.kafka) })
	t.Run("OutboxPublishFailureThenRecovery", func(t *testing.T) {
		u := user(t, gateway)
		var jobID int64
		if err = business.DB.QueryRow("SELECT id FROM outbox WHERE user_id=? ORDER BY id LIMIT 1", u.uid).Scan(&jobID); err != nil {
			t.Fatal(err)
		}
		// Isolated harbor_test suite, no other workers run during this subtest.
		if _, err = business.DB.Exec("UPDATE outbox SET status='done' WHERE id<?", jobID); err != nil {
			t.Fatal(err)
		}
		bad := business.Config
		bad.KafkaBrokers = "127.0.0.1:1"
		unavailable, e := Open(bad)
		if e != nil {
			t.Fatal(e)
		}
		defer unavailable.Close()
		worked, e := unavailable.WorkOutbox(ctx)
		if !worked || e != nil {
			t.Fatal("failed publication did not preserve retry intent", worked, e)
		}
		var state, reason string
		if e = business.DB.QueryRow("SELECT status,last_error FROM outbox WHERE id=?", jobID).Scan(&state, &reason); e != nil || state != "pending" || reason != "kafka_publish_failed" {
			t.Fatal("task lost on failure", state, reason, e)
		}
		if _, e = business.DB.Exec("UPDATE outbox SET available_at=UTC_TIMESTAMP(6) WHERE id=?", jobID); e != nil {
			t.Fatal(e)
		}
		if worked, e = business.WorkOutbox(ctx); !worked || e != nil {
			t.Fatal(e)
		}
		if e = business.DB.QueryRow("SELECT status FROM outbox WHERE id=?", jobID).Scan(&state); e != nil || state != "done" {
			t.Fatal("retry did not complete", state, e)
		}
	})
	t.Run("HTTPWebSocketViaGRPCAndKafka", func(t *testing.T) { testRealtime(t, business, business.Config) })
	t.Run("KafkaConsumerUnavailableStillCatchesUp", func(t *testing.T) {
		bad := c
		bad.KafkaBrokers = "127.0.0.1:1"
		bad.KafkaGroup = "unavailable-consumer"
		isolated, e := OpenGateway(bad)
		if e != nil {
			t.Fatal(e)
		}
		defer isolated.Close()
		hctx, stop := context.WithCancel(ctx)
		defer stop()
		h, hub := isolated.Handler(hctx)
		api := httptest.NewServer(h)
		defer api.Close()
		defer hub.Shutdown()
		a, b := user(t, gateway), user(t, gateway)
		cid := direct(t, gateway, a, b)
		socket := ws(t, api.URL, b, 0)
		defer socket.Close()
		send(t, gateway, a, cid, "recover without kafka consumer")
		readUntil(t, socket, eventKind("message.created"))
	})
	t.Run("FilesViaRPCAndS3", func(t *testing.T) {
		h, hub := gateway.Handler(ctx)
		api := httptest.NewServer(h)
		defer api.Close()
		defer hub.Shutdown()
		u := user(t, gateway)
		data := []byte("file through gateway and grpc")
		f := request(t, api.URL, "POST", "/v1/files", u.access, M{"name": "rpc.txt", "mime": "text/plain", "size": len(data)}, 200)["data"].(map[string]any)
		fid := str(f["file_id"])
		req, _ := http.NewRequest("PUT", api.URL+"/v1/files/"+fid+"/content", bytes.NewReader(data))
		req.Header.Set("Authorization", "Bearer "+u.access)
		res, e := http.DefaultClient.Do(req)
		if e != nil {
			t.Fatal(e)
		}
		res.Body.Close()
		if res.StatusCode != 200 {
			t.Fatal("upload failed", res.StatusCode)
		}
		req, _ = http.NewRequest("GET", api.URL+"/v1/files/"+fid+"/content", nil)
		req.Header.Set("Authorization", "Bearer "+u.access)
		res, e = http.DefaultClient.Do(req)
		if e != nil {
			t.Fatal(e)
		}
		defer res.Body.Close()
		got, e := io.ReadAll(res.Body)
		if e != nil || res.StatusCode != 200 || !bytes.Equal(got, data) {
			t.Fatal("download failed", res.StatusCode, e)
		}
	})
	t.Run("TypedMessageIdempotencyAndExactSync", func(t *testing.T) {
		a, b := user(t, gateway), user(t, gateway)
		cid := direct(t, gateway, a, b)
		input := SendMessageCommand{ConversationID: cid, ClientMsgID: "typed-retry", Kind: "text", Text: "typed protobuf send"}
		first := call(t, gateway, a, "message.send", input).(M)
		second := call(t, gateway, a, "message.send", input).(M)
		if number(first["message_id"]) != number(second["message_id"]) || !flag(second["duplicate"]) {
			t.Fatal("typed RPC broke idempotency")
		}
		input.Text = "different"
		fault(t, gateway, a, "message.send", input, 409)
		u := user(t, gateway)
		const high int64 = 9007199254740993
		if _, err = business.DB.Exec("UPDATE users SET event_seq=?,event_floor=? WHERE id=?", high, high-1, u.uid); err != nil {
			t.Fatal(err)
		}
		if _, err = business.DB.Exec("INSERT INTO events(user_id,seq,kind,data) VALUES(?,?,?,?)", u.uid, high, "test.precision", `{"conversation_id":9007199254740993}`); err != nil {
			t.Fatal(err)
		}
		page := call(t, gateway, u, "sync.events", SyncEventsCommand{After: high - 1}).(M)
		events := page["events"].([]M)
		if number(page["high_watermark"]) != high || len(events) != 1 || number(events[0]["seq"]) != high || number(events[0]["data"].(M)["conversation_id"]) != high {
			t.Fatal("typed sync lost integer precision", page)
		}
	})
	t.Run("UploadResetOwnedByBusiness", func(t *testing.T) {
		a, b := user(t, gateway), user(t, gateway)
		fid := str(call(t, gateway, a, "file.initiate", InitiateFileCommand{Name: "bad.png", MIME: "image/png", Size: 5}).(M)["file_id"])
		if _, err = gateway.Upload(ctx, a.access, fid, strings.NewReader("hello")); err == nil {
			t.Fatal("spoofed image accepted")
		}
		var state string
		if err = business.DB.QueryRow("SELECT status FROM files WHERE id=?", fid).Scan(&state); err != nil || state != "pending" {
			t.Fatal("RPC upload reset failed", state, err)
		}
		fault(t, gateway, b, "file.reset", ResetFileUploadCommand{FileID: fid}, 403)
	})
	t.Run("BackendUnavailableNeverFallsBack", func(t *testing.T) {
		server.Stop()
		callCtx, stop := context.WithTimeout(ctx, time.Second)
		defer stop()
		_, e := gateway.Register(callCtx, RegisterCommand{
			Username:    "no_fallback_" + id()[:8],
			Password:    "correct-horse-battery",
			DeviceID:    "one",
			DeviceName:  "test",
			DisplayName: "must not register",
		})
		var f *Fault
		if !errors.As(e, &f) || (f.Status != 503 && f.Status != 504) {
			t.Fatal("missing unavailable response", e)
		}
		var count int
		if e = business.DB.QueryRow("SELECT COUNT(*) FROM users WHERE display_name='must not register'").Scan(&count); e != nil || count != 0 {
			t.Fatal("gateway bypassed backend", count, e)
		}
	})
}

// Keep the integration opt-in explicit rather than silently skipping Kafka.
func distributedEnabled() bool { return os.Getenv("HARBOR_DISTRIBUTED") == "1" }
