package im

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"strings"
	"time"

	"google.golang.org/grpc"
	_ "google.golang.org/grpc/balancer/roundrobin"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/resolver"
	"google.golang.org/grpc/resolver/manual"
	"google.golang.org/grpc/status"

	pb "harbor-im/api/rpc"
	"harbor-im/pkg/rpcsecurity"
)

const rpcLimit = 8 << 20

type rpcBusiness struct {
	pb.UnimplementedBusinessServer
	service *Service
}

type remoteBusiness struct {
	conn   *grpc.ClientConn
	client pb.BusinessClient
}

// NewRPCServer authenticates gateway certificates before accepting RPCs.
func (s *Service) NewRPCServer() (*grpc.Server, error) {
	tlsConfig, err := rpcsecurity.NewServerTLS(s.Config.GRPCCA, s.Config.GRPCCert, s.Config.GRPCKey)
	if err != nil {
		return nil, err
	}
	opts := []grpc.ServerOption{grpc.MaxRecvMsgSize(rpcLimit), grpc.MaxSendMsgSize(rpcLimit), grpc.UnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (out any, err error) {
		s.Metrics.RPCRequests.Inc()
		// Bound callers which omit a deadline. Existing shorter deadlines propagate.
		ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
		defer func() {
			if recover() != nil {
				s.Log.Error("rpc handler panic", "method", info.FullMethod)
				out = nil
				err = status.Error(codes.Internal, "internal error")
			}
		}()
		return next(ctx, req)
	})}
	opts = append(opts, grpc.Creds(credentials.NewTLS(tlsConfig)))
	server := grpc.NewServer(opts...)
	pb.RegisterBusinessServer(server, &rpcBusiness{service: s})
	return server, nil
}

// The gateway receives one immutable RPC connection at construction.
func newRemoteBusiness(c Config) (*remoteBusiness, error) {
	tlsConfig, err := rpcsecurity.NewClientTLS(c.GRPCCA, c.GRPCCert, c.GRPCKey, c.GRPCServerName)
	if err != nil {
		return nil, err
	}
	creds := credentials.NewTLS(tlsConfig)
	target := c.GRPCBackend
	opts := []grpc.DialOption{grpc.WithTransportCredentials(creds), grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(rpcLimit), grpc.MaxCallSendMsgSize(rpcLimit))}
	if strings.Contains(target, ",") {
		builder := manual.NewBuilderWithScheme("harbor")
		addresses := []resolver.Address{}
		for _, address := range strings.Split(target, ",") {
			addresses = append(addresses, resolver.Address{Addr: strings.TrimSpace(address)})
		}
		builder.InitialState(resolver.State{Addresses: addresses})
		opts = append(opts, grpc.WithResolvers(builder), grpc.WithDefaultServiceConfig(`{"loadBalancingConfig":[{"round_robin":{}}]}`))
		target = "harbor:///business"
	}
	conn, err := grpc.NewClient(target, opts...)
	if err != nil {
		return nil, err
	}
	return &remoteBusiness{conn: conn, client: pb.NewBusinessClient(conn)}, nil
}

func rpcTransportError(err error) error {
	if err == nil {
		return nil
	}
	if status.Code(err) == codes.Canceled {
		return context.Canceled
	}
	if status.Code(err) == codes.DeadlineExceeded {
		return &Fault{Status: 504, Code: "backend_timeout", Message: "business service deadline exceeded"}
	}
	return &Fault{Status: 503, Code: "backend_unavailable", Message: "business service unavailable"}
}

func rpcFault(err error) (*pb.Fault, error) {
	if err == nil {
		return nil, nil
	}
	var f *Fault
	if errors.As(err, &f) {
		return &pb.Fault{HttpStatus: int32(f.Status), Code: f.Code, Message: f.Message}, nil
	}
	if errors.Is(err, context.Canceled) {
		return nil, status.Error(codes.Canceled, "request cancelled")
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return nil, status.Error(codes.DeadlineExceeded, "request timed out")
	}
	return nil, status.Error(codes.Internal, "internal error")
}

func fromRPCFault(f *pb.Fault) error {
	if f == nil {
		return nil
	}
	return &Fault{Status: int(f.HttpStatus), Code: f.Code, Message: f.Message}
}

func (b *rpcBusiness) Execute(ctx context.Context, in *pb.ExecuteRequest) (*pb.ExecuteResponse, error) {
	if in.Operation == "message.send" || in.Operation == "sync.events" {
		return nil, status.Error(codes.InvalidArgument, "use the typed RPC for this operation")
	}
	if len(in.InputJson) > 65536 {
		return nil, status.Error(codes.ResourceExhausted, "command too large")
	}
	if len(bytes.TrimSpace(in.InputJson)) == 0 {
		return nil, status.Error(codes.InvalidArgument, "invalid command")
	}
	out, err := dispatchOperation(ctx, b.service, in.AccessToken, in.Operation, in.InputJson)
	if errors.Is(err, errInvalidCommand) {
		return nil, status.Error(codes.InvalidArgument, "invalid command")
	}
	f, err := rpcFault(err)
	if err != nil {
		return nil, err
	}
	if f != nil {
		return &pb.ExecuteResponse{Fault: f}, nil
	}
	payload, err := json.Marshal(out)
	if err != nil {
		return nil, status.Error(codes.Internal, "encoding failed")
	}
	return &pb.ExecuteResponse{ResultJson: payload}, nil
}

func (b *rpcBusiness) Authenticate(ctx context.Context, in *pb.AuthenticateRequest) (*pb.AuthenticateResponse, error) {
	a, err := b.service.Authenticate(ctx, in.AccessToken)
	f, err := rpcFault(err)
	if err != nil {
		return nil, err
	}
	return &pb.AuthenticateResponse{UserId: a.UserID, SessionId: a.SessionID, ExpiresUnixNano: a.Expires.UnixNano(), Fault: f}, nil
}

func (b *rpcBusiness) Ready(ctx context.Context, _ *pb.ReadyRequest) (*pb.ReadyResponse, error) {
	if err := b.service.dependenciesReady(ctx); err != nil {
		return nil, status.Error(codes.Unavailable, "dependencies unavailable")
	}
	return &pb.ReadyResponse{}, nil
}

// Keep internal query shapes and int64 precision across the JSON envelope.
func restoreRPCValue(v any) any {
	switch x := v.(type) {
	case map[string]any:
		out := M{}
		for k, v := range x {
			out[k] = restoreRPCValue(v)
		}
		return out
	case []any:
		maps := make([]M, 0, len(x))
		allMaps := true
		for i, v := range x {
			x[i] = restoreRPCValue(v)
			if m, ok := x[i].(M); ok {
				maps = append(maps, m)
			} else {
				allMaps = false
			}
		}
		if allMaps {
			return maps
		}
		return x
	default:
		return v
	}
}

func (r *remoteBusiness) authenticate(ctx context.Context, access string) (Actor, error) {
	out, err := r.client.Authenticate(ctx, &pb.AuthenticateRequest{AccessToken: access})
	if err != nil {
		return Actor{}, rpcTransportError(err)
	}
	if err = fromRPCFault(out.Fault); err != nil {
		return Actor{}, err
	}
	return Actor{UserID: out.UserId, SessionID: out.SessionId, Expires: time.Unix(0, out.ExpiresUnixNano).UTC()}, nil
}

// ServeBusiness runs the private gRPC listener plus the operational endpoint.
func (s *Service) ServeBusiness(ctx context.Context) error {
	server, err := s.NewRPCServer()
	if err != nil {
		return err
	}
	defer server.Stop()
	listener, err := net.Listen("tcp", s.Config.GRPCAddr)
	if err != nil {
		return err
	}
	defer listener.Close()
	addr := env("BUSINESS_METRICS_ADDR", ":9091")
	operationalListener, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	defer operationalListener.Close()
	directCtx, stopDirect := context.WithCancel(ctx)
	directDone := make(chan struct{})
	go func() {
		defer close(directDone)
		s.runOutboxDirect(directCtx)
	}()
	defer func() {
		stopDirect()
		<-directDone
	}()
	operational := &http.Server{Handler: s.OperationalHandler(), ReadHeaderTimeout: 5 * time.Second}
	failures := make(chan error, 2)
	go func() { failures <- server.Serve(listener) }()
	go func() { failures <- operational.Serve(operationalListener) }()
	var result error
	select {
	case <-ctx.Done():
	case result = <-failures:
	}
	drained := make(chan struct{})
	go func() {
		server.GracefulStop()
		close(drained)
	}()
	select {
	case <-drained:
	case <-time.After(10 * time.Second):
		server.Stop()
		<-drained
	}
	stop, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	shutdownErr := operational.Shutdown(stop)
	if shutdownErr != nil {
		_ = operational.Close()
	}
	return errors.Join(result, shutdownErr)
}

func (b *rpcBusiness) SendMessage(ctx context.Context, in *pb.SendMessageRequest) (*pb.SendMessageResponse, error) {
	out, err := b.service.SendMessage(ctx, in.AccessToken, SendMessageCommand{
		ConversationID: in.ConversationId,
		ClientMsgID:    in.ClientMsgId,
		Kind:           in.Kind,
		Text:           in.Text,
		FileID:         in.FileId,
		ReplySeq:       in.ReplySeq,
		Mentions:       in.Mentions,
		MentionAll:     in.MentionAll,
	})
	f, err := rpcFault(err)
	if err != nil {
		return nil, err
	}
	if f != nil {
		return &pb.SendMessageResponse{Fault: f}, nil
	}
	ack := out.(M)
	return &pb.SendMessageResponse{
		Status:         str(ack["status"]),
		Duplicate:      flag(ack["duplicate"]),
		ConversationId: number(ack["conversation_id"]),
		Seq:            number(ack["seq"]),
		MessageId:      number(ack["message_id"]),
	}, nil
}

func (r *remoteBusiness) SendMessage(ctx context.Context, access string, in SendMessageCommand) (any, error) {
	ack, err := r.client.SendMessage(ctx, &pb.SendMessageRequest{
		AccessToken:    access,
		ConversationId: in.ConversationID,
		ClientMsgId:    in.ClientMsgID,
		Kind:           in.Kind,
		Text:           in.Text,
		FileId:         in.FileID,
		ReplySeq:       in.ReplySeq,
		Mentions:       in.Mentions,
		MentionAll:     in.MentionAll,
	})
	if err != nil {
		return nil, rpcTransportError(err)
	}
	if err = fromRPCFault(ack.Fault); err != nil {
		return nil, err
	}
	return M{
		"status":          ack.Status,
		"duplicate":       ack.Duplicate,
		"conversation_id": ack.ConversationId,
		"seq":             ack.Seq,
		"message_id":      ack.MessageId,
	}, nil
}

func (b *rpcBusiness) SyncEvents(ctx context.Context, in *pb.SyncEventsRequest) (*pb.SyncEventsResponse, error) {
	out, err := b.service.SyncEvents(ctx, in.AccessToken, SyncEventsCommand{After: in.After, Limit: in.Limit, preferPage: in.PreferPage})
	f, err := rpcFault(err)
	if err != nil {
		return nil, err
	}
	if f != nil {
		return &pb.SyncEventsResponse{Fault: f}, nil
	}
	return syncEventsResponse(out.(M))
}

// syncEventsResponse encodes both local and JSON-forwarded business results.
func syncEventsResponse(data M) (*pb.SyncEventsResponse, error) {
	events := make([]*pb.UserEvent, 0)
	for _, event := range data["events"].([]M) {
		// A local SQL result contains time.Time, while the same result
		// reconstructed from JSON contains RFC3339 text.
		created, ok := event["created_at"].(time.Time)
		if !ok {
			var err error
			created, err = time.Parse(time.RFC3339Nano, str(event["created_at"]))
			if err != nil {
				return nil, status.Error(codes.Internal, "invalid event timestamp")
			}
		}
		events = append(events, &pb.UserEvent{
			Seq:       number(event["seq"]),
			Kind:      str(event["kind"]),
			DataJson:  []byte(encoded(event["data"])),
			CreatedAt: created.Format(time.RFC3339Nano),
		})
	}
	return &pb.SyncEventsResponse{
		Events:        events,
		NextCursor:    number(data["next_cursor"]),
		HighWatermark: number(data["high_watermark"]),
		HasMore:       flag(data["has_more"]),
	}, nil
}

func (r *remoteBusiness) SyncEvents(ctx context.Context, access string, in SyncEventsCommand) (any, error) {
	out, err := r.client.SyncEvents(ctx, &pb.SyncEventsRequest{AccessToken: access, After: in.After, Limit: in.Limit, PreferPage: in.preferPage})
	if err != nil {
		return nil, rpcTransportError(err)
	}
	if err = fromRPCFault(out.Fault); err != nil {
		return nil, err
	}
	events := make([]M, 0, len(out.Events))
	for _, event := range out.Events {
		var data M
		decoder := json.NewDecoder(bytes.NewReader(event.DataJson))
		decoder.UseNumber()
		if err = decoder.Decode(&data); err != nil {
			return nil, errors.New("invalid backend event")
		}
		events = append(events, M{"seq": event.Seq, "event_id": event.Seq, "kind": event.Kind, "data": data, "created_at": event.CreatedAt})
	}
	return M{"events": events, "next_cursor": out.NextCursor, "high_watermark": out.HighWatermark, "has_more": out.HasMore}, nil
}
