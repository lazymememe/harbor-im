package im

import (
	"context"
	"errors"
	"sync"
	"time"
)

const (
	messageBatchSize             = 8
	messageBatchWait             = 2 * time.Millisecond
	messageQueueSize             = 1024
	messageConversationQueueSize = 256
)

type messageSendRequest struct {
	ctx     context.Context
	access  string
	command SendMessageCommand
	reply   chan messageSendResult
}

type messageSendResult struct {
	value any
	err   error
}

// Each active conversation has one bounded FIFO. The global slot limit also
// bounds the number of active conversations and their worker goroutines.
// MySQL remains the ordering authority across separate business processes.
type messageBatcher struct {
	service *Service
	ctx     context.Context
	cancel  context.CancelFunc
	mu      sync.Mutex
	queues  map[int64]chan messageSendRequest
	slots   chan struct{}
	wg      sync.WaitGroup
}

func newMessageBatcher(service *Service) *messageBatcher {
	ctx, cancel := context.WithCancel(context.Background())
	return &messageBatcher{service: service, ctx: ctx, cancel: cancel, queues: make(map[int64]chan messageSendRequest), slots: make(chan struct{}, messageQueueSize)}
}

func (b *messageBatcher) close() {
	b.mu.Lock()
	b.cancel()
	b.mu.Unlock()
	b.wg.Wait()
}

func (b *messageBatcher) send(ctx context.Context, access string, command SendMessageCommand) (any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	select {
	case b.slots <- struct{}{}:
	default:
		return nil, &Fault{Status: 503, Code: "busy", Message: "message queue full; retry"}
	}
	request := messageSendRequest{ctx: ctx, access: access, command: command, reply: make(chan messageSendResult, 1)}
	b.mu.Lock()
	if err := b.ctx.Err(); err != nil {
		b.mu.Unlock()
		<-b.slots
		return nil, err
	}
	queue, found := b.queues[command.ConversationID]
	if !found {
		queue = make(chan messageSendRequest, messageConversationQueueSize)
		b.queues[command.ConversationID] = queue
		b.wg.Add(1)
		go b.run(command.ConversationID, queue)
	}
	select {
	case queue <- request:
		b.mu.Unlock()
	default:
		b.mu.Unlock()
		<-b.slots
		return nil, &Fault{Status: 503, Code: "busy", Message: "conversation queue full; retry"}
	}
	select {
	case result := <-request.reply:
		return result.value, result.err
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-b.ctx.Done():
		return nil, b.ctx.Err()
	}
}

func (b *messageBatcher) run(cid int64, queue chan messageSendRequest) {
	defer b.wg.Done()
	for {
		batch := make([]messageSendRequest, 0, messageBatchSize)
		batch = append(batch, <-queue)
		timer := time.NewTimer(messageBatchWait)
	collect:
		for len(batch) < messageBatchSize {
			select {
			case request := <-queue:
				batch = append(batch, request)
			case <-timer.C:
				break collect
			case <-b.ctx.Done():
				break collect
			}
		}
		timer.Stop()
		b.process(batch)
		// Check emptiness under the enqueue lock so a sender cannot use a retiring queue.
		b.mu.Lock()
		if len(queue) == 0 {
			delete(b.queues, cid)
			b.mu.Unlock()
			return
		}
		b.mu.Unlock()
	}
}

func (b *messageBatcher) process(batch []messageSendRequest) {
	active := make([]messageSendRequest, 0, len(batch))
	for _, request := range batch {
		if err := request.ctx.Err(); err != nil {
			request.reply <- messageSendResult{err: err}
			<-b.slots
		} else {
			active = append(active, request)
		}
	}
	if len(active) == 0 {
		return
	}
	results := b.execute(active)
	for i, request := range active {
		request.reply <- results[i]
		<-b.slots
	}
}

func (b *messageBatcher) execute(active []messageSendRequest) (results []messageSendResult) {
	// Worker goroutines run outside the RPC interceptor's panic boundary.
	// runTx rolls back panics inside the transaction. Report an internal
	// failure to each caller and let idempotent retries resolve uncertain commits.
	defer func() {
		if recover() != nil {
			if b.service.Log != nil {
				b.service.Log.Error("message batch worker panic")
			}
			results = make([]messageSendResult, len(active))
			for i := range results {
				results[i].err = errors.New("message batch internal error")
			}
		}
	}()
	if len(active) == 1 {
		// A singleton retains the original request's cancellation and deadline.
		ctx, cancel := context.WithCancel(active[0].ctx)
		defer cancel()
		stop := context.AfterFunc(b.ctx, cancel)
		defer stop()
		value, err := b.service.sendMessageSingle(ctx, active[0].access, active[0].command)
		return []messageSendResult{{value: value, err: err}}
	}
	// A caller disconnecting after dispatch must not roll back other requests.
	// Their retries use the same client_msg_id to resolve an uncertain commit.
	ctx, cancel := context.WithTimeout(b.ctx, 10*time.Second)
	defer cancel()
	return b.service.sendMessageBatch(ctx, active)
}
