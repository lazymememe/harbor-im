package im

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"strings"
	"sync"
	"time"
)

const syncLookupBatchSize = 128
const syncLookupQueueSize = 1024

type syncLookupResult struct {
	high, floor int64
	err         error
}

type syncLookupRequest struct {
	hash  [32]byte
	ctx   context.Context
	reply chan syncLookupResult
}

// This batches live reads, not identities. Every batch queries current session
// revocation/expiry and watermarks; no authorization result survives a batch.
type syncLookupPool struct {
	db      *sql.DB
	metrics Metrics
	ctx     context.Context
	cancel  context.CancelFunc
	queue   chan syncLookupRequest
	wg      sync.WaitGroup
}

func newSyncLookupPool(db *sql.DB, metrics Metrics) *syncLookupPool {
	ctx, cancel := context.WithCancel(context.Background())
	p := &syncLookupPool{db: db, metrics: metrics, ctx: ctx, cancel: cancel, queue: make(chan syncLookupRequest, syncLookupQueueSize)}
	for i := 0; i < 2; i++ {
		p.wg.Add(1)
		go func() {
			defer p.wg.Done()
			p.run()
		}()
	}
	return p
}

func (p *syncLookupPool) close() {
	p.cancel()
	p.wg.Wait()
}

func (p *syncLookupPool) lookup(ctx context.Context, access string) (int64, int64, error) {
	r := syncLookupRequest{hash: sha256.Sum256([]byte(access)), ctx: ctx, reply: make(chan syncLookupResult, 1)}
	select {
	case p.queue <- r:
	case <-ctx.Done():
		return 0, 0, ctx.Err()
	case <-p.ctx.Done():
		return 0, 0, p.ctx.Err()
	}
	select {
	case result := <-r.reply:
		return result.high, result.floor, result.err
	case <-ctx.Done():
		return 0, 0, ctx.Err()
	case <-p.ctx.Done():
		return 0, 0, p.ctx.Err()
	}
}

func (p *syncLookupPool) run() {
	for {
		var first syncLookupRequest
		select {
		case <-p.ctx.Done():
			return
		case first = <-p.queue:
		}
		batch := make([]syncLookupRequest, 0, syncLookupBatchSize)
		batch = append(batch, first)
		timer := time.NewTimer(time.Millisecond)
	collect:
		for len(batch) < syncLookupBatchSize {
			select {
			case request := <-p.queue:
				batch = append(batch, request)
			case <-timer.C:
				break collect
			case <-p.ctx.Done():
				timer.Stop()
				return
			}
		}
		timer.Stop()
		active := batch[:0]
		for _, request := range batch {
			if request.ctx.Err() == nil {
				active = append(active, request)
			}
		}
		if len(active) == 0 {
			continue
		}
		p.metrics.SyncLookupTasks.Add(float64(len(active)))
		p.metrics.SyncLookupBatches.Inc()
		results, err := p.query(active)
		for _, request := range active {
			result, found := results[request.hash]
			if err != nil {
				result = syncLookupResult{err: err}
			} else if !found {
				result.err = sql.ErrNoRows
			}
			// A cancelled caller never blocks delivery to the rest of the batch.
			request.reply <- result
		}
	}
}

func (p *syncLookupPool) query(batch []syncLookupRequest) (map[[32]byte]syncLookupResult, error) {
	args := make([]any, 0, len(batch))
	seen := make(map[[32]byte]struct{}, len(batch))
	for _, request := range batch {
		if _, found := seen[request.hash]; !found {
			seen[request.hash] = struct{}{}
			args = append(args, request.hash[:])
		}
	}
	// A short caller deadline cannot cancel another user's shared SQL request.
	ctx, cancel := context.WithTimeout(p.ctx, 2*time.Second)
	defer cancel()
	where := strings.TrimSuffix(strings.Repeat("?,", len(args)), ",")
	rows, err := p.db.QueryContext(ctx, "SELECT a.access_hash,u.event_seq,u.event_floor FROM sessions a JOIN users u ON u.id=a.user_id WHERE a.access_hash IN ("+where+") AND a.revoked=0 AND a.access_expires>UTC_TIMESTAMP(6)", args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	results := make(map[[32]byte]syncLookupResult, len(args))
	for rows.Next() {
		var hash []byte
		var result syncLookupResult
		if err := rows.Scan(&hash, &result.high, &result.floor); err != nil {
			return nil, err
		}
		if len(hash) != sha256.Size {
			return nil, errors.New("invalid session digest")
		}
		var key [32]byte
		copy(key[:], hash)
		results[key] = result
	}
	return results, rows.Err()
}
