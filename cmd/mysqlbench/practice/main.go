package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math"
	"net/http"
	"os"
	"sort"
	"time"

	"github.com/gorilla/websocket"

	"harbor-im/internal/client"
)

type messageLocation struct {
	ConversationID int64 `json:"conversation_id"`
	Seq            int64 `json:"seq"`
}

type FetchMessage struct {
	messageLocation
	ID          int64  `json:"id"`
	SenderID    int64  `json:"sender_id"`
	ClientMsgID string `json:"client_msg_id"`
	Text        string `json:"text"`
}

func decodeFetchedMessage(res *http.Response) (FetchMessage, error) {
	var msg FetchMessage
	raw, err := client.DecodeResponse(res)
	if err == nil {
		err = client.Decode(raw, "data", &msg, "id", "sender_id", "client_msg_id", "text", "conversation_id", "seq")
	}

	return msg, errors.Join(err, res.Body.Close())
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}

func emit(v any) {
	must(json.NewEncoder(os.Stdout).Encode(v))
}

func percentile(samples []float64) map[string]any {
	if len(samples) == 0 {
		return map[string]any{"samples": 0}
	}

	sort.Float64s(samples)
	n := len(samples)
	return map[string]any{
		"samples": n,
		"p50":     samples[n/2],
		"p95":     samples[n*95/100],
		"p99":     samples[n*99/100],
		"max":     samples[n-1],
	}
}

type sendSample struct {
	StartedAt time.Time
	AckTime   time.Duration
	Seq       int64
	MessageID int64
}

func sendTimed(sender *client.Client, cid int64, key, text string) (sendSample, error) {
	path := fmt.Sprintf("/v1/conversations/%d/messages", cid)
	payload := client.M{
		"client_msg_id": key,
		"kind":          "text",
		"text":          text,
	}
	started := time.Now()
	raw, err := sender.Do("POST", path, payload)
	ackTime := time.Since(started)
	if err != nil {
		return sendSample{}, err
	}

	ack, err := client.MessageACK(raw)
	if err != nil {
		return sendSample{}, err
	}

	return sendSample{
		StartedAt: started,
		AckTime:   ackTime,
		Seq:       ack.Seq,
		MessageID: ack.MessageID,
	}, nil
}

func waitMessageCreated(ws *websocket.Conn, cid int64, seq int64) (time.Time, error) {
	if err := ws.SetReadDeadline(time.Now().Add(10 * time.Second)); err != nil {
		return time.Time{}, err
	}

	for {
		frame, err := client.ReadFrame(ws)
		if err != nil {
			return time.Time{}, err
		}
		receivedAt := time.Now()

		if frame.Type == "error" {
			return time.Time{}, frame.AckError()
		}
		if frame.Type != "event" || frame.Event.Kind != "message.created" {
			continue
		}

		var location messageLocation
		err = client.Decode(frame.Event.Data, "event.data", &location, "conversation_id", "seq")
		if err != nil {
			return time.Time{}, err
		}

		if location.ConversationID == cid && location.Seq == seq {
			return receivedAt, nil
		}

	}
}

func fetchMessage(receiver *client.Client, cid int64, seq int64) (FetchMessage, error) {
	url := fmt.Sprintf("%s/v1/conversations/%d/messages/%d", receiver.Base, cid, seq)
	req, err := http.NewRequest("GET", url, nil)
	if err != nil {
		return FetchMessage{}, err
	}
	req.Header.Set("Authorization", "Bearer "+receiver.Token)

	res, err := receiver.HTTP.Do(req)
	if err != nil {
		return FetchMessage{}, err
	}
	return decodeFetchedMessage(res)
}

type pairSamples struct {
	ackMS   []float64
	eventMS []float64
	bodyMS  []float64
	queueMS []float64
	err     error
}

type sendJob struct {
	index    int
	queuedAt time.Time
}

func runPair(pairID int, ready chan<- struct{}, jobs <-chan sendJob) pairSamples {
	sender := client.New("http://localhost:18080")
	receiver := client.New("http://localhost:18081")

	prefix := fmt.Sprintf("bench_%x_%d", time.Now().UnixNano(), pairID)
	must(sender.Register(prefix + "a"))
	must(receiver.Register(prefix + "b"))

	_, err := sender.Do("POST", "/v1/friend-requests",
		client.M{"user_id": receiver.UserID})
	must(err)

	path := fmt.Sprintf("/v1/friend-requests/%d/response", sender.UserID)
	_, err = receiver.Do("POST", path, client.M{"decision": "accept"})
	must(err)

	cid, err := client.ResponseID(sender.Do("POST", "/v1/conversations/direct",
		client.M{"user_id": receiver.UserID}))
	must(err)

	ws, err := receiver.WS(0)
	must(err)
	defer ws.Close()
	// Keep reading heartbeats before the first send. Time out only while
	// waiting for an event associated with a submitted message.
	must(ws.SetReadDeadline(time.Time{}))
	done := make(chan struct{})
	defer close(done)

	type receivedEvent struct {
		seq int64
		at  time.Time
		err error
	}

	events := make(chan receivedEvent, 1)
	publish := func(event receivedEvent) bool {
		select {
		case events <- event:
			return true
		case <-done:
			return false
		}
	}

	go func() {
		defer close(events)

		for {
			frame, err := client.ReadFrame(ws)
			if err != nil {
				publish(receivedEvent{err: err})
				return
			}
			at := time.Now()
			if frame.Type == "error" {
				publish(receivedEvent{err: frame.AckError()})
				return
			}
			if frame.Type != "event" || frame.Event.Kind != "message.created" {
				continue
			}

			var location messageLocation
			err = client.Decode(frame.Event.Data, "event.data", &location,
				"conversation_id", "seq")
			if err != nil {
				publish(receivedEvent{err: err})
				return
			}
			if location.ConversationID != cid {
				continue
			}

			if !publish(receivedEvent{seq: location.Seq, at: at}) {
				return
			}
		}
	}()
	ready <- struct{}{}
	var result pairSamples

	for job := range jobs {
		i := job.index
		key := fmt.Sprintf("bench-%d", i)
		text := "hello Harbor IM " + key

		sample, err := sendTimed(sender, cid, key, text)
		if err != nil {
			result.err = fmt.Errorf("第 %d 对，第 %d 条，发送失败: %w", pairID, i, err)
			return result
		}

		result.ackMS = append(result.ackMS,
			float64(sample.AckTime)/float64(time.Millisecond))

		queueTime := sample.StartedAt.Sub(job.queuedAt)
		result.queueMS = append(result.queueMS, float64(queueTime)/float64(time.Millisecond))

		var event receivedEvent
		var ok bool
		select {
		case event, ok = <-events:
		case <-time.After(10 * time.Second):
			result.err = fmt.Errorf("第 %d 对，第 %d 条，等待事件超时", pairID, i)
			return result
		}
		if !ok {
			result.err = fmt.Errorf("第 %d 对，第 %d 条，接收协程已退出", pairID, i)
			return result
		}
		if event.err != nil {
			result.err = fmt.Errorf("第 %d 对，第 %d 条，接收事件失败: %w", pairID, i, event.err)
			return result
		}

		if event.seq != sample.Seq {
			result.err = fmt.Errorf("第 %d 对，第 %d 条，消息序号不匹配，ACK=%d，事件=%d",
				pairID, i, sample.Seq, event.seq)
			return result
		}
		result.eventMS = append(result.eventMS,
			float64(event.at.Sub(sample.StartedAt))/float64(time.Millisecond))

		msg, err := fetchMessage(receiver, cid, sample.Seq)
		if err != nil {
			result.err = fmt.Errorf("第 %d 对，第 %d 条，读取正文失败: %w", pairID, i, err)
			return result
		}

		if msg.ConversationID != cid || msg.Seq != sample.Seq ||
			msg.ID != sample.MessageID || msg.SenderID != sender.UserID ||
			msg.ClientMsgID != key || msg.Text != text {
			result.err = fmt.Errorf("第 %d 对，第 %d 条，正文校验失败，会话 %d，序号 %d",
				pairID, i, cid, sample.Seq)
			return result
		}

		result.bodyMS = append(result.bodyMS, float64(time.Since(sample.StartedAt))/float64(time.Millisecond))
	}
	return result
}

func main() {
	rate := flag.Int("rate", 20, "每秒计划派发的消息数")
	pairs := flag.Int("pairs", 4, "并发私聊对数")
	perPair := flag.Int("per-pair", 20, "未指定时长时，每对计划发送的消息数")
	seconds := flag.Int("seconds", 0, "发压秒数，0 表示按每对条数运行")
	warmup := flag.Duration("warmup", 0, "所有连接就绪后的预热时间，例如 1s")
	flag.Parse()
	if *rate <= 0 || *pairs <= 0 || *perPair <= 0 || *seconds < 0 || *warmup < 0 {
		must(fmt.Errorf("rate、pairs、per-pair 必须大于 0，seconds 和 warmup 不能为负"))
	}

	count, multiplier := *perPair, *pairs
	if *seconds > 0 {
		count, multiplier = *seconds, *rate
	}
	if count > math.MaxInt/multiplier || int64(count)*int64(multiplier) > math.MaxInt64/int64(time.Second) {
		must(fmt.Errorf("计划消息数过大"))
	}
	scheduled := count * multiplier

	ready := make(chan struct{}, *pairs)
	results := make(chan pairSamples, *pairs)
	jobs := make([]chan sendJob, *pairs)

	// The public auth limit is 30 requests per source IP per minute. A pair
	// needs two registrations, so wait between batches of up to 15 pairs.
	const pairsPerBatch = 15
	for first := 0; first < *pairs; {
		batchSize := min(pairsPerBatch, *pairs-first)
		for pairID := first; pairID < first+batchSize; pairID++ {
			queue := make(chan sendJob, 1)
			jobs[pairID] = queue
			go func() {
				results <- runPair(pairID, ready, queue)
			}()
		}
		for range batchSize {
			<-ready
		}
		first += batchSize
		if first < *pairs {
			fmt.Fprintf(os.Stderr, "已连接 %d/%d 对，等待下一轮注册窗口\n", first, *pairs)
			time.Sleep(time.Minute)
		}
	}

	time.Sleep(*warmup)
	started := time.Now().Add(100 * time.Millisecond)
	submitted, dropped := 0, 0

	for slot := 0; slot < scheduled; slot++ {
		due := started.Add(time.Duration(slot) * time.Second / time.Duration(*rate))
		if wait := time.Until(due); wait > 0 {
			time.Sleep(wait)
		}

		pairID := slot % *pairs
		messageIndex := slot / *pairs

		select {
		case jobs[pairID] <- sendJob{index: messageIndex, queuedAt: time.Now()}:
			submitted++
		default:
			dropped++
		}
	}

	for _, queue := range jobs {
		close(queue)
	}

	var all pairSamples
	pairErrors := make([]string, 0, *pairs)
	for range *pairs {
		result := <-results
		all.ackMS = append(all.ackMS, result.ackMS...)
		all.eventMS = append(all.eventMS, result.eventMS...)
		all.bodyMS = append(all.bodyMS, result.bodyMS...)
		all.queueMS = append(all.queueMS, result.queueMS...)
		if result.err != nil {
			pairErrors = append(pairErrors, result.err.Error())
		}
	}

	elapsed := time.Since(started)
	emit(map[string]any{
		"verified":            len(all.bodyMS),
		"ack_success":         len(all.ackMS),
		"unverified":          submitted - len(all.bodyMS),
		"pair_errors":         pairErrors,
		"ack_ms":              percentile(all.ackMS),
		"recipient_event_ms":  percentile(all.eventMS),
		"recipient_body_ms":   percentile(all.bodyMS),
		"generator_queue_ms":  percentile(all.queueMS),
		"elapsed_seconds":     elapsed.Seconds(),
		"verified_per_second": float64(len(all.bodyMS)) / elapsed.Seconds(),
		"scheduled":           scheduled,
		"pairs":               *pairs,
		"warmup_seconds":      warmup.Seconds(),
		"submitted":           submitted,
		"generator_dropped":   dropped,
		"target_per_second":   *rate,
	})
}
