package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"runtime"
	"sort"
	"sync"
	"time"

	"harbor-im/internal/client"
)

func must(e error) {
	if e != nil {
		fmt.Fprintln(os.Stderr, e)
		os.Exit(1)
	}
}

func main() {
	base := flag.String("url", "http://127.0.0.1:18080", "API URL")
	n := flag.Int("n", 300, "messages, maximum 900 to stay below per-user minute limit")
	parallel := flag.Int("c", 8, "parallel requests")
	flag.Parse()
	if *n < 1 || *n > 900 || *parallel < 1 || *parallel > 64 {
		must(fmt.Errorf("n must be 1-900 and c 1-64"))
	}
	a, b := client.New(*base), client.New(*base)
	prefix := fmt.Sprintf("l_%x", time.Now().UnixNano())
	must(a.Register(prefix + "a"))
	must(b.Register(prefix + "b"))
	_, e := a.Do("POST", "/v1/friend-requests", client.M{"user_id": b.UserID})
	must(e)
	_, e = b.Do("POST", fmt.Sprintf("/v1/friend-requests/%d/response", a.UserID), client.M{"decision": "accept"})
	must(e)
	cid, e := client.ResponseID(a.Do("POST", "/v1/conversations/direct", client.M{"user_id": b.UserID}))
	must(e)
	jobs := make(chan int)
	latencies := make(chan time.Duration, *n)
	failures := make(chan string, *n)
	var wg sync.WaitGroup
	started := time.Now()
	for i := 0; i < *parallel; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range jobs {
				begin := time.Now()
				_, e := a.Do("POST", fmt.Sprintf("/v1/conversations/%d/messages", cid), client.M{
					"client_msg_id": fmt.Sprintf("load-%d", j),
					"kind":          "text",
					"text":          "measured 64-byte-ish synthetic message payload for IM benchmark",
				})
				latencies <- time.Since(begin)
				if e != nil {
					failures <- e.Error()
				}
			}
		}()
	}
	for i := 0; i < *n; i++ {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	elapsed := time.Since(started)
	close(latencies)
	close(failures)
	ls := []float64{}
	for d := range latencies {
		ls = append(ls, float64(d.Microseconds())/1000)
	}
	sort.Float64s(ls)
	errs := []string{}
	for e := range failures {
		errs = append(errs, e)
	}
	pct := func(p float64) float64 { return ls[min(len(ls)-1, int(float64(len(ls))*p))] }
	report := client.M{
		"timestamp":           time.Now().UTC(),
		"go":                  runtime.Version(),
		"os":                  runtime.GOOS,
		"arch":                runtime.GOARCH,
		"logical_cpus":        runtime.NumCPU(),
		"scenario":            "HTTP durable text sends to one conversation; excludes account setup; no WebSocket fanout load",
		"requests":            *n,
		"concurrency":         *parallel,
		"elapsed_seconds":     elapsed.Seconds(),
		"requests_per_second": float64(*n) / elapsed.Seconds(),
		"failures":            len(errs),
		"latency_ms":          client.M{"p50": pct(.50), "p95": pct(.95), "p99": pct(.99), "max": ls[len(ls)-1]},
		"conversation_id":     cid,
	}
	if len(errs) > 0 {
		report["first_error"] = errs[0]
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	must(enc.Encode(report))
	if len(errs) > 0 {
		os.Exit(1)
	}
}
