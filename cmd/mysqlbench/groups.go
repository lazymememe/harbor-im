package main

import (
	"database/sql"
	"fmt"
	"sync"
	"time"

	"harbor-im/internal/client"
)

const groupSize = 500

func seedBenchGroups(db *sql.DB, ids []int64, count int) []int64 {
	tx, err := db.Begin()
	must(err)
	defer tx.Rollback()
	groups := make([]int64, count)
	for g := range groups {
		first := g * groupSize
		result, err := tx.Exec("INSERT INTO conversations(kind,owner_id) VALUES('group',?)", ids[first])
		must(err)
		groups[g], err = result.LastInsertId()
		must(err)
		result, err = tx.Exec(`INSERT INTO members(conversation_id,user_id,role)
			SELECT ?,id,IF(id=?,'owner','member') FROM users WHERE id BETWEEN ? AND ?`,
			groups[g], ids[first], ids[first], ids[first+groupSize-1])
		must(err)
		n, err := result.RowsAffected()
		must(err)
		if n != groupSize {
			panic("unexpected group fixture size")
		}
	}
	must(tx.Commit())
	return groups
}

func rowLockWaitMillis(db *sql.DB) float64 {
	var name string
	var value float64
	must(db.QueryRow("SHOW GLOBAL STATUS LIKE 'Innodb_row_lock_time'").Scan(&name, &value))
	return value
}

// Same offered load in both layouts. All members are offline and have no
// registered push token. ACK latency includes the gateway and durable commit.
func runGroupWrites(db *sql.DB, groups []int64, tokens []string) {
	const total = 200
	const burst = 8
	const period = 320 * time.Millisecond
	latency := make([]float64, total)
	failures := make([]error, total)
	before := rowLockWaitMillis(db)
	begin := time.Now()
	var wg sync.WaitGroup
	for i := range total {
		if i%burst == 0 {
			time.Sleep(max(0, time.Until(begin.Add(time.Duration(i/burst)*period))))
		}
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			g := i % len(groups)
			c := client.New(fmt.Sprintf("http://127.0.0.1:%d", 38080+i%2))
			c.Token = tokens[g*groupSize+(i/len(groups))%groupSize]
			ts := time.Now()
			result, err := c.Do("POST", fmt.Sprintf("/v1/conversations/%d/messages", groups[g]), client.M{
				"client_msg_id": fmt.Sprintf("group-%d", i), "kind": "text", "text": "bench",
			})
			if err != nil {
				failures[i] = err
				return
			}
			if _, err := client.MessageACK(result); err != nil {
				failures[i] = fmt.Errorf("send %d: %w", i, err)
				return
			}
			latency[i] = float64(time.Since(ts).Microseconds()) / 1000
		}(i)
	}
	wg.Wait()
	for _, err := range failures {
		must(err)
	}
	elapsed := time.Since(begin)
	lockTime := rowLockWaitMillis(db) - before
	var messages, events, outbox, unfinished int
	must(db.QueryRow("SELECT COUNT(*) FROM messages").Scan(&messages))
	must(db.QueryRow("SELECT COUNT(*) FROM events WHERE kind='message.created'").Scan(&events))
	must(db.QueryRow("SELECT COUNT(*),SUM(status<>'done') FROM outbox").Scan(&outbox, &unfinished))
	emit(map[string]any{
		"groups": len(groups), "members_per_group": groupSize,
		"offered_messages_per_second": float64(burst) / period.Seconds(), "burst": burst,
		"elapsed_seconds": elapsed.Seconds(), "ack_ms": percentile(latency),
		"messages": messages, "events": events, "outbox": outbox,
		"outbox_unfinished_at_sample": unfinished, "mysql_row_lock_wait_ms": lockTime,
	})
	if messages != total || events != total*groupSize || outbox != events {
		panic("group fanout count mismatch")
	}
}
