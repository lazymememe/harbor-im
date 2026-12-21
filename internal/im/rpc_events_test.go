package im

import (
	"bytes"
	"encoding/json"
	"testing"
	"time"
)

func TestSyncEventsEncodesLocalAndForwardedTimestamps(t *testing.T) {
	at := time.Date(2026, 11, 24, 12, 34, 56, 123456789, time.FixedZone("offset", 8*60*60))
	const seq int64 = 9007199254740993
	local := M{
		"events":         []M{{"seq": seq, "kind": "message.created", "data": M{"seq": seq}, "created_at": at}},
		"next_cursor":    seq,
		"high_watermark": seq,
		"has_more":       false,
	}
	wire, err := json.Marshal(local)
	if err != nil {
		t.Fatal(err)
	}
	var decoded any
	decoder := json.NewDecoder(bytes.NewReader(wire))
	decoder.UseNumber()
	if err = decoder.Decode(&decoded); err != nil {
		t.Fatal(err)
	}
	forwarded := restoreRPCValue(decoded).(M)
	for name, data := range map[string]M{"local": local, "forwarded": forwarded} {
		t.Run(name, func(t *testing.T) {
			out, err := syncEventsResponse(data)
			if err != nil {
				t.Fatal(err)
			}
			if len(out.Events) != 1 || out.Events[0].CreatedAt != at.Format(time.RFC3339Nano) || out.Events[0].Seq != seq || out.NextCursor != seq {
				t.Fatalf("event identity or timestamp changed: %v", out)
			}
		})
	}
}

func TestSyncEventsRejectsInvalidTimestampWithoutPanic(t *testing.T) {
	for _, value := range []any{nil, "not-a-date", 123} {
		_, err := syncEventsResponse(M{"events": []M{{"seq": 1, "kind": "message.created", "data": M{}, "created_at": value}}})
		if err == nil {
			t.Fatalf("accepted invalid timestamp %v", value)
		}
	}
}
