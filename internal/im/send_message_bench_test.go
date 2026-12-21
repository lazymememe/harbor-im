package im

import "testing"

func BenchmarkMessageFingerprint(b *testing.B) {
	cmd := normalizeMessage(SendMessageCommand{
		ClientMsgID: "bench_client_msg_id",
		Kind:        "text",
		Text:        "hello from Harbor IM",
		Mentions:    []int64{12, 7},
	})

	for b.Loop() {
		messageFingerprint(cmd)
	}
}
