package eventbus

import (
	"context"
	"testing"

	"github.com/nats-io/nats.go"
)

// The tracking edge publishes straight to the bus's stream with Nats-Msg-Id set to the event id, so the broker
// collapses a retry of one event and keeps two events that carry different ids.
func TestIngressRetryOfOneEventIDIsStoredOnce(t *testing.T) {
	url := startEmbeddedNATS(t)
	b, err := NewNATS(NATSConfig{URL: url})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = b.Close() }()
	ctx := context.Background()
	if err := b.ensureStream(ctx); err != nil {
		t.Fatal(err)
	}

	nc, err := nats.Connect(url)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, err := nc.JetStream()
	if err != nil {
		t.Fatal(err)
	}
	subject := b.subject("tracking-events")
	send := func(id string) *nats.PubAck {
		t.Helper()
		ack, err := js.PublishMsg(&nats.Msg{Subject: subject, Data: []byte(`{"event_id":"` + id + `"}`), Header: nats.Header{nats.MsgIdHdr: []string{id}}})
		if err != nil {
			t.Fatal(err)
		}
		return ack
	}

	first, retry, other := send("evt-1"), send("evt-1"), send("evt-2")
	if first.Duplicate || !retry.Duplicate || other.Duplicate {
		t.Fatalf("duplicate flags: first=%v retry=%v other=%v", first.Duplicate, retry.Duplicate, other.Duplicate)
	}
	info, err := js.StreamInfo(first.Stream)
	if err != nil {
		t.Fatal(err)
	}
	if info.State.Msgs != 2 {
		t.Fatalf("stream holds %d messages, want 2", info.State.Msgs)
	}
}
