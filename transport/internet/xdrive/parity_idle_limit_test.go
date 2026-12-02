package xdrive

import (
	"context"
	"testing"
	"time"
)

func TestParityIdleUnreadGateAndDataProgress(t *testing.T) {
	const target = 1 << 20
	now := time.Now()
	p := &outstanding{id: "slot", name: "slot-name", label: "heartbeat:101", ack: "read:101",
		sent: now, done: make(chan struct{})}
	w := rawWindow{pending: []*outstanding{p}, limit: target}

	// A receipt from the previous lap does not permit another idle publication.
	previous := inlineTestView(driveFile{ID: p.id, Name: p.name, Description: "read:1"})
	if count, err := w.observe(context.Background(), previous, now); count != 0 || err != nil {
		t.Fatalf("stale receipt released publication: count=%d err=%v", count, err)
	}
	if w.unread != 1 || w.flushLimit(false) != 0 || w.flushLimit(true) != target {
		t.Fatalf("one unread heartbeat must stop idle only: unread=%d idle=%d data=%d",
			w.unread, w.flushLimit(false), w.flushLimit(true))
	}

	// A valid ACK ends the unread state. The slot stays occupied until its upload is complete.
	accepted := inlineTestView(driveFile{ID: p.id, Name: p.name, Description: p.ack})
	if count, err := w.observe(context.Background(), accepted, now); count != 0 || err != nil {
		t.Fatalf("receipt freed an incomplete upload: count=%d err=%v", count, err)
	}
	if w.unread != 0 || len(w.pending) != 1 || w.flushLimit(false) != target {
		t.Fatalf("exact receipt did not reopen the idle gate while retaining slot custody")
	}
	close(p.done)
	if count, err := w.observe(context.Background(), accepted, now); count != 1 || err != nil {
		t.Fatalf("receipt and upload completion failed to free the slot: count=%d err=%v", count, err)
	}
}

func TestParityIdleGatePreservesDataReserveAndRing(t *testing.T) {
	const target = 1 << 20
	for _, tc := range []struct {
		unread, pending, idle, data int
	}{
		{0, 0, target, target},
		{1, 1, 0, target},
		{3, 3, 0, target},
		{4, 4, 0, rawMinFile},
		{0, 95, target, target},
		{0, 96, 0, target},
		{0, 99, 0, target},
		{0, 100, 0, 0},
	} {
		w := rawWindow{unread: tc.unread, pending: make([]*outstanding, tc.pending), limit: target}
		if idle, data := w.flushLimit(false), w.flushLimit(true); idle != tc.idle || data != tc.data {
			t.Errorf("unread=%d pending=%d produced idle=%d data=%d; want idle=%d data=%d",
				tc.unread, tc.pending, idle, data, tc.idle, tc.data)
		}
	}
}
