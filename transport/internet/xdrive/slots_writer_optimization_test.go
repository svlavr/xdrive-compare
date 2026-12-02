package xdrive

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"strconv"
	"testing"
	"time"
)

func testHandoffWriter(ctx context.Context, size int) *slotWriter {
	return &slotWriter{
		slotDirection: slotDirection{
			Conn:   &Conn{ctx: ctx},
			params: params{segmentBytes: size},
		},
		input:  make(chan []byte),
		copied: make(chan struct{}),
		lock:   make(chan struct{}, 1),
	}
}

func handoffBytes(size int) []byte {
	p := make([]byte, size)
	for i := range p {
		p[i] = byte(i ^ i>>11)
	}
	return p
}

func TestSlotWriterOwnsCopiedPayload(t *testing.T) {
	p := handoffBytes(140 << 10)
	want := bytes.Clone(p)
	ctx := t.Context()
	w := testHandoffWriter(ctx, slotMaxFrame)
	copied := make(chan []byte, 1)
	go func() {
		var buf bytes.Buffer
		for buf.Len() < len(want) {
			select {
			case chunk := <-w.input:
				buf.Write(chunk)
			case <-ctx.Done():
				return
			}
			select {
			case w.copied <- struct{}{}:
			case <-ctx.Done():
				return
			}
		}
		copied <- buf.Bytes()
	}()
	if n, err := w.writeUntil(p, nil, nil); n != len(p) || err != nil {
		t.Fatalf("write = %d, %v; want %d bytes", n, err, len(p))
	}
	clear(p)
	select {
	case got := <-copied:
		if !bytes.Equal(got, want) {
			t.Fatal("overwriting the caller buffer after Write changed the received bytes")
		}
	case <-time.After(time.Second):
		t.Fatal("receiver did not finish")
	}
}

func TestSlotWriterDeadlineAfterHandoff(t *testing.T) {
	ctx := t.Context()
	p := handoffBytes(2 * slotBlock)
	w := testHandoffWriter(ctx, slotBlock)
	deadline := make(chan struct{})
	type completion struct {
		n   int
		err error
	}
	done := make(chan completion, 1)
	go func() {
		n, err := w.writeUntil(p, deadline, nil)
		done <- completion{n, err}
	}()
	select {
	case chunk := <-w.input:
		close(deadline)
		if !bytes.Equal(chunk, p[:slotBlock]) {
			t.Fatal("unexpected admitted prefix")
		}
	case <-time.After(time.Second):
		t.Fatal("write did not hand off a chunk")
	}
	select {
	case got := <-done:
		t.Fatalf("Write returned while the caller slice was still borrowed: %+v", got)
	case <-time.After(10 * time.Millisecond):
	}
	select {
	case w.copied <- struct{}{}:
	case <-time.After(time.Second):
		t.Fatal("writer did not wait for the copy")
	}
	select {
	case got := <-done:
		if got.n != slotBlock || !errors.Is(got.err, errWriteStopped) {
			t.Fatalf("write = %+v; want first chunk followed by deadline", got)
		}
	case <-time.After(time.Second):
		t.Fatal("write did not return at the next admission boundary")
	}
	if n, err := w.writeUntil(p, deadline, nil); n != 0 || !errors.Is(err, errWriteStopped) {
		t.Fatalf("write after deadline = %d, %v; want no admission", n, err)
	}
}

func BenchmarkSlotWriterHandoff(b *testing.B) {
	for _, size := range []int{4 << 10, 64 << 10, slotMaxFrame} {
		b.Run(strconv.Itoa(size), func(b *testing.B) {
			benchmarkSlotWriterHandoff(b, handoffBytes(size))
		})
	}
}
func benchmarkSlotWriterHandoff(b *testing.B, payload []byte) {
	for _, mode := range []string{"original-clone", "borrow-copy-ack"} {
		b.Run(mode, func(b *testing.B) {
			w := testHandoffWriter(context.Background(), slotMaxFrame)
			finished := make(chan []byte, 1)
			var buf bytes.Buffer
			buf.Grow(len(payload))
			go func() {
				for chunk := range w.input {
					if buf.Len() == len(payload) {
						buf.Reset()
					}
					buf.Write(chunk)
					if mode == "borrow-copy-ack" {
						w.copied <- struct{}{}
					}
				}
				finished <- buf.Bytes()
			}()
			b.SetBytes(int64(len(payload)))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if mode == "borrow-copy-ack" {
					if n, err := w.writeUntil(payload, nil, nil); n != len(payload) || err != nil {
						b.Fatalf("write = %d, %v", n, err)
					}
					continue
				}
				// Match .113's write lock, cloning and cancellable send per chunk.
				w.lock <- struct{}{}
				for chunk := range slices.Chunk(payload, 64<<10) {
					if err := sendUntil(w.ctx, w.input, bytes.Clone(chunk), nil, nil); err != nil {
						b.Fatal(err)
					}
				}
				<-w.lock
			}
			close(w.input)
			got := <-finished
			b.StopTimer()
			if !bytes.Equal(got, payload) {
				b.Fatal("receiver did not copy the expected bytes")
			}
		})
	}
}
