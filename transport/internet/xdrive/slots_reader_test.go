package xdrive

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"testing"
)

func slotReadTestPayload(size int) []byte {
	p := make([]byte, size)
	rand.New(rand.NewSource(73)).Read(p)
	return p
}

func slotReadTestResponse(status int, body []byte) *http.Response {
	return &http.Response{StatusCode: status, Body: io.NopCloser(bytes.NewReader(body))}
}

func checkSlotReadChunks(t *testing.T, out chan []byte, want []byte) {
	t.Helper()
	for len(out) > 0 {
		block := <-out
		if len(block) > len(want) || len(block) != cap(block) || !bytes.Equal(block, want[:len(block)]) {
			t.Fatalf("invalid block of length %d, cap %d, with %d bytes left", len(block), cap(block), len(want))
		}
		want = want[len(block):]
	}
	if len(want) != 0 {
		t.Fatalf("%d bytes missing", len(want))
	}
}

func TestSlotReadResponse(t *testing.T) {
	const seq = 11
	payload := slotReadTestPayload(10*slotBlock + 17)
	wire := frameBody('D', seq, payload)
	t.Run("full", func(t *testing.T) {
		j := slotRead{seq: seq, ready: make(chan struct{})}
		pos := 0
		out := make(chan []byte, 11)
		if err := j.consume(slotReadTestResponse(http.StatusOK, wire), &pos, 0, out); err != nil || pos != len(payload) {
			t.Fatalf("consumed %d: %v", pos, err)
		}
		checkSlotReadChunks(t, out, payload)
	})
	t.Run("replay-prefix", func(t *testing.T) {
		j := slotRead{seq: seq, kind: 'D', size: len(payload)}
		pos := 7 * slotBlock
		out := make(chan []byte, 11)
		if err := j.consume(slotReadTestResponse(http.StatusOK, wire), &pos, len(payload), out); err != nil || pos != len(payload) {
			t.Fatalf("consumed %d: %v", pos, err)
		}
		checkSlotReadChunks(t, out, payload[7*slotBlock:])
	})
	t.Run("replay-crc", func(t *testing.T) {
		j := slotRead{seq: seq, kind: 'D', size: len(payload)}
		pos := 7 * slotBlock
		out := make(chan []byte, 11)
		bad := bytes.Clone(wire)
		bad[slotHeader+19] ^= 1
		if err := j.consume(slotReadTestResponse(http.StatusOK, bad), &pos, len(payload), out); err != errSlotFrame || pos != 7*slotBlock || len(out) != 0 {
			t.Fatalf("consumed %d emitted %d: %v", pos, len(out), err)
		}
	})
	t.Run("stale-generation", func(t *testing.T) {
		j := slotRead{seq: seq, kind: 'D', size: len(payload)}
		pos := 7 * slotBlock
		out := make(chan []byte, 11)
		old := frameBody('D', seq-4, slotReadTestPayload(len(payload)))
		if err := j.consume(slotReadTestResponse(http.StatusOK, old), &pos, len(payload), out); err != errSlotPending || pos != 7*slotBlock || len(out) != 0 {
			t.Fatalf("consumed %d emitted %d: %v", pos, len(out), err)
		}
	})
	t.Run("partial-response", func(t *testing.T) {
		j := slotRead{seq: seq, kind: 'D', size: len(payload)}
		pos, end := 2*slotBlock, 7*slotBlock
		start := wireSize(pos)
		last := wireSize(end)
		resp := slotReadTestResponse(http.StatusPartialContent, wire[start:last])
		resp.Header = http.Header{"Content-Range": []string{fmt.Sprintf("bytes %d-%d/%d", start, last-1, len(wire))}}
		out := make(chan []byte, 11)
		if err := j.consume(resp, &pos, end, out); err != nil || pos != end {
			t.Fatalf("consumed %d: %v", pos, err)
		}
		checkSlotReadChunks(t, out, payload[2*slotBlock:end])
	})
	t.Run("trailing-byte-withholds-final-block", func(t *testing.T) {
		j := slotRead{seq: seq, ready: make(chan struct{})}
		pos := 0
		out := make(chan []byte, 11)
		withTrailing := append(bytes.Clone(wire), 1)
		err := j.consume(slotReadTestResponse(http.StatusOK, withTrailing), &pos, 0, out)
		if !errors.Is(err, errSlotFrame) || pos != 10*slotBlock {
			t.Fatalf("consumed %d: %v", pos, err)
		}
		checkSlotReadChunks(t, out, payload[:10*slotBlock])
	})
}

func BenchmarkSlotReadResponse(b *testing.B) {
	const seq = 17
	payload := slotReadTestPayload(slotMaxFrame)
	wire := frameBody('D', seq, payload)
	for _, workload := range []struct {
		name   string
		resume int
	}{{"full", 0}, {"replay-75-percent", slotMaxFrame * 3 / 4}} {
		b.Run(workload.name, func(b *testing.B) {
			out := make(chan []byte, slotMaxFrame/slotBlock)
			j := slotRead{seq: seq, kind: 'D', size: len(payload)}
			b.ReportAllocs()
			b.SetBytes(int64(len(payload)))
			for b.Loop() {
				pos := workload.resume
				err := j.consume(slotReadTestResponse(http.StatusOK, wire), &pos, 0, out)
				if err != nil || pos != len(payload) || len(out) != (len(payload)-workload.resume)/slotBlock {
					b.Fatalf("consumed %d emitted %d: %v", pos, len(out), err)
				}
				for len(out) != 0 {
					<-out
				}
			}
		})
	}
}
