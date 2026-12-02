package xdrive

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/xtls/xray-core/common/signal"
	"github.com/xtls/xray-core/common/signal/done"
)

type creditRoundTrip func(*http.Request) (*http.Response, error)

func (f creditRoundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func creditStream(side bankSide) *rawStream {
	s := &rawStream{
		short: "stock", Conn: baseConn(context.Background(), nil), rawBank: newRawBank("test"), local: side,
		store:  &driveStorage{driveShared: &driveShared{folder: "credit-fixture", tokenLock: make(chan struct{}, 1)}},
		credit: signal.NewNotifier(), pollDone: make(chan struct{}), input: make(chan []byte), inputStop: done.New(),
	}
	s.view.Store(new(rawView))
	s.through.Store(-1)
	s.limit.Store(rawMinFile)
	for n := range s.rawBank {
		slot := &s.rawBank[n]
		slot.id = "id" + strconv.Itoa(n)
		close(slot.ready)
	}
	return s
}

func creditObserve(t *testing.T, s *rawStream, key, id, label string) {
	t.Helper()
	f := driveFile{ID: id, Name: key, Parents: []string{s.store.folder}, Description: label, Size: 1}
	n, _ := f.generation()
	if s.short == "receipt" {
		f.MimeType = rawMediaType(dataTag(n), f.Size)
	} else {
		f.Size = 100
		f.MimeType = rawMediaType(label, f.Size)
	}
	if _, err := s.observeSlots(driveFiles{key: &f}, rawSlots, time.Now()); err != nil {
		t.Fatal(err)
	}
}

// Use the native single writer, its upload goroutines, real multipart request
// creation and LIST observations. Only the HTTP peer and writer ticks are local.
func TestSplitCreditWriter(t *testing.T) {
	for _, mode := range []string{"later-receipt", "later-metadata-receipt", "later-upload", "ambiguous-upload", "cancel-at-reuse", "stock"} {
		t.Run(mode, func(t *testing.T) {
			withUploadClock(t, func(t *testing.T) {
				s := creditStream(serverBank)
				defer s.fail(context.Canceled)
				if mode == "later-metadata-receipt" {
					s.short = "receipt"
				}
				if mode == "stock" {
					s.credit = nil
				}
				stall := make(chan struct{})
				hole := s.slot(serverBank, 0)
				mutations := make(map[string]int)
				confirmations := 0
				rt := creditRoundTrip(func(r *http.Request) (*http.Response, error) {
					id := path.Base(r.URL.Path)
					status := http.StatusOK
					if r.Method == http.MethodPatch {
						mutations[id]++
						if id == hole.id && mutations[id] == 1 && (mode == "later-upload" || mode == "ambiguous-upload") {
							select {
							case <-stall:
							case <-r.Context().Done():
								return nil, r.Context().Err()
							}
							if mode == "ambiguous-upload" {
								status = http.StatusInternalServerError
							}
						}
					} else if r.Method == http.MethodGet && mode == "ambiguous-upload" && id == hole.id {
						confirmations++ // Correct scoped slot, but no matching DATA generation.
						f := driveFile{ID: id, Name: hole.key, Parents: []string{s.store.folder}, Description: receipt(-rawSlots), Size: 100, MimeType: rawMediaType(receipt(-rawSlots), 100)}
						body, _ := json.Marshal(f)
						return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(string(body)))}, nil
					} else {
						return nil, fmt.Errorf("unexpected request %s %s", r.Method, id)
					}
					return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(fmt.Sprintf(`{"id":%q}`, id)))}, nil
				})
				for lane := range laneCount {
					s.store.clients[lane] = &http.Client{Transport: rt}
					s.store.permits[lane] = make(chan struct{}, rawSlots)
				}
				s.store.oauth.Store(&driveToken{expires: time.Now().Add(time.Hour)})
				ticks := make(chan time.Time)
				result := make(chan error, 1)
				go func() { result <- s.write(nil, ticks) }()
				send := func() {
					t.Helper()
					s.input <- []byte{1}
					ticks <- time.Now()
					synctest.Wait()
				}
				receiptFor := func(seq int64) {
					slot := s.slot(serverBank, seq)
					creditObserve(t, s, slot.key, slot.id, receipt(seq))
					synctest.Wait()
				}
				for range rawPublishWindow + 1 {
					send()
				}
				next := s.slot(serverBank, rawPublishWindow)
				if next.publication.Load() != nil {
					t.Fatal("admitted without any receipt")
				}
				receiptFor(1)
				initial := hole.publication.Load()
				if isClosedChan(initial.ack) || isClosedChan(initial.done) {
					t.Fatal("later receipt completed the earlier publication")
				}
				switch mode {
				case "stock":
					if next.publication.Load() != nil {
						t.Fatal("stock writer consumed later credit")
					}
					receiptFor(0)
				case "later-upload", "ambiguous-upload":
					if next.publication.Load() != nil || isClosedChan(initial.uploaded) {
						t.Fatal("later receipt admitted before upload returned")
					}
					close(stall)
					synctest.Wait()
					if mode == "ambiguous-upload" {
						if err := <-result; err == nil || confirmations == 0 || mutations[hole.id] != 1 ||
							isClosedChan(initial.uploaded) || next.publication.Load() != nil {
							t.Fatalf("ambiguous upload: err=%v readbacks=%d mutations=%d", err, confirmations, mutations[hole.id])
						}
						return
					}
				}
				if next.publication.Load() == nil || mutations[next.id] != 1 {
					t.Fatal("writer failed to publish after its credit arrived")
				}
				if mode != "stock" {
					for seq := int64(2); seq <= rawPublishWindow; seq++ {
						receiptFor(seq)
					}
					for seq := int64(rawPublishWindow + 1); seq < rawSlots; seq++ {
						send()
						receiptFor(seq)
					}
					send() // +32 is clear; this write targets the original physical slot.
					if s.through.Load() != rawSlots-1 || hole.publication.Load() != initial || mutations[hole.id] != 1 {
						t.Fatal("physical slot reused before its exact receipt")
					}
					if mode == "cancel-at-reuse" {
						s.fail(context.Canceled)
						if err := <-result; !errors.Is(err, context.Canceled) || hole.publication.Load() != initial || mutations[hole.id] != 1 {
							t.Fatal("cancelled physical reuse escaped", err)
						}
						return
					}
					receiptFor(0)
					if p := hole.publication.Load(); p == nil || p.seq != rawSlots || mutations[hole.id] != 2 {
						t.Fatal("physical slot was not reused exactly once after its own receipt")
					}
				}
				s.fail(context.Canceled)
				if err := <-result; !errors.Is(err, context.Canceled) {
					t.Fatalf("writer cancellation: %v", err)
				}
			})
		})
	}
}

func TestSplitCreditReceiptScope(t *testing.T) {
	const n = 212
	for _, side := range []bankSide{clientBank, serverBank} {
		t.Run(bankDirs[side], func(t *testing.T) {
			withUploadClock(t, func(t *testing.T) {
				s := creditStream(side)
				s.short = "receipt"
				defer s.fail(nil)
				for _, seq := range []int64{n, n + 1} {
					p := &publication{size: 1, seq: seq, uploaded: make(chan struct{}), ack: make(chan struct{}), done: make(chan struct{}), at: time.Now()}
					close(p.uploaded)
					s.slot(side, seq).publication.Store(p)
				}
				result := make(chan error, 1)
				go func() { result <- s.awaitPublishFrontier(s.ctx, n+rawPublishWindow, time.Now()) }()
				synctest.Wait()
				successor := s.slot(side, n+1)
				other := s.slot(side.peer(), n+1)
				creditObserve(t, s, other.key, other.id, receipt(n+1))
				creditObserve(t, s, rawName("other-session", side, (n+1)%rawSlots), successor.id, receipt(n+1))
				creditObserve(t, s, successor.key, successor.id, receipt(n))
				creditObserve(t, s, successor.key, successor.id, receipt(n+1-rawSlots))
				creditObserve(t, s, successor.key, successor.id, dataTag(n+1))
				synctest.Wait()
				if s.through.Load() != -1 || len(result) != 0 {
					t.Fatal("invalid observation consumed as credit")
				}
				if _, err := s.observeSlots(driveFiles{successor.key: {ID: other.id, Description: receipt(n + 1)}}, rawSlots, time.Now()); err != errDriveScope {
					t.Fatalf("mismatched slot identity: %v", err)
				}
				for _, bad := range []string{"name", "parent", "size", "mime", "trashed"} {
					f := driveFile{ID: successor.id, Name: successor.key, Parents: []string{s.store.folder}, Size: 1, Description: receipt(n + 1), MimeType: rawMediaType(dataTag(n+1), 1)}
					switch bad {
					case "name":
						f.Name = other.key
					case "parent":
						f.Parents = []string{"foreign"}
					case "size":
						f.Size = 2
						f.MimeType = rawMediaType(dataTag(n+1), 2)
					case "mime":
						f.MimeType = rawMediaType(dataTag(n+1-rawSlots), 1)
					case "trashed":
						f.Trashed = true
					}
					if _, err := s.observeSlots(driveFiles{successor.key: &f}, rawSlots, time.Now()); err != errDriveScope || s.through.Load() != -1 || len(result) != 0 {
						t.Fatal("invalid later Q receipt released credit", bad, err)
					}
				}
				creditObserve(t, s, successor.key, successor.id, receipt(n+1))
				if err := <-result; err != nil || isClosedChan(s.slot(side, n).publication.Load().ack) {
					t.Fatalf("later exact receipt: %v", err)
				}
			})
		})
	}
}

func TestSplitCreditWaitLifecycle(t *testing.T) {
	for _, mode := range []string{"cancel-upload", "cancel-credit", "poll-stopped", "deadline", "cooldown"} {
		t.Run(mode, func(t *testing.T) {
			withUploadClock(t, func(t *testing.T) {
				s := creditStream(serverBank)
				defer s.fail(nil)
				start := time.Now()
				ready := start.Add(-40 * time.Second)
				p := &publication{uploaded: make(chan struct{}), ack: make(chan struct{}), done: make(chan struct{})}
				s.slot(serverBank, 0).publication.Store(p)
				if mode != "cancel-upload" {
					close(p.uploaded)
				}
				s.credit.Signal() // A stale notification carries no credit.
				result := make(chan error, 1)
				go func() { result <- s.awaitPublishFrontier(s.ctx, rawPublishWindow, ready) }()
				synctest.Wait()
				if len(result) != 0 {
					t.Fatal("released by a stale notification")
				}
				switch mode {
				case "cancel-upload", "cancel-credit":
					s.fail(context.Canceled)
					if err := <-result; !errors.Is(err, context.Canceled) {
						t.Fatalf("cancellation: %v", err)
					}
				case "poll-stopped":
					close(s.pollDone)
					if err := <-result; err != errBankClosed {
						t.Fatalf("poll stopped: %v", err)
					}
				case "deadline", "cooldown":
					deadline := ready.Add(rawStallTimeout)
					if mode == "cooldown" {
						time.Sleep(18 * time.Second)
						s.store.mu.Lock()
						s.store.coolUntil = time.Now().Add(10 * time.Second)
						deadline = s.store.coolUntil.Add(rawStallTimeout)
						s.store.mu.Unlock()
					}
					if err := <-result; err == nil || !time.Now().Equal(deadline) {
						t.Fatalf("deadline: err=%v actual=%v want=%v", err, time.Now(), deadline)
					}
				}
			})
		})
	}
}

func TestSplitCreditOptIn(t *testing.T) {
	for _, value := range []string{"", "true", "1"} {
		t.Setenv("XRAY_XDRIVE_SPLIT_CREDIT", value)
		ctx, cancel := context.WithCancel(context.Background())
		s := newRawStream(ctx, nil, 0, "test", nil, nil)
		cancel()
		<-s.writeDone
		if (s.credit != nil) != (value == "1") {
			t.Fatalf("unexpected split-credit selection for %q", value)
		}
	}
}
