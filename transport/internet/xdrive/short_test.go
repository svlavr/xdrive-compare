package xdrive

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/xtls/xray-core/common/signal"
	"github.com/xtls/xray-core/common/signal/done"
)

type shortTransport func(*http.Request) (*http.Response, error)

func (fn shortTransport) RoundTrip(r *http.Request) (*http.Response, error) { return fn(r) }
func shortResponse(code int, mime, body string) *http.Response {
	return &http.Response{StatusCode: code, Header: http.Header{"Content-Type": {mime}}, ContentLength: int64(len(body)), Body: io.NopCloser(strings.NewReader(body))}
}
func shortFixture(t *testing.T, mode string) *rawStream {
	t.Helper()
	st := &driveStorage{driveShared: &driveShared{folder: "folder", tokenLock: make(chan struct{}, 1), headMedia: make(chan struct{}, 4), windowGets: make(chan struct{}, 10)}}
	st.oauth.Store(&driveToken{expires: time.Now().Add(time.Hour)})
	for i := range laneCount {
		st.permits[i] = make(chan struct{}, 4)
	}
	s := &rawStream{Conn: baseConn(t.Context(), nil), rawBank: newRawBank("fixture"), local: serverBank, short: mode, store: st, input: make(chan []byte), output: make(chan []byte, 2), inputStop: done.New(), pollDone: make(chan struct{}), readDone: make(chan struct{})}
	s.view.Store(new(rawView))
	s.through.Store(-1)
	s.limit.Store(rawMinFile)
	return s
}
func TestShortWireAndModes(t *testing.T) {
	if rawProtocol != "XDRVRAW3Q" {
		t.Fatal(rawProtocol)
	}
	for _, k := range []string{"stock", "receipt", "early", "joint", "unknown", ""} {
		t.Setenv("XRAY_XDRIVE_SHORT_VARIANT", k)
		want := k
		if k == "unknown" || k == "" {
			want = "stock"
		}
		if shortVariant() != want {
			t.Fatal(k)
		}
	}
}
func TestRetainedRawFrameScope(t *testing.T) {
	s := shortFixture(t, "joint")
	slot := s.slot(serverBank, 101)
	if err := slot.identify("slot1", true); err != nil {
		t.Fatal(err)
	}
	base := driveFile{ID: "slot1", Name: slot.key, Parents: []string{"folder"}, Size: 3, MimeType: rawMediaType(dataTag(101), 3), Description: receipt(101)}
	for _, k := range []string{"valid", "old_media", "future_receipt", "wrong_length", "negative", "wrong_id", "wrong_name", "wrong_parent", "trashed", "legacy", "setup", "malformed_padding"} {
		t.Run(k, func(t *testing.T) {
			f := base
			ok := false
			switch k {
			case "valid":
				ok = true
			case "legacy":
				ok = true
				f.Size = 100
				f.MimeType = rawMediaType(f.Description, 100)
			case "setup":
				ok = true
				f.Description = receipt(-99)
				f.Size = 100
				f.MimeType = rawMediaType(f.Description, 100)
			case "old_media":
				f.MimeType = rawMediaType(dataTag(1), 3)
			case "future_receipt":
				f.Description = receipt(201)
			case "wrong_length":
				f.Size = 4
			case "negative":
				f.Description = receipt(-99)
				f.MimeType = rawMediaType(dataTag(-99), 3)
			case "wrong_id":
				f.ID = "alien"
			case "wrong_name":
				f.Name = "other"
			case "wrong_parent":
				f.Parents = []string{"other"}
			case "trashed":
				f.Trashed = true
			case "malformed_padding":
				f.Size = 3
				f.MimeType = rawMediaType(f.Description, 3)
			}
			if accepted := s.rawBank.ids(driveFiles{slot.key: &f}, "folder", 0) != nil; accepted != ok {
				t.Fatal("cleanup", accepted, ok)
			}
		})
	}
	pub := &publication{seq: 101, size: 4, ack: make(chan struct{}), done: make(chan struct{}), at: time.Now()}
	slot.publication.Store(pub)
	if _, err := s.observeSlots(driveFiles{slot.key: &base}, rawSlots, time.Now()); err != errDriveScope || isClosedChan(pub.ack) {
		t.Fatal("wrong DATA length credited", err)
	}
	pub.size = 3
	old := base
	old.Description = receipt(1)
	old.MimeType = rawMediaType(dataTag(1), 3)
	if _, err := s.observeSlots(driveFiles{slot.key: &old}, rawSlots, time.Now()); err != nil || isClosedChan(pub.ack) {
		t.Fatal("old lap credited", err)
	}
	if _, err := s.observeSlots(driveFiles{slot.key: &base}, rawSlots, time.Now()); err != nil || !isClosedChan(pub.ack) {
		t.Fatal("exact receipt missing", err)
	}
	job := rawWindowJob{seq: 201, receiveWindow: &receiveWindow{Notifier: signal.NewNotifier()}, head: make(chan struct{})}
	ok, err := job.receive(shortResponse(200, base.MimeType, "abc"), rawMIME+"data-201-")
	if ok || err != nil || len(job.prefix) != 0 || job.body != nil {
		t.Fatal("retained old bytes delivered", ok, err)
	}
}
func TestShortReceiptRequests(t *testing.T) {
	for _, tc := range []struct {
		mode, op string
		seq      int64
		meta     bool
	}{{"stock", "receipt", 1, false}, {"early", "receipt", 1, false}, {"receipt", "receipt", 1, true}, {"joint", "receipt", 1, true}, {"joint", "setup", -99, false}} {
		t.Run(tc.mode+"_"+tc.op, func(t *testing.T) {
			s := shortFixture(t, tc.mode)
			slot := s.slot(serverBank, 1)
			if err := slot.identify("slot1", true); err != nil {
				t.Fatal(err)
			}
			var calls int
			s.store.clients[metadataLane] = &http.Client{Transport: shortTransport(func(r *http.Request) (*http.Response, error) {
				calls++
				if tc.meta {
					if r.Method != "PATCH" || r.URL.Query().Get("uploadType") != "" || r.Header.Get("Content-Type") != "application/json" {
						t.Fatal("wrong metadata mutation")
					}
					b, err := io.ReadAll(r.Body)
					if err != nil || string(b) != `{"description":"read:1"}` {
						t.Fatal(string(b), err)
					}
				} else {
					_, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
					if err != nil || r.URL.Query().Get("uploadType") != "multipart" {
						t.Fatal("wrong multipart control")
					}
					mp := multipart.NewReader(r.Body, params["boundary"])
					part, err := mp.NextPart()
					if err != nil {
						t.Fatal(err)
					}
					var f driveFile
					if err = json.NewDecoder(part).Decode(&f); err != nil || f.Description != receipt(tc.seq) {
						t.Fatal(f.Description, err)
					}
					part, err = mp.NextPart()
					if err != nil {
						t.Fatal(err)
					}
					b, err := io.ReadAll(part)
					if err != nil || len(b) < 100 || len(b) > 1000 || f.MimeType != rawMediaType(receipt(tc.seq), int64(len(b))) {
						t.Fatal("wrong native padding")
					}
				}
				return shortResponse(200, "application/json", `{"id":"slot1"}`), nil
			})}
			reserved := ""
			if tc.op == "setup" {
				reserved = "slot1"
			}
			if err := s.put(t.Context(), slot, tc.seq, tc.op, []byte("abc"), reserved); err != nil || calls != 1 {
				t.Fatal(err, calls)
			}
		})
	}
}
func TestShortAmbiguousACK(t *testing.T) {
	for _, kind := range []string{"exact", "other_parent", "other_name", "older", "mismatch"} {
		t.Run(kind, func(t *testing.T) {
			s := shortFixture(t, "joint")
			slot := s.slot(serverBank, 101)
			if err := slot.identify("slot1", true); err != nil {
				t.Fatal(err)
			}
			var patches, gets int
			s.store.clients[metadataLane] = &http.Client{Transport: shortTransport(func(r *http.Request) (*http.Response, error) {
				if r.Method == "PATCH" {
					patches++
					return shortResponse(500, "application/json", "{}"), nil
				}
				gets++
				fields := r.URL.Query().Get("fields")
				if !strings.Contains(fields, "size") || !strings.Contains(fields, "mimeType") || !strings.Contains(fields, "parents") {
					t.Fatal("readback projection", fields)
				}
				f := driveFile{ID: "slot1", Name: slot.key, Parents: []string{"folder"}, Description: receipt(101), MimeType: rawMediaType(dataTag(101), 3), Size: 3}
				switch kind {
				case "other_name":
					f.Name = "else"
				case "other_parent":
					f.Parents = []string{"else"}
				case "older":
					f.Description = receipt(1)
					f.MimeType = rawMediaType(dataTag(1), 3)
				case "mismatch":
					f.MimeType = rawMediaType(dataTag(1), 3)
				}
				b, _ := json.Marshal(f)
				return shortResponse(200, "application/json", string(b)), nil
			})}
			ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
			defer cancel()
			err := s.put(ctx, slot, 101, "receipt", []byte("abc"), "")
			if (err == nil) != (kind == "exact") || patches != 1 || gets < 1 {
				t.Fatal("ambiguous readback", kind, err, patches, gets)
			}
		})
	}
}
func TestShortNativeWriterTimer(t *testing.T) {
	for _, kind := range []string{"early", "joint", "stock", "receipt", "mixed", "pressure", "debt", "cancel", "native_first"} {
		t.Run(kind, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				mode := kind
				if mode != "stock" && mode != "receipt" && mode != "joint" {
					mode = "early"
				}
				s := shortFixture(t, mode)
				tick := make(chan time.Time)
				writes := make(chan int, 4)
				for i := 0; i < 2; i++ {
					if err := s.slot(serverBank, int64(i)).identify(fmt.Sprintf("slot%d", i), true); err != nil {
						t.Fatal(err)
					}
				}
				s.store.clients[mediaLane] = &http.Client{Transport: shortTransport(func(r *http.Request) (*http.Response, error) {
					_, p, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))
					mp := multipart.NewReader(r.Body, p["boundary"])
					_, _ = mp.NextPart()
					part, err := mp.NextPart()
					if err != nil {
						return nil, err
					}
					b, err := io.ReadAll(part)
					if err != nil {
						return nil, err
					}
					writes <- len(b)
					id := r.URL.Path[strings.LastIndexByte(r.URL.Path, '/')+1:]
					return shortResponse(200, "application/json", `{"id":"`+id+`"}`), nil
				})}
				result := make(chan error, 1)
				go func() { result <- s.write(nil, tick) }()
				s.input <- []byte{'0'}
				time.Sleep(10 * time.Millisecond)
				synctest.Wait()
				if len(writes) != 0 {
					t.Fatal("first generation used early timer")
				}
				tick <- time.Now()
				synctest.Wait()
				if got := <-writes; got != 1 {
					t.Fatal(got)
				}
				slot := s.slot(serverBank, 0)
				if kind != "debt" {
					f := driveFile{ID: "slot0", Name: slot.key, Parents: []string{"folder"}, Description: receipt(0), Size: 100, MimeType: rawMediaType(receipt(0), 100)}
					if _, err := s.observeSlots(driveFiles{slot.key: &f}, rawSlots, time.Now()); err != nil {
						t.Fatal(err)
					}
					synctest.Wait()
				}
				s.input <- bytes.Repeat([]byte{1}, 120)
				time.Sleep(4 * time.Millisecond)
				synctest.Wait()
				if len(writes) != 0 {
					t.Fatal("sent before 5 ms")
				}
				if kind == "mixed" {
					s.input <- bytes.Repeat([]byte{2}, 500)
				}
				if kind == "pressure" {
					s.store.recovery.Store(new(recoveryTurns))
				}
				if kind == "cancel" {
					s.fail(context.Canceled)
				}
				if kind == "native_first" {
					tick <- time.Now()
				}
				time.Sleep(2 * time.Millisecond)
				synctest.Wait()
				switch kind {
				case "early", "joint", "native_first":
					if len(writes) != 1 || <-writes != 120 {
						t.Fatal("eligible early or native tick missed")
					}
				case "cancel":
					if len(writes) != 0 {
						t.Fatal("cancelled publication escaped")
					}
				default:
					if len(writes) != 0 {
						t.Fatal("ineligible early publication", kind)
					}
					if kind == "pressure" {
						s.store.recovery.Store(nil)
					}
					tick <- time.Now()
					synctest.Wait()
					want := 120
					if kind == "mixed" {
						want = 620
					}
					if len(writes) != 1 || <-writes != want {
						t.Fatal("native publication lost", kind, want)
					}
				}
				s.fail(context.Canceled)
				synctest.Wait()
				if err := <-result; !errors.Is(err, context.Canceled) {
					t.Fatal("writer failed to stop", err)
				}
			})
		})
	}
}
func TestShortOrderedMetadataACK(t *testing.T) {
	s := shortFixture(t, "joint")
	for i := 0; i < 2; i++ {
		if err := s.slot(clientBank, int64(i)).identify(fmt.Sprintf("slot%d", i), true); err != nil {
			t.Fatal(err)
		}
	}
	first := make(chan struct{})
	ahead := make(chan struct{})
	acks := make(chan string, 2)
	var early atomic.Bool
	s.store.clients[mediaLane] = &http.Client{Transport: shortTransport(func(r *http.Request) (*http.Response, error) {
		if strings.HasSuffix(r.URL.Path, "/slot0") {
			select {
			case <-first:
			case <-r.Context().Done():
				return nil, r.Context().Err()
			}
			return shortResponse(200, rawMediaType(dataTag(0), 3), "one"), nil
		}
		close(ahead)
		return shortResponse(200, rawMediaType(dataTag(1), 3), "two"), nil
	})}
	s.store.clients[metadataLane] = &http.Client{Transport: shortTransport(func(r *http.Request) (*http.Response, error) {
		b, err := io.ReadAll(r.Body)
		if err != nil {
			return nil, err
		}
		id := r.URL.Path[strings.LastIndexByte(r.URL.Path, '/')+1:]
		select {
		case <-first:
		default:
			early.Store(true)
		}
		if string(b) != `{"description":"read:`+id[len("slot"):]+`"}` {
			return nil, fmt.Errorf("wrong exact receipt")
		}
		acks <- id
		return shortResponse(200, "application/json", `{"id":"`+id+`"}`), nil
	})}
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	go s.readWindow(ctx)
	select {
	case <-ahead:
	case <-ctx.Done():
		t.Fatal("successor never read")
	}
	select {
	case <-s.output:
		t.Fatal("crossed hole")
	case <-time.After(15 * time.Millisecond):
	}
	close(first)
	for _, want := range []string{"one", "two"} {
		select {
		case got := <-s.output:
			if string(got) != want {
				t.Fatal("wrong ordered bytes")
			}
		case <-ctx.Done():
			t.Fatal("stuck")
		}
	}
	seen := map[string]bool{}
	for range 2 {
		select {
		case id := <-acks:
			seen[id] = true
		case <-ctx.Done():
			t.Fatal("missing ACK")
		}
	}
	if early.Load() || !seen["slot0"] || !seen["slot1"] {
		t.Fatal("ACK invalid", seen)
	}
	cancel()
	select {
	case <-s.readDone:
	case <-time.After(time.Second):
		t.Fatal("reader not joined")
	}
}
