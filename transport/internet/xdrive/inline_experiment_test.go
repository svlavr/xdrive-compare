package xdrive

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func testInlineDescription(label string, data []byte) string {
	return "data:" + label + ":" + base64.RawStdEncoding.EncodeToString(data)
}

func TestInlinePublicationValidatesGenerationAndLimit(t *testing.T) {
	max := bytes.Repeat([]byte{0xe2}, rawInlineMax)
	good := testInlineDescription("101", max)
	for _, tc := range []struct {
		name, desc, label string
		want              []byte
		wantErr           bool
	}{
		{"at limit", good, "101", max, false},
		{"previous lap", testInlineDescription("1", max), "101", nil, false},
		{"prefix collision", good, "10", nil, false},
		{"stock media", "data:101", "101", nil, false},
		{"malformed", "data:101:@@", "101", nil, true},
		{"noncanonical", "data:101:Y\r\nQ", "101", nil, true},
		{"empty", "data:101:", "101", nil, true},
		{"oversized", testInlineDescription("101", append(bytes.Clone(max), 1)), "101", nil, true},
		{"slot zero bootstrap", testInlineDescription("0", max), "0", nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := readInline(tc.desc, tc.label)
			if (err != nil) != tc.wantErr || !bytes.Equal(got, tc.want) {
				t.Fatalf("decode returned %d bytes, err=%v", len(got), err)
			}
		})
	}
}

func inlineTestView(f driveFile) *rawView {
	return &rawView{files: map[string]Entry{f.Name: {file: &f}}, changed: make(chan struct{})}
}

func TestInlineListedBypassesStaleRevision(t *testing.T) {
	want := []byte("exact synthetic bytes from metadata only")
	old := driveFile{
		Name: "streams~x~d~s1", ID: "slot-1", Revision: "old-rev", Size: 16384,
		Description: testInlineDescription("101", want), MimeType: rawMediaType("data:1", 16384),
	}
	s := &rawStream{} // No media client, so a revision download would fail this test.
	s.view.Store(inlineTestView(old))
	j := &rawRead{slot: driveFile{Name: old.Name, ID: old.ID}, label: "101", seq: 101, data: make(chan []byte, 1), head: make(chan struct{})}
	if err := s.readRevision(context.Background(), j); err != nil {
		t.Fatal(err)
	}
	if got := <-j.data; !bytes.Equal(got, want) || j.revision.Description != "data:101" {
		t.Fatalf("delivered %q for %q", got, j.revision.Description)
	}
}

type inlineTestTransport func(*http.Request) (*http.Response, error)

func (f inlineTestTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestInlineHeadOnce(t *testing.T) {
	const id, name, folder = "slot-1", "streams~x~d~s1", "correct-folder"
	want := []byte("verified current inline bytes")
	for _, tc := range []struct {
		name       string
		mutate     func(*driveFile)
		readyEarly bool
		cancel     bool
		cooldown   bool
		wantCalls  int32
		wantHit    bool
	}{
		{name: "current generation", wantCalls: 1, wantHit: true},
		{name: "old generation is a terminal miss", mutate: func(f *driveFile) {
			f.Description = testInlineDescription("1", want)
		}, wantCalls: 1},
		{name: "scope mismatch", mutate: func(f *driveFile) { f.Parents = []string{"another-folder"} }, wantCalls: 1},
		{name: "trashed publication", mutate: func(f *driveFile) { f.Trashed = true }, wantCalls: 1},
		{name: "LIST provides expected generation first", readyEarly: true},
		{name: "cancellation during delayed probe", cancel: true},
		{name: "quota cooldown", cooldown: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()

			stale := driveFile{ID: id, Name: name, Description: "data:1"}
			current := driveFile{ID: id, Name: name, Parents: []string{folder}, Description: testInlineDescription("101", want)}
			s := &rawStream{}
			s.view.Store(inlineTestView(stale))
			d := &driveStorage{driveShared: &driveShared{folder: folder, tokenLock: make(chan struct{}, 1)}}
			s.store = d
			d.permits[metadataLane] = make(chan struct{}, 1)
			d.oauth.Store(&driveToken{AccessToken: "fake", expires: time.Now().Add(time.Hour)})
			if tc.cooldown {
				d.coolUntil = time.Now().Add(10 * time.Second)
			}

			j := &rawRead{slot: stale, label: "101", seq: 101, head: make(chan struct{})}
			var calls atomic.Int32
			d.clients[metadataLane] = &http.Client{Transport: inlineTestTransport(func(r *http.Request) (*http.Response, error) {
				calls.Add(1)
				if r.Method != http.MethodGet || r.URL.Path != "/drive/v3/files/"+id || r.URL.Query().Get("alt") != "" || !strings.Contains(r.URL.Query().Get("fields"), "parents") {
					t.Errorf("wrong metadata request %s %s", r.Method, r.URL)
				}
				if elapsed := time.Since(j.headAt); elapsed < rawInlineHeadDelay {
					t.Errorf("metadata GET started after %v, before ordered head delay %v", elapsed, rawInlineHeadDelay)
				}
				reply := current
				if tc.mutate != nil {
					tc.mutate(&reply)
				}
				body, err := json.Marshal(reply)
				if err != nil {
					return nil, err
				}
				return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(bytes.NewReader(body))}, nil
			})}

			started, done := make(chan struct{}), make(chan struct{})
			got := make(chan rawPrefix, 1)
			go func() {
				defer close(done)
				close(started)
				s.probeInline(ctx, j, got)
			}()
			<-started
			j.headAt = time.Now()
			close(j.head)
			if tc.readyEarly || tc.cancel {
				time.Sleep(30 * time.Millisecond)
				if n := calls.Load(); n != 0 {
					t.Fatalf("performed %d metadata GETs before the delay", n)
				}
			}
			if tc.readyEarly {
				s.view.Store(inlineTestView(current))
			}
			if tc.cancel {
				cancel()
			}
			select {
			case <-done:
			case <-time.After(3500 * time.Millisecond):
				t.Fatal("one-shot probe did not terminate")
			}
			if n := calls.Load(); n != tc.wantCalls {
				t.Fatalf("performed %d metadata GETs, want %d", n, tc.wantCalls)
			}
			select {
			case candidate := <-got:
				if !tc.wantHit || !bytes.Equal(candidate.data, want) || !candidate.matches(current) || candidate.matches(stale) {
					t.Fatalf("unexpected candidate: %+v", candidate)
				}
			default:
				if tc.wantHit {
					t.Fatal("current generation was not delivered")
				}
			}
		})
	}
}

func TestInlineSlotReuseNeedsExactAckAndCompletedWrite(t *testing.T) {
	now := time.Now()
	p := &outstanding{id: "slot", name: "slotname", label: "data:1", ack: "read:1", sent: now, done: make(chan struct{})}
	window := rawWindow{pending: []*outstanding{p}, limit: rawMinFile}
	view := func(desc string) *rawView {
		return inlineTestView(driveFile{ID: p.id, Name: p.name, Description: desc})
	}
	step := func(desc string, want int) {
		t.Helper()
		got, err := window.observe(context.Background(), view(desc), now.Add(time.Second))
		if err != nil || got != want {
			t.Fatalf("observe(%q) freed %d slots, err=%v", desc, got, err)
		}
	}
	step(testInlineDescription("1", []byte("inline")), 0)
	step("read:-99", 0)
	step("read:1", 0)
	close(p.done)
	step("read:1", 1)
}
