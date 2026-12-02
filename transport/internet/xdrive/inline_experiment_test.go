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

func TestInlineKnownIDProbeChecksScopeAndCurrentLap(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	const id, name, folder = "slot-1", "streams~x~d~s1", "correct-folder"
	want := []byte("new generation exact bytes")
	s := &rawStream{}
	s.view.Store(inlineTestView(driveFile{ID: id, Name: name, Description: "data:1"}))
	d := &driveStorage{driveShared: &driveShared{folder: folder, tokenLock: make(chan struct{}, 1)}}
	s.store = d
	d.permits[metadataLane] = make(chan struct{}, 1)
	d.oauth.Store(&driveToken{AccessToken: "fake", expires: time.Now().Add(time.Hour)})
	var calls atomic.Int32
	d.clients[metadataLane] = &http.Client{Transport: inlineTestTransport(func(r *http.Request) (*http.Response, error) {
		if got := r.URL.Query(); r.Method != "GET" || r.URL.Path != "/drive/v3/files/"+id || got.Get("alt") != "" || !strings.Contains(got.Get("fields"), "parents") {
			t.Errorf("wrong request %s %s", r.Method, r.URL)
		}
		reply := driveFile{ID: id, Name: name, Parents: []string{folder}, Description: testInlineDescription("101", want)}
		switch calls.Add(1) {
		case 1:
			reply.Description = testInlineDescription("1", []byte("stale"))
		case 2:
			reply.Parents = []string{"another-folder"}
		case 3:
			reply.Trashed = true
		}
		body, _ := json.Marshal(reply)
		return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(bytes.NewReader(body))}, nil
	})}
	j := &rawRead{slot: driveFile{ID: id, Name: name}, label: "101", seq: 101, head: make(chan struct{})}
	got := make(chan rawPrefix, 1)
	done := make(chan struct{})
	go func() { s.probeInline(ctx, j, got); close(done) }()
	select {
	case <-got:
		t.Fatal("publication escaped queued reader before its ordered turn")
	case <-time.After(30 * time.Millisecond):
	}
	if n := calls.Load(); n != 0 {
		t.Fatalf("queued job performed %d metadata GETs", n)
	}
	close(j.head)
	select {
	case p := <-got:
		if calls.Load() != 4 || !bytes.Equal(p.data, want) || !p.matches(driveFile{Description: testInlineDescription("101", want)}) || p.matches(driveFile{Description: "data:101"}) {
			t.Fatalf("unexpected candidate after %d calls: %+v", calls.Load(), p)
		}
	case <-ctx.Done():
		t.Fatal("verified current publication was not found")
	}
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("probe did not terminate")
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

func TestInlineFourKiBCutoff(t *testing.T) {
	for _, size := range []int{4096, 4097, 14 << 10} {
		want := bytes.Repeat([]byte{0x78}, size)
		got, err := readInline(testInlineDescription("101", want), "101")
		if size == 4096 {
			if err != nil || !bytes.Equal(got, want) {
				t.Fatalf("4 KiB publication was not accepted: %v", err)
			}
		} else if err == nil || got != nil {
			t.Fatalf("accepted %d bytes, above the 4 KiB cutoff", size)
		}
	}
}
