package xdrive

import (
	"bytes"
	"context"
	"testing"
)

func TestInlineBootstrapFromDiscoveryDoesNotFetchOldMedia(t *testing.T) {
	want := []byte("first application record")
	first := driveFile{
		Name: "streams~x~c2s~s0", ID: "slot-zero",
		Description: testInlineDescription("0", want),
		MimeType:    "application/octet-stream",
	}
	size, direct := rawBootstrap(first)
	if size != int64(len(want)) || !direct {
		t.Fatalf("inline discovery returned size=%d direct=%v", size, direct)
	}
	s := &rawStream{}                                    // No media client: a revision GET is not permitted.
	s.view.Store(&rawView{changed: make(chan struct{})}) // The poll has not seen the first publication yet.
	j := &rawRead{slot: first, label: "0", seq: 0, data: make(chan []byte, 1), head: make(chan struct{})}
	if err := s.readRevision(context.Background(), j); err != nil {
		t.Fatal(err)
	}
	if got := <-j.data; !bytes.Equal(got, want) || j.revision.Description != "data:0" {
		t.Fatalf("wrong ordered first bytes %q for publication %q", got, j.revision.Description)
	}
}

func TestInlineBootstrapRawFallbackAndMalformedDescriptor(t *testing.T) {
	f := driveFile{Description: "data:0", Size: rawInlineMax + 1, Revision: "raw-revision"}
	f.MimeType = rawMediaType(f.Description, f.Size)
	if size, direct := rawBootstrap(f); size != f.Size || !direct {
		t.Fatalf("raw fallback was changed: %d %v", size, direct)
	}
	f.MimeType = "application/octet-stream"
	if size, direct := rawBootstrap(f); size != f.Size || direct {
		t.Fatalf("raw discovery requires MIME only for direct probing: %d %v", size, direct)
	}
	for _, bad := range []string{"data:0:", "data:0:@!", "data:1:Zg", "read:0"} {
		f.Description = bad // Old media size/revision must not validate malformed or stale inline data.
		if size, direct := rawBootstrap(f); size != 0 || direct {
			t.Fatalf("accepted %s from stale media fields: %d %v", bad, size, direct)
		}
	}
	f.Description = "data:0:@!"
	s := &rawStream{}
	s.view.Store(&rawView{changed: make(chan struct{})})
	j := &rawRead{slot: f, label: "0", data: make(chan []byte, 1), head: make(chan struct{})}
	if err := s.readRevision(context.Background(), j); err == nil || len(j.data) != 0 {
		t.Fatalf("malformed inline reached ordered consumer: error=%v bytes=%d", err, len(j.data))
	}
}
