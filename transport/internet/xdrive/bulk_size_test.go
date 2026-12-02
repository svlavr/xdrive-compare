package xdrive

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"strings"
	"testing"
	"time"

	"golang.org/x/sync/semaphore"
)

func bulkWriterFixture(t *testing.T, mode string) *slotWriter {
	t.Helper()
	t.Setenv("XRAY_XDRIVE_ADAPTIVE_WRITE", mode)
	s := &driveStorage{driveShared: &driveShared{tokenLock: make(chan struct{}, 1)}}
	s.oauth.Store(&driveToken{expires: time.Now().Add(time.Hour)})
	for i := range laneCount {
		s.permits[i] = make(chan struct{}, 2)
	}
	s.pools[mediaLane] = &connPool{lanes: make([]connLane, 2)}
	ids := make([]string, 8)
	for i := range ids {
		ids[i] = fmt.Sprintf("slot%d", i)
	}
	dir := slotDirection{Conn: baseConn(t.Context(), nil), store: s, table: slotTable{Slots: ids, Watermark: "water", name: downlinkPrefix("fixture")}}
	w := &slotWriter{slotDirection: dir, limit: 8 << 20, flight: semaphore.NewWeighted(8 << 20), frame: 4 << 20, window: 16 << 20,
		stored: make([]chan struct{}, 8), through: make([]int64, 8), input: make(chan []byte, 2), first: make(chan []byte, 1)}
	w.acked.Store(-1)
	w.markProgress()
	w.bulk = newBulkSizer(dir)
	return w
}
func TestBulkDefaultAndBounds(t *testing.T) {
	for _, name := range []string{"", "stock", "unknown"} {
		if w := bulkWriterFixture(t, name); w.bulk != nil || w.bulkPlan(time.Now()).target != w.frame {
			t.Fatal(name)
		}
	}
	for _, n := range []int{slotInlineLimit, slotTagBlock, slotProgressiveMax, slotProgressiveMax + 1, 2 << 20, 4 << 20} {
		for _, p := range []int{100, 75, 50} {
			got := bulkTarget(n, p)
			if got > n || n <= slotProgressiveMax && got != n || got != n && got <= slotProgressiveMax {
				t.Fatal(n, p, got)
			}
		}
	}
}
func TestBulkClosedLoop(t *testing.T) {
	w := bulkWriterFixture(t, "auto")
	a := w.bulk
	next := int64(0)
	now := time.Now()
	arm := func(gap time.Duration) {
		t.Helper()
		for i := 0; i < 5; i++ {
			plan := w.bulkPlan(now)
			a.assigned(next, plan.target, plan, now)
			now = now.Add(gap)
			a.credit(next-1, next, now)
			next++
		}
	}
	arm(time.Second)
	if a.state != "trial" || a.chosen != 75 {
		t.Fatal("no real trial", a.state, a.chosen)
	}
	arm(time.Second / 2)
	if a.state != "confirm" || a.chosen != 100 {
		t.Fatal("missing bookend")
	}
	arm(time.Second)
	if a.state != "base" || a.incumbent != 75 || a.trial != 50 {
		t.Fatal("failed to retain measured gain", a.state, a.incumbent)
	}
	arm(time.Second / 2)
	if a.state != "trial" || a.chosen != 50 {
		t.Fatal("no second tested size")
	}
	arm(time.Second)
	if a.chosen != 75 || a.state != "confirm" {
		t.Fatal("did not return to incumbent")
	}
	arm(time.Second / 2)
	if a.state != "settled" || a.chosen != 75 || a.incumbent != 75 {
		t.Fatal("slower frame was not rolled back", a.state, a.chosen)
	}
	for i := 0; i < 10; i++ {
		arm(time.Second / 2)
	}
	if a.state != "base" || a.chosen != 100 {
		t.Fatal("missing bounded recheck", a.state, a.chosen)
	}
}
func TestBulkMixedAndPressure(t *testing.T) {
	w := bulkWriterFixture(t, "auto")
	a := w.bulk
	now := time.Now()
	old := w.bulkPlan(now)
	a.assigned(0, old.target, old, now)
	a.enter("trial", 75, now)
	p := w.bulkPlan(now)
	a.assigned(1, p.target, p, now)
	a.credit(-1, 1, now)
	if !a.lastCredit.IsZero() || a.sample.frames != 0 {
		t.Fatal("mixed credit was scored")
	}
	a.assigned(2, p.target, p, now)
	a.credit(1, 2, now)
	a.assigned(3, 128, p, now)
	a.assigned(4, p.target, p, now)
	a.credit(2, 4, now.Add(time.Second))
	if a.sample.frames != 1 || a.sample.bytes != int64(p.target) || a.sample.elapsed != time.Second {
		t.Fatal("coincident short action changed media score", a.sample)
	}
	a.assigned(5, p.target-1, p, now)
	a.credit(4, 5, now.Add(2*time.Second))
	if a.sample.frames != 0 || !a.lastCredit.IsZero() {
		t.Fatal("partial offer counted")
	}
	w.store.coolUntil = now.Add(time.Minute)
	p = w.bulkPlan(now.Add(2 * time.Second))
	if p.target != w.frame || a.chosen != 100 || a.state != "base" {
		t.Fatal("cooldown kept smaller size")
	}
}

type bulkTransport func(*http.Request) (*http.Response, error)

func (fn bulkTransport) RoundTrip(r *http.Request) (*http.Response, error) { return fn(r) }
func TestBulkGatherCreditAndPhysicalFence(t *testing.T) {
	w := bulkWriterFixture(t, "auto")
	a := w.bulk
	now := time.Now()
	a.enter("trial", 75, now)
	p := w.bulkPlan(now)
	buf := bytes.Repeat([]byte{9}, w.frame)
	chunk, rest := w.gather(buf, &p)
	if len(chunk) != 3<<20 || len(rest) != 1<<20 || !bytes.Equal(append(bytes.Clone(chunk), rest...), buf) {
		t.Fatal("gather did not apply exact target", len(chunk), len(rest))
	}
	w.next = 8
	w.acked.Store(0)
	w.mediaSent = 8 << 20
	w.window = 8 << 20
	w.through[7] = 8 << 20
	for seq := int64(1); seq <= 7; seq++ {
		a.assigned(seq, p.target, p, now)
	}
	gotACK := make(chan struct{}, 1)
	gotWrite := make(chan struct{}, 1)
	w.store.clients[priorityLane] = &http.Client{Transport: bulkTransport(func(r *http.Request) (*http.Response, error) {
		if r.Method != "GET" || !strings.HasSuffix(r.URL.Path, "/water") {
			return nil, fmt.Errorf("wrong credit request")
		}
		gotACK <- struct{}{}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"description":"{\"s\":7,\"r\":4194304}"}`))}, nil
	})}
	w.store.clients[mediaLane] = &http.Client{Transport: bulkTransport(func(r *http.Request) (*http.Response, error) {
		if r.Method != "PATCH" || !strings.HasSuffix(r.URL.Path, "/slot0") || r.URL.Query().Get("uploadType") != "multipart" {
			return nil, fmt.Errorf("wrong media request")
		}
		gotWrite <- struct{}{}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"id":"slot0"}`))}, nil
	})}
	prior := make(chan struct{})
	w.stored[0] = prior
	w.submit(chunk, p)
	if len(gotACK) != 1 || w.acked.Load() != 7 || a.advances != 1 || w.mediaAcked != 8<<20 || a.lastCredit.IsZero() {
		t.Fatal("existing cumulative credit was not respected")
	}
	if a.records[0].seq != 8 || a.records[0].size != 3<<20 || a.records[0].generation != p.generation {
		t.Fatal("assignment lost its original policy", a.records[0])
	}
	select {
	case <-gotWrite:
		t.Fatal("reused slot before prior mutation ended")
	case <-time.After(15 * time.Millisecond):
	}
	close(prior)
	select {
	case <-w.stored[0]:
	case <-time.After(time.Second):
		t.Fatal("media write stuck")
	}
	if len(gotWrite) != 1 || context.Cause(w.ctx) != nil {
		t.Fatal("ordinary publication failed", context.Cause(w.ctx))
	}
}
func TestBulkShortFlush(t *testing.T) {
	w := bulkWriterFixture(t, "auto")
	w.bulk.enter("trial", 75, time.Now())
	w.flushInterval = time.Second
	w.input <- []byte("short")
	p := w.bulkPlan(time.Now())
	done := make(chan []byte, 1)
	go func() { v, _ := w.gather(nil, &p); done <- v }()
	select {
	case b := <-done:
		if string(b) != "short" {
			t.Fatal(string(b))
		}
	case <-time.After(150 * time.Millisecond):
		t.Fatal("small idle write lost its early flush")
	}
}

func TestBulkWriterRunUsesChosenMediaSize(t *testing.T) {
	w := bulkWriterFixture(t, "auto")
	w.bulk.enter("trial", 75, time.Now())
	w.next = 8
	w.acked.Store(7)
	w.done = make(chan struct{})
	w.flushInterval = time.Second
	observed := make(chan int64, 2)
	w.store.clients[mediaLane] = &http.Client{Transport: bulkTransport(func(r *http.Request) (*http.Response, error) {
		_, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
		if err != nil {
			return nil, err
		}
		mp := multipart.NewReader(r.Body, params["boundary"])
		if _, err = mp.NextPart(); err != nil {
			return nil, err
		}
		part, err := mp.NextPart()
		if err != nil {
			return nil, err
		}
		n, err := io.Copy(io.Discard, part)
		if err != nil {
			return nil, err
		}
		observed <- n
		id := r.URL.Path[strings.LastIndexByte(r.URL.Path, '/')+1:]
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"id":"` + id + `"}`))}, nil
	})}
	w.input <- make([]byte, 4<<20)
	w.input <- make([]byte, 2<<20)
	go w.run()
	defer w.fail(context.Canceled)
	for range 2 {
		select {
		case n := <-observed:
			const size = 3 << 20
			if n != int64(size+slotBlocks(size)*slotBodyHeader) {
				t.Fatalf("native writer sent %d media bytes", n)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("native writer did not emit two selected frames")
		}
	}
	w.fail(context.Canceled)
	select {
	case <-w.done:
	case <-time.After(time.Second):
		t.Fatal("writer failed to stop")
	}
}

func TestBulkUnrepresentableTrialKeepsIncumbent(t *testing.T) {
	w := bulkWriterFixture(t, "auto")
	a := w.bulk
	now := time.Now()
	w.frame = 1536 << 10
	a.incumbent, a.trial = 75, 50
	a.enter("base", 75, now)
	for _, state := range []string{"base", "trial", "confirm"} {
		pct := 75
		if state == "trial" {
			pct = 50
		}
		a.enter(state, pct, now)
		p := w.bulkPlan(now)
		if p.target != 1152<<10 || p.pct != 75 || a.comparable(p) {
			t.Fatalf("%s produced false comparison %+v", state, p)
		}
		a.assigned(0, p.target, p, now)
		a.credit(-1, 0, now)
		if a.eligibleMedia != 0 || !a.lastCredit.IsZero() {
			t.Fatal("unrepresentable lower arm earned exposure")
		}
	}
	w.frame = 4 << 20
	a.enter("trial", 50, now)
	p := w.bulkPlan(now)
	if p.target != 2<<20 || p.pct != 50 || !a.comparable(p) {
		t.Fatal("real 50% trial rejected", p)
	}
	p.target = 3 << 20
	if a.comparable(p) {
		t.Fatal("incumbent bytes charged to trial")
	}
	p.target = 2 << 20
	p.pct = 75
	if a.comparable(p) {
		t.Fatal("wrong assignment policy charged to trial")
	}
}

func TestBulkCreditRetainsRepresentableIncumbentUntilQuiet(t *testing.T) {
	w := bulkWriterFixture(t, "auto")
	a := w.bulk
	now := time.Now()
	w.frame = 1536 << 10
	a.incumbent, a.trial = 75, 50
	a.enter("trial", 50, now)
	for seq := int64(0); seq < 12; seq++ {
		p := w.bulkPlan(now)
		if p.pct != 75 || p.target != 1152<<10 {
			t.Fatal("lost representable incumbent", seq, p)
		}
		a.assigned(seq, p.target, p, now)
		now = now.Add(6 * time.Second)
		a.credit(seq-1, seq, now)
		if seq == 0 && a.state != "trial" {
			t.Fatal("single credit decided", a.state)
		}
		if seq >= 1 && (a.state != "settled" || a.chosen != 75 || a.eligibleMedia != 0 || a.sample.frames != 0) {
			t.Fatal("mis-scored unavailable arm", seq, a.state, a.chosen)
		}
	}
	if a.fallbackCredits != 12 || a.fallbackFrames != 12 {
		t.Fatal("actual fallback cohorts", a.fallbackCredits, a.fallbackFrames)
	}
	if p := w.bulkPlan(now.Add(9 * time.Second)); p.target != 1152<<10 {
		t.Fatal("early idle reset")
	}
	if p := w.bulkPlan(now.Add(10 * time.Second)); p.target != w.frame || a.chosen != 100 || a.state != "base" {
		t.Fatal("genuine quiet failed to reset", a.state, p)
	}
}
