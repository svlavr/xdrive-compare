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
		if w := bulkWriterFixture(t, name); w.bulk != nil || w.bulkPlan(time.Now(), 0).target != w.frame {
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
		count := 5
		if a.state == "base" {
			count = 9
		}
		for i := 0; i < count; i++ {
			plan := w.bulkPlan(now, 0)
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
	if a.state != "settled" || a.chosen != 75 {
		t.Fatal("retried rejected 50% in same native band", a.state, a.chosen)
	}
	w.frame = 3300 << 10
	for i := 0; i < 11 && a.state == "settled"; i++ {
		arm(time.Second / 2)
	}
	if a.state != "base" || a.chosen != 100 {
		t.Fatal("changed stable band failed to reopen", a.state, a.chosen)
	}
}
func TestBulkMixedAndPressure(t *testing.T) {
	w := bulkWriterFixture(t, "auto")
	a := w.bulk
	now := time.Now()
	old := w.bulkPlan(now, 0)
	a.assigned(0, old.target, old, now)
	a.enter("trial", 75, now)
	p := w.bulkPlan(now, 0)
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
	p = w.bulkPlan(now.Add(2*time.Second), 0)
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
	p := w.bulkPlan(now, 0)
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
	p := w.bulkPlan(time.Now(), 0)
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
		p := w.bulkPlan(now, 0)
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
	p := w.bulkPlan(now, 0)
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
		p := w.bulkPlan(now, 0)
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
	if p := w.bulkPlan(now.Add(9*time.Second), 0); p.target != 1152<<10 {
		t.Fatal("early idle reset")
	}
	if p := w.bulkPlan(now.Add(10*time.Second), 0); p.target != w.frame || a.chosen != 100 || a.state != "base" {
		t.Fatal("genuine quiet failed to reset", a.state, p)
	}
}

func TestNativeBandAndMinimumLeftControl(t *testing.T) {
	if !(nativeBand{2_000_000, 2_300_000}).stable() || (nativeBand{2_000_000, 2_300_001}).stable() {
		t.Fatal("15 percent boundary")
	}
	w := bulkWriterFixture(t, "auto")
	a := w.bulk
	now := time.Now()
	seq := int64(0)
	batch := func(count, native int) {
		w.frame = native
		first := seq
		for range count {
			p := w.bulkPlan(now, 0)
			a.assigned(seq, p.target, p, now)
			seq++
		}
		now = now.Add(time.Second)
		a.credit(first-1, seq-1, now)
	}
	batch(1, 2_000_000)
	batch(4, 2_300_000)
	batch(4, 2_000_000)
	if a.state != "base" || a.sample.frames != 8 || a.sample.credits != 2 {
		t.Fatal("two advances qualified", a.state, a.sample)
	}
	batch(1, 2_000_000)
	if a.state != "trial" || a.anchor.low != 2_000_000 || a.anchor.high != 2_300_000 {
		t.Fatal("8+ stable left control never qualified", a.state, a.anchor)
	}
	// A full frame at a changed native cap must be gathered at the incumbent
	// target before any new candidate slice has been sealed.
	w.frame = 4 << 20
	p := w.bulkPlan(now, w.frame)
	chunk, _ := w.gather(make([]byte, w.frame), &p)
	if a.state != "base" || p.pct != 100 || len(chunk) != w.frame || a.bandResets != 1 {
		t.Fatal("out-of-band trial escaped", a.state, p, len(chunk))
	}
}
func TestNativeBandResetsIncompleteAndConfirm(t *testing.T) {
	w := bulkWriterFixture(t, "auto")
	a := w.bulk
	now := time.Now()
	seq := int64(0)
	advance := func(native int) {
		w.frame = native
		p := w.bulkPlan(now, 0)
		a.assigned(seq, p.target, p, now)
		now = now.Add(time.Second)
		a.credit(seq-1, seq, now)
		seq++
	}
	for range 8 {
		advance(2 << 20)
	}
	if a.state != "base" || a.sample.frames != 7 {
		t.Fatal("short left control entered trial")
	}
	advance(3 << 20)
	if a.state != "base" || a.sample.frames != 0 || a.sample.band.low != 3<<20 {
		t.Fatal("old band credited after jump", a.sample)
	}
	for range 8 {
		advance(3 << 20)
	}
	generation := a.generation
	if a.state != "trial" {
		t.Fatal(a.state)
	}
	for range 5 {
		advance(3 << 20)
	}
	if a.state != "confirm" {
		t.Fatal("challenger not measured", a.state)
	}
	w.frame = 4 << 20
	p := w.bulkPlan(now, 0)
	if a.state != "base" || p.pct != 100 || a.generation == generation {
		t.Fatal("mismatched second bookend survived", a.state)
	}
	a.assigned(seq, 3<<20, bulkPlan{pct: 75, generation: generation, native: 4 << 20, target: 3 << 20}, now)
	a.credit(seq-1, seq, now)
	if a.sample.frames != 0 || !a.lastCredit.IsZero() {
		t.Fatal("retired old candidate charged to fresh baseline")
	}
}
func TestBulkActualIdleAndBlockedDeadline(t *testing.T) {
	for _, kind := range []string{"outstanding", "buffered", "partial", "idle"} {
		t.Run(kind, func(t *testing.T) {
			w := bulkWriterFixture(t, "auto")
			a := w.bulk
			t0 := time.Now()
			a.enter("trial", 75, t0)
			a.anchor = nativeBand{w.frame, w.frame}
			a.lastOffer = t0
			buffered := 0
			switch kind {
			case "outstanding":
				w.mediaSent, w.mediaAcked = 4<<20, 1<<20
			case "buffered":
				buffered = 2 << 20
			case "partial":
				p := w.bulkPlan(t0, 0)
				a.assigned(1, 64<<10, p, t0.Add(9*time.Second))
			}
			p := w.bulkPlan(t0.Add(11*time.Second), buffered)
			if kind == "idle" {
				if a.state != "base" || p.pct != 100 {
					t.Fatal("true idle kept trial")
				}
				return
			}
			if a.state != "trial" || p.pct != 75 {
				t.Fatal("active media mistaken for quiet", kind, a.state)
			}
			if kind == "partial" {
				return
			}
			w.bulkPlan(t0.Add(12*time.Second), buffered)
			if a.busyGaps != 1 {
				t.Fatal("busy interval was missed or counted twice", a.busyGaps)
			}
			p = w.bulkPlan(t0.Add(45*time.Second), buffered)
			if a.state != "base" || p.pct != 100 {
				t.Fatal("busy state suppressed absolute timeout")
			}
		})
	}
}

func TestBulkFinalConfirmCreditUsesReturnedNativeRate(t *testing.T) {
	for _, test := range []struct {
		name          string
		rate, wantPct int
	}{{"same band", 4 << 20, 75}, {"changed band", 2 << 20, 100}} {
		t.Run(test.name, func(t *testing.T) {
			w := bulkWriterFixture(t, "auto")
			a := w.bulk
			now := time.Now()
			const native = 4 << 20
			a.enter("confirm", 100, now)
			a.anchor = nativeBand{native, native}
			a.base = bulkSample{frames: 8, credits: 4, bytes: 8 * native, native: 8 * native, elapsed: 8 * time.Second, worst: time.Second, band: a.anchor}
			a.test = bulkSample{frames: 4, credits: 3, bytes: 4 * (3 << 20), native: 4 * native, elapsed: 1500 * time.Millisecond, worst: 500 * time.Millisecond, band: a.anchor}
			a.sample = bulkSample{frames: 3, credits: 2, bytes: 3 * native, native: 3 * native, elapsed: 3 * time.Second, worst: time.Second, band: a.anchor}
			a.lastCredit = now.Add(-time.Second)
			w.next = 4
			w.acked.Store(2)
			w.mediaSent = 4 * native
			w.mediaAcked = 3 * native
			w.window = native
			w.through[3] = 4 * native
			a.assigned(3, native, w.bulkPlan(now, native), now)
			var calls int
			w.store.clients[priorityLane] = &http.Client{Transport: bulkTransport(func(r *http.Request) (*http.Response, error) {
				calls++
				if r.Method != "GET" || !strings.HasSuffix(r.URL.Path, "/water") {
					return nil, fmt.Errorf("wrong watermark request")
				}
				body := fmt.Sprintf(`{"description":"{\"s\":3,\"r\":%d}"}`, test.rate)
				return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body))}, nil
			})}
			if !w.waitCredit(native) || calls != 1 || w.acked.Load() != 3 || w.mediaAcked != 4*native || w.frame != test.rate {
				t.Fatal("native cumulative credit or rate lost", calls, w.frame, w.mediaAcked)
			}
			if a.chosen != test.wantPct || a.incumbent != test.wantPct || a.state != "base" {
				t.Fatal("final confirming credit decided on stale native rate", a.chosen, a.incumbent, a.state)
			}
			if test.wantPct == 100 && (a.bandResets != 1 || a.sample.frames != 0 || !a.lastCredit.IsZero()) {
				t.Fatal("out-of-band credit scored", a.bandResets, a.sample)
			}
		})
	}
}
