package xdrive

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xtls/xray-core/common/signal"
)

func feedbackStream(t *testing.T, mode string) *rawStream {
	t.Helper()
	t.Setenv("XRAY_XDRIVE_FEEDBACK", mode)
	s := &rawStream{Conn: baseConn(t.Context(), nil), rawBank: newRawBank("test"), local: serverBank,
		store: &driveStorage{driveShared: &driveShared{windowGets: make(chan struct{}, 1), headMedia: make(chan struct{}, 1), tokenLock: make(chan struct{}, 1)}}}
	s.store.oauth.Store(&driveToken{expires: time.Now().Add(time.Hour)})
	s.view.Store(new(rawView))
	s.feedback = newRawFeedback(s)
	return s
}
func TestFeedbackMode(t *testing.T) {
	for _, name := range []string{"", "stock", "fixed9", "active"} {
		if feedbackStream(t, name).feedback != nil {
			t.Fatal(name)
		}
	}
	for _, name := range []string{"observe", "service", "frugal", "fixed0", "fixed2", "fixed4", "fixed6"} {
		f := feedbackStream(t, name).feedback
		if f == nil || f.horizon != 9 || f.setup {
			t.Fatal(name)
		}
	}
}
func response(mime, body string) *http.Response {
	return &http.Response{StatusCode: 200, ContentLength: int64(len(body)), Header: http.Header{"Content-Type": {mime}}, Body: io.NopCloser(strings.NewReader(body))}
}
func TestOlderSlotProof(t *testing.T) {
	for _, tag := range []string{"read:-95", "read:5", "data:5"} {
		r := response(rawMediaType(tag, 100), strings.Repeat("x", 100))
		if !olderSlotMedia(r, 105) {
			t.Fatal(tag)
		}
	}
	for _, mime := range []string{"text/html", rawMIME + "read--095-1", rawMIME + "read--195-1", rawMIME + "read--94-1", rawMIME + "data--95-1", rawMIME + "read--95-1", rawMIME + "data-105-1", rawMIME + "data-5-01", rawMIME + "read-5-2"} {
		if olderSlotMedia(response(mime, "x"), 105) {
			t.Fatal(mime)
		}
	}
	for _, name := range []string{"status", "range", "encoding"} {
		r := response(rawMediaType("read:-95", 1), "x")
		switch name {
		case "status":
			r.StatusCode = 206
		case "range":
			r.Header.Set("Content-Range", "bytes 0-0/1")
		case "encoding":
			r.Header.Set("Content-Encoding", "gzip")
		}
		if olderSlotMedia(r, 105) {
			t.Fatal(name)
		}
	}
}

type feedbackTransport func(*http.Request) (*http.Response, error)

func (fn feedbackTransport) RoundTrip(r *http.Request) (*http.Response, error) { return fn(r) }

func TestFeedbackPhysicalRepeat(t *testing.T) {
	for _, wake := range []string{"list", "promote", "cancel", "pressure", "unknown", "partial", "bad_replay"} {
		t.Run(wake, func(t *testing.T) {
			s := feedbackStream(t, "fixed2")
			f := s.feedback
			f.setup = true
			f.horizon = 2
			f.arm("settled", 2, time.Now(), false)
			seq := int64(6)
			slot := s.slot(clientBank, seq)
			if err := slot.identify("slot6", true); err != nil {
				t.Fatal(err)
			}
			job := &rawWindowJob{rawSlot: slot, feedback: f, receiveWindow: &receiveWindow{Notifier: signal.NewNotifier(), through: -1}, seq: seq, head: make(chan struct{}), started: make(chan struct{})}
			var calls atomic.Int32
			s.store.clients[mediaLane] = &http.Client{Transport: feedbackTransport(func(r *http.Request) (*http.Response, error) {
				call := calls.Add(1)
				if call == 1 {
					switch wake {
					case "unknown":
						return response("text/plain", "x"), nil
					case "partial", "bad_replay":
						resp := response(rawMediaType("data:6", 3), "ab")
						resp.ContentLength = 3
						return resp, nil
					default:
						return response(rawMediaType("read:-94", 100), strings.Repeat("x", 100)), nil
					}
				}
				if call == 2 && (wake == "partial" || wake == "bad_replay") {
					return response(rawMediaType("read:-94", 100), strings.Repeat("x", 100)), nil
				}
				if wake == "bad_replay" {
					return response(rawMediaType("data:6", 3), "acz"), nil
				}
				return response(rawMediaType("data:6", 3), "abc"), nil
			})}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- s.readWindowSlot(ctx, job, nil) }()
			if wake != "unknown" && wake != "partial" && wake != "bad_replay" {
				for {
					f.mu.Lock()
					held := f.epoch.pending.held
					f.mu.Unlock()
					if held > 0 {
						break
					}
					select {
					case <-ctx.Done():
						t.Fatal("failed to park")
					case <-time.After(time.Millisecond):
					}
				}
				if calls.Load() != 1 || len(s.store.windowGets) != 0 || len(s.store.tokenLock) != 0 {
					t.Fatal("parked request owns permit or reissued")
				}
				switch wake {
				case "list":
					v := &rawView{files: driveFiles{slot.key: &driveFile{ID: "slot6", Description: dataTag(seq)}}}
					s.view.Store(v)
					f.list(v, time.Now())
				case "promote":
					f.promote(seq, time.Now())
					close(job.head)
				case "cancel":
					cancel()
				case "pressure":
					s.store.delayRequests(http.Header{})
					// Stop once the actual unparked job has observed recovery. The native
					// quota budget retains control of any later real HTTP start.
					for {
						f.mu.Lock()
						seen := f.pressure
						f.mu.Unlock()
						if seen {
							break
						}
						select {
						case <-ctx.Done():
							t.Fatal("pressure stranded park")
						case <-time.After(time.Millisecond):
						}
					}
					cancel()
				}
			}
			select {
			case err := <-done:
				switch wake {
				case "cancel", "pressure":
					if !errors.Is(err, context.Canceled) {
						t.Fatal(err)
					}
				case "bad_replay":
					if err != errDriveScope || string(job.prefix) != "ab" {
						t.Fatal(err, string(job.prefix))
					}
				default:
					if err != nil || !bytes.Equal(job.prefix, []byte("abc")) {
						t.Fatal(err, string(job.prefix))
					}
				}
			case <-time.After(6 * time.Second):
				t.Fatal("stuck")
			}
			want := int32(2)
			if wake == "cancel" || wake == "pressure" {
				want = 1
			} else if wake == "partial" || wake == "bad_replay" {
				want = 3
			}
			if calls.Load() != want {
				t.Fatalf("%d physical calls, want %d", calls.Load(), want)
			}
			if wake == "list" && (f.epoch.pending.starts != 2 || f.epoch.pending.held != 1) {
				t.Fatalf("physical counts starts=%d held=%d", f.epoch.pending.starts, f.epoch.pending.held)
			}
		})
	}
}

func TestFeedbackObservedService(t *testing.T) {
	f := feedbackStream(t, "observe").feedback
	t0 := time.Now()
	f.setup = true
	f.arm("baseline", 9, t0, false)
	// First job read after promotion, but no LIST or successor. Its service
	// interval is unknown. A successor prefix was ready before promotion.
	f.promote(0, t0)
	f.prefix(0, t0.Add(2*time.Second))
	f.ordered(0, 3, t0.Add(20*time.Second))
	f.prefix(1, t0.Add(time.Second))
	f.promote(1, t0.Add(21*time.Second))
	f.ordered(1, 3, t0.Add(30*time.Second))
	f.promote(2, t0.Add(31*time.Second))
	f.verified(3, t0.Add(34*time.Second))
	f.prefix(2, t0.Add(35*time.Second))
	f.ordered(2, 3, t0.Add(60*time.Second))
	s := f.epoch.score()
	if f.epoch.n != 3 || f.epoch.known != 2 || s.l != time.Second || s.headL != 4*time.Second || f.epoch.preReady != 1 {
		t.Fatalf("epoch %d/%d score %+v", f.epoch.n, f.epoch.known, s)
	}
}

func TestFeedbackBracketSearch(t *testing.T) {
	f := feedbackStream(t, "service").feedback
	t0 := time.Now()
	f.setup = true
	f.arm("baseline", 9, t0, false)
	now := t0
	measure := func(wait time.Duration, starts int) {
		now = now.Add(12 * time.Second)
		e := feedbackEpoch{began: now.Add(-12 * time.Second), scoring: now.Add(-12 * time.Second), active: 12 * time.Second, n: 12, known: 12, eligible: 12, diff: 8, held: 4, starts: starts, bytes: 12000}
		for i := range 12 {
			e.waits[i], e.headWaits[i] = wait, wait
		}
		f.epoch = e
		f.finish(now)
	}
	for _, want := range []int{4, 2, 0} {
		measure(time.Second, 24)
		if f.state != "candidate" || f.horizon != want {
			t.Fatal("candidate", f.state, f.horizon, want)
		}
		measure(time.Second, 12)
		if f.state != "confirm" {
			t.Fatal(f.state)
		}
		measure(time.Second, 24)
		if f.incumbent != want {
			t.Fatal("incumbent", f.incumbent, want)
		}
	}
	if f.state != "settled" {
		t.Fatal(f.state)
	}
	f.hold("quiet", now)
	f.demandAt(now.Add(time.Minute))
	if f.state != "settled" || f.horizon != 0 {
		t.Fatal("quiet lost learned point")
	}
	f.hold("pressure", now)
	if f.horizon != 9 || !f.pressure {
		t.Fatal("quota")
	}
	f.list(new(rawView), now)
	f.demandAt(now)
	if f.state != "baseline" || f.horizon != 9 {
		t.Fatal("fresh baseline", f.state, f.horizon)
	}
	measure(time.Second, 20)
	measure(2*time.Second, 10)
	measure(time.Second, 20)
	measure(time.Second, 20)
	if f.horizon != 6 || f.state != "candidate" {
		t.Fatal("harmful four should leave intermediate six", f.state, f.horizon)
	}
	f.point(f.head).evidence = now
	f.promoted = now
	f.check(now.Add(4 * time.Second))
	if !f.paused || f.horizon != 9 {
		t.Fatal("censored")
	}
}
func TestFeedbackWithholds(t *testing.T) {
	a := feedbackScore{l: time.Second, headL: time.Second, c: 2, g: 1e6, mix: .8, coverage: 1, rate: 1}
	for _, reason := range []string{"coverage", "mix", "observation", "dense", "cost", "raw"} {
		b, z := a, a
		b.c = 1
		want := "drift"
		switch reason {
		case "coverage":
			b.coverage = .75
		case "mix":
			z.mix = .4
		case "observation":
			b.listShare = .5
		case "dense":
			b.g = .8e6
			want = "throughput_loss"
		case "cost":
			b.c = 2.4
			want = "cost_loss"
		case "raw":
			b.headL = time.Second * 2
			want = "service_loss"
		}
		if got := feedbackVerdict(a, b, z, "frugal"); got != want {
			t.Fatalf("%s: %s", reason, got)
		}
	}
	f := feedbackStream(t, "frugal").feedback
	now := time.Now()
	f.setup = true
	f.arm("candidate", 4, now, false)
	f.demand = now.Add(90 * time.Second)
	f.check(now.Add(91 * time.Second))
	if !f.paused || f.horizon != 9 {
		t.Fatal("unqualified timeout")
	}
}

func TestFeedbackRetiredHeadBoundary(t *testing.T) {
	s := feedbackStream(t, "observe")
	f := s.feedback
	t0 := time.Now()
	f.setup = true
	f.arm("baseline", 9, t0, false)
	for n := int64(0); n <= 10; n++ {
		f.started(n)
	}
	f.promote(0, t0)
	f.prefix(0, t0)
	f.prefix(10, t0.Add(time.Second))
	f.verified(10, t0.Add(time.Second))
	if f.point(0).ready != t0 || f.point(10).ready != t0.Add(time.Second) {
		t.Fatal("retired head alias")
	}
	tail := &rawWindowJob{rawSlot: s.slot(clientBank, 10), seq: 10, head: make(chan struct{})}
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if err := f.repeat(ctx, tail); err != nil || f.epoch.held != 0 {
		t.Fatal("stock parked rank 10", err)
	}
	f.arm("candidate", 4, t0, true)
	if f.scoreFrom != 11 {
		t.Fatalf("washout includes job already started at 10: %d", f.scoreFrom)
	}
}
func TestFeedbackLocalDeadline(t *testing.T) {
	for _, reason := range []string{"censored", "timeout"} {
		t.Run(reason, func(t *testing.T) {
			s := feedbackStream(t, "service")
			f := s.feedback
			now := time.Now()
			f.setup = true
			f.arm("candidate", 4, now, false)
			if reason == "censored" {
				f.incumbent = 4
				f.state = "settled"
				f.settled = feedbackScore{mix: .9}
				f.promoted = now.Add(-1950 * time.Millisecond)
				f.evidence(0, f.promoted, false)
			} else {
				f.epoch.began = now.Add(-90*time.Second + 50*time.Millisecond)
				f.demand = now
			}
			wake := f.wake
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := make(chan struct{})
			go func() { defer close(done); f.supervise(ctx) }()
			select {
			case <-wake:
			case <-time.After(time.Second):
				t.Fatal("no rollback without LIST")
			}
			f.mu.Lock()
			paused, stock, locked := f.paused, f.horizon, f.locked[2]
			f.mu.Unlock()
			if !paused || stock != 9 || reason == "censored" && locked&(1<<4) == 0 {
				t.Fatal(paused, stock, locked)
			}
			cancel()
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("supervisor stuck")
			}
		})
	}
}

func TestFeedbackOrderedReceipt(t *testing.T) {
	s := feedbackStream(t, "fixed0")
	f := s.feedback
	f.fixed = 0
	f.setup = true
	f.arm("settled", 0, time.Now(), false)
	s.store.permits[metadataLane] = make(chan struct{}, 2)
	s.store.windowGets = make(chan struct{}, rawWindowReads)
	s.output = make(chan []byte, 2)
	s.readDone = make(chan struct{})
	for i, id := range []string{"slot0", "slot1"} {
		if err := s.slot(clientBank, int64(i)).identify(id, true); err != nil {
			t.Fatal(err)
		}
	}
	head := make(chan struct{})
	successor := make(chan struct{})
	receipts := make(chan string, 2)
	s.store.clients[mediaLane] = &http.Client{Transport: feedbackTransport(func(r *http.Request) (*http.Response, error) {
		if strings.HasSuffix(r.URL.Path, "/slot0") {
			select {
			case <-head:
			case <-r.Context().Done():
				return nil, r.Context().Err()
			}
			return response(rawMediaType(dataTag(0), 3), "one"), nil
		}
		close(successor)
		return response(rawMediaType(dataTag(1), 3), "two"), nil
	})}
	s.store.clients[metadataLane] = &http.Client{Transport: feedbackTransport(func(r *http.Request) (*http.Response, error) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			return nil, err
		}
		id := r.URL.Path[strings.LastIndexByte(r.URL.Path, '/')+1:]
		if r.Method == http.MethodPatch && bytes.Contains(body, []byte(`"description":"read:`+id[len("slot"):]+`"`)) {
			receipts <- id
		}
		return response("application/json", `{"id":"`+id+`"}`), nil
	})}
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	go s.readWindow(ctx)
	select {
	case <-successor:
	case <-ctx.Done():
		t.Fatal("successor never read")
	}
	select {
	case data := <-s.output:
		t.Fatalf("crossed hole %q", data)
	case id := <-receipts:
		t.Fatal("premature receipt", id)
	case <-time.After(20 * time.Millisecond):
	}
	close(head)
	for _, want := range []string{"one", "two"} {
		select {
		case got := <-s.output:
			if string(got) != want {
				t.Fatal(string(got), want)
			}
		case <-ctx.Done():
			t.Fatal("ordered read stuck")
		}
	}
	seen := map[string]bool{}
	for range 2 {
		select {
		case id := <-receipts:
			seen[id] = true
		case <-ctx.Done():
			t.Fatal("missing exact receipt", seen)
		}
	}
	if !seen["slot0"] || !seen["slot1"] {
		t.Fatal(seen)
	}
	cancel()
	select {
	case <-s.readDone:
	case <-time.After(time.Second):
		t.Fatal("reader not joined")
	}
}

// Simulate one normal interval through the same admission, verification, prefix,
// promotion, and ordered-completion callbacks used by the receive workers.
func feedbackPaidOutput(t *testing.T, f *rawFeedback, seq int64, size int, begin time.Time) {
	t.Helper()
	f.started(seq)
	f.promote(seq, begin)
	for i := 0; i < 2; i++ {
		f.dispatch(seq+3, 1)
	}
	tail := &rawWindowJob{rawSlot: f.stream.slot(clientBank, seq+3), seq: seq + 3, head: make(chan struct{})}
	if err := f.repeat(t.Context(), tail); err != nil {
		t.Fatal(err)
	}
	f.verified(seq+1, begin.Add(10*time.Millisecond))
	f.prefix(seq, begin.Add(100*time.Millisecond))
	f.ordered(seq, size, begin.Add(time.Second))
}
func TestRetainedBaselineClosedIntervals(t *testing.T) {
	for _, mode := range []string{"service", "observe"} {
		t.Run(mode, func(t *testing.T) {
			f := feedbackStream(t, mode).feedback
			t0 := time.Now()
			f.setup = true
			f.arm("baseline", 9, t0, false)
			gen, cut := f.generation, f.scoreFrom
			for i := range 7 {
				feedbackPaidOutput(t, f, int64(i), 100, t0.Add(time.Duration(i)*time.Second))
			}
			e := &f.epoch
			if e.n != 7 || e.known != 7 || e.starts != 14 || e.early != 7 || e.eligible != 7 || e.active != 7*time.Second {
				t.Fatal("first stint", e.n, e.known, e.starts, e.active, e.early, e.eligible)
			}
			f.promote(7, t0.Add(7*time.Second))
			for range 3 {
				f.dispatch(9, 1)
			}
			e.pending.early, e.pending.held, e.pending.diff, e.pending.stale, e.pending.eligible = 2, 2, 2, 2, 2
			f.check(t0.Add(12 * time.Second))
			if !f.paused || f.retainUntil != t0.Add(27*time.Second) || e.pending != (feedbackInterval{}) {
				t.Fatal("open tail retained", e.pending, f.retainUntil)
			}
			for range 4 {
				f.dispatch(9, 1)
			}
			f.hold("quiet", t0.Add(13*time.Second))
			f.evidence(7, t0.Add(15*time.Second), true)
			f.prefix(7, t0.Add(16*time.Second))
			f.dispatch(7, 1)
			if !f.paused || f.generation != gen || e.pending.starts != 0 {
				t.Fatal("demand scored wake starts")
			}
			f.ordered(7, 1<<20, t0.Add(17*time.Second))
			if f.paused || f.generation != gen || f.scoreFrom != cut || e.wakes != 1 || e.n != 7 || e.large != 0 || e.bytes != 700 || e.quiet != 10*time.Second {
				t.Fatal("wake charged or rearmed", f.generation, e.n, e.bytes, e.quiet, e.wakes)
			}
			for i := range 4 {
				feedbackPaidOutput(t, f, int64(8+i), 100, t0.Add(time.Duration(17+i)*time.Second))
			}
			s := e.score()
			if e.n != 11 || e.known != 11 || e.eligible != 11 || e.early != 11 || e.starts != 22 || e.held != 0 || e.active != 11*time.Second || s.c != 2 || s.g != 100 || s.rate != 1 {
				t.Fatal("active intervals", e.n, e.known, e.eligible, e.early, e.starts, e.active, s)
			}
			if f.totalStarts != 30 || f.scoredStarts != 22 {
				t.Fatal("cost reconciliation", f.totalStarts, f.scoredStarts)
			}
			feedbackPaidOutput(t, f, 12, 100, t0.Add(21*time.Second))
			if f.scoredStarts != 24 || f.totalStarts != 32 || f.generation != gen+1 {
				t.Fatal("arm did not qualify", f.scoredStarts, f.totalStarts, f.generation)
			}
			if mode == "service" && (f.horizon != 4 || f.state != "candidate" || f.base.g != 100 || f.base.c != 2) {
				t.Fatal("no real challenger", f.state, f.horizon, f.base)
			}
			if mode == "observe" && (f.horizon != 9 || f.state != "baseline") {
				t.Fatal("observe changed policy")
			}
		})
	}
}
func TestRetentionBoundaries(t *testing.T) {
	for _, cause := range []string{"washout", "long", "absolute", "error", "pressure", "switch", "candidate", "confirm", "dispose"} {
		t.Run(cause, func(t *testing.T) {
			f := feedbackStream(t, "service").feedback
			t0 := time.Now()
			f.setup = true
			f.demand = t0
			f.lastStarted = 9
			began := t0
			if cause == "absolute" {
				began = t0.Add(-80 * time.Second)
			}
			state := "baseline"
			if cause == "candidate" || cause == "confirm" {
				state = cause
			}
			d := 9
			if state == "candidate" {
				d = 4
			}
			f.arm(state, d, began, true)
			gen := f.generation
			f.check(t0.Add(5 * time.Second))
			if state != "baseline" {
				f.evidence(0, t0.Add(7*time.Second), true)
				if f.state != "baseline" || f.horizon != 9 || f.generation == gen || f.scoreFrom != 10 || f.epoch.wakes != 0 {
					t.Fatal("resumed B/A2", f.state, f.horizon, f.generation)
				}
				return
			}
			switch cause {
			case "washout":
				f.evidence(0, t0.Add(7*time.Second), true)
				f.ordered(0, 100, t0.Add(8*time.Second))
				if f.generation != gen || f.scoreFrom != 10 || !f.epoch.interval.IsZero() {
					t.Fatal("new washout or early scoring")
				}
				f.promote(10, t0.Add(9*time.Second))
				if f.epoch.scoring != t0.Add(9*time.Second) || f.epoch.interval != f.epoch.scoring {
					t.Fatal("washout did not finish")
				}
			case "long", "absolute":
				until := t0.Add(20 * time.Second)
				if cause == "absolute" {
					until = t0.Add(10 * time.Second)
				}
				if dt, _ := f.deadline(); dt != until {
					t.Fatal(dt, until)
				}
				f.evidence(0, until.Add(-time.Millisecond), true)
				if f.retainUntil != until || !f.paused {
					t.Fatal("demand extended original bounds")
				}
				f.ordered(0, 100, until)
				if f.generation == gen || f.epoch.wakes != 0 || f.state != "baseline" || f.scoreFrom != 10 {
					t.Fatal("late anchor earned credit")
				}
			case "error", "pressure":
				f.hold(cause, t0.Add(6*time.Second))
				if !f.retainUntil.IsZero() || f.generation == gen || f.state != "cold" || !f.paused || f.horizon != 9 {
					t.Fatal("hazard retained A1", f.state)
				}
			case "switch":
				f.arm("candidate", 4, t0.Add(6*time.Second), true)
				if !f.retainUntil.IsZero() || f.generation == gen {
					t.Fatal("retained across genuine setting switch")
				}
			case "dispose":
				f.list(&rawView{ended: true}, t0.Add(6*time.Second))
				if !f.retainUntil.IsZero() || !f.stopped {
					t.Fatal("terminal view retained baseline")
				}
			}
		})
	}
}
func TestRetainedSizeMix(t *testing.T) {
	f := feedbackStream(t, "service").feedback
	t0 := time.Now()
	f.setup = true
	f.arm("baseline", 9, t0, false)
	for i := range 9 {
		feedbackPaidOutput(t, f, int64(i), 100, t0.Add(time.Duration(i)*time.Second))
	}
	f.promote(9, t0.Add(9*time.Second))
	f.check(t0.Add(14 * time.Second))
	f.ordered(9, 100, t0.Add(15*time.Second))
	gen := f.generation
	for i := range 3 {
		feedbackPaidOutput(t, f, int64(10+i), 128<<10, t0.Add(time.Duration(15+i)*time.Second))
	}
	if f.epoch.n != 12 || f.state != "baseline" || f.generation != gen {
		t.Fatal("trial before four post-wake observations", f.epoch.n, f.state)
	}
	feedbackPaidOutput(t, f, 13, 128<<10, t0.Add(18*time.Second))
	if f.epoch.n != 0 || f.generation != gen+1 || f.state != "baseline" || f.horizon != 9 {
		t.Fatal("mixed A1 used for challenger")
	}
}
func TestSuspendedExpiryWithoutLIST(t *testing.T) {
	f := feedbackStream(t, "service").feedback
	now := time.Now()
	f.setup = true
	f.demand = now.Add(-6 * time.Second)
	f.arm("baseline", 9, now.Add(-90*time.Second+50*time.Millisecond), false)
	f.check(now)
	if f.retainUntil.IsZero() {
		t.Fatal("did not suspend")
	}
	ch := f.wake
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan struct{})
	go func() { defer close(done); f.supervise(ctx) }()
	select {
	case <-ch:
	case <-time.After(time.Second):
		t.Fatal("expiry requires LIST")
	}
	f.mu.Lock()
	cold := f.state == "cold" && f.retainUntil.IsZero()
	f.mu.Unlock()
	if !cold {
		t.Fatal("expired suspended A1 remained live")
	}
	cancel()
	<-done
}
