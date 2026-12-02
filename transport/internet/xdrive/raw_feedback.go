package xdrive

import (
	"context"
	"math"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const stockHorizon = rawWindowReads - 1

var feedbackSessionID atomic.Uint64

// A lower-generation response is evidence only when the framing and slot agree.
// Negative generations exist only for the initial READ receipt for this slot.
func olderSlotMedia(r *http.Response, seq int64) bool {
	if r.StatusCode != http.StatusOK || r.Header.Get("Content-Range") != "" {
		return false
	}
	if e := r.Header.Get("Content-Encoding"); e != "" && e != "identity" {
		return false
	}
	mime := r.Header.Get("Content-Type")
	rest, ok := strings.CutPrefix(mime, rawMIME)
	if !ok {
		return false
	}
	kind, tail, ok := strings.Cut(rest, "-")
	i := strings.LastIndexByte(tail, '-')
	if !ok || (kind != "read" && kind != "data") || i <= 0 {
		return false
	}
	n, err := strconv.ParseInt(tail[:i], 10, 64)
	if err != nil || n >= seq || n < 0 && (kind != "read" || n != seq%rawSlots-rawSlots) ||
		(n%rawSlots+rawSlots)%rawSlots != seq%rawSlots {
		return false
	}
	size, err := strconv.ParseInt(tail[i+1:], 10, 64)
	return err == nil && size > 0 && size <= rawMaxFile && (kind != "read" || size >= 100 && size <= 1000) && (r.ContentLength < 0 || r.ContentLength == size) &&
		mime == rawMediaType(kind+":"+strconv.FormatInt(n, 10), size)
}

type feedbackPoint struct {
	seq             int64
	listed          bool
	evidence, ready time.Time
}

// Starts and repeat observations become comparable to ordered bytes and time
// only when an ordered generation closes the same observation interval.
type feedbackInterval struct{ starts, eligible, diff, held, early, stale int }
type feedbackEpoch struct {
	interval, gap                                                                     time.Time
	active, quiet                                                                     time.Duration
	pending                                                                           feedbackInterval
	wakes, oldSizeClass, postN, postLarge                                             int
	began, scoring                                                                    time.Time
	n, known, large, eligible, diff, starts, washStarts, held, early, censored, stale int
	bytes                                                                             int64
	waits, headWaits                                                                  [256]time.Duration
	listedKnown, preReady                                                             int
}
type feedbackScore struct {
	l, worst, headL                      time.Duration
	c, g, mix, rate, coverage, listShare float64
}

func (e *feedbackEpoch) commitInterval(now time.Time) {
	e.active += now.Sub(e.interval)
	e.interval = now
	e.starts += e.pending.starts
	e.eligible += e.pending.eligible
	e.diff += e.pending.diff
	e.held += e.pending.held
	e.early += e.pending.early
	e.stale += e.pending.stale
	e.pending = feedbackInterval{}
}
func (e *feedbackEpoch) score() feedbackScore {
	s := feedbackScore{l: -1, worst: -1, headL: -1, c: -1, g: -1}
	if e.known > 0 {
		w := e.waits[:e.known]
		slices.Sort(w)
		s.listShare = float64(e.listedKnown) / float64(e.known)
		s.l, s.worst = w[(9*len(w)+9)/10-1], w[len(w)-1]
	}
	if e.n > 0 {
		h := e.headWaits[:e.n]
		slices.Sort(h)
		s.headL = h[(9*len(h)+9)/10-1]
		s.mix, s.coverage, s.c = float64(e.large)/float64(e.n), float64(e.known)/float64(e.n), float64(e.starts)/float64(e.n)
		if sec := e.active.Seconds(); sec > 0 {
			s.g, s.rate = float64(e.bytes)/sec, float64(e.n)/sec
		}
	}
	return s
}
func feedbackMargin(l time.Duration) time.Duration { return max(120*time.Millisecond, l/5) }
func feedbackContext(s feedbackScore) int {
	switch {
	case s.mix < .2:
		return 0
	case s.mix > .8:
		return 2
	default:
		return 1
	}
}
func feedbackVerdict(a, b, z feedbackScore, mode string) string {
	similar := func(x, y float64) bool { return min(x, y) >= .75*max(x, y) }
	if !similar(a.rate, z.rate) || !similar(a.c, z.c) ||
		math.Abs(a.mix-z.mix) > .20 || math.Abs(a.mix-b.mix) > .20 || math.Abs(z.mix-b.mix) > .20 ||
		math.Abs(a.coverage-z.coverage) > .20 || b.coverage < min(a.coverage, z.coverage) || math.Abs(b.listShare-a.listShare) > .25 || math.Abs(b.listShare-z.listShare) > .25 ||
		min(a.mix, z.mix) >= .5 && !similar(a.g, z.g) ||
		max(a.l, z.l)-min(a.l, z.l) > feedbackMargin(min(a.l, z.l)) {
		return "drift"
	}
	lat := (a.l + z.l) / 2
	if b.l > min(a.l+feedbackMargin(a.l), z.l+feedbackMargin(z.l)) || b.headL > max(a.headL+feedbackMargin(a.headL), z.headL+feedbackMargin(z.headL)) {
		return "service_loss"
	}
	if min(a.mix, b.mix, z.mix) >= .5 && b.g < .90*(a.g+z.g)/2 {
		return "throughput_loss"
	}
	if b.c > 1.10*(a.c+z.c)/2 {
		return "cost_loss"
	}
	if b.l < min(a.l-feedbackMargin(a.l), z.l-feedbackMargin(z.l)) {
		return "service_gain"
	}
	if !similar(a.rate, b.rate) || !similar(b.rate, z.rate) {
		return "drift"
	}
	if mode == "service" && b.l > lat+feedbackMargin(lat)/2 {
		return "no_gain"
	}
	if b.c <= .85*min(a.c, z.c) {
		return "cost_gain"
	}
	return "no_gain"
}

// All experimental state is per receive direction. No lock is held during an
// HTTP call, channel wait, or transfer to the application.
type rawFeedback struct {
	mu                               sync.Mutex
	stream                           *rawStream
	sid                              uint64
	mode, role, state                string
	generation                       uint64
	head, lastStarted, scoreFrom     int64
	promoted, demand                 time.Time
	points                           [rawWindowReads + 1]feedbackPoint
	resumeSettled                    bool
	retainUntil                      time.Time // Frozen when A1 first observes quiet, including its original absolute age.
	totalStarts, scoredStarts        uint64
	setup, paused, pressure, stopped bool
	horizon, incumbent, trial, fixed int
	wake                             chan struct{}
	epoch                            feedbackEpoch
	base, test, settled              feedbackScore
	locked                           [3]uint16
}

func newRawFeedback(s *rawStream) *rawFeedback {
	mode := os.Getenv("XRAY_XDRIVE_FEEDBACK")
	fixed := -1
	switch mode {
	case "observe", "service", "frugal":
	case "fixed0", "fixed2", "fixed4", "fixed6":
		fixed = int(mode[len(mode)-1] - '0')
	default:
		return nil
	}
	role := "client"
	if s.local == serverBank {
		role = "server"
	}
	return &rawFeedback{stream: s, sid: feedbackSessionID.Add(1), mode: mode, role: role, state: "cold",
		lastStarted: -1, horizon: stockHorizon, incumbent: stockHorizon, trial: 4, fixed: fixed, wake: make(chan struct{})}
}
func (f *rawFeedback) point(seq int64) *feedbackPoint {
	p := &f.points[seq%int64(len(f.points))]
	if p.seq != seq {
		*p = feedbackPoint{seq: seq}
	}
	return p
}
func (f *rawFeedback) broadcast() { close(f.wake); f.wake = make(chan struct{}) }
func (f *rawFeedback) emit(stage, reason string, now time.Time) {
	e := &f.epoch
	s := e.score()
	ms := func(d time.Duration) int64 {
		if d < 0 {
			return -1
		}
		return d.Milliseconds()
	}
	elapsed, wash := time.Duration(0), time.Duration(0)
	if !e.began.IsZero() {
		if e.scoring.IsZero() {
			wash = now.Sub(e.began)
		} else {
			elapsed = e.active
			wash = e.scoring.Sub(e.began)
		}
	}
	wall, quiet := time.Duration(0), e.quiet
	if !e.began.IsZero() {
		wall = now.Sub(e.began)
	}
	if !e.gap.IsZero() {
		quiet += now.Sub(e.gap)
	}
	retained := 0
	if !f.retainUntil.IsZero() {
		retained = 1
	}
	c := int64(-1)
	if s.c >= 0 {
		c = int64(math.Round(s.c * 1000))
	}
	driveEvent(f.stream.ctx, "-", "-", "feedback_"+stage, " role=", f.role, " mode=", f.mode, " sid=", f.sid,
		" generation=", f.generation, " state=", f.state, " reason=", reason, " old=", f.incumbent, " trial=", f.trial, " chosen=", f.horizon,
		" n=", e.n, " known=", e.known, " eligible=", e.eligible, " starts=", e.starts, " held=", e.held, " bytes=", e.bytes,
		" elapsed_ms=", ms(elapsed), " l_ms=", ms(s.l), " c_milli=", c, " g_bps=", int64(s.g), " wash_starts=", e.washStarts,
		" wash_ms=", ms(wash), " max_ms=", ms(s.worst), " diff=", e.diff, " early=", e.early, " censored=", e.censored, " stale=", e.stale, " head_l_ms=", ms(s.headL), " listed_known=", e.listedKnown, " pre_ready=", e.preReady,
		" wall_ms=", ms(wall), " quiet_ms=", ms(quiet), " retained=", retained, " wakes=", e.wakes,
		" pending_starts=", e.pending.starts, " session_starts=", f.totalStarts, " session_scored_starts=", f.scoredStarts,
		" session_excluded_starts=", f.totalStarts-f.scoredStarts-uint64(e.pending.starts))
}
func (f *rawFeedback) arm(state string, d int, now time.Time, wash bool) {
	f.retainUntil = time.Time{}
	f.state, f.horizon = state, d
	f.generation++
	f.epoch = feedbackEpoch{began: now}
	f.scoreFrom = f.head
	if wash {
		f.scoreFrom = max(f.scoreFrom, f.lastStarted+1)
	} else {
		f.epoch.scoring, f.epoch.interval = now, now
	}
	f.broadcast()
}
func (f *rawFeedback) resume(now time.Time) {
	f.paused = false
	if f.epoch.washStarts > 0 {
		f.emit("hold", "observation", now)
	}
	if f.resumeSettled {
		f.resumeSettled = false
		f.arm("settled", f.incumbent, now, true)
		return
	}
	if f.fixed >= 0 {
		f.arm("settled", f.fixed, now, true)
		f.emit("trial", "fixed", now)
		return
	}
	f.arm("baseline", f.incumbent, now, true)
	f.emit("trial", "renewed", now)
}
func (f *rawFeedback) demandAt(now time.Time) {
	if now.After(f.demand) {
		f.demand = now
	}
	if f.setup && f.retainUntil.IsZero() && f.paused && !f.pressure && !f.stopped {
		f.resume(now)
	}
}
func (f *rawFeedback) evidence(seq int64, now time.Time, listed bool) {
	p := f.point(seq)
	if p.evidence.IsZero() {
		f.check(now)
		p.evidence, p.listed = now, listed
		f.demandAt(now)
	}
}
func (f *rawFeedback) prefix(seq int64, now time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.check(now)
	f.point(seq).ready = now
	f.demandAt(now)
}
func (f *rawFeedback) verified(seq int64, now time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if seq > f.head {
		if !f.epoch.interval.IsZero() {
			f.epoch.pending.early++
		}
		for n := f.head; n < seq; n++ {
			f.evidence(n, now, false)
		}
		f.broadcast()
	}
}
func (f *rawFeedback) promote(seq int64, now time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.head, f.promoted = seq, now
	// Read the current exact LIST for every head movement; a previous ring
	// occupant's listing cannot authorize this generation.
	f.refreshList(f.stream.view.Load(), now)
	if f.setup && !f.pressure && !f.paused && f.epoch.scoring.IsZero() && seq >= f.scoreFrom {
		f.epoch.scoring, f.epoch.interval = now, now
	}
	f.broadcast()
}

// The native reader can start head+10 before receipts.Go returns and the
// next head is promoted. Keep both generations represented until promotion.
func (f *rawFeedback) started(seq int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastStarted = seq
	v := f.stream.view.Load()
	slot := f.stream.slot(f.stream.local.peer(), seq)
	if file := v.files[slot.key]; file != nil && file.ID != "" && file.ID == slot.known() && file.Description == dataTag(seq) {
		f.evidence(seq, time.Now(), true)
	}
}
func (f *rawFeedback) refreshList(v *rawView, now time.Time) {
	for n := f.head; n <= f.lastStarted; n++ {
		slot := f.stream.slot(f.stream.local.peer(), n)
		file := v.files[slot.key]
		ok := file != nil && file.ID != "" && file.ID == slot.known() && file.Description == dataTag(n)
		if ok {
			f.evidence(n, now, true)
		}
	}
}
func (f *rawFeedback) interrupt(reason string, now time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.hold(reason, now)
}
func (f *rawFeedback) hold(reason string, now time.Time) {
	if f.stopped || !f.setup || f.paused && reason == "quiet" {
		return
	}
	e := &f.epoch
	if reason == "quiet" && !f.paused && f.state == "baseline" && f.horizon == f.incumbent && !f.demand.IsZero() {
		until := f.demand.Add(20 * time.Second)
		if end := e.began.Add(90 * time.Second); end.Before(until) {
			until = end
		}
		if now.Before(until) && e.n <= len(e.waits)-4 {
			f.paused, f.retainUntil = true, until
			if e.oldSizeClass == 0 && e.n >= 4 {
				e.oldSizeClass = feedbackSizeClass(e.n, e.large)
			}
			e.gap = e.interval
			if e.gap.IsZero() {
				e.gap = now
			}
			e.interval = time.Time{}
			e.pending = feedbackInterval{}
			f.emit("hold", reason, now)
			f.broadcast()
			return
		}
	}
	wasSettled := f.state == "settled" && f.fixed < 0
	if reason == "pressure" {
		if f.pressure {
			return
		}
		f.pressure = true
		f.incumbent, f.trial = stockHorizon, 4
	} else if f.paused && f.retainUntil.IsZero() && (reason != "error" || f.incumbent == stockHorizon) {
		return
	}
	if reason == "error" {
		f.incumbent, f.trial = stockHorizon, 4
	}
	f.resumeSettled = wasSettled && (reason == "quiet" || reason == "timeout")
	if f.state == "candidate" && (reason == "censored" || reason == "timeout") {
		f.locked[feedbackContext(f.base)] |= 1 << f.trial
	}
	f.horizon = f.incumbent
	if f.fixed >= 0 && reason != "pressure" && reason != "error" {
		f.horizon = f.fixed
	}
	e.interval = time.Time{}
	e.pending = feedbackInterval{}
	f.retainUntil = time.Time{}
	f.emit("hold", reason, now)
	f.arm("cold", f.horizon, now, true)
	f.paused = true
}
func (f *rawFeedback) list(v *rawView, now time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if v.gone || v.ended {
		f.retainUntil = time.Time{}
		f.epoch.interval = time.Time{}
		f.epoch.pending = feedbackInterval{}
		f.stopped = true
		f.broadcast()
		return
	}
	if !f.setup {
		a := v.files[f.stream.slot(clientBank, 0).key]
		if a != nil && a.ID != "" && a.ID == f.stream.anchor() && a.Properties["xdriveBank"] == rawProtocol && a.Properties[rawSetupDone] == "1" {
			f.setup, f.paused = true, true
		}
	}
	if f.stream.store.recovery.Load() != nil {
		f.hold("pressure", now)
	} else if f.pressure {
		f.pressure = false
	}
	f.refreshList(v, now)
	f.check(now)
	f.broadcast()
}

// A blocked native LIST cannot postpone rollback. One cancellable local timer
// per enabled receiver also expires an unqualified arm while Drive is silent.
func (f *rawFeedback) supervise(ctx context.Context) {
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	for {
		f.mu.Lock()
		now := time.Now()
		f.check(now)
		deadline, _ := f.deadline()
		wake := f.wake
		stopped := f.stopped
		f.mu.Unlock()
		if stopped {
			return
		}
		var tick <-chan time.Time
		if !deadline.IsZero() {
			timer.Reset(time.Until(deadline))
			tick = timer.C
		} else {
			timer.Stop()
		}
		select {
		case <-ctx.Done():
			return
		case <-wake:
		case <-tick:
		}
	}
}
func (f *rawFeedback) deadline() (time.Time, string) {
	if !f.stopped && !f.retainUntil.IsZero() {
		return f.retainUntil, "retention_expired"
	}
	if !f.setup || f.paused || f.stopped {
		return time.Time{}, ""
	}
	until, reason := f.epoch.began.Add(90*time.Second), "timeout"
	p := f.point(f.head)
	if !f.demand.IsZero() && p.ready.IsZero() && p.evidence.IsZero() {
		if t := f.demand.Add(5 * time.Second); t.Before(until) {
			until, reason = t, "quiet"
		}
	}
	if f.fixed < 0 && f.mode != "observe" && (f.state == "candidate" || f.state == "settled") && p.ready.IsZero() && !p.evidence.IsZero() {
		t := p.evidence
		if f.promoted.After(t) {
			t = f.promoted
		}
		ref := f.base.l
		if f.state == "settled" {
			ref = f.settled.l
		}
		if t = t.Add(max(2*time.Second, 3*ref)); t.Before(until) {
			until, reason = t, "censored"
		}
	}
	return until, reason
}
func (f *rawFeedback) check(now time.Time) {
	t, reason := f.deadline()
	if t.IsZero() || now.Before(t) {
		return
	}
	if reason == "censored" {
		f.epoch.censored++
		if f.state == "settled" {
			f.locked[feedbackContext(f.settled)] |= 1 << f.incumbent
			f.incumbent, f.trial = stockHorizon, 4
		}
	}
	f.hold(reason, now)
}
func (f *rawFeedback) stop() {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.epoch.began.IsZero() {
		f.epoch.pending = feedbackInterval{}
		f.epoch.interval = time.Time{}
		f.retainUntil = time.Time{}
		f.emit("hold", "close", time.Now())
	}
	f.stopped = true
	f.broadcast()
}
func (f *rawFeedback) dispatch(seq int64, attempt int) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.stream.store.recovery.Load() != nil {
		f.hold("pressure", time.Now())
	}
	if attempt > 1 {
		f.hold("error", time.Now())
	}
	f.totalStarts++
	if !f.epoch.interval.IsZero() {
		f.epoch.pending.starts++
	} else if !f.paused && f.epoch.scoring.IsZero() {
		f.epoch.washStarts++
	}
	file := f.stream.view.Load().files[f.stream.slot(f.stream.local.peer(), seq).key]
	return seq > f.head && attempt == 1 && !f.pressure && (file == nil || file.Description != dataTag(seq))
}

// No lock overlaps the native storage mutex. Register before examining the
// decision so a new cooldown between the two snapshots cannot be missed.
func (s *driveStorage) feedbackRecovery() (<-chan struct{}, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.recovery.Load() != nil {
		return nil, true
	}
	if s.feedbackPressure == nil {
		s.feedbackPressure = make(chan struct{})
	}
	return s.feedbackPressure, false
}
func (f *rawFeedback) repeat(ctx context.Context, job *rawWindowJob) error {
	first := true
	for {
		recovery, active := f.stream.store.feedbackRecovery()
		f.mu.Lock()
		now := time.Now()
		if active {
			f.hold("pressure", now)
		}
		rank := int(job.seq - f.head)
		v := f.stream.view.Load()
		file := v.files[job.key]
		listed := file != nil && file.Description == dataTag(job.seq)
		can := f.setup && !f.pressure && !f.stopped && !active && rank > 0 && !listed && !v.ended && !v.gone
		park := can && f.horizon != stockHorizon && rank > f.horizon
		if first && can && !f.epoch.interval.IsZero() {
			f.epoch.pending.stale++
			f.epoch.pending.eligible++
			if (f.incumbent == stockHorizon || rank <= f.incumbent) != (f.trial == stockHorizon || rank <= f.trial) {
				f.epoch.pending.diff++
			}
			if park {
				f.epoch.pending.held++
			}
		}
		ch := f.wake
		f.mu.Unlock()
		if !park {
			return ctx.Err()
		}
		first = false
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-job.head:
			return ctx.Err()
		case <-ch:
		case <-recovery:
		}
	}
}
func (f *rawFeedback) ordered(seq int64, size int, now time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.check(now)
	f.demandAt(now)
	if f.stream.store.recovery.Load() != nil {
		f.hold("pressure", now)
	}
	e := &f.epoch
	if !f.retainUntil.IsZero() && !f.stopped {
		// The first ordered output proves that service resumed. Its latency,
		// bytes, starts and preceding quiet all belong outside the score.
		e.quiet += now.Sub(e.gap)
		e.gap = time.Time{}
		f.paused, f.retainUntil = false, time.Time{}
		e.wakes++
		if seq >= f.scoreFrom {
			if e.scoring.IsZero() {
				e.scoring = now
			}
			e.interval = now
		}
		f.emit("trial", "continued", now)
		f.broadcast()
		return
	}
	if f.paused || f.stopped || e.interval.IsZero() || seq < f.scoreFrom {
		return
	}
	f.scoredStarts += uint64(e.pending.starts)
	e.commitInterval(now)
	p := f.point(seq)
	e.headWaits[e.n] = max(0, p.ready.Sub(f.promoted))
	e.n++
	e.bytes += int64(size)
	if size >= 64<<10 {
		e.large++
	}
	if !p.ready.IsZero() && (!p.ready.After(f.promoted) || !p.evidence.IsZero() && !p.evidence.After(p.ready)) {
		t := f.promoted
		if p.evidence.After(t) {
			t = p.evidence
		}
		e.waits[e.known] = max(0, p.ready.Sub(t))
		if !p.ready.After(f.promoted) {
			e.preReady++
		} else if p.listed {
			e.listedKnown++
		}
		e.known++
	}
	if e.oldSizeClass != 0 {
		e.postN++
		if size >= 64<<10 {
			e.postLarge++
		}
		if e.postN >= 4 {
			if cls := feedbackSizeClass(e.postN, e.postLarge); cls == -e.oldSizeClass {
				f.emit("hold", "changed_mix", now)
				f.arm("baseline", f.incumbent, now, false)
				return
			}
			e.oldSizeClass, e.postN, e.postLarge = 0, 0, 0
		}
	}
	if e.oldSizeClass == 0 && e.n >= 12 && e.known >= 8 && e.eligible >= 8 && (f.state != "candidate" || e.diff > 0 && e.held > 0) {
		f.finish(now)
	} else if e.n == len(e.waits) {
		f.hold("timeout", now)
	}
}
func feedbackSizeClass(n, large int) int {
	if large*5 >= 4*n {
		return 1
	}
	if (n-large)*5 >= 4*n {
		return -1
	}
	return 0
}
func nextHorizon(d int) int {
	switch d {
	case 9:
		return 4
	case 6:
		return 4
	case 4:
		return 2
	case 2:
		return 0
	}
	return -1
}
func (f *rawFeedback) finish(now time.Time) {
	s := f.epoch.score()
	f.emit("epoch", "measured", now)
	if f.mode == "observe" || f.fixed >= 0 {
		f.arm(f.state, f.horizon, now, false)
		return
	}
	switch f.state {
	case "settled":
		if math.Abs(f.settled.mix-s.mix) > .20 || s.l > f.settled.l+feedbackMargin(f.settled.l) {
			f.incumbent, f.trial = stockHorizon, 4
			f.arm("baseline", stockHorizon, now, true)
			f.emit("trial", "changed_mix", now)
		} else {
			f.arm("settled", f.incumbent, now, false)
		}
	case "baseline":
		f.base = s
		context := feedbackContext(s)
		if f.trial < 0 || f.locked[context]&(1<<f.trial) != 0 {
			if f.incumbent == 9 && f.trial == 4 && f.locked[context]&(1<<6) == 0 {
				f.trial = 6
			} else {
				f.settled = s
				f.arm("settled", f.incumbent, now, false)
				return
			}
		}
		f.arm("candidate", f.trial, now, true)
		f.emit("trial", "explore", now)
	case "candidate":
		f.test = s
		f.arm("confirm", f.incumbent, now, true)
		f.emit("trial", "bookend", now)
	case "confirm":
		reason := feedbackVerdict(f.base, f.test, s, f.mode)
		old := f.incumbent
		won := reason == "cost_gain" || reason == "service_gain"
		if won {
			f.horizon = f.trial
		}
		// The third control was emitted above. This result carries the applied D.
		f.emit("result", reason, now)
		if won {
			f.incumbent = f.trial
			f.trial = nextHorizon(f.incumbent)
			f.settled = f.test
		} else {
			f.settled = s
			if reason != "drift" {
				f.locked[feedbackContext(s)] |= 1 << f.trial
			}
			if old == 9 && f.trial == 4 && (reason == "service_loss" || reason == "throughput_loss") {
				f.trial = 6
			} else {
				f.trial = -1
			}
		}
		if f.trial < 0 {
			f.trial = f.incumbent
			f.arm("settled", f.incumbent, now, true)
		} else {
			f.arm("baseline", f.incumbent, now, true)
		}
	}
}
