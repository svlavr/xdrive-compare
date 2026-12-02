package xdrive

import (
	"context"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/xtls/xray-core/common/errors"
)

type bulkPlan struct {
	pct            int
	generation     uint64
	native, target int
}
type bulkAssignment struct {
	bulkPlan
	seq  int64
	size int
}
type nativeBand struct{ low, high int }

func (b nativeBand) include(n int) nativeBand {
	if b.low == 0 || n < b.low {
		b.low = n
	}
	b.high = max(b.high, n)
	return b
}
func (b nativeBand) merge(other nativeBand) nativeBand {
	if other.low > 0 {
		return b.include(other.low).include(other.high)
	}
	return b
}
func (b nativeBand) stable() bool { return b.low > 0 && int64(b.high)*100 <= int64(b.low)*115 }

type bulkSample struct {
	band            nativeBand
	frames, credits int
	bytes, native   int64
	elapsed, worst  time.Duration
}

func (s bulkSample) speed() int64 {
	if s.elapsed <= 0 {
		return 0
	}
	return int64(float64(s.bytes) / s.elapsed.Seconds())
}

// Pure media frames above 1 MiB have the same native wire representation.
// Following its native rate estimator keeps the candidate inside both the
// existing byte window and this representation on every assignment.
func bulkTarget(native, percent int) int {
	if percent == 100 || native <= slotProgressiveMax {
		return native
	}
	n := native * percent / 100
	if n <= slotProgressiveMax {
		return native
	}
	return n
}

var bulkWriterID atomic.Uint64

// Owned entirely by slotWriter.run, including its synchronous credit reads.
type bulkSizer struct {
	busyGap                                           bool
	busyGaps                                          int64
	anchor, rejected                                  nativeBand
	rejectedPct, bandResets, observedNative, buffered int
	outstanding                                       int64
	unavailableBatches                                int
	fallbackCredits, fallbackFrames                   int64
	ctx                                               context.Context
	lastSize                                          int
	sid, generation                                   uint64
	role, state                                       string
	chosen, incumbent, trial                          int
	records                                           []bulkAssignment
	sample, base, test                                bulkSample
	lastCredit, lastOffer, began                      time.Time
	lastPlan                                          bulkPlan
	mediaFrames, fullMedia, eligibleMedia, advances   int64
}

func newBulkSizer(dir slotDirection) *bulkSizer {
	if os.Getenv("XRAY_XDRIVE_ADAPTIVE_WRITE") != "auto" {
		return nil
	}
	role := "client"
	if strings.HasSuffix(dir.table.name, "/"+downlinkDir) {
		role = "server"
	}
	return &bulkSizer{ctx: dir.ctx, sid: bulkWriterID.Add(1), generation: 1, role: role, state: "base", chosen: 100, incumbent: 100, trial: 75,
		records: make([]bulkAssignment, len(dir.table.Slots))}
}
func (a *bulkSizer) emit(stage, reason string, now time.Time) {
	s := a.sample
	errors.LogDebug(a.ctx, "xdrive timing stage=write_adapt_", stage, " at=", now.UTC().Format(time.RFC3339Nano),
		" role=", a.role, " sid=", a.sid, " generation=", a.generation, " state=", a.state, " reason=", reason,
		" old_pct=", a.incumbent, " trial_pct=", a.trial, " chosen_pct=", a.chosen, " native_bytes=", a.lastPlan.native,
		" target_bytes=", a.lastPlan.target, " frames=", s.frames, " credits=", s.credits, " bytes=", s.bytes, " elapsed_ms=", s.elapsed.Milliseconds(),
		" bps=", s.speed(), " max_gap_ms=", s.worst.Milliseconds(), " media_frames=", a.mediaFrames, " full_media=", a.fullMedia,
		" eligible_media=", a.eligibleMedia, " credit_advances=", a.advances, " applied_pct=", a.lastPlan.pct, " frame_bytes=", a.lastSize, " assignment_generation=", a.lastPlan.generation, " fallback_credits=", a.fallbackCredits, " fallback_frames=", a.fallbackFrames,
		" band_min=", a.anchor.low, " band_max=", a.anchor.high, " cohort_min=", s.band.low, " cohort_max=", s.band.high,
		" observed_native=", a.observedNative, " outstanding_bytes=", a.outstanding, " buffered_bytes=", a.buffered, " band_resets=", a.bandResets, " busy_gaps=", a.busyGaps)
}
func (w *slotWriter) bulkPlan(now time.Time, buffered int) bulkPlan {
	p := bulkPlan{native: w.frame, target: w.frame, pct: 100}
	if a := w.bulk; a != nil {
		if w.store.cooling() {
			a.interrupt("pressure", now)
		} else {
			a.activity(now, w.mediaSent-w.mediaAcked, buffered)
			a.checkBand(w.frame, now)
		}
		pct := a.chosen
		if a.state == "trial" && bulkTarget(w.frame, a.trial) >= bulkTarget(w.frame, a.incumbent) {
			pct = a.incumbent // The smaller arm cannot be represented for this native frame.
		}
		p.target, p.generation = bulkTarget(w.frame, pct), a.generation
		if p.target != p.native {
			p.pct = pct
		}
	}
	return p
}
func (a *bulkSizer) assigned(seq int64, size int, p bulkPlan, now time.Time) {
	a.records[seq%int64(len(a.records))] = bulkAssignment{bulkPlan: p, seq: seq, size: size}
	if size <= slotInlineLimit {
		return
	}
	a.mediaFrames++
	a.lastOffer = now // All ordinary media is evidence of activity, including partial frames.
	if size == p.target {
		a.fullMedia++
	}
	if p.generation != a.generation {
		return
	}
	first := a.lastPlan.generation != p.generation
	a.lastPlan, a.lastSize = p, size
	if first {
		a.emit("trial", "start", now)
	}
	if size == p.target && a.onlyIncumbent(p) {
		a.lastOffer = now
		return
	}
	if size != p.target || !a.comparable(p) {
		return
	}
	a.eligibleMedia++
	a.lastOffer = now
	if a.began.IsZero() {
		a.began = now
	}
}

// Full ordinary-media traffic can continue at an already measured 75% even
// when the native estimate makes its next, 50% trial unrepresentable.
func (a *bulkSizer) onlyIncumbent(p bulkPlan) bool {
	return a.incumbent == 75 && a.trial == 50 && p.pct == a.incumbent && p.target > slotProgressiveMax &&
		p.target == bulkTarget(p.native, a.incumbent) && p.target < p.native && bulkTarget(p.native, a.trial) >= p.target
}
func (a *bulkSizer) comparable(p bulkPlan) bool {
	if p.native <= slotProgressiveMax || p.pct != a.chosen || p.target != bulkTarget(p.native, a.chosen) {
		return false
	}
	return a.state == "settled" || bulkTarget(p.native, a.trial) < bulkTarget(p.native, a.incumbent)
}
func (a *bulkSizer) enter(state string, pct int, now time.Time) {
	a.unavailableBatches = 0
	a.state, a.chosen = state, pct
	a.generation++
	a.began = now
	a.lastCredit = time.Time{}
	a.sample = bulkSample{}
}

// All authority over native frame size remains in setRate. Abort a bracket
// before gathering at a newly observed rate outside the shared 15% envelope.
func (a *bulkSizer) checkBand(n int, now time.Time) {
	a.observedNative = n
	if a.anchor.low == 0 || (a.state != "trial" && a.state != "confirm") {
		return
	}
	b := a.anchor.include(n)
	if !b.stable() {
		a.bandChanged(now)
		return
	}
	a.anchor = b
}
func (a *bulkSizer) bandChanged(now time.Time) {
	a.bandResets++
	a.chosen = a.incumbent
	a.emit("result", "band_change", now)
	a.anchor = nativeBand{}
	a.enter("base", a.incumbent, now)
}
func (a *bulkSizer) interrupt(reason string, now time.Time) {
	if a.began.IsZero() {
		return
	}
	a.chosen = 100
	a.emit("result", reason, now)
	a.incumbent, a.trial = 100, 75
	a.anchor, a.rejected = nativeBand{}, nativeBand{}
	a.rejectedPct = 0
	a.enter("base", 100, now)
	a.began, a.lastOffer = time.Time{}, time.Time{}
}
func (a *bulkSizer) activity(now time.Time, outstanding int64, buffered int) {
	a.outstanding, a.buffered = outstanding, buffered
	busy := outstanding > 0 || buffered > slotInlineLimit
	gap := busy && !a.lastOffer.IsZero() && now.Sub(a.lastOffer) >= 10*time.Second
	if gap && !a.busyGap {
		a.busyGaps++
	}
	a.busyGap = gap
	if !busy && !a.lastOffer.IsZero() && now.Sub(a.lastOffer) >= 10*time.Second {
		a.interrupt("quiet", now)
	} else if a.state != "settled" && !a.began.IsZero() && now.Sub(a.began) >= 45*time.Second {
		reason := "unexposed"
		if busy {
			reason = "blocked"
		}
		a.interrupt(reason, now)
	}
}
func (a *bulkSizer) credit(old, seq int64, now time.Time) {
	a.advances++
	depth := int64(len(a.records))
	if seq <= old || seq-old > depth {
		return
	}
	var frames, unavailable int
	var bytes, native int64
	var band nativeBand
	for n := old + 1; n <= seq; n++ {
		r := a.records[n%depth]
		if r.seq != n || r.generation != a.generation {
			a.unavailableBatches = 0
			a.lastCredit = time.Time{}
			return
		}
		if r.size <= slotInlineLimit {
			continue
		} // Keep elapsed foreground time in the interval.
		if r.size == r.target && a.onlyIncumbent(r.bulkPlan) {
			unavailable++
			continue
		}
		if r.size != r.target || !a.comparable(r.bulkPlan) {
			a.unavailableBatches = 0
			a.sample = bulkSample{}
			a.lastCredit = time.Time{}
			return
		}
		frames++
		band = band.include(r.native)
		bytes += int64(r.size)
		native += int64(r.native)
	}
	if unavailable > 0 {
		a.sample = bulkSample{}
		a.lastCredit = time.Time{}
		a.lastOffer = now
		if frames > 0 {
			a.unavailableBatches = 0
			return
		}
		a.fallbackCredits++
		a.fallbackFrames += int64(unavailable)
		a.unavailableBatches = min(2, a.unavailableBatches+1)
		if a.unavailableBatches == 2 && a.state != "settled" {
			a.chosen = a.incumbent
			a.emit("result", "unavailable", now)
			a.enter("settled", a.incumbent, now)
		}
		return
	}
	if frames == 0 {
		return
	}
	a.unavailableBatches = 0
	a.lastOffer = now
	if a.state == "trial" || a.state == "confirm" {
		if a.anchor.low != 0 && !a.anchor.merge(band).stable() {
			a.bandChanged(now)
			return
		}
		a.anchor = a.anchor.merge(band)
	}
	combined := a.sample.band.merge(band)
	if !combined.stable() {
		// A jump inside a cumulative credit cannot be separated in time. A
		// stable new batch can establish the subsequent interval's clock.
		a.bandResets++
		a.sample = bulkSample{}
		a.lastCredit = time.Time{}
		if !band.stable() {
			return
		}
		combined = band
	}
	a.sample.band = combined
	prev := a.lastCredit
	a.lastCredit = now
	if prev.IsZero() {
		return
	} // The first complete same-arm credit establishes the clock boundary.
	gap := now.Sub(prev)
	if gap <= 0 {
		return
	}
	s := &a.sample
	s.frames += frames
	s.bytes += bytes
	s.native += native
	s.credits++
	s.elapsed += gap
	s.worst = max(s.worst, gap)
	if a.state == "settled" && s.frames < 48 {
		return
	}
	minFrames := 4
	if a.state == "base" {
		minFrames = 8
	}
	if s.frames < minFrames || s.credits < 3 {
		return
	}
	a.emit("sample", "credit", now)
	switch a.state {
	case "base":
		a.base = *s
		a.anchor = s.band
		a.enter("trial", a.trial, now)
		a.emit("trial", "explore", now)
	case "trial":
		a.test = *s
		a.enter("confirm", a.incumbent, now)
		a.emit("trial", "bookend", now)
	case "confirm":
		reason := bulkVerdict(a.base, a.test, *s)
		old := a.incumbent
		if reason == "gain" {
			a.chosen = a.trial
		}
		a.emit("result", reason, now)
		a.incumbent = a.chosen
		if reason == "loss" {
			a.rejected, a.rejectedPct = a.anchor, a.trial
		} else {
			a.rejected = nativeBand{}
			a.rejectedPct = 0
		}
		a.anchor = nativeBand{}
		if old == 100 && a.incumbent == 75 {
			a.trial = 50
			a.enter("base", 75, now)
		} else {
			a.enter("settled", a.incumbent, now)
		}
	case "settled":
		if a.rejectedPct == a.trial && a.rejected.low > 0 && a.rejected.merge(s.band).stable() {
			a.emit("result", "same_band", now)
			a.sample = bulkSample{}
			return
		}
		a.rejected = nativeBand{}
		a.rejectedPct = 0
		a.emit("trial", "recheck", now)
		a.incumbent, a.trial = 100, 75
		a.enter("base", 100, now)
	}
}
func bulkVerdict(a, b, z bulkSample) string {
	similar := func(x, y int64) bool { return min(x, y)*4 >= max(x, y)*3 }
	if a.frames == 0 || b.frames == 0 || z.frames == 0 || !similar(a.speed(), z.speed()) ||
		!similar(a.native/int64(a.frames), b.native/int64(b.frames)) || !similar(z.native/int64(z.frames), b.native/int64(b.frames)) {
		return "drift"
	}
	if b.speed()*10 >= 11*max(a.speed(), z.speed()) && b.worst <= max(a.worst, z.worst)*5/4+250*time.Millisecond {
		return "gain"
	}
	return "loss"
}
