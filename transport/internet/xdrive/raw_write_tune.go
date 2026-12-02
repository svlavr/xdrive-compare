package xdrive

import (
	"context"
	"os"
	"slices"
	"sync"
	"time"
)

const (
	writeTuneBytes    = 24 << 20
	writeTuneWash     = 4 << 20
	writeTuneDeadline = 36 * time.Second
)

type writeTuneScore struct {
	p90  time.Duration
	rate float64
}

type writeTuneWindow struct {
	start     time.Time
	issued    int
	ages      []time.Duration
	snapshots map[time.Time]struct{}
}

type writeTuner struct {
	mu                       sync.Mutex
	fixed                    int
	phase                    string
	epoch                    int
	target, challenger, wash int
	window                   *writeTuneWindow
	baseline, trial, held    writeTuneScore
}

func optInWriteTuner() *writeTuner {
	switch os.Getenv("XRAY_XDRIVE_ADAPTIVE_WRITE") {
	case "auto":
		return &writeTuner{phase: "baseline", epoch: 1, target: rawMinFile, challenger: 768 << 10}
	case "fixed256":
		return &writeTuner{fixed: 256 << 10}
	case "fixed768":
		return &writeTuner{fixed: 768 << 10}
	default:
		return nil
	}
}

func (t *writeTuner) begin(phase string, size int) {
	t.phase, t.target, t.wash = phase, size, writeTuneWash
	t.epoch++
	t.window = nil
}

func (t *writeTuner) invalidate(ctx context.Context, now time.Time, recovering bool) bool {
	reason := ""
	if recovering && (t.window != nil || t.target != rawMinFile || t.phase != "baseline") {
		reason = "pressure"
	} else if t.window != nil && now.Sub(t.window.start) > writeTuneDeadline {
		reason = "expired"
	}
	if reason == "" {
		return false
	}
	driveEvent(ctx, "", "", "write_adapt_result", " mode=auto phase=", t.phase,
		" epoch=", t.epoch, " target=", t.target, " chosen=", rawMinFile, " reason=", reason)
	t.begin("baseline", rawMinFile)
	return true
}

func (t *writeTuner) limit(ctx context.Context, stock int, unread int64, recovering bool) int {
	if t == nil {
		return stock
	}
	if t.fixed != 0 {
		if recovering || unread < rawReserve {
			return stock
		}
		return t.fixed
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.invalidate(ctx, time.Now(), recovering)
	if recovering || unread < rawReserve {
		return stock
	}
	return t.target
}

func (t *writeTuner) track(ctx context.Context, slot, label string, at time.Time, target, n int, unread int64) *writeTuneWindow {
	if t == nil || t.fixed != 0 || unread < rawReserve || n != target {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if target != t.target || t.wash > 0 {
		if target == t.target {
			t.wash -= n
		}
		return nil
	}
	if t.window == nil {
		t.window = &writeTuneWindow{start: at, snapshots: make(map[time.Time]struct{})}
		driveEvent(ctx, slot, label, "write_adapt_trial", " mode=auto phase=", t.phase,
			" epoch=", t.epoch, " target=", target)
	}
	w := t.window
	if w.issued >= writeTuneBytes {
		return nil
	}
	w.issued += n
	return w
}

func (t *writeTuner) finish(ctx context.Context, slot, label string, w *writeTuneWindow, target int, scheduled, ackAt, now time.Time, recovering bool) {
	if w == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if w != t.window || t.invalidate(ctx, now, recovering) {
		return
	}
	age := now.Sub(scheduled)
	w.ages = append(w.ages, age)
	w.snapshots[ackAt] = struct{}{}
	driveEvent(ctx, slot, label, "write_adapt_sample", " mode=auto phase=", t.phase,
		" epoch=", t.epoch, " target=", target, " bytes=", target, " ack_ms=", age.Milliseconds())
	if len(w.ages)*target < writeTuneBytes {
		return
	}
	slices.Sort(w.ages)
	elapsed := now.Sub(w.start)
	score := writeTuneScore{p90: w.ages[(9*len(w.ages)+9)/10-1], rate: float64(writeTuneBytes) / elapsed.Seconds()}
	phase, epoch, chosen, reason := t.phase, t.epoch, target, "measured"
	if len(w.snapshots) < 8 {
		t.begin("baseline", rawMinFile)
		chosen, reason = rawMinFile, "unexposed"
	} else {
		switch phase {
		case "baseline":
			t.baseline = score
			chosen = t.challenger
			t.begin("candidate", chosen)
		case "candidate":
			t.trial = score
			chosen = rawMinFile
			t.begin("confirm", chosen)
		case "confirm":
			chosen, reason = t.choose(score)
			if reason == "accept" {
				t.held = t.trial
				t.begin("hold", chosen)
			} else if reason != "drift" && t.challenger > rawMinFile {
				t.challenger = 256 << 10
				t.begin("baseline", chosen)
			} else {
				t.held = score
				t.begin("hold", chosen)
			}
		case "hold":
			reason = "steady"
			if score.rate < .80*t.held.rate || score.p90 > t.held.p90+t.held.p90/3 {
				t.challenger = 768 << 10
				chosen, reason = rawMinFile, "regression"
				t.begin("baseline", chosen)
			} else {
				t.begin("hold", chosen)
			}
		}
	}
	driveEvent(ctx, slot, label, "write_adapt_result", " mode=auto phase=", phase,
		" epoch=", epoch, " target=", target, " chosen=", chosen, " reason=", reason,
		" p90_ms=", score.p90.Milliseconds(), " elapsed_ms=", elapsed.Milliseconds(),
		" bytes=", writeTuneBytes, " samples=", len(w.ages), " snapshots=", len(w.snapshots))
}

func (t *writeTuner) choose(confirm writeTuneScore) (int, string) {
	base := t.baseline
	lowRate, highRate := min(base.rate, confirm.rate), max(base.rate, confirm.rate)
	lowDelay, highDelay := min(base.p90, confirm.p90), max(base.p90, confirm.p90)
	if lowRate < .8*highRate || highDelay > lowDelay+lowDelay/4 {
		return rawMinFile, "drift"
	}
	try := t.trial
	if try.rate < .90*highRate || try.p90 > lowDelay+lowDelay/10 {
		return rawMinFile, "regression"
	}
	if try.rate >= 1.10*highRate || try.p90 <= lowDelay-lowDelay/10 || t.challenger > rawMinFile && try.rate >= .98*highRate {
		return t.challenger, "accept"
	}
	return rawMinFile, "no_gain"
}
