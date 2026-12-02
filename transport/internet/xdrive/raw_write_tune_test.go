package xdrive

import (
	"context"
	"testing"
	"time"
)

func scoreWriteTuneBlock(t *testing.T, tuner *writeTuner, start time.Time, gap, delay time.Duration, distinct bool) {
	t.Helper()
	ctx := context.Background()
	size, wash := tuner.target, tuner.wash
	for n := 0; n < wash; n += size {
		if tuner.track(ctx, "slot", "data:0", start, size, size, rawReserve) != nil {
			t.Fatal("publication during washout counted")
		}
	}
	var window *writeTuneWindow
	for i := 0; i < writeTuneBytes/size; i++ {
		at := start.Add(time.Duration(i) * gap)
		candidate := tuner.track(ctx, "slot", "data:0", at, size, size, rawReserve)
		if candidate == nil || window != nil && candidate != window {
			t.Fatalf("frame %d lost its measured window", i)
		}
		window = candidate
	}
	for i := 0; i < writeTuneBytes/size; i++ {
		at := start.Add(time.Duration(i) * gap)
		ack := at.Add(delay)
		if !distinct {
			ack = start.Add(delay)
		}
		tuner.finish(ctx, "slot", "data:0", window, size, at, ack, at.Add(delay), false)
	}
}

func TestWriteTuneAdoptsAndKeepsOrderedCreditGuards(t *testing.T) {
	ctx := context.Background()
	t.Setenv("XRAY_XDRIVE_ADAPTIVE_WRITE", "auto")
	tuner := optInWriteTuner()
	start := time.Now()
	if got := tuner.limit(ctx, 2<<20, 1, false); got != 2<<20 {
		t.Fatalf("native sparse path cap became %d", got)
	}
	scoreWriteTuneBlock(t, tuner, start, 100*time.Millisecond, 5*time.Second, true)
	if tuner.target != 768<<10 || tuner.phase != "candidate" {
		t.Fatal("completed stock evidence did not start a real challenger")
	}
	scoreWriteTuneBlock(t, tuner, start.Add(time.Minute), 100*time.Millisecond, 5*time.Second, true)
	if tuner.target != rawMinFile || tuner.phase != "confirm" {
		t.Fatal("challenger must return to the baseline before selection")
	}
	scoreWriteTuneBlock(t, tuner, start.Add(2*time.Minute), 100*time.Millisecond, 5*time.Second, true)
	if tuner.target != 768<<10 || tuner.phase != "hold" {
		t.Fatal("same-latency, higher acknowledged-byte rate did not qualify")
	}
	if got := tuner.limit(ctx, rawMinFile, rawReserve, true); got != rawMinFile || tuner.phase != "baseline" {
		t.Fatal("quota pressure did not immediately restore native sizing")
	}
}

func TestWriteTuneRejectsCompressedReceiptEvidenceAndDrift(t *testing.T) {
	t.Setenv("XRAY_XDRIVE_ADAPTIVE_WRITE", "auto")
	tuner := optInWriteTuner()
	start := time.Now()
	scoreWriteTuneBlock(t, tuner, start, 100*time.Millisecond, 5*time.Second, false)
	if tuner.target != rawMinFile || tuner.phase != "baseline" {
		t.Fatal("one ACK observation started a challenger")
	}
	scoreWriteTuneBlock(t, tuner, start.Add(time.Minute), 100*time.Millisecond, 5*time.Second, true)
	scoreWriteTuneBlock(t, tuner, start.Add(2*time.Minute), 100*time.Millisecond, 5*time.Second, true)
	scoreWriteTuneBlock(t, tuner, start.Add(3*time.Minute), 100*time.Millisecond, 8*time.Second, true)
	if tuner.target != rawMinFile || tuner.phase != "hold" {
		t.Fatal("changed incumbent evidence qualified an unmatched challenger")
	}
}

func TestWriteTuneStockAndFixedMode(t *testing.T) {
	ctx := context.Background()
	t.Setenv("XRAY_XDRIVE_ADAPTIVE_WRITE", "stock")
	if optInWriteTuner() != nil {
		t.Fatal("stock enabled the tuner")
	}
	t.Setenv("XRAY_XDRIVE_ADAPTIVE_WRITE", "fixed256")
	tuner := optInWriteTuner()
	if got := tuner.limit(ctx, rawMinFile, rawReserve, false); got != 256<<10 {
		t.Fatalf("fixed control applied %d", got)
	}
	if got := tuner.limit(ctx, rawMinFile, rawReserve, true); got != rawMinFile {
		t.Fatalf("fixed control overrode quota fallback: %d", got)
	}
}

func TestWriteTuneDiscardsLateAndRecoverySamples(t *testing.T) {
	t.Setenv("XRAY_XDRIVE_ADAPTIVE_WRITE", "auto")
	ctx := context.Background()
	for _, recovering := range []bool{false, true} {
		tuner := optInWriteTuner()
		scoreWriteTuneBlock(t, tuner, time.Now(), 100*time.Millisecond, time.Second, true)
		size := tuner.target
		tuner.wash = 0
		now := time.Now()
		start := now.Add(-time.Second)
		if !recovering {
			start = now.Add(-writeTuneDeadline - time.Second)
		}
		window := tuner.track(ctx, "slot", "data:0", start, size, size, rawReserve)
		tuner.finish(ctx, "slot", "data:0", window, size, start, now, now, recovering)
		if tuner.target != rawMinFile || tuner.phase != "baseline" || tuner.window != nil {
			t.Fatalf("unusable sample retained (recovery %v)", recovering)
		}
	}
}
