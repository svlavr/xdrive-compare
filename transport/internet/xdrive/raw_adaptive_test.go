package xdrive

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/xtls/xray-core/common/log"
	"github.com/xtls/xray-core/common/signal"
)

func runLookaheadClock(t *testing.T, run func(*testing.T)) {
	t.Helper()
	// The default asynchronous logger waits on channels outside the test clock.
	// Keep it out of the bubble; only the scheduler and its workers use fake time.
	level := log.GetSeverity()
	log.ReplaceWithSeverityLogger(log.Severity_Warning)
	defer log.ReplaceWithSeverityLogger(level)
	synctest.Test(t, run)
}

// Keep peer slot IDs unknown so assignment can be tested without storage I/O.
func startLookaheadScheduler(t *testing.T, mode string, initial int, setup bool) (*rawStream, *receiveWindow, <-chan *rawWindowJob, context.CancelFunc) {
	t.Helper()
	oldMode := rawLookaheadMode
	rawLookaheadMode = mode
	t.Cleanup(func() { rawLookaheadMode = oldMode })
	ctx, cancel := context.WithCancel(context.Background())
	s := &rawStream{rawBank: newRawBank("fixture"), local: clientBank, initialReads: initial,
		store: &driveStorage{driveShared: new(driveShared)}}
	anchor := s.slot(clientBank, 0)
	if err := anchor.identify("anchor", true); err != nil {
		t.Fatal(err)
	}
	s.inbound.Store(-1)
	view := &rawView{}
	if setup {
		view.files = driveFiles{anchor.key: {ID: "anchor", Properties: map[string]string{rawSetupDone: "1"}}}
	}
	s.view.Store(view)
	w := &receiveWindow{Notifier: signal.NewNotifier(), through: -1}
	jobs := make(chan *rawWindowJob, rawPublishWindow-1)
	go s.scheduleReads(ctx, w, jobs)
	synctest.Wait()
	return s, w, jobs, cancel
}

func TestLabLookaheadStartup(t *testing.T) {
	for _, tc := range []struct {
		mode string
		want int
	}{{"stock", 10}, {"shadow", 10}, {"active", 10}, {"fixed2", 10}} {
		t.Run(tc.mode, func(t *testing.T) {
			runLookaheadClock(t, func(t *testing.T) {
				mode := tc.mode
				if mode == "stock" {
					mode = ""
				}
				_, _, jobs, cancel := startLookaheadScheduler(t, mode, rawInitialSlots, false)
				defer cancel()
				if got := len(jobs); got != tc.want {
					t.Fatalf("initial jobs = %d, want %d", got, tc.want)
				}
				for seq := range tc.want {
					if got := (<-jobs).seq; got != int64(seq) {
						t.Fatalf("initial seq = %d, want %d", got, seq)
					}
				}
			})
		})
	}
}

func TestLabSingleJobStartupStaysStock(t *testing.T) {
	runLookaheadClock(t, func(t *testing.T) {
		s, _, jobs, cancel := startLookaheadScheduler(t, "active", 1, false)
		defer cancel()
		anchor := s.slot(clientBank, 0)
		for seq := int64(0); seq < 4; seq++ {
			if len(jobs) != 1 || (<-jobs).seq != seq {
				t.Fatalf("expected stock assignment for seq %d", seq)
			}
			v := &rawView{}
			if seq == 2 {
				s.inbound.Store(0)
				v.files = driveFiles{anchor.key: {ID: "anchor", Properties: map[string]string{rawSetupDone: "1"}}}
			}
			s.view.Store(v)
			time.Sleep(rawTick)
			synctest.Wait()
		}
	})
}

func TestLabLookaheadAssignments(t *testing.T) {
	runLookaheadClock(t, func(t *testing.T) {
		s, w, jobs, cancel := startLookaheadScheduler(t, "active", 1, true)
		defer cancel()
		if got := (<-jobs).seq; got != 0 {
			t.Fatalf("first seq = %d", got)
		}
		tick := func(fresh bool, inbound, want int64) {
			t.Helper()
			s.inbound.Store(inbound)
			if fresh {
				s.view.Store(&rawView{})
			}
			time.Sleep(rawTick)
			synctest.Wait()
			if want < 0 {
				if len(jobs) > 0 {
					t.Fatalf("unexpected seq %d", (<-jobs).seq)
				}
				return
			}
			if len(jobs) != 1 {
				t.Fatalf("expected seq %d, got %d jobs", want, len(jobs))
			}
			if got := (<-jobs).seq; got != want {
				t.Fatalf("seq = %d, want %d", got, want)
			}
		}
		tick(true, -1, 1)  // First sparse interval (delta 0).
		tick(false, -1, 2) // Same view leaves the stock cap in effect.
		tick(true, 0, -1)  // Second sparse interval (delta 1) limits to seq 2.
		tick(false, 1, 3)  // Live progress still moves the eligibility boundary.
		tick(true, 2, 4)   // Delta 2 since the last fresh view restores stock.
		tick(false, 2, 5)
		tick(true, 2, 6)
		tick(true, 2, -1)
		tick(true, 2, -1)
		if w.paused == nil {
			t.Fatal("expected stock pause after three unchanged fresh views")
		}
		// Verified progress alone wakes the stock scheduler. Rephase on the
		// same view must retain sparse history; all known positions stay eligible.
		w.Lock()
		w.through = 12
		w.Unlock()
		for seq := int64(7); seq <= 14; seq++ {
			tick(false, 2, seq)
		}
		tick(false, 2, -1)
	})
}

func TestLabRephaseKeepsStockJobsAndBurstAdmission(t *testing.T) {
	runLookaheadClock(t, func(t *testing.T) {
		s, w, jobs, cancel := startLookaheadScheduler(t, "fixed2", rawInitialSlots, true)
		defer cancel()
		if len(jobs) != rawInitialSlots {
			t.Fatalf("initial jobs = %d, want %d", len(jobs), rawInitialSlots)
		}
		for range rawInitialSlots {
			<-jobs
		}
		for range 3 {
			s.view.Store(&rawView{})
			time.Sleep(rawTick)
			synctest.Wait()
		}
		if w.paused == nil {
			t.Fatal("expected stock pause")
		}
		// A non-burst GET must wait for nextLookahead. A burst GET can acquire
		// the window permit now. Block token admission so neither reaches HTTP.
		s.store = &driveStorage{driveShared: &driveShared{
			lookaheadTurn: make(chan struct{}, 1),
			windowGets:    make(chan struct{}, 1),
			tokenLock:     make(chan struct{}),
			nextLookahead: time.Now().Add(4 * driveLookaheadGap),
		}}
		if err := s.slot(s.local.peer(), 10).identify("fixture", true); err != nil {
			t.Fatal(err)
		}
		s.inbound.Store(4)
		time.Sleep(rawTick)
		synctest.Wait()
		if len(jobs) != 5 {
			t.Fatalf("rephase jobs = %d, want stock batch of 5", len(jobs))
		}
		for seq := int64(10); seq <= 14; seq++ {
			if (<-jobs).seq != seq {
				t.Fatalf("expected seq %d in stock rephase", seq)
			}
		}
		if len(s.store.windowGets) != 1 {
			t.Fatal("the retained job missed stock burst admission")
		}
	})
}

func TestLabRecoveryBypassesCapAndRestartsSampling(t *testing.T) {
	for _, mode := range []string{"active", "fixed2"} {
		t.Run(mode, func(t *testing.T) {
			runLookaheadClock(t, func(t *testing.T) {
				s, _, jobs, cancel := startLookaheadScheduler(t, mode, 1, true)
				defer cancel()
				step := func(fresh bool, progress int64) {
					s.inbound.Store(progress)
					if fresh {
						s.view.Store(&rawView{})
					}
					time.Sleep(rawTick)
					synctest.Wait()
				}
				expect := func(want ...int64) {
					t.Helper()
					if len(jobs) != len(want) {
						t.Fatalf("queued %d jobs, want %v", len(jobs), want)
					}
					for _, seq := range want {
						if got := (<-jobs).seq; got != seq {
							t.Fatalf("assigned %d, want %d", got, seq)
						}
					}
				}
				expect(0)
				step(true, -1)
				expect(1)
				step(true, 0)
				expect(2)
				step(false, 0)
				expect() // Both modes have a two-position horizon.

				s.store.delayRequests(nil)
				step(false, 0)
				expect(3) // The same held position is now stock-eligible.
				step(true, 0)
				expect(4)
				step(true, 0)
				expect(5)
				step(true, 0)
				expect() // The native pause still takes effect during recovery.
				time.Sleep(time.Until(s.store.coolUntil) + rawTick)
				synctest.Wait()
				expect()
				now := time.Now()
				if s.store.startDelay(now) != 0 || !s.store.nextStart.After(now) || s.store.recovery.Load() == nil {
					t.Fatal("expected paced recovery after cooldown")
				}
				step(true, 1)
				expect(6) // Native rephase.
				step(false, 1)
				expect(7) // Ordinary job while post-cooldown admission is paced.

				s.store.startDelay(s.store.coolUntil.Add(time.Hour))
				if s.store.recovery.Load() != nil {
					t.Fatal("expected recovery turns to retire")
				}
				step(false, 1) // Last setup flag was several views ago.
				if mode == "fixed2" {
					expect() // Fixed control immediately resumes its two-position cap.
					return
				}
				expect(8) // Adaptive starts wide even without new progress.
				step(true, 1)
				expect(9)
				step(true, 2)
				expect() // Two fresh healthy intervals are required to narrow again.
			})
		})
	}
}
