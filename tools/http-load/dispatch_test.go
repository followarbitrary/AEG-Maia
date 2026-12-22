package main

import (
	"io"
	"slices"
	"sync"
	"testing"
	"time"
)

func TestDispatchRequiresFixedRatePlainGet(t *testing.T) {
	for _, tc := range []struct {
		mode, proto      string
		rate             int64
		upload, pipeline int
		want             bool
	}{
		{"fixed", "h3", 0, 8, 1, true},
		{"fixed", "h1", 0, 0, 3, true},
		{"shared", "h1", 200000, 0, 1, true},
		{"shared", "h1", 0, 0, 1, false},
		{"shared", "h1", 1, 1, 1, false},
		{"shared", "h1", 1, 0, 2, false},
		{"shared", "tls", 1, 0, 1, false},
		{"shared", "origin", 1, 0, 1, false},
		{"unknown", "h1", 1, 0, 1, false},
	} {
		if validDispatch(tc.mode, tc.proto, tc.rate, tc.upload, tc.pipeline) != tc.want {
			t.Errorf("wrong dispatch validation for %+v", tc)
		}
	}
}

func TestSharedPlanDrainsOnAvailableConnection(t *testing.T) {
	// Make all arrivals overdue, then hold the first exchange open until
	// the second lane has exhausted the schedule, including the drain.
	begin := time.Now().Add(-time.Second)
	p := sharedPlan{rate: 1000, scheduled: 8}
	deadline := begin.Add(8 * time.Millisecond)
	var slow, fast result
	started, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		p.run(&slow, begin, deadline, func() error {
			close(started)
			<-release
			return nil
		})
	}()
	<-started
	p.run(&fast, begin, deadline, func() error { return nil })
	close(release)
	<-done
	if len(slow.claims) != 1 || slow.claims[0].seq != 0 || len(fast.claims) != 7 {
		t.Fatal("idle lane failed to pick up the remaining plan")
	}
	for i, c := range fast.claims {
		if c.seq != int64(i+1) {
			t.Fatalf("wrong claim %d at %d", c.seq, i)
		}
	}
	got := summarize([]result{slow, fast}, 2, p.rate, p.scheduled, 8*time.Millisecond, time.Second)
	if got["drain_ok"] != 8 || got["pool_blocked_at_deadline"] != int64(8) || got["unsent"] != int64(0) {
		t.Fatalf("lost samples during drain: %v", got)
	}
}

func TestSharedClaimsExactlyOnceAfterFailure(t *testing.T) {
	begin := time.Now().Add(-time.Second)
	deadline := begin.Add(10 * time.Millisecond)
	p := sharedPlan{rate: 100000, scheduled: 1000}
	rs := make([]result, 9)
	p.run(&rs[0], begin, deadline, func() error { return io.EOF })
	var wg sync.WaitGroup
	for i := 1; i < len(rs); i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p.run(&rs[i], begin, deadline, func() error { return nil })
		}()
	}
	wg.Wait()
	seen := map[int64]bool{0: true}
	for _, r := range rs {
		for _, c := range r.claims {
			if c.seq < 0 || c.seq >= p.scheduled || seen[c.seq] {
				t.Fatalf("duplicate or out-of-range claim %d", c.seq)
			}
			seen[c.seq] = true
		}
	}
	got := summarize(rs, len(rs), p.rate, p.scheduled, 10*time.Millisecond, time.Second)
	if len(seen) != 1000 || got["errors"] != 1 || got["ok"] != 999 || got["unsent"] != int64(0) || got["pool_blocked_at_deadline"] != nil {
		t.Fatalf("wrong failure accounting: %v", got)
	}
}

func TestSharedStatsUseClaimedSequenceAndDispatchTime(t *testing.T) {
	ms := time.Millisecond
	begin := time.Unix(1, 0)
	at := func(i int) time.Time { return begin.Add(time.Duration(i) * ms) }
	rs := make([]result, 2)
	add := func(lane, seq, claimed, start, end int) {
		r := &rs[lane]
		r.claims = append(r.claims, claim{seq: int64(seq), poolWait: max(0, time.Duration(claimed-seq)*ms)})
		r.record(at(seq), at(start), at(end), at(5), nil)
	}
	add(0, 0, 0, 0, 7)
	add(1, 1, 0, 1, 2)
	add(1, 2, 2, 2, 4)
	add(1, 3, 4, 5, 6)  // Assigned but not started before the deadline.
	add(1, 4, 6, 7, 12) // Still unassigned at the deadline.
	got := summarize(rs, 2, 1000, 5, 5*ms, 12*ms)
	addStallProbe(got, begin, rs, 1000, 5*ms)
	for k, want := range map[string]any{
		"backlog_at_deadline": int64(3), "unstarted_at_deadline": int64(2),
		"in_flight_at_deadline": int64(1), "ready_at_deadline": int64(1),
		"pool_blocked_at_deadline": int64(1), "serial_blocked_at_deadline": int64(0),
		"unstarted_mean": 0.6, "in_flight_mean": 1.6, "backlog_mean": 2.2,
		"planned_tail_count": 1, "planned_tail_blocked_mean_us": 0.0,
		"planned_tail_pool_blocked_mean_us": 2000.0, "planned_tail_ready_mean_us": 1000.0,
		"planned_tail_request_mean_us": 5000.0, "max_start_us": 0.0, "max_end_us": 7000.0,
	} {
		if got[k] != want {
			t.Errorf("%s = %v, want %v", k, got[k], want)
		}
	}
	want := [][3]int{{1, 1, 0}, {1, 1, 0}, {1, 1, 1}, {1, 0, 0}, {1, 0, 1}}
	if !slices.Equal(got["timeline_ms"].([][3]int), want) {
		t.Fatalf("bad timeline: %v", got["timeline_ms"])
	}
}
