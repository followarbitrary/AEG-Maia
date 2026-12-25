package main

import (
	"io"
	"math"
	"testing"
	"time"
)

func TestWindowOccupancy(t *testing.T) {
	// Two fixed lanes. Lane 0 starts exactly on the right boundary;
	// the other lane's predecessor completes during drain.
	begin := time.Unix(1, 0)
	at := func(ns int) time.Time { return begin.Add(time.Duration(ns)) }
	fixed := make([]result, 2)
	add := func(rs []result, lane, seq, claimed, start, end int) {
		r := &rs[lane]
		if claimed >= 0 {
			r.claims = append(r.claims, claim{seq: int64(seq), poolWait: max(0, at(claimed).Sub(at(2*seq)))})
		}
		r.record(at(2*seq), at(start), at(end), at(10), nil)
	}
	add(fixed, 0, 0, -1, 1, 3)
	add(fixed, 0, 2, -1, 5, 10)
	add(fixed, 0, 4, -1, 10, 12)
	add(fixed, 1, 1, -1, 3, 14)
	add(fixed, 1, 3, -1, 14, 16)
	shared := make([]result, 2)
	add(shared, 0, 0, 0, 0, 14)
	add(shared, 1, 1, 0, 2, 4)
	add(shared, 1, 2, 4, 4, 8)
	add(shared, 1, 3, 8, 10, 12)
	add(shared, 1, 4, 12, 14, 24)
	for _, tc := range []struct {
		name                             string
		rs                               []result
		serial, pool, ready, active, all float64
	}{
		{"fixed", fixed, .6, 0, .3, 1.4, 2.3},
		{"shared", shared, 0, .4, .2, 1.6, 2.2},
	} {
		got := summarize(tc.rs, 2, 500000000, 5, 10, 24)
		for key, want := range map[string]float64{
			"serial_blocked_mean": tc.serial, "pool_blocked_mean": tc.pool,
			"ready_mean": tc.ready, "in_flight_mean": tc.active, "backlog_mean": tc.all,
		} {
			if got[key] != want {
				t.Errorf("%s %s = %v, want %v", tc.name, key, got[key], want)
			}
		}
	}
}

func TestWindowOccupancyClipsUnstartedChain(t *testing.T) {
	// Due at 0, 333333333, 666666666 ns. The last two requests
	// are entirely blocked behind the first until the window closes.
	var r result
	begin := time.Unix(1, 0)
	end := begin.Add(time.Second)
	r.record(begin, begin.Add(1), end.Add(3), end, nil)
	r.record(begin.Add(333333333), end.Add(4), end.Add(7), end, nil)
	r.record(begin.Add(666666666), end.Add(8), end.Add(11), end, nil)
	got := summarize([]result{r}, 1, 3, 3, time.Second, time.Second+11)
	for key, want := range map[string]float64{
		"serial_blocked_mean": 1.000000001, "pool_blocked_mean": 0,
		"ready_mean": 1e-9, "in_flight_mean": .999999999, "backlog_mean": 2.000000001,
	} {
		if got[key] != want {
			t.Errorf("%s = %v, want %v", key, got[key], want)
		}
	}
}

func TestWindowOccupancyRequiresCompletePlan(t *testing.T) {
	var ok, bad result
	begin := time.Unix(1, 0)
	end := begin.Add(time.Second)
	ok.record(begin, begin, end, end, nil)
	bad.record(begin, begin, end, end, io.EOF)
	for _, got := range []map[string]any{
		summarize([]result{ok}, 1, 0, 0, time.Second, time.Second),
		summarize([]result{ok}, 1, 2, 2, time.Second, time.Second),
		summarize([]result{bad}, 1, 1, 1, time.Second, time.Second),
	} {
		for _, key := range []string{"serial_blocked_mean", "pool_blocked_mean", "ready_mean"} {
			if _, found := got[key]; found {
				t.Errorf("partial run reported %s", key)
			}
		}
	}
}

func TestWindowOccupancyNoDurationOverflow(t *testing.T) {
	// Rate times duration fits int64, while the accumulated queue area
	// does not. Use only three arrivals but a synthetic long duration.
	duration := time.Duration(math.MaxInt64)
	r := result{planned: []time.Duration{duration, duration, duration}, lag: []time.Duration{0, duration, duration}}
	got := map[string]any{}
	windowBacklog(got, []result{r}, 1, duration)
	if got["serial_blocked_mean"] != float64(2)-3e9/float64(duration) || got["ready_mean"] != 0.0 {
		t.Fatal(got)
	}
}

// Compare the reconstruction with an independent occupancy census taken
// every nanosecond in small windows, including a non-integral request gap.
func TestWindowOccupancyAgainstCensus(t *testing.T) {
	const rate int64 = 375000000
	const duration = 47 * time.Nanosecond
	begin := time.Unix(1, 0)
	for _, shared := range []bool{false, true} {
		for lanes := 1; lanes < 10; lanes++ {
			rs := make([]result, lanes)
			ends := make([]time.Duration, lanes)
			var serial, pool, ready, active int
			var claimed time.Duration
			for seq := int64(0); ; seq++ {
				due := arrivalOffset(seq, rate)
				if due >= duration {
					break
				}
				lane := int(seq) % lanes
				if shared {
					lane = (int(seq*seq + 2*seq)) % lanes
				}
				prev := ends[lane]
				free := prev
				if shared {
					claimed = max(prev, claimed) + time.Duration(seq%3)
					free = claimed
					rs[lane].claims = append(rs[lane].claims, claim{seq, max(0, claimed-due)})
				}
				start := max(due, free) + time.Duration(seq%4)
				end := start + time.Duration(1+seq%7)
				ends[lane] = end
				rs[lane].record(begin.Add(due), begin.Add(start), begin.Add(end), begin.Add(duration), nil)
				for n := due; n < duration; n++ {
					switch {
					case n >= end:
					case n >= start:
						active++
					case n >= free:
						ready++
					case shared:
						pool++
					default:
						serial++
					}
				}
			}
			got := map[string]any{}
			windowBacklog(got, rs, rate, duration)
			for key, want := range map[string]int{
				"serial_blocked_mean": serial, "pool_blocked_mean": pool,
				"ready_mean": ready, "in_flight_mean": active,
				"unstarted_mean": serial + pool + ready,
				"backlog_mean":   serial + pool + ready + active,
			} {
				if math.Abs(got[key].(float64)*float64(duration)-float64(want)) > 1e-10 {
					t.Fatalf("shared=%v lanes=%d %s = %v, want %d ns", shared, lanes, key, got[key], want)
				}
			}
		}
	}
}

func TestWindowOccupancyAllocationsStayBounded(t *testing.T) {
	allocs := func(n int) float64 {
		r := result{lag: make([]time.Duration, n), planned: make([]time.Duration, n)}
		for i := range r.planned {
			r.planned[i] = time.Microsecond
		}
		rs := []result{r}
		out := map[string]any{}
		return testing.AllocsPerRun(5, func() { windowBacklog(out, rs, 200000, time.Second) })
	}
	if short, long := allocs(1), allocs(4096); long > short+1 {
		t.Fatalf("allocations per summary changed from %v to %v", short, long)
	}
}
