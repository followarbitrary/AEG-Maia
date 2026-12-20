package main

import (
	"context"
	"io"
	"math"
	"net/http"
	"strings"
	"testing"
	"testing/iotest"
	"time"
)

func TestPlanSize(t *testing.T) {
	for _, tc := range []struct {
		rate   int64
		window time.Duration
		want   int64
	}{
		{0, time.Second, 0}, {3, 500 * time.Millisecond, 2}, {72000, 5 * time.Second, 360000}, {1, time.Nanosecond, 1},
	} {
		if got, err := planSize(tc.rate, tc.window); err != nil || got != tc.want {
			t.Fatalf("planSize(%d,%v) = %d, %v", tc.rate, tc.window, got, err)
		}
	}
	for _, rate := range []int64{-1, math.MaxInt64} {
		if _, err := planSize(rate, time.Second); err == nil {
			t.Fatalf("accepted rate %d", rate)
		}
	}
}

func TestWindowAccounting(t *testing.T) {
	deadline := time.Unix(1, 0)
	ms := time.Millisecond
	var a, b result
	a.record(deadline.Add(-8*ms), deadline.Add(-5*ms), deadline.Add(-4*ms), deadline, nil)
	a.record(deadline.Add(-4*ms), deadline.Add(-2*ms), deadline.Add(ms), deadline, nil)
	a.record(deadline.Add(-ms), deadline.Add(2*ms), deadline.Add(3*ms), deadline, io.EOF)
	b.record(deadline.Add(-7*ms), deadline.Add(-6*ms), deadline, deadline, statusError(503))
	got := summarize([]result{a, b}, 2, 5, 5, time.Second, time.Second+3*ms)
	for k, want := range map[string]any{
		"ok": 2, "within": 1, "errors": 2, "rps": 1.0, "scheduled": int64(5),
		"errors_within": 1, "backlog_at_deadline": int64(3), "unstarted_at_deadline": int64(2),
		"unsent": int64(1), "drain_ms": 3.0, "planned_p99_us": 5000.0, "lag_p99_us": 3000.0,
	} {
		if got[k] != want {
			t.Errorf("%s = %v (%T), want %v", k, got[k], got[k], want)
		}
	}
}

func TestActualLatencyThresholds(t *testing.T) {
	begin := time.Unix(1, 0)
	ms := time.Millisecond
	deadline := begin.Add(400 * ms)
	var r result
	// The first request's planned latency exceeds 100ms, but its actual
	// latency is just under 50ms. Include the last success during drain.
	r.record(begin, begin.Add(80*ms), begin.Add(130*ms-time.Nanosecond), deadline, nil)
	r.record(begin.Add(100*ms), begin.Add(130*ms), begin.Add(180*ms), deadline, nil)
	r.record(begin.Add(200*ms), begin.Add(200*ms), begin.Add(300*ms-time.Nanosecond), deadline, nil)
	r.record(begin.Add(300*ms), begin.Add(310*ms), begin.Add(410*ms), deadline, nil)
	var failed result
	failed.record(begin.Add(50*ms), begin.Add(50*ms), begin.Add(200*ms), deadline, io.EOF)
	got := summarize([]result{r, failed}, 2, 20, 8, 400*ms, 410*ms)
	for k, want := range map[string]int{
		"ge_50ms": 3, "ge_100ms": 1, "planned_ge_100ms": 2, "drain_ok": 1,
	} {
		if got[k] != want {
			t.Errorf("%s = %v, want %v", k, got[k], want)
		}
	}
}

func TestStallProbeIntervals(t *testing.T) {
	begin := time.Unix(1, 123)
	ms := time.Millisecond
	deadline := begin.Add(700 * ms)
	var a, b result
	// At 3/s, lane 0's second arrival is 666666666ns into the run.
	a.record(begin, begin.Add(100*ms), begin.Add(101*ms), deadline, nil)
	a.record(begin.Add(666666666), begin.Add(690*ms), begin.Add(740*ms), deadline, nil)
	b.record(begin.Add(time.Second/3), begin.Add(340*ms), begin.Add(390*ms), deadline, nil)
	got := map[string]any{}
	addStallProbe(got, begin, []result{a, b}, 3)
	if got["start_unix_ns"] != begin.UnixNano() || got["max_start_us"] != 340000.0 || got["max_end_us"] != 390000.0 {
		t.Fatalf("wrong start or earliest tied maximum: %v", got)
	}
	slow := got["slow_requests"].([]requestInterval)
	if len(slow) != 2 || slow[0] != (requestInterval{0, 690000, 740000}) || slow[1] != (requestInterval{1, 340000, 390000}) {
		t.Fatalf("wrong slow intervals: %v", slow)
	}
	timeline := got["timeline_ms"].([][3]int)
	if len(timeline) != 741 {
		t.Fatalf("expected timeline through drain, got %d buckets", len(timeline))
	}
	want := make([][3]int, len(timeline))
	for _, i := range []int{0, 333, 666} {
		want[i][0] = 1
	}
	for _, i := range []int{100, 340, 690} {
		want[i][1] = 1
	}
	for _, i := range []int{101, 390, 740} {
		want[i][2] = 1
	}
	for i, bucket := range timeline {
		if bucket != want[i] {
			t.Errorf("bucket %d = %v, want %v", i, bucket, want[i])
		}
	}
}

func TestStallProbeTimelineLimits(t *testing.T) {
	begin := time.Unix(1, 0)
	deadline := begin.Add(120 * time.Second)
	var failed, long result
	failed.record(begin, begin, begin.Add(time.Millisecond), deadline, io.EOF)
	long.record(begin, deadline.Add(-time.Second), deadline, deadline, nil)
	got := map[string]any{}
	addStallProbe(got, begin, []result{failed}, 1)
	if got["timeline_ms"] != nil || got["max_start_us"] != nil {
		t.Fatalf("reported a successful interval for a failed request: %v", got)
	}
	addStallProbe(got, begin, []result{long}, 1)
	if got["timeline_ms"] != nil || got["timeline_error"] == nil || got["max_end_us"] != 120000000.0 {
		t.Fatal("expected long timeline to be skipped without losing the maximum")
	}
}

func TestStallProbeWithoutSlowRequests(t *testing.T) {
	begin := time.Unix(1, 0)
	var r result
	r.record(begin, begin, begin.Add(time.Millisecond), begin.Add(time.Second), nil)
	got := map[string]any{}
	addStallProbe(got, begin, []result{r}, 1)
	slow := got["slow_requests"].([]requestInterval)
	if slow == nil || len(slow) != 0 || got["max_start_us"] != 0.0 || got["max_end_us"] != 1000.0 {
		t.Fatalf("expected empty intervals and a maximum: %v", got)
	}
}

func TestPlannedTailBreakdownUsesPreviousCompletionOnSameLane(t *testing.T) {
	// Two serial lanes share one connection. At 1000/s each lane gets
	// a request every 2ms. Both 9ms samples are at the P99 boundary.
	begin := time.Unix(0, 0)
	ms := time.Millisecond
	deadline := begin.Add(time.Second)
	var a, b result
	a.record(begin, begin, begin.Add(7*ms), deadline, nil)
	a.record(begin.Add(2*ms), begin.Add(8*ms), begin.Add(11*ms), deadline, nil)
	b.record(begin.Add(ms), begin.Add(3*ms), begin.Add(10*ms), deadline, nil)
	got := summarize([]result{a, b}, 1, 1000, 3, time.Second, time.Second)
	for k, want := range map[string]any{
		"planned_tail_count": 2, "planned_tail_blocked_mean_us": 2500.0,
		"planned_tail_ready_mean_us": 1500.0, "planned_tail_request_mean_us": 5000.0,
	} {
		if got[k] != want {
			t.Errorf("%s = %v, want %v", k, got[k], want)
		}
	}
}

func TestPlannedTailUsesRoundedArrivalOffsets(t *testing.T) {
	// For lane 1 of 2 at 3/s, the first gap is 666666667 ns.
	start := time.Unix(0, 0)
	first := start.Add(time.Second / 3)
	next := start.Add(time.Second)
	deadline := start.Add(3 * time.Second)
	var b result
	b.record(first, first, next.Add(10*time.Nanosecond), deadline, nil)
	b.record(next, next.Add(20*time.Nanosecond), next.Add(time.Second), deadline, nil)
	got := summarize([]result{{}, b}, 2, 3, 4, time.Second, time.Second)
	if got["planned_tail_blocked_mean_us"] != 0.01 || got["planned_tail_ready_mean_us"] != 0.01 {
		t.Fatalf("incorrect arrival gap: %v", got)
	}
}

func TestClassifyError(t *testing.T) {
	resp := &http.Response{StatusCode: 503, Body: io.NopCloser(strings.NewReader("busy"))}
	for err, want := range map[error]string{check(resp, nil, 1): "http_503", io.EOF: "eof", context.DeadlineExceeded: "timeout"} {
		if got := classify(err); got != want {
			t.Errorf("classify(%v) = %s, want %s", err, got, want)
		}
	}
}

func TestCheckRequiresCompleteResponse(t *testing.T) {
	for _, major := range []int{2, 3} {
		for _, tc := range []struct {
			length    int64
			truncated bool
			ok        bool
		}{{3, false, false}, {2, true, false}, {-1, false, true}, {2, false, true}} {
			var body io.Reader = strings.NewReader("ok")
			if tc.truncated {
				body = io.MultiReader(body, iotest.ErrReader(io.ErrUnexpectedEOF))
			}
			res := &http.Response{StatusCode: 200, ProtoMajor: major, ContentLength: tc.length, Body: io.NopCloser(body)}
			if err := check(res, nil, major); (err == nil) != tc.ok {
				t.Errorf("H%d %+v: %v", major, tc, err)
			}
		}
	}
}

func TestSampleCapacity(t *testing.T) {
	for _, tc := range []struct {
		scheduled int64
		warmup    time.Duration
		want      int
	}{
		{0, 400 * time.Millisecond, 6250},
		{0, 0, 0},
		{0, time.Nanosecond, 32768},
		{65, time.Second, 3},
		{1 << 32, time.Second, 32768},
	} {
		if got := sampleCapacity(1000, tc.warmup, 2*time.Second, tc.scheduled, 32); got != tc.want {
			t.Errorf("%+v: got %d", tc, got)
		}
	}
}
