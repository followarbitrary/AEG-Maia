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
