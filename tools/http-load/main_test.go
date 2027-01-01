package main

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"os"
	"strings"
	"syscall"
	"testing"
	"testing/iotest"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
	"golang.org/x/net/http2"
)

func TestFixtureAddress(t *testing.T) {
	for _, s := range []string{"127.0.0.1:9843", "127.1.2.3:9844", "10.1.2.3:8080", "172.16.0.1:8443", "192.168.1.42:65535"} {
		if !validFixtureAddress(s) {
			t.Errorf("rejected private or loopback address %q", s)
		}
	}
	for _, s := range []string{"", ":8080", "0.0.0.0:8443", "localhost:8080", "10.1.2.3", "10.1.2.3:0",
		"10.1.2.3:65536", "10.1.2.3:http", "192.0.2.1:8080", "172.32.0.1:8080", "169.254.1.1:80",
		"224.0.0.1:8443", "[::1]:8080", "[::ffff:127.0.0.1]:8080"} {
		if validFixtureAddress(s) {
			t.Errorf("accepted invalid fixture address %q", s)
		}
	}
}

func TestPlainClientNeedsNoCertificate(t *testing.T) {
	missing := t.TempDir() + "/cert.pem"
	if cfg, err := clientTLSConfig("h1", missing); err != nil || cfg != nil {
		t.Fatalf("HTTP/1.1 without TLS: %v, %v", cfg, err)
	}
	for _, proto := range []string{"tls", "h2", "h3"} {
		if _, err := clientTLSConfig(proto, missing); err == nil {
			t.Errorf("%s skipped certificate verification", proto)
		}
	}
}

func TestH3SourcePorts(t *testing.T) {
	t.Setenv("H3_PORT_BASE", "")
	if err := os.Unsetenv("H3_PORT_BASE"); err != nil {
		t.Fatal(err)
	}
	ports, err := h3Ports("h3", 32)
	if err != nil || ports.port(0) != 0 || ports.port(31) != 0 {
		t.Fatalf("unset should keep every port ephemeral: %v, %v", ports, err)
	}
	for _, value := range []string{"", "0", "+1", "-1", "20000 ", "65536", "9843", "9842", "65535"} {
		t.Setenv("H3_PORT_BASE", value)
		if _, err := h3Ports("h3", 2); err == nil {
			t.Errorf("accepted %q for two connections", value)
		}
		if p, err := h3Ports("h2", 2); err != nil || p.port(1) != 0 {
			t.Errorf("H2 affected by H3_PORT_BASE=%q", value)
		}
	}
	for _, first := range []int{1, 9841, 9844, 20000, 65534} {
		t.Setenv("H3_PORT_BASE", fmt.Sprint(first))
		p, err := h3Ports("h3", 2)
		if err != nil || p.port(0) != first || p.port(1) != first+1 {
			t.Errorf("start %d: %v, %v", first, p, err)
		}
	}
}

func TestH3FixedPortFailsOnConflictAndClosesOnDialError(t *testing.T) {
	busy, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4zero})
	if err != nil {
		t.Fatal(err)
	}
	addr := busy.LocalAddr().(*net.UDPAddr)
	port := addr.Port
	// A nil TLS config fails before sending any packets if the bind succeeds.
	_, _, err = dialH3(context.Background(), nil, port)
	busy.Close()
	if !errors.Is(err, syscall.EADDRINUSE) {
		t.Fatalf("expected a bind conflict for port %d, got %v", port, err)
	}
	if _, _, err := dialH3(context.Background(), nil, port); err == nil || errors.Is(err, syscall.EADDRINUSE) {
		t.Fatalf("expected a dial error after binding port %d, got %v", port, err)
	}
	reused, err := net.ListenUDP("udp", addr)
	if err != nil {
		t.Fatalf("source socket remained open after dial failed: %v", err)
	}
	reused.Close()
}

func TestStaticBinaryIntegrity(t *testing.T) {
	// Same suffixes as Python's fixture, including the final byte of each file.
	for n, tail := range map[int]string{
		65536: "ecc611707ef64dfce400e08b3efaa7b7", 1048576: "8d430af7497ac61bc407a8134c9f48a2",
		8388608: "bd51d06ee61cd87835592601e1573b3a",
	} {
		payload := staticBody(n)
		if len(payload) != n || fmt.Sprintf("%x", payload[n-16:]) != tail {
			t.Fatalf("unexpected fixture for %d", n)
		}
		for _, major := range []int{1, 2, 3} {
			res := &http.Response{StatusCode: 200, ProtoMajor: major, ProtoMinor: 1,
				ContentLength: int64(n), Body: io.NopCloser(strings.NewReader(payload))}
			if err := checkBody(res, nil, major, payload); err != nil {
				t.Fatalf("H%d %d: %v", major, n, err)
			}
		}
	}
	payload := staticBody(2*chunkSize + 9)
	corrupt := func(i int) string {
		b := []byte(payload)
		b[i] ^= 1
		return string(b)
	}
	for _, got := range []string{
		payload[:len(payload)-1], payload + "x", corrupt(0), corrupt(chunkSize - 1),
		corrupt(chunkSize), corrupt(len(payload) - 1),
		payload[chunkSize:2*chunkSize] + payload[chunkSize:],
	} {
		res := &http.Response{StatusCode: 200, ProtoMajor: 3, ContentLength: -1,
			Body: io.NopCloser(iotest.DataErrReader(strings.NewReader(got)))}
		if err := checkBody(res, nil, 3, payload); err == nil || classify(err) != "invalid_response" {
			t.Fatalf("invalid payload not detected: %v", err)
		}
	}
}

func TestUploadRequestsHaveIndependentCursors(t *testing.T) {
	work := newWorkload(0, 65536, 1)
	r := bufio.NewReader(bytes.NewReader(work.wire))
	first, err := http.ReadRequest(r)
	if err != nil {
		t.Fatal(err)
	}
	reqs := []*http.Request{first}
	for range 2 {
		req, err := work.request(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		reqs = append(reqs, req)
	}
	for _, req := range reqs {
		got, err := io.ReadAll(req.Body)
		req.Body.Close()
		if err != nil || req.Method != "POST" || req.URL.Path != "/bench" || req.ContentLength != 65536 ||
			string(got) != strings.Repeat("y", 65536) {
			t.Fatalf("invalid request %v: %v", req, err)
		}
	}
	if work.headBytes != len(work.wire)-65536 || r.Buffered() != 0 {
		t.Fatal("unexpected POST framing")
	}
}

func TestPipelineAccounting(t *testing.T) {
	work := newWorkload(0, 0, 204)
	if string(work.wire) != strings.Repeat(h1Request(0), 204) {
		t.Fatal("unexpected pipeline")
	}
	batches := []result{{latency: []time.Duration{time.Millisecond, time.Second}, within: 1}}
	summary := summarize(batches, 1, 0, 0, time.Second, 2*time.Second)
	work.reportH1(summary)
	for key, want := range map[string]any{
		"h1_head_bytes": 40, "pipeline": 204, "latency_unit": "batch", "ok": 2, "within": 1,
		"rps": 1.0, "request_rps": 204.0, "requests_ok": 408, "requests_within": 204, "p99_us": 1e6,
	} {
		if summary[key] != want {
			t.Errorf("%s = %v, want %v", key, summary[key], want)
		}
	}
}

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

func TestWindowBacklogClipsAtDeadline(t *testing.T) {
	begin := time.Unix(1, 0)
	at := func(us int) time.Time { return begin.Add(time.Duration(us) * time.Microsecond) }
	deadline := at(5000)
	var a, b result
	// Two serial lanes share one connection. One request ends at the
	// deadline, another starts there, and the last lane drains past it.
	a.record(at(0), at(500), at(1500), deadline, nil)
	a.record(at(2000), at(2500), deadline, deadline, nil)
	a.record(at(4000), deadline, at(6000), deadline, nil)
	b.record(at(1000), at(1500), at(7000), deadline, nil)
	b.record(at(3000), at(7000), at(8000), deadline, nil)
	got := summarize([]result{a, b}, 1, 1000, 5, 5*time.Millisecond, 8*time.Millisecond)
	// Before the deadline the lanes accumulate 4.5 request-ms waiting
	// to start and 7 request-ms in flight. Divide both by 5 ms.
	for k, want := range map[string]any{
		"unstarted_mean": 0.9, "in_flight_mean": 1.4, "backlog_mean": 2.3,
		"unstarted_at_deadline": int64(2), "in_flight_at_deadline": int64(1), "backlog_at_deadline": int64(3),
		"serial_blocked_at_deadline": int64(1), "ready_at_deadline": int64(1),
	} {
		if got[k] != want {
			t.Errorf("%s = %v, want %v", k, got[k], want)
		}
	}
}

func TestWindowBacklogOnlyOneReadyPerLane(t *testing.T) {
	begin := time.Unix(1, 0)
	at := func(ms int) time.Time { return begin.Add(time.Duration(ms) * time.Millisecond) }
	var a, b, c result
	for i := 0; i < 3; i++ {
		// The first lane never started. The second still has a request
		// in flight. The third finished its entire schedule in time.
		a.record(at(i*3), at(10+i), at(11+i), at(9), nil)
		if i == 0 {
			b.record(at(1), at(1), at(10), at(9), nil)
		} else {
			b.record(at(i*3+1), at(9+i), at(10+i), at(9), nil)
		}
		c.record(at(i*3+2), at(i*3+2), at(i*3+3), at(9), nil)
	}
	got := summarize([]result{a, b, c}, 3, 1000, 9, 9*time.Millisecond, 13*time.Millisecond)
	if got["serial_blocked_at_deadline"] != int64(4) || got["ready_at_deadline"] != int64(1) {
		t.Fatalf("unexpected unstarted breakdown: %v", got)
	}
}

func TestWindowBacklogUsesIntegerArrivalOffsets(t *testing.T) {
	begin := time.Unix(1, 0)
	end := begin.Add(time.Second)
	var a, b result
	a.record(begin, begin, begin, end, nil)
	a.record(begin.Add(666666666), end, end.Add(time.Nanosecond), end, nil)
	b.record(begin.Add(333333333), end.Add(-time.Nanosecond), end, end, nil)
	got := summarize([]result{a, b}, 2, 3, 3, time.Second, time.Second+time.Nanosecond)
	if got["unstarted_mean"] != 1.0 || got["in_flight_mean"] != 1e-9 || got["backlog_mean"] != 1.000000001 {
		t.Fatalf("incorrect backlog for uneven spacing: %v", got)
	}
}

func TestWindowBacklogRequiresCompletePlan(t *testing.T) {
	begin := time.Unix(1, 0)
	end := begin.Add(time.Second)
	var ok, failed result
	ok.record(begin, begin, end, end, nil)
	failed.record(begin, begin, end, end, io.EOF)
	for name, got := range map[string]map[string]any{
		"closed": summarize([]result{ok}, 1, 0, 0, time.Second, time.Second),
		"unsent": summarize([]result{ok}, 1, 2, 2, time.Second, time.Second),
		"failed": summarize([]result{failed}, 1, 1, 1, time.Second, time.Second),
	} {
		for _, k := range []string{"unstarted_mean", "in_flight_mean", "backlog_mean", "in_flight_at_deadline", "serial_blocked_at_deadline", "ready_at_deadline"} {
			if _, found := got[k]; found {
				t.Errorf("%s unexpectedly contains %s", name, k)
			}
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
	addStallProbe(got, begin, []result{a, b}, 3, 0)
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
	addStallProbe(got, begin, []result{failed}, 1, 0)
	if got["timeline_ms"] != nil || got["max_start_us"] != nil {
		t.Fatalf("reported a successful interval for a failed request: %v", got)
	}
	addStallProbe(got, begin, []result{long}, 1, 0)
	if got["timeline_ms"] != nil || got["timeline_error"] == nil || got["max_end_us"] != 120000000.0 {
		t.Fatal("expected long timeline to be skipped without losing the maximum")
	}
}

func TestClosedProbeKeepsActualIntervalsThroughDrain(t *testing.T) {
	begin := time.Unix(123, 0)
	ms := time.Millisecond
	rs := make([]result, 2)
	for i := range rs {
		rs[i].probe = newClosedProbe(&begin, 150*ms, len(rs))
	}
	record := func(lane int, start, end time.Duration, err error) {
		rs[lane].record(time.Time{}, begin.Add(start), begin.Add(end), begin.Add(150*ms), err)
	}
	record(0, 0, 50*ms-time.Nanosecond, nil)
	record(0, 50*ms, 100*ms, nil)
	record(0, 120*ms, 258*ms, nil)
	record(1, 1*ms, 139*ms, nil)
	record(1, 140*ms, 350*ms, io.EOF)
	got := map[string]any{}
	addStallProbe(got, begin, rs, 0, 0)
	slow := got["slow_requests"].([]requestInterval)
	if len(slow) != 3 || slow[0] != (requestInterval{0, 50000, 100000}) ||
		slow[1] != (requestInterval{0, 120000, 258000}) || slow[2] != (requestInterval{1, 1000, 139000}) {
		t.Fatalf("wrong actual intervals: %v", got)
	}
	if got["max_start_us"] != 1000.0 || got["max_end_us"] != 139000.0 ||
		got["timeline_ms"] != nil || got["slow_requests_omitted"] != nil {
		t.Fatalf("unexpected timing: %v", got)
	}
}

func TestClosedProbeBoundsDetailButKeepsTheMaximum(t *testing.T) {
	begin := time.Now()
	r := result{probe: newClosedProbe(&begin, time.Hour, 2048)}
	for i := 0; i < 33; i++ {
		start := begin.Add(time.Duration(i) * time.Second)
		r.record(time.Time{}, start, start.Add(time.Duration(50+i)*time.Millisecond), begin.Add(time.Hour), nil)
	}
	got := map[string]any{}
	addStallProbe(got, begin, []result{r}, 0, 0)
	if len(got["slow_requests"].([]requestInterval)) != 32 || got["slow_requests_omitted"] != 1 ||
		got["max_end_us"] != 32082000.0 || len(r.latency) != 33 {
		t.Fatalf("unbounded or incomplete summary: %v", got)
	}
}

func TestStallProbeWithoutSlowRequests(t *testing.T) {
	begin := time.Unix(1, 0)
	var r result
	r.record(begin, begin, begin.Add(time.Millisecond), begin.Add(time.Second), nil)
	got := map[string]any{}
	addStallProbe(got, begin, []result{r}, 1, 0)
	slow := got["slow_requests"].([]requestInterval)
	if slow == nil || len(slow) != 0 || got["max_start_us"] != 0.0 || got["max_end_us"] != 1000.0 {
		t.Fatalf("expected empty intervals and a maximum: %v", got)
	}
}

func TestWindowProbeKeepsTimedBucketsThroughLongDrain(t *testing.T) {
	begin := time.Unix(1, 0)
	ms := time.Millisecond
	deadline := begin.Add(4 * ms)
	var a, b result
	a.record(begin, begin, deadline, deadline, nil)
	a.record(begin.Add(2*ms), deadline, deadline.Add(ms), deadline, nil)
	b.record(begin.Add(ms), begin.Add(ms), begin.Add(130*time.Second), deadline, nil)
	b.record(begin.Add(3*ms), begin.Add(130*time.Second), begin.Add(131*time.Second), deadline, nil)
	rs := []result{a, b}
	got := summarize(rs, 2, 1000, 4, 4*ms, 131*time.Second)
	addStallProbe(got, begin, rs, 1000, 4*ms)
	timeline, ok := got["timeline_ms"].([][3]int)
	want := [][3]int{{1, 1, 0}, {1, 1, 0}, {1, 0, 0}, {1, 0, 1}}
	if !ok || len(timeline) != len(want) {
		t.Fatalf("expected four timed buckets, got %v", got)
	}
	for i, w := range want {
		if timeline[i] != w {
			t.Errorf("bucket %d: got %v, want %v", i, timeline[i], w)
		}
	}
	if got["timeline_window_ns"] != int64(4*ms) || got["slow_requests"] != nil ||
		got["backlog_at_deadline"] != int64(3) || got["max_end_us"] != 130000000.0 ||
		got["ge_50ms"] != 2 || got["drain_ok"] != 3 {
		t.Fatalf("bad window summary: %v", got)
	}
}

func TestWindowProbeClipsFinalPartialBucket(t *testing.T) {
	begin := time.Unix(1, 0)
	window := 1500 * time.Microsecond
	deadline := begin.Add(window)
	var a result
	a.record(begin, begin, begin.Add(time.Millisecond), deadline, nil)
	a.record(begin.Add(time.Millisecond), deadline, deadline.Add(time.Nanosecond), deadline, nil)
	got := map[string]any{}
	addStallProbe(got, begin, []result{a}, 1000, window)
	timeline, ok := got["timeline_ms"].([][3]int)
	if !ok || len(timeline) != 2 || timeline[1] != [3]int{1, 0, 1} {
		t.Fatalf("bad partial bucket: %v", got)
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

func TestSummaryCountsHTTP2RefusedStreams(t *testing.T) {
	refused := http2.StreamError{StreamID: 1, Code: http2.ErrCodeRefusedStream}
	results := []result{
		{failure: refused},
		{failure: fmt.Errorf("read body: %w", refused)},
		{failure: http2.StreamError{StreamID: 3, Code: http2.ErrCodeCancel}},
		{failure: statusError(503)},
	}
	counts := summarize(results, 1, 0, 0, time.Second, time.Second)["error_counts"].(map[string]int)
	if counts["h2_refused_stream"] != 2 || counts["other"] != 1 || counts["http_503"] != 1 {
		t.Fatalf("unexpected error counts: %v", counts)
	}
}

func TestClassifyRemoteQUICErrors(t *testing.T) {
	const frameError = "http3: parsing frame failed: INTERNAL_ERROR (remote)"
	for _, tc := range []struct {
		err  error
		want string
	}{
		{&quic.TransportError{Remote: true, ErrorCode: quic.InternalError, ErrorMessage: "closed"}, "quic_internal_error"},
		{errors.New(frameError), "quic_internal_error"},
		{&quic.TransportError{ErrorCode: quic.InternalError}, "other"},
		{&quic.TransportError{Remote: true, ErrorCode: quic.FlowControlError, ErrorMessage: frameError}, "other"},
		{&http3.Error{Remote: true, ErrorCode: http3.ErrCodeInternalError}, "other"},
		{&quic.ApplicationError{Remote: true, ErrorCode: 1}, "other"},
		{errors.New("http3: parsing frame failed: INTERNAL_ERROR (local)"), "other"},
		{errors.New("http3: parsing frame failed: H3_INTERNAL_ERROR (remote)"), "other"},
		{errors.New("unrelated: " + frameError), "other"},
		{errors.New(frameError + " trailing"), "other"},
	} {
		for _, err := range []error{tc.err, fmt.Errorf("read response: %w", tc.err)} {
			if got := classify(err); got != tc.want {
				t.Errorf("classify(%v) = %s, want %s", err, got, tc.want)
			}
		}
	}
}

func TestSummaryCountsRemoteHTTP3Errors(t *testing.T) {
	var results []result
	for code, class := range map[http3.ErrCode]string{
		http3.ErrCodeRequestRejected: "h3_request_rejected",
		http3.ErrCodeExcessiveLoad:   "h3_excessive_load",
		http3.ErrCodeRequestCanceled: "other",
	} {
		for _, remote := range []bool{true, false} {
			want := class
			if !remote {
				want = "other"
			}
			for _, err := range []error{
				&http3.Error{Remote: remote, ErrorCode: code},
				&quic.StreamError{Remote: remote, ErrorCode: quic.StreamErrorCode(code)},
				&quic.ApplicationError{Remote: remote, ErrorCode: quic.ApplicationErrorCode(code)},
			} {
				for _, failure := range []error{err, fmt.Errorf("read response: %w", err)} {
					if got := classify(failure); got != want {
						t.Errorf("classify(%v) = %s, want %s", failure, got, want)
					}
					results = append(results, result{failure: failure})
				}
			}
		}
	}
	results = append(results, result{failure: statusError(503)}, result{failure: &quic.TransportError{Remote: true, ErrorCode: quic.InternalError}})
	counts := summarize(results, 1, 0, 0, time.Second, time.Second)["error_counts"].(map[string]int)
	if counts["h3_request_rejected"] != 6 || counts["h3_excessive_load"] != 6 || counts["other"] != 24 ||
		counts["http_503"] != 1 || counts["quic_internal_error"] != 1 {
		t.Fatalf("unexpected error counts: %v", counts)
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
		{1 << 32, time.Second, 131072},
	} {
		if got := sampleCapacity(1000, tc.warmup, 2*time.Second, tc.scheduled, 32); got != tc.want {
			t.Errorf("%+v: got %d", tc, got)
		}
	}
}

func TestSampleCapacityFixedRate(t *testing.T) {
	for _, tc := range []struct {
		scheduled int64
		lanes     int
		want      int
	}{
		{1, 2048, 1},
		{800_000, 512, 1563},
		{3_000_000, 512, 5860},
		{1 << 22, 512, 8192},
		{1<<22 + 1, 512, 8192},
		{math.MaxInt64, 3, (1 << 22) / 3},
	} {
		if got := sampleCapacity(0, 0, 15*time.Second, tc.scheduled, tc.lanes); got != tc.want {
			t.Errorf("%+v: got %d", tc, got)
		}
	}
}

func TestOriginSteadyAllocations(t *testing.T) {
	const request = "GET /bench HTTP/1.1\r\nHost: localhost\r\n\r\n"
	source := strings.NewReader(request)
	reader := bufio.NewReader(source)
	packet := []byte("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
	if got := testing.AllocsPerRun(100, func() {
		source.Reset(request)
		reader.Reset(source)
		serveOrigin(reader, io.Discard, packet)
	}); got != 0 {
		t.Fatalf("got %.0f allocations per request, want 0", got)
	}
}

func TestOriginRequestBoundaries(t *testing.T) {
	const get = "GET /bench HTTP/1.1\r\n"
	const request = get + "\r\n"
	const response = "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok"
	packet := []byte(response)
	long := "X: " + strings.Repeat("a", 8192-3)
	for _, tc := range []struct {
		name  string
		input string
		want  int
	}{
		{"keepalive", request + get + "Host: localhost\r\n\r\n", 2},
		{"bad method", "POST /bench HTTP/1.1\r\n\r\n" + request, 0},
		{"bad path", "GET / HTTP/1.1\r\n\r\n", 0},
		{"bare LF request", "GET /bench HTTP/1.1\n\r\n", 0},
		{"bare LF header", get + "\n", 0},
		{"incomplete request", request + "GET /bench HTTP/1.1\r", 1},
		{"incomplete headers", get + "Host: localhost\r\n", 0},
		{"fragment CRLF", get + long + "\r\n", 0},
		{"fragment followed by headers", get + long + "\r\nX: y\r\n\r\n" + request, 2},
		{"incomplete fragment", get + long, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var out bytes.Buffer
			serveOrigin(bufio.NewReader(strings.NewReader(tc.input)), &out, packet)
			if out.String() != strings.Repeat(response, tc.want) {
				t.Fatalf("unexpected response %q", out.String())
			}
		})
	}
}

type failedOriginWriter struct{ calls int }

func (w *failedOriginWriter) Write(p []byte) (int, error) {
	w.calls++
	return 0, io.ErrClosedPipe
}

func TestOriginStopsOnWriteFailure(t *testing.T) {
	const get = "GET /bench HTTP/1.1\r\n\r\n"
	w := new(failedOriginWriter)
	serveOrigin(bufio.NewReader(strings.NewReader(get+get)), w, []byte("response"))
	if w.calls != 1 {
		t.Fatalf("origin attempted %d writes after a failed response", w.calls)
	}
}
