package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/quic-go/quic-go/logging"
)

func TestRequestByteRepeatsSpanPhasesAndExcludeControlStreams(t *testing.T) {
	var end h3Offsets
	var before, finish h3Packets
	end.record(&before, []logging.Frame{
		&logging.StreamFrame{StreamID: 0, Length: 40},
		&logging.StreamFrame{StreamID: 4, Length: 80},
	}, nil, 0)
	end.record(&finish, []logging.Frame{
		&logging.StreamFrame{StreamID: 0, Offset: 40, Length: 5},
		&logging.StreamFrame{StreamID: 4, Offset: 60, Length: 50},
		&logging.StreamFrame{StreamID: 4, Offset: 30, Length: 10},
		&logging.StreamFrame{StreamID: 2, Length: 100},
		&logging.PingFrame{},
	}, nil, 0)
	got := finish.counts()
	if got["request_bytes"] != 65 || got["repeated_request_bytes"] != 30 || before.repeatedBytes.Load() != 0 {
		t.Fatalf("request accounting: %v", got)
	}
}

func TestH3TraceKeepsFirstFinishRepeatAndFollowsOriginalAck(t *testing.T) {
	var end h3Offsets
	var startup, finish h3Packets
	var sample h3Repeat
	trace := h3Trace{sample: &sample, finish: &finish}
	var tracer logging.ConnectionTracer
	trace.watch(&tracer)
	send := func(p *h3Packets, pn logging.PacketNumber, id logging.StreamID, offset, length logging.ByteCount) {
		end.record(p, []logging.Frame{&logging.StreamFrame{StreamID: id, Offset: offset, Length: length}}, &trace, pn)
	}
	ack := func(pn logging.PacketNumber) {
		tracer.ReceivedShortHeaderPacket(nil, 0, 0, []logging.Frame{
			&logging.AckFrame{AckRanges: []logging.AckRange{{Smallest: pn, Largest: pn}}},
		})
	}
	send(&startup, 1, 0, 0, 100)
	send(&startup, 2, 4, 0, 10)
	send(&startup, 3, 4, 5, 10)
	ack(2)
	if sample.Repeated != 0 || startup.repeatedBytes.Load() != 5 {
		t.Fatal("startup repeat leaked into the finish sample")
	}
	var rtt logging.RTTStats
	rtt.UpdateRTT(4*time.Millisecond, 0, time.Now())
	rtt.SetMaxAckDelay(5 * time.Millisecond)
	tracer.UpdatedMetrics(&rtt, 100, 80, 2)
	trace.ptoCount = 1
	send(&finish, 4, 4, 15, 5)
	send(&finish, 5, 4, 12, 10)
	send(&finish, 6, 4, 16, 4)
	ack(4)
	tracer.UpdatedMetrics(&rtt, 120, 0, 0)
	if sample.Original != 3 || sample.Packet != 5 || sample.Repeated != 8 || sample.Stream != 4 ||
		sample.Offset != 12 || sample.LargestAck != 2 || sample.OriginalAckAfter != -1 ||
		sample.PTOCount != 1 || sample.InFlight != 80 || sample.BasePTO != rtt.PTO(true).Microseconds() ||
		sample.LastAck < 0 || sample.LastReceived < 0 || sample.Elapsed < 0 || sample.GoElapsed < 0 {
		t.Fatalf("wrong first repeat sample: %+v", sample)
	}
	ack(3)
	if sample.OriginalAckAfter < 0 || finish.repeatedBytes.Load() != 12 || finish.requestBytes.Load() != 19 {
		t.Fatalf("missing late ACK or incorrect totals: %+v %v", sample, finish.counts())
	}
}

func TestH3TraceBoundsPreserveTotals(t *testing.T) {
	var end h3Offsets
	var finish h3Packets
	var sample h3Repeat
	trace := h3Trace{sample: &sample, finish: &finish}
	send := func(i int) {
		end.record(&finish, []logging.Frame{&logging.StreamFrame{
			StreamID: 0, Offset: logging.ByteCount(i), Length: 1,
		}}, &trace, logging.PacketNumber(i))
	}
	for i := range len(trace.first) + 1 {
		send(i)
	}
	send(len(trace.first))
	if sample.Original != -1 || sample.Elapsed != -1 || finish.repeatedBytes.Load() != 1 {
		t.Fatalf("untracked range: %+v", sample)
	}
	var samples [42]h3Repeat
	for i := 1; i < len(samples); i++ {
		samples[i] = sample
	}
	report := h3RepeatReport(samples[:])
	got := report["samples"].([]h3Repeat)
	if report["clients"] != 41 || len(got) != 32 || got[0].Client != 1 || got[31].Client != 32 {
		t.Fatalf("incorrect sample limit or client count: %v", report)
	}
}

func TestH3ConfigMatchesAssembly(t *testing.T) {
	r := run{options: options{Mode: "h3"}, dir: t.TempDir()}
	const config = "[modules.http]\nlisten=['127.0.0.1:8443']\n"
	for _, tc := range []struct {
		env  string
		echo bool
	}{
		{"AEG_MAIA_TEST_BIN", true},
		{"AEG_MAIA_TLS_TEST_BIN", false},
	} {
		t.Run(tc.env, func(t *testing.T) {
			binary := os.Getenv(tc.env)
			if binary == "" {
				t.Skip("requires an assembled Maia binary")
			}
			if err := r.writeConfig(binary, config); err != nil {
				t.Fatal(err)
			}
			data, err := os.ReadFile(filepath.Join(r.dir, "maia.toml"))
			if err != nil {
				t.Fatal(err)
			}
			want := config
			if tc.echo {
				want += "\n[modules.echo]\nlisten=[]\n"
			}
			if string(data) != want {
				t.Fatalf("incorrect listener configuration: %s", data)
			}
		})
	}
}

func TestInitialH3MigrationOptions(t *testing.T) {
	for _, tc := range []struct {
		opts options
		want bool
	}{
		{options{Mode: "h3", Baseline: true}, true},
		{options{Mode: "h3", H3ProbeSockets: 64}, true},
		{options{Mode: "h3", H3TraceRepeats: true}, true},
		{options{Mode: "h3", H3FinishWait: time.Minute}, true},
		{options{Mode: "h3", H3FinishWait: -1}, false},
		{options{Mode: "udp", H3FinishWait: time.Minute}, false},
		{options{Mode: "h3", InitialBinary: "old", H3Ingress: "proxy"}, true},
		{options{Mode: "h3", InitialBinary: "old", H3Ingress: "proxy", H3KeepPrimary: true}, true},
		{options{Mode: "h3", InitialBinary: "old", H3Ingress: "proxy", QuiesceInitialH3: true}, false},
		{options{Mode: "h3", InitialBinary: "old", H3Ingress: "proxy", Baseline: true}, false},
		{options{Mode: "h3", H3Ingress: "proxy"}, false},
		{options{Mode: "h3", H3KeepPrimary: true}, false},
		{options{Mode: "udp", InitialBinary: "old", H3Ingress: "proxy"}, false},
		{options{Mode: "udp", H3TraceRepeats: true}, false},
		{options{Mode: "h3", H3ProbeSockets: -1}, false},
		{options{Mode: "h3", H3ProbeSockets: 2049}, false},
		{options{Mode: "tcp", H3ProbeSockets: 64}, false},
		{options{Mode: "tcp", InitialBinary: "old"}, true},
		{options{Mode: "h3", InitialBinary: "old", QuiesceInitialH3: true}, true},
		{options{Mode: "h3", QuiesceInitialH3: true}, false},
		{options{Mode: "udp", InitialBinary: "old", QuiesceInitialH3: true}, false},
		{options{Mode: "tcp", InitialBinary: "old", QuiesceInitialH3: true}, false},
		{options{Mode: "h3", InitialBinary: "old", Baseline: true, QuiesceInitialH3: true}, false},
		{options{Mode: "h3", InitialBinary: "old", Baseline: true}, false},
	} {
		if tc.opts.validLoad() != tc.want {
			t.Errorf("validLoad(%+v) should be %t", tc.opts, tc.want)
		}
	}
}

func TestDirectProbeCountsExcludeEarlierCompletionsAndOldUploads(t *testing.T) {
	h := &h3Run{
		ok:     map[string]int{"h3_health": 10, "h3_dial": 256},
		errors: map[string]int{"h3_health": 2, "h3_health_dial_error": 3},
	}
	before := h.completedProbes()
	h.ok["h3_health"] += 8
	h.errors["h3_post"]++
	h.errors["h3_health_dial_error"]++
	h.errors["h3_health"] += 2
	step := map[string]any{}
	h.completedProbes().recordSince(before, step)
	if step["activation_health_ok"] != 8 || step["activation_dial_errors"] != 1 || step["activation_request_errors"] != 2 {
		t.Fatalf("wrong direct handoff counts: %v", step)
	}
}

func TestProbeProgressRequiresNewWorkOnEveryLane(t *testing.T) {
	var p probeProgress
	p[0].Store(90)
	p[1].Store(3)
	done := p.nextRound(2)
	p[0].Add(100)
	p[1].Add(1)
	if done() {
		t.Fatal("an old in-flight completion counted as a new probe")
	}
	p[1].Add(1)
	if !done() {
		t.Fatal("inactive lanes must not delay handoff")
	}
}

func TestH3ProbeSocketsBindAtStartAndCloseOnFailure(t *testing.T) {
	server, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	var m metrics
	m.rotate()
	w, _, err := newH3(t.TempDir(), server.LocalAddr().String(), 1, &m, nil, 2, false)
	if err != nil {
		t.Fatal(err)
	}
	h := w.(*h3Run)
	defer func() {
		probes := h.probes
		h.stop()
		for _, probe := range probes {
			if err := probe.Conn.SetReadDeadline(time.Now()); !errors.Is(err, net.ErrClosed) {
				t.Errorf("probe socket left open after failed startup: %v", err)
			}
		}
	}()
	if len(h.probes) != 0 {
		t.Fatal("probe sockets bound during configuration")
	}
	// Abort once the pool is bound, before any health probes can run.
	h.failed <- io.ErrUnexpectedEOF
	if err := h.start(); err != io.ErrUnexpectedEOF {
		t.Fatalf("unexpected startup result: %v", err)
	}
	if len(h.probes) != 2 {
		t.Fatalf("bound %d probe sockets, want 2", len(h.probes))
	}
}

func TestInitialH3PauseWaitsForProbesAndResumes(t *testing.T) {
	var gate h3ProbeGate
	started := make(chan struct{}, 2)
	finish := make(chan struct{})
	for range 2 {
		go gate.run(func() {
			started <- struct{}{}
			<-finish
		})
	}
	timeout := time.After(3 * time.Second)
	for range 2 {
		select {
		case <-started:
		case <-timeout:
			t.Fatal("probes did not start concurrently")
		}
	}
	paused := make(chan func() time.Duration, 1)
	go func() { paused <- gate.pause() }()
	// Wait until the writer is queued without relying on a scheduling delay.
	for gate.mu.TryRLock() {
		gate.mu.RUnlock()
		select {
		case <-timeout:
			t.Fatal("pause did not block new probes")
		default:
			runtime.Gosched()
		}
	}
	next := make(chan struct{})
	go gate.run(func() { close(next) })
	finish <- struct{}{}
	select {
	case <-paused:
		t.Fatal("pause returned with an active probe")
	default:
	}
	close(finish)
	var resume func() time.Duration
	select {
	case resume = <-paused:
	case <-timeout:
		t.Fatal("pause did not finish after both probes completed")
	}
	select {
	case <-next:
		t.Fatal("probe started during the handoff")
	default:
	}
	if resume() <= 0 {
		t.Fatal("missing pause duration")
	}
	select {
	case <-next:
	case <-timeout:
		t.Fatal("probe did not resume")
	}
}

func TestHistogramQuantiles(t *testing.T) {
	var h histogram
	h.add(3*time.Second, io.EOF)
	if h.failed != 1 || h.count != 0 || h.maxUS != 0 || h.quantile(99) != 0 {
		t.Fatal("failed request contributed to latency statistics")
	}
	for _, us := range []int64{0, 1, 62, 63, 64, 65, 127, 128, 1_000_001, 2_000_000} {
		h.add(time.Duration(us)*time.Microsecond, nil)
	}
	// Sub-microsecond samples count as 1 us. Above 63 us we report the
	// bucket's inclusive upper bound, capped at the actual maximum.
	for p, want := range map[int64]int64{
		1: 1, 30: 62, 40: 63, 41: 65, 50: 65, 60: 65,
		70: 127, 80: 131, 90: 1_015_807, 99: 2_000_000, 100: 2_000_000,
	} {
		if got := h.quantile(p); got != want {
			t.Errorf("p%d = %d us, want %d", p, got, want)
		}
	}
}

func TestRotateSeparatesPhasesAndFailures(t *testing.T) {
	var m metrics
	m.rotate()
	m.start = time.Now().Add(-time.Second)
	m.record("tcp", 12*time.Microsecond, nil)
	m.record("tcp", 18*time.Microsecond, nil)
	m.record("tcp", time.Second, io.EOF)
	m.record("connect", time.Second, io.EOF)
	first := m.rotate()
	tcp := first["tcp"].(map[string]any)
	if tcp["ok"] != int64(2) || tcp["errors"] != int64(1) ||
		tcp["per_s"] != 2/first["seconds"].(float64) ||
		tcp["p50_us"] != int64(12) || tcp["p99_us"] != int64(18) || tcp["max_us"] != int64(18) {
		t.Fatalf("unexpected first phase: %v", first)
	}
	connect := first["connect"].(map[string]any)
	if connect["ok"] != int64(0) || connect["errors"] != int64(1) || connect["max_us"] != int64(0) {
		t.Fatalf("unexpected failed probe: %v", connect)
	}
	m.record("tcp", time.Microsecond, nil)
	second := m.rotate()
	next := second["tcp"].(map[string]any)
	if second["connect"] != nil || next["ok"] != int64(1) || next["errors"] != int64(0) ||
		next["max_us"] != int64(1) || tcp["ok"] != int64(2) {
		t.Fatalf("metrics leaked across phases: %v, %v", first, second)
	}
	// Exercise the non-positive elapsed-time guard deterministically, even
	// on machines where two consecutive clock reads always differ.
	m.start = time.Now().Add(time.Hour)
	m.record("tcp", time.Microsecond, nil)
	short := m.rotate()
	if _, err := json.Marshal(short); err != nil || short["seconds"].(float64) <= 0 {
		t.Fatalf("unusable short phase: %v, %v", short, err)
	}
}

func TestEchoStreamIdentity(t *testing.T) {
	for _, tc := range []struct {
		name, pid, request, wantErr string
	}{
		{"same_worker", "41", "7/1", ""},
		{"changed_worker", "42", "7/1", "worker changed"},
		{"invalid_worker", "0", "7/1", "invalid worker PID"},
		{"wrong_client", "41", "8/1", "unexpected echo"},
		{"stale_sequence", "41", "7/0", "unexpected echo"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, server := net.Pipe()
			s := echoStream{conn: client, r: bufio.NewReader(client)}
			defer s.close()
			go func() {
				defer server.Close()
				r := bufio.NewReader(server)
				for seq, reply := range []string{"pid=41 request=7/0", "pid=" + tc.pid + " request=" + tc.request} {
					line, err := r.ReadString('\n')
					if err != nil || line != fmt.Sprintf("7/%d\n", seq) {
						return
					}
					fmt.Fprintf(server, "generation=1 slot=0 %s\n", reply)
				}
			}()
			deadline := time.Now().Add(3 * time.Second)
			if err := s.echo("", 7, 0, deadline); err != nil {
				t.Fatal(err)
			}
			err := s.echo("", 7, 1, deadline)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatal(err)
				}
			} else if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("expected error containing %q, got %v", tc.wantErr, err)
			}
			if s.pid != 41 {
				t.Fatalf("original worker PID changed to %d", s.pid)
			}
		})
	}
}

func TestUDPAccountsForMissingDuplicateAndCorruptEchoes(t *testing.T) {
	server, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	if err := server.SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	var m metrics
	m.rotate()
	w, err := newUDP(server.LocalAddr().String(), 1, 100, 32, &m)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.start(); err != nil {
		t.Fatal(err)
	}
	defer w.stop()
	// Answer the first request twice, corrupt the next payload and drop
	// all others. The sender can advance independently of the test clock.
	packet := make([]byte, 32)
	for i, copies := range []int{2, 1, 0} {
		n, peer, err := server.ReadFromUDP(packet)
		if err != nil || n != len(packet) {
			t.Fatalf("read %d bytes: %v", n, err)
		}
		if i == 1 {
			packet[16] ^= 1
		}
		for range copies {
			if _, err := server.WriteToUDP(packet, peer); err != nil {
				t.Fatal(err)
			}
		}
	}
	stats := w.stop()
	sent := stats["sent"].(int64)
	if sent < 3 || stats["unique"] != int64(1) || stats["lost"] != sent-1 ||
		stats["first_missing"] != int64(2) || stats["last_missing"] != sent ||
		stats["duplicate"] != int64(1) || stats["corrupt"] != int64(1) ||
		stats["write_errors"] != int64(0) || stats["read_errors"] != int64(0) {
		t.Fatalf("UDP accounting: %v", stats)
	}
	phase := m.rotate()["udp"].(map[string]any)
	if phase["ok"] != int64(1) || phase["errors"] != int64(1) {
		t.Fatalf("duplicate or missing datagram counted as a completed echo: %v", phase)
	}
}
