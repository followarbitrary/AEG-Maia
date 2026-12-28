package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
	"github.com/quic-go/quic-go/logging"
)

const (
	h3Prefix = 4 << 10
	h3Tail   = 64 << 10
	h3Pace   = 20 * time.Millisecond
)

// Simulate an external ingress withholding new connections. This cannot
// change the running old binary. Existing GET/POST streams never use the gate.
type h3ProbeGate struct {
	mu sync.RWMutex
}

func (g *h3ProbeGate) run(probe func()) {
	if g != nil {
		g.mu.RLock()
		defer g.mu.RUnlock()
	}
	probe()
}

func (g *h3ProbeGate) pause() func() time.Duration {
	start := preciseNow()
	// A waiting writer blocks new probes while active requests finish.
	g.mu.Lock()
	return func() time.Duration {
		g.mu.Unlock()
		return preciseNow() - start
	}
}

type h3Run struct {
	addr         string
	clients      int
	tls          *tls.Config
	m            *metrics
	origin       *httptest.Server
	ctx          context.Context
	cancel       context.CancelFunc
	wg           sync.WaitGroup
	ready        chan struct{}
	failed       chan error
	release      chan struct{}
	gate         *h3ProbeGate
	probeSockets int
	probes       []*quic.Transport
	remote       *net.UDPAddr
	nextProbe    atomic.Uint64
	progress     *probeProgress
	finishWait   time.Duration

	phase   atomic.Uint32
	old     [3]h3Packets
	fresh   h3Packets
	repeats []h3Repeat

	mu      sync.Mutex
	ok      map[string]int
	errors  map[string]int
	samples map[string]string
}

func newH3(dir, addr string, clients int, m *metrics, gate *h3ProbeGate, probeSockets int, traceRepeats bool) (workload, string, error) {
	if clients < 1 || clients > 2048-4 {
		return nil, "", fmt.Errorf("HTTP/3 requires 1 to 2044 established clients, leaving room for 4 fresh probes")
	}
	cfg, err := h3Certificate(dir)
	if err != nil {
		return nil, "", err
	}
	ctx, cancel := context.WithCancel(context.Background())
	h := &h3Run{
		addr: addr, clients: clients, m: m, tls: cfg, gate: gate, probeSockets: probeSockets,
		ctx: ctx, cancel: cancel, release: make(chan struct{}),
		ready: make(chan struct{}, 2*clients), failed: make(chan error, 1),
		ok: make(map[string]int), errors: make(map[string]int), samples: make(map[string]string),
	}
	if traceRepeats {
		h.repeats = make([]h3Repeat, clients)
	}
	if probeSockets > 0 {
		h.remote, err = net.ResolveUDPAddr("udp4", addr)
		if err != nil {
			cancel()
			return nil, "", err
		}
	}
	h.origin = httptest.NewServer(http.HandlerFunc(h.serve))
	conf := fmt.Sprintf(`
[modules.http]
version = "v3"
listen = [%q]
max_connections_per_ip = 0
max_connections = 2048
max_buffer_bytes = 268435456
proxy_max_in_flight = 4096
max_body_bytes = %d
idle_timeout_ms = 180000
body_timeout_ms = 180000
write_timeout_ms = 180000
min_read_bytes_per_sec = 0
access_log = false
[modules.http.tls]
certificate = "leaf.pem"
private_key = "leaf.key"
server_names = ["localhost"]
[[modules.http.routes]]
path = "/health"
body = "ok"
[[modules.http.routes]]
path = "/slow"
proxy_max_in_flight = 2048
proxy_pass = %[3]q
[[modules.http.routes]]
path = "/slow"
method = "POST"
proxy_max_in_flight = 2048
proxy_pass = %[3]q
`, addr, h3Prefix+h3Tail, h.origin.Listener.Addr().String())
	return h, conf, nil
}

func h3Certificate(dir string) (*tls.Config, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	leaf := &x509.Certificate{
		SerialNumber: big.NewInt(1), DNSNames: []string{"localhost"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, leaf, leaf, &key.PublicKey, key)
	if err != nil {
		return nil, err
	}
	private, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return nil, err
	}
	public := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	if err := os.WriteFile(filepath.Join(dir, "leaf.pem"), public, 0600); err != nil {
		return nil, err
	}
	if err := os.WriteFile(filepath.Join(dir, "leaf.key"), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: private}), 0600); err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(public) {
		return nil, fmt.Errorf("invalid HTTP/3 leaf")
	}
	return &tls.Config{RootCAs: roots, ServerName: "localhost", NextProtos: []string{"h3"}}, nil
}

// QUIC loss declarations and probe timeouts are transport observations at the
// client. They don't measure UDP drops directly or include server-side loss.
type h3Packets struct {
	sent, lost, pto             atomic.Uint64
	requestBytes, repeatedBytes atomic.Uint64
}

func (p *h3Packets) counts() map[string]uint64 {
	return map[string]uint64{
		"sent": p.sent.Load(), "declared_lost": p.lost.Load(), "pto": p.pto.Load(),
		"request_bytes": p.requestBytes.Load(), "repeated_request_bytes": p.repeatedBytes.Load(),
	}
}

// Each connection opens at most two request streams (0 and 4). quic-go
// emits new bytes in order per stream. Count repeated offsets even if a PTO
// retransmits a different frame size or crosses a measurement boundary.
type h3Offsets [2]logging.ByteCount

func (end *h3Offsets) record(p *h3Packets, frames []logging.Frame, trace *h3Trace, pn logging.PacketNumber) {
	for _, frame := range frames {
		f, ok := frame.(*logging.StreamFrame)
		if !ok || (f.StreamID != 0 && f.StreamID != 4) || f.Length == 0 {
			continue
		}
		i := f.StreamID / 4
		p.requestBytes.Add(uint64(f.Length))
		repeated := min(f.Length, max(0, end[i]-f.Offset))
		if repeated > 0 {
			p.repeatedBytes.Add(uint64(repeated))
		}
		if trace != nil {
			trace.sent(p, pn, f, repeated)
		}
		end[i] = max(end[i], f.Offset+f.Length)
	}
}

func (h *h3Run) dial(ctx context.Context, client int) (quic.Connection, error) {
	fresh := client < 0
	packets := func() *h3Packets {
		if fresh {
			return &h.fresh
		}
		return &h.old[h.phase.Load()]
	}
	cfg := &quic.Config{
		DisablePathMTUDiscovery: true, Versions: []quic.Version{quic.Version1},
		Tracer: func(context.Context, logging.Perspective, quic.ConnectionID) *logging.ConnectionTracer {
			var offsets h3Offsets
			var trace *h3Trace
			if !fresh && h.repeats != nil {
				trace = &h3Trace{sample: &h.repeats[client], finish: &h.old[2]}
			}
			tracer := &logging.ConnectionTracer{
				SentLongHeaderPacket: func(*logging.ExtendedHeader, logging.ByteCount, logging.ECN, *logging.AckFrame, []logging.Frame) {
					packets().sent.Add(1)
				},
				SentShortHeaderPacket: func(hdr *logging.ShortHeader, _ logging.ByteCount, _ logging.ECN, _ *logging.AckFrame, frames []logging.Frame) {
					p := packets()
					p.sent.Add(1)
					offsets.record(p, frames, trace, hdr.PacketNumber)
				},
				LostPacket: func(logging.EncryptionLevel, logging.PacketNumber, logging.PacketLossReason) {
					packets().lost.Add(1)
				},
				UpdatedPTOCount: func(n uint32) {
					if trace != nil {
						trace.ptoCount = n
					}
					if n != 0 {
						packets().pto.Add(1)
					}
				},
			}
			if trace != nil {
				trace.watch(tracer)
			}
			return tracer
		},
	}
	if fresh && len(h.probes) > 0 {
		// Only reuse UDP sockets. Each probe has its own QUIC connection,
		// handshake and request. Never retry failed application operations.
		i := (h.nextProbe.Add(1) - 1) % uint64(len(h.probes))
		return h.probes[i].Dial(ctx, h.remote, h.tls, cfg)
	}
	return quic.DialAddr(ctx, h.addr, h.tls, cfg)
}

func (h *h3Run) closeProbes() {
	for _, t := range h.probes {
		t.Close()
		t.Conn.Close()
	}
}

func h3Payload(id int) []byte {
	p := make([]byte, h3Prefix+h3Tail)
	for i := 0; i < len(p); i += 8 {
		binary.BigEndian.PutUint64(p[i:], uint64(id)<<32|uint64(i))
	}
	return p
}

// A timestamp from a shared monotonic clock measures delivery latency
// independently of origin pacing. A zero timestamp marks the last frame.
func h3Frame(id int, seq uint32, stamp time.Duration) [1024]byte {
	var p [1024]byte
	for i := 0; i < len(p); i += 16 {
		binary.BigEndian.PutUint32(p[i:], uint32(id))
		binary.BigEndian.PutUint32(p[i+4:], seq)
		binary.BigEndian.PutUint64(p[i+8:], uint64(stamp))
	}
	return p
}

func (h *h3Run) serve(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.Atoi(r.Header.Get("X-Test-Flow"))
	if err != nil || id < 0 || id >= h.clients || r.URL.Path != "/slow" || r.ProtoMajor != 1 {
		w.WriteHeader(400)
		return
	}
	if r.Method == "POST" {
		want := h3Payload(id)
		prefix := make([]byte, h3Prefix)
		if _, err := io.ReadFull(r.Body, prefix); err != nil || !bytes.Equal(prefix, want[:h3Prefix]) {
			w.WriteHeader(400)
			return
		}
		h.ready <- struct{}{}
		tail, err := io.ReadAll(io.LimitReader(r.Body, h3Tail+1))
		if err != nil || !bytes.Equal(tail, want[h3Prefix:]) {
			w.WriteHeader(400)
			return
		}
		w.Write(want)
		return
	}
	ticker := time.NewTicker(h3Pace)
	defer ticker.Stop()
	for seq := uint32(0); ; seq++ {
		frame := h3Frame(id, seq, preciseNow())
		if _, err := w.Write(frame[:]); err != nil || http.NewResponseController(w).Flush() != nil {
			return
		}
		select {
		case <-r.Context().Done():
			return
		case <-h.release:
			end := h3Frame(id, seq+1, 0)
			w.Write(end[:])
			return
		case <-ticker.C:
		}
	}
}

func h3Response(c *http3.ClientConn, req *http.Request) (io.ReadCloser, error) {
	res, err := c.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	if res.ProtoMajor != 3 || res.StatusCode != 200 {
		res.Body.Close()
		return nil, fmt.Errorf("unexpected %s status %d", res.Proto, res.StatusCode)
	}
	return res.Body, nil
}

func h3Check(body io.Reader, want []byte) error {
	data, err := io.ReadAll(io.LimitReader(body, int64(len(want))+1))
	if err != nil {
		return err
	}
	if !bytes.Equal(data, want) {
		return fmt.Errorf("body mismatch, received %d bytes, expected %d", len(data), len(want))
	}
	return nil
}

type h3Suffix struct {
	release <-chan struct{}
	io.Reader
}

func (s h3Suffix) Read(p []byte) (int, error) {
	<-s.release
	return s.Reader.Read(p)
}

func (h *h3Run) transfer(c *http3.ClientConn, id int, method string) error {
	var upload []byte
	var reader io.Reader
	if method == "POST" {
		upload = h3Payload(id)
		reader = io.MultiReader(bytes.NewReader(upload[:h3Prefix]), h3Suffix{h.release, bytes.NewReader(upload[h3Prefix:])})
	}
	req, err := http.NewRequestWithContext(h.ctx, method, "https://localhost/slow", reader)
	if err != nil {
		return err
	}
	req.ContentLength = int64(len(upload))
	req.Header.Set("X-Test-Flow", strconv.Itoa(id))
	body, err := h3Response(c, req)
	if err != nil {
		return err
	}
	defer body.Close()
	if method == "POST" {
		return h3Check(body, upload)
	}
	var frame [1024]byte
	for seq := uint32(0); ; seq++ {
		if _, err := io.ReadFull(body, frame[:]); err != nil {
			return fmt.Errorf("frame %d: %w", seq, err)
		}
		stamp := time.Duration(binary.BigEndian.Uint64(frame[8:]))
		if frame != h3Frame(id, seq, stamp) {
			return fmt.Errorf("invalid frame %d", seq)
		}
		if stamp == 0 {
			select {
			case <-h.release:
				return h3Check(body, nil)
			default:
				return fmt.Errorf("early end of download")
			}
		}
		h.m.record("h3_frame", preciseNow()-stamp, nil)
		if seq == 0 {
			h.ready <- struct{}{}
		}
	}
}

func (h *h3Run) result(kind string, start time.Duration, err error) {
	h.m.record(kind, preciseNow()-start, err)
	h.mu.Lock()
	defer h.mu.Unlock()
	if err == nil {
		h.ok[kind]++
		return
	}
	h.errors[kind]++
	if h.errors[kind] == 1 {
		h.samples[kind] = err.Error()
	}
	select {
	case h.failed <- fmt.Errorf("%s: %w", kind, err):
	default:
	}
}

func (h *h3Run) established(id int, dialing chan struct{}) {
	defer h.wg.Done()
	select {
	case dialing <- struct{}{}:
	case <-h.ctx.Done():
		return
	}
	start := preciseNow()
	q, err := h.dial(h.ctx, id)
	<-dialing
	h.result("h3_dial", start, err)
	if err != nil {
		return
	}
	defer q.CloseWithError(0, "")
	c := new(http3.Transport).NewClientConn(q)
	done := make(chan struct{})
	go func() {
		h.result("h3_post", preciseNow(), h.transfer(c, id, "POST"))
		close(done)
	}()
	h.result("h3_get", preciseNow(), h.transfer(c, id, "GET"))
	<-done
}

// Count completions on the unmodified direct path. Sampling takes the
// normal result lock only at the two edges of the first activation.
type probeCounts struct {
	ok, dialErrors, requestErrors int
}

func (h *h3Run) completedProbes() probeCounts {
	h.mu.Lock()
	defer h.mu.Unlock()
	return probeCounts{h.ok["h3_health"], h.errors["h3_health_dial_error"], h.errors["h3_health"]}
}

func (after probeCounts) recordSince(before probeCounts, step map[string]any) {
	step["activation_health_ok"] = after.ok - before.ok
	step["activation_dial_errors"] = after.dialErrors - before.dialErrors
	step["activation_request_errors"] = after.requestErrors - before.requestErrors
}

func (h *h3Run) health(lane int) {
	defer h.wg.Done()
	for {
		select {
		case <-h.release:
			return
		default:
		}
		h.gate.run(h.healthProbe)
		if h.progress != nil {
			h.progress[lane].Add(1)
		}
	}
}

func (h *h3Run) healthProbe() {
	start := preciseNow()
	ctx, cancel := context.WithTimeout(h.ctx, 4*time.Second)
	q, err := h.dial(ctx, -1)
	if err != nil {
		h.result("h3_health_dial_error", start, err)
	} else {
		req, _ := http.NewRequestWithContext(ctx, "GET", "https://localhost/health", nil)
		body, err := h3Response(new(http3.Transport).NewClientConn(q), req)
		if err == nil {
			err = h3Check(body, []byte("ok"))
			body.Close()
		}
		h.result("h3_health", start, err)
		q.CloseWithError(0, "")
	}
	cancel()
}

func (h *h3Run) start() error {
	// Wait for the first master to own the port selected by endpoint().
	// measure() defers stop(), which also closes a partially bound pool.
	for range h.probeSockets {
		socket, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
		if err != nil {
			return fmt.Errorf("bind HTTP/3 probe socket: %w", err)
		}
		h.probes = append(h.probes, &quic.Transport{Conn: socket, ConnectionIDLength: 8})
	}
	dialing := make(chan struct{}, 16)
	for id := range h.clients {
		h.wg.Add(1)
		go h.established(id, dialing)
	}
	timer := time.NewTimer(20 * time.Second)
	defer timer.Stop()
	// Each POST prefix has to reach the origin, and each GET's first
	// complete frame has to reach this client, before the first upgrade.
	for i := range 2 * h.clients {
		select {
		case <-h.ready:
		case err := <-h.failed:
			h.cancel()
			return err
		case <-timer.C:
			h.cancel()
			return fmt.Errorf("only %d/%d old HTTP/3 streams ready", i, 2*h.clients)
		}
	}
	h.phase.Store(1)
	for lane := range min(4, h.clients) {
		h.wg.Add(1)
		go h.health(lane)
	}
	return nil
}

func (h *h3Run) stop() map[string]any {
	h.phase.Store(2)
	close(h.release)
	wait := h.finishWait
	if wait == 0 {
		wait = 20 * time.Second
	}
	timer := time.AfterFunc(wait, h.cancel)
	h.wg.Wait()
	h.closeProbes()
	timer.Stop()
	h.cancel()
	h.origin.CloseClientConnections()
	h.origin.Close()
	result := map[string]any{
		"ok": h.ok, "errors": h.errors, "samples": h.samples,
		"client_packets": map[string]any{
			"startup": h.old[0].counts(), "measured": h.old[1].counts(),
			"finish": h.old[2].counts(), "fresh": h.fresh.counts(),
		},
	}
	if h.repeats != nil {
		result["finish_repeats"] = h3RepeatReport(h.repeats)
	}
	return result
}
