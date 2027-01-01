// Isolated load generator. One persistent connection per H1 lane;
// H2/H3 lanes share explicit client connections without automatic redial.
package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"net"
	"net/http"
	"net/netip"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
	"golang.org/x/crypto/sha3"
	"golang.org/x/net/http2"
)

const timeout = 4 * time.Second
const server = "127.0.0.1:9843"
const defaultOrigin = "127.0.0.1:9844"
const slowThresholdMS = 50
const maxTimeline = 120 * time.Second

var expected = "ok"

// Match run.py's binary fixture independently. Generate once, before warmup.
func staticBody(size int) string {
	h := sha3.NewShake256()
	h.Write([]byte("maia-http-load"))
	var body strings.Builder
	body.Grow(size)
	if _, err := io.CopyN(&body, h, int64(size)); err != nil {
		log.Fatal(err)
	}
	return body.String()
}

type workload struct {
	wire, upload        []byte
	headBytes, pipeline int
}

func newWorkload(headBytes, uploadBytes, pipeline int) *workload {
	if uploadBytes > 0 {
		head := fmt.Sprintf("POST /bench HTTP/1.1\r\nHost: localhost\r\nContent-Length: %d\r\n\r\n", uploadBytes)
		wire := make([]byte, len(head)+uploadBytes)
		copy(wire, head)
		upload := wire[len(head):]
		for i := range upload {
			upload[i] = 'y'
		}
		return &workload{wire: wire, upload: upload, headBytes: len(head), pipeline: 1}
	}
	head := h1Request(headBytes)
	return &workload{wire: []byte(strings.Repeat(head, pipeline)), headBytes: len(head), pipeline: pipeline}
}

func (w *workload) request(ctx context.Context) (*http.Request, error) {
	const url = "https://" + server + "/bench"
	if len(w.upload) > 0 {
		// Each multiplexed stream needs its own cursor over the same immutable bytes.
		return http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(w.upload))
	}
	return http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
}

func (w *workload) reportH1(summary map[string]any) {
	summary["h1_head_bytes"] = w.headBytes
	if w.pipeline > 1 {
		// Count only complete, verified batches. Preserve their original timings.
		summary["pipeline"] = w.pipeline
		summary["latency_unit"] = "batch"
		summary["requests_ok"] = summary["ok"].(int) * w.pipeline
		summary["requests_within"] = summary["within"].(int) * w.pipeline
		summary["request_rps"] = summary["rps"].(float64) * float64(w.pipeline)
	}
}

// Cross-host fixtures use explicit numeric addresses within the test network.
func validFixtureAddress(value string) bool {
	endpoint, err := netip.ParseAddrPort(value)
	ip := endpoint.Addr()
	return err == nil && endpoint.Port() != 0 && ip.Is4() && (ip.IsLoopback() || ip.IsPrivate())
}

func origin(listen string) {
	listener, err := net.Listen("tcp4", listen)
	if err != nil {
		log.Fatal(err)
	}
	packet := []byte(fmt.Sprintf("HTTP/1.1 200 OK\r\nContent-Length: %d\r\n\r\n%s", len(expected), expected))
	fmt.Println("ready")
	for {
		conn, err := listener.Accept()
		if err != nil {
			log.Fatal(err)
		}
		go func() {
			defer conn.Close()
			serveOrigin(bufio.NewReader(conn), conn, packet)
		}()
	}
}

// The reader belongs to one connection. All writers share the immutable response.
func serveOrigin(r *bufio.Reader, w io.Writer, packet []byte) {
	for {
		line, err := r.ReadSlice('\n')
		if err != nil || !bytes.Equal(line, []byte("GET /bench HTTP/1.1\r\n")) {
			return
		}
		for {
			header, err := r.ReadSlice('\n')
			if err == bufio.ErrBufferFull {
				// Drain the rest of a long header. Its last fragment can be
				// exactly CRLF without being the end of the header block.
				for err == bufio.ErrBufferFull {
					_, err = r.ReadSlice('\n')
				}
				if err != nil {
					return
				}
				continue
			}
			if err != nil {
				return
			}
			if bytes.Equal(header, []byte("\r\n")) {
				break
			}
		}
		if n, err := w.Write(packet); err != nil || n != len(packet) {
			return
		}
	}
}

type statusError int

func (e statusError) Error() string { return fmt.Sprintf("unexpected status=%d", e) }

var invalidResponse = errors.New("invalid response")

func classify(err error) string {
	var code statusError
	var stream http2.StreamError
	var ne net.Error
	switch {
	case errors.As(err, &code):
		return fmt.Sprintf("http_%d", code)
	case errors.As(err, &stream) && stream.Code == http2.ErrCodeRefusedStream:
		return "h2_refused_stream"
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return "eof"
	case errors.As(err, &ne) && ne.Timeout():
		return "timeout"
	case errors.Is(err, syscall.ECONNRESET), errors.Is(err, syscall.EPIPE):
		return "reset"
	case errors.Is(err, invalidResponse):
		return "invalid_response"
	default:
		return classifyQUIC(err)
	}
}

func classifyQUIC(err error) string {
	var transport *quic.TransportError
	var h3 *http3.Error
	var stream *quic.StreamError
	var app *quic.ApplicationError
	var code http3.ErrCode
	var remote bool
	switch {
	case errors.As(err, &transport):
		if transport.Remote && transport.ErrorCode == quic.InternalError {
			return "quic_internal_error"
		}
	case errors.As(err, &h3):
		code, remote = h3.ErrorCode, h3.Remote
	case errors.As(err, &stream):
		code, remote = http3.ErrCode(stream.ErrorCode), stream.Remote
	case errors.As(err, &app):
		code, remote = http3.ErrCode(app.ErrorCode), app.Remote
	default:
		// Match only the exact frame parser diagnostic if the transport
		// error was flattened to text. A reason string may mention any code.
		for ; err != nil; err = errors.Unwrap(err) {
			if err.Error() == "http3: parsing frame failed: INTERNAL_ERROR (remote)" {
				return "quic_internal_error"
			}
		}
	}
	if !remote {
		return "other"
	}
	switch code {
	case http3.ErrCodeRequestRejected:
		return "h3_request_rejected"
	case http3.ErrCodeExcessiveLoad:
		return "h3_excessive_load"
	default:
		return "other"
	}
}

func check(res *http.Response, err error, major int) error {
	return checkBody(res, err, major, expected)
}

// Do not allocate a whole file per lane or per response.
const chunkSize = 32 << 10

// Each run uses one response size. Pool a pointer to avoid boxing the slice
// on every Put, and grow on demand so a two-byte reply needs only three bytes.
var bodyChunks = sync.Pool{New: func() any { return new([]byte) }}

func checkBody(res *http.Response, err error, major int, expected string) error {
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		return statusError(res.StatusCode)
	}
	// A short ReadFull would turn both clean EOF and a truncated stream
	// into ErrUnexpectedEOF. Require the transport to report a clean EOF.
	// Preserve the extra byte for detecting excess data in small responses
	// and the original read width even after reusing a larger buffer.
	size := min(len(expected)+1, chunkSize)
	chunk := bodyChunks.Get().(*[]byte)
	defer bodyChunks.Put(chunk)
	if cap(*chunk) < size {
		*chunk = make([]byte, size)
	}
	buf := (*chunk)[:size:size]
	n := 0
	for {
		read, err := res.Body.Read(buf)
		if read > len(expected)-n || string(buf[:read]) != expected[n:n+read] {
			return fmt.Errorf("%w: body mismatch at chunk offset %d", invalidResponse, n)
		}
		n += read
		if err == io.EOF {
			break
		}
		if err != nil {
			return fmt.Errorf("read %d of %d bytes: %w", n, len(expected), err)
		}
		if read == 0 {
			return io.ErrNoProgress
		}
	}
	if n != len(expected) || res.ProtoMajor != major ||
		(res.ContentLength >= 0 && res.ContentLength != int64(len(expected))) ||
		(major == 1 && (res.ProtoMinor != 1 || res.ContentLength < 0 || res.Close)) {
		return fmt.Errorf("%w: %s length=%d read=%d close=%t", invalidResponse, res.Proto, res.ContentLength, n, res.Close)
	}
	return nil
}

type get func() error

func clientTLSConfig(proto, file string) (*tls.Config, error) {
	if proto == "h1" {
		return nil, nil
	}
	certs := x509.NewCertPool()
	cert, err := os.ReadFile(file)
	if err != nil || !certs.AppendCertsFromPEM(cert) {
		return nil, fmt.Errorf("expected %s", file)
	}
	return &tls.Config{RootCAs: certs, ServerName: "localhost", NextProtos: []string{"h3"}}, nil
}

// Map connection indices to stable source ports before parallel dials.
// Zero preserves quic-go's ephemeral port selection for every connection.
type h3PortBase int

func h3Ports(proto string, count int) (h3PortBase, error) {
	raw, set := os.LookupEnv("H3_PORT_BASE")
	if proto != "h3" || !set {
		return 0, nil
	}
	value, err := strconv.ParseUint(raw, 10, 16)
	start := int(value)
	serverPort := int(netip.MustParseAddrPort(server).Port())
	if err != nil || start == 0 || count < 1 || count > 65536-start ||
		(start <= serverPort && serverPort < start+count) {
		return 0, fmt.Errorf("invalid H3_PORT_BASE %q for %d connections to %s", raw, count, server)
	}
	return h3PortBase(start), nil
}

func (base h3PortBase) port(i int) int {
	if base == 0 {
		return 0
	}
	return int(base) + i
}

func dialH3(ctx context.Context, config *tls.Config, port int) (quic.Connection, func(), error) {
	cfg := &quic.Config{DisablePathMTUDiscovery: true, Versions: []quic.Version{quic.Version1}}
	if port == 0 {
		conn, err := quic.DialAddr(ctx, server, config, cfg)
		if err != nil {
			return nil, nil, err
		}
		return conn, func() { conn.CloseWithError(0, "") }, nil
	}
	remote, err := net.ResolveUDPAddr("udp", server)
	if err != nil {
		return nil, nil, err
	}
	// Match DialAddr's socket family. A busy port must fail the run.
	socket, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4zero, Port: port})
	if err != nil {
		return nil, nil, err
	}
	conn, err := quic.Dial(ctx, socket, remote, config, cfg)
	if err != nil {
		socket.Close()
		return nil, nil, err
	}
	return conn, func() {
		conn.CloseWithError(0, "")
		socket.Close()
	}, nil
}

func dial(proto, target string, config *tls.Config, w *workload, verify *h1Verifier, h3Port int) (get, func(), error) {
	if proto == "h1" || proto == "tls" || proto == "h2" {
		conn, err := net.DialTimeout("tcp4", target, timeout)
		if err != nil {
			return nil, nil, err
		}
		if proto != "h1" {
			if err := conn.SetDeadline(time.Now().Add(timeout)); err != nil {
				return nil, nil, err
			}
			cfg := config.Clone()
			alpn := "http/1.1"
			if proto == "h2" {
				alpn = "h2"
			}
			cfg.NextProtos = []string{alpn}
			tc := tls.Client(conn, cfg)
			if err := tc.Handshake(); err != nil {
				return nil, nil, err
			}
			if tc.ConnectionState().NegotiatedProtocol != alpn {
				return nil, nil, fmt.Errorf("ALPN mismatch")
			}
			if err := tc.SetDeadline(time.Time{}); err != nil {
				return nil, nil, err
			}
			conn = tc
			if proto == "h2" {
				// The client starts with 100 slots until SETTINGS arrives.
				// Queue excess lanes on this connection during warmup.
				transport := http2.Transport{StrictMaxConcurrentStreams: true}
				h, err := transport.NewClientConn(tc)
				if err != nil {
					return nil, nil, err
				}
				return func() error {
					ctx, cancel := context.WithTimeout(context.Background(), timeout)
					defer cancel()
					req, err := w.request(ctx)
					if err != nil {
						return err
					}
					res, err := h.RoundTrip(req)
					return check(res, err, 2)
				}, func() { h.Close() }, nil
			}
		}
		reader := bufio.NewReader(conn)
		return func() error {
			if err := conn.SetDeadline(time.Now().Add(timeout)); err != nil {
				return err
			}
			if _, err := conn.Write(w.wire); err != nil {
				return err
			}
			return verify.readBatch(reader, w.pipeline)
		}, func() { conn.Close() }, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	conn, closeConn, err := dialH3(ctx, config, h3Port)
	if err != nil {
		return nil, nil, err
	}
	client := new(http3.Transport).NewClientConn(conn)
	if len(w.upload) == 0 {
		// Dial and DialAddr return after the handshake. Only the read-only
		// GET header template is shared. Each request owns a fresh stream,
		// deadline and cancellation callback through body verification.
		template, err := w.request(context.Background())
		if err != nil {
			closeConn()
			return nil, nil, err
		}
		return func() error {
			ctx, cancel := context.WithTimeout(context.Background(), timeout)
			defer cancel()
			return getH3(ctx, client, template)
		}, closeConn, nil
	}
	return func() error {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		req, err := w.request(ctx)
		if err != nil {
			return err
		}
		defer req.Body.Close()
		stream, err := client.OpenRequestStream(ctx)
		if err != nil {
			return err
		}
		return postH3(stream, req, w.upload)
	}, closeConn, nil
}

func getH3(ctx context.Context, client *http3.ClientConn, template *http.Request) (err error) {
	s, err := client.OpenRequestStream(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return err
	}
	// Interrupt a blocked write or read only on cancellation. Reset in the
	// caller goroutine so CancelWrite never races the request FIN.
	stop := context.AfterFunc(ctx, func() { _ = s.SetDeadline(time.Now()) })
	received := false
	defer func() {
		stop()
		// Once final headers arrive, check owns the body and closes it.
		// Preserve status and validation errors even if the context expires
		// during cleanup. A blocked body read can still hit our deadline.
		if err != nil && (!received || errors.Is(err, os.ErrDeadlineExceeded)) {
			const cancel = quic.StreamErrorCode(http3.ErrCodeRequestCanceled)
			s.CancelRead(cancel)
			s.CancelWrite(cancel)
			if ctx.Err() != nil {
				err = ctx.Err()
			}
		}
	}()
	if err := s.SendRequestHeader(template); err != nil {
		return err
	}
	// As in ClientConn.doRequest, read the response even after STOP_SENDING
	// made Close fail. The peer can still send a status or a stream error.
	_ = s.Close()
	// Match quic-go v0.48.2 ClientConn.doRequest for a bodyless request.
	// SendRequestHeader and ReadResponse own gzip negotiation and decoding.
	// A 1xx shares the stream with the next response, so don't close it.
	for interim := 0; ; interim++ {
		res, err := s.ReadResponse()
		if err != nil {
			return err
		}
		if res.StatusCode < 100 || res.StatusCode >= 200 || res.StatusCode == http.StatusSwitchingProtocols {
			received = true
			return check(res, nil, 3)
		}
		if interim == 5 {
			return errors.New("http: too many 1xx informational responses")
		}
	}
}

// Only the fixed POST fixture owns an immutable, exact-length body. Keep the
// DATA frame boundaries used by quic-go v0.48.2 without its copy buffer.
func writeH3Upload(s io.WriteCloser, upload []byte) error {
	for len(upload) > 0 {
		n := min(8<<10, len(upload))
		written, err := s.Write(upload[:n:n])
		if err != nil {
			return err
		}
		if written != n {
			return io.ErrShortWrite
		}
		upload = upload[n:]
	}
	return s.Close()
}

func postH3(s http3.RequestStream, req *http.Request, upload []byte) (err error) {
	const cancel = quic.StreamErrorCode(http3.ErrCodeRequestCanceled)
	defer func() {
		if err != nil {
			s.CancelRead(cancel)
			s.CancelWrite(cancel)
		}
	}()
	deadline, ok := req.Context().Deadline()
	if !ok || req.ContentLength != int64(len(upload)) {
		return errors.New("invalid fixed POST deadline or content length")
	}
	// One timer already belongs to the request. Arming a deadline on
	// every blocked stream write creates a new timer per DATA frame.
	stop := context.AfterFunc(req.Context(), func() {
		_ = s.SetDeadline(time.Now())
	})
	defer stop()
	if err = s.SendRequestHeader(req); err != nil {
		return err
	}

	// Read concurrently so an early rejection can interrupt a flow-controlled
	// write. Join the writer before returning or resetting the stream.
	sent := make(chan error, 1)
	go func() {
		writeErr := writeH3Upload(s, upload)
		// Both directions already expire together. Let a read timeout retain
		// its timeout classification instead of turning into a local reset.
		if writeErr != nil && !errors.Is(writeErr, os.ErrDeadlineExceeded) {
			// A peer STOP_SENDING can accompany a useful error response.
			var stop *quic.StreamError
			if !errors.As(writeErr, &stop) || !stop.Remote {
				s.CancelRead(cancel)
			}
		}
		sent <- writeErr
	}()
	res, readErr := s.ReadResponse()
	err = check(res, readErr, 3)
	var writeErr error
	select {
	case writeErr = <-sent:
	default:
		// A complete fixture response requires a complete upload. Interrupt
		// blocked writes even on an early 200, without racing Close and Reset.
		_ = s.SetWriteDeadline(time.Now())
		writeErr = <-sent
		if err == nil && errors.Is(writeErr, os.ErrDeadlineExceeded) && time.Now().Before(deadline) {
			return fmt.Errorf("%w: response before upload completion", invalidResponse)
		}
	}
	if err != nil {
		return err
	}
	return writeErr
}

type result struct {
	latency                             []time.Duration
	within, startedWithin, errorsWithin int
	failure                             error
	planned, lag                        []time.Duration
	claims                              []claim // Only populated by shared H1 dispatch.
	probe                               *closedProbe
}

// Arrivals start at t=0 and exclude the right edge. Bound both products
// duration*rate and seq*second so nanosecond arithmetic stays exact.
func planSize(rate int64, duration time.Duration) (int64, error) {
	if duration <= 0 || rate < 0 || rate > math.MaxInt64/int64(duration) {
		return 0, errors.New("invalid duration or rate, or schedule overflows nanoseconds")
	}
	if rate == 0 {
		return 0, nil
	}
	return 1 + (rate*int64(duration)-1)/int64(time.Second), nil
}

func arrivalOffset(seq, rate int64) time.Duration {
	return time.Duration(seq * int64(time.Second) / rate)
}

// Size the timed sample buffers before the start barrier. A fixed-rate lane
// has a known upper bound. For closed loops, allow some headroom over warmup.
// Cap the reservation across all lanes, never the number of recorded samples.
func sampleCapacity(warmed int, warmup, duration time.Duration, scheduled int64, lanes int) int {
	if scheduled > 0 {
		// Avoid simultaneous slice growth across lanes at 200k/s for 15s.
		// Three Duration arrays reserve at most 96 MiB of sample storage.
		limit := (1 << 22) / lanes
		return int(min(int64(limit), 1+(scheduled-1)/int64(lanes)))
	}
	if warmup <= 0 {
		return 0
	}
	limit := (1 << 20) / lanes
	estimate := 1.25 * float64(warmed) * float64(duration) / float64(warmup)
	return int(min(float64(limit), estimate))
}

func (r *result) record(scheduled, start, end, deadline time.Time, err error) {
	if start.Before(deadline) {
		r.startedWithin++
	}
	if err != nil {
		r.failure = err
		if !end.After(deadline) {
			r.errorsWithin++
		}
		return
	}
	if !end.After(deadline) {
		r.within++
	}
	latency := end.Sub(start)
	r.latency = append(r.latency, latency)
	if !scheduled.IsZero() {
		r.planned = append(r.planned, end.Sub(scheduled))
		r.lag = append(r.lag, start.Sub(scheduled))
	} else if r.probe != nil {
		r.probe.observe(start, latency)
	}
}

// Wait for the runner to read the worker and qdisc counters at both boundaries.
func barrier(in *bufio.Reader) {
	if _, err := in.ReadString('\n'); err != nil {
		log.Fatal(err)
	}
}

func main() {
	proto := flag.String("proto", "h1", "h1, tls, h2, h3, or origin")
	target := flag.String("target", server, "plain H1 server, private or loopback IPv4:port")
	listen := flag.String("origin-listen", defaultOrigin, "origin listener, private or loopback IPv4:port")
	lanes := flag.Int("c", 1, "outstanding requests")
	streams := flag.Int("streams", 32, "max concurrent requests per H2/H3 connection")
	duration := flag.Duration("duration", 2*time.Second, "timed interval")
	warmup := flag.Duration("warmup", 400*time.Millisecond, "warmup per lane")
	body := flag.Int("body-bytes", 2, "response size")
	static := flag.Int("static-bytes", 0, "expected binary file size")
	upload := flag.Int("upload-bytes", 0, "POST request body size")
	pipeline := flag.Int("pipeline", 1, "plain HTTP/1 GETs per batch")
	rate := flag.Int64("rate", 0, "scheduled arrivals per second, zero for closed loop")
	stallProbe := flag.Bool("stall-probe", false, "include timing origin, fixed-rate timeline and slow request intervals")
	windowOnly := flag.Bool("window-only", false, "limit -stall-probe timeline to the timed window and omit slow request intervals")
	dispatch := flag.String("h1-dispatch", "fixed", "fixed lanes or shared fixed-rate H1 GET schedule")
	h1Parser := flag.String("h1-parser", "auto", "plain H1 response validation: auto or stdlib")
	h1HeadBytes := flag.Int("h1-head-bytes", 0, "plain H1 request size: 0 (short) or 1024")
	flag.Parse()
	if !validDispatch(*dispatch, *proto, *rate, *upload, *pipeline) {
		log.Fatal("-h1-dispatch must be fixed or shared (shared requires -proto h1, a positive rate, GET and -pipeline 1)")
	}
	if !validFixtureAddress(*target) || (*proto != "h1" && *target != server) {
		log.Fatal("-target requires a private or loopback IPv4:port with -proto h1")
	}
	if !validFixtureAddress(*listen) || (*proto != "origin" && *listen != defaultOrigin) {
		log.Fatal("-origin-listen requires a private or loopback IPv4:port with -proto origin")
	}
	if *windowOnly && (!*stallProbe || *proto == "origin" || *rate <= 0 || *duration > maxTimeline) {
		log.Fatal("-window-only requires -stall-probe, a positive rate and a client duration up to 120s")
	}
	if (*h1Parser != "auto" && *h1Parser != "stdlib") ||
		(*h1HeadBytes != 0 && *h1HeadBytes != 1024) ||
		(*proto != "h1" && (*h1HeadBytes != 0 || *h1Parser != "auto")) {
		log.Fatal("invalid H1 settings")
	}
	if *static < 0 || *static > 8<<20 || *upload < 0 || *upload > 65536 || *pipeline < 1 || *pipeline > 256 ||
		(*static > 0 && (*body != 2 || *upload > 0 || *proto == "origin")) ||
		(*upload > 0 && (*h1HeadBytes > 0 || *proto == "origin")) ||
		(*pipeline > 1 && (*proto != "h1" || *static > 0 || *upload > 0 || *rate != 0)) {
		log.Fatal("invalid static file, upload or pipeline settings")
	}
	if *proto != "h1" || *static > 0 {
		*h1Parser = "stdlib"
	}
	scheduled, err := planSize(*rate, *duration)
	if err != nil {
		log.Fatal(err)
	}
	if flag.NArg() != 0 || *warmup < 0 || *streams < 1 || *streams > 1024 || *lanes < 1 || *lanes > 2048 {
		log.Fatal("invalid settings")
	}
	if *static > 0 {
		expected = staticBody(*static)
	} else if *body != 2 {
		if *body < 1 || *body > 65536 {
			log.Fatal("custom sizes require 1..65536 bytes")
		}
		expected = strings.Repeat("x", *body)
	}
	if *proto == "origin" {
		origin(*listen)
		return
	}
	if *proto == "h1" || *proto == "tls" {
		*streams = 1
	}
	if *proto != "h1" && *proto != "tls" && *proto != "h2" && *proto != "h3" {
		log.Fatal("invalid settings")
	}
	count := (*lanes + *streams - 1) / *streams
	ports, err := h3Ports(*proto, count)
	if err != nil {
		log.Fatal(err)
	}
	tlsConfig, err := clientTLSConfig(*proto, "cert.pem")
	if err != nil {
		log.Fatal(err)
	}
	// Writes borrow the immutable request. Each H1 connection owns its reader
	// and verifier, including any scratch space for split bodies.
	work := newWorkload(*h1HeadBytes, *upload, *pipeline)
	verifiers := make([]*h1Verifier, count)
	conns := make([]get, count)
	closeConn := make([]func(), count)
	sem := make(chan struct{}, 32)
	var wg sync.WaitGroup
	for i := range conns {
		sem <- struct{}{}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			var err error
			if *proto == "h1" || *proto == "tls" {
				verifiers[i] = newH1Verifier(expected, *h1Parser)
			}
			conns[i], closeConn[i], err = dial(*proto, *target, tlsConfig, work, verifiers[i], ports.port(i))
			if err != nil {
				log.Fatalf("dial %d [%s]: %v", i, classify(err), err)
			}
		}()
	}
	wg.Wait()
	var shared *sharedPlan
	if *dispatch == "shared" {
		shared = &sharedPlan{rate: *rate, scheduled: scheduled}
	}
	results := make([]result, *lanes)
	start := make(chan struct{})
	var begin, deadline time.Time
	var ready sync.WaitGroup
	ready.Add(*lanes)
	wg.Add(*lanes)
	for i := range results {
		go func() {
			defer wg.Done()
			request := conns[i / *streams]
			warmStart := time.Now()
			until := warmStart.Add(*warmup)
			warmed := 0
			for {
				if err := request(); err != nil {
					log.Fatalf("warmup %d [%s]: %v", i, classify(err), err)
				}
				warmed++
				if time.Now().After(until) {
					break
				}
			}
			if *proto == "h1" {
				verifiers[i].fallbacks = 0
			}
			n := sampleCapacity(warmed, time.Since(warmStart), *duration, scheduled, *lanes)
			// Shared lanes can process more than an even share. Leave room
			// for imbalance without exceeding 2^22 preallocated samples.
			if shared != nil {
				n = min(n+n/4, (1<<22) / *lanes)
			}
			r := result{latency: make([]time.Duration, 0, n)}
			if shared != nil {
				r.claims = make([]claim, 0, n)
			}
			if *rate > 0 {
				r.planned = make([]time.Duration, 0, n)
				r.lag = make([]time.Duration, 0, n)
			} else if *stallProbe {
				r.probe = newClosedProbe(&begin, *duration, *lanes)
			}
			ready.Done()
			<-start
			if shared != nil {
				shared.run(&r, begin, deadline, request)
				results[i] = r
				return
			}
			for seq := int64(i); *rate == 0 || seq < scheduled; seq += int64(*lanes) {
				var target time.Time
				if *rate > 0 {
					target = begin.Add(arrivalOffset(seq, *rate))
					if wait := time.Until(target); wait > 0 {
						time.Sleep(wait)
					}
				}
				t := time.Now()
				if *rate == 0 && !t.Before(deadline) {
					break
				}
				err := request()
				r.record(target, t, time.Now(), deadline, err)
				if err != nil {
					break
				}
			}
			results[i] = r
		}()
	}
	ready.Wait()
	in := bufio.NewReader(os.Stdin)
	fmt.Println("ready")
	barrier(in)
	begin = time.Now()
	deadline = begin.Add(*duration)
	close(start)
	wg.Wait()
	elapsed := time.Since(begin)
	fmt.Println("done")
	barrier(in)
	for _, stop := range closeConn {
		stop()
	}
	summary := summarize(results, count, *rate, scheduled, *duration, elapsed)
	if ports != 0 {
		summary["h3_port_base"] = int(ports)
	}
	if *stallProbe {
		var window time.Duration
		if *windowOnly {
			window = *duration
		}
		addStallProbe(summary, begin, results, *rate, window)
	}
	if *proto == "h1" {
		summary["h1_parser"] = *h1Parser
		summary["h1_dispatch"] = *dispatch
		work.reportH1(summary)
		fallbacks := 0
		for _, v := range verifiers {
			fallbacks += v.fallbacks
		}
		summary["h1_fallbacks"] = fallbacks
	}
	if err := json.NewEncoder(os.Stdout).Encode(summary); err != nil {
		log.Fatal(err)
	}
}

func summarize(results []result, count int, rate, scheduled int64, duration, elapsed time.Duration) map[string]any {
	classes := map[string]int{}
	startedWithin, errorsWithin := 0, 0
	var all, planned, lag []time.Duration
	failed, within := 0, 0
	firstError := ""
	for _, r := range results {
		if r.failure != nil {
			failed++
			classes[classify(r.failure)]++
			if firstError == "" {
				firstError = r.failure.Error()
			}
		}
		within += r.within
		startedWithin += r.startedWithin
		errorsWithin += r.errorsWithin
		all = append(all, r.latency...)
		planned = append(planned, r.planned...)
		lag = append(lag, r.lag...)
	}
	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
	percentile := func(m int) float64 {
		if len(all) == 0 {
			return 0
		}
		return float64(all[(len(all)*m-1)/1000]) / 1e3
	}
	summary := map[string]any{"connections": count, "ok": len(all), "errors": failed, "error": firstError, "within": within,
		"rps": float64(within) / duration.Seconds(), "elapsed_s": elapsed.Seconds(),
		"p50_us": percentile(500), "p95_us": percentile(950), "p99_us": percentile(990), "p999_us": percentile(999), "max_us": percentile(1000)}
	for _, ms := range []int{1, 5, 20, slowThresholdMS, 100, 250, 500, 1000} {
		summary[fmt.Sprintf("ge_%dms", ms)] = len(all) - sort.Search(len(all), func(i int) bool { return all[i] >= time.Duration(ms)*time.Millisecond })
	}
	summary["rate"] = rate
	summary["error_counts"] = classes
	summary["errors_within"] = errorsWithin
	summary["started_within"] = startedWithin
	summary["drain_ms"] = float64(max(0, elapsed-duration)) / 1e6
	summary["drain_ok"] = len(all) - within
	summary["drain_errors"] = failed - errorsWithin
	if rate > 0 {
		summary["scheduled"] = scheduled
		summary["backlog_at_deadline"] = scheduled - int64(within+errorsWithin)
		summary["unstarted_at_deadline"] = scheduled - int64(startedWithin)
		summary["unsent"] = scheduled - int64(len(all)+failed)
	}
	if rate > 0 && len(all) > 0 {
		for name, v := range map[string][]time.Duration{"planned": planned, "lag": lag} {
			sort.Slice(v, func(i, j int) bool { return v[i] < v[j] })
			for _, q := range []int{50, 95, 99, 100} {
				summary[fmt.Sprintf("%s_p%d_us", name, q)] = float64(v[(len(v)*q-1)/100]) / 1e3
			}
			for _, ms := range []int{5, 10, 20, 100} {
				summary[fmt.Sprintf("%s_ge_%dms", name, ms)] = len(v) - sort.Search(len(v), func(i int) bool { return v[i] >= time.Duration(ms)*time.Millisecond })
			}
		}
		// The combined sample is sorted. Per-lane slices still retain issue order.
		plannedTail(summary, results, rate, planned[(len(planned)*99-1)/100])
		if failed == 0 && int64(len(all)) == scheduled {
			windowBacklog(summary, results, rate, duration)
		}
	}
	return summary
}

// Accumulate exact request-nanoseconds as whole windows plus a remainder.
// Even a valid plan can have more than MaxInt64 request-nanoseconds in total.
type windowArea struct {
	whole int64
	rest  time.Duration
}

// span is clipped to [0, duration]. Compare first to avoid overflowing rest.
func (a *windowArea) add(span, duration time.Duration) {
	if a.rest >= duration-span {
		a.whole++
		a.rest -= duration - span
	} else {
		a.rest += span
	}
}

func (a windowArea) mean(duration time.Duration) float64 {
	return float64(a.whole) + float64(a.rest)/float64(duration)
}

// Integrate queue depth over the timed window from the original per-lane
// samples. Each request contributes only its overlap with the window, even
// if it starts or finishes during drain. No sampling timer is needed.
func windowBacklog(summary map[string]any, results []result, rate int64, duration time.Duration) {
	var serial, pool, dispatch, waiting, active, total windowArea
	var inFlight, blocked, ready, poolBlocked int64
	var shared bool
	for lane, r := range results {
		if r.claims == nil {
			// A fixed lane can have at most one unstarted request whose
			// predecessor has already completed. All later slots must wait.
			pending := len(r.planned) - r.startedWithin
			if pending > 0 && r.startedWithin <= r.within {
				ready++
				pending--
			}
			blocked += int64(pending)
		} else {
			shared = true
		}
		var previousEnd time.Duration
		for i, elapsed := range r.planned {
			seq := r.sequence(lane, len(results), i)
			due := arrivalOffset(seq, rate)
			remaining := duration - due
			if r.claims != nil && r.lag[i] >= remaining {
				// An unstarted slot was either assigned to a connection
				// before the deadline or was still waiting for the pool.
				if r.claims[i].poolWait >= remaining {
					poolBlocked++
				} else {
					ready++
				}
			}
			wait := min(r.lag[i], remaining)
			complete := min(elapsed, remaining)
			// A fixed slot cannot start before its immediate predecessor
			// finishes. With a shared schedule it waits for its claim instead.
			// Clip both at the deadline, even if an entire lane drains late.
			var unavailable time.Duration
			if r.claims == nil {
				unavailable = max(0, previousEnd-due)
				serial.add(unavailable, duration)
				previousEnd = due + complete
			} else {
				unavailable = min(r.claims[i].poolWait, remaining)
				pool.add(unavailable, duration)
			}
			dispatch.add(wait-unavailable, duration)
			waiting.add(wait, duration)
			active.add(complete-wait, duration)
			total.add(complete, duration)
			// Match record: starts must precede the deadline, while
			// completions exactly at the deadline are already counted.
			if r.lag[i] < remaining && elapsed > remaining {
				inFlight++
			}
		}
	}
	if shared {
		summary["pool_blocked_at_deadline"] = poolBlocked
	}
	summary["in_flight_at_deadline"] = inFlight
	summary["serial_blocked_at_deadline"] = blocked
	summary["ready_at_deadline"] = ready
	summary["serial_blocked_mean"] = serial.mean(duration)
	summary["pool_blocked_mean"] = pool.mean(duration)
	summary["ready_mean"] = dispatch.mean(duration)
	summary["unstarted_mean"] = waiting.mean(duration)
	summary["in_flight_mean"] = active.mean(duration)
	summary["backlog_mean"] = total.mean(duration)
}

type requestInterval struct {
	Lane    int     `json:"lane"`
	StartUS float64 `json:"start_us"`
	EndUS   float64 `json:"end_us"`
}

// Closed loops have no planned timestamps. Save only slow intervals and
// the maximum, using the request clock reads already needed by record.
type closedProbe struct {
	begin             *time.Time // Published to all lanes by the start barrier.
	longest, maxStart time.Duration
	slow              []requestInterval
	omitted           int
}

func newClosedProbe(begin *time.Time, duration time.Duration, lanes int) *closedProbe {
	// A serial lane can have at most one more slow request in drain.
	// Reserve at most 65536 intervals across all lanes before the barrier.
	n := min(int64(duration/(slowThresholdMS*time.Millisecond))+1, int64((1<<16)/lanes))
	return &closedProbe{begin: begin, longest: -1, slow: make([]requestInterval, 0, n)}
}

func (p *closedProbe) observe(start time.Time, latency time.Duration) {
	if latency <= p.longest && latency < slowThresholdMS*time.Millisecond {
		return
	}
	offset := start.Sub(*p.begin)
	if latency > p.longest {
		p.longest, p.maxStart = latency, offset
	}
	if latency >= slowThresholdMS*time.Millisecond {
		if len(p.slow) == cap(p.slow) {
			p.omitted++
			return
		}
		p.slow = append(p.slow, requestInterval{StartUS: float64(offset) / 1e3, EndUS: float64(offset+latency) / 1e3})
	}
}

// Reconstruct intervals from per-lane samples after timing. Only the origin
// uses wall time. Offsets are monotonic, including requests completed in drain.
// A nonzero window limits only the timeline, leaving whole-run totals intact.
func addStallProbe(summary map[string]any, begin time.Time, results []result, rate int64, window time.Duration) {
	summary["start_unix_ns"] = begin.UnixNano()
	if rate == 0 {
		slow := []requestInterval{}
		omitted := 0
		var peak *closedProbe
		for lane, r := range results {
			p := r.probe
			if p == nil {
				continue
			}
			if peak == nil || p.longest > peak.longest || (p.longest == peak.longest && p.maxStart < peak.maxStart) {
				peak = p
			}
			for _, interval := range p.slow {
				interval.Lane = lane
				slow = append(slow, interval)
			}
			omitted += p.omitted
		}
		summary["slow_requests"] = slow
		if omitted != 0 {
			summary["slow_requests_omitted"] = omitted
		}
		if peak != nil && peak.longest >= 0 {
			summary["max_start_us"] = float64(peak.maxStart) / 1e3
			summary["max_end_us"] = float64(peak.maxStart+peak.longest) / 1e3
		}
		return
	}
	due := func(lane, i int) time.Duration {
		return arrivalOffset(results[lane].sequence(lane, len(results), i), rate)
	}
	// Each lane is serial. Its last completion bounds all of its buckets.
	// Cap the timeline even if a long stall pushes drain far past the window.
	var last time.Duration
	failed := false
	for lane, r := range results {
		failed = failed || r.failure != nil
		if i := len(r.planned) - 1; i >= 0 {
			last = max(last, due(lane, i)+r.planned[i])
		}
	}
	var timeline [][3]int
	if window > 0 {
		summary["timeline_window_ns"] = window.Nanoseconds()
		if !failed {
			timeline = make([][3]int, 1+(window-1)/time.Millisecond)
			summary["timeline_ms"] = timeline
		}
	} else if last >= maxTimeline {
		summary["timeline_error"] = "last completion at or beyond 120 seconds"
	} else if !failed {
		timeline = make([][3]int, last/time.Millisecond+1)
		summary["timeline_ms"] = timeline
	}
	slow := []requestInterval{}
	var maxStart time.Duration
	longest := -time.Nanosecond
	for lane, r := range results {
		for i, latency := range r.latency {
			target := due(lane, i)
			start := target + r.lag[i]
			end := start + latency
			if timeline != nil {
				timeline[target/time.Millisecond][0]++
				if window == 0 || start < window {
					timeline[start/time.Millisecond][1]++
				}
				if window == 0 || end <= window {
					// record() includes completions exactly at the deadline.
					timeline[min(int(end/time.Millisecond), len(timeline)-1)][2]++
				}
			}
			if latency > longest || (latency == longest && start < maxStart) {
				longest, maxStart = latency, start
			}
			if window == 0 && latency >= slowThresholdMS*time.Millisecond {
				slow = append(slow, requestInterval{lane, float64(start) / 1e3, float64(end) / 1e3})
			}
		}
	}
	if window == 0 {
		summary["slow_requests"] = slow
	}
	if longest >= 0 {
		summary["max_start_us"] = float64(maxStart) / 1e3
		summary["max_end_us"] = float64(maxStart+longest) / 1e3
	}
}

// Split the same slow requests after measurement instead of adding percentiles
// from unrelated requests. Include all ties at the planned P99 boundary.
func plannedTail(summary map[string]any, results []result, rate int64, threshold time.Duration) {
	var blocked, ready, request, poolBlocked float64
	var shared bool
	count := 0
	lanes := int64(len(results))
	for lane, r := range results {
		for i, elapsed := range r.planned {
			if elapsed < threshold {
				continue
			}
			var prior time.Duration
			if r.claims != nil {
				shared = true
				prior = r.claims[i].poolWait
				poolBlocked += float64(prior)
			} else if i > 0 {
				// Match the integer schedule even when rate does not divide 1s.
				seq := int64(i)*lanes + int64(lane)
				gap := arrivalOffset(seq, rate) - arrivalOffset(seq-lanes, rate)
				prior = max(0, r.planned[i-1]-gap)
				blocked += float64(prior)
			}
			ready += float64(r.lag[i] - prior)
			request += float64(r.latency[i])
			count++
		}
	}
	divisor := float64(count) * 1e3
	if shared {
		summary["planned_tail_pool_blocked_mean_us"] = poolBlocked / divisor
	}
	summary["planned_tail_count"] = count
	summary["planned_tail_blocked_mean_us"] = blocked / divisor
	summary["planned_tail_ready_mean_us"] = ready / divisor
	summary["planned_tail_request_mean_us"] = request / divisor
}
