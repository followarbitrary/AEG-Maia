// HTTP/1.1 fixed-length loopback load driver for the Windows runtime benchmark.
// Build with go build -o client.exe tools/windows-bench/client.go.
package main

import (
	"bufio"
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/bits"
	"net"
	"net/netip"
	"os"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
	"unsafe"
)

var (
	addr        = flag.String("addr", "", "127.0.0.1:port")
	path        = flag.String("path", "/ok", "HTTP request path")
	concurrency = flag.Int("c", 64, "independent connections")
	warmup      = flag.Duration("warmup", time.Second, "untimed warmup")
	duration    = flag.Duration("duration", 5*time.Second, "measurement interval")
	size        = flag.Int("size", 2, "expected body bytes (ok for two, otherwise all x)")
	upload      = flag.Int("upload", 0, "POST this many x bytes instead of GET")
	ca          = flag.String("ca", "", "PEM certificate or CA for verified localhost TLS with HTTP/1.1")
	short       = flag.Bool("close", false, "close after each request")
	rate        = flag.Int("rate", 0, "aggregate offered requests/s, zero for closed loop")
	ramp        = flag.Duration("ramp", 0, "spread initial starts over the first part of warmup")
	retryDelay  = flag.Duration("retry-delay", time.Millisecond, "pause after a failed I/O attempt")
	series      = flag.String("series", "", "optional per-second CSV output")
)

// Windows Go monotonic time can advance in coarse ticks on this host.
// Measure individual round trips with the high-resolution performance counter.
var kernel = syscall.NewLazyDLL("kernel32.dll")
var query = kernel.NewProc("QueryPerformanceCounter")
var frequency = readCounter(kernel.NewProc("QueryPerformanceFrequency"))

func readCounter(proc *syscall.LazyProc) int64 {
	var value int64
	if ok, _, err := proc.Call(uintptr(unsafe.Pointer(&value))); ok == 0 {
		panic(err)
	}
	return value
}

type counts struct {
	OK       int64 `json:"ok"`
	Errors   int64 `json:"errors"`
	Busy     int64 `json:"status503"`
	IOErrors int64 `json:"io_errors"`
	Bad      int64 `json:"bad"`
	Bytes    int64 `json:"bytes"`
	Connects int64 `json:"connects"`
	max, sum time.Duration
}

func (a *counts) add(b counts) {
	a.OK += b.OK
	a.Errors += b.Errors
	a.Busy += b.Busy
	a.IOErrors += b.IOErrors
	a.Bad += b.Bad
	a.Bytes += b.Bytes
	a.Connects += b.Connects
	a.sum += b.sum
	a.max = max(a.max, b.max)
}

func (a counts) mean() float64 {
	return float64(a.sum) / 1e3 / float64(max(a.OK, 1))
}

// A fixed histogram per connection avoids shared writes. Buckets are 1 us
// through 511 us and then double in width at each power of two. Report
// nearest-rank upper bounds (less than 0.4% extra at longer latencies).
type histogram [8192]uint64

func (h *histogram) record(d time.Duration) {
	us := uint64((d + time.Microsecond - 1) / time.Microsecond)
	shift := max(0, bits.Len64(us)-9)
	h[(us>>shift)+uint64(shift*256)]++
}

func (h *histogram) quantile(n, p int64) uint64 {
	if n == 0 {
		return 0
	}
	target := uint64((n*p + 99) / 100)
	for i, c := range h {
		if c >= target {
			shift := max(i/256-1, 0)
			return uint64((i-shift*256+1)<<shift) - 1
		}
		target -= c
	}
	panic("missing sample")
}

// Map allocation and error inspection are restricted to failed attempts.
type breakdown map[string]int64

func errorKey(stage string, err error) string {
	var code syscall.Errno
	var netErr net.Error
	switch {
	case errors.As(err, &code):
		return stage + ":" + strconv.Itoa(int(code))
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return stage + ":eof"
	case errors.As(err, &netErr) && netErr.Timeout():
		return stage + ":timeout"
	default:
		return stage + ":other"
	}
}

func (b *breakdown) record(key string) {
	if *b == nil {
		*b = make(breakdown)
	}
	(*b)[key]++
}
func (b breakdown) add(other breakdown) {
	for k, n := range other {
		b[k] += n
	}
}

type stream struct {
	failure string
	conn    net.Conn
	r       *bufio.Reader
	buf     []byte
	config  *tls.Config
}

func (s *stream) fail(stage string, err error) (int, bool) {
	s.failure = errorKey(stage, err)
	return 0, true
}

func (s *stream) close() {
	if s.conn != nil {
		s.conn.Close()
		s.conn = nil
	}
}

// exchange returns status and whether the stream must close. Zero is an
// I/O failure and -1 an unexpected response. Only verified 200s contribute
// bytes and latency. Reject non-fixed-length responses to avoid misframing.
func (s *stream) exchange(req, want []byte) (int, bool) {
	if s.conn == nil {
		if s.config != nil {
			c, err := tls.DialWithDialer(&net.Dialer{Timeout: 3 * time.Second}, "tcp4", *addr, s.config)
			if err != nil {
				return s.fail("tls", err)
			}
			if c.ConnectionState().NegotiatedProtocol != "http/1.1" {
				c.Close()
				return -1, true
			}
			s.conn = c
		} else {
			c, err := net.DialTimeout("tcp4", *addr, 3*time.Second)
			if err != nil {
				return s.fail("dial", err)
			}
			s.conn = c
		}
		s.r.Reset(s.conn)
	}
	if err := s.conn.SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
		return s.fail("deadline", err)
	}
	if _, err := s.conn.Write(req); err != nil {
		return s.fail("write", err)
	}
	line, err := s.r.ReadSlice('\n')
	if err != nil {
		return s.fail("read", err)
	}
	if len(line) < 13 || !bytes.HasPrefix(line, []byte("HTTP/1.1 ")) || line[12] != ' ' {
		return -1, true
	}
	switch string(line[9:12]) {
	case "503":
		return 503, true
	case "200":
	default:
		return -1, true
	}
	length, closeAfter := -1, *short
	for {
		line, err = s.r.ReadSlice('\n')
		if err != nil {
			return s.fail("read", err)
		}
		if bytes.Equal(line, []byte("\r\n")) {
			break
		}
		key, val, found := bytes.Cut(line, []byte(":"))
		if !found {
			return -1, true
		}
		switch {
		case bytes.EqualFold(key, []byte("Content-Length")):
			if length != -1 {
				return -1, true
			}
			length, err = strconv.Atoi(string(bytes.TrimSpace(val)))
			if err != nil {
				return -1, true
			}
		case bytes.EqualFold(key, []byte("Transfer-Encoding")):
			return -1, true
		case bytes.EqualFold(key, []byte("Connection")) && bytes.EqualFold(bytes.TrimSpace(val), []byte("close")):
			closeAfter = true
		}
	}
	if length != len(want) {
		return -1, true
	}
	for len(want) > 0 {
		n := min(len(want), len(s.buf))
		if _, err := io.ReadFull(s.r, s.buf[:n]); err != nil {
			return s.fail("read", err)
		}
		if !bytes.Equal(want[:n], s.buf[:n]) {
			return -1, true
		}
		want = want[n:]
	}
	return 200, closeAfter
}

type result struct {
	hist                   histogram
	rows                   []counts
	incomplete             int64
	ioErrors, warmupErrors breakdown
}

func run(id int, res *result, req, want []byte, config *tls.Config, start, end time.Time) {
	s := stream{r: bufio.NewReaderSize(nil, 8192), buf: make([]byte, min(32768, len(want))), config: config}
	defer s.close()
	first := start.Add(-*warmup)
	next := first
	rampStart := first.Add(*ramp * time.Duration(id) / time.Duration(*concurrency))
	var period time.Duration
	if *rate > 0 {
		next = next.Add(time.Duration(id) * time.Second / time.Duration(*rate))
		period = time.Duration(*concurrency) * time.Second / time.Duration(*rate)
		// Retain the original pacing phase even while staggering dials.
		if next.Before(rampStart) {
			next = next.Add((1 + (rampStart.Sub(next)-1)/period) * period)
		}
	} else {
		next = rampStart
	}
	for {
		if !next.Before(end) {
			return
		}
		if wait := time.Until(next); wait > 0 {
			time.Sleep(wait)
		}
		t := time.Now()
		if !t.Before(end) {
			return
		}
		if period > 0 {
			// Skip missed slots instead of queueing unbounded work. Latency
			// starts at dispatch, so compare skipped alongside percentiles.
			next = next.Add(((t.Sub(next) / period) + 1) * period)
		}
		dial := s.conn == nil
		beginQPC := readCounter(query)
		status, closeAfter := s.exchange(req, want)
		elapsedQPC := readCounter(query) - beginQPC
		finish := time.Now()
		if closeAfter {
			s.close()
		}
		// Count only requests whose start and completion both fall in
		// the measured interval. Connects counts all dials started within it.
		if !t.Before(start) {
			if dial {
				res.rows[int(t.Sub(start)/time.Second)].Connects++
			}
			if !finish.Before(end) {
				res.incomplete++
				return
			}
			row := &res.rows[int(finish.Sub(start)/time.Second)]
			if status == 200 {
				elapsed := time.Duration(float64(elapsedQPC) * 1e9 / float64(frequency))
				res.hist.record(elapsed)
				row.sum += elapsed
				row.max = max(row.max, elapsed)
				row.OK++
				row.Bytes += int64(len(want))
			} else {
				row.Errors++
				switch status {
				case 0:
					row.IOErrors++
					res.ioErrors.record(s.failure)
				case 503:
					row.Busy++
				default:
					row.Bad++
				}
			}
		} else if status == 0 {
			res.warmupErrors.record(s.failure)
		}
		if status == 0 {
			time.Sleep(min(*retryDelay, time.Until(end)))
		}
	}
}

func writeSeries(rows []counts) error {
	f, err := os.Create(*series)
	if err != nil {
		return err
	}
	out := bufio.NewWriter(f)
	fmt.Fprintln(out, "second,seconds,ok,errors,status503,io_errors,bad,bytes,connects,mean_us,max_us")
	for i, row := range rows {
		dt := min(time.Second, *duration-time.Duration(i)*time.Second)
		fmt.Fprintf(out, "%d,%.9f,%d,%d,%d,%d,%d,%d,%d,%.3f,%.3f\n", i+1, dt.Seconds(), row.OK, row.Errors, row.Busy, row.IOErrors, row.Bad, row.Bytes, row.Connects, row.mean(), float64(row.max)/1e3)
	}
	if err = out.Flush(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

func loadTLS(filename string) (*tls.Config, error) {
	if filename == "" {
		return nil, nil
	}
	data, err := os.ReadFile(filename)
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(data) {
		return nil, fmt.Errorf("no PEM certificates in %q", filename)
	}
	return &tls.Config{
		RootCAs:    roots,
		ServerName: "localhost",
		NextProtos: []string{"http/1.1"},
	}, nil
}

// Build one immutable wire image for all connections before timing starts.
func request(target string, closeAfter bool, bodyBytes int) []byte {
	mode := "keep-alive"
	if closeAfter {
		mode = "close"
	}
	if bodyBytes == 0 {
		return []byte(fmt.Sprintf("GET %s HTTP/1.1\r\nHost: localhost\r\nConnection: %s\r\n\r\n", target, mode))
	}
	head := fmt.Sprintf("POST %s HTTP/1.1\r\nHost: localhost\r\nConnection: %s\r\nContent-Length: %d\r\n\r\n", target, mode, bodyBytes)
	req := make([]byte, len(head)+bodyBytes)
	copy(req, head)
	for i := len(head); i < len(req); i++ {
		req[i] = 'x'
	}
	return req
}

func main() {
	flag.Parse()
	dest, err := netip.ParseAddrPort(*addr)
	if err != nil || dest.Addr() != netip.MustParseAddr("127.0.0.1") || dest.Port() == 0 ||
		*concurrency < 1 || *concurrency > 4096 ||
		*duration <= 0 || *duration > time.Hour || *warmup < 0 || *warmup > time.Hour ||
		*ramp < 0 || *ramp > *warmup || *retryDelay < 0 ||
		*size < 0 || *size > 64<<20 || *upload < 0 || *upload > 64<<20 || *rate < 0 || *rate > 1e8 ||
		!strings.HasPrefix(*path, "/") || strings.ContainsAny(*path, "\r\n\t ") {
		flag.Usage()
		os.Exit(2)
	}
	config, err := loadTLS(*ca)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	req := request(*path, *short, *upload)
	want := bytes.Repeat([]byte("x"), *size)
	if *size == 2 {
		want = []byte("ok")
	}
	results := make([]result, *concurrency)
	rows := make([]counts, (*duration+time.Second-1)/time.Second)
	for i := range results {
		results[i].rows = make([]counts, len(rows))
	}
	start := time.Now().Add(*warmup + 20*time.Millisecond)
	end := start.Add(*duration)
	var wg sync.WaitGroup
	wg.Add(len(results))
	for i := range results {
		go func(i int) { defer wg.Done(); run(i, &results[i], req, want, config, start, end) }(i)
	}
	time.Sleep(time.Until(start))
	fmt.Fprintln(os.Stderr, "READY")
	time.Sleep(time.Until(end))
	fmt.Fprintln(os.Stderr, "DONE")
	wg.Wait()
	var total counts
	var hist histogram
	var incomplete int64
	failures, warmFailures := make(breakdown), make(breakdown)
	for i := range results {
		r := &results[i]
		for j, row := range r.rows {
			rows[j].add(row)
		}
		for j, c := range r.hist {
			hist[j] += c
		}
		incomplete += r.incomplete
		failures.add(r.ioErrors)
		warmFailures.add(r.warmupErrors)
	}
	for _, row := range rows {
		total.add(row)
	}
	if *series != "" {
		if err = writeSeries(rows); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}
	scheduled := int64(*rate)*int64(*duration/time.Second) + int64(*rate)*int64(*duration%time.Second)/1e9
	skipped := max(scheduled-total.OK-total.Errors-incomplete, 0)
	json.NewEncoder(os.Stdout).Encode(struct {
		counts
		IOBreakdown       breakdown `json:"io_breakdown"`
		WarmupIOBreakdown breakdown `json:"warmup_io_breakdown"`
		Seconds           float64   `json:"seconds"`
		Incomplete        int64     `json:"incomplete"`
		Skipped           int64     `json:"skipped"`
		Mean              float64   `json:"mean_us"`
		P50               uint64    `json:"p50_us"`
		P95               uint64    `json:"p95_us"`
		P99               uint64    `json:"p99_us"`
		Max               float64   `json:"max_us"`
	}{
		IOBreakdown: failures, WarmupIOBreakdown: warmFailures,
		counts: total, Seconds: duration.Seconds(), Incomplete: incomplete, Skipped: skipped,
		Mean: total.mean(), P50: hist.quantile(total.OK, 50), P95: hist.quantile(total.OK, 95),
		P99: hist.quantile(total.OK, 99), Max: float64(total.max) / 1e3,
	})
}
