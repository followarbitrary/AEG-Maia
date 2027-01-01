package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
)

// Exercise the pinned HTTP/3 codec and gzip reader without opening sockets.
type getProbeConn struct {
	quic.Connection
	stream  *getProbeStream
	streams chan *getProbeStream
	states  atomic.Int32
}

func (*getProbeConn) Context() context.Context { return context.Background() }
func (c *getProbeConn) ConnectionState() quic.ConnectionState {
	c.states.Add(1)
	return quic.ConnectionState{}
}
func (c *getProbeConn) OpenStreamSync(ctx context.Context) (quic.Stream, error) {
	s := c.stream
	if c.streams != nil {
		s = <-c.streams
	}
	s.opened = ctx
	return s, ctx.Err()
}
func (*getProbeConn) AcceptUniStream(context.Context) (quic.ReceiveStream, error) {
	return nil, io.EOF
}
func (*getProbeConn) OpenUniStream() (quic.SendStream, error) { return getSettingsSink{}, nil }

type getSettingsSink struct{ quic.SendStream }

func (getSettingsSink) Write(p []byte) (int, error) { return len(p), nil }

type getProbeStream struct {
	quic.Stream
	id                quic.StreamID
	opened            context.Context
	request           bytes.Buffer
	reply             io.Reader
	fins              int
	closeErr          error
	cancelOnReadClose context.CancelFunc
	resets            atomic.Int32
	blockWrite        bool
	interrupted       bool
	interrupt         chan struct{}
	once              sync.Once
}

func (*getProbeStream) Context() context.Context  { return context.Background() }
func (s *getProbeStream) StreamID() quic.StreamID { return s.id }
func (s *getProbeStream) Write(p []byte) (int, error) {
	if s.blockWrite {
		return s.wait()
	}
	return s.request.Write(p)
}
func (s *getProbeStream) Close() error                     { s.fins++; return s.closeErr }
func (s *getProbeStream) CancelWrite(quic.StreamErrorCode) { s.resets.Add(1) }
func (s *getProbeStream) CancelRead(quic.StreamErrorCode) {
	if s.cancelOnReadClose != nil {
		s.cancelOnReadClose()
	}
	s.unblock()
}
func (s *getProbeStream) SetDeadline(time.Time) error { s.unblock(); return nil }
func (s *getProbeStream) unblock() {
	if s.interrupt != nil {
		s.once.Do(func() { close(s.interrupt) })
	}
}
func (s *getProbeStream) Read(p []byte) (int, error) {
	if s.fins != 1 {
		return 0, errors.New("missing request FIN")
	}
	n, err := s.reply.Read(p)
	if n == 0 && err == io.EOF && s.interrupt != nil {
		return s.wait()
	}
	return n, err
}
func (s *getProbeStream) wait() (int, error) {
	select {
	case <-s.interrupt:
		s.interrupted = true
		return 0, os.ErrDeadlineExceeded
	case <-time.After(time.Second):
		return 0, errors.New("blocked stream was not interrupted")
	}
}

func getTemplate(t *testing.T) *http.Request {
	t.Helper()
	req, err := newWorkload(0, 0, 1).request(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return req
}

func TestDirectH3GET(t *testing.T) {
	// Static QPACK entries 24, 25 and 43 are :status 103, :status 200
	// and content-encoding gzip. Use the same codec as RoundTrip.
	var zipped bytes.Buffer
	zw := gzip.NewWriter(&zipped)
	if _, err := zw.Write([]byte("ok")); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	wire := bytes.Repeat([]byte{1, 3, 0, 0, 0xd8}, 5)
	wire = append(wire, 1, 4, 0, 0, 0xd9, 0xeb, 0, byte(zipped.Len()))
	wire = append(wire, zipped.Bytes()...)
	template := getTemplate(t)
	var want []byte
	for i := 0; i < 3; i++ {
		stream := &getProbeStream{reply: bytes.NewReader(wire)}
		conn := &getProbeConn{stream: stream}
		client := new(http3.Transport).NewClientConn(conn)
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		var err error
		if i == 0 {
			res, readErr := client.RoundTrip(template.WithContext(ctx))
			err = check(res, readErr, 3)
			want = bytes.Clone(stream.request.Bytes())
		} else {
			err = getH3(ctx, client, template)
		}
		cancel()
		if err != nil || stream.opened != ctx || stream.fins != 1 || len(want) == 0 || !bytes.Equal(stream.request.Bytes(), want) {
			t.Fatalf("pass %d: err=%v FIN=%d request=%x want=%x", i, err, stream.fins, stream.request.Bytes(), want)
		}
		if i > 0 && conn.states.Load() != 0 {
			t.Fatalf("GET copied the unused TLS connection state %d times", conn.states.Load())
		}
	}
	if len(template.Header) != 0 || template.Body != nil || template.Context().Err() != nil {
		t.Fatal("shared GET template changed")
	}
}

func TestDirectH3GETValidation(t *testing.T) {
	for _, tc := range []struct {
		name string
		wire []byte
		want error
	}{
		{"switch", []byte{1, 8, 0, 0, 0x5f, 10, 3, '1', '0', '1'}, statusError(101)},
		{"corrupt", []byte{1, 3, 0, 0, 0xd9, 0, 2, 'o', 'x'}, invalidResponse},
		{"extra", []byte{1, 3, 0, 0, 0xd9, 0, 3, 'o', 'k', '!'}, invalidResponse},
		{"informational", bytes.Repeat([]byte{1, 3, 0, 0, 0xd8}, 6), nil},
		{"deadline", nil, context.DeadlineExceeded},
		{"write deadline", nil, context.DeadlineExceeded},
		{"body deadline", []byte{1, 3, 0, 0, 0xd9, 0, 2, 'o'}, context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stream := &getProbeStream{reply: bytes.NewReader(tc.wire)}
			delay := timeout
			if tc.want == context.DeadlineExceeded {
				stream.interrupt = make(chan struct{})
				stream.blockWrite = tc.name == "write deadline"
				delay = 30 * time.Millisecond
			}
			client := new(http3.Transport).NewClientConn(&getProbeConn{stream: stream})
			ctx, cancel := context.WithTimeout(context.Background(), delay)
			defer cancel()
			err := getH3(ctx, client, getTemplate(t))
			if tc.want == nil {
				if err == nil || err.Error() != "http: too many 1xx informational responses" {
					t.Fatalf("unexpected informational response error: %v", err)
				}
			} else if !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
			if stream.interrupt != nil && (!stream.interrupted || stream.blockWrite != (stream.fins == 0)) {
				t.Fatalf("blocked operation interrupted=%t FIN=%d", stream.interrupted, stream.fins)
			}
		})
	}
}

func TestDirectH3GETResponseErrors(t *testing.T) {
	// The static table's entry 28 is :status 503. A peer can reject a
	// request with STOP_SENDING and still send an HTTP response.
	unavailable := []byte{1, 3, 0, 0, 0xdc}
	for _, tc := range []struct {
		name     string
		wire     []byte
		closeErr error
		want     error
	}{
		{"close after stop sending", unavailable, errors.New("close called for canceled stream 0"), statusError(503)},
		{"cancel at status check", unavailable, nil, statusError(503)},
		{"cancel at body check", []byte{1, 3, 0, 0, 0xd9, 0, 2, 'o', 'x'}, nil, invalidResponse},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), timeout)
			defer cancel()
			stream := &getProbeStream{reply: bytes.NewReader(tc.wire), closeErr: tc.closeErr}
			if tc.closeErr == nil {
				// check closes the body after deciding which validation error to return.
				stream.cancelOnReadClose = cancel
			}
			client := new(http3.Transport).NewClientConn(&getProbeConn{stream: stream})
			err := getH3(ctx, client, getTemplate(t))
			if !errors.Is(err, tc.want) || stream.fins != 1 || stream.resets.Load() != 0 {
				t.Fatalf("err=%v want=%v FIN=%d resets=%d", err, tc.want, stream.fins, stream.resets.Load())
			}
			if tc.closeErr == nil && !errors.Is(ctx.Err(), context.Canceled) {
				t.Fatal("body close did not cancel the request")
			}
		})
	}
}

func TestDirectH3GETConcurrentTemplate(t *testing.T) {
	const lanes = 16
	template := getTemplate(t)
	conn := &getProbeConn{streams: make(chan *getProbeStream, lanes)}
	streams := make([]*getProbeStream, lanes)
	for i := range streams {
		streams[i] = &getProbeStream{id: quic.StreamID(i * 4), reply: bytes.NewReader([]byte{1, 3, 0, 0, 0xd9, 0, 2, 'o', 'k'})}
		conn.streams <- streams[i]
	}
	client := new(http3.Transport).NewClientConn(conn)
	start := make(chan struct{})
	done := make(chan error, lanes)
	for range streams {
		go func() {
			<-start
			ctx, cancel := context.WithTimeout(context.Background(), timeout)
			defer cancel()
			done <- getH3(ctx, client, template)
		}()
	}
	close(start)
	for range streams {
		if err := <-done; err != nil {
			t.Error(err)
		}
	}
	seen := make(map[context.Context]bool)
	for _, s := range streams {
		if s.opened == nil || seen[s.opened] || s.fins != 1 || s.request.Len() == 0 || !bytes.Equal(s.request.Bytes(), streams[0].request.Bytes()) {
			t.Fatalf("stream %d missing independent context, FIN or identical request", s.id)
		}
		seen[s.opened] = true
	}
	if len(template.Header) != 0 || template.Body != nil || template.Context().Err() != nil {
		t.Fatal("shared GET template changed")
	}
}
