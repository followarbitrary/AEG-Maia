package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
)

// The unimplemented parts of RequestStream must stay unused.
type postProbe struct {
	http3.RequestStream
	expired                     chan struct{}
	headerErr                   error
	header                      *http.Request
	write                       func([]byte) (int, error)
	read                        func() (*http.Response, error)
	finish                      func() error
	interrupt                   chan struct{}
	readCanceled, writeCanceled atomic.Bool
}

func (p *postProbe) SetDeadline(d time.Time) error {
	if p.expired != nil && !d.After(time.Now()) {
		close(p.expired)
	}
	return nil
}

func (p *postProbe) SetWriteDeadline(d time.Time) error {
	if p.interrupt != nil && !d.IsZero() && !d.After(time.Now()) {
		close(p.interrupt)
	}
	return nil
}

func (p *postProbe) SendRequestHeader(h *http.Request) error {
	p.header = h
	return p.headerErr
}

func (p *postProbe) Write(b []byte) (int, error)           { return p.write(b) }
func (p *postProbe) ReadResponse() (*http.Response, error) { return p.read() }
func (p *postProbe) Close() error                          { return p.finish() }
func (p *postProbe) CancelRead(code quic.StreamErrorCode) {
	p.readCanceled.Store(code == quic.StreamErrorCode(http3.ErrCodeRequestCanceled))
}
func (p *postProbe) CancelWrite(code quic.StreamErrorCode) {
	p.writeCanceled.Store(code == quic.StreamErrorCode(http3.ErrCodeRequestCanceled))
}

func postFixture(t *testing.T, n int) (*http.Request, []byte) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	t.Cleanup(cancel)
	w := newWorkload(0, n, 1)
	req, err := w.request(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { req.Body.Close() })
	return req, w.upload
}

func postReply(status int, body string) (*http.Response, error) {
	return &http.Response{ProtoMajor: 3, StatusCode: status, ContentLength: int64(len(body)), Body: io.NopCloser(strings.NewReader(body))}, nil
}

func TestDirectH3Upload(t *testing.T) {
	for _, n := range []int{1, 8191, 8192, 8193, 65536} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			req, data := postFixture(t, n)
			off := 0
			fin := make(chan struct{})
			s := &postProbe{}
			s.write = func(b []byte) (int, error) {
				want := min(8192, len(data)-off)
				if s.header != req || want == 0 || len(b) != want || cap(b) != want || &b[0] != &data[off] {
					return 0, fmt.Errorf("wrong header, frame size or backing buffer at %d", off)
				}
				off += want
				return len(b), nil
			}
			s.finish = func() error { close(fin); return nil }
			s.read = func() (*http.Response, error) {
				select {
				case <-fin:
					return postReply(200, "ok")
				case <-req.Context().Done():
					return nil, req.Context().Err()
				}
			}
			err := postH3(s, req, data)
			if err != nil || off != len(data) || s.readCanceled.Load() || s.writeCanceled.Load() {
				t.Fatalf("sent=%d/%d err=%v", off, n, err)
			}
		})
	}
}

func TestDirectH3EarlyReply(t *testing.T) {
	for _, status := range []int{200, 413} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			req, data := postFixture(t, 65536)
			started := make(chan struct{})
			s := &postProbe{interrupt: make(chan struct{})}
			var interrupted bool
			s.write = func([]byte) (int, error) {
				close(started)
				select {
				case <-s.interrupt:
					interrupted = true
					return 0, os.ErrDeadlineExceeded
				case <-req.Context().Done():
					return 0, req.Context().Err()
				}
			}
			s.read = func() (*http.Response, error) {
				select {
				case <-started:
					return postReply(status, "ok")
				case <-req.Context().Done():
					return nil, req.Context().Err()
				}
			}
			err := postH3(s, req, data)
			var want error = statusError(status)
			if status == 200 {
				want = invalidResponse
			}
			if !errors.Is(err, want) || !interrupted || !s.readCanceled.Load() || !s.writeCanceled.Load() {
				t.Fatalf("early response did not interrupt and join writer: interrupted=%v err=%v", interrupted, err)
			}
		})
	}
}

func TestDirectH3Failures(t *testing.T) {
	fail := errors.New("test failure")
	for _, name := range []string{"deadline", "header", "length", "short", "stop", "close", "read", "corrupt", "timeout"} {
		t.Run(name, func(t *testing.T) {
			req, data := postFixture(t, 4096)
			s := &postProbe{}
			want := fail
			s.read = func() (*http.Response, error) { return postReply(200, "ok") }
			s.write = func(b []byte) (int, error) { return len(b), nil }
			s.finish = func() error { return nil }
			switch name {
			case "deadline":
				ctx, cancel := context.WithCancel(req.Context())
				defer cancel()
				req = req.WithContext(ctx)
				s.expired = make(chan struct{})
				s.read = func() (*http.Response, error) {
					cancel()
					select {
					case <-s.expired:
						return nil, os.ErrDeadlineExceeded
					case <-time.After(time.Second):
						return nil, errors.New("stream was not interrupted")
					}
				}
				want = os.ErrDeadlineExceeded
			case "header":
				s.headerErr = fail
			case "length":
				req.ContentLength++
				want = nil
			case "short":
				s.write = func(b []byte) (int, error) { return len(b) - 1, nil }
				s.finish = nil
				want = io.ErrShortWrite
			case "stop":
				s.write = func([]byte) (int, error) { return 0, &quic.StreamError{Remote: true} }
				s.finish = nil
				s.read = func() (*http.Response, error) { return postReply(403, "denied") }
				want = statusError(403)
			case "close":
				s.finish = func() error { return fail }
			case "read":
				s.read = func() (*http.Response, error) { return nil, fail }
			case "corrupt":
				s.read = func() (*http.Response, error) { return postReply(200, "ox") }
				want = invalidResponse
			case "timeout":
				s.read = func() (*http.Response, error) { return nil, os.ErrDeadlineExceeded }
				want = os.ErrDeadlineExceeded
			}
			err := postH3(s, req, data)
			if err == nil || (want != nil && !errors.Is(err, want)) || !s.readCanceled.Load() || !s.writeCanceled.Load() {
				t.Fatalf("error=%v expected=%v canceled=%v/%v", err, want, s.readCanceled.Load(), s.writeCanceled.Load())
			}
		})
	}
}
