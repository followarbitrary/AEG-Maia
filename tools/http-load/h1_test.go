package main

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"strings"
	"testing"
	"testing/iotest"
)

const responseHead = "HTTP/1.1 200 OK\r\nX-Request-Id: 0123456789abcdef0123456789abcdef\r\nDate: Sun, 06 Nov 1994 08:49:37 GMT\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: 2\r\n\r\n"

func TestH1Request(t *testing.T) {
	if got := h1Request(0); got != "GET /bench HTTP/1.1\r\nHost: localhost\r\n\r\n" {
		t.Fatal(got)
	}
	b := h1Request(1024)
	if len(b) != 1024 || !strings.HasPrefix(b, strings.TrimSuffix(h1Request(0), "\r\n")+"X-Pad: ") || !strings.HasSuffix(b, "\r\n\r\n") {
		t.Fatal(b)
	}
}

func TestH1Response(t *testing.T) {
	for _, tc := range []struct{ name, wire, want string }{
		{"canonical", responseHead + "ok", ""},
		{"custom", "HTTP/1.1 200 OK\r\nX-Meta: a\r\ncontent-length: 2\r\n\r\nok", ""},
		{"wrong body", responseHead + "ox", "invalid_response"},
		{"early EOF", responseHead + "o", "eof"},
		{"wrong length", strings.Replace(responseHead, "Length: 2", "Length: 1", 1) + "ok", "invalid_response"},
		{"status", "HTTP/1.1 503 Busy\r\nContent-Length: 0\r\n\r\n", "http_503"},
		{"version", strings.Replace(responseHead, "1.1", "1.0", 1) + "ok", "invalid_response"},
		{"close", strings.Replace(responseHead, "Date:", "Connection: close\r\nDate:", 1) + "ok", "invalid_response"},
		{"chunked", "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\nok\r\n0\r\n\r\n", "invalid_response"},
		{"invalid date value", strings.Replace(responseHead, "GMT", "G\x00T", 1) + "ok", "other"},
		{"invalid ID value", strings.Replace(responseHead, "abcd", "a\rbf", 1) + "ok", "other"},
		{"conflicting lengths", strings.Replace(responseHead, "Date:", "Content-Length: 8\r\nDate:", 1) + "ok", "other"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, mode := range []string{"auto", "stdlib"} {
				for _, src := range []io.Reader{strings.NewReader(tc.wire), iotest.OneByteReader(strings.NewReader(tc.wire)), iotest.DataErrReader(strings.NewReader(tc.wire))} {
					v := newH1Verifier("ok", mode)
					got := ""
					if err := v.read(bufio.NewReader(src)); err != nil {
						got = classify(err)
					}
					if got != tc.want {
						t.Errorf("%s %T: got %q want %q", mode, src, got, tc.want)
					}
				}
			}
		})
	}
}

func TestH1LargeAndSplitBodies(t *testing.T) {
	for _, n := range []int{2, 4096, 65536} {
		body := strings.Repeat("x", n)
		head := strings.Replace(responseHead, "Length: 2", fmt.Sprintf("Length: %d", n), 1)
		v := newH1Verifier(body, "auto")
		for _, tail := range []string{body, body[:n-1], body[:n-1] + "y", body} {
			src := io.MultiReader(strings.NewReader(head), strings.NewReader(tail))
			if err := v.read(bufio.NewReader(src)); (err == nil) != (body == tail) {
				t.Fatalf("%d: %v", n, err)
			}
		}
	}
}

func h1ReadLoop(mode string) func() error {
	data := []byte(responseHead + "ok")
	src := bytes.NewReader(data)
	r := bufio.NewReader(src)
	v := newH1Verifier("ok", mode)
	return func() error {
		src.Reset(data)
		r.Reset(src)
		return v.read(r)
	}
}

func TestH1CommonReplyAllocations(t *testing.T) {
	read := h1ReadLoop("auto")
	if got := testing.AllocsPerRun(1000, func() {
		if err := read(); err != nil {
			panic(err)
		}
	}); got != 0 {
		t.Fatalf("%.1f allocations per buffered reply", got)
	}
}

func BenchmarkH1Response(b *testing.B) {
	for _, mode := range []string{"stdlib", "auto"} {
		b.Run(mode, func(b *testing.B) {
			read := h1ReadLoop(mode)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := read(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestH1RejectsTrailingBufferedBytes(t *testing.T) {
	for _, mode := range []string{"auto", "stdlib"} {
		v := newH1Verifier("ok", mode)
		if err := v.read(bufio.NewReader(strings.NewReader(responseHead + "okNEXT"))); err == nil {
			t.Errorf("%s accepted excess response data", mode)
		}
	}
}

func TestH1PipelineVerifiesEveryResponse(t *testing.T) {
	const ok = responseHead + "ok"
	for _, mode := range []string{"auto", "stdlib"} {
		v := newH1Verifier("ok", mode)
		for _, wire := range []string{
			ok + ok + ok, ok + ok, ok + responseHead + "ox" + ok, ok + ok + ok + "x",
		} {
			err := v.readBatch(bufio.NewReader(strings.NewReader(wire)), 3)
			if (err == nil) != (wire == ok+ok+ok) {
				t.Errorf("%s: %v", mode, err)
			}
		}
		r := iotest.OneByteReader(strings.NewReader(ok + ok + ok))
		if err := v.readBatch(bufio.NewReader(r), 3); err != nil {
			t.Errorf("%s: %v", mode, err)
		}
	}
}

func TestH1Fallback(t *testing.T) {
	v := newH1Verifier("ok", "auto")
	for i, wire := range []string{responseHead + "ok", "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok"} {
		if err := v.read(bufio.NewReader(strings.NewReader(wire))); err != nil || v.fallbacks != i {
			t.Fatal(err, v.fallbacks)
		}
	}
}

func TestH1FragmentedHeadFallsBackWithoutConsumingBytes(t *testing.T) {
	wire := responseHead + "ok"
	v := newH1Verifier("ok", "auto")
	for i := 1; i < len(wire); i++ {
		before := v.fallbacks
		src := io.MultiReader(strings.NewReader(wire[:i]), strings.NewReader(wire[i:]))
		if err := v.read(bufio.NewReader(src)); err != nil {
			t.Fatalf("split %d: %v", i, err)
		}
		if (v.fallbacks > before) != (i < len(responseHead)) {
			t.Fatalf("unexpected parser at split %d", i)
		}
	}
}
