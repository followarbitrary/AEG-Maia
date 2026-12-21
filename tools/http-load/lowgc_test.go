package main

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"testing/iotest"
)

type checkedReader struct {
	io.Reader
	width, reads, closes int
}

func (r *checkedReader) Read(p []byte) (int, error) {
	r.reads++
	if len(p) != r.width || cap(p) != r.width {
		return 0, fmt.Errorf("read len=%d cap=%d, want %d", len(p), cap(p), r.width)
	}
	return r.Reader.Read(p)
}

func (r *checkedReader) Close() error {
	r.closes++
	return nil
}

func TestCheckBodyReadWidths(t *testing.T) {
	// Alternate large and small reads without assuming sync.Pool retains items.
	for _, size := range []int{2, 4096, chunkSize - 1, chunkSize, 0, chunkSize + 1, 2, 4096} {
		payload := staticBody(size)
		width := size + 1
		if size >= chunkSize {
			width = chunkSize
		}
		body := &checkedReader{Reader: iotest.HalfReader(strings.NewReader(payload)), width: width}
		res := &http.Response{StatusCode: 200, ProtoMajor: 3, ContentLength: -1, Body: body}
		if err := checkBody(res, nil, 3, payload); err != nil || body.reads == 0 || body.closes != 1 {
			t.Fatalf("size %d: reads=%d closes=%d err=%v", size, body.reads, body.closes, err)
		}
	}
}

func TestCheckBodyReuseIntegrity(t *testing.T) {
	for _, size := range []int{2, 4096, chunkSize - 1, chunkSize} {
		t.Run(strconv.Itoa(size), func(t *testing.T) {
			t.Parallel()
			payload := staticBody(size)
			short := payload[:size-1]
			corrupt := short + string([]byte{payload[size-1] ^ 1})
			for _, tc := range []struct {
				body io.Reader
				want error
			}{
				{strings.NewReader(payload), nil},
				{strings.NewReader(short), invalidResponse},
				{iotest.DataErrReader(strings.NewReader(corrupt)), invalidResponse},
				{strings.NewReader(payload + "x"), invalidResponse},
				{io.MultiReader(strings.NewReader(payload), iotest.ErrReader(io.ErrUnexpectedEOF)), io.ErrUnexpectedEOF},
				{strings.NewReader(payload), nil},
			} {
				body := &checkedReader{Reader: tc.body, width: min(size+1, chunkSize)}
				res := &http.Response{StatusCode: 200, ProtoMajor: 2, ContentLength: -1, Body: body}
				if err := checkBody(res, nil, 2, payload); !errors.Is(err, tc.want) || body.closes != 1 {
					t.Fatalf("got %v, want %v, closes=%d", err, tc.want, body.closes)
				}
			}
		})
	}
}

// Keep request setup, body generation and reader allocation out of the loop.
// This benchmark also builds against the original client for before/after runs.
type reusableBody struct{ strings.Reader }

func (*reusableBody) Close() error { return nil }

func BenchmarkCheckBody(b *testing.B) {
	for _, n := range []int{2, 4096, chunkSize - 1, chunkSize, 65536} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			payload := staticBody(n)
			body := new(reusableBody)
			res := &http.Response{StatusCode: 200, ProtoMajor: 3, ContentLength: int64(n), Body: body}
			body.Reset(payload)
			if err := checkBody(res, nil, 3, payload); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.SetBytes(int64(n))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				body.Reset(payload)
				if err := checkBody(res, nil, 3, payload); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
