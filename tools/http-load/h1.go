package main

import (
	"bufio"
	"bytes"
	"io"
	"net/http"
	"strconv"
	"strings"
)

func h1Request(size int) string {
	const head = "GET /bench HTTP/1.1\r\nHost: localhost\r\n"
	if size == 0 {
		return head + "\r\n"
	}
	const padded = head + "X-Pad: "
	return padded + strings.Repeat("x", size-len(padded)-4) + "\r\n\r\n"
}

// Only the fixed-length benchmark has this exact wire shape. Leave the
// reader untouched for net/http on a fragmented head or any other fields.
type h1Verifier struct {
	body      string
	suffix    []byte
	scratch   []byte
	fallbacks int
}

func newH1Verifier(body, parser string) *h1Verifier {
	v := &h1Verifier{body: body}
	if parser == "auto" {
		v.suffix = []byte("\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: " + strconv.Itoa(len(body)) + "\r\n\r\n")
	}
	return v
}

func (v *h1Verifier) headLen(b []byte) int {
	const prefix = "HTTP/1.1 200 OK\r\nX-Request-Id: "
	const date = "\r\nDate: "
	const idEnd = len(prefix) + 32
	const dateEnd = idEnd + len(date) + 29
	if len(b) < dateEnd || !bytes.HasPrefix(b, []byte(prefix)) ||
		!bytes.HasPrefix(b[idEnd:], []byte(date)) || !bytes.HasPrefix(b[dateEnd:], v.suffix) {
		return 0
	}
	// No control characters or injected fields in either variable value.
	for _, c := range b[len(prefix):idEnd] {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return 0
		}
	}
	for _, c := range b[idEnd+len(date) : dateEnd] {
		if c < 0x20 || c > 0x7e {
			return 0
		}
	}
	return dateEnd + len(v.suffix)
}

func (v *h1Verifier) read(r *bufio.Reader) error {
	return v.readBatch(r, 1)
}

func (v *h1Verifier) readBatch(r *bufio.Reader, depth int) error {
	for range depth {
		if err := v.readOne(r); err != nil {
			return err
		}
	}
	// No request from the next batch has been sent yet.
	if r.Buffered() != 0 {
		return invalidResponse
	}
	return nil
}

func (v *h1Verifier) readOne(r *bufio.Reader) error {
	if v.suffix != nil {
		// Waiting for an assumed head size could hang on a shorter error.
		if _, err := r.Peek(1); err != nil {
			return err
		}
		b, _ := r.Peek(r.Buffered())
		if n := v.headLen(b); n != 0 {
			if _, err := r.Discard(n); err != nil {
				return err
			}
			if len(v.body) <= r.Buffered() {
				body, _ := r.Peek(len(v.body))
				if string(body) != v.body {
					return invalidResponse
				}
				_, err := r.Discard(len(body))
				return err
			}
			if v.scratch == nil {
				v.scratch = make([]byte, len(v.body))
			}
			if _, err := io.ReadFull(r, v.scratch); err != nil {
				return err
			}
			if string(v.scratch) != v.body {
				return invalidResponse
			}
			return nil
		}
		v.fallbacks++
	}
	res, err := http.ReadResponse(r, nil)
	return checkBody(res, err, 1, v.body)
}
