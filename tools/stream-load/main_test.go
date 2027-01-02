package main

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"strings"
	"testing"
	"time"
)

func TestClientEcho(t *testing.T) {
	for _, network := range []string{"tcp", "udp"} {
		t.Run(network, func(t *testing.T) {
			c := config{network: network, size: 1200, lanes: 2, warmup: 10 * time.Millisecond, duration: 20 * time.Millisecond}
			if network == "tcp" {
				ln, err := net.Listen("tcp", "127.0.0.1:0")
				if err != nil {
					t.Fatal(err)
				}
				defer ln.Close()
				c.address = ln.Addr().String()
				go func() {
					for range c.lanes {
						conn, err := ln.Accept()
						if err != nil {
							return
						}
						go echoTCP(conn, c.size)
					}
				}()
			} else {
				conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
				if err != nil {
					t.Fatal(err)
				}
				defer conn.Close()
				c.address = conn.LocalAddr().String()
				go echoUDP(conn, c.size)
			}
			var out bytes.Buffer
			start := time.Now()
			if err := client(c, strings.NewReader("go\n"), &out); err != nil {
				t.Fatal(err)
			}
			if time.Since(start) < c.warmup+c.duration {
				t.Fatal("client finished before the end of the window")
			}
			if line, _ := out.ReadString('\n'); line != "ready\n" {
				t.Fatalf("unexpected barrier %q", line)
			}
			var r map[string]any
			if err := json.Unmarshal(out.Bytes(), &r); err != nil {
				t.Fatal(err)
			}
			if r["network"] != network || r["lanes"] != 2.0 || r["size"] != 1200.0 ||
				r["ms"] != 20.0 || r["warmup_ms"] != 10.0 || r["errors"] != 0.0 ||
				r["within"].(float64) <= 0 || r["ok"] != r["within"].(float64)+r["drain_ok"].(float64) {
				t.Fatalf("invalid sample: %v", r)
			}
		})
	}
}

func TestEchoValidation(t *testing.T) {
	for _, tc := range []struct {
		name    string
		n       int
		corrupt int
	}{
		{"short", 63, -1}, {"long", 65, -1}, {"other lane", 64, 7},
		{"stale", 64, 15}, {"body", 64, 63},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn, peer := net.Pipe()
			defer conn.Close()
			go func() {
				defer peer.Close()
				b := make([]byte, 65)
				if _, err := io.ReadFull(peer, b[:64]); err != nil {
					return
				}
				if tc.corrupt >= 0 {
					b[tc.corrupt] ^= 1
				}
				_, _ = peer.Write(b[:tc.n])
			}()
			l := newLane(11, 64)
			err := l.loop(conn, true, time.Now().Add(time.Second), true)
			if err == nil || !strings.Contains(err.Error(), "invalid echo") || len(l.latency) != 0 || l.seq != 1 {
				t.Fatalf("mismatch not rejected immediately: %v %+v", err, l)
			}
		})
	}
}

func TestTCPFragmentedFrames(t *testing.T) {
	conn, peer := net.Pipe()
	defer conn.Close()
	go func() {
		defer peer.Close()
		buf := make([]byte, 64)
		for seq := uint64(1); seq <= 2; seq++ {
			if _, err := io.ReadFull(peer, buf); err != nil ||
				binary.BigEndian.Uint64(buf) != 9 || binary.BigEndian.Uint64(buf[8:]) != seq {
				return
			}
			_, _ = peer.Write(buf[:3])
			_, _ = peer.Write(buf[3:])
		}
	}()
	l := newLane(9, 64)
	if err := l.loop(conn, false, time.Now().Add(time.Second), true); err == nil || len(l.latency) != 2 {
		t.Fatalf("expected two successes followed by a closed connection, got %d and %v", len(l.latency), err)
	}
}

type expired struct{ net.Conn }

func (c expired) SetDeadline(time.Time) error {
	return c.Conn.SetDeadline(time.Now().Add(-time.Second))
}

func TestTimeoutStopsLane(t *testing.T) {
	conn, peer := net.Pipe()
	defer conn.Close()
	defer peer.Close()
	l := newLane(0, 64)
	err := l.loop(expired{conn}, true, time.Now().Add(time.Second), false)
	if !errors.Is(err, os.ErrDeadlineExceeded) || l.seq != 1 {
		t.Fatalf("deadline error %v, sequence %d", err, l.seq)
	}
}

func TestNearestRanksIncludeDrain(t *testing.T) {
	lanes := []lane{{within: 500}, {within: 499}, {err: io.ErrUnexpectedEOF}}
	for i := 1000; i > 0; i-- {
		lanes[i%2].latency = append(lanes[i%2].latency, int64(i))
	}
	var out bytes.Buffer
	if err := summarize(config{lanes: 3}, lanes, &out); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("lost terminal failure: %v", err)
	}
	var r map[string]any
	if err := json.Unmarshal(out.Bytes(), &r); err != nil {
		t.Fatal(err)
	}
	for name, expected := range map[string]float64{
		"p50_ns": 500, "p99_ns": 990, "p999_ns": 999, "max_ns": 1000,
		"within": 999, "ok": 1000, "drain_ok": 1, "errors": 1,
	} {
		if r[name] != expected {
			t.Errorf("%s: got %v, want %v", name, r[name], expected)
		}
	}
}

func TestInvalidBarrier(t *testing.T) {
	for _, input := range []string{"", "go", "no\n"} {
		if barrier(strings.NewReader(input), io.Discard) == nil {
			t.Errorf("accepted %q", input)
		}
	}
}
