package main

import (
	"bytes"
	"context"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"maia.test/http-load/internal/testquic"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
	"github.com/quic-go/quic-go/logging"
)

// AEG_MAIA_H3_MIGRATION_ADDR=127.0.0.1:9443 go test -count=1 -v -run '^TestH3Migration$' .
// The same HTTP/3 client connection issues every request. A reconnect or
// delivering replies on the previous path cannot make the test pass.
func TestH3Migration(t *testing.T) {
	addr, tlsConfig, config := h3TestPeer(t, "AEG_MAIA_H3_MIGRATION_ADDR")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	socket := new(testquic.MovingSocket)
	socket.Move(t, "127.0.0.1")
	var challenges, responses atomic.Int64
	config.Tracer = func(context.Context, logging.Perspective, quic.ConnectionID) *logging.ConnectionTracer {
		return &logging.ConnectionTracer{
			ReceivedShortHeaderPacket: func(_ *logging.ShortHeader, _ logging.ByteCount, _ logging.ECN, frames []logging.Frame) {
				for _, frame := range frames {
					if _, ok := frame.(*logging.PathChallengeFrame); ok {
						challenges.Add(1)
					}
				}
			},
			SentShortHeaderPacket: func(_ *logging.ShortHeader, _ logging.ByteCount, _ logging.ECN, _ *logging.AckFrame, frames []logging.Frame) {
				for _, frame := range frames {
					if _, ok := frame.(*logging.PathResponseFrame); ok {
						responses.Add(1)
					}
				}
			},
		}
	}
	conn, err := quic.Dial(ctx, socket, addr, tlsConfig, config)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseWithError(0, "")
	client := new(http3.Transport).NewClientConn(conn)
	want := getH3Root(t, ctx, client, http.MethodGet)
	for _, ip := range []string{"127.0.0.1", "127.0.0.2"} {
		prev := socket.LocalAddr()
		before, answered := challenges.Load(), responses.Load()
		socket.Move(t, ip)
		t.Logf("moving %s to %s", prev, socket.LocalAddr())
		got := getH3Root(t, ctx, client, http.MethodGet)
		if !bytes.Equal(got, want) || challenges.Load() <= before || responses.Load() <= answered {
			t.Fatalf("body matched=%v new PATH_CHALLENGE=%d PATH_RESPONSE=%d", bytes.Equal(got, want), challenges.Load()-before, responses.Load()-answered)
		}
	}
}
