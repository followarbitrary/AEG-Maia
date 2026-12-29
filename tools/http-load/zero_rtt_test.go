package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"io"
	"net"
	"net/http"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
	"github.com/quic-go/quic-go/logging"
)

type h3PacketConn interface {
	net.PacketConn
	SetReadBuffer(int) error
	SetWriteBuffer(int) error
}

// Hold the server flight at the socket boundary on the resumed connection.
// On loopback it can otherwise beat HTTP/3 request creation, leaving only
// SETTINGS in 0-RTT even though TLS reports successful early data.
type waitForEarlyRequest struct {
	h3PacketConn
	request <-chan struct{}
}

func (c waitForEarlyRequest) ReadFrom(b []byte) (int, net.Addr, error) {
	n, addr, err := c.h3PacketConn.ReadFrom(b)
	if err == nil {
		<-c.request
	}
	return n, addr, err
}

func h3TestPeer(t *testing.T, env string) (*net.UDPAddr, *tls.Config, *quic.Config) {
	t.Helper()
	target := os.Getenv(env)
	if target == "" {
		t.Skipf("set %s to a loopback HTTP/3 listener", env)
	}
	addr, err := net.ResolveUDPAddr("udp4", target)
	if err != nil || !addr.IP.IsLoopback() {
		t.Fatalf("invalid IPv4 loopback listener %q", target)
	}
	tlsConfig := &tls.Config{
		ServerName: "localhost", NextProtos: []string{"h3"},
		InsecureSkipVerify: true, // local test certificates only
		ClientSessionCache: tls.NewLRUClientSessionCache(1),
	}
	config := &quic.Config{Versions: []quic.Version{quic.Version1}, DisablePathMTUDiscovery: true}
	return addr, tlsConfig, config
}

func getH3Root(t *testing.T, ctx context.Context, client *http3.ClientConn, method string) []byte {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, method, "https://localhost/", nil)
	if err != nil {
		t.Fatal(err)
	}
	res, err := client.RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	data, err := io.ReadAll(io.LimitReader(res.Body, (1<<20)+1))
	if err != nil || len(data) > 1<<20 || res.ProtoMajor != 3 || res.StatusCode != 200 {
		t.Fatalf("%s %s status %d, %d bytes, read error %v", method, res.Proto, res.StatusCode, len(data), err)
	}
	return data
}

// Run against a one-worker loopback server with http3_zero_rtt = true,
// a localhost certificate and a fixed 200 response at /.
// AEG_MAIA_H3_0RTT_ADDR=127.0.0.1:9443 go test -count=1 -v -run '^TestH3ZeroRTT$' .
func TestH3ZeroRTT(t *testing.T) {
	addr, tlsConfig, config := h3TestPeer(t, "AEG_MAIA_H3_0RTT_ADDR")
	// Send the server's preferred key share in the first ClientHello.
	// A TLS HelloRetryRequest necessarily rejects early data (RFC 9001 §4.6.2).
	tlsConfig.CurvePreferences = []tls.CurveID{tls.CurveP384}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	first, err := quic.DialAddrEarly(ctx, addr.String(), tlsConfig, config)
	if err != nil {
		t.Fatal(err)
	}
	defer first.CloseWithError(0, "")
	want := getH3Root(t, ctx, new(http3.Transport).NewClientConn(first), http.MethodGet)
	for {
		if _, ok := tlsConfig.ClientSessionCache.Get("localhost"); ok {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("no session ticket on the first connection")
		case <-time.After(time.Millisecond):
		}
	}

	// Allow a non-0-RTT handshake to finish too, so we report its state.
	gate, release := context.WithTimeout(ctx, time.Second)
	defer release()
	acked := make(chan struct{}, 1)
	var packet atomic.Int64
	packet.Store(-1)
	resume := config.Clone()
	resume.Tracer = func(context.Context, logging.Perspective, quic.ConnectionID) *logging.ConnectionTracer {
		return &logging.ConnectionTracer{
			SentLongHeaderPacket: func(h *logging.ExtendedHeader, _ logging.ByteCount, _ logging.ECN, _ *logging.AckFrame, frames []logging.Frame) {
				if logging.PacketTypeFromHeader(&h.Header) != logging.PacketType0RTT {
					return
				}
				for _, frame := range frames {
					stream, ok := frame.(*logging.StreamFrame)
					if ok && stream.StreamID == 0 && stream.Length > 0 && packet.CompareAndSwap(-1, int64(h.PacketNumber)) {
						release()
					}
				}
			},
			AcknowledgedPacket: func(level logging.EncryptionLevel, pn logging.PacketNumber) {
				if level == logging.Encryption1RTT && packet.Load() == int64(pn) {
					acked <- struct{}{}
				}
			},
		}
	}
	sock, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer sock.Close()
	second, err := quic.DialEarly(ctx, waitForEarlyRequest{sock, gate.Done()}, addr, tlsConfig, resume)
	if err != nil {
		t.Fatal(err)
	}
	defer second.CloseWithError(0, "")
	got := getH3Root(t, ctx, new(http3.Transport).NewClientConn(second), http3.MethodGet0RTT)
	state := second.ConnectionState()
	if !bytes.Equal(got, want) || !state.TLS.DidResume || !state.Used0RTT || packet.Load() < 0 {
		t.Fatalf("body matched=%v resumed=%v used 0-RTT=%v early request packet=%d",
			bytes.Equal(got, want), state.TLS.DidResume, state.Used0RTT, packet.Load())
	}
	select {
	case <-acked:
		t.Logf("GET / resumed, 0-RTT request packet %d acknowledged, HTTP/3 200 (%d bytes)", packet.Load(), len(got))
	case <-ctx.Done():
		t.Fatalf("server did not acknowledge 0-RTT request packet %d", packet.Load())
	}
}
