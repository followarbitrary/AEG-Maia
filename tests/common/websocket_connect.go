// RFC 9220 interop fixture. Use the quic-go version pinned by tools/http-load.
//
//	go build -C tools/http-load -mod=readonly -o ../../target/ws-run/ws-connect ../../tests/common/websocket_connect.go
package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"io"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
)

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

func masked(opcode byte, data string) []byte {
	prefix := []byte{0x80 | opcode, 0x80 | byte(len(data))}
	if len(data) >= 126 {
		prefix = []byte{0x80 | opcode, 0xfe, byte(len(data) >> 8), byte(len(data))}
	}
	frame := make([]byte, len(prefix)+4+len(data))
	copy(frame, prefix)
	mask := frame[len(prefix) : len(prefix)+4]
	_, err := rand.Read(mask)
	check(err)
	for i := 0; i < len(data); i++ {
		frame[len(prefix)+4+i] = data[i] ^ mask[i%4]
	}
	return frame
}

func expect(r io.Reader, wire string) {
	got := make([]byte, len(wire))
	_, err := io.ReadFull(r, got)
	check(err)
	if !bytes.Equal(got, []byte(wire)) {
		log.Fatalf("received %x, expected %x", got, wire)
	}
}

func health(ctx context.Context, client *http3.ClientConn) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://localhost/health", nil)
	check(err)
	res, err := client.RoundTrip(req)
	check(err)
	body, err := io.ReadAll(io.LimitReader(res.Body, 100))
	check(err)
	check(res.Body.Close())
	if res.StatusCode != 200 || string(body) != "ok" {
		log.Fatalf("GET /health returned %s %q", res.Status, body)
	}
}

func exercise(ctx context.Context, client *http3.ClientConn, path string) {
	log.Printf("CONNECT %s", path)
	stream, err := client.OpenRequestStream(ctx)
	check(err)
	deadline, _ := ctx.Deadline()
	check(stream.SetDeadline(deadline))
	req, err := http.NewRequestWithContext(ctx, http.MethodConnect, "https://localhost"+path, nil)
	check(err)
	req.Proto = "websocket" // quic-go emits the :protocol pseudo-header.
	req.Header.Set("Sec-WebSocket-Version", "13")
	check(stream.SendRequestHeader(req))
	res, err := stream.ReadResponse()
	check(err)
	if res.StatusCode != 200 {
		log.Fatalf("CONNECT %s returned %s", path, res.Status)
	}
	for _, name := range []string{"Content-Length", "Connection", "Upgrade", "Sec-WebSocket-Key", "Sec-WebSocket-Accept", "Sec-WebSocket-Extensions"} {
		if len(res.Header.Values(name)) != 0 {
			log.Fatalf("unexpected %s in CONNECT response", name)
		}
	}

	// A partial WebSocket frame must not block a concurrent HTTP/3 request.
	payload := append(masked(2, "\x00\xffbinary"), masked(9, "ping")...)
	_, err = stream.Write(payload[:3])
	check(err)
	health(ctx, client)
	_, err = stream.Write(payload[3:])
	check(err)
	expect(stream, "\x82\x08\x00\xffbinary\x8a\x04ping")
	// The tunnel's lifetime traffic can exceed the HTTP request body limit.
	for i := 0; i < 3; i++ {
		data := string(bytes.Repeat([]byte{byte(i)}, 32000))
		_, err = stream.Write(masked(2, data))
		check(err)
		expect(stream, "\x82\x7e\x7d\x00"+data)
	}
	_, err = stream.Write(masked(8, "\x03\xe8"))
	check(err)
	check(stream.Close()) // FIN on the request side.
	expect(stream, "\x88\x02\x03\xe8")
	if n, err := stream.Read(make([]byte, 1)); n != 0 || err != io.EOF {
		log.Fatalf("expected response FIN after Close, read %d bytes, err=%v", n, err)
	}
	check(res.Body.Close())
}

func main() {
	log.SetFlags(0)
	if len(os.Args) != 2 {
		log.Fatal("usage: ws-connect host:port (run beside cert.pem)")
	}
	cert, err := os.ReadFile("cert.pem")
	check(err)
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(cert) {
		log.Fatal("invalid cert.pem")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 7*time.Second)
	defer cancel()
	conn, err := quic.DialAddr(ctx, os.Args[1], &tls.Config{
		RootCAs: roots, ServerName: "localhost", NextProtos: []string{http3.NextProtoH3},
	}, &quic.Config{DisablePathMTUDiscovery: true, Versions: []quic.Version{quic.Version1}})
	check(err)
	defer conn.CloseWithError(0, "")
	client := new(http3.Transport).NewClientConn(conn)
	select {
	case <-client.ReceivedSettings():
		if !client.Settings().EnableExtendedConnect {
			log.Fatal("missing SETTINGS_ENABLE_CONNECT_PROTOCOL=1")
		}
	case <-ctx.Done():
		log.Fatal("missing HTTP/3 SETTINGS")
	}
	exercise(ctx, client, "/ws")
	exercise(ctx, client, "/proxy")
	health(ctx, client)
}
