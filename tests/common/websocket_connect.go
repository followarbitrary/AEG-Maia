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
	"encoding/binary"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"strconv"
	"sync/atomic"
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

// The origin exercises Maia's upstream role using an independent HTTP/3
// implementation. Only complete masked frames used by the fixture are valid.
func echoFrames(stream http3.Stream) {
	check(stream.SetDeadline(time.Now().Add(8 * time.Second)))
	_, err := stream.Write([]byte("\x81\x05ready"))
	check(err)
	for {
		var header [4]byte
		_, err := io.ReadFull(stream, header[:2])
		check(err)
		op := header[0]
		n := int(header[1] & 0x7f)
		if header[1]&0x80 == 0 || n == 127 || (op >= 0x88 && n > 125) {
			log.Fatalf("invalid masked WebSocket frame %x", header[:2])
		}
		header[1] = byte(n)
		prefix := 2
		if n == 126 {
			_, err = io.ReadFull(stream, header[2:])
			check(err)
			n = int(binary.BigEndian.Uint16(header[2:]))
			if n < 126 {
				log.Fatal("non-minimal frame length")
			}
			prefix = 4
		}
		var mask [4]byte
		_, err = io.ReadFull(stream, mask[:])
		check(err)
		frame := make([]byte, prefix+n)
		copy(frame, header[:prefix])
		_, err = io.ReadFull(stream, frame[prefix:])
		check(err)
		for i := 0; i < n; i++ {
			frame[prefix+i] ^= mask[i%4]
		}
		switch op {
		case 0x81, 0x82, 0x88:
		case 0x89:
			frame[0] = 0x8a
		default:
			log.Fatalf("unexpected WebSocket opcode %#x", op)
		}
		_, err = stream.Write(frame)
		check(err)
		if op == 0x88 {
			check(stream.Close())
			return
		}
	}
}

func serveOrigin() {
	cert, err := tls.LoadX509KeyPair("cert.pem", "key.pem")
	check(err)
	packet, err := net.ListenPacket("udp4", "127.0.0.1:0")
	check(err)
	defer packet.Close()
	addr := packet.LocalAddr().String()
	type connectionID struct{}
	var connections atomic.Uint64
	server := http3.Server{
		ConnContext: func(ctx context.Context, _ quic.Connection) context.Context {
			return context.WithValue(ctx, connectionID{}, strconv.FormatUint(connections.Add(1), 10))
		},
		TLSConfig: &tls.Config{Certificates: []tls.Certificate{cert}},
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodConnect || r.Proto != "websocket" ||
				r.URL.Scheme != "https" || r.Host != addr || r.TLS.ServerName != "localhost" {
				log.Fatalf("unexpected CONNECT %s %s %s sni=%q", r.Method, r.Proto, r.URL, r.TLS.ServerName)
			}
			require := func(name, expected string) {
				if v := r.Header.Values(name); len(v) != 1 || v[0] != expected {
					log.Fatalf("unexpected %s %q", name, v)
				}
			}
			require("Sec-WebSocket-Version", "13")
			for _, name := range []string{"Connection", "Upgrade", "Sec-WebSocket-Key", "Sec-WebSocket-Accept", "Sec-WebSocket-Extensions", "X-Hop"} {
				if len(r.Header.Values(name)) != 0 {
					log.Fatalf("unexpected %s in CONNECT request", name)
				}
			}
			w.Header().Set("X-Origin-Connection", r.Context().Value(connectionID{}).(string))
			switch r.URL.RequestURI() {
			case "/refused":
				w.WriteHeader(http.StatusForbidden)
				_, err := io.WriteString(w, "denied")
				check(err)
				return
			case "/ws?room=a%20b":
				require("Sec-WebSocket-Protocol", "chat, chat.v2")
				require("X-Public", "keep")
				require("X-Forwarded-For", "127.0.0.1")
				require("X-Forwarded-Proto", "https")
			default:
				log.Fatalf("unexpected request target %s", r.URL.RequestURI())
			}
			w.WriteHeader(http.StatusEarlyHints)
			w.Header().Set("Sec-WebSocket-Protocol", "chat.v2")
			w.Header().Set("Set-Cookie", "room=1")
			w.WriteHeader(http.StatusOK)
			echoFrames(w.(http3.HTTPStreamer).HTTPStream())
		}),
	}
	check(os.WriteFile("origin.addr.tmp", []byte(addr), 0600))
	check(os.Rename("origin.addr.tmp", "origin.addr"))
	check(server.Serve(packet))
}

func main() {
	log.SetFlags(0)
	if len(os.Args) != 2 {
		log.Fatal("usage: ws-connect host:port | --origin (run beside cert.pem and key.pem)")
	}
	if os.Args[1] == "--origin" {
		serveOrigin()
		return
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
