// Ordinary HTTP/2 (prior knowledge) and HTTP/3 proxy origins.
// Use the quic-go and x/net versions pinned by tools/http-load.
//
//	go build -C tools/http-load -mod=readonly -o ../../target/proxy-origin ../../tests/common/proxy_origin.go
package main

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"time"

	"github.com/quic-go/quic-go/http3"
	"golang.org/x/net/http2"
)

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

func origin(addr string, version int) http.Handler {
	check(os.WriteFile("origin.addr.tmp", []byte(addr), 0600))
	check(os.Rename("origin.addr.tmp", "origin.addr"))
	started := make(chan string, 1)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Host != addr || r.ProtoMajor != version || (version == 3 && r.TLS.ServerName != "localhost") {
			log.Fatalf("unexpected origin request %s %s %s", r.Host, r.Proto, r.RequestURI)
		}
		switch r.Method + " " + r.RequestURI {
		case "POST /echo", "POST /echo?http3":
			if r.ContentLength < 65536 {
				log.Fatalf("missing request length: %d", r.ContentLength)
			}
			var first [1]byte
			_, err := io.ReadFull(r.Body, first[:])
			check(err)
			if r.URL.RawQuery == "" {
				started <- r.RemoteAddr
			}
			rest, err := io.ReadAll(r.Body)
			check(err)
			w.Header().Set("Trailer", "X-End")
			w.WriteHeader(http.StatusCreated)
			w.(http.Flusher).Flush()
			_, err = w.Write(first[:])
			check(err)
			_, err = w.Write(rest)
			check(err)
			w.Header().Set("X-End", "done")
		case "GET /inspect?q=a%2Bb&key=1&key=2":
			if r.Header.Get("X-Public") != "keep" || r.Header.Get("X-Hop") != "" ||
				r.Header.Get("X-Forwarded-For") != "127.0.0.1" || r.Header.Get("X-Forwarded-Proto") != "https" {
				log.Fatalf("unexpected forwarded headers: %v", r.Header)
			}
			// The client withholds the rest of /echo until this GET completes.
			select {
			case peer := <-started:
				if r.RemoteAddr != peer {
					log.Fatalf("expected shared connection: %s != %s", r.RemoteAddr, peer)
				}
			case <-time.After(5 * time.Second):
				log.Fatal("missing streaming upload")
			}
			w.WriteHeader(http.StatusEarlyHints)
			w.Header().Add("Set-Cookie", "a=1")
			w.Header().Add("Set-Cookie", "b=2")
			_, err := io.WriteString(w, "ok")
			check(err)
		case "POST /echo?chunks":
			// Send the status after the last data byte. The response body
			// depends on the proxy delivering END_STREAM or FIN as well.
			body := make([]byte, 5)
			_, err := io.ReadFull(r.Body, body)
			check(err)
			w.Header().Set("Content-Length", "5")
			w.WriteHeader(http.StatusAccepted)
			w.(http.Flusher).Flush()
			n, err := io.Copy(io.Discard, r.Body)
			check(err)
			if n != 0 {
				log.Fatalf("unexpected extra request bytes: %d", n)
			}
			if r.ContentLength != -1 || len(r.Trailer) != 0 || len(r.TransferEncoding) != 0 {
				log.Fatalf("unexpected request framing: %v %v %v", r.ContentLength, r.Trailer, r.TransferEncoding)
			}
			_, err = w.Write(body)
			check(err)
		case "POST /duplex":
			var first [3]byte
			_, err := io.ReadFull(r.Body, first[:])
			check(err)
			if string(first[:]) != "one" {
				log.Fatalf("unexpected first message: %q", first)
			}
			w.Header().Set("Trailer", "X-End")
			_, err = io.WriteString(w, "first")
			check(err)
			w.(http.Flusher).Flush()
			rest, err := io.ReadAll(r.Body)
			check(err)
			if string(rest) != "two" || (version == 2 && r.Trailer.Get("X-Done") != "yes") {
				log.Fatalf("unexpected second message: %q with trailers %v", rest, r.Trailer)
			}
			_, err = io.WriteString(w, "second")
			check(err)
			w.Header().Set("X-End", "done")
		case "POST /refuse":
			// Return without waiting for EOF. The server can now reset the
			// request direction while its final response is still in flight.
			w.WriteHeader(http.StatusRequestEntityTooLarge)
			_, err := io.WriteString(w, "refused")
			check(err)
		default:
			log.Fatalf("unexpected %s %s", r.Method, r.RequestURI)
		}
	})
}

func exerciseHTTP3(addr string) {
	cert, err := os.ReadFile("cert.pem")
	check(err)
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(cert) {
		log.Fatal("invalid cert.pem")
	}
	tr := &http3.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, ServerName: "localhost"}}
	defer tr.Close()
	client := &http.Client{Transport: tr, Timeout: 6 * time.Second}
	body := bytes.Repeat([]byte("0123456789"), 20000)
	res, err := client.Post("https://"+addr+"/echo?http3", "application/octet-stream", bytes.NewReader(body))
	check(err)
	got, err := io.ReadAll(res.Body)
	check(err)
	check(res.Body.Close())
	if res.ProtoMajor != 3 || res.StatusCode != http.StatusCreated || !bytes.Equal(body, got) || res.Trailer.Get("X-End") != "done" {
		log.Fatalf("unexpected HTTP/3 echo: %s %d bytes trailers=%v", res.Status, len(got), res.Trailer)
	}
}

func main() {
	if len(os.Args) == 3 && os.Args[1] == "--client" {
		exerciseHTTP3(os.Args[2])
		return
	}
	if len(os.Args) != 2 {
		log.Fatal("usage: proxy-origin v2|v3 | --client host:port")
	}
	switch os.Args[1] {
	case "v2":
		listener, err := net.Listen("tcp4", "127.0.0.1:0")
		check(err)
		opts := &http2.ServeConnOpts{Handler: origin(listener.Addr().String(), 2)}
		server := new(http2.Server)
		for {
			conn, err := listener.Accept()
			check(err)
			go server.ServeConn(conn, opts)
		}
	case "v3":
		cert, err := tls.LoadX509KeyPair("cert.pem", "key.pem")
		check(err)
		packet, err := net.ListenPacket("udp4", "127.0.0.1:0")
		check(err)
		server := http3.Server{
			TLSConfig: &tls.Config{Certificates: []tls.Certificate{cert}},
			Handler:   origin(packet.LocalAddr().String(), 3),
		}
		check(server.Serve(packet))
	default:
		log.Fatal("usage: proxy-origin v2|v3")
	}
}
