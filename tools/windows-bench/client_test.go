// Run on Windows with go test tools/windows-bench/client.go tools/windows-bench/client_test.go.
package main

import (
	"bufio"
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"io"
	"log"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestRequest(t *testing.T) {
	if got := string(request("/ok", false, 0)); got != "GET /ok HTTP/1.1\r\nHost: localhost\r\nConnection: keep-alive\r\n\r\n" {
		t.Fatalf("GET changed: %q", got)
	}
	if got := string(request("/put", true, 3)); got != "POST /put HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Length: 3\r\n\r\nxxx" {
		t.Fatalf("POST mismatch: %q", got)
	}
	if config, err := loadTLS(""); config != nil || err != nil {
		t.Fatal("plain TCP should not require a certificate")
	}
	bad := filepath.Join(t.TempDir(), "invalid.pem")
	if err := os.WriteFile(bad, []byte("bad PEM"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadTLS(bad); err == nil {
		t.Fatal("invalid certificate accepted")
	}
}

func TestVerifiedUploads(t *testing.T) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	leaf := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		NotBefore:    time.Now().Add(-time.Minute),
		NotAfter:     time.Now().Add(time.Hour),
		DNSNames:     []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, leaf, leaf, key.Public(), key)
	if err != nil {
		t.Fatal(err)
	}
	cert := filepath.Join(t.TempDir(), "localhost.pem")
	if err := os.WriteFile(cert, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0600); err != nil {
		t.Fatal(err)
	}
	config, err := loadTLS(cert)
	if err != nil {
		t.Fatal(err)
	}
	const n = 64 << 10
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil || !bytes.Equal(body, bytes.Repeat([]byte("x"), n)) ||
			r.Method != "POST" || r.Host != "localhost" || r.ContentLength != n || r.URL.Path != "/proxy" ||
			r.TLS == nil || r.TLS.NegotiatedProtocol != "http/1.1" || r.TLS.ServerName != "localhost" {
			t.Errorf("unexpected upload, received %d bytes, error %v", len(body), err)
		}
		w.Write([]byte("ok"))
	}))
	server.Config.ErrorLog = log.New(io.Discard, "", 0)
	server.TLS = &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}}
	server.StartTLS()
	defer server.Close()
	old := *addr
	*addr = server.Listener.Addr().String()
	defer func() { *addr = old }()
	s := stream{config: config, r: bufio.NewReader(nil), buf: make([]byte, 2)}
	defer s.close()
	req := request("/proxy", false, n)
	for i := 0; i < 2; i++ {
		if status, closeAfter := s.exchange(req, []byte("ok")); status != 200 || closeAfter {
			t.Fatalf("upload failed, status %d, failure %q", status, s.failure)
		}
	}
	if code, closeAfter := s.exchange(req, []byte("xx")); code != -1 || !closeAfter {
		t.Fatal("response mismatch was not detected")
	}
	s.close()
	s.config = config.Clone()
	s.config.RootCAs = x509.NewCertPool()
	if status, _ := s.exchange(req, []byte("ok")); status != 0 || !strings.HasPrefix(s.failure, "tls:") {
		t.Fatal("untrusted certificate accepted")
	}
}
