// Run with a Linux default assembly. No curl, external upstream or installed CA required.
// AEG_MAIA_TEST_BIN=/absolute/path/to/aeg-maia go test -count=1 -v ./reload
package reload

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func certificate(t *testing.T, dir string) *tls.Config {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	must(t, err)
	leaf := &x509.Certificate{
		SerialNumber: big.NewInt(1), DNSNames: []string{"localhost"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, leaf, leaf, &key.PublicKey, key)
	must(t, err)
	private, err := x509.MarshalPKCS8PrivateKey(key)
	must(t, err)
	public := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	must(t, os.WriteFile(filepath.Join(dir, "leaf.pem"), public, 0600))
	must(t, os.WriteFile(filepath.Join(dir, "leaf.key"), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: private}), 0600))
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(public) {
		t.Fatal("invalid leaf")
	}
	return &tls.Config{ServerName: "localhost", RootCAs: roots, NextProtos: []string{"h3"}}
}

const prefixLen = 4096

type heldBody struct {
	ctx     context.Context
	release <-chan struct{}
	reader  io.Reader
}

func (b *heldBody) Read(p []byte) (int, error) {
	select {
	case <-b.ctx.Done():
		return 0, b.ctx.Err()
	case <-b.release:
		return b.reader.Read(p)
	}
}

func exchange(ctx context.Context, c *http3.ClientConn, path string, flow int, want, upload []byte, release <-chan struct{}) error {
	method := "GET"
	var bodyReader io.Reader
	if upload != nil {
		method = "POST"
		bodyReader = io.MultiReader(bytes.NewReader(upload[:prefixLen]), &heldBody{ctx, release, bytes.NewReader(upload[prefixLen:])})
	}
	req, err := http.NewRequestWithContext(ctx, method, "https://localhost"+path, bodyReader)
	if err != nil {
		return err
	}
	req.ContentLength = int64(len(upload))
	if flow >= 0 {
		req.Header.Set("X-Test-Flow", strconv.Itoa(flow))
	}
	res, err := c.RoundTrip(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if upload != nil {
		// Transport delivery runs in the background. The application must
		// still be able to read the response after the server saw the FIN ACK.
		time.Sleep(300 * time.Millisecond)
	}
	body, err := io.ReadAll(io.LimitReader(res.Body, int64(len(want))+1))
	if err != nil {
		return err
	}
	if res.ProtoMajor != 3 || res.StatusCode != 200 || !bytes.Equal(body, want) {
		return fmt.Errorf("unexpected %s status %d body length %d", res.Proto, res.StatusCode, len(body))
	}
	return nil
}

func TestH3Reload(t *testing.T) {
	for _, name := range []string{"same_address_and_graceful_stop", "stop_during_handoff", "remove_during_handoff", "switch_to_tcp", "remove_and_restore_one_listener", "phase_rewrite_delay", "post_body_and_fin", "parallel_uploads"} {
		t.Run(name, func(t *testing.T) { runReload(t, name, false) })
	}
}

// A free UDP port may still have a TCP socket in TIME_WAIT. Reserve both
// protocols together for the switch case, before starting the server or any
// client. Never retry a reload or an old stream.
func reserveListener(t *testing.T, switchTCP bool) (net.PacketConn, net.Listener) {
	t.Helper()
	for i := 0; i < 16; i++ {
		udp, err := net.ListenPacket("udp4", "127.0.0.1:0")
		must(t, err)
		if !switchTCP {
			return udp, nil
		}
		tcp, err := net.Listen("tcp4", udp.LocalAddr().String())
		if err == nil {
			t.Cleanup(func() { tcp.Close() })
			return udp, tcp
		}
		must(t, udp.Close())
		if !errors.Is(err, syscall.EADDRINUSE) {
			t.Fatal(err)
		}
	}
	t.Fatal("no loopback port available for both UDP and TCP")
	return nil, nil
}

func runReload(t *testing.T, mode string, migrated bool) {
	switchTCP := mode == "switch_to_tcp"
	stopDuringHandoff := mode == "stop_during_handoff"
	removeDuringHandoff := mode == "remove_during_handoff"
	mixed := mode == "remove_and_restore_one_listener"
	phases := mode == "phase_rewrite_delay"
	parallel := mode == "parallel_uploads"
	post := mode == "post_body_and_fin" || parallel
	binary := os.Getenv("AEG_MAIA_TEST_BIN")
	if binary == "" {
		t.Skip("requires an assembled AEG_MAIA_TEST_BIN")
	}
	dir := t.TempDir()
	cfg := certificate(t, dir)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	reserve, tcp := reserveListener(t, switchTCP || removeDuringHandoff)
	address := reserve.LocalAddr().String()
	var other string
	if mixed {
		second, err := net.ListenPacket("udp4", "127.0.0.1:0")
		must(t, err)
		other = second.LocalAddr().String()
		must(t, second.Close())
	}
	must(t, reserve.Close())
	path := func(generation int) string {
		if phases {
			return fmt.Sprintf("/routed/%d", generation)
		}
		return "/slow"
	}
	write := func(generation, workers int, route string, addresses ...string) {
		version := "v3"
		var options string
		// A rewrite on each generation keeps the client URL fixed but changes
		// the matching route and the target seen by the real upstream. Suspend
		// in Access too. Waiting for this upstream uses its own timeout budget.
		if phases {
			options = fmt.Sprintf(`phase_modules = [{name="rewrite",options={from="/slow",to=%q}}, {name="delay",options={ms=5}}]
body_timeout_ms = 300
write_timeout_ms = 300`, path(generation))
		}
		if migrated && generation == 1 {
			workers = 2
			options = "http3_receive_queues = 2"
			route += "\n[[modules.http.routes]]\npath = \"/owner\"\nbody = \"ready\""
		}
		if len(addresses) == 0 {
			version = "v1"
			addresses = []string{address}
		}
		listeners := make([]string, 0, len(addresses))
		for _, a := range addresses {
			listeners = append(listeners, fmt.Sprintf("%q", a))
		}
		// Exercise the v6 worker snapshot and the shared epoll loop. The new
		// UDP owner must still forward old streams with just one event per wait.
		batch := ""
		if parallel {
			batch = "network_event_batch = 1\n"
			if generation == 2 {
				batch = "network_event_batch = 97\n"
			}
		}
		conf := fmt.Sprintf(`[process]
workers = %d
%slisten = []
pid_file = "master.pid"
startup_timeout_ms = 3000
drain_timeout_ms = 0
max_draining_generations = 2
[logging]
directory = "logs"
format = "{pid}|{generation}|{role}|{message}|{uri}|{http_status}|{tls_alpn}"
[logging.outputs]
info = ["file:events.log"]
warn = ["file:events.log"]
error = ["file:events.log"]
[modules.http]
version = %q
listen = [%s]
idle_timeout_ms = 15000
max_body_bytes = 524288
proxy_response_timeout_ms = 15000
access_log = true
%s
[modules.http.tls]
certificate = "leaf.pem"
private_key = "leaf.key"
server_names = ["localhost"]
[[modules.http.routes]]
path = %q
%s
`, workers, batch, version, strings.Join(listeners, ","), options, path(generation), route)
		if version == "v1" {
			conf = conf[:strings.Index(conf, "[modules.http.tls]")] + conf[strings.Index(conf, "[[modules.http.routes]]"):]
		}
		must(t, os.WriteFile(filepath.Join(dir, "config.toml"), []byte(conf), 0600))
	}
	master := exec.CommandContext(ctx, binary, "run", "-c", "config.toml")
	master.Dir = dir
	master.Stderr = os.Stderr
	// The handoff and graceful-stop cases already stop the master. A second
	// SIGQUIT can arrive after the master has restored the default handler.
	quitSent := false
	quit := func() error {
		if quitSent {
			return nil
		}
		err := master.Process.Signal(syscall.SIGQUIT)
		quitSent = err == nil
		return err
	}
	logs := func() string {
		b, _ := os.ReadFile(filepath.Join(dir, "logs", "events.log"))
		return string(b)
	}
	wait := func(want string) {
		t.Helper()
		for end := time.Now().Add(4 * time.Second); time.Now().Before(end); {
			if strings.Contains(logs(), want) {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatalf("missing event %q", want)
	}
	dial := func(address string) *http3.ClientConn {
		t.Helper()
		q, err := quic.DialAddr(ctx, address, cfg, &quic.Config{DisablePathMTUDiscovery: true, Versions: []quic.Version{quic.Version1}})
		must(t, err)
		t.Cleanup(func() { q.CloseWithError(0, "") })
		return new(http3.Transport).NewClientConn(q)
	}
	connections, streams := 1, 3
	if parallel {
		connections, streams = 4, 4
	}
	count := connections * streams
	var release [2]chan struct{}
	var results [2]chan error
	// Hold requests across successive generations. Bodies exceed the initial
	// congestion window, so ACKs must reach the original connection owners.
	generations := 2
	if switchTCP || stopDuringHandoff || removeDuringHandoff || migrated {
		generations = 1
	}
	for gen := 0; gen < generations; gen++ {
		// Make both payloads distinct by generation and stream. A response
		// returned on the wrong connection must fail even if its length matches.
		bodies := make([][]byte, count)
		uploads := make([][]byte, count)
		for i := range bodies {
			marker := byte(1 + gen*count + i)
			bodies[i] = bytes.Repeat([]byte{marker}, 128<<10)
			if post {
				uploads[i] = bytes.Repeat([]byte{marker, 2, 3, 4, 5, 6, 7}, 20000)
			}
		}
		started := make(chan struct{}, count)
		release[gen] = make(chan struct{})
		results[gen] = make(chan error, count)
		method := "GET"
		if post {
			method = "POST"
		}
		origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			flow, err := strconv.Atoi(r.Header.Get("X-Test-Flow"))
			if err != nil || flow < 0 || flow >= count || r.Method != method || r.URL.Path != path(gen+1) || r.ProtoMajor != 1 {
				w.WriteHeader(400)
				return
			}
			upload := uploads[flow]
			if post {
				prefix := make([]byte, prefixLen)
				if _, err := io.ReadFull(r.Body, prefix); err != nil || !bytes.Equal(prefix, upload[:prefixLen]) {
					w.WriteHeader(400)
					return
				}
			}
			select {
			case started <- struct{}{}:
			case <-ctx.Done():
				return
			}
			select {
			case <-release[gen]:
				if post {
					tail, err := io.ReadAll(io.LimitReader(r.Body, int64(len(upload))))
					if err != nil || !bytes.Equal(tail, upload[prefixLen:]) {
						w.WriteHeader(400)
						return
					}
				}
				w.Write(bodies[flow])
			case <-r.Context().Done():
			case <-ctx.Done():
			}
		}))
		t.Cleanup(origin.Close)
		listeners := []string{address}
		if mixed {
			if gen == 0 {
				listeners = append(listeners, other)
			} else {
				listeners = []string{other}
			}
		}
		write(gen+1, 1+gen, fmt.Sprintf("method = %q\nproxy_pass = %q", method, origin.Listener.Addr().String()), listeners...)
		if gen == 0 {
			must(t, master.Start())
			defer func() {
				if t.Failed() {
					cancel()
				}
				_ = quit()
				if err := master.Wait(); err != nil {
					t.Errorf("master: %v", err)
				}
				if t.Failed() {
					t.Log(logs())
				}
			}()
		} else {
			must(t, master.Process.Signal(syscall.SIGHUP))
		}
		wait(fmt.Sprintf("master: active generation=%d", gen+1))
		for j := 0; j < connections; j++ {
			var c *http3.ClientConn
			if migrated {
				c = migratedClient(t, ctx, listeners[0], cfg, logs)
			} else {
				c = dial(listeners[0])
			}
			for k := 0; k < streams; k++ {
				i := j*streams + k
				go func() { results[gen] <- exchange(ctx, c, "/slow", i, bodies[i], uploads[i], release[gen]) }()
			}
		}
		for i := 0; i < count; i++ {
			select {
			case <-started:
			case err := <-results[gen]:
				t.Fatalf("request ended before reload: %v", err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}
		t.Logf("generation %d: %d streams reached the blocked origin", gen+1, count)
	}
	listeners := []string{address}
	if mixed {
		listeners = []string{other, address}
	}
	if switchTCP {
		listeners = nil
		must(t, tcp.Close())
	}
	// Pause the original worker before the ownership revocation. This forces
	// a stop or a second reload between commit and the next receive grant.
	var paused *os.Process
	if stopDuringHandoff || removeDuringHandoff {
		wait("master: spawned generation=1 slot=0 pid=")
		_, line, _ := strings.Cut(logs(), "master: spawned generation=1 slot=0 pid=")
		var pid int
		_, err := fmt.Sscanf(line, "%d", &pid)
		must(t, err)
		if pid <= 1 || pid == master.Process.Pid {
			t.Fatalf("invalid worker pid %d", pid)
		}
		paused, err = os.FindProcess(pid)
		must(t, err)
		must(t, paused.Signal(syscall.SIGSTOP))
		defer func() {
			if paused != nil {
				_ = paused.Signal(syscall.SIGCONT)
			}
		}()
	}
	if mode == "quit" {
		must(t, quit())
		listeners = nil
	} else {
		write(generations+1, 1, `body = "new-generation"`, listeners...)
		must(t, master.Process.Signal(syscall.SIGHUP))
		wait(fmt.Sprintf("master: active generation=%d", generations+1))
	}
	if migrated {
		wait("worker: draining generation=1 slot=0")
		wait("worker: draining generation=1 slot=1")
	}
	if stopDuringHandoff || removeDuringHandoff {
		if removeDuringHandoff {
			// G1 still owns the UDP queue. G2 needs its grant to relay
			// G1's ACKs once G3 serves only TCP. Releasing G1 must allow
			// G3 to commit without waiting for G1's pending responses.
			must(t, tcp.Close())
			write(3, 1, `body = "new-generation"`)
			must(t, master.Process.Signal(syscall.SIGHUP))
			wait("master: starting generation=3 ")
		} else {
			must(t, quit())
			wait("worker: draining generation=2 ")
		}
		must(t, paused.Signal(syscall.SIGCONT))
		_ = paused.Release()
		paused = nil
		wait("worker: draining generation=1 ")
		listeners = nil
		if removeDuringHandoff {
			wait("master: active generation=3")
			wait("worker: draining generation=2 ")
		}
	}
	for _, a := range listeners {
		must(t, exchange(ctx, dial(a), "/slow", -1, []byte("new-generation"), nil, nil))
		t.Logf("fresh connection at %s answered before releasing the origins", a)
	}
	if switchTCP || removeDuringHandoff {
		client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}, Timeout: time.Second * 3}
		res, err := client.Get("http://" + address + "/slow")
		must(t, err)
		body, err := io.ReadAll(res.Body)
		res.Body.Close()
		must(t, err)
		if res.ProtoMajor != 1 || res.StatusCode != 200 || string(body) != "new-generation" {
			t.Fatal("HTTP/1 switch failed")
		}
		t.Log("new TCP owner replied while old QUIC streams were pending")
	}
	if phases {
		// Let the wait exceed both the upload and write budgets, well below
		// the 15s upstream and transport idle deadlines.
		time.Sleep(450 * time.Millisecond)
	}
	if mode == "same_address_and_graceful_stop" {
		must(t, quit())
		wait("worker: draining generation=3 ")
	}
	releaseGeneration := func(gen int) {
		t.Helper()
		select {
		case err := <-results[gen]:
			t.Fatalf("generation %d ended before release: %v", gen+1, err)
		default:
		}
		close(release[gen])
	}
	if parallel {
		// Require the new UDP owner to serve both previous generations at once.
		for gen := 0; gen < generations; gen++ {
			releaseGeneration(gen)
		}
	}
	for gen := generations - 1; gen >= 0; gen-- {
		if !parallel {
			releaseGeneration(gen)
		}
		for i := 0; i < count; i++ {
			select {
			case err := <-results[gen]:
				must(t, err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}
		if migrated {
			wait("master: reaped generation=1 slot=0")
			wait("master: reaped generation=1 slot=1")
		} else if gen == 0 {
			wait("master: reaped generation=1 ")
		}
		t.Logf("generation %d: all %d original responses verified", gen+1, count)
	}
}
