//go:build linux

// Run from the repository root, using the existing HTTP/3 test dependencies.
// AEG_MAIA_ACME_TEST_BIN=/path/to/aeg-maia go -C tools/http-load test -mod=readonly -v -count=1 ../../modules/acme/tests/acme_test.go
// All ACME endpoints, challenge probes and HTTPS connections use loopback.
package acme_test

import (
	"bufio"
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json"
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
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/quic-go/quic-go/http3"
)

var names = []string{"example.org", "www.example.org"}
var b64 = base64.RawURLEncoding

const challengePath = "/.well-known/acme-challenge/"

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func certPEM(der []byte) []byte {
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}

type issuer struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
}

func newIssuer(t *testing.T, parent *issuer, name string) *issuer {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	check(t, err)
	cert := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()), Subject: pkix.Name{CommonName: name},
		NotBefore: time.Now().AddDate(-1, 0, 0), NotAfter: time.Now().AddDate(1, 0, 0),
		BasicConstraintsValid: true, IsCA: true, KeyUsage: x509.KeyUsageCertSign,
	}
	if parent == nil {
		parent = &issuer{cert, key}
	}
	der, err := x509.CreateCertificate(rand.Reader, cert, parent.cert, &key.PublicKey, parent.key)
	check(t, err)
	parsed, err := x509.ParseCertificate(der)
	check(t, err)
	return &issuer{parsed, key}
}

// Pause each order after validating its JWS, before creating any challenges.
// The test can inspect Maia while an order is in flight, even on slow hosts.
type orderGate struct {
	started, resume chan struct{}
}

// The CA accepts a single registration. Subsequent orders must use that account,
// even across process restarts. Every proof is fetched from actual Maia workers.
type testCA struct {
	*issuer
	t                   *testing.T
	base, plain, secure string
	roots               *x509.CertPool
	gates               []orderGate
	rejected            chan struct{} // non-nil to reject the last challenge of the second order

	mu               sync.Mutex
	requests, orders int
	nonces           map[string]bool
	account          *ecdsa.PublicKey
	thumb            string
	validated        [2]bool
	chain            []byte
	certID           string // ARI identifier of the most recently issued leaf
	ariSeen          bool
	replaces         string
}

type object = map[string]any

func (ca *testCA) verify(r *http.Request) ([]byte, error) {
	var jws struct{ Protected, Payload, Signature string }
	if err := json.NewDecoder(r.Body).Decode(&jws); err != nil {
		return nil, err
	}
	var header struct {
		Alg, URL, Nonce, Kid string
		JWK                  struct{ X, Y string }
	}
	raw, err := b64.DecodeString(jws.Protected)
	if err != nil || json.Unmarshal(raw, &header) != nil || header.Alg != "ES256" ||
		header.URL != ca.base+r.URL.Path || !ca.nonces[header.Nonce] {
		return nil, fmt.Errorf("bad JWS header or nonce")
	}
	delete(ca.nonces, header.Nonce)
	if r.URL.Path == "/new-account" {
		if ca.account != nil {
			return nil, fmt.Errorf("duplicate registration")
		}
		x, _ := b64.DecodeString(header.JWK.X)
		y, _ := b64.DecodeString(header.JWK.Y)
		ca.account = &ecdsa.PublicKey{Curve: elliptic.P256(), X: new(big.Int).SetBytes(x), Y: new(big.Int).SetBytes(y)}
		jwk, _ := json.Marshal(object{"crv": "P-256", "kty": "EC", "x": header.JWK.X, "y": header.JWK.Y})
		hash := sha256.Sum256(jwk)
		ca.thumb = b64.EncodeToString(hash[:])
	} else if ca.account == nil || header.Kid != ca.base+"/account" {
		return nil, fmt.Errorf("missing account")
	}
	hash := sha256.Sum256([]byte(jws.Protected + "." + jws.Payload))
	sig, err := b64.DecodeString(jws.Signature)
	if err != nil || len(sig) != 64 || !ecdsa.Verify(ca.account, hash[:], new(big.Int).SetBytes(sig[:32]), new(big.Int).SetBytes(sig[32:])) {
		return nil, fmt.Errorf("bad account signature")
	}
	return b64.DecodeString(jws.Payload)
}

// A fresh connection for each probe ensures a full handshake with the
// current chain. Protocol 0 is cleartext HTTP/1.1 on the validation listener.
func (ca *testCA) fetch(method, host, path string, protocol int, serials ...int64) (string, int, error) {
	url := "http://" + ca.plain
	if protocol != 0 {
		url = "https://" + ca.secure
	}
	req, err := http.NewRequest(method, url+path, nil)
	if err != nil {
		return "", 0, err
	}
	req.Host = host
	cfg := &tls.Config{RootCAs: ca.roots, ServerName: host}
	client := http.Client{Timeout: 3 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	if protocol == 3 {
		tr := &http3.Transport{TLSClientConfig: cfg}
		defer tr.Close()
		client.Transport = tr
	} else {
		client.Transport = &http.Transport{DisableKeepAlives: true, ForceAttemptHTTP2: protocol == 2, TLSClientConfig: cfg}
	}
	res, err := client.Do(req)
	if err != nil {
		return "", 0, err
	}
	defer res.Body.Close()
	if protocol == 0 && method == "GET" && strings.HasPrefix(path, challengePath) && !strings.Contains(path, "?") {
		if res.Header.Get("Cache-Control") != "no-store" {
			return "", 0, fmt.Errorf("cacheable challenge response: %v", res.Header)
		}
		if res.StatusCode == 200 && res.Header.Get("Content-Type") != "application/octet-stream" {
			return "", 0, fmt.Errorf("incorrect challenge type: %v", res.Header)
		}
	}
	if protocol != 0 {
		if res.ProtoMajor != protocol || res.TLS == nil || len(res.TLS.PeerCertificates) == 0 {
			return "", 0, fmt.Errorf("expected HTTP/%d over TLS, got %s", protocol, res.Proto)
		}
		if got := res.TLS.PeerCertificates[0].SerialNumber.Int64(); !slices.Contains(serials, got) {
			return "", 0, fmt.Errorf("expected one of certificates %v, got %d", serials, got)
		}
	}
	data, err := io.ReadAll(res.Body)
	return string(data), res.StatusCode, err
}

func challengeToken(order, i int) string {
	hash := sha256.Sum256([]byte(fmt.Sprintf("%d/%d", order, i)))
	return b64.EncodeToString(hash[:])
}

func (ca *testCA) serve(w http.ResponseWriter, r *http.Request) (any, error) {
	path := r.URL.Path
	if strings.HasPrefix(path, "/renewal-info/") {
		if ca.rejected != nil || r.Method != "GET" || ca.certID == "" || path != "/renewal-info/"+ca.certID {
			return nil, fmt.Errorf("unexpected renewal info request: %s %s", r.Method, path)
		}
		// A past window is the only reason to replace the fresh first
		// certificate. Later certificates receive a normal future window.
		start := time.Now().UTC().AddDate(0, 0, 50)
		if ca.orders == 1 {
			ca.ariSeen = true
			start = time.Now().UTC().Add(-2 * time.Hour)
		}
		w.Header().Set("Retry-After", "21600")
		return object{"suggestedWindow": object{"start": start.Format(time.RFC3339), "end": start.Add(time.Hour).Format(time.RFC3339)}}, nil
	}
	var payload []byte
	var err error
	if r.Method == "POST" {
		payload, err = ca.verify(r)
		if err != nil {
			return nil, err
		}
	} else if path != "/directory" && path != "/nonce" {
		return nil, fmt.Errorf("expected POST")
	}

	order := object{"authorizations": []string{ca.base + "/auth/0", ca.base + "/auth/1"}, "finalize": ca.base + "/finalize"}
	switch path {
	case "/directory":
		directory := object{"newNonce": ca.base + "/nonce", "newAccount": ca.base + "/new-account", "newOrder": ca.base + "/new-order"}
		if ca.rejected == nil {
			directory["renewalInfo"] = ca.base + "/renewal-info"
		}
		return directory, nil
	case "/nonce":
		w.WriteHeader(http.StatusOK)
		return nil, nil
	case "/new-account":
		var account struct {
			TermsOfServiceAgreed bool
			Contact              []string
		}
		if json.Unmarshal(payload, &account) != nil || !account.TermsOfServiceAgreed || !slices.Contains(account.Contact, "mailto:admin@example.org") {
			return nil, fmt.Errorf("incorrect account payload")
		}
		w.Header().Set("Location", ca.base+"/account")
		w.WriteHeader(201)
		return object{"status": "valid"}, nil
	case "/new-order":
		var request struct {
			Identifiers []struct{ Type, Value string }
			Replaces    string
		}
		if json.Unmarshal(payload, &request) != nil || len(request.Identifiers) != len(names) {
			return nil, fmt.Errorf("bad identifiers")
		}
		for i, id := range request.Identifiers {
			if id.Type != "dns" || id.Value != names[i] {
				return nil, fmt.Errorf("unexpected identifier %v", id)
			}
		}
		if ca.rejected == nil && ca.orders == 1 {
			if !ca.ariSeen || request.Replaces != ca.certID {
				return nil, fmt.Errorf("expected renewal info query and replaces %q, got %t and %q", ca.certID, ca.ariSeen, request.Replaces)
			}
		} else if request.Replaces != "" {
			return nil, fmt.Errorf("unexpected replaces %q", request.Replaces)
		}
		ca.replaces = request.Replaces
		ca.orders++
		if ca.orders > len(ca.gates) {
			return nil, fmt.Errorf("unexpected extra order")
		}
		gate := ca.gates[ca.orders-1]
		close(gate.started)
		select {
		case <-gate.resume:
		case <-r.Context().Done():
			return nil, r.Context().Err()
		case <-time.After(20 * time.Second):
			return nil, fmt.Errorf("timed out waiting to release order %d", ca.orders)
		}
		ca.validated, ca.chain = [2]bool{}, nil
		w.Header().Set("Location", ca.base+"/order")
		w.WriteHeader(201)
	case "/auth/0", "/auth/1", "/challenge/0", "/challenge/1":
		i := int(path[len(path)-1] - '0')
		token := challengeToken(ca.orders, i)
		endpoint := fmt.Sprintf("/challenge/%d", i)
		challenge := object{"type": "http-01", "token": token, "url": ca.base + endpoint, "status": "pending"}
		if path == endpoint {
			// Multiple CA validators may hit the same proof on different workers.
			var validators sync.WaitGroup
			for n := 0; n < 16; n++ {
				validators.Add(1)
				go func() {
					defer validators.Done()
					body, code, err := ca.fetch("GET", names[i], challengePath+token, 0, 0)
					if err != nil || code != 200 || body != token+"."+ca.thumb {
						ca.t.Errorf("challenge %d mismatch: %d %q (%v)", i, code, body, err)
					}
				}()
			}
			validators.Wait()
			if ca.t.Failed() {
				return nil, fmt.Errorf("HTTP-01 validation failed")
			}
			if _, code, err := ca.fetch("GET", names[1-i], challengePath+token, 0, 0); err != nil || code != 404 {
				return nil, fmt.Errorf("challenge leaked across hosts: %d (%v)", code, err)
			}
			// A request for another path, a rewrite, or a non-GET must
			// never reveal an active proof. During renewal also check TLS.
			for _, probe := range []struct {
				method, path string
				proto        int
			}{
				{"GET", challengePath + token + "?other", 0},
				{"POST", challengePath + token, 0},
				{"GET", "/redirect", 0},
				{"GET", challengePath + token, 1},
			} {
				if probe.proto != 0 && ca.orders != 2 {
					continue
				}
				body, code, err := ca.fetch(probe.method, names[i], probe.path, probe.proto, 1)
				if err != nil || strings.Contains(body, ca.thumb) {
					return nil, fmt.Errorf("unexpected response to %s %s (protocol %d): %d %q (%v)", probe.method, probe.path, probe.proto, code, body, err)
				}
			}
			if ca.rejected != nil && ca.orders == 2 && i == 1 {
				w.Header().Set("Content-Type", "application/problem+json")
				w.Header().Set("Retry-After", "7200")
				w.WriteHeader(http.StatusForbidden)
				close(ca.rejected)
				return object{"type": "urn:ietf:params:acme:error:unauthorized", "detail": "renewal rejected", "status": 403}, nil
			}
			ca.validated[i] = true
			challenge["status"] = "valid"
			return challenge, nil
		}
		status := "pending"
		if ca.validated[i] {
			status = "valid"
			challenge["status"] = status
		}
		return object{"identifier": object{"type": "dns", "value": names[i]}, "challenges": []object{challenge}, "status": status}, nil
	case "/finalize":
		var body struct{ CSR string }
		if json.Unmarshal(payload, &body) != nil || ca.validated != [2]bool{true, true} || ca.chain != nil {
			return nil, fmt.Errorf("unexpected finalization")
		}
		der, err := b64.DecodeString(body.CSR)
		if err != nil {
			return nil, err
		}
		csr, err := x509.ParseCertificateRequest(der)
		if err != nil || csr.CheckSignature() != nil || !slices.Equal(csr.DNSNames, names) {
			return nil, fmt.Errorf("bad CSR")
		}
		// Keep the past ARI window within the certificate's lifetime.
		start := time.Now().Add(-24 * time.Hour)
		if ca.orders == 1 && ca.rejected != nil {
			// Without ARI, drive the rejected renewal by the local lifetime rule.
			start = time.Now().AddDate(0, 0, -70)
		}
		leaf := &x509.Certificate{SerialNumber: big.NewInt(int64(ca.orders)), DNSNames: csr.DNSNames,
			NotBefore: start, NotAfter: start.AddDate(0, 0, 90), ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
		raw, err := x509.CreateCertificate(rand.Reader, leaf, ca.cert, csr.PublicKey, ca.key)
		if err != nil {
			return nil, err
		}
		// The fixture uses one-byte positive serial numbers. Go places
		// this issuer's subject key ID in the leaf's authority key ID.
		ca.certID = b64.EncodeToString(ca.cert.SubjectKeyId) + "." + b64.EncodeToString(leaf.SerialNumber.Bytes())
		ca.chain = append(certPEM(raw), certPEM(ca.cert.Raw)...)
	case "/cert":
		w.Header().Set("Content-Type", "application/pem-certificate-chain")
		_, err = w.Write(ca.chain)
		return nil, err
	case "/order":
	default:
		return nil, fmt.Errorf("unknown endpoint")
	}
	if ca.replaces != "" {
		order["replaces"] = ca.replaces
	}
	order["status"] = "pending"
	if ca.validated == [2]bool{true, true} {
		order["status"] = "ready"
	}
	if ca.chain != nil {
		order["status"] = "valid"
		order["certificate"] = ca.base + "/cert"
	}
	return order, nil
}

func (ca *testCA) counts() (int, int) {
	ca.mu.Lock()
	defer ca.mu.Unlock()
	return ca.requests, ca.orders
}

func (ca *testCA) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	ca.mu.Lock()
	defer ca.mu.Unlock()
	ca.requests++
	nonce := b64.EncodeToString([]byte(fmt.Sprintf("test-nonce-%d", ca.requests)))
	ca.nonces[nonce] = true
	w.Header().Set("Replay-Nonce", nonce)
	w.Header().Set("Content-Type", "application/json")
	result, err := ca.serve(w, r)
	if err != nil {
		ca.t.Errorf("CA %s: %v", r.URL.Path, err)
		http.Error(w, "{}", 400)
		return
	}
	if result != nil {
		json.NewEncoder(w).Encode(result)
	}
}

// Keep making fresh HTTP/1, HTTP/2 and HTTP/3 connections while renewal
// is in flight. Each handshake must present a whole trusted old or new chain.
func (ca *testCA) probeDuringRenewal(t *testing.T) func() {
	t.Helper()
	stop := make(chan struct{})
	var ready, done sync.WaitGroup
	ready.Add(3)
	done.Add(3)
	for protocol := 1; protocol <= 3; protocol++ {
		go func(protocol int) {
			defer done.Done()
			for n := 0; ; n++ {
				body, code, err := ca.fetch("GET", names[n%len(names)], "/", protocol, 1, 2)
				if n == 0 {
					ready.Done()
				}
				if err != nil || code != 200 || body != "fallback" {
					t.Errorf("during renewal HTTP/%d: %d %q (%v)", protocol, code, body, err)
					return
				}
				select {
				case <-stop:
					t.Logf("HTTP/%d completed %d fresh connections during renewal", protocol, n+1)
					return
				case <-time.After(4 * time.Millisecond):
				}
			}
		}(protocol)
	}
	ready.Wait()
	return sync.OnceFunc(func() { close(stop); done.Wait() })
}

// Verify that a single TCP connection survives a certificate swap. A second
// request uses the existing TLS session, independently of the fresh probes.
func (ca *testCA) keepAlive(t *testing.T) (*tls.Conn, func()) {
	t.Helper()
	conn, err := tls.DialWithDialer(&net.Dialer{Timeout: 3 * time.Second}, "tcp", ca.secure, &tls.Config{
		RootCAs: ca.roots, ServerName: names[0], NextProtos: []string{"http/1.1"},
	})
	check(t, err)
	reader := bufio.NewReader(conn)
	return conn, func() {
		t.Helper()
		check(t, conn.SetDeadline(time.Now().Add(3*time.Second)))
		_, err := fmt.Fprintf(conn, "GET / HTTP/1.1\r\nHost: %s\r\n\r\n", names[0])
		check(t, err)
		res, err := http.ReadResponse(reader, nil)
		check(t, err)
		defer res.Body.Close()
		body, err := io.ReadAll(res.Body)
		check(t, err)
		if res.StatusCode != 200 || string(body) != "fallback" || conn.ConnectionState().PeerCertificates[0].SerialNumber.Int64() != 1 {
			t.Fatalf("original connection: %s %q", res.Status, body)
		}
	}
}

func await(t *testing.T, what string, event <-chan struct{}) {
	t.Helper()
	select {
	case <-event:
	case <-time.After(30 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

type snapshot struct {
	Master     int `json:"master_pid"`
	Generation int `json:"active_generation"`
	Workers    []struct {
		PID, Generation int
		State           string
	}
}

func (s snapshot) activePIDs() []int {
	var pids []int
	for _, worker := range s.Workers {
		if worker.Generation == s.Generation && worker.State == "active" {
			pids = append(pids, worker.PID)
		}
	}
	slices.Sort(pids)
	return pids
}

// Only the elected maintenance thread keeps this deployment's file open.
// The master launches all test workers in its own process group.
func (s snapshot) issuerPID(dir string) (int, error) {
	var owners []int
	lock := filepath.Join(dir, "state", "issuer.lock")
	for _, pid := range s.activePIDs() {
		files, err := filepath.Glob(fmt.Sprintf("/proc/%d/fd/*", pid))
		if err != nil {
			return 0, err
		}
		for _, file := range files {
			if path, err := os.Readlink(file); err == nil && path == lock {
				owners = append(owners, pid)
				break
			}
		}
	}
	if len(owners) != 1 {
		return 0, fmt.Errorf("expected a single issuer, found %v", owners)
	}
	return owners[0], nil
}

func TestACME(t *testing.T) {
	t.Run("renewal", func(t *testing.T) { exerciseACME(t, false) })
	t.Run("rejected_renewal", func(t *testing.T) { exerciseACME(t, true) })
}

func exerciseACME(t *testing.T, reject bool) {
	bin := os.Getenv("AEG_MAIA_ACME_TEST_BIN")
	if bin == "" {
		t.Fatal("set AEG_MAIA_ACME_TEST_BIN to the assembled HTTP + ACME binary")
	}
	bin, err := filepath.Abs(bin)
	check(t, err)
	dir := t.TempDir()
	root := newIssuer(t, nil, "test root")
	ca := &testCA{issuer: newIssuer(t, root, "test intermediate"), t: t, roots: x509.NewCertPool(), nonces: map[string]bool{}}
	ca.gates = make([]orderGate, 2)
	for i := range ca.gates {
		ca.gates[i] = orderGate{make(chan struct{}), make(chan struct{})}
	}
	if reject {
		ca.rejected = make(chan struct{})
	}
	ca.roots.AddCert(root.cert)
	server := httptest.NewUnstartedServer(ca)
	ca.base = "https://" + server.Listener.Addr().String()
	// The default httptest certificate has CA=true. Use a real server leaf.
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	check(t, err)
	loopback := &x509.Certificate{SerialNumber: big.NewInt(100), IPAddresses: []net.IP{net.ParseIP("127.0.0.1")},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	der, err := x509.CreateCertificate(rand.Reader, loopback, root.cert, &key.PublicKey, root.key)
	check(t, err)
	server.TLS = &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}}
	func() {
		for _, addr := range []*string{&ca.plain, &ca.secure} {
			listener, err := net.Listen("tcp4", "127.0.0.1:0")
			check(t, err)
			defer listener.Close()
			*addr = listener.Addr().String()
		}
		udp, err := net.ListenPacket("udp4", ca.secure)
		check(t, err)
		udp.Close()
	}()
	check(t, os.WriteFile(filepath.Join(dir, "ca.pem"), certPEM(root.cert.Raw), 0600))
	// No ACME phase declaration. In the rejection case, install business
	// rules that would intercept a challenge if it reached normal phases.
	phases := ""
	if reject {
		phases = fmt.Sprintf(`phase_modules = [
    { name = "business", kind = "server_rewrite", options = { from = "%s", to = "/blocked" } },
    { name = "blocked", kind = "deny", options = { path = "/blocked" } },
    { name = "alias", kind = "rewrite", options = { from = "/redirect", to = "%s" } },
]`, challengePath+challengeToken(1, 0), challengePath+challengeToken(2, 0))
	}
	config := fmt.Sprintf(`
[process]
workers = 3
drain_timeout_ms = 2000
[memory]
region_bytes = 8388608
[logging]
directory = "logs"
format = "pid={pid} {http_status} {http_method} {path} {message}"
[logging.outputs]
info = ["file:info.log"]
[modules.http]
listen = [
    { address = "%s", versions = ["v1"], tls = false },
    { address = "%s", versions = ["v1", "v2", "v3"], tls = true },
]
allowed_hosts = ["example.org", "www.example.org"]
%s
[modules.http.tls]
certificate = "provider://acme/site"
private_key = "provider://acme/site"
server_names = ["example.org", "www.example.org"]
[[modules.http.routes]]
path = "/"
match_type = "prefix"
body = "fallback"
[modules.acme]
directory = "%s/directory"
ca_file = "ca.pem"
state_dir = "state"
email = "admin@example.org"
accept_terms = true
[[modules.acme.certificates]]
name = "site"
domains = ["example.org", "www.example.org"]
`, ca.plain, ca.secure, phases, ca.base)
	path := filepath.Join(dir, "maia.toml")
	check(t, os.WriteFile(path, []byte(config), 0600))
	server.StartTLS()
	defer server.Close()
	run := func(args ...string) string {
		cmd := exec.Command(bin, args...)
		cmd.Dir = dir
		data, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("maia %v: %v\n%s", args, err, data)
		}
		return string(data)
	}
	run("check", "-c", "maia.toml")
	requests, _ := ca.counts()
	if _, err := os.Stat(filepath.Join(dir, "state")); !os.IsNotExist(err) || requests != 0 {
		t.Fatal("check caused ACME side effects")
	}
	start := func() func() {
		proc := exec.Command(bin, "run", "-c", "maia.toml")
		proc.Dir, proc.Stdout, proc.Stderr = dir, os.Stdout, os.Stderr
		proc.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		check(t, proc.Start())
		done := make(chan error, 1)
		go func() { done <- proc.Wait() }()
		return sync.OnceFunc(func() {
			defer func() {
				if t.Failed() {
					syscall.Kill(-proc.Process.Pid, syscall.SIGKILL)
				}
			}()
			run("-s", "stop")
			select {
			case err := <-done:
				check(t, err)
			case <-time.After(10 * time.Second):
				t.Fatal("Maia did not stop")
			}
		})
	}
	wait := func(description string, probe func() error) {
		deadline := time.Now().Add(time.Minute)
		for {
			err := probe()
			if err == nil {
				return
			}
			if t.Failed() || time.Now().After(deadline) {
				t.Fatalf("%s: %v", description, err)
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
	status := func() snapshot {
		var state snapshot
		check(t, json.Unmarshal([]byte(run("status", "--json")), &state))
		return state
	}
	expectedBody := "fallback"
	serving := func(serial int64) error {
		for _, host := range names {
			for proto := 1; proto <= 3; proto++ {
				body, code, err := ca.fetch("GET", host, "/", proto, serial)
				if err != nil || code != 200 || body != expectedBody {
					return fmt.Errorf("HTTPS %s HTTP/%d: %d %q (%v)", host, proto, code, body, err)
				}
			}
		}
		return nil
	}
	cleared := func(order int) error {
		for i, host := range names {
			if _, code, err := ca.fetch("GET", host, challengePath+challengeToken(order, i), 0, 0); err != nil || code != 404 {
				return fmt.Errorf("stale challenge for %s: %d (%v)", host, code, err)
			}
		}
		return nil
	}
	stop := start()
	defer stop()
	await(t, "initial order", ca.gates[0].started)
	var before snapshot
	wait("initial generation", func() error {
		before = status()
		if before.Master == 0 || before.Generation != 1 || len(before.activePIDs()) != 3 {
			return fmt.Errorf("not all workers active: %+v", before)
		}
		return nil
	})
	unchanged := func() {
		t.Helper()
		after := status()
		if after.Generation != before.Generation || after.Master != before.Master || !slices.Equal(after.activePIDs(), before.activePIDs()) {
			t.Fatalf("unexpected process change during certificate update: %+v -> %+v", before, after)
		}
	}

	// A missing certificate fails the handshake, without blocking HTTP-01
	// or requiring a placeholder certificate to start the listener.
	raw, err := net.DialTimeout("tcp", ca.secure, 3*time.Second)
	check(t, err)
	check(t, raw.SetDeadline(time.Now().Add(3*time.Second)))
	empty := tls.Client(raw, &tls.Config{RootCAs: ca.roots, ServerName: names[0], NextProtos: []string{"http/1.1"}})
	err = empty.Handshake()
	raw.Close()
	var untrusted *tls.CertificateVerificationError
	if err == nil || errors.Is(err, os.ErrDeadlineExceeded) || errors.As(err, &untrusted) || len(empty.ConnectionState().PeerCertificates) != 0 {
		t.Fatalf("expected a prompt handshake failure without a certificate, got %v", err)
	}
	if body, code, err := ca.fetch("GET", names[0], "/.well-known/other", 0, 0); err != nil || code != 200 || body != "fallback" {
		t.Fatalf("ordinary route during issuance: %d %q (%v)", code, body, err)
	}
	if reject {
		if _, code, err := ca.fetch("GET", names[0], "/blocked", 0, 0); err != nil || code != 403 {
			t.Fatalf("business deny rule: %d (%v)", code, err)
		}
	}
	check(t, cleared(1))
	close(ca.gates[0].resume)
	wait("initial certificate", func() error { return serving(1) })
	unchanged()
	await(t, "automatic renewal", ca.gates[1].started)
	check(t, cleared(1))
	held, probe := ca.keepAlive(t)
	defer held.Close()
	probe()

	// A live certificate update must never implicitly deploy pending edits.
	edited := strings.Replace(config, "fallback", "edited", 1)
	check(t, os.WriteFile(path, []byte(edited), 0600))
	finishProbes := ca.probeDuringRenewal(t)
	defer finishProbes()
	close(ca.gates[1].resume)
	serial := int64(2)
	if reject {
		serial = 1
		await(t, "rejected renewal", ca.rejected)
		wait("retry state", func() error {
			matches, err := filepath.Glob(filepath.Join(dir, "state", "*.retry"))
			if err != nil || len(matches) != 1 {
				return fmt.Errorf("retry records: %v (%v)", matches, err)
			}
			raw, err := os.ReadFile(matches[0])
			var retry []json.RawMessage
			var deadline int64
			if err != nil || json.Unmarshal(raw, &retry) != nil || len(retry) < 2 ||
				json.Unmarshal(retry[1], &deadline) != nil || deadline < time.Now().Unix()+7000 {
				return fmt.Errorf("CA Retry-After lost: %s (%v)", raw, err)
			}
			return nil
		})
	}
	wait("renewal", func() error {
		if err := serving(serial); err != nil {
			return err
		}
		return cleared(2)
	})
	finishProbes()
	probe()
	held.Close()
	unchanged()

	expectedBody = "edited"
	run("-s", "reload")
	wait("explicit reload", func() error {
		if current := status(); current.Generation <= before.Generation || len(current.activePIDs()) != 3 {
			return fmt.Errorf("waiting for new generation: %+v", current)
		}
		return serving(serial)
	})
	stop()

	// Inspect the flushed access log. Concurrent requests alone cannot
	// establish that the proof was visible in multiple worker processes.
	log, err := os.ReadFile(filepath.Join(dir, "logs", "info.log"))
	check(t, err)
	var validators []int
	for _, pid := range before.activePIDs() {
		if bytes.Contains(log, []byte(fmt.Sprintf("pid=%d 200 GET %s", pid, challengePath))) {
			validators = append(validators, pid)
		}
	}
	if len(validators) < 2 {
		t.Fatalf("expected HTTP-01 answers from multiple workers, got %v of %v", validators, before.activePIDs())
	}
	t.Logf("HTTP-01 served by PIDs %v in generation %d", validators, before.Generation)

	stop = start()
	defer stop()
	wait("restart", func() error { return serving(serial) })
	// The rejected certificate is still due. Kill the issuer while it
	// holds both locks, then verify robust owner recovery and durable
	// backoff without deploying a new generation or submitting an order.
	if reject {
		var owner int
		var original snapshot
		wait("elected issuer", func() error {
			original = status()
			if len(original.activePIDs()) != 3 {
				return fmt.Errorf("incomplete worker set")
			}
			var err error
			owner, err = original.issuerPID(dir)
			return err
		})
		process, err := os.FindProcess(owner)
		check(t, err)
		defer process.Release()
		group, err := syscall.Getpgid(owner)
		check(t, err)
		if group != original.Master || owner == original.Master || owner <= 1 {
			t.Fatal("issuer is outside test worker group")
		}
		check(t, process.Kill())
		wait("single replacement issuer", func() error {
			next := status()
			if next.Master != original.Master || next.Generation != original.Generation || len(next.activePIDs()) != 3 || slices.Contains(next.activePIDs(), owner) {
				return fmt.Errorf("waiting for worker replacement: %+v", next)
			}
			replacement, err := next.issuerPID(dir)
			if err != nil {
				return err
			}
			t.Logf("issuer failover %d -> %d in generation %d", owner, replacement, next.Generation)
			return serving(serial)
		})
		time.Sleep(time.Second)
		check(t, serving(serial))
	}
	stop()
	state := filepath.Join(dir, "state")
	info, err := os.Lstat(state)
	check(t, err)
	if !info.IsDir() || info.Mode().Perm() != 0700 {
		t.Fatalf("state directory mode %v", info.Mode())
	}
	files, err := os.ReadDir(state)
	check(t, err)
	hasRetry := false
	for _, entry := range files {
		info, err := entry.Info()
		check(t, err)
		if !info.Mode().IsRegular() || info.Mode().Perm() != 0600 {
			t.Errorf("%s mode %v", entry.Name(), info.Mode())
		}
		hasRetry = hasRetry || filepath.Ext(entry.Name()) == ".retry"
	}
	if hasRetry != reject {
		t.Errorf("persisted retry record = %v, want %v", hasRetry, reject)
	}
	if _, orders := ca.counts(); orders != 2 {
		t.Fatalf("expected two orders, got %d", orders)
	}

	if !reject {
		// Remove the publication pointer in this private fixture after a
		// clean shutdown. A new order must be signed by the same account.
		pointers, err := filepath.Glob(filepath.Join(state, "*.current"))
		check(t, err)
		if len(pointers) != 1 {
			t.Fatalf("unexpected publication pointers: %v", pointers)
		}
		check(t, os.Remove(pointers[0]))
		gate := orderGate{make(chan struct{}), make(chan struct{})}
		ca.mu.Lock()
		ca.gates = append(ca.gates, gate)
		ca.mu.Unlock()
		stop = start()
		defer stop()
		await(t, "order with persisted account", gate.started)
		close(gate.resume)
		wait("reissue", func() error { return serving(3) })
		stop()
	}
}
