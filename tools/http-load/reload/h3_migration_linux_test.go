package reload

import (
	"context"
	"crypto/tls"
	"net"
	"strings"
	"testing"
	"time"

	"maia.test/http-load/internal/testquic"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
)

// AEG_MAIA_TEST_BIN=/absolute/path/to/aeg-maia go test -count=1 -v -run '^TestH3MigrationDrain$' ./reload
func TestH3MigrationDrain(t *testing.T) {
	for _, mode := range []string{"quit", "switch_to_tcp", "same_address"} {
		t.Run(mode, func(t *testing.T) { runReload(t, mode, true) })
	}
}

// With two dedicated queues a fresh connection identifies the receiving
// worker for this tuple. Use the same UDP socket for both the probe and the
// original connection so that the kernel must choose the very same queue.
func migratedClient(t *testing.T, ctx context.Context, address string, cfg *tls.Config, logs func() string) *http3.ClientConn {
	t.Helper()
	addr, err := net.ResolveUDPAddr("udp4", address)
	must(t, err)
	socket := new(testquic.MovingSocket)
	socket.Move(t, "127.0.0.1")
	transport := &quic.Transport{Conn: socket}
	t.Cleanup(func() { transport.Close() })
	dial := func() (quic.Connection, *http3.ClientConn) {
		t.Helper()
		q, err := transport.Dial(ctx, addr, cfg, &quic.Config{DisablePathMTUDiscovery: true, Versions: []quic.Version{quic.Version1}})
		must(t, err)
		return q, new(http3.Transport).NewClientConn(q)
	}
	owner := func(client *http3.ClientConn) string {
		t.Helper()
		const marker = "|/owner|200|h3"
		before := strings.Count(logs(), marker)
		must(t, exchange(ctx, client, "/owner", -1, []byte("ready"), nil, nil))
		for end := time.Now().Add(2 * time.Second); time.Now().Before(end); {
			events := logs()
			if strings.Count(events, marker) > before {
				last := events[:strings.LastIndex(events, marker)]
				pid, _, _ := strings.Cut(last[strings.LastIndexByte(last, '\n')+1:], "|")
				return pid
			}
			time.Sleep(5 * time.Millisecond)
		}
		t.Fatal("missing worker probe log")
		return ""
	}

	q, client := dial()
	t.Cleanup(func() { q.CloseWithError(0, "") })
	initial := owner(client)
	for range 32 {
		socket.Move(t, "127.0.0.1")
		probe, fresh := dial()
		ingress := owner(fresh)
		probe.CloseWithError(0, "")
		if ingress != initial {
			if got := owner(client); got != initial {
				t.Fatalf("migrated connection changed worker from %s to %s", initial, got)
			}
			t.Logf("migrated connection owner pid=%s, receiving worker pid=%s", initial, ingress)
			return client
		}
	}
	t.Fatal("could not select a source port on the other worker's receive queue")
	return nil
}
