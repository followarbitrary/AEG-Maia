package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net"
	"net/netip"
	"strings"
	"testing"
	"time"
)

func udp(t *testing.T) *net.UDPConn {
	t.Helper()
	c, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func testConfig(a, b *net.UDPConn) config {
	return config{listen: "127.0.0.1:0", primary: a.LocalAddr().String(),
		alternate: b.LocalAddr().String(), idle: time.Minute, maxPaths: 4, maxCIDs: 20}
}

// Only expose the invariant routing fields. Neither the ingress nor these
// tests need access to the protected payload.
func long(first byte, dest, source string) []byte {
	b := []byte{first, 0, 0, 0, 1, byte(len(dest))}
	b = append(b, dest...)
	b = append(b, byte(len(source)))
	b = append(b, source...)
	return append(b, bytes.Repeat([]byte{0x7a}, 1200-len(b))...)
}

func short(dest string) []byte {
	return append(append([]byte{0x41}, dest...), bytes.Repeat([]byte{0xae}, 20)...)
}

func TestSwitchPinsEachFlightOnAReusedClientPort(t *testing.T) {
	a, b, client := udp(t), udp(t), udp(t)
	g, err := start(testConfig(a, b))
	if err != nil {
		t.Fatal(err)
	}
	defer g.close()
	send := func(from, to *net.UDPConn, addr netip.AddrPort, data []byte) netip.AddrPort {
		t.Helper()
		if _, err := from.WriteToUDPAddrPort(data, addr); err != nil {
			t.Fatal(err)
		}
		if err := to.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
			t.Fatal(err)
		}
		var got [1500]byte
		n, source, err := to.ReadFromUDPAddrPort(got[:])
		if err != nil || !bytes.Equal(data, got[:n]) {
			t.Fatalf("received %d bytes, err=%v", n, err)
		}
		return source
	}
	addr := g.front.LocalAddr().(*net.UDPAddr).AddrPort()
	first, second := long(0xc1, "firstcid", ""), long(0xc1, "next-cid", "client02")
	const serverA, serverB = "server-aaaaaaaaa", "server-bbbbbbbbb"
	pa := send(client, a, addr, first)
	g.snapshot("alternate")
	if send(client, a, addr, first) != pa {
		t.Fatal("retransmitted Initial changed path")
	}
	pb := send(client, b, addr, second)
	if send(a, client, pa, long(0xc2, "", serverA)) != addr || send(b, client, pb, long(0xc2, "client02", serverB)) != addr {
		t.Fatal("client-visible endpoint changed")
	}
	if send(client, a, addr, long(0xe3, serverA, "")) != pa || send(client, a, addr, short(serverA)) != pa {
		t.Fatal("primary path changed after cutover")
	}
	g.snapshot("primary")
	if send(client, b, addr, long(0xc2, serverB, "client02")) != pb || send(client, b, addr, short(serverB)) != pb {
		t.Fatal("alternate path changed after cutback")
	}
	send(a, client, pa, short(""))
	send(b, client, pb, short("client02"))
	if send(client, a, addr, long(0xc1, "thirdcid", "")) != pa {
		t.Fatal("did not reuse primary socket")
	}
	s := g.snapshot("stats")
	if s["primary_initials"] != uint64(2) || s["alternate_initials"] != uint64(1) ||
		s["primary_replies"].(uint64) == 0 || s["alternate_replies"].(uint64) == 0 ||
		s["drops"] != uint64(0) || s["paths"] != 2 || s["cids"] != 5 || s["reserved_cids"] != 1 {
		t.Fatal(s)
	}
}

func TestInitialReservesSpaceForServerCID(t *testing.T) {
	c := testConfig(udp(t), udp(t))
	c.maxCIDs = 3
	g, err := start(c)
	if err != nil {
		t.Fatal(err)
	}
	defer g.close()
	client := netip.MustParseAddrPort("127.0.0.1:10101")
	first := long(0xc1, "firstcid", "")
	p := g.selectPath(client, first)
	if p == nil || g.selectPath(client, first) != p || g.snapshot("stats")["reserved_cids"] != 1 {
		t.Fatal("retransmitted Initial must share its reservation")
	}
	g.snapshot("alternate")
	if g.selectPath(client, long(0xc1, "next-cid", "")) != nil {
		t.Fatal("new Initial used a slot reserved for a handshake")
	}
	const server = "server-aaaaaaaaa"
	id, _, valid := header(long(0xc1, "", server), true)
	g.mu.Lock()
	learned := valid && g.learn(p, id) && g.learn(p, id)
	g.mu.Unlock()
	if !learned || g.selectPath(client, short(server)) != p {
		t.Fatal("in-flight handshake lost its backend")
	}
	if s := g.snapshot("stats"); s["cids"] != 2 || s["reserved_cids"] != 0 || s["paths"] != 1 {
		t.Fatal(s)
	}
}

func TestLimitsAndExpiryKeepLivePaths(t *testing.T) {
	c := testConfig(udp(t), udp(t))
	c.maxPaths, c.maxCIDs = 1, 4
	g, err := start(c)
	if err != nil {
		t.Fatal(err)
	}
	defer g.close()
	client := netip.MustParseAddrPort("127.0.0.1:10101")
	other := netip.MustParseAddrPort("127.0.0.1:10102")
	first, second := long(0xc1, "firstcid", ""), long(0xc1, "next-cid", "")
	p := g.selectPath(client, first)
	if p == nil || g.selectPath(other, first) != nil || g.selectPath(client, second) != p {
		t.Fatal("path limit failed")
	}
	if g.selectPath(client, long(0xc1, "thirdcid", "")) != nil {
		t.Fatal("exceeded CID limit")
	}
	g.mu.Lock()
	g.order.Front().Value.(*route).last = time.Now().Add(-c.idle)
	g.mu.Unlock()
	g.reap(time.Now())
	if g.selectPath(client, second) != p || g.snapshot("stats")["cids"] != 1 || g.snapshot("stats")["reserved_cids"] != 1 {
		t.Fatal("one idle connection retired a shared socket")
	}
	if g.selectPath(client, first) != p {
		t.Fatal("idle Initial did not release its reserved server slot")
	}
	g.reap(time.Now().Add(2 * c.idle))
	if g.snapshot("stats")["paths"] != 0 || g.snapshot("stats")["reserved_cids"] != 0 || g.selectPath(other, first) == nil {
		t.Fatal("idle path was not reclaimed")
	}
}

func TestNonInitialsAndInvalidTrafficCannotOpenPaths(t *testing.T) {
	g, err := start(testConfig(udp(t), udp(t)))
	if err != nil {
		t.Fatal(err)
	}
	defer g.close()
	client := netip.MustParseAddrPort("127.0.0.1:9910")
	badVersion := long(0xc1, "abcdefghi", "")
	badVersion[4] = 2
	for _, b := range [][]byte{nil, short("server-aaaaaaaaa"), long(0xe0, "server-aaaaaaaaa", ""),
		long(0xd1, "abcdefghi", ""), badVersion, long(0xc1, "short", ""), long(0xc1, "abcdefghi", "")[:1199],
		long(0xc1, "abcdefghi", strings.Repeat("s", 21)), make([]byte, 1473)} {
		if g.selectPath(client, b) != nil {
			t.Fatalf("routed unsupported packet of %d bytes", len(b))
		}
	}
	if g.snapshot("stats")["paths"] != 0 {
		t.Fatal("invalid input created a path")
	}
	for _, s := range []string{"0.0.0.0:1", "127.0.0.1:0", "example.com:1", "203.0.113.2:55", "[ff02::1]:1"} {
		if _, err := endpoint(s, false); err == nil {
			t.Fatalf("accepted backend %q", s)
		}
	}
}

func TestControlProtocol(t *testing.T) {
	c := testConfig(udp(t), udp(t))
	for _, input := range []string{"alternate\nstats\nprimary\n", "alternate\nstats\nprimary\nstop\nalternate\n"} {
		var buf bytes.Buffer
		if err := run(c, strings.NewReader(input), &buf); err != nil {
			t.Fatal(err)
		}
		want := []string{"primary", "alternate", "alternate", "primary"}
		if strings.Contains(input, "stop") {
			want = append(want, "primary")
		}
		dec := json.NewDecoder(&buf)
		var record map[string]any
		for _, target := range want {
			if err := dec.Decode(&record); err != nil || record["active"] != target || record["listen"] == c.listen {
				t.Fatalf("invalid response %v err=%v", record, err)
			}
		}
		if err := dec.Decode(&record); err != io.EOF {
			t.Fatal("unexpected response after shutdown", err)
		}
	}
}
