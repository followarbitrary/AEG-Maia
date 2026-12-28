// quic-ingress routes Maia QUIC v1 datagrams between a trusted network
// and two fixed backends. Changing the default affects only new Initials.
package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"strings"
	"time"
)

type config struct {
	listen, primary, alternate string
	idle                       time.Duration
	maxPaths, maxCIDs          int
}

func trusted(a netip.Addr) bool {
	return a.IsLoopback() || a.IsPrivate()
}

func endpoint(s string, listen bool) (netip.AddrPort, error) {
	a, err := netip.ParseAddrPort(s)
	if err != nil || !trusted(a.Addr()) || a.Addr().Is4In6() || a.Addr().Zone() != "" || (!listen && a.Port() == 0) {
		return netip.AddrPort{}, fmt.Errorf("expected a literal private or loopback IP and port, got %q", s)
	}
	return a, nil
}

func start(c config) (*ingress, error) {
	if c.idle <= 0 || c.maxPaths < 1 || c.maxCIDs < 2 {
		return nil, errors.New("idle and max-paths must be positive and max-cids must be at least two")
	}
	listen, err := endpoint(c.listen, true)
	if err != nil {
		return nil, err
	}
	primary, err := endpoint(c.primary, false)
	if err != nil {
		return nil, err
	}
	alternate, err := endpoint(c.alternate, false)
	if err != nil {
		return nil, err
	}
	front, err := net.ListenUDP("udp", net.UDPAddrFromAddrPort(listen))
	if err != nil {
		return nil, err
	}
	listen = front.LocalAddr().(*net.UDPAddr).AddrPort()
	if primary == alternate || primary == listen || alternate == listen {
		front.Close()
		return nil, errors.New("listener and backends must be distinct")
	}
	// Queue concurrent upload flights while the single reader dispatches.
	// The effective sizes may be smaller on platforms with per-socket caps.
	_ = front.SetReadBuffer(32 << 20)
	_ = front.SetWriteBuffer(8 << 20)
	g := &ingress{
		config: c, front: front, backend: [2]netip.AddrPort{primary, alternate},
		paths: make(map[pathKey]*path), routes: make(map[routeKey]*route),
		done: make(chan struct{}),
	}
	g.wg.Add(2)
	go g.receive()
	go g.expire()
	return g, nil
}

func run(c config, commands io.Reader, output io.Writer) error {
	g, err := start(c)
	if err != nil {
		return err
	}
	defer g.close()
	enc := json.NewEncoder(output)
	if err := enc.Encode(g.snapshot("stats")); err != nil {
		return err
	}
	scanner := bufio.NewScanner(commands)
	for scanner.Scan() {
		cmd := strings.TrimSpace(scanner.Text())
		switch cmd {
		case "primary", "alternate", "stats", "stop":
			if err := enc.Encode(g.snapshot(cmd)); err != nil {
				return err
			}
			if cmd == "stop" {
				return nil
			}
		default:
			fmt.Fprintln(os.Stderr, "expected primary, alternate, stats or stop")
		}
	}
	return scanner.Err()
}

func main() {
	var c config
	flag.StringVar(&c.listen, "listen", "127.0.0.1:0", "UDP listener on a trusted network")
	flag.StringVar(&c.primary, "primary", "", "primary Maia UDP endpoint")
	flag.StringVar(&c.alternate, "alternate", "", "alternate Maia UDP endpoint")
	flag.DurationVar(&c.idle, "idle", 180*time.Second, "idle lifetime of a connection ID")
	flag.IntVar(&c.maxPaths, "max-paths", 4096, "maximum client/backend socket pairs")
	flag.IntVar(&c.maxCIDs, "max-cids", 262144, "maximum original and server connection IDs combined")
	flag.Parse()
	if err := run(c, os.Stdin, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
