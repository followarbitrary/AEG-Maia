package main

import (
	"container/list"
	"encoding/binary"
	"errors"
	"net"
	"net/netip"
	"sync"
	"sync/atomic"
	"time"
)

const (
	maxDatagram = 1472
	serverCID   = 16
	writeLimit  = 50 * time.Millisecond
)

// Maia keeps a single server CID for the connection. A client can open
// many connections through one socket, including across a cutover.
type cid struct {
	n byte
	b [20]byte
}

func (c *cid) read(b []byte) []byte {
	if len(b) == 0 || b[0] > 20 || len(b) < 1+int(b[0]) {
		return nil
	}
	c.n = b[0]
	copy(c.b[:c.n], b[1:])
	return b[1+c.n:]
}

// Only inspect unprotected QUIC v1 fields. Maia authenticates the original
// datagram and checks coalesced packets against the first destination ID.
func header(b []byte, reply bool) (id cid, initial, ok bool) {
	if len(b) < 21 || len(b) > maxDatagram || b[0]&0x40 == 0 {
		return id, false, false
	}
	if b[0]&0x80 == 0 {
		// Short replies already identify their client by the connected
		// backend socket. A client's own CID may even have zero length.
		if reply {
			return id, false, true
		}
		if len(b) < 1+serverCID+20 {
			return id, false, false
		}
		id.n = serverCID
		copy(id.b[:], b[1:1+serverCID])
		return id, false, true
	}
	if binary.BigEndian.Uint32(b[1:5]) != 1 || b[0]&0x10 != 0 {
		return id, false, false
	}
	initial = b[0]&0x20 == 0
	var dest, source cid
	if len(source.read(dest.read(b[5:]))) < 21 {
		return id, false, false
	}
	if reply {
		return source, false, source.n == serverCID
	}
	if initial {
		return dest, true, dest.n >= 8 && len(b) >= 1200
	}
	return dest, false, dest.n == serverCID
}

type pathKey struct {
	client netip.AddrPort
	target int
}

type path struct {
	pathKey
	conn    *net.UDPConn
	refs    int
	pending list.List // one reserved server CID per outstanding Initial
}

type routeKey struct {
	client netip.AddrPort
	id     cid
}

type route struct {
	key         routeKey
	path        *path
	last        time.Time
	order       *list.Element
	reservation *list.Element
}

type ingress struct {
	config
	front    *net.UDPConn
	backend  [2]netip.AddrPort
	done     chan struct{}
	wg       sync.WaitGroup
	send     sync.Mutex // the front socket has one shared write deadline
	mu       sync.Mutex
	active   int
	paths    map[pathKey]*path
	routes   map[routeKey]*route
	order    list.List
	reserved int
	initials [2]uint64
	replies  [2]atomic.Uint64
	drops    atomic.Uint64
}

func (g *ingress) snapshot(cmd string) map[string]any {
	g.mu.Lock()
	defer g.mu.Unlock()
	switch cmd {
	case "primary":
		g.active = 0
	case "alternate":
		g.active = 1
	}
	return map[string]any{
		"listen":           g.front.LocalAddr().String(),
		"active":           [2]string{"primary", "alternate"}[g.active],
		"primary_initials": g.initials[0], "alternate_initials": g.initials[1],
		"primary_replies": g.replies[0].Load(), "alternate_replies": g.replies[1].Load(),
		"drops": g.drops.Load(), "paths": len(g.paths), "cids": len(g.routes),
		"reserved_cids": g.reserved,
	}
}

// Called under mu. An active path can carry a steady stream of short-lived
// connections, so expire the individual IDs independently of their socket.
func (g *ingress) touch(r *route) {
	r.last = time.Now()
	g.order.MoveToBack(r.order)
	if r.reservation != nil {
		r.path.pending.MoveToBack(r.reservation)
	}
}

func (g *ingress) pin(key routeKey, p *path) *route {
	r := &route{key: key, path: p, last: time.Now()}
	r.order = g.order.PushBack(r)
	g.routes[key] = r
	p.refs++
	return r
}

func (g *ingress) release(r *route) {
	if r.reservation != nil {
		r.path.pending.Remove(r.reservation)
		r.reservation = nil
		g.reserved--
	}
}

// The server does not echo the original destination CID. Pool reservations
// per backend path, using the earliest expiring slot first even if replies
// arrive out of order. Repeated replies never consume another slot.
func (g *ingress) learn(p *path, id cid) bool {
	if g.paths[p.pathKey] != p {
		return false
	}
	key := routeKey{p.client, id}
	if r := g.routes[key]; r != nil {
		if r.path != p {
			return false
		}
		g.touch(r)
		return true
	}
	if slot := p.pending.Front(); slot != nil {
		g.release(slot.Value.(*route))
	} else if len(g.routes)+g.reserved >= g.maxCIDs {
		return false
	}
	g.pin(key, p)
	return true
}

func (g *ingress) selectPath(client netip.AddrPort, packet []byte) *path {
	id, initial, valid := header(packet, false)
	if !valid || !trusted(client.Addr()) {
		return nil
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	// A datagram can already be out of ReadFrom when shutdown closes
	// the listener. Do not create another socket after the final sweep.
	select {
	case <-g.done:
		return nil
	default:
	}
	key := routeKey{client, id}
	if r := g.routes[key]; r != nil {
		g.touch(r)
		return r.path
	}
	// An unknown Handshake or short header must never follow the default.
	if !initial || len(g.routes)+g.reserved+2 > g.maxCIDs {
		return nil
	}
	k := pathKey{client, g.active}
	p := g.paths[k]
	if p == nil {
		if len(g.paths) >= g.maxPaths {
			return nil
		}
		conn, err := net.DialUDP("udp", nil, net.UDPAddrFromAddrPort(g.backend[k.target]))
		if err != nil {
			return nil
		}
		_ = conn.SetReadBuffer(128 << 10)
		p = &path{pathKey: k, conn: conn}
		g.paths[k] = p
		g.wg.Add(1)
		go g.reply(p)
	}
	r := g.pin(key, p)
	r.reservation = p.pending.PushBack(r)
	g.reserved++
	g.initials[k.target]++
	return p
}

func (g *ingress) receive() {
	defer g.wg.Done()
	var data [maxDatagram + 1]byte
	for {
		n, client, err := g.front.ReadFromUDPAddrPort(data[:])
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return
			}
			g.drops.Add(1)
			continue
		}
		p := g.selectPath(client, data[:n])
		if p == nil {
			g.drops.Add(1)
			continue
		}
		_ = p.conn.SetWriteDeadline(time.Now().Add(writeLimit))
		if _, err := p.conn.Write(data[:n]); err != nil {
			g.drops.Add(1)
		}
	}
}

func (g *ingress) reply(p *path) {
	defer g.wg.Done()
	var data [maxDatagram + 1]byte
	for {
		n, err := p.conn.Read(data[:])
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return
			}
			g.drops.Add(1)
			continue
		}
		id, _, valid := header(data[:n], true)
		if valid && id.n != 0 {
			// Learn the server ID before the client can use it. A late
			// reply must not reinstall an expired socket.
			g.mu.Lock()
			valid = g.learn(p, id)
			g.mu.Unlock()
		}
		if !valid {
			g.drops.Add(1)
			continue
		}
		g.send.Lock()
		_ = g.front.SetWriteDeadline(time.Now().Add(writeLimit))
		_, err = g.front.WriteToUDPAddrPort(data[:n], p.client)
		g.send.Unlock()
		if err != nil {
			g.drops.Add(1)
		} else {
			g.replies[p.target].Add(1)
		}
	}
}

func (g *ingress) expire() {
	defer g.wg.Done()
	tick := time.NewTicker(min(time.Second, max(time.Millisecond, g.idle/2)))
	defer tick.Stop()
	for {
		select {
		case <-g.done:
			return
		case now := <-tick.C:
			g.reap(now)
		}
	}
}

func (g *ingress) reap(now time.Time) {
	// A burst of Initials can expire together. Limit the time spent
	// holding the routing lock and release sockets outside it.
	for {
		var sockets []*net.UDPConn
		g.mu.Lock()
		n := 0
		for n < 256 && g.order.Len() > 0 {
			r := g.order.Front().Value.(*route)
			if now.Sub(r.last) < g.idle {
				break
			}
			g.order.Remove(r.order)
			delete(g.routes, r.key)
			g.release(r)
			r.path.refs--
			if r.path.refs == 0 {
				delete(g.paths, r.path.pathKey)
				sockets = append(sockets, r.path.conn)
			}
			n++
		}
		g.mu.Unlock()
		for _, conn := range sockets {
			conn.Close()
		}
		if n < 256 {
			return
		}
	}
}

func (g *ingress) close() {
	close(g.done)
	g.front.Close()
	g.mu.Lock()
	for _, p := range g.paths {
		p.conn.Close()
	}
	g.mu.Unlock()
	g.wg.Wait()
}
