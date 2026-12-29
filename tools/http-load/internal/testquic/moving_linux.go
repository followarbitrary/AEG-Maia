// Package testquic provides a movable UDP endpoint for Linux HTTP/3 tests.
package testquic

import (
	"net"
	"sync/atomic"
	"testing"
	"time"
)

// MovingSocket delivers packets from the current socket only. Leave previous sockets bound to
// prevent UDP port reuse and to silently absorb probes on the former path.
type MovingSocket struct {
	current atomic.Pointer[net.UDPConn]
}

func (s *MovingSocket) Move(t *testing.T, ip string) {
	t.Helper()
	next, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.ParseIP(ip)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { next.Close() })
	if old := s.current.Swap(next); old != nil {
		// Release an outstanding read without exposing a timeout to quic-go.
		if err := old.SetReadDeadline(time.Now()); err != nil {
			t.Fatal(err)
		}
	}
}

func (s *MovingSocket) ReadFrom(b []byte) (int, net.Addr, error) {
	for {
		socket := s.current.Load()
		n, peer, err := socket.ReadFrom(b)
		if s.current.Load() == socket {
			return n, peer, err
		}
	}
}

func (s *MovingSocket) WriteTo(b []byte, peer net.Addr) (int, error) {
	return s.current.Load().WriteTo(b, peer)
}
func (s *MovingSocket) LocalAddr() net.Addr               { return s.current.Load().LocalAddr() }
func (s *MovingSocket) Close() error                      { return s.current.Load().Close() }
func (s *MovingSocket) SetDeadline(d time.Time) error     { return s.current.Load().SetDeadline(d) }
func (s *MovingSocket) SetReadDeadline(d time.Time) error { return s.current.Load().SetReadDeadline(d) }
func (s *MovingSocket) SetWriteDeadline(d time.Time) error {
	return s.current.Load().SetWriteDeadline(d)
}
func (s *MovingSocket) SetReadBuffer(n int) error  { return s.current.Load().SetReadBuffer(n) }
func (s *MovingSocket) SetWriteBuffer(n int) error { return s.current.Load().SetWriteBuffer(n) }
