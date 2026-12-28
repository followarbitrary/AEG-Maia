package main

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"net"
	"os"
	"sync"
	"time"
)

const udpGrace = 250 * time.Millisecond

type udpLoad struct {
	addr        *net.UDPAddr
	pps, size   int
	m           *metrics
	flows       []udpFlow
	done        chan struct{}
	once        sync.Once
	wg          sync.WaitGroup
	duration    time.Duration
	writeErrors int64
}

type udpFlow struct {
	conn *net.UDPConn
	// Publish a successful write before a fast loopback echo can be counted.
	mu   sync.Mutex
	sent int64
	// Each flow has a single reader.
	unique, reordered, duplicate, corrupt, readErrors int64
	seen                                              []uint64
}

func newUDP(addr string, clients, pps, size int, m *metrics) (workload, error) {
	if clients < 1 || pps < 1 || size < 16 || size > 1500 {
		return nil, fmt.Errorf("UDP requires positive clients and pps, and size between 16 and 1500")
	}
	peer, err := net.ResolveUDPAddr("udp", addr)
	if err != nil {
		return nil, err
	}
	return &udpLoad{
		addr: peer, pps: pps, size: size, m: m,
		flows: make([]udpFlow, clients), done: make(chan struct{}),
	}, nil
}

func (u *udpLoad) start() error {
	for i := range u.flows {
		conn, err := net.DialUDP("udp", nil, u.addr)
		if err != nil {
			for j := range i {
				u.flows[j].conn.Close()
			}
			return fmt.Errorf("UDP client %d: %w", i, err)
		}
		u.flows[i].conn = conn
	}
	u.wg.Add(len(u.flows) + 1)
	for i := range u.flows {
		go u.receive(i)
	}
	started := make(chan struct{})
	go u.send(started)
	<-started
	return nil
}

// Use one aggregate clock. Windows can coalesce timer ticks, so catch up
// according to elapsed time without ever waiting for a reply.
func (u *udpLoad) send(started chan<- struct{}) {
	defer u.wg.Done()
	packet := make([]byte, u.size)
	for i := 16; i < len(packet); i++ {
		packet[i] = byte(31*i + 7)
	}
	// Exclude socket and reader setup from the first tick's budget.
	start := time.Now()
	defer func() { u.duration = time.Since(start) }()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	close(started)
	var attempts int64
	for {
		due := 1 + time.Since(start).Milliseconds()*int64(u.pps)/1000
		for attempts < due {
			select {
			case <-u.done:
				return
			default:
			}
			id := int(attempts % int64(len(u.flows)))
			attempts++
			f := &u.flows[id]
			f.mu.Lock()
			if f.sent > 1<<32-1 {
				f.mu.Unlock()
				u.writeErrors++
				u.m.record("udp", 0, errors.New("UDP sequence exhausted"))
				return
			}
			// The checksum covers the sequence, monotonic send time and
			// payload. Seed it by socket to detect cross-client echoes.
			binary.LittleEndian.PutUint32(packet[4:], uint32(f.sent))
			binary.LittleEndian.PutUint64(packet[8:], uint64(preciseNow()))
			binary.LittleEndian.PutUint32(packet, crc32.Update(uint32(id), crc32.IEEETable, packet[4:]))
			n, err := f.conn.Write(packet)
			if err == nil && n != len(packet) {
				err = io.ErrShortWrite
			}
			if err == nil {
				f.sent++
			}
			f.mu.Unlock()
			if err != nil {
				u.writeErrors++
				u.m.record("udp", 0, err)
			}
		}
		select {
		case <-u.done:
			return
		case <-tick.C:
		}
	}
}

func (u *udpLoad) receive(id int) {
	defer u.wg.Done()
	f := &u.flows[id]
	packet := make([]byte, u.size+1)
	// One bit per packet preserves duplicate detection even for late
	// replies, without retaining payloads or timestamps in the generator.
	var high int64 = -1
	for {
		n, err := f.conn.Read(packet)
		arrival := preciseNow()
		if err != nil {
			if errors.Is(err, os.ErrDeadlineExceeded) || errors.Is(err, net.ErrClosed) {
				return
			}
			f.readErrors++
			u.m.record("udp", 0, err)
			continue
		}
		seq := int64(binary.LittleEndian.Uint32(packet[4:]))
		stamp := binary.LittleEndian.Uint64(packet[8:])
		f.mu.Lock()
		sent := f.sent
		f.mu.Unlock()
		if n != u.size || seq >= sent || stamp > uint64(arrival) ||
			binary.LittleEndian.Uint32(packet) != crc32.Update(uint32(id), crc32.IEEETable, packet[4:n]) {
			f.corrupt++
			u.m.record("udp", 0, errors.New("invalid UDP echo"))
			continue
		}
		word, bit := seq/64, uint64(1)<<(seq%64)
		for int64(len(f.seen)) <= word {
			f.seen = append(f.seen, 0)
		}
		if f.seen[word]&bit != 0 {
			f.duplicate++
			continue
		}
		f.seen[word] |= bit
		if seq < high {
			f.reordered++
		}
		high = max(high, seq)
		f.unique++
		u.m.record("udp", arrival-time.Duration(stamp), nil)
	}
}

func (u *udpLoad) stop() map[string]any {
	u.once.Do(func() {
		close(u.done)
		deadline := time.Now().Add(udpGrace)
		for i := range u.flows {
			c := u.flows[i].conn
			if c != nil && c.SetDeadline(deadline) != nil {
				c.Close()
			}
		}
		u.wg.Wait()
		for i := range u.flows {
			if c := u.flows[i].conn; c != nil {
				c.Close()
			}
		}
	})
	var sent, unique, reordered, duplicate, corrupt, readErrors int64
	var firstMissing, lastMissing int64
	for i := range u.flows {
		f := &u.flows[i]
		sent += f.sent
		unique += f.unique
		reordered += f.reordered
		duplicate += f.duplicate
		corrupt += f.corrupt
		readErrors += f.readErrors
		if f.unique != f.sent && u.writeErrors == 0 {
			// One-based aggregate write ordinal, including warmup and tail.
			for seq := int64(0); seq < f.sent; seq++ {
				if seq/64 < int64(len(f.seen)) && f.seen[seq/64]&(1<<(seq%64)) != 0 {
					continue
				}
				n := seq*int64(len(u.flows)) + int64(i+1)
				if firstMissing == 0 || n < firstMissing {
					firstMissing = n
				}
				lastMissing = max(lastMissing, n)
			}
		}
	}
	return map[string]any{
		"clients": len(u.flows), "size": u.size, "target_pps": u.pps,
		"achieved_pps": float64(sent) / max(u.duration, time.Nanosecond).Seconds(),
		"grace_ms":     udpGrace.Milliseconds(), "sent": sent, "unique": unique, "lost": sent - unique,
		"first_missing": firstMissing, "last_missing": lastMissing,
		"reordered": reordered, "duplicate": duplicate, "corrupt": corrupt,
		"read_errors": readErrors, "write_errors": u.writeErrors,
	}
}
