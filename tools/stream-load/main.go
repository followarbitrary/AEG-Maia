// Command stream-load runs a persistent, closed-loop TCP or UDP echo workload.
package main

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"slices"
	"sync"
	"time"
)

const timeout = 4 * time.Second

type config struct {
	network, address string
	size, lanes      int
	warmup, duration time.Duration
}

func writeFrame(conn net.Conn, data []byte) error {
	n, err := conn.Write(data)
	if err == nil && n != len(data) {
		return io.ErrShortWrite
	}
	return err
}

func echoTCP(conn net.Conn, size int) error {
	defer conn.Close()
	buf := make([]byte, size)
	for {
		if _, err := io.ReadFull(conn, buf); err != nil {
			if err == io.EOF {
				return nil
			}
			return err
		}
		if err := writeFrame(conn, buf); err != nil {
			return err
		}
	}
}

func echoUDP(conn *net.UDPConn, size int) error {
	// One extra byte also detects oversized datagrams truncated by the kernel.
	buf := make([]byte, size+1)
	for {
		n, from, err := conn.ReadFromUDPAddrPort(buf)
		if err != nil {
			return err
		}
		if n != size {
			return fmt.Errorf("received %d bytes from %s, expected %d", n, from, size)
		}
		written, err := conn.WriteToUDPAddrPort(buf[:n], from)
		if err != nil {
			return err
		}
		if written != n {
			return io.ErrShortWrite
		}
	}
}

func echo(c config) error {
	if c.network == "udp" {
		addr, err := net.ResolveUDPAddr("udp", c.address)
		if err != nil {
			return err
		}
		conn, err := net.ListenUDP("udp", addr)
		if err != nil {
			return err
		}
		defer conn.Close()
		if err := conn.SetReadBuffer(1 << 20); err != nil {
			return err
		}
		fmt.Println("ready")
		return echoUDP(conn, c.size)
	}
	listener, err := net.Listen("tcp", c.address)
	if err != nil {
		return err
	}
	defer listener.Close()
	fmt.Println("ready")
	for {
		conn, err := listener.Accept()
		if err != nil {
			return err
		}
		go func() {
			if err := echoTCP(conn, c.size); err != nil {
				fmt.Fprintln(os.Stderr, err)
			}
		}()
	}
}

type lane struct {
	send, recv []byte
	seq        uint64
	within     int
	latency    []int64
	err        error
}

func newLane(id, size int) lane {
	l := lane{send: make([]byte, size), recv: make([]byte, size+1)}
	binary.BigEndian.PutUint64(l.send, uint64(id))
	for i := 16; i < size; i++ {
		l.send[i] = byte(i + id)
	}
	return l
}

// Use the same sequence across warmup and measurement to reject stale echoes.
func (l *lane) loop(conn net.Conn, udp bool, deadline time.Time, measure bool) error {
	for {
		binary.BigEndian.PutUint64(l.send[8:], l.seq+1)
		if err := conn.SetDeadline(time.Now().Add(timeout)); err != nil {
			return err
		}
		start := time.Now()
		if !start.Before(deadline) {
			return nil
		}
		l.seq++
		if err := writeFrame(conn, l.send); err != nil {
			return err
		}
		n := len(l.send)
		if udp {
			var err error
			n, err = conn.Read(l.recv)
			if err != nil {
				return err
			}
		} else if _, err := io.ReadFull(conn, l.recv[:n]); err != nil {
			return err
		}
		if !bytes.Equal(l.recv[:n], l.send) {
			return fmt.Errorf("invalid echo for sequence %d (%d bytes)", l.seq, n)
		}
		if measure {
			end := time.Now()
			if !end.After(deadline) {
				l.within++
			}
			l.latency = append(l.latency, end.Sub(start).Nanoseconds())
		}
	}
}

func barrier(in io.Reader, out io.Writer) error {
	if _, err := fmt.Fprintln(out, "ready"); err != nil {
		return err
	}
	done := make(chan error, 1)
	go func() {
		var buf [3]byte
		_, err := io.ReadFull(in, buf[:])
		if err == nil && string(buf[:]) != "go\n" {
			err = fmt.Errorf("expected go")
		}
		done <- err
	}()
	select {
	case err := <-done:
		return err
	case <-time.After(30 * time.Second):
		return fmt.Errorf("timeout waiting for go")
	}
}

func client(c config, in io.Reader, out io.Writer) error {
	lanes := make([]lane, c.lanes)
	ready := make(chan error, c.lanes)
	start := make(chan struct{})
	var deadline time.Time
	var wg sync.WaitGroup
	wg.Add(c.lanes)
	for i := range lanes {
		go func() {
			defer wg.Done()
			conn, err := net.DialTimeout(c.network, c.address, timeout)
			if err != nil {
				ready <- fmt.Errorf("dial lane %d: %w", i, err)
				return
			}
			defer conn.Close()
			lanes[i] = newLane(i, c.size)
			l := &lanes[i]
			if err := l.loop(conn, c.network == "udp", time.Now().Add(c.warmup), false); err != nil {
				ready <- fmt.Errorf("warmup lane %d: %w", i, err)
				return
			}
			l.latency = make([]int64, 0, (1<<20)/c.lanes)
			ready <- nil
			<-start
			if !deadline.IsZero() {
				l.err = l.loop(conn, c.network == "udp", deadline, true)
			}
		}()
	}
	var err error
	for range lanes {
		if e := <-ready; err == nil {
			err = e
		}
	}
	if err == nil {
		err = barrier(in, out)
	}
	if err == nil {
		deadline = time.Now().Add(c.duration)
	}
	close(start)
	wg.Wait()
	if err != nil {
		return err
	}
	return summarize(c, lanes, out)
}

func summarize(c config, lanes []lane, out io.Writer) error {
	var all []int64
	var first error
	within, failed := 0, 0
	for i, l := range lanes {
		within += l.within
		all = append(all, l.latency...)
		if l.err != nil {
			failed++
			if first == nil {
				first = fmt.Errorf("lane %d: %w", i, l.err)
			}
		}
	}
	slices.Sort(all)
	percentile := func(m int) int64 {
		if len(all) == 0 {
			return 0
		}
		return all[(len(all)*m-1)/1000]
	}
	err := json.NewEncoder(out).Encode(map[string]any{
		"network": c.network, "size": c.size, "lanes": c.lanes,
		"warmup_ms": c.warmup.Milliseconds(), "ms": c.duration.Milliseconds(),
		"within": within, "ok": len(all), "drain_ok": len(all) - within, "errors": failed,
		"p50_ns": percentile(500), "p99_ns": percentile(990), "p999_ns": percentile(999), "max_ns": percentile(1000),
	})
	if err != nil {
		return err
	}
	return first
}

func run() error {
	var c config
	role := flag.String("role", "client", "echo or client")
	flag.StringVar(&c.network, "network", "tcp", "tcp or udp")
	flag.StringVar(&c.address, "address", "", "IP:port")
	flag.IntVar(&c.size, "size", 64, "frame bytes including lane and sequence")
	flag.IntVar(&c.lanes, "lanes", 128, "persistent connections")
	flag.DurationVar(&c.warmup, "warmup", 400*time.Millisecond, "warmup per lane")
	flag.DurationVar(&c.duration, "duration", 2*time.Second, "measurement window")
	flag.Parse()
	if flag.NArg() != 0 || (c.network != "tcp" && c.network != "udp") || c.address == "" ||
		(c.size != 64 && c.size != 1200 && c.size != 16384) || c.lanes < 1 || c.lanes > 2048 ||
		c.warmup < 400*time.Millisecond || c.duration <= 0 ||
		c.duration%time.Millisecond != 0 || c.warmup%time.Millisecond != 0 {
		return fmt.Errorf("invalid workload settings")
	}
	switch *role {
	case "echo":
		return echo(c)
	case "client":
		return client(c, os.Stdin, os.Stdout)
	default:
		return fmt.Errorf("expected -role echo or client")
	}
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
