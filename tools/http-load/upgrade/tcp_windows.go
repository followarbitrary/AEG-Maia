package main

import (
	"bufio"
	"bytes"
	"fmt"
	"net"
	"strconv"
	"sync"
	"time"
)

const (
	tcpTimeout  = 5 * time.Second
	probePeriod = 10 * time.Millisecond
)

type tcpLoad struct {
	addr    string
	clients int
	m       *metrics
	done    chan struct{}
	once    sync.Once
	wg      sync.WaitGroup
	began   time.Time

	mu           sync.Mutex
	initial      map[int]int
	fresh        map[int]*tcpAccepts
	survived     int
	minResponses int
	failures     []string
}

type tcpAccepts struct {
	Count   int   `json:"count"`
	FirstMS int64 `json:"first_ms"`
	LastMS  int64 `json:"last_ms"`
}

func newTCP(addr string, clients int, m *metrics) workload {
	return &tcpLoad{
		addr: addr, clients: clients, m: m, done: make(chan struct{}),
		initial: make(map[int]int), fresh: make(map[int]*tcpAccepts),
	}
}

func (t *tcpLoad) start() error {
	if t.clients < 1 {
		return fmt.Errorf("TCP requires at least one persistent client")
	}
	t.began = time.Now()
	// Complete the first round on every socket before putting the original
	// workers under sustained load. A failed startup owns no live sockets.
	streams := make([]echoStream, t.clients)
	errs := make([]error, t.clients)
	for i := range streams {
		t.wg.Add(1)
		go func() {
			defer t.wg.Done()
			errs[i] = t.exchange(&streams[i], "tcp", i+1, 0)
		}()
	}
	t.wg.Wait()
	for _, err := range errs {
		if err != nil {
			for i := range streams {
				streams[i].close()
			}
			return err
		}
	}
	for i := range streams {
		t.initial[streams[i].pid]++
		t.wg.Add(1)
		go t.hold(i+1, &streams[i])
	}
	t.wg.Add(1)
	go t.churn()
	return nil
}

func (t *tcpLoad) stop() map[string]any {
	t.once.Do(func() { close(t.done) })
	t.wg.Wait()
	return map[string]any{
		"clients": t.clients, "survived": t.survived,
		"min_responses_per_survivor": t.minResponses,
		"initial_clients_by_worker":  t.initial,
		"connect_by_worker":          t.fresh,
		"failure_samples":            t.failures,
	}
}

// One socket per client, with exactly one outstanding request. A failure
// retires this client permanently, even if a new worker is already accepting.
func (t *tcpLoad) hold(id int, s *echoStream) {
	defer t.wg.Done()
	defer s.close()
	for seq := 1; ; seq++ {
		if err := t.exchange(s, "tcp", id, seq); err != nil {
			return
		}
		select {
		case <-t.done:
			t.mu.Lock()
			if t.survived == 0 || seq+1 < t.minResponses {
				t.minResponses = seq + 1
			}
			t.survived++
			t.mu.Unlock()
			return
		default:
		}
	}
}

// Issue probes on a clock independent of accept latency. Catch up on timer
// ticks missed under load. Client zero is reserved for single-use sockets.
func (t *tcpLoad) churn() {
	defer t.wg.Done()
	start := time.Now()
	ticker := time.NewTicker(probePeriod)
	defer ticker.Stop()
	seq := 0
	for {
		select {
		case <-t.done:
			return
		case <-ticker.C:
			due := int(time.Since(start) / probePeriod)
			for seq < due {
				seq++
				t.wg.Add(1)
				go t.probe(seq)
			}
		}
	}
}

func (t *tcpLoad) probe(seq int) {
	defer t.wg.Done()
	var s echoStream
	defer s.close()
	if err := t.exchange(&s, "connect", 0, seq); err != nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	ms := time.Since(t.began).Milliseconds()
	if t.fresh[s.pid] == nil {
		t.fresh[s.pid] = &tcpAccepts{FirstMS: ms}
	}
	t.fresh[s.pid].Count++
	t.fresh[s.pid].LastMS = ms
}

func (t *tcpLoad) exchange(s *echoStream, kind string, id, seq int) error {
	start := preciseNow()
	err := s.echo(t.addr, id, seq, time.Now().Add(tcpTimeout))
	t.m.record(kind, preciseNow()-start, err)
	if err != nil {
		err = fmt.Errorf("%s client %d request %d worker %d: %w", kind, id, seq, s.pid, err)
		t.mu.Lock()
		if len(t.failures) < 10 {
			t.failures = append(t.failures, err.Error())
		}
		t.mu.Unlock()
	}
	return err
}

type echoStream struct {
	conn net.Conn
	r    *bufio.Reader
	msg  []byte
	pid  int
}

func (s *echoStream) close() {
	if s.conn != nil {
		s.conn.Close()
	}
}

func (s *echoStream) echo(addr string, id, seq int, deadline time.Time) error {
	if s.conn == nil {
		dialer := net.Dialer{Deadline: deadline}
		c, err := dialer.Dial("tcp", addr)
		if err != nil {
			return err
		}
		s.conn = c
		s.r = bufio.NewReaderSize(c, 512)
	}
	if err := s.conn.SetDeadline(deadline); err != nil {
		return err
	}
	s.msg = strconv.AppendInt(s.msg[:0], int64(id), 10)
	s.msg = strconv.AppendInt(append(s.msg, '/'), int64(seq), 10)
	s.msg = append(s.msg, '\n')
	if _, err := s.conn.Write(s.msg); err != nil {
		return err
	}
	line, err := s.r.ReadSlice('\n')
	if err != nil {
		return err
	}
	header, reply, ok := bytes.Cut(line, []byte(" request="))
	if !ok || !bytes.Equal(reply, s.msg) {
		return fmt.Errorf("unexpected echo %q", line)
	}
	_, rest, _ := bytes.Cut(header, []byte(" pid="))
	field, _, _ := bytes.Cut(rest, []byte(" "))
	pid, err := strconv.Atoi(string(field))
	if err != nil || pid <= 0 {
		return fmt.Errorf("invalid worker PID in %q", header)
	}
	if s.pid != 0 && s.pid != pid {
		return fmt.Errorf("worker changed from %d to %d", s.pid, pid)
	}
	s.pid = pid
	return nil
}
