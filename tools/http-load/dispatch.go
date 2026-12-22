package main

import (
	"sync/atomic"
	"time"
)

func validDispatch(mode, proto string, rate int64, upload, pipeline int) bool {
	return mode == "fixed" || (mode == "shared" && proto == "h1" && rate > 0 && upload == 0 && pipeline == 1)
}

// A shared plan owns sequence numbers, never connections. Each lane keeps its
// original socket and issues at most one request at a time.
type sharedPlan struct {
	next            atomic.Int64
	rate, scheduled int64
}

type claim struct {
	seq      int64
	poolWait time.Duration
}

func (p *sharedPlan) run(r *result, begin, deadline time.Time, request get) {
	for {
		seq := p.next.Add(1) - 1
		if seq >= p.scheduled {
			return
		}
		claimed := time.Now()
		target := begin.Add(arrivalOffset(seq, p.rate))
		if wait := time.Until(target); wait > 0 {
			time.Sleep(wait)
		}
		start := time.Now()
		err := request()
		r.record(target, start, time.Now(), deadline, err)
		if err != nil {
			// Consume the failed slot. Other lanes can claim later slots
			// through drain, but cannot retry this request.
			return
		}
		// A slot claimed before its due time incurs no pool wait. The rest
		// of the start lag includes timer overshoot and client scheduling.
		r.claims = append(r.claims, claim{seq: seq, poolWait: max(0, claimed.Sub(target))})
	}
}

func (r *result) sequence(lane, lanes, i int) int64 {
	if r.claims != nil {
		return r.claims[i].seq
	}
	return int64(i)*int64(lanes) + int64(lane)
}
