package main

import (
	"time"

	"github.com/quic-go/quic-go/logging"
)

// Times are measured at quic-go's packet callbacks, not at the socket.
// The Go clock used by its timers can be coarser than QPC on Windows.
type h3Repeat struct {
	Client           int                  `json:"client"`
	Stream           logging.StreamID     `json:"stream"`
	Offset           logging.ByteCount    `json:"offset"`
	Repeated         logging.ByteCount    `json:"repeated_bytes"`
	Packet           logging.PacketNumber `json:"packet"`
	Original         logging.PacketNumber `json:"original_packet"`
	Elapsed          int64                `json:"since_original_us"`
	GoElapsed        int64                `json:"go_since_original_us"`
	LastReceived     int64                `json:"since_rx_us"`
	LastAck          int64                `json:"since_ack_us"`
	LargestAck       logging.PacketNumber `json:"last_ack_largest"`
	OriginalAckAfter int64                `json:"original_ack_after_repeat_us"`
	SmoothedRTT      int64                `json:"srtt_us"`
	LatestRTT        int64                `json:"latest_rtt_us"`
	MaxAckDelay      int64                `json:"max_ack_delay_us"`
	BasePTO          int64                `json:"base_pto_us"`
	PTOCount         uint32               `json:"pto_count"`
	InFlight         logging.ByteCount    `json:"in_flight_bytes"`
}

type h3FirstSend struct {
	stream logging.StreamID
	end    logging.ByteCount
	packet logging.PacketNumber
	at     time.Duration
	goAt   time.Time
}

// Each established connection owns its state on the QUIC event loop.
// Keep only new byte ranges, never payloads. 128 ranges cover a normal
// 68 KiB upload. Beyond the bound, unknown timings stay at -1.
type h3Trace struct {
	sample              *h3Repeat
	finish              *h3Packets
	first               [128]h3FirstSend
	n                   int
	rx, ack, repeatedAt time.Duration
	largest             logging.PacketNumber
	ptoCount            uint32
}

func (t *h3Trace) watch(tracer *logging.ConnectionTracer) {
	t.largest = -1
	tracer.UpdatedMetrics = func(r *logging.RTTStats, _ logging.ByteCount, inFlight logging.ByteCount, _ int) {
		s := t.sample
		if s.Repeated == 0 {
			s.SmoothedRTT = r.SmoothedRTT().Microseconds()
			s.LatestRTT = r.LatestRTT().Microseconds()
			s.MaxAckDelay = r.MaxAckDelay().Microseconds()
			s.BasePTO = r.PTO(true).Microseconds()
			s.InFlight = inFlight
		}
	}
	tracer.ReceivedShortHeaderPacket = func(_ *logging.ShortHeader, _ logging.ByteCount, _ logging.ECN, frames []logging.Frame) {
		t.rx = preciseNow()
		for _, frame := range frames {
			if ack, ok := frame.(*logging.AckFrame); ok && len(ack.AckRanges) > 0 {
				t.ack, t.largest = t.rx, ack.LargestAcked()
				s := t.sample
				if s.Repeated != 0 && s.Original >= 0 && s.OriginalAckAfter < 0 && ack.AcksPacket(s.Original) {
					s.OriginalAckAfter = (t.rx - t.repeatedAt).Microseconds()
				}
			}
		}
	}
}

func (t *h3Trace) sent(p *h3Packets, pn logging.PacketNumber, f *logging.StreamFrame, repeated logging.ByteCount) {
	s := t.sample
	if s.Repeated != 0 {
		return
	}
	if p != t.finish || repeated == 0 {
		if f.Length > repeated && t.n < len(t.first) {
			t.first[t.n] = h3FirstSend{f.StreamID, f.Offset + f.Length, pn, preciseNow(), time.Now()}
			t.n++
		}
		return
	}
	t.repeatedAt = preciseNow()
	s.Stream, s.Offset, s.Repeated, s.Packet = f.StreamID, f.Offset, repeated, pn
	s.PTOCount, s.LargestAck = t.ptoCount, t.largest
	s.LastReceived, s.LastAck, s.OriginalAckAfter = -1, -1, -1
	if t.rx != 0 {
		s.LastReceived = (t.repeatedAt - t.rx).Microseconds()
	}
	if t.ack != 0 {
		s.LastAck = (t.repeatedAt - t.ack).Microseconds()
	}
	// A resegmented frame may overlap multiple packets. Report the packet
	// that first carried its first byte.
	s.Original, s.Elapsed, s.GoElapsed = -1, -1, -1
	for _, orig := range t.first[:t.n] {
		if orig.stream == f.StreamID && orig.end > f.Offset {
			s.Original = orig.packet
			s.Elapsed = (t.repeatedAt - orig.at).Microseconds()
			s.GoElapsed = time.Since(orig.goAt).Microseconds()
			break
		}
	}
}

func h3RepeatReport(repeats []h3Repeat) map[string]any {
	count := 0
	samples := make([]h3Repeat, 0, 32)
	for id, s := range repeats {
		if s.Repeated != 0 {
			count++
			if len(samples) < cap(samples) {
				s.Client = id
				samples = append(samples, s)
			}
		}
	}
	return map[string]any{"clients": count, "samples": samples}
}
