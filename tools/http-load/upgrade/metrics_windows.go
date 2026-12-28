package main

import (
	"fmt"
	"math/bits"
	"sync"
	"syscall"
	"time"
	"unsafe"
)

// Use fixed-size histograms. Retaining every latency sample makes the load
// generator compete with the server for memory on long runs.
type histogram struct {
	count, failed, maxUS int64
	bins                 [32 * 32]int64
}

func (h *histogram) add(d time.Duration, err error) {
	if err != nil {
		h.failed++
		return
	}
	us := max(1, d.Microseconds())
	h.count++
	h.maxUS = max(h.maxUS, us)
	shift := max(0, bits.Len64(uint64(us))-6)
	index := shift*32 + int(us>>shift)
	h.bins[min(index, len(h.bins)-1)]++
}

func (h *histogram) quantile(p int64) int64 {
	if h.count == 0 {
		return 0
	}
	left := (h.count*p + 99) / 100
	for i, n := range h.bins {
		left -= n
		if left <= 0 {
			shift := max(0, i/32-1)
			return min(h.maxUS, (int64(i-shift*32+1)<<shift)-1)
		}
	}
	return h.maxUS
}

type metrics struct {
	mu       sync.Mutex
	start    time.Time
	values   map[string]*histogram
	failures int64
}

func (m *metrics) record(kind string, elapsed time.Duration, err error) {
	m.mu.Lock()
	h := m.values[kind]
	if h == nil {
		h = new(histogram)
		m.values[kind] = h
	}
	h.add(elapsed, err)
	if err != nil {
		m.failures++
	}
	m.mu.Unlock()
}

// Charge completions to the phase in which the reply arrived. Keep startup
// and teardown separate from the fixed-duration observation windows.
func (m *metrics) rotate() map[string]any {
	m.mu.Lock()
	now := time.Now()
	elapsed, values := max(time.Nanosecond, now.Sub(m.start)), m.values
	m.values, m.start = make(map[string]*histogram), now
	m.mu.Unlock()
	phase := map[string]any{"seconds": elapsed.Seconds()}
	for name, h := range values {
		phase[name] = map[string]any{
			"ok": h.count, "errors": h.failed, "per_s": float64(h.count) / elapsed.Seconds(),
			"p50_us": h.quantile(50), "p99_us": h.quantile(99), "max_us": h.maxUS,
		}
	}
	return phase
}

var (
	kernel      = syscall.NewLazyDLL("kernel32.dll")
	counter     = kernel.NewProc("QueryPerformanceCounter")
	frequency   = clockValue(kernel.NewProc("QueryPerformanceFrequency"))
	readMemory  = kernel.NewProc("K32GetProcessMemoryInfo")
	readHandles = kernel.NewProc("GetProcessHandleCount")
)

func clockValue(proc *syscall.LazyProc) int64 {
	var v int64
	if ok, _, err := proc.Call(uintptr(unsafe.Pointer(&v))); ok == 0 {
		panic(err)
	}
	return v
}

// Go's monotonic clock on Windows can quantize a full loopback round trip
// into a zero duration. QPC has sub-microsecond precision on our test host.
func preciseNow() time.Duration {
	ticks := clockValue(counter)
	return time.Duration(ticks/frequency)*time.Second + time.Duration(ticks%frequency*1e9/frequency)
}

// Keep the kernel process object pinned for the duration of the run, so a
// recycled PID cannot mask a leak or be attributed to another generation.
type processSet []syscall.Handle

func (set *processSet) add(pid int) error {
	const queryReadSync = 0x0400 | 0x0010 | 0x00100000
	h, err := syscall.OpenProcess(queryReadSync, false, uint32(pid))
	if err != nil {
		return fmt.Errorf("open pid %d: %w", pid, err)
	}
	*set = append(*set, h)
	return nil
}

func (set processSet) close() {
	for _, h := range set {
		syscall.CloseHandle(h)
	}
}

type usage struct {
	Processes           int
	PrivateKiB, Handles uint64
}

func (set processSet) sample() (usage, error) {
	var sum usage
	for _, h := range set {
		state, err := syscall.WaitForSingleObject(h, 0)
		if err != nil {
			return sum, err
		}
		if state == syscall.WAIT_OBJECT_0 {
			continue
		}
		// PROCESS_MEMORY_COUNTERS_EX, including PrivateUsage, in native words.
		var mem struct {
			size, faults uint32
			counters     [8]uintptr
			private      uintptr
		}
		mem.size = uint32(unsafe.Sizeof(mem))
		var handles uint32
		ok, _, memoryErr := readMemory.Call(uintptr(h), uintptr(unsafe.Pointer(&mem)), uintptr(mem.size))
		got, _, handleErr := readHandles.Call(uintptr(h), uintptr(unsafe.Pointer(&handles)))
		if state, _ := syscall.WaitForSingleObject(h, 0); state == syscall.WAIT_OBJECT_0 {
			continue
		}
		if ok == 0 {
			return sum, memoryErr
		}
		if got == 0 {
			return sum, handleErr
		}
		sum.Processes++
		sum.PrivateKiB += uint64(mem.private) / 1024
		sum.Handles += uint64(handles)
	}
	return sum, nil
}
