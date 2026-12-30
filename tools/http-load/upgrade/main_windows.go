// Loopback-only foreground binary upgrade stress test. Build and run on Windows.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"time"
)

type workload interface {
	start() error
	stop() map[string]any
}

type options struct {
	Mode                               string
	InitialBinary                      string        `json:",omitempty"`
	QuiesceInitialH3                   bool          `json:",omitempty"`
	H3ProbeSockets                     int           `json:",omitempty"`
	H3TraceRepeats                     bool          `json:",omitempty"`
	H3Ingress                          string        `json:",omitempty"`
	H3KeepPrimary                      bool          `json:",omitempty"`
	H3FinishWait                       time.Duration `json:",omitempty"`
	Clients, Steps, Workers, PPS, Size int
	Baseline                           bool
	Interval, Edge, DrainWait          time.Duration
	StopWait                           time.Duration
}

func (o options) validLoad() bool {
	if o.H3FinishWait < 0 || (o.H3FinishWait != 0 && o.Mode != "h3") {
		return false
	}
	if o.H3KeepPrimary && o.H3Ingress == "" {
		return false
	}
	if o.H3Ingress != "" && (o.Mode != "h3" || o.InitialBinary == "" || o.QuiesceInitialH3) {
		return false
	}
	if o.H3ProbeSockets < 0 || o.H3ProbeSockets > 2048 || ((o.H3ProbeSockets != 0 || o.H3TraceRepeats) && o.Mode != "h3") {
		return false
	}
	if o.InitialBinary == "" {
		return !o.QuiesceInitialH3
	}
	return !o.Baseline && (!o.QuiesceInitialH3 || o.Mode == "h3")
}

type generation struct {
	cmd  *exec.Cmd
	log  string
	done chan struct{}
	err  error
}

func (g *generation) wait(timeout time.Duration) error {
	select {
	case <-g.done:
		return g.err
	case <-time.After(timeout):
		return errors.New("timed out waiting for drain")
	}
}

type run struct {
	options
	dir, addr string
	binaries  [2]string
	initial   string
	masters   []*generation
	processes processSet
}

func (r *run) command(ctx context.Context, name string, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Dir = r.dir
	cmd.Env = append(os.Environ(), "MAIA_UDP_ADDR="+r.addr)
	cmd.SysProcAttr = &syscall.SysProcAttr{HideWindow: true}
	return cmd
}

func (r *run) cleanup() {
	for _, g := range r.masters {
		select {
		case <-g.done:
		default:
			// Only our own foreground masters. Each owns the workers' job.
			g.cmd.Process.Kill()
			<-g.done
		}
	}
	r.processes.close()
	os.RemoveAll(r.dir)
}

var spawned = regexp.MustCompile("master: spawned generation=1 slot=[0-9]+ pid=([0-9]+)")

func (r *run) launch() ([]int, error) {
	i := len(r.masters)
	args := []string{"run"}
	binary := r.initial
	if i != 0 {
		args = []string{"-s", "upgrade"}
		binary = r.binaries[i%2]
	}
	cmd := r.command(context.Background(), binary, args...)
	log := filepath.Join(r.dir, fmt.Sprintf("master%d.log", i))
	f, err := os.Create(log)
	if err != nil {
		return nil, err
	}
	cmd.Stderr = f
	cmd.Stdout = f
	err = cmd.Start()
	f.Close()
	if err != nil {
		return nil, err
	}
	g := &generation{cmd: cmd, log: log, done: make(chan struct{})}
	r.masters = append(r.masters, g)
	go func() { g.err = cmd.Wait(); close(g.done) }()
	ids := []int{cmd.Process.Pid}
	deadline := time.Now().Add(12 * time.Second)
	for {
		data, err := os.ReadFile(log)
		if err != nil {
			return nil, err
		}
		select {
		case <-g.done:
			return nil, fmt.Errorf("master %d exited early (%v): %.2048s", i, g.err, data)
		default:
		}
		if strings.Contains(string(data), "master: active generation=1") {
			pid, err := os.ReadFile(filepath.Join(r.dir, "aeg-maia.pid"))
			if err != nil || strings.TrimSpace(string(pid)) != strconv.Itoa(ids[0]) {
				return nil, fmt.Errorf("master %d PID mismatch %q: %v", i, pid, err)
			}
			for _, match := range spawned.FindAllSubmatch(data, -1) {
				pid, _ := strconv.Atoi(string(match[1]))
				ids = append(ids, pid)
			}
			if len(ids) != r.Workers+1 {
				return nil, fmt.Errorf("unexpected worker count: %.1024s", data)
			}
			for _, pid := range ids {
				if err := r.processes.add(pid); err != nil {
					return nil, err
				}
			}
			return ids, nil
		}
		if time.Now().After(deadline) {
			return nil, fmt.Errorf("master %d start timed out: %.2048s", i, data)
		}
		time.Sleep(3 * time.Millisecond)
	}
}

func (r *run) stop() error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cmd := r.command(ctx, r.binaries[0], "-s", "stop")
	if data, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("stop: %w: %s", err, data)
	}
	for _, g := range r.masters {
		if err := g.wait(r.StopWait); err != nil {
			return err
		}
		data, err := os.ReadFile(g.log)
		if err != nil {
			return err
		}
		if len(spawned.FindAll(data, -1)) != r.Workers || strings.Contains(string(data), "[ERROR]") {
			return fmt.Errorf("worker restart or server error: %.2048s", data)
		}
	}
	return nil
}

func (r *run) checkStopped(result map[string]any, key string) error {
	end, err := r.processes.sample()
	if err != nil {
		return err
	}
	result[key] = end
	if end.Processes != 0 {
		return fmt.Errorf("after stop: %+v", end)
	}
	for i, handle := range r.processes {
		var code uint32
		if err := syscall.GetExitCodeProcess(handle, &code); err != nil {
			return err
		}
		if code != 0 {
			return fmt.Errorf("generation %d process %d exited with code %d", i/(r.Workers+1), i%(r.Workers+1), code)
		}
	}
	return nil
}

func endpoint(tcp bool) (string, error) {
	if tcp {
		l, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			return "", err
		}
		defer l.Close()
		return l.Addr().String(), nil
	}
	l, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	defer l.Close()
	return l.LocalAddr().String(), nil
}

// Older default assemblies also bind TCP 8080 unless Echo is explicitly
// disabled. HTTP-only assemblies reject the Echo table. Check each binary
// before measurement so both generations transfer only the requested UDP socket.
func (r *run) writeConfig(binary, config string) error {
	path := filepath.Join(r.dir, "maia.toml")
	if r.Mode == "h3" {
		if err := os.WriteFile(path, []byte(config+"\n[modules.echo]\nlisten=[]\n"), 0600); err != nil {
			return err
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		out, err := r.command(ctx, binary, "check").CombinedOutput()
		if err == nil {
			return nil
		}
		if !strings.Contains(string(out), `unknown module "echo"`) {
			return fmt.Errorf("check %s: %w: %.2048s", binary, err, out)
		}
	}
	return os.WriteFile(path, []byte(config), 0600)
}

func (r *run) measure(binary string, result map[string]any) error {
	dir, err := os.MkdirTemp("", "maia-upgrade-")
	if err != nil {
		return err
	}
	r.dir = dir
	defer r.cleanup()
	exe, err := os.ReadFile(binary)
	if err != nil {
		return err
	}
	for i := range r.binaries {
		r.binaries[i] = filepath.Join(dir, fmt.Sprintf("maia-%d.exe", i))
		if err := os.WriteFile(r.binaries[i], exe, 0700); err != nil {
			return err
		}
	}
	r.initial = r.binaries[0]
	if r.InitialBinary != "" {
		initial, err := os.ReadFile(r.InitialBinary)
		if err != nil {
			return err
		}
		r.initial = filepath.Join(dir, "maia-initial.exe")
		if err := os.WriteFile(r.initial, initial, 0700); err != nil {
			return err
		}
	}
	r.addr, err = endpoint(r.Mode == "tcp")
	if err != nil {
		return err
	}
	var w workload
	var m metrics
	var gate *h3ProbeGate
	config := fmt.Sprintf("[process]\nworkers=%d\nstartup_timeout_ms=10000\ndrain_timeout_ms=0\n", r.Workers)
	switch r.Mode {
	case "tcp":
		config += fmt.Sprintf("[modules.echo]\nlisten=[%q]\nmax_connections=65536\n", r.addr)
		w = newTCP(r.addr, r.Clients, &m)
	case "udp":
		w, err = newUDP(r.addr, r.Clients, r.PPS, r.Size, &m)
	case "h3":
		var extra string
		if r.QuiesceInitialH3 {
			gate = new(h3ProbeGate)
		}
		w, extra, err = newH3(dir, r.addr, r.Clients, &m, gate, r.H3ProbeSockets, r.H3TraceRepeats)
		config += "\n" + extra
	default:
		return errors.New("expected -mode tcp, udp or h3")
	}
	if err != nil {
		return err
	}
	if r.H3FinishWait != 0 {
		w.(*h3Run).finishWait = r.H3FinishWait
	}
	m.rotate()
	stopped := false
	var ingress *h3Ingress
	if r.H3Ingress != "" {
		ingress = &h3Ingress{}
		defer ingress.cleanup()
	}
	defer func() {
		if !stopped {
			result["traffic"] = w.stop()
		}
	}()
	if err = r.writeConfig(r.initial, config); err != nil {
		return err
	}
	ids, err := r.launch()
	if err != nil {
		return err
	}
	result["initial_pids"] = ids
	if r.Mode == "h3" && r.InitialBinary != "" {
		if err = r.writeConfig(r.binaries[0], config); err != nil {
			return err
		}
	}
	if ingress != nil {
		if err = ingress.start(r, w.(*h3Run), config, result); err != nil {
			return fmt.Errorf("start ingress: %w", err)
		}
	}
	if result["idle"], err = r.processes.sample(); err != nil {
		return err
	}
	m.rotate()
	if err = w.start(); err != nil {
		return err
	}
	result["startup"] = m.rotate()
	time.Sleep(r.Edge)
	result["before"] = m.rotate()
	if result["warm"], err = r.processes.sample(); err != nil {
		return err
	}
	steps := make([]map[string]any, 0, r.Steps)
	start := time.Now()
	for i := 0; i < r.Steps; i++ {
		step := map[string]any{}
		if !r.Baseline {
			if i == 0 && ingress != nil {
				if err = ingress.before(step); err != nil {
					return err
				}
			}
			// Include the wait in the observation window but keep timing
			// activation from launch. Unblock probes even on a failed launch.
			var resume func() time.Duration
			if i == 0 && gate != nil {
				resume = gate.pause()
			}
			h3, direct := w.(*h3Run)
			firstDirect := i == 0 && direct && gate == nil && ingress == nil
			var before probeCounts
			if firstDirect {
				before = h3.completedProbes()
			}
			t := time.Now()
			ids, err = r.launch()
			activation := time.Since(t)
			if firstDirect {
				h3.completedProbes().recordSince(before, step)
			}
			if resume != nil {
				result["initial_h3_pause_ms"] = resume().Milliseconds()
			}
			if err != nil {
				return fmt.Errorf("step %d: %w", i+1, err)
			}
			if i == 0 && ingress != nil {
				if err = ingress.after(step); err != nil {
					return err
				}
			}
			step["activation_ms"] = activation.Milliseconds()
			step["pids"] = ids
			if step["overlap"], err = r.processes.sample(); err != nil {
				return err
			}
		}
		next := start.Add(time.Duration(i+1) * r.Interval)
		time.Sleep(time.Until(next))
		if step["total"], err = r.processes.sample(); err != nil {
			return err
		}
		if step["current"], err = r.processes[len(r.processes)-1-r.Workers:].sample(); err != nil {
			return err
		}
		steps = append(steps, step)
		result["steps"] = steps
	}
	result["during"] = m.rotate()
	time.Sleep(r.Edge)
	result["after"] = m.rotate()
	traffic := w.stop()
	result["traffic"] = traffic
	stopped = true
	result["finish"] = m.rotate()
	released := time.Now()
	for i, old := range r.masters[:len(r.masters)-1] {
		if err = old.wait(r.DrainWait); err != nil {
			result["drain_ms"] = time.Since(released).Milliseconds()
			return fmt.Errorf("generation %d: %w", i, err)
		}
	}
	result["drain_ms"] = time.Since(released).Milliseconds()
	if ingress != nil {
		if err = ingress.stop(result); err != nil {
			return err
		}
	}
	// Allow the normal idle reclamation tick to run on the final generation.
	time.Sleep(1500 * time.Millisecond)
	drained, err := r.processes.sample()
	if err != nil {
		return err
	}
	result["drained"] = drained
	if drained.Processes != 1+r.Workers {
		return fmt.Errorf("after drain: %+v", drained)
	}
	stopStart := time.Now()
	err = r.stop()
	result["stop_ms"] = time.Since(stopStart).Milliseconds()
	if err != nil {
		return err
	}
	if err = r.checkStopped(result, "stopped"); err != nil {
		return err
	}
	if m.failures > 0 {
		return fmt.Errorf("%d failed workload operations", m.failures)
	}
	if ingress != nil {
		stats := result["ingress"].(ingressStats)
		if stats.Drops != 0 || stats.PrimaryInitials <= ingress.restored {
			return fmt.Errorf("ingress reported drops or no new connections after switching back: %+v", stats)
		}
	}
	if r.Mode == "udp" && (traffic["lost"] != int64(0) || traffic["duplicate"] != int64(0)) {
		return fmt.Errorf("lost %v, duplicate %v UDP replies", traffic["lost"], traffic["duplicate"])
	}
	return nil
}

func main() {
	var r run
	binary := flag.String("bin", "", "assembled server or UDP probe")
	flag.StringVar(&r.InitialBinary, "initial-bin", "", "optional previous build for generation zero only")
	flag.BoolVar(&r.QuiesceInitialH3, "quiesce-initial-h3", false, "simulate an ingress holding fresh HTTP/3 connections during the first upgrade (requires -initial-bin and -mode h3)")
	flag.IntVar(&r.H3ProbeSockets, "h3-probe-sockets", 0, "rotate fresh HTTP/3 handshakes over this many UDP sockets (0 opens one per handshake, or uses 64 with -h3-ingress)")
	flag.BoolVar(&r.H3TraceRepeats, "h3-trace-repeats", false, "trace the first repeated request frame during HTTP/3 upload completion for up to 32 clients")
	flag.StringVar(&r.H3Ingress, "h3-ingress", "", "path to quic-ingress for continuous HTTP/3 probes across the first upgrade from -initial-bin")
	flag.BoolVar(&r.H3KeepPrimary, "h3-keep-primary", false, "control for -h3-ingress: keep new connections on the old backend during the first upgrade")
	flag.DurationVar(&r.H3FinishWait, "h3-finish-wait", 0, "time to allow outstanding HTTP/3 requests after releasing uploads (0 uses 20s)")
	flag.StringVar(&r.Mode, "mode", "tcp", "tcp / udp / h3")
	flag.IntVar(&r.Clients, "clients", 128, "concurrent clients")
	flag.IntVar(&r.Workers, "workers", 2, "workers per master")
	flag.IntVar(&r.Steps, "steps", 12, "number of handoffs or matched baseline intervals")
	flag.BoolVar(&r.Baseline, "baseline", false, "run with no upgrades")
	flag.DurationVar(&r.Interval, "interval", 500*time.Millisecond, "target time between upgrade starts")
	flag.DurationVar(&r.Edge, "edge", time.Second, "warm and tail measurement period")
	flag.DurationVar(&r.DrainWait, "drain-wait", 15*time.Second, "time to observe each old master after closing the load")
	flag.DurationVar(&r.StopWait, "stop-wait", 10*time.Second, "time to observe the final master after requesting graceful stop")
	flag.IntVar(&r.PPS, "pps", 25000, "aggregate UDP datagrams per second")
	flag.IntVar(&r.Size, "size", 512, "UDP datagram size in bytes")
	flag.Parse()
	if r.H3Ingress != "" && r.H3ProbeSockets == 0 {
		// The ingress retains a path per source port and backend. Keep
		// the source set bounded while opening a new QUIC session each time.
		r.H3ProbeSockets = 64
	}
	if *binary == "" || !r.validLoad() || r.Clients < 1 || r.Steps < 1 || r.Workers < 1 ||
		r.Interval <= 0 || r.Edge <= 0 || r.DrainWait <= 0 || r.StopWait <= 0 {
		flag.Usage()
		os.Exit(2)
	}
	result := map[string]any{"options": r.options}
	err := r.measure(*binary, result)
	if err != nil {
		result["error"] = err.Error()
	}
	if e := json.NewEncoder(os.Stdout).Encode(result); e != nil {
		panic(e)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
