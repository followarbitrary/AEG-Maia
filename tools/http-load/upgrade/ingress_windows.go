package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"
)

// Both backends serve the same certificate, routes and origin. Every client
// uses the same ingress address throughout, including the established uploads.
type h3Ingress struct {
	alternate run
	h         *h3Run
	cmd       *exec.Cmd
	cancel    context.CancelFunc
	control   io.WriteCloser
	output    *json.Decoder
	completed int
	started   uint64
	restored  uint64
}

type probeProgress [4]atomic.Uint64

// Capture each serial probe loop separately. Its first completion may
// have started before cutover. Its second must be a fresh connection.
func (p *probeProgress) nextRound(n int) func() bool {
	var goals [4]uint64
	for i := range n {
		goals[i] = p[i].Load() + 2
	}
	return func() bool {
		for i := range n {
			if p[i].Load() < goals[i] {
				return false
			}
		}
		return true
	}
}

type ingressStats struct {
	Listen            string `json:"listen"`
	Active            string `json:"active"`
	PrimaryInitials   uint64 `json:"primary_initials"`
	AlternateInitials uint64 `json:"alternate_initials"`
	PrimaryReplies    uint64 `json:"primary_replies"`
	AlternateReplies  uint64 `json:"alternate_replies"`
	Drops             uint64 `json:"drops"`
	Paths             int    `json:"paths"`
	CIDs              int    `json:"cids"`
	ReservedCIDs      int    `json:"reserved_cids"`
}

func (g *h3Ingress) exchange(command string) (ingressStats, error) {
	timeout := time.AfterFunc(5*time.Second, g.cancel)
	defer timeout.Stop()
	var stats ingressStats
	if command != "" {
		if _, err := fmt.Fprintln(g.control, command); err != nil {
			return stats, err
		}
	}
	if err := g.output.Decode(&stats); err != nil {
		return stats, fmt.Errorf("ingress %q: %w", command, err)
	}
	return stats, nil
}

func (g *h3Ingress) start(primary *run, h *h3Run, config string, result map[string]any) error {
	g.h = h
	h.progress = new(probeProgress)
	addr, err := endpoint(false)
	if err != nil {
		return err
	}
	alt := &g.alternate
	alt.options = primary.options
	alt.addr, alt.dir = addr, filepath.Join(primary.dir, "alternate")
	alt.binaries, alt.initial = primary.binaries, primary.binaries[0]
	if err = os.Mkdir(alt.dir, 0700); err != nil {
		return err
	}
	for _, file := range []string{"leaf.pem", "leaf.key"} {
		data, err := os.ReadFile(filepath.Join(primary.dir, file))
		if err != nil {
			return err
		}
		if err = os.WriteFile(filepath.Join(alt.dir, file), data, 0600); err != nil {
			return err
		}
	}
	config = strings.Replace(config, primary.addr, addr, 1)
	if err = os.WriteFile(filepath.Join(alt.dir, "maia.toml"), []byte(config), 0600); err != nil {
		return err
	}
	if result["alternate_pids"], err = alt.launch(); err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(context.Background())
	g.cancel = cancel
	g.cmd = exec.CommandContext(ctx, primary.H3Ingress, "-listen", "127.0.0.1:0",
		"-primary", primary.addr, "-alternate", addr, "-idle", "180s",
		"-max-paths", strconv.Itoa(max(4096, h.clients+2*h.probeSockets)))
	g.cmd.SysProcAttr = &syscall.SysProcAttr{HideWindow: true}
	g.cmd.Stderr = os.Stderr
	if g.control, err = g.cmd.StdinPipe(); err != nil {
		return err
	}
	out, err := g.cmd.StdoutPipe()
	if err != nil {
		return err
	}
	g.output = json.NewDecoder(out)
	if err = g.cmd.Start(); err != nil {
		return err
	}
	ready, err := g.exchange("")
	if err != nil {
		return err
	}
	remote, err := net.ResolveUDPAddr("udp4", ready.Listen)
	if err != nil || !remote.IP.IsLoopback() || remote.Port == 0 || ready.Active != "primary" {
		return fmt.Errorf("unexpected ingress startup: %+v", ready)
	}
	h.addr, h.remote = remote.String(), remote
	result["ingress_pid"] = g.cmd.Process.Pid
	return nil
}

func (g *h3Ingress) successes() int {
	g.h.mu.Lock()
	defer g.h.mu.Unlock()
	return g.h.ok["h3_health"]
}

func (g *h3Ingress) before(step map[string]any) error {
	target := "alternate"
	if g.alternate.H3KeepPrimary {
		target = "primary"
	}
	switched, err := g.exchange(target)
	if err != nil {
		return err
	}
	if switched.Active != target {
		return fmt.Errorf("ingress failed to select %s", target)
	}
	// Wait for old probes to finish while every probe loop continues to
	// establish new connections. Never hold a lock across the handoff.
	start := g.successes()
	at := preciseNow()
	done := g.h.progress.nextRound(min(len(g.h.progress), g.h.clients))
	for !done() {
		if preciseNow()-at >= 5*time.Second {
			return fmt.Errorf("initial HTTP/3 probes did not complete")
		}
		time.Sleep(time.Millisecond)
	}
	ready, err := g.exchange("stats")
	if err != nil {
		return err
	}
	g.started = ready.AlternateInitials
	g.completed = g.successes()
	step["pre_upgrade_health_ok"] = g.completed - start
	step["pre_upgrade_us"] = (preciseNow() - at).Microseconds()
	if !g.alternate.H3KeepPrimary && (g.completed == start || g.started == 0 || ready.AlternateReplies == 0) {
		return fmt.Errorf("alternate backend did not receive probes before activation: %+v", ready)
	}
	return nil
}

func (g *h3Ingress) after(step map[string]any) error {
	completed := g.successes() - g.completed
	step["activation_health_ok"] = completed
	stats, err := g.exchange("primary")
	if err != nil {
		return err
	}
	step["ingress"] = stats
	g.restored = stats.PrimaryInitials
	step["activation_alternate_initials"] = stats.AlternateInitials - g.started
	if stats.Active != "primary" || stats.PrimaryInitials == 0 || stats.PrimaryReplies == 0 {
		return fmt.Errorf("invalid primary ingress counters: %+v", stats)
	}
	if !g.alternate.H3KeepPrimary && (stats.AlternateInitials <= g.started || completed <= min(4, g.h.clients)) {
		return fmt.Errorf("no verified traffic during first activation: %+v, completions=%d", stats, completed)
	}
	return nil
}

func (g *h3Ingress) stop(result map[string]any) error {
	stats, err := g.exchange("stop")
	if err != nil {
		return err
	}
	result["ingress"] = stats
	g.control.Close()
	timeout := time.AfterFunc(5*time.Second, g.cancel)
	defer timeout.Stop()
	err = g.cmd.Wait()
	g.cmd = nil
	if err != nil {
		return err
	}
	if err = g.alternate.stop(); err != nil {
		return err
	}
	if err = g.alternate.checkStopped(result, "alternate_stopped"); err != nil {
		return fmt.Errorf("alternate: %w", err)
	}
	return nil
}

func (g *h3Ingress) cleanup() {
	if g.cancel != nil {
		g.cancel()
	}
	if g.cmd != nil && g.cmd.Process != nil {
		g.cmd.Wait()
	}
	if g.alternate.dir != "" {
		g.alternate.cleanup()
	}
}
