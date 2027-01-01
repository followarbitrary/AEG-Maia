//go:build ignore

// Loopback probe for the ACME and static TLS assemblies. See bench.py.
package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"sort"
	"sync"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
)

const secure = "127.0.0.1:18443"

func probe(mode string, cfg *tls.Config) (func() error, func()) {
	if mode == "tls" {
		cfg.NextProtos = []string{"http/1.1"}
		return func() error {
			c, err := tls.DialWithDialer(&net.Dialer{Timeout: 2 * time.Second}, "tcp", secure, cfg)
			if err != nil {
				return err
			}
			defer c.Close()
			if c.ConnectionState().DidResume {
				return fmt.Errorf("resumed TLS session")
			}
			return nil
		}, func() {}
	}
	if mode == "quic" {
		cfg.NextProtos = []string{"h3"}
		return func() error {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			c, err := quic.DialAddr(ctx, secure, cfg, nil)
			if err != nil {
				return err
			}
			defer c.CloseWithError(0, "")
			if c.ConnectionState().TLS.DidResume {
				return fmt.Errorf("resumed QUIC session")
			}
			return nil
		}, func() {}
	}
	client := &http.Client{Timeout: 2 * time.Second}
	url, major := "https://"+secure+"/", 2
	var closeTransport func()
	if mode == "h3" {
		t := &http3.Transport{TLSClientConfig: cfg}
		client.Transport = t
		closeTransport = func() { t.Close() }
		major = 3
	} else {
		if mode == "h1" {
			url, major = "http://127.0.0.1:18080/", 1
		}
		t := &http.Transport{ForceAttemptHTTP2: true, TLSClientConfig: cfg, MaxIdleConnsPerHost: 16}
		client.Transport = t
		closeTransport = t.CloseIdleConnections
	}
	return func() error {
		req, err := http.NewRequest("GET", url, nil)
		if err != nil {
			return err
		}
		req.Host = "bench.test"
		res, err := client.Do(req)
		if err != nil {
			return err
		}
		defer res.Body.Close()
		data, err := io.ReadAll(res.Body)
		if err != nil || res.StatusCode != 200 || res.ProtoMajor != major || string(data) != "ok" {
			return fmt.Errorf("%s %s %q (%v)", res.Proto, res.Status, data, err)
		}
		return nil
	}, closeTransport
}

func main() {
	pem, err := os.ReadFile("cert.pem")
	pool := x509.NewCertPool()
	if err != nil || !pool.AppendCertsFromPEM(pem) {
		panic("missing test certificate")
	}
	duration, err := time.ParseDuration(os.Args[1])
	if err != nil {
		panic(err)
	}
	modes := []string{"h1", "h2", "h3", "tls", "quic"}
	serial := os.Getenv("MAIA_BENCH_SERIAL_QUIC") == "1"
	if serial {
		modes = []string{"quic"}
	}
	for _, mode := range modes {
		cfg := &tls.Config{ServerName: "bench.test", RootCAs: pool, MinVersion: tls.VersionTLS13}
		request, closeTransport := probe(mode, cfg)
		clients := 8
		if mode == "tls" || mode == "quic" {
			clients = 2
		}
		if serial {
			clients = 1
		}
		if err := request(); err != nil {
			panic(fmt.Errorf("%s warmup: %w", mode, err))
		}
		run := func(duration time.Duration) {
			samples := make([][]int64, clients)
			var wg sync.WaitGroup
			start := time.Now()
			deadline := start.Add(duration)
			for i := range samples {
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					for {
						t := time.Now()
						if !t.Before(deadline) {
							break
						}
						if err := request(); err != nil {
							panic(fmt.Errorf("%s: %w", mode, err))
						}
						samples[i] = append(samples[i], time.Since(t).Microseconds())
					}
				}(i)
			}
			wg.Wait()
			seconds := time.Since(start).Seconds()
			var us []int64
			for _, s := range samples {
				us = append(us, s...)
			}
			sort.Slice(us, func(i, j int) bool { return us[i] < us[j] })
			fmt.Printf("%s,%d,%.1f,%d,%d\n", mode, len(us), float64(len(us))/seconds, us[len(us)/2], us[99*len(us)/100])
		}
		run(350 * time.Millisecond)
		run(duration)
		closeTransport()
	}
}
