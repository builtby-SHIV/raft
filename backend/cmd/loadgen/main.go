// Command loadgen drives closed-loop HTTP load against a single cluster node
// and reports latency percentiles for the /put and /get endpoints.
//
// It is intentionally dependency-free so it can run with `go run ./cmd/loadgen`
// from the backend module while the dashboard is not running.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

type report struct {
	Op          string  `json:"op"`
	Concurrency int     `json:"concurrency"`
	DurationSec float64 `json:"durationSec"`
	WarmupSec   float64 `json:"warmupSec"`
	OK          int64   `json:"ok"`
	Completed   int64   `json:"completed"`
	Failed      int64   `json:"failed"`
	Timeouts    int64   `json:"timeouts"`
	ConnErrors  int64   `json:"connErrors"`
	Status4xx   int64   `json:"status4xx"`
	Status5xx   int64   `json:"status5xx"`
	RPS         float64 `json:"rps"`
	SuccessPct  float64 `json:"successPct"`

	// Percentiles over every request that got an HTTP response (2xx and
	// non-2xx alike), i.e. what a client actually waits for.
	MinMs  float64 `json:"minMs"`
	MeanMs float64 `json:"meanMs"`
	P50Ms  float64 `json:"p50Ms"`
	P95Ms  float64 `json:"p95Ms"`
	P99Ms  float64 `json:"p99Ms"`
	MaxMs  float64 `json:"maxMs"`

	// Percentiles over successful (2xx) requests only, for comparison with
	// setups that discard failed samples.
	OkP50Ms float64 `json:"okP50Ms"`
	OkP95Ms float64 `json:"okP95Ms"`
	OkP99Ms float64 `json:"okP99Ms"`
}

func main() {
	url := flag.String("url", "http://127.0.0.1:9001", "base URL of the target node")
	op := flag.String("op", "put", "operation: put or get")
	concurrency := flag.Int("c", 1, "number of concurrent workers")
	duration := flag.Duration("d", 10*time.Second, "measurement window")
	keys := flag.Int("keys", 1000, "key space size")
	seed := flag.Int("seed", 0, "pre-create this many keys before measuring (get only)")
	timeout := flag.Duration("timeout", 15*time.Second, "per-request timeout")
	dialPar := flag.Int("dialpar", 32, "max simultaneous TCP dials")
	flag.Parse()

	if *op != "put" && *op != "get" {
		fmt.Fprintf(os.Stderr, "invalid -op %q: want put or get\n", *op)
		os.Exit(2)
	}
	if *concurrency < 1 {
		fmt.Fprintln(os.Stderr, "-c must be >= 1")
		os.Exit(2)
	}
	if *keys < 1 {
		fmt.Fprintln(os.Stderr, "-keys must be >= 1")
		os.Exit(2)
	}

	// Windows loopback accepts only ~2k connections/second and refuses the
	// rest, so a burst of N simultaneous dials fails even against a trivial
	// server. Serialise dials and retry inside DialContext instead: the
	// transport then transparently builds the connection pool we need.
	dialSem := make(chan struct{}, *dialPar)
	var dialFails atomic.Int64
	dialer := &net.Dialer{Timeout: 5 * time.Second}

	transport := &http.Transport{
		MaxIdleConns:        0,
		MaxIdleConnsPerHost: *concurrency,
		MaxConnsPerHost:     0,
		IdleConnTimeout:     90 * time.Second,
		DisableCompression:  true,
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			select {
			case dialSem <- struct{}{}:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			defer func() { <-dialSem }()

			for {
				c, err := dialer.DialContext(ctx, network, addr)
				if err == nil {
					return c, nil
				}
				if ctx.Err() != nil {
					return nil, err
				}
				dialFails.Add(1)
				select {
				case <-time.After(time.Millisecond):
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
		},
	}
	client := &http.Client{Timeout: *timeout, Transport: transport}

	if *seed > 0 {
		seedKeys(client, *url, *seed)
	}

	warmupStart := clockNanos()
	if err := warmup(client, *url, *concurrency); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	warmupSec := float64(clockNanos()-warmupStart) / 1e9
	fmt.Fprintf(os.Stderr, "warmup: %d connections in %.2fs (%d retried dials)\n",
		*concurrency, warmupSec, dialFails.Load())

	var (
		counts    counters
		start     = make(chan struct{})
		stop      = make(chan struct{})
		wg        sync.WaitGroup
		perWorker = make([][]float64, *concurrency)
		okLats    = make([][]float64, *concurrency)
	)

	wg.Add(*concurrency)
	for i := 0; i < *concurrency; i++ {
		go func(id int) {
			defer wg.Done()
			perWorker[id], okLats[id] = runWorker(client, *url, *op, *keys, id, start, stop, &counts)
		}(i)
	}

	t0 := clockNanos()
	close(start)
	time.Sleep(*duration)
	close(stop)
	wg.Wait()
	elapsed := time.Duration(clockNanos()-t0) * time.Nanosecond

	all := merge(perWorker)
	okAll := merge(okLats)
	sort.Float64s(all)
	sort.Float64s(okAll)

	ok := counts.ok.Load()
	completed := ok + counts.status4xx.Load() + counts.status5xx.Load()

	rep := report{
		Op:          *op,
		Concurrency: *concurrency,
		DurationSec: math.Round(elapsed.Seconds()*1000) / 1000,
		WarmupSec:   math.Round(warmupSec*1000) / 1000,
		OK:          ok,
		Completed:   completed,
		Failed:      counts.timeouts.Load() + counts.connErrors.Load() + counts.status4xx.Load() + counts.status5xx.Load(),
		Timeouts:    counts.timeouts.Load(),
		ConnErrors:  counts.connErrors.Load(),
		Status4xx:   counts.status4xx.Load(),
		Status5xx:   counts.status5xx.Load(),
		MinMs:       round3(percentile(all, 0)),
		MeanMs:      round3(mean(all)),
		P50Ms:       round3(percentile(all, 50)),
		P95Ms:       round3(percentile(all, 95)),
		P99Ms:       round3(percentile(all, 99)),
		MaxMs:       round3(percentile(all, 100)),
		OkP50Ms:     round3(percentile(okAll, 50)),
		OkP95Ms:     round3(percentile(okAll, 95)),
		OkP99Ms:     round3(percentile(okAll, 99)),
	}
	if elapsed > 0 {
		rep.RPS = math.Round(float64(ok)/elapsed.Seconds()*100) / 100
	}
	if completed > 0 {
		rep.SuccessPct = math.Round(float64(ok)/float64(completed)*10000) / 100
	}

	if err := json.NewEncoder(os.Stdout).Encode(rep); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

type counters struct {
	ok         atomic.Int64
	timeouts   atomic.Int64
	connErrors atomic.Int64
	status4xx  atomic.Int64
	status5xx  atomic.Int64
	errorsSeen atomic.Int64
}

func runWorker(
	client *http.Client,
	baseURL, op string,
	keys, id int,
	start <-chan struct{},
	stop <-chan struct{},
	counts *counters,
) (all []float64, okOnly []float64) {
	rng := rand.New(rand.NewPCG(uint64(id)+1, uint64(id)+0x9e3779b97f4a7c15))
	all = make([]float64, 0, 1024)
	okOnly = make([]float64, 0, 1024)

	<-start
	for {
		select {
		case <-stop:
			return all, okOnly
		default:
		}

		key := fmt.Sprintf("bench-key-%d", rng.IntN(keys))
		var req *http.Request
		var err error
		if op == "put" {
			body := []byte(`{"Key":"` + key + `","Val":"value-` + key + `"}`)
			req, err = http.NewRequest(http.MethodPost, baseURL+"/put", bytes.NewReader(body))
			if err == nil {
				req.Header.Set("Content-Type", "application/json")
			}
		} else {
			req, err = http.NewRequest(http.MethodGet, baseURL+"/get?key="+key, nil)
		}
		if err != nil {
			fmt.Fprintf(os.Stderr, "build request: %v\n", err)
			return all, okOnly
		}

		begin := clockNanos()
		resp, err := client.Do(req)
		if err != nil {
			if n := counts.errorsSeen.Add(1); n <= 3 {
				fmt.Fprintf(os.Stderr, "request error %d: %v\n", n, err)
			}
			if isTimeout(err) {
				counts.timeouts.Add(1)
			} else {
				counts.connErrors.Add(1)
			}
			continue
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		lat := float64(clockNanos()-begin) / 1e6
		all = append(all, lat)

		switch {
		case resp.StatusCode >= 500:
			counts.status5xx.Add(1)
		case resp.StatusCode >= 400:
			counts.status4xx.Add(1)
		case resp.StatusCode >= 200 && resp.StatusCode < 300:
			okOnly = append(okOnly, lat)
			counts.ok.Add(1)
		default:
			counts.status4xx.Add(1)
		}
	}
}

func isTimeout(err error) bool {
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return true
	}
	return errors.Is(err, context.DeadlineExceeded)
}

// warmup opens one keep-alive connection per worker and leaves it in the idle
// pool, so the measurement window starts with the pool already full.
func warmup(client *http.Client, baseURL string, workers int) error {
	fmt.Fprintf(os.Stderr, "warming up %d connections\n", workers)
	deadline := time.Now().Add(120 * time.Second)
	var unreachable atomic.Bool
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()
			for {
				resp, err := client.Get(baseURL + "/get?key=bench-key-0")
				if err == nil {
					_, _ = io.Copy(io.Discard, resp.Body)
					_ = resp.Body.Close()
					return
				}
				if time.Now().After(deadline) {
					unreachable.Store(true)
					return
				}
				time.Sleep(2 * time.Millisecond)
			}
		}()
	}
	wg.Wait()
	if unreachable.Load() {
		return errors.New("warmup timed out: target node is unreachable")
	}
	return nil
}

func seedKeys(client *http.Client, baseURL string, n int) {
	fmt.Fprintf(os.Stderr, "seeding %d keys\n", n)
	const workers = 32
	var wg sync.WaitGroup
	next := atomic.Int64{}
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func() {
			defer wg.Done()
			for {
				i := int(next.Add(1)) - 1
				if i >= n {
					return
				}
				body := []byte(fmt.Sprintf(`{"Key":"bench-key-%d","Val":"value-bench-key-%d"}`, i, i))
				resp, err := client.Post(baseURL+"/put", "application/json", bytes.NewReader(body))
				if err != nil {
					fmt.Fprintf(os.Stderr, "seed %d: %v\n", i, err)
					continue
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
			}
		}()
	}
	wg.Wait()
}

func merge(perWorker [][]float64) []float64 {
	total := 0
	for _, lats := range perWorker {
		total += len(lats)
	}
	out := make([]float64, 0, total)
	for _, lats := range perWorker {
		out = append(out, lats...)
	}
	return out
}

func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Ceil(p/100*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func mean(values []float64) float64 {
	if len(values) == 0 {
		return 0
	}
	var sum float64
	for _, v := range values {
		sum += v
	}
	return sum / float64(len(values))
}

func round3(v float64) float64 {
	return math.Round(v*1000) / 1000
}
