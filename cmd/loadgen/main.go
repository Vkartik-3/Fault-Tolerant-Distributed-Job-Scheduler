// Command loadgen submits tasks that are due immediately to the scheduler's HTTP
// API and prints submission statistics as JSON. It is used by scripts/bench.sh.
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"sort"
	"sync"
	"time"
)

func main() {
	url := flag.String("url", "http://scheduler:8081", "scheduler base URL")
	n := flag.Int("n", 100, "number of tasks to submit")
	concurrency := flag.Int("concurrency", 10, "concurrent HTTP clients")
	rate := flag.Float64("rate", 0, "tasks per second; 0 submits as fast as possible")
	prefix := flag.String("prefix", "load", "command prefix, used to find the tasks later")
	flag.Parse()

	client := &http.Client{
		Timeout:   15 * time.Second,
		Transport: &http.Transport{MaxIdleConnsPerHost: *concurrency},
	}
	jobs := make(chan int)
	var mu sync.Mutex
	var latencies []time.Duration
	failures := 0

	var wg sync.WaitGroup
	for c := 0; c < *concurrency; c++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				start := time.Now()
				err := submit(client, *url, fmt.Sprintf("%s-%d", *prefix, i))
				elapsed := time.Since(start)
				mu.Lock()
				if err != nil {
					failures++
					log.Printf("task %d: %v", i, err)
				} else {
					latencies = append(latencies, elapsed)
				}
				mu.Unlock()
			}
		}()
	}

	start := time.Now()
	for i := 0; i < *n; i++ {
		if *rate > 0 {
			time.Sleep(time.Until(start.Add(time.Duration(float64(i) / *rate * float64(time.Second)))))
		}
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	elapsed := time.Since(start)

	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	out := map[string]any{
		"accepted": len(latencies), "failed": failures,
		"duration_s":          elapsed.Seconds(),
		"accepted_per_s":      float64(len(latencies)) / elapsed.Seconds(),
		"http_latency_p50_ms": percentile(latencies, 0.50),
		"http_latency_p95_ms": percentile(latencies, 0.95),
	}
	json.NewEncoder(os.Stdout).Encode(out)
	if failures > 0 {
		os.Exit(1)
	}
}

func submit(client *http.Client, url, command string) error {
	body, err := json.Marshal(map[string]string{
		"command":      command,
		"scheduled_at": time.Now().UTC().Format(time.RFC3339Nano),
	})
	if err != nil {
		return err
	}
	resp, err := client.Post(url+"/schedule", "application/json", bytes.NewReader(body))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, resp.Body)
	if resp.StatusCode != http.StatusCreated {
		return fmt.Errorf("status %s", resp.Status)
	}
	return nil
}

// percentile returns the nearest-rank percentile in milliseconds.
func percentile(sorted []time.Duration, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	rank := int(p*float64(len(sorted))+0.999999) - 1
	return float64(sorted[rank].Microseconds()) / 1000
}
