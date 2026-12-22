package tests

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	pb "github.com/Vkartik-3/Fault-Tolerant-Distributed-Job-Scheduler/pkg/grpcapi"
)

// BenchmarkScheduleTask measures scheduler throughput: how many tasks/second
// the HTTP /schedule endpoint can accept and insert into the DB.
//
// Run with:
//
//	go test ./tests/... -run='^$' -bench=BenchmarkScheduleTask -benchtime=10s
func BenchmarkScheduleTask(b *testing.B) {
	bCluster := Cluster{}
	bCluster.LaunchCluster(b, 2)
	defer bCluster.StopCluster()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		body := fmt.Sprintf(`{"command":"bench-%d","scheduled_at":"2020-01-01T00:00:00Z"}`, i)
		resp, err := http.Post(bCluster.schedulerURL+"/schedule", "application/json", strings.NewReader(body))
		if err != nil {
			b.Fatalf("schedule failed: %v", err)
		}
		resp.Body.Close()
	}
	b.StopTimer()
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "tasks/s")
}

// TestLoadScheduleAndComplete measures end-to-end latency: time from scheduling
// a task to it reaching completed_at in the DB.
//
// Run with:
//
//	go test ./tests/... -run=TestLoadScheduleAndComplete -v -timeout=120s
func TestLoadScheduleAndComplete(t *testing.T) {
	t.Parallel()
	lCluster := Cluster{}
	lCluster.LaunchCluster(t, 4)
	defer lCluster.StopCluster()

	const numTasks = 20
	type result struct {
		taskID    string
		scheduled time.Time
	}

	results := make([]result, 0, numTasks)
	for i := 0; i < numTasks; i++ {
		body := fmt.Sprintf(`{"command":"load-%d","scheduled_at":"2020-01-01T00:00:00Z"}`, i)
		resp, err := http.Post(lCluster.schedulerURL+"/schedule", "application/json", strings.NewReader(body))
		if err != nil {
			t.Fatalf("schedule failed: %v", err)
		}
		var postResp map[string]interface{}
		json.NewDecoder(resp.Body).Decode(&postResp)
		resp.Body.Close()
		taskID, _ := postResp["task_id"].(string)
		results = append(results, result{taskID: taskID, scheduled: time.Now()})
	}
	t.Logf("Scheduled %d tasks", numTasks)

	// Poll until all tasks complete or 90s timeout.
	latencies := make([]time.Duration, 0, numTasks)
	var mu sync.Mutex
	deadline := time.Now().Add(90 * time.Second)

	for time.Now().Before(deadline) {
		mu.Lock()
		remaining := numTasks - len(latencies)
		mu.Unlock()
		if remaining == 0 {
			break
		}

		for i, r := range results {
			if r.taskID == "" {
				continue
			}
			resp, err := http.Get(fmt.Sprintf("%s/status?task_id=%s", lCluster.schedulerURL, r.taskID))
			if err != nil {
				continue
			}
			var statusResp map[string]interface{}
			json.NewDecoder(resp.Body).Decode(&statusResp)
			resp.Body.Close()

			if statusResp["completed_at"] != nil {
				mu.Lock()
				latencies = append(latencies, time.Since(r.scheduled))
				mu.Unlock()
				results[i].taskID = "" // mark done
			}
		}
		time.Sleep(500 * time.Millisecond)
	}

	completed := len(latencies)
	t.Logf("Completed %d/%d tasks", completed, numTasks)

	if completed == 0 {
		t.Fatal("No tasks completed within timeout")
	}

	stats := ComputeLatencyStats(latencies)
	t.Logf("Latency  p50=%s  p95=%s  min=%s  max=%s  avg=%s", stats.P50, stats.P95, stats.Min, stats.Max, stats.Avg)

	if completed < numTasks {
		t.Errorf("Only %d/%d tasks completed — check coordinator scan interval and worker count", completed, numTasks)
	}
}

// TestWorkerRoundRobinDistribution verifies that tasks are evenly spread
// across workers under direct gRPC submission.
//
// Run with:
//
//	go test ./tests/... -run=TestWorkerRoundRobinDistribution -v
func TestWorkerRoundRobinDistribution(t *testing.T) {
	t.Parallel()
	rCluster := Cluster{}
	rCluster.LaunchCluster(t, 4)
	defer rCluster.StopCluster()

	_, rClient := CreateTestClient(rCluster.coordinatorAddress)

	const tasks = 40
	for i := 0; i < tasks; i++ {
		if _, err := rClient.SubmitTask(context.Background(), &pb.ClientTaskRequest{Data: fmt.Sprintf("rr-%d", i)}); err != nil {
			t.Fatalf("submit failed: %v", err)
		}
	}

	err := WaitForCondition(func() bool {
		total := int64(0)
		for _, w := range rCluster.workers {
			total += w.TotalReceived.Load()
		}
		return total == tasks
	}, 10*time.Second, 200*time.Millisecond)
	if err != nil {
		t.Fatalf("Not all tasks received within timeout")
	}

	perWorker := tasks / len(rCluster.workers)
	for i, w := range rCluster.workers {
		got := w.TotalReceived.Load()
		t.Logf("Worker %d: received %d tasks", i, got)
		if got != int64(perWorker) {
			t.Errorf("Worker %d: expected %d tasks, got %d (round-robin uneven)", i, perWorker, got)
		}
	}
}

// LatencyStats holds percentile and summary statistics for a slice of durations.
type LatencyStats struct {
	Count int
	Min   time.Duration
	Max   time.Duration
	Avg   time.Duration
	P50   time.Duration
	P95   time.Duration
}

// ComputeLatencyStats sorts the input slice in place and returns summary statistics.
// The input must be non-empty.
func ComputeLatencyStats(d []time.Duration) LatencyStats {
	sortDurations(d)
	n := len(d)
	var sum time.Duration
	for _, v := range d {
		sum += v
	}
	return LatencyStats{
		Count: n,
		Min:   d[0],
		Max:   d[n-1],
		Avg:   sum / time.Duration(n),
		P50:   d[n/2],
		P95:   d[int(float64(n)*0.95)],
	}
}

// sortDurations sorts in ascending order using insertion sort (no extra imports needed).
func sortDurations(d []time.Duration) {
	for i := 1; i < len(d); i++ {
		for j := i; j > 0 && d[j] < d[j-1]; j-- {
			d[j], d[j-1] = d[j-1], d[j]
		}
	}
}
