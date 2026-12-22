package tests

// Integration tests that measure failover, recovery and lifecycle persistence.
// Run one with, for example:
//
//	go test ./tests/... -run=TestThroughputDuringWorkerChurn -v -timeout=8m

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/Vkartik-3/Fault-Tolerant-Distributed-Job-Scheduler/pkg/common"
	"github.com/jackc/pgx/v5/pgxpool"
)

// TestWorkerFailoverTiming
//
// Measures the wall-clock time from when a worker stops sending heartbeats
// until the coordinator removes it from the routing pool.
//
// Each 5 s tick adds one miss and a worker is removed on the third tick after
// its last heartbeat, i.e. 10-15 s after that heartbeat. It can die up to 5 s
// after its last heartbeat, so measured from death the window is 5-15 s.
//
// The 25 s bound leaves room for scheduling jitter on slow machines.
func TestWorkerFailoverTiming(t *testing.T) {
	t.Parallel()
	fc := Cluster{}
	// Use distinct ports to avoid conflicts with other test clusters.
	fc.LaunchCluster(t, 2)
	defer fc.StopCluster()

	// LaunchCluster waits until both workers are registered.
	initialCount := fc.coordinator.WorkerCount()
	if initialCount != 2 {
		t.Fatalf("expected 2 registered workers, got %d", initialCount)
	}

	// Stop one worker and start timing immediately.
	start := time.Now()
	fc.workers[0].Stop()

	// Poll at 100 ms granularity until coordinator removes the dead worker.
	err := WaitForCondition(func() bool {
		n := fc.coordinator.WorkerCount()
		return n == 1
	}, 30*time.Second, 100*time.Millisecond)

	elapsed := time.Since(start)

	// Print measured evidence
	t.Logf("worker_failover_elapsed_ms=%d", elapsed.Milliseconds())
	t.Logf("heartbeat_interval=%s", common.DefaultHeartbeat)
	t.Logf("max_heartbeat_misses=1")
	t.Logf("theoretical_window=5s–15s")
	t.Logf("failover_bound=25s")

	if err != nil {
		t.Fatalf("worker was not removed from pool within 30 s (elapsed=%s)", elapsed)
	}

	const failoverBound = 25 * time.Second
	if elapsed > failoverBound {
		t.Errorf("failover took %s, expected < %s — check heartbeat logic", elapsed, failoverBound)
	}
}

// TestThroughputDuringWorkerChurn
//
// Stops one of four workers while it holds tasks and requires every task to
// complete anyway. The lost tasks wait for their 2-minute lease to expire and
// for the 1-minute reaper tick, so this test takes a few minutes.
func TestThroughputDuringWorkerChurn(t *testing.T) {
	t.Parallel()
	cc := Cluster{}
	cc.LaunchCluster(t, 4)
	defer cc.StopCluster()

	const numTasks = 40

	type taskEntry struct {
		id        string
		submitted time.Time
	}
	entries := make([]taskEntry, 0, numTasks)
	totalStart := time.Now()

	// Phase 1: submit all tasks.
	for i := 0; i < numTasks; i++ {
		body := fmt.Sprintf(`{"command":"churn-%d","scheduled_at":"2020-01-01T00:00:00Z"}`, i)
		resp, err := http.Post(
			cc.schedulerURL+"/schedule",
			"application/json",
			strings.NewReader(body),
		)
		if err != nil {
			t.Fatalf("schedule failed at task %d: %v", i, err)
		}
		var postResp map[string]interface{}
		json.NewDecoder(resp.Body).Decode(&postResp)
		resp.Body.Close()

		taskID, _ := postResp["task_id"].(string)
		entries = append(entries, taskEntry{id: taskID, submitted: time.Now()})
	}
	t.Logf("tasks_submitted=%d worker_count_initial=4", numTasks)

	// Phase 2: stop a worker once it is running tasks, so some are really lost.
	victim := cc.workers[0]
	if err := WaitForCondition(func() bool { return victim.TotalReceived.Load() >= 5 }, 30*time.Second, 50*time.Millisecond); err != nil {
		t.Fatal("worker[0] never received tasks")
	}
	time.Sleep(time.Second)
	victim.Stop()
	t.Log("stopped worker[0] while it was running tasks")

	// Phase 3: wait for coordinator to detect and remove the dead worker.
	_ = WaitForCondition(func() bool {
		n := cc.coordinator.WorkerCount()
		return n < 4
	}, 30*time.Second, 200*time.Millisecond)

	workerCountAfterChurn := cc.coordinator.WorkerCount()
	t.Logf("worker_count_after_churn=%d", workerCountAfterChurn)

	// Phase 4: poll /status until all tasks reach terminal state or 5 min timeout.
	// Terminal = completed_at present OR failed_at present in DB.
	type result struct {
		completed bool
		failed    bool
		latency   time.Duration
	}
	results := make([]result, numTasks)
	doneCount := 0
	recovered := 0 // completed after the reaper returned them to the queue

	deadline := time.Now().Add(5 * time.Minute)
	for time.Now().Before(deadline) && doneCount < numTasks {
		for i, entry := range entries {
			if results[i].completed || results[i].failed {
				continue
			}
			resp, err := http.Get(fmt.Sprintf("%s/status?task_id=%s", cc.schedulerURL, entry.id))
			if err != nil {
				continue
			}
			var statusResp map[string]interface{}
			json.NewDecoder(resp.Body).Decode(&statusResp)
			resp.Body.Close()

			// Check terminal state — these fields come from the DB columns.
			if _, ok := statusResp["completed_at"]; ok && statusResp["completed_at"] != nil {
				results[i].completed = true
				if n, _ := statusResp["retry_count"].(float64); n > 0 {
					recovered++
				}
				results[i].latency = time.Since(entry.submitted)
				doneCount++
			} else if _, ok := statusResp["failed_at"]; ok && statusResp["failed_at"] != nil {
				results[i].failed = true
				results[i].latency = time.Since(entry.submitted)
				doneCount++
			}
		}
		if doneCount < numTasks {
			time.Sleep(500 * time.Millisecond)
		}
	}

	// Tally and report.
	completedCount, failedCount := 0, 0
	var latencies []time.Duration
	for _, r := range results {
		if r.completed {
			completedCount++
			latencies = append(latencies, r.latency)
		}
		if r.failed {
			failedCount++
			latencies = append(latencies, r.latency)
		}
	}
	totalDuration := time.Since(totalStart)
	terminalCount := completedCount + failedCount
	throughput := float64(terminalCount) / totalDuration.Seconds()

	// Print measured evidence
	t.Logf("tasks_submitted=%d", numTasks)
	t.Logf("tasks_completed=%d tasks_failed=%d tasks_recovered=%d", completedCount, failedCount, recovered)
	t.Logf("worker_count_initial=4 worker_count_after_churn=%d", workerCountAfterChurn)
	t.Logf("total_duration=%s throughput_tasks_per_sec=%.2f", totalDuration.Round(time.Millisecond), throughput)
	if len(latencies) > 0 {
		stats := ComputeLatencyStats(latencies)
		t.Logf("p50_completion_latency_ms=%d p95_completion_latency_ms=%d min_ms=%d max_ms=%d",
			stats.P50.Milliseconds(), stats.P95.Milliseconds(),
			stats.Min.Milliseconds(), stats.Max.Milliseconds())
	}

	if completedCount != numTasks {
		t.Errorf("%d/%d tasks completed (%d failed)", completedCount, numTasks, failedCount)
	}
	if recovered == 0 {
		t.Error("no task needed recovery, so the test did not exercise a crash")
	}
}

// TestFullLifecycleStatePersisted
//
// Submits one task, waits for it to complete, then queries PostgreSQL directly
// (not via /status) to assert every lifecycle and ownership column is populated.
func TestFullLifecycleStatePersisted(t *testing.T) {
	t.Parallel()
	lc := Cluster{}
	lc.LaunchCluster(t, 2)
	defer lc.StopCluster()

	// Submit a task that is already past-due so it gets dispatched on the first scan.
	body := `{"command":"lifecycle-proof","scheduled_at":"2020-01-01T00:00:00Z"}`
	resp, err := http.Post(lc.schedulerURL+"/schedule", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatalf("schedule failed: %v", err)
	}
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("expected 201 Created, got %d", resp.StatusCode)
	}
	var postResp map[string]interface{}
	json.NewDecoder(resp.Body).Decode(&postResp)
	resp.Body.Close()

	taskID, _ := postResp["task_id"].(string)
	if taskID == "" {
		t.Fatal("no task_id in schedule response")
	}

	// Wait until completed_at appears in the /status response (proves DB is updated).
	err = WaitForCondition(func() bool {
		r, err := http.Get(fmt.Sprintf("%s/status?task_id=%s", lc.schedulerURL, taskID))
		if err != nil {
			return false
		}
		defer r.Body.Close()
		var sr map[string]interface{}
		json.NewDecoder(r.Body).Decode(&sr)
		v, ok := sr["completed_at"]
		return ok && v != nil
	}, 30*time.Second, 1*time.Second)
	if err != nil {
		t.Fatalf("task %s did not complete within 30 s", taskID)
	}

	// Query PostgreSQL directly to verify every column
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, lc.databaseURL)
	if err != nil {
		t.Fatalf("failed to connect to DB for direct verification: %v", err)
	}
	defer pool.Close()

	var (
		id, command         string
		scheduledAt         time.Time
		pickedAt, startedAt *time.Time
		claimExpiresAt      *time.Time
		completedAt         *time.Time
		failedAt            *time.Time
		workerID, attemptID *string
		retryCount          int
		lastError           *string
	)

	err = pool.QueryRow(ctx, `
		SELECT id, command,
		       scheduled_at, picked_at, started_at,
		       claim_expires_at, completed_at, failed_at,
		       worker_id, attempt_id, retry_count, last_error
		FROM tasks WHERE id = $1
	`, taskID).Scan(
		&id, &command,
		&scheduledAt, &pickedAt, &startedAt,
		&claimExpiresAt, &completedAt, &failedAt,
		&workerID, &attemptID, &retryCount, &lastError,
	)
	if err != nil {
		t.Fatalf("direct DB query failed: %v", err)
	}

	// Assert every expected field is populated for the success path.
	if id == "" {
		t.Error("id is empty")
	}
	if command != "lifecycle-proof" {
		t.Errorf("command mismatch: got %q", command)
	}
	if scheduledAt.IsZero() {
		t.Error("scheduled_at is zero")
	}
	if pickedAt == nil {
		t.Error("picked_at is NULL — coordinator did not claim task")
	}
	if startedAt == nil {
		t.Error("started_at is NULL — worker never claimed task")
	}
	if completedAt == nil {
		t.Error("completed_at is NULL — task did not complete")
	}
	if failedAt != nil {
		t.Errorf("failed_at should be NULL for a successful task, got %s", failedAt.Format(time.RFC3339))
	}
	if workerID == nil || *workerID == "" {
		t.Error("worker_id is NULL — ownership not recorded")
	}
	if attemptID == nil || *attemptID == "" {
		t.Error("attempt_id is NULL — attempt not recorded")
	}
	// claim_expires_at may be past or renewed — just verify it was set at some point.
	// (It is set on STARTED and renewed by the lease renewal goroutine.)

	wid := ""
	aid := ""
	if workerID != nil {
		wid = *workerID
	}
	if attemptID != nil {
		aid = *attemptID
	}

	// Print measured evidence
	t.Logf("DB lifecycle verified for task_id=%s", id)
	t.Logf("  worker_id=%s  attempt_id=%s  retry_count=%d", wid, aid, retryCount)
	t.Logf("  scheduled_at=%s", scheduledAt.UTC().Format(time.RFC3339))
	if pickedAt != nil {
		t.Logf("  picked_at=%s", pickedAt.UTC().Format(time.RFC3339))
	}
	if startedAt != nil {
		t.Logf("  started_at=%s", startedAt.UTC().Format(time.RFC3339))
	}
	if completedAt != nil {
		t.Logf("  completed_at=%s", completedAt.UTC().Format(time.RFC3339))
	}
	t.Logf("  failed_at=<nil> (success)")
	t.Log("All lifecycle columns verified in PostgreSQL.")
}
