package tests

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Vkartik-3/Fault-Tolerant-Distributed-Job-Scheduler/pkg/common"
	pb "github.com/Vkartik-3/Fault-Tolerant-Distributed-Job-Scheduler/pkg/grpcapi"
)

// The reaper's default 5-minute wait for tasks that were queued on a dead worker
// would dominate the suite, so tests use its 1-minute minimum.
func TestMain(m *testing.M) {
	os.Setenv("STUCK_TASK_TIMEOUT_MINUTES", "1")
	os.Exit(m.Run())
}

func setup(t *testing.T, numWorkers int) *Cluster {
	t.Helper()
	t.Parallel()
	cluster := &Cluster{}
	cluster.LaunchCluster(t, numWorkers)
	t.Cleanup(cluster.StopCluster)
	return cluster
}

func (c *Cluster) client(t *testing.T) pb.CoordinatorServiceClient {
	t.Helper()
	conn, client := CreateTestClient(c.coordinatorAddress)
	t.Cleanup(func() { conn.Close() })
	return client
}

func TestE2ESuccess(t *testing.T) {
	cluster := setup(t, 2)

	// Schedule a task that is already past-due so the coordinator picks it up immediately.
	postData := map[string]interface{}{
		"command":      "echo hello",
		"scheduled_at": "2023-12-24T22:34:00Z",
	}
	postDataBytes, _ := json.Marshal(postData)
	resp, err := http.Post(cluster.schedulerURL+"/schedule", "application/json", strings.NewReader(string(postDataBytes)))
	if err != nil {
		t.Fatalf("Failed to send POST request: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("Expected 201, got %d", resp.StatusCode)
	}

	var postResponse map[string]interface{}
	json.NewDecoder(resp.Body).Decode(&postResponse)
	taskID, ok := postResponse["task_id"].(string)
	if !ok || taskID == "" {
		t.Fatalf("Expected task_id in response, got: %v", postResponse)
	}

	// Wait for picked_at, started_at, and completed_at to be populated in the DB.
	err = WaitForCondition(func() bool {
		getURL := cluster.schedulerURL + "/status?task_id=" + url.QueryEscape(taskID)
		resp, err := http.Get(getURL)
		if err != nil {
			t.Logf("Failed to send GET request: %v", err)
			return false
		}
		defer resp.Body.Close()

		var getResponse map[string]interface{}
		json.NewDecoder(resp.Body).Decode(&getResponse)

		// Absent values are JSON null, so check the value and not just the key.
		return getResponse["picked_at"] != nil && getResponse["started_at"] != nil && getResponse["completed_at"] != nil
	}, 30*time.Second, 1*time.Second)

	if err != nil {
		t.Fatalf("Task did not reach completed state: %v", err)
	}
}

// TestSchedulerInputValidation verifies that the /schedule endpoint rejects bad input.
func TestSchedulerInputValidation(t *testing.T) {
	cluster := setup(t, 1)

	tests := []struct {
		name       string
		body       string
		wantStatus int
	}{
		{"empty command", `{"command":"","scheduled_at":"2024-01-01T00:00:00Z"}`, http.StatusBadRequest},
		{"missing scheduled_at", `{"command":"echo hi"}`, http.StatusBadRequest},
		{"invalid date", `{"command":"echo hi","scheduled_at":"not-a-date"}`, http.StatusBadRequest},
		{"valid request", `{"command":"echo hi","scheduled_at":"2023-01-01T00:00:00Z"}`, http.StatusCreated},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resp, err := http.Post(cluster.schedulerURL+"/schedule", "application/json", strings.NewReader(tc.body))
			if err != nil {
				t.Fatalf("POST failed: %v", err)
			}
			resp.Body.Close()
			if resp.StatusCode != tc.wantStatus {
				t.Errorf("Expected status %d, got %d", tc.wantStatus, resp.StatusCode)
			}
		})
	}
}

func TestSchedulerHealthz(t *testing.T) {
	cluster := setup(t, 1)

	resp, err := http.Get(cluster.schedulerURL + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz failed: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("Expected 200, got %d", resp.StatusCode)
	}
}

func TestWorkersNotAvailable(t *testing.T) {
	cluster := setup(t, 2)

	client := cluster.client(t)
	for _, worker := range cluster.workers {
		worker.Stop()
	}

	err := WaitForCondition(func() bool {
		_, err := client.SubmitTask(context.Background(), &pb.ClientTaskRequest{Data: "test"})
		return err != nil && err.Error() == "rpc error: code = Unknown desc = no workers available"
	}, 20*time.Second, common.DefaultHeartbeat)

	if err != nil {
		t.Fatalf("Coordinator did not clean up the workers within SLO. Error: %s", err.Error())
	}
}

func TestCoordinatorFailoverForInactiveWorkers(t *testing.T) {
	cluster := setup(t, 2)

	client := cluster.client(t)
	// Stop one worker in the cluster.
	cluster.workers[0].Stop()

	err := WaitForCondition(func() bool {
		numWorkers := cluster.coordinator.WorkerCount()
		return numWorkers == 1
	}, 20*time.Second, common.DefaultHeartbeat)

	if err != nil {
		t.Fatalf("Coordinator did not clean up inactive workers.")
	}

	for i := 0; i < 4; i++ {
		_, err := client.SubmitTask(context.Background(), &pb.ClientTaskRequest{Data: "test"})
		if err != nil {
			t.Fatalf("Failed to submit task: %v", err)
		}
	}

	// Use TotalReceived so the check is not sensitive to task completion timing.
	err = WaitForCondition(func() bool {
		worker := cluster.workers[1]
		return worker.TotalReceived.Load() == 4
	}, 10*time.Second, 500*time.Millisecond)

	if err != nil {
		t.Fatalf("Coordinator not routing requests correctly after failover. worker[1] received %d tasks",
			cluster.workers[1].TotalReceived.Load())
	}
}

func TestTaskLoadBalancingOverWorkers(t *testing.T) {
	cluster := setup(t, 4)
	client := cluster.client(t)

	for i := 0; i < 8; i++ {
		_, err := client.SubmitTask(context.Background(), &pb.ClientTaskRequest{Data: "test"})
		if err != nil {
			t.Fatalf("Failed to submit task: %v", err)
		}
	}

	// Use TotalReceived (monotonic) instead of ReceivedTasks (in-flight only) so
	// the check passes regardless of how quickly tasks complete.
	err := WaitForCondition(func() bool {
		for _, worker := range cluster.workers {
			if worker.TotalReceived.Load() != 2 {
				return false
			}
		}
		return true
	}, 5*time.Second, 500*time.Millisecond)

	if err != nil {
		for idx, worker := range cluster.workers {
			log.Printf("Worker %d received %d tasks total", idx, worker.TotalReceived.Load())
		}
		t.Fatalf("Coordinator is not using round-robin to distribute tasks over worker pool.")
	}
}
