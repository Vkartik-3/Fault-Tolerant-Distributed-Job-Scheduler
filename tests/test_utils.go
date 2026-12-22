package tests

import (
	"fmt"
	"log"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/Vkartik-3/Fault-Tolerant-Distributed-Job-Scheduler/internal/testdb"
	"github.com/Vkartik-3/Fault-Tolerant-Distributed-Job-Scheduler/pkg/coordinator"
	pb "github.com/Vkartik-3/Fault-Tolerant-Distributed-Job-Scheduler/pkg/grpcapi"
	"github.com/Vkartik-3/Fault-Tolerant-Distributed-Job-Scheduler/pkg/scheduler"
	"github.com/Vkartik-3/Fault-Tolerant-Distributed-Job-Scheduler/pkg/worker"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// Cluster is a full scheduler, coordinator and workers running in this process
// with their own database and ports, so tests can run in parallel.
type Cluster struct {
	databaseURL        string
	schedulerURL       string
	coordinatorAddress string
	scheduler          *scheduler.SchedulerServer
	coordinator        *coordinator.CoordinatorServer
	workers            []*worker.WorkerServer
}

func (c *Cluster) LaunchCluster(tb testing.TB, numWorkers int) {
	tb.Helper()
	c.databaseURL = testdb.New(tb)

	c.coordinatorAddress = freeAddress(tb)
	c.coordinator = coordinator.NewServer(c.coordinatorAddress, c.databaseURL)
	startServer(c.coordinator)

	schedulerAddress := freeAddress(tb)
	c.schedulerURL = "http://" + schedulerAddress
	c.scheduler = scheduler.NewServer(schedulerAddress, c.databaseURL)
	startServer(c.scheduler)

	for i := 0; i < numWorkers; i++ {
		w := worker.NewServer("", c.coordinatorAddress)
		c.workers = append(c.workers, w)
		startServer(w)
	}

	err := WaitForCondition(func() bool {
		if c.coordinator.WorkerCount() != numWorkers {
			return false
		}
		resp, err := http.Get(c.schedulerURL + "/healthz")
		if err != nil {
			return false
		}
		resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	}, 60*time.Second, 100*time.Millisecond)
	if err != nil {
		tb.Fatalf("cluster did not become ready: %v", err)
	}
}

func freeAddress(tb testing.TB) string {
	tb.Helper()
	ln, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		tb.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().String()
}

func (c *Cluster) StopCluster() {
	for _, worker := range c.workers {
		if err := worker.Stop(); err != nil {
			log.Printf("Failed to stop worker: %v", err)
		}
	}
	if err := c.coordinator.Stop(); err != nil {
		log.Printf("Failed to stop coordinator: %v", err)
	}
	if err := c.scheduler.Stop(); err != nil {
		log.Printf("Failed to stop scheduler: %v", err)
	}
}

func startServer(srv interface {
	Start() error
}) {
	go func() {
		if err := srv.Start(); err != nil {
			log.Fatalf("Failed to start server: %v", err)
		}
	}()
}

func CreateTestClient(coordinatorAddress string) (*grpc.ClientConn, pb.CoordinatorServiceClient) {
	conn, err := grpc.Dial(coordinatorAddress, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithBlock())
	if err != nil {
		log.Fatal("Could not create test connection to coordinator")
	}
	return conn, pb.NewCoordinatorServiceClient(conn)
}

func WaitForCondition(condition func() bool, timeout time.Duration, retryInterval time.Duration) error {
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	ticker := time.NewTicker(retryInterval)
	defer ticker.Stop()

	for {
		select {
		case <-timer.C:
			return fmt.Errorf("timeout exceeded")
		case <-ticker.C:
			if condition() {
				return nil
			}
		}
	}
}
