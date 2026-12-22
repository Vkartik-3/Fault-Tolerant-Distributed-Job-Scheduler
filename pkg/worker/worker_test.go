package worker

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/Vkartik-3/Fault-Tolerant-Distributed-Job-Scheduler/pkg/grpcapi"
)

type fakeCoordinator struct {
	pb.UnimplementedCoordinatorServiceServer
	mu         sync.Mutex
	heartbeats int
	failFirst  int // reject this many heartbeats
	statuses   []pb.TaskStatus
}

func (f *fakeCoordinator) SendHeartbeat(context.Context, *pb.HeartbeatRequest) (*pb.HeartbeatResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.heartbeats++
	if f.heartbeats <= f.failFirst {
		return nil, errors.New("temporarily down")
	}
	return &pb.HeartbeatResponse{Acknowledged: true}, nil
}

func (f *fakeCoordinator) UpdateTaskStatus(_ context.Context, r *pb.UpdateTaskStatusRequest) (*pb.UpdateTaskStatusResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.statuses = append(f.statuses, r.GetStatus())
	return &pb.UpdateTaskStatusResponse{Success: true}, nil
}

func (f *fakeCoordinator) snapshot() (int, []pb.TaskStatus) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.heartbeats, append([]pb.TaskStatus(nil), f.statuses...)
}

func startWorker(t *testing.T, f *fakeCoordinator) *WorkerServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	pb.RegisterCoordinatorServiceServer(srv, f)
	go srv.Serve(ln)
	t.Cleanup(srv.Stop)

	w := NewServer("", ln.Addr().String())
	w.heartbeatInterval = 20 * time.Millisecond
	go w.Start()
	waitFor(t, func() bool { n, _ := f.snapshot(); return n > 0 })
	t.Cleanup(func() { w.Stop() })
	return w
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		if cond() {
			return
		}
	}
	t.Fatal("condition not met within 5s")
}

// Workers used to stop heartbeating after one error, so a coordinator restart
// removed them from the pool permanently.
func TestHeartbeatContinuesAfterErrors(t *testing.T) {
	f := &fakeCoordinator{failFirst: 3}
	startWorker(t, f)
	waitFor(t, func() bool { n, _ := f.snapshot(); return n > 5 })
}

// FAILED is terminal. Reporting it on shutdown would lose the task for good.
func TestShutdownLeavesRunningTaskForRetry(t *testing.T) {
	f := &fakeCoordinator{}
	w := startWorker(t, f)
	if _, err := w.SubmitTask(context.Background(), &pb.TaskRequest{TaskId: "t1"}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { _, s := f.snapshot(); return len(s) == 1 })

	w.Stop()

	if _, s := f.snapshot(); len(s) != 1 || s[0] != pb.TaskStatus_STARTED {
		t.Errorf("statuses sent = %v, want only STARTED", s)
	}
	if _, err := w.SubmitTask(context.Background(), &pb.TaskRequest{TaskId: "t2"}); status.Code(err) != codes.Unavailable {
		t.Errorf("stopped worker accepted a task: err=%v", err)
	}
}
