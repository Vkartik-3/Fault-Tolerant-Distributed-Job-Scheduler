package worker

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/Vkartik-3/Fault-Tolerant-Distributed-Job-Scheduler/pkg/common"
	pb "github.com/Vkartik-3/Fault-Tolerant-Distributed-Job-Scheduler/pkg/grpcapi"
	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

const (
	taskProcessTime      = 5 * time.Second
	workerPoolSize       = 5
	leaseRenewalInterval = 30 * time.Second // renew lease this often during execution
	rpcTimeout           = 5 * time.Second  // bounds every call to the coordinator
)

// claimBackoffs controls retry delays for STARTED/COMPLETE/FAILED RPCs.
var claimBackoffs = []time.Duration{200 * time.Millisecond, 500 * time.Millisecond, 1 * time.Second}

// WorkerServer represents a gRPC server for handling worker tasks.
type WorkerServer struct {
	pb.UnimplementedWorkerServiceServer
	id                       uint32
	workerIDStr              string // string form used in proto fields
	serverPort               string
	coordinatorAddress       string
	listener                 net.Listener
	grpcServer               *grpc.Server
	coordinatorConnection    *grpc.ClientConn
	coordinatorServiceClient pb.CoordinatorServiceClient
	heartbeatInterval        time.Duration
	taskQueue                chan *pb.TaskRequest
	// ReceivedTasks tracks in-flight tasks only; entries are removed on terminal state.
	// FIX 15: prevents unbounded memory growth.
	ReceivedTasks      map[string]*pb.TaskRequest
	ReceivedTasksMutex sync.Mutex
	// TotalReceived is a monotonically increasing count of all tasks ever received.
	// Used by tests to verify load-balancing without depending on in-flight state.
	TotalReceived atomic.Int64
	ctx           context.Context
	cancel        context.CancelFunc
	wg            sync.WaitGroup
	stopOnce      sync.Once
}

// NewServer creates and returns a new WorkerServer.
func NewServer(port string, coordinator string) *WorkerServer {
	id := uuid.New().ID()
	ctx, cancel := context.WithCancel(context.Background())
	return &WorkerServer{
		id:                 id,
		workerIDStr:        fmt.Sprintf("%d", id),
		serverPort:         port,
		coordinatorAddress: coordinator,
		heartbeatInterval:  common.DefaultHeartbeat,
		taskQueue:          make(chan *pb.TaskRequest, 100),
		ReceivedTasks:      make(map[string]*pb.TaskRequest),
		ctx:                ctx,
		cancel:             cancel,
	}
}

// Start initializes and starts the WorkerServer.
func (w *WorkerServer) Start() error {
	if err := w.connectToCoordinator(); err != nil {
		return fmt.Errorf("failed to connect to coordinator: %w", err)
	}

	w.startWorkerPool(workerPoolSize)

	// Listen before the first heartbeat: the heartbeat advertises this address.
	if err := w.startGRPCServer(); err != nil {
		return fmt.Errorf("gRPC server start failed: %w", err)
	}

	w.wg.Add(1)
	go w.periodicHeartbeat()

	return w.awaitShutdown()
}

func (w *WorkerServer) connectToCoordinator() error {
	log.Println("Connecting to coordinator...")
	var err error
	w.coordinatorConnection, err = grpc.Dial(w.coordinatorAddress, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithBlock(),
		// gRPC's default backoff grows to 120s, as long as a lease. Reconnect
		// sooner so running tasks survive a coordinator restart.
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff:           backoff.Config{BaseDelay: 500 * time.Millisecond, Multiplier: 1.6, Jitter: 0.2, MaxDelay: 5 * time.Second},
			MinConnectTimeout: rpcTimeout,
		}))
	if err != nil {
		return err
	}
	w.coordinatorServiceClient = pb.NewCoordinatorServiceClient(w.coordinatorConnection)
	log.Println("Connected to coordinator!")
	return nil
}

func (w *WorkerServer) periodicHeartbeat() {
	defer w.wg.Done()

	ticker := time.NewTicker(w.heartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			if err := w.sendHeartbeat(); err != nil {
				// Keep trying: the coordinator may be restarting, and the next
				// successful heartbeat re-registers this worker.
				log.Printf("Failed to send heartbeat: %v", err)
			}
		case <-w.ctx.Done():
			return
		}
	}
}

func (w *WorkerServer) sendHeartbeat() error {
	address, err := w.advertisedAddress()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(w.ctx, rpcTimeout)
	defer cancel()
	_, err = w.coordinatorServiceClient.SendHeartbeat(ctx, &pb.HeartbeatRequest{
		WorkerId: w.id,
		Address:  address,
	})
	return err
}

// advertisedAddress is where the coordinator should dial this worker.
// WORKER_ADDRESS=hostname uses the machine's own hostname, which is unique per
// container and so works when several workers share one Compose service name.
func (w *WorkerServer) advertisedAddress() (string, error) {
	switch host := os.Getenv("WORKER_ADDRESS"); host {
	case "":
		return w.listener.Addr().String(), nil
	case "hostname":
		name, err := os.Hostname()
		if err != nil {
			return "", err
		}
		return name + w.serverPort, nil
	default:
		return host + w.serverPort, nil
	}
}

// updateStatus calls the coordinator with a bounded timeout. It deliberately
// ignores worker shutdown so that a finished task can still be reported.
func (w *WorkerServer) updateStatus(req *pb.UpdateTaskStatusRequest) (*pb.UpdateTaskStatusResponse, error) {
	ctx, cancel := context.WithTimeout(context.Background(), rpcTimeout)
	defer cancel()
	return w.coordinatorServiceClient.UpdateTaskStatus(ctx, req)
}

func (w *WorkerServer) startGRPCServer() error {
	listenAddress := w.serverPort
	if listenAddress == "" {
		listenAddress = ":0"
	}
	var err error
	w.listener, err = net.Listen("tcp", listenAddress)
	if err != nil {
		return fmt.Errorf("failed to listen on %s: %w", listenAddress, err)
	}
	if w.serverPort == "" {
		w.serverPort = fmt.Sprintf(":%d", w.listener.Addr().(*net.TCPAddr).Port)
	}

	log.Printf("Starting worker server on %s\n", w.serverPort)
	w.grpcServer = grpc.NewServer()
	pb.RegisterWorkerServiceServer(w.grpcServer, w)

	go func() {
		if err := w.grpcServer.Serve(w.listener); err != nil {
			log.Fatalf("gRPC server failed: %v", err)
		}
	}()

	return nil
}

func (w *WorkerServer) awaitShutdown() error {
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	<-stop
	return w.Stop()
}

// Stop shuts the worker down. Running tasks are abandoned without a terminal
// status: their leases expire and the reaper sends them to another worker.
// Calling Stop more than once is safe.
func (w *WorkerServer) Stop() error {
	w.stopOnce.Do(func() {
		w.cancel()
		w.wg.Wait()
		if w.grpcServer != nil {
			w.grpcServer.GracefulStop() // also closes the listener
		}
		if w.coordinatorConnection != nil {
			if err := w.coordinatorConnection.Close(); err != nil {
				log.Printf("Error while closing client connection with coordinator: %v", err)
			}
		}
		log.Println("Worker server stopped")
	})
	return nil
}

// SubmitTask handles incoming task submissions from the coordinator.
//
// FIX 3: Uses select so the gRPC handler exits if the coordinator cancels the RPC
// (e.g., dispatch timeout) or the worker is shutting down, instead of blocking
// indefinitely on a full queue.
func (w *WorkerServer) SubmitTask(ctx context.Context, req *pb.TaskRequest) (*pb.TaskResponse, error) {
	// Without this check the select below could still queue a task that no
	// goroutine is left to run.
	if w.ctx.Err() != nil {
		return nil, status.Error(codes.Unavailable, "worker shutting down")
	}

	queueDepth := len(w.taskQueue)
	log.Printf("Received task %s (queue_depth=%d/%d)", req.GetTaskId(), queueDepth, cap(w.taskQueue))

	w.ReceivedTasksMutex.Lock()
	w.ReceivedTasks[req.GetTaskId()] = req
	w.ReceivedTasksMutex.Unlock()
	w.TotalReceived.Add(1)

	select {
	case w.taskQueue <- req:
		return &pb.TaskResponse{
			Message: "Task queued",
			Success: true,
			TaskId:  req.TaskId,
		}, nil
	case <-ctx.Done():
		// Coordinator cancelled the RPC (dispatch timeout). Remove from tracking map.
		w.ReceivedTasksMutex.Lock()
		delete(w.ReceivedTasks, req.GetTaskId())
		w.ReceivedTasksMutex.Unlock()
		return nil, status.Errorf(codes.Unavailable, "worker queue full: coordinator RPC cancelled")
	case <-w.ctx.Done():
		w.ReceivedTasksMutex.Lock()
		delete(w.ReceivedTasks, req.GetTaskId())
		w.ReceivedTasksMutex.Unlock()
		return nil, status.Errorf(codes.Unavailable, "worker shutting down")
	}
}

// startWorkerPool starts a pool of worker goroutines.
func (w *WorkerServer) startWorkerPool(numWorkers int) {
	for i := 0; i < numWorkers; i++ {
		w.wg.Add(1)
		go w.worker()
	}
}

// worker is the function run by each worker goroutine.
func (w *WorkerServer) worker() {
	defer w.wg.Done()

	for {
		select {
		case task := <-w.taskQueue:
			if w.ctx.Err() != nil {
				return // shutting down: do not claim work we cannot finish
			}
			attemptID := uuid.New().String()
			if !w.claimTask(task, attemptID) {
				log.Printf("Task %s claim rejected (already owned by live attempt), discarding", task.GetTaskId())
				w.removeFromReceivedTasks(task.GetTaskId())
				continue
			}
			err := w.processTask(w.ctx, task, attemptID)
			if errors.Is(err, context.Canceled) {
				// Shutdown or a lost lease, not a task failure. FAILED is terminal
				// and would stop the task from ever being retried.
				log.Printf("Task %s abandoned by worker=%s attempt=%s; its lease will expire and it will be retried",
					task.GetTaskId(), w.workerIDStr, attemptID)
			} else if err != nil {
				log.Printf("Task %s failed: %v", task.GetTaskId(), err)
				w.updateTaskStatusWithRetry(task, pb.TaskStatus_FAILED, attemptID, err.Error())
			} else {
				w.updateTaskStatusWithRetry(task, pb.TaskStatus_COMPLETE, attemptID, "")
			}
			w.removeFromReceivedTasks(task.GetTaskId())
		case <-w.ctx.Done():
			return
		}
	}
}

// claimTask attempts to atomically set started_at + ownership in the DB via the coordinator.
// Only one worker across the cluster can win. Returns true if this attempt won.
//
// FIX 4: Retries with exponential backoff on transient errors.
// If all retries fail, returns false (task is not executed).
func (w *WorkerServer) claimTask(task *pb.TaskRequest, attemptID string) bool {
	req := &pb.UpdateTaskStatusRequest{
		TaskId:    task.GetTaskId(),
		Status:    pb.TaskStatus_STARTED,
		StartedAt: time.Now().Unix(),
		WorkerId:  w.workerIDStr,
		AttemptId: attemptID,
	}

	for attempt, delay := range append([]time.Duration{0}, claimBackoffs...) {
		if attempt > 0 {
			time.Sleep(delay)
		}
		resp, err := w.updateStatus(req)
		if err != nil {
			log.Printf("STARTED RPC attempt %d failed for task %s: %v", attempt+1, task.GetTaskId(), err)
			continue
		}
		if resp.GetSuccess() {
			log.Printf("Claimed task=%s worker=%s attempt=%s", task.GetTaskId(), w.workerIDStr, attemptID)
		}
		return resp.GetSuccess()
	}

	log.Printf("STARTED failed after %d attempts for task %s — will not execute", len(claimBackoffs)+1, task.GetTaskId())
	return false
}

// updateTaskStatusWithRetry sends COMPLETE or FAILED to the coordinator with retries.
//
// FIX 4: Transient errors are retried. Persistent failures are logged with
// full context (task_id, worker_id, attempt_id) so they can be manually investigated.
// The reaper will eventually recover the task if the final status never lands.
func (w *WorkerServer) updateTaskStatusWithRetry(task *pb.TaskRequest, s pb.TaskStatus, attemptID string, errMsg string) {
	req := &pb.UpdateTaskStatusRequest{
		TaskId:    task.GetTaskId(),
		Status:    s,
		WorkerId:  w.workerIDStr,
		AttemptId: attemptID,
		LastError: errMsg,
	}
	now := time.Now().Unix()
	switch s {
	case pb.TaskStatus_COMPLETE:
		req.CompletedAt = now
	case pb.TaskStatus_FAILED:
		req.FailedAt = now
	}

	for attempt, delay := range append([]time.Duration{0}, claimBackoffs...) {
		if attempt > 0 {
			time.Sleep(delay)
		}
		resp, err := w.updateStatus(req)
		if err != nil {
			log.Printf("%s RPC attempt %d failed for task %s: %v", s, attempt+1, task.GetTaskId(), err)
			continue
		}
		if !resp.GetSuccess() {
			// Coordinator rejected the update (stale attempt or already terminal).
			log.Printf("%s rejected for task=%s attempt=%s (stale — coordinator already has a newer result)", s, task.GetTaskId(), attemptID)
		}
		return
	}

	log.Printf("CRITICAL: %s permanently failed for task=%s worker=%s attempt=%s — reaper will recover",
		s, task.GetTaskId(), w.workerIDStr, attemptID)
}

// processTask simulates task execution with a lease renewal goroutine.
// Returns context.Canceled if the worker shuts down or the lease is lost.
//
// FIX 5: Lease renewal goroutine sends LEASE_RENEW every leaseRenewalInterval
// so the reaper does not reclaim legitimately running tasks.
// If lease renewal fails, the task context is cancelled to abort execution.
func (w *WorkerServer) processTask(ctx context.Context, task *pb.TaskRequest, attemptID string) error {
	log.Printf("Processing task=%s worker=%s attempt=%s", task.GetTaskId(), w.workerIDStr, attemptID)
	start := time.Now()

	taskCtx, taskCancel := context.WithCancel(ctx)
	defer taskCancel()

	// Lease renewal: keep claim_expires_at fresh while the task runs.
	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		ticker := time.NewTicker(leaseRenewalInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				resp, err := w.updateStatus(&pb.UpdateTaskStatusRequest{
					TaskId:    task.GetTaskId(),
					Status:    pb.TaskStatus_LEASE_RENEW,
					WorkerId:  w.workerIDStr,
					AttemptId: attemptID,
				})
				if err != nil {
					log.Printf("Lease renewal RPC failed for task %s: %v", task.GetTaskId(), err)
					// Non-fatal: coordinator might be briefly unavailable.
				} else if !resp.GetSuccess() {
					// Lease was stolen by the reaper or another attempt — abort.
					log.Printf("Lease renewal rejected for task %s attempt %s — aborting execution", task.GetTaskId(), attemptID)
					taskCancel()
					return
				}
			case <-taskCtx.Done():
				return
			}
		}
	}()

	select {
	case <-time.After(taskProcessTime):
		log.Printf("Completed task=%s duration=%s", task.GetTaskId(), time.Since(start))
		return nil
	case <-taskCtx.Done():
		log.Printf("Task %s cancelled: %v", task.GetTaskId(), taskCtx.Err())
		return taskCtx.Err()
	}
}

// removeFromReceivedTasks removes a task from the tracking map after it reaches terminal state.
// FIX 15: prevents unbounded memory growth in long-running workers.
func (w *WorkerServer) removeFromReceivedTasks(taskID string) {
	w.ReceivedTasksMutex.Lock()
	delete(w.ReceivedTasks, taskID)
	w.ReceivedTasksMutex.Unlock()
}
