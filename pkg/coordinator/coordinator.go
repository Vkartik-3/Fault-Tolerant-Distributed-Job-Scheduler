package coordinator

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/Vkartik-3/Fault-Tolerant-Distributed-Job-Scheduler/pkg/grpcapi"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Vkartik-3/Fault-Tolerant-Distributed-Job-Scheduler/pkg/common"
)

const (
	shutdownTimeout  = 5 * time.Second
	defaultMaxMisses = 1
	scanInterval     = 10 * time.Second
	dispatchTimeout  = 5 * time.Second
	reaperInterval   = 1 * time.Minute
	defaultLeaseTTL  = 2 * time.Minute // initial claim_expires_at offset
	defaultScanBatch = 100
)

// stuckTaskTimeout is the default max lease TTL before the reaper can reclaim a task.
// Override with STUCK_TASK_TIMEOUT_MINUTES env var.
func getStuckTaskTimeout() time.Duration {
	if v := os.Getenv("STUCK_TASK_TIMEOUT_MINUTES"); v != "" {
		if mins, err := strconv.Atoi(v); err == nil && mins > 0 {
			return time.Duration(mins) * time.Minute
		}
	}
	return 5 * time.Minute
}

// scanBatchSize caps how many tasks the coordinator picks per scan cycle.
// Override with SCAN_BATCH_SIZE env var.
func getScanBatchSize() int {
	if v := os.Getenv("SCAN_BATCH_SIZE"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return defaultScanBatch
}

type CoordinatorServer struct {
	pb.UnimplementedCoordinatorServiceServer
	serverPort string
	listener   net.Listener
	grpcServer *grpc.Server
	httpServer *http.Server
	// workerPoolMutex guards both workerPool and workerPoolKeys. They must
	// always change together, so they share one lock.
	workerPoolMutex    sync.RWMutex
	workerPool         map[uint32]*workerInfo
	workerPoolKeys     []uint32
	maxHeartbeatMisses uint8
	heartbeatInterval  time.Duration
	roundRobinIndex    atomic.Uint32 // atomic: safe for concurrent getNextWorker calls
	scanMu             sync.Mutex    // prevents overlapping executeAllScheduledTasks runs
	dbConnectionString string
	dbPool             *pgxpool.Pool
	ctx                context.Context
	cancel             context.CancelFunc
	wg                 sync.WaitGroup
}

type workerInfo struct {
	heartbeatMisses     uint8
	address             string
	grpcConnection      *grpc.ClientConn
	workerServiceClient pb.WorkerServiceClient
}

// NewServer initializes and returns a new Server instance.
func NewServer(port string, dbConnectionString string) *CoordinatorServer {
	ctx, cancel := context.WithCancel(context.Background())
	return &CoordinatorServer{
		workerPool:         make(map[uint32]*workerInfo),
		maxHeartbeatMisses: defaultMaxMisses,
		heartbeatInterval:  common.DefaultHeartbeat,
		dbConnectionString: dbConnectionString,
		serverPort:         port,
		ctx:                ctx,
		cancel:             cancel,
	}
}

// Start connects to the database before accepting any RPC, because every
// UpdateTaskStatus handler needs the pool.
func (s *CoordinatorServer) Start() error {
	var err error
	s.dbPool, err = common.ConnectToDatabase(s.ctx, s.dbConnectionString)
	if err != nil {
		return err
	}

	s.startHealthServer()

	s.wg.Add(3)
	go s.manageWorkerPool()
	go s.scanDatabase()
	go s.reaperLoop()

	if err = s.startGRPCServer(); err != nil {
		return fmt.Errorf("gRPC server start failed: %w", err)
	}

	return s.awaitShutdown()
}

func (s *CoordinatorServer) startGRPCServer() error {
	var err error
	s.listener, err = net.Listen("tcp", s.serverPort)
	if err != nil {
		return err
	}

	log.Printf("Starting gRPC server on %s\n", s.serverPort)
	s.grpcServer = grpc.NewServer()
	pb.RegisterCoordinatorServiceServer(s.grpcServer, s)

	go func() {
		if err := s.grpcServer.Serve(s.listener); err != nil {
			log.Fatalf("gRPC server failed: %v", err)
		}
	}()

	return nil
}

// startHealthServer exposes GET /healthz for readiness checks.
// Uses :0 so the OS picks a free port — avoids conflicts when multiple
// coordinator instances run on the same machine (e.g., in tests).
func (s *CoordinatorServer) startHealthServer() {
	ln, err := net.Listen("tcp", ":0")
	if err != nil {
		log.Printf("Coordinator health server could not bind: %v (continuing without health endpoint)", err)
		return
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		if err := s.dbPool.Ping(r.Context()); err != nil {
			http.Error(w, "db unreachable", http.StatusServiceUnavailable)
			return
		}
		wc := s.WorkerCount()
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"status":"ok","workers":%d}`, wc)
	})
	s.httpServer = &http.Server{Handler: mux}
	go func() {
		if err := s.httpServer.Serve(ln); err != nil && err != http.ErrServerClosed {
			log.Printf("Coordinator health server error: %v", err)
		}
	}()
	log.Printf("Coordinator health endpoint on http://%s/healthz", ln.Addr())
}

func (s *CoordinatorServer) awaitShutdown() error {
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	<-stop
	return s.Stop()
}

// Stop gracefully shuts down the server.
func (s *CoordinatorServer) Stop() error {
	s.cancel()
	s.wg.Wait()

	s.workerPoolMutex.Lock()
	for _, worker := range s.workerPool {
		if worker.grpcConnection != nil {
			worker.grpcConnection.Close()
		}
	}
	s.workerPoolMutex.Unlock()

	if s.grpcServer != nil {
		stopped := make(chan struct{})
		go func() {
			s.grpcServer.GracefulStop()
			close(stopped)
		}()
		select {
		case <-stopped:
		case <-time.After(shutdownTimeout):
			log.Println("gRPC graceful stop timed out, forcing stop")
			s.grpcServer.Stop()
		}
	}

	if s.httpServer != nil {
		ctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		s.httpServer.Shutdown(ctx)
	}

	if s.dbPool != nil {
		s.dbPool.Close()
	}

	// grpcServer.Stop/GracefulStop already closed the listener.
	return nil
}

// SubmitTask is a direct ephemeral path that bypasses the DB.
// It is intentionally non-persistent and exists for direct testing only.
// For persistent scheduled execution, use the HTTP /schedule endpoint.
func (s *CoordinatorServer) SubmitTask(ctx context.Context, in *pb.ClientTaskRequest) (*pb.ClientTaskResponse, error) {
	data := in.GetData()
	taskId := uuid.New().String()
	task := &pb.TaskRequest{
		TaskId: taskId,
		Data:   data,
	}

	if err := s.submitTaskToWorker(task); err != nil {
		return nil, err
	}

	return &pb.ClientTaskResponse{
		Message: "Task submitted (ephemeral, non-persistent)",
		TaskId:  taskId,
	}, nil
}

func (s *CoordinatorServer) UpdateTaskStatus(ctx context.Context, req *pb.UpdateTaskStatusRequest) (*pb.UpdateTaskStatusResponse, error) {
	status := req.GetStatus()
	taskId := req.GetTaskId()
	workerID := req.GetWorkerId()
	attemptID := req.GetAttemptId()

	switch status {

	case pb.TaskStatus_STARTED:
		// Conditional claim: sets started_at, worker_id, attempt_id, and claim_expires_at.
		// Succeeds only if:
		//   - task has no terminal status yet, AND
		//   - either no prior claim exists (started_at IS NULL), OR the prior lease has expired.
		// This is the idempotency guard — exactly one attempt wins.
		// A repeat of the same worker+attempt also succeeds: the worker retries when
		// it does not receive our reply, and that attempt already owns the task.
		//
		// All timestamps come from the database clock. Leases are compared with
		// NOW(), so writing them from another machine's clock would let skew
		// expire a lease early or late.
		result, err := s.dbPool.Exec(ctx,
			`UPDATE tasks
			 SET picked_at        = COALESCE(picked_at, NOW()),
			     started_at       = NOW(),
			     worker_id        = $1,
			     attempt_id       = $2,
			     claim_expires_at = NOW() + make_interval(secs => $3)
			 WHERE id = $4
			   AND completed_at IS NULL
			   AND failed_at IS NULL
			   AND (started_at IS NULL
			        OR claim_expires_at < NOW()
			        OR (worker_id = $1 AND attempt_id = $2))`,
			workerID,
			attemptID,
			defaultLeaseTTL.Seconds(),
			taskId,
		)
		if err != nil {
			log.Printf("STARTED claim failed for task %s: %v", taskId, err)
			return nil, err
		}
		if result.RowsAffected() == 0 {
			log.Printf("STARTED rejected for task %s (already claimed by a live attempt)", taskId)
			return &pb.UpdateTaskStatusResponse{Success: false}, nil
		}
		log.Printf("STARTED task=%s worker=%s attempt=%s", taskId, workerID, attemptID)
		return &pb.UpdateTaskStatusResponse{Success: true}, nil

	case pb.TaskStatus_COMPLETE:
		// Guard: only the worker+attempt that holds the lease may complete the task.
		result, err := s.dbPool.Exec(ctx,
			`UPDATE tasks
			 SET completed_at = NOW()
			 WHERE id = $1
			   AND worker_id = $2
			   AND attempt_id = $3
			   AND completed_at IS NULL
			   AND failed_at IS NULL`,
			taskId,
			workerID,
			attemptID,
		)
		if err != nil {
			log.Printf("COMPLETE update failed for task %s: %v", taskId, err)
			return nil, err
		}
		if result.RowsAffected() == 0 {
			log.Printf("COMPLETE rejected for task %s attempt=%s (stale or already terminal)", taskId, attemptID)
			return &pb.UpdateTaskStatusResponse{Success: false}, nil
		}
		log.Printf("COMPLETE task=%s worker=%s attempt=%s", taskId, workerID, attemptID)
		return &pb.UpdateTaskStatusResponse{Success: true}, nil

	case pb.TaskStatus_FAILED:
		// Guard: same ownership check as COMPLETE.
		result, err := s.dbPool.Exec(ctx,
			`UPDATE tasks
			 SET failed_at  = NOW(),
			     last_error = $1
			 WHERE id = $2
			   AND worker_id = $3
			   AND attempt_id = $4
			   AND completed_at IS NULL
			   AND failed_at IS NULL`,
			req.GetLastError(),
			taskId,
			workerID,
			attemptID,
		)
		if err != nil {
			log.Printf("FAILED update failed for task %s: %v", taskId, err)
			return nil, err
		}
		if result.RowsAffected() == 0 {
			log.Printf("FAILED rejected for task %s attempt=%s (stale or already terminal)", taskId, attemptID)
			return &pb.UpdateTaskStatusResponse{Success: false}, nil
		}
		log.Printf("FAILED task=%s worker=%s attempt=%s error=%q", taskId, workerID, attemptID, req.GetLastError())
		return &pb.UpdateTaskStatusResponse{Success: true}, nil

	case pb.TaskStatus_LEASE_RENEW:
		// Heartbeat from the worker: extend claim_expires_at so the reaper does not reclaim
		// a legitimately running long task.
		result, err := s.dbPool.Exec(ctx,
			`UPDATE tasks
			 SET claim_expires_at = NOW() + make_interval(secs => $1)
			 WHERE id = $2
			   AND worker_id = $3
			   AND attempt_id = $4
			   AND completed_at IS NULL
			   AND failed_at IS NULL`,
			defaultLeaseTTL.Seconds(),
			taskId,
			workerID,
			attemptID,
		)
		if err != nil {
			log.Printf("LEASE_RENEW failed for task %s: %v", taskId, err)
			return nil, err
		}
		if result.RowsAffected() == 0 {
			// Lease was already stolen or task is terminal — worker should abort.
			return &pb.UpdateTaskStatusResponse{Success: false}, nil
		}
		return &pb.UpdateTaskStatusResponse{Success: true}, nil

	default:
		log.Println("Invalid Status in UpdateStatusRequest")
		return nil, errors.ErrUnsupported
	}
}

// WorkerCount returns the number of workers currently in the routing pool.
func (s *CoordinatorServer) WorkerCount() int {
	s.workerPoolMutex.RLock()
	defer s.workerPoolMutex.RUnlock()
	return len(s.workerPool)
}

// rebuildWorkerPoolKeysLocked refreshes the round-robin order after a
// membership change. The caller must hold workerPoolMutex for writing.
func (s *CoordinatorServer) rebuildWorkerPoolKeysLocked() {
	s.workerPoolKeys = make([]uint32, 0, len(s.workerPool))
	for k := range s.workerPool {
		s.workerPoolKeys = append(s.workerPoolKeys, k)
	}
}

func (s *CoordinatorServer) getNextWorker() *workerInfo {
	s.workerPoolMutex.RLock()
	defer s.workerPoolMutex.RUnlock()

	workerCount := uint32(len(s.workerPoolKeys))
	if workerCount == 0 {
		return nil
	}

	// Atomically increment so concurrent callers each get a distinct slot.
	index := s.roundRobinIndex.Add(1) - 1
	return s.workerPool[s.workerPoolKeys[index%workerCount]]
}

func (s *CoordinatorServer) submitTaskToWorker(task *pb.TaskRequest) error {
	worker := s.getNextWorker()
	if worker == nil {
		return errors.New("no workers available")
	}

	// Bounded timeout so one unresponsive worker cannot stall the entire dispatch loop.
	ctx, cancel := context.WithTimeout(context.Background(), dispatchTimeout)
	defer cancel()
	_, err := worker.workerServiceClient.SubmitTask(ctx, task)
	return err
}

func (s *CoordinatorServer) SendHeartbeat(ctx context.Context, in *pb.HeartbeatRequest) (*pb.HeartbeatResponse, error) {
	s.workerPoolMutex.Lock()
	defer s.workerPoolMutex.Unlock()

	workerID := in.GetWorkerId()

	if worker, ok := s.workerPool[workerID]; ok {
		worker.heartbeatMisses = 0
	} else {
		log.Println("Registering worker:", workerID)
		conn, err := grpc.Dial(in.GetAddress(), grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return nil, err
		}

		s.workerPool[workerID] = &workerInfo{
			address:             in.GetAddress(),
			grpcConnection:      conn,
			workerServiceClient: pb.NewWorkerServiceClient(conn),
		}

		s.rebuildWorkerPoolKeysLocked()

		log.Printf("Registered worker %d (total workers: %d)", workerID, len(s.workerPool))
	}

	return &pb.HeartbeatResponse{Acknowledged: true}, nil
}

// scanDatabase ticks every scanInterval and triggers a task dispatch cycle.
// TryLock prevents a slow dispatch cycle from stacking up concurrent ones.
func (s *CoordinatorServer) scanDatabase() {
	defer s.wg.Done()

	ticker := time.NewTicker(scanInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			if s.scanMu.TryLock() {
				s.wg.Add(1)
				go func() {
					defer s.wg.Done()
					defer s.scanMu.Unlock()
					s.executeAllScheduledTasks()
				}()
			} else {
				log.Println("Previous scan still in progress, skipping this cycle")
			}
		case <-s.ctx.Done():
			log.Println("Shutting down database scanner.")
			return
		}
	}
}

// executeAllScheduledTasks claims up to scanBatchSize due tasks in a short DB transaction,
// then dispatches them to workers outside that transaction.
//
// FIX 12: DB row locks are held only for the atomic claim UPDATE, not during the
// subsequent gRPC dispatch calls. This avoids holding a SQL transaction open
// while making slow network calls.
//
// FIX 13: LIMIT bounds memory usage and dispatch latency per cycle.
func (s *CoordinatorServer) executeAllScheduledTasks() {
	scanStart := time.Now()

	wc := s.WorkerCount()
	log.Printf("Scan cycle start: worker_count=%d", wc)

	batchSize := getScanBatchSize()
	ctx, cancel := context.WithTimeout(s.ctx, 30*time.Second)
	defer cancel()

	// Step 1: Atomically claim tasks (SET picked_at = NOW()) in a CTE.
	// The transaction commits immediately after this statement returns;
	// gRPC dispatch happens outside any transaction.
	//
	// 30-second lookahead: coordinator prefetches tasks scheduled up to 30s
	// in the future. Workers receive them immediately. This is intentional:
	// it reduces dispatch latency at the cost of up to 30s early execution.
	// Change to `<= NOW()` if exact execution time is required.
	rows, err := s.dbPool.Query(ctx, `
		WITH claimed AS (
			UPDATE tasks
			SET picked_at = NOW()
			WHERE id IN (
				SELECT id FROM tasks
				WHERE scheduled_at <= (NOW() + INTERVAL '30 seconds')
				  AND picked_at IS NULL
				  AND started_at IS NULL
				  AND completed_at IS NULL
				  AND failed_at IS NULL
				ORDER BY scheduled_at
				LIMIT $1
				FOR UPDATE SKIP LOCKED
			)
			RETURNING id, command
		)
		SELECT id, command FROM claimed
	`, batchSize)
	if err != nil {
		log.Printf("Scan: failed to claim tasks: %v", err)
		return
	}

	var tasks []*pb.TaskRequest
	for rows.Next() {
		var id, command string
		if err := rows.Scan(&id, &command); err != nil {
			log.Printf("Scan: failed to scan row: %v", err)
			continue
		}
		tasks = append(tasks, &pb.TaskRequest{TaskId: id, Data: command})
	}
	if err := rows.Err(); err != nil {
		log.Printf("Scan: row iteration error: %v", err)
	}
	rows.Close()

	log.Printf("Scan: claimed %d task(s) for dispatch", len(tasks))

	// Step 2: Dispatch claimed tasks to workers — no transaction held here.
	dispatched, failed := 0, 0
	for _, task := range tasks {
		dispatchStart := time.Now()
		if err := s.submitTaskToWorker(task); err != nil {
			log.Printf("Scan: dispatch failed for task %s: %v", task.GetTaskId(), err)
			s.releaseUndispatched(task.GetTaskId())
			failed++
			continue
		}
		log.Printf("Scan: dispatched task=%s latency=%s", task.GetTaskId(), time.Since(dispatchStart))
		dispatched++
	}

	log.Printf("Scan cycle done: claimed=%d dispatched=%d failed=%d duration=%s",
		len(tasks), dispatched, failed, time.Since(scanStart))
}

// releaseUndispatched returns a task to the queue after a failed dispatch so the
// next scan retries it. It uses its own timeout: the scan's context may already
// have expired, which is when many dispatches have just failed.
func (s *CoordinatorServer) releaseUndispatched(taskID string) {
	ctx, cancel := context.WithTimeout(context.Background(), dispatchTimeout)
	defer cancel()
	if _, err := s.dbPool.Exec(ctx,
		`UPDATE tasks SET picked_at = NULL WHERE id = $1 AND started_at IS NULL`,
		taskID,
	); err != nil {
		log.Printf("Scan: failed to reset picked_at for task %s: %v (reaper will recover)", taskID, err)
	}
}

// reaperLoop periodically reclaims tasks whose lease has expired without a terminal status.
// This handles coordinator/worker crash scenarios.
//
// FIX 1: Resets picked_at, started_at, worker_id, attempt_id, and claim_expires_at together
// so re-dispatched tasks can be claimed by a new attempt (STARTED uses IS NULL guard).
func (s *CoordinatorServer) reaperLoop() {
	defer s.wg.Done()

	ticker := time.NewTicker(reaperInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			s.recoverStuckTasks()
		case <-s.ctx.Done():
			log.Println("Shutting down reaper.")
			return
		}
	}
}

func (s *CoordinatorServer) recoverStuckTasks() {
	timeout := getStuckTaskTimeout()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// A task is stuck when its lease has expired, or when it was picked more than
	// timeout ago and no worker ever claimed it.
	// We reset all ownership fields so the task re-enters the dispatch queue cleanly.
	result, err := s.dbPool.Exec(ctx,
		`UPDATE tasks
		 SET picked_at        = NULL,
		     started_at       = NULL,
		     worker_id        = NULL,
		     attempt_id       = NULL,
		     claim_expires_at = NULL,
		     retry_count      = retry_count + 1
		 WHERE completed_at IS NULL
		   AND failed_at IS NULL
		   AND (
		       -- Reap tasks that were picked but never started (dispatch succeeded, worker died before STARTED)
		       (picked_at IS NOT NULL AND started_at IS NULL
		        AND picked_at < NOW() - make_interval(secs => $1))
		       OR
		       -- Reap tasks with an expired lease (worker died after STARTED)
		       (claim_expires_at IS NOT NULL AND claim_expires_at < NOW())
		   )`,
		timeout.Seconds(),
	)
	if err != nil {
		log.Printf("Reaper: failed to recover stuck tasks: %v", err)
		return
	}
	if n := result.RowsAffected(); n > 0 {
		log.Printf("Reaper: reset %d stuck task(s) for re-dispatch", n)
	}
}

func (s *CoordinatorServer) manageWorkerPool() {
	defer s.wg.Done()

	ticker := time.NewTicker(time.Duration(s.maxHeartbeatMisses) * s.heartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			s.removeInactiveWorkers()
		case <-s.ctx.Done():
			return
		}
	}
}

func (s *CoordinatorServer) removeInactiveWorkers() {
	s.workerPoolMutex.Lock()
	defer s.workerPoolMutex.Unlock()

	for workerID, worker := range s.workerPool {
		if worker.heartbeatMisses > s.maxHeartbeatMisses {
			log.Printf("Removing inactive worker: %d\n", workerID)
			worker.grpcConnection.Close()
			delete(s.workerPool, workerID)
			s.rebuildWorkerPoolKeysLocked()
		} else {
			worker.heartbeatMisses++
		}
	}

	log.Printf("Worker pool size after eviction check: %d", len(s.workerPool))
}
