package coordinator

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"

	"github.com/Vkartik-3/Fault-Tolerant-Distributed-Job-Scheduler/internal/testdb"
	pb "github.com/Vkartik-3/Fault-Tolerant-Distributed-Job-Scheduler/pkg/grpcapi"
)

func newTestCoordinator(t *testing.T, dsn string) *CoordinatorServer {
	t.Helper()
	s := NewServer(":0", dsn)
	pool, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	s.dbPool = pool
	return s
}

func insertTask(t *testing.T, s *CoordinatorServer) string {
	t.Helper()
	var id string
	if err := s.dbPool.QueryRow(context.Background(),
		`INSERT INTO tasks (command, scheduled_at) VALUES ('x', NOW()) RETURNING id`).Scan(&id); err != nil {
		t.Fatal(err)
	}
	return id
}

func execSQL(t *testing.T, s *CoordinatorServer, sql string, args ...any) {
	t.Helper()
	if _, err := s.dbPool.Exec(context.Background(), sql, args...); err != nil {
		t.Fatal(err)
	}
}

// check reports whether a boolean SQL expression holds for the task row.
func check(t *testing.T, s *CoordinatorServer, id, expr string) {
	t.Helper()
	var ok *bool
	if err := s.dbPool.QueryRow(context.Background(), `SELECT (`+expr+`) FROM tasks WHERE id = $1`, id).Scan(&ok); err != nil {
		t.Fatal(err)
	}
	if ok == nil || !*ok {
		t.Errorf("task %s: expected %s", id, expr)
	}
}

func update(t *testing.T, s *CoordinatorServer, id string, st pb.TaskStatus, worker, attempt string) bool {
	t.Helper()
	resp, err := s.UpdateTaskStatus(context.Background(), &pb.UpdateTaskStatusRequest{
		TaskId: id, Status: st, WorkerId: worker, AttemptId: attempt, LastError: "boom",
		// A worker clock that is badly wrong must not reach the database.
		StartedAt: 1, CompletedAt: 1, FailedAt: 1,
	})
	if err != nil {
		t.Fatalf("%s: %v", st, err)
	}
	return resp.GetSuccess()
}

func TestOnlyOneAttemptCanClaim(t *testing.T) {
	s := newTestCoordinator(t, testdb.New(t))
	id := insertTask(t, s)

	var wg sync.WaitGroup
	wins := make(chan string, 20)
	for i := 0; i < 20; i++ {
		attempt := string(rune('a' + i))
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, err := s.UpdateTaskStatus(context.Background(), &pb.UpdateTaskStatusRequest{
				TaskId: id, Status: pb.TaskStatus_STARTED, WorkerId: "w", AttemptId: attempt})
			if err != nil {
				t.Error(err)
			} else if resp.GetSuccess() {
				wins <- attempt
			}
		}()
	}
	wg.Wait()
	if len(wins) != 1 {
		t.Errorf("%d attempts claimed the task, want exactly 1", len(wins))
	}
}

// If the coordinator commits a claim but the reply is lost, the worker retries
// with the same attempt ID. Rejecting that would strand the task until reaped.
func TestClaimRetryBySameAttemptSucceeds(t *testing.T) {
	s := newTestCoordinator(t, testdb.New(t))
	id := insertTask(t, s)
	if !update(t, s, id, pb.TaskStatus_STARTED, "w1", "a1") {
		t.Fatal("first claim rejected")
	}
	if !update(t, s, id, pb.TaskStatus_STARTED, "w1", "a1") {
		t.Error("retry by the owning attempt was rejected")
	}
	if update(t, s, id, pb.TaskStatus_STARTED, "w1", "a2") {
		t.Error("a different attempt took a live lease")
	}
}

func TestStaleAttemptCannotWrite(t *testing.T) {
	s := newTestCoordinator(t, testdb.New(t))
	id := insertTask(t, s)
	update(t, s, id, pb.TaskStatus_STARTED, "w1", "a1")
	execSQL(t, s, `UPDATE tasks SET claim_expires_at = NOW() - INTERVAL '1 second'`)
	s.recoverStuckTasks()
	if !update(t, s, id, pb.TaskStatus_STARTED, "w2", "a2") {
		t.Fatal("new attempt could not claim the reaped task")
	}

	for _, st := range []pb.TaskStatus{pb.TaskStatus_COMPLETE, pb.TaskStatus_FAILED, pb.TaskStatus_LEASE_RENEW} {
		if update(t, s, id, st, "w1", "a1") {
			t.Errorf("stale attempt was allowed to send %s", st)
		}
	}
	if !update(t, s, id, pb.TaskStatus_COMPLETE, "w2", "a2") {
		t.Error("owner could not complete the task")
	}
	check(t, s, id, "completed_at IS NOT NULL AND failed_at IS NULL AND worker_id = 'w2' AND retry_count = 1")
}

func TestTimestampsUseDatabaseClock(t *testing.T) {
	s := newTestCoordinator(t, testdb.New(t))
	done, failed := insertTask(t, s), insertTask(t, s)
	for _, id := range []string{done, failed} {
		update(t, s, id, pb.TaskStatus_STARTED, "w", "a")
		check(t, s, id, "started_at > NOW() - INTERVAL '1 minute' AND claim_expires_at BETWEEN NOW() + INTERVAL '1 minute' AND NOW() + INTERVAL '2 minutes'")
	}
	update(t, s, done, pb.TaskStatus_COMPLETE, "w", "a")
	update(t, s, failed, pb.TaskStatus_FAILED, "w", "a")
	check(t, s, done, "completed_at >= started_at")
	check(t, s, failed, "failed_at >= started_at AND last_error = 'boom'")
}

func TestReaperRecoversOnlyStuckTasks(t *testing.T) {
	s := newTestCoordinator(t, testdb.New(t))
	expired, live, neverStarted, justPicked := insertTask(t, s), insertTask(t, s), insertTask(t, s), insertTask(t, s)
	for _, id := range []string{expired, live} {
		update(t, s, id, pb.TaskStatus_STARTED, "w", "a")
	}
	execSQL(t, s, `UPDATE tasks SET claim_expires_at = NOW() - INTERVAL '1 second' WHERE id = $1`, expired)
	execSQL(t, s, `UPDATE tasks SET picked_at = NOW() - INTERVAL '6 minutes' WHERE id = $1`, neverStarted)
	execSQL(t, s, `UPDATE tasks SET picked_at = NOW() WHERE id = $1`, justPicked)

	s.recoverStuckTasks()

	const reset = "picked_at IS NULL AND started_at IS NULL AND worker_id IS NULL AND attempt_id IS NULL AND claim_expires_at IS NULL AND retry_count = 1"
	check(t, s, expired, reset)
	check(t, s, neverStarted, reset)
	check(t, s, live, "started_at IS NOT NULL AND attempt_id = 'a' AND retry_count = 0")
	check(t, s, justPicked, "picked_at IS NOT NULL AND retry_count = 0")
}

func TestLeaseRenewalKeepsTaskFromReaper(t *testing.T) {
	s := newTestCoordinator(t, testdb.New(t))
	id := insertTask(t, s)
	update(t, s, id, pb.TaskStatus_STARTED, "w", "a")
	execSQL(t, s, `UPDATE tasks SET claim_expires_at = NOW() + INTERVAL '1 second'`)
	if !update(t, s, id, pb.TaskStatus_LEASE_RENEW, "w", "a") {
		t.Fatal("owner could not renew")
	}
	time.Sleep(1200 * time.Millisecond)
	s.recoverStuckTasks()
	check(t, s, id, "retry_count = 0 AND attempt_id = 'a'")
}

// fakeWorker records every task dispatched to it.
type fakeWorker struct {
	pb.UnimplementedWorkerServiceServer
	mu   sync.Mutex
	seen map[string]int
}

func (f *fakeWorker) SubmitTask(_ context.Context, r *pb.TaskRequest) (*pb.TaskResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.seen[r.GetTaskId()]++
	return &pb.TaskResponse{Success: true}, nil
}

func startFakeWorker(t *testing.T) (*fakeWorker, string) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	f := &fakeWorker{seen: map[string]int{}}
	srv := grpc.NewServer()
	pb.RegisterWorkerServiceServer(srv, f)
	go srv.Serve(ln)
	t.Cleanup(srv.Stop)
	return f, ln.Addr().String()
}

func addWorker(t *testing.T, s *CoordinatorServer, addr string) {
	t.Helper()
	if _, err := s.SendHeartbeat(context.Background(), &pb.HeartbeatRequest{WorkerId: 1, Address: addr}); err != nil {
		t.Fatal(err)
	}
}

// Two coordinators scanning at once must split the work, never share it.
func TestConcurrentScansDispatchEachTaskOnce(t *testing.T) {
	dsn := testdb.New(t)
	f, addr := startFakeWorker(t)
	a, b := newTestCoordinator(t, dsn), newTestCoordinator(t, dsn)
	addWorker(t, a, addr)
	addWorker(t, b, addr)
	const n = 150
	for i := 0; i < n; i++ {
		insertTask(t, a)
	}

	var wg sync.WaitGroup
	for _, s := range []*CoordinatorServer{a, b, a, b} {
		wg.Add(1)
		go func() { defer wg.Done(); s.executeAllScheduledTasks() }()
	}
	wg.Wait()

	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.seen) != n {
		t.Errorf("dispatched %d distinct tasks, want %d", len(f.seen), n)
	}
	for id, c := range f.seen {
		if c != 1 {
			t.Errorf("task %s dispatched %d times", id, c)
		}
	}
}

// A task can start with picked_at NULL if the reaper resets it while it is still
// queued on a live worker. It must not be picked again while running or after.
func TestScanSkipsStartedAndFinishedTasks(t *testing.T) {
	s := newTestCoordinator(t, testdb.New(t))
	f, addr := startFakeWorker(t)
	addWorker(t, s, addr)
	running, done := insertTask(t, s), insertTask(t, s)
	update(t, s, running, pb.TaskStatus_STARTED, "w", "a")
	update(t, s, done, pb.TaskStatus_STARTED, "w", "a")
	update(t, s, done, pb.TaskStatus_COMPLETE, "w", "a")
	check(t, s, running, "picked_at IS NOT NULL") // the claim fills it in
	execSQL(t, s, `UPDATE tasks SET picked_at = NULL`)

	s.executeAllScheduledTasks()

	if len(f.seen) != 0 {
		t.Errorf("scanner dispatched started or finished tasks: %v", f.seen)
	}
}

func TestFailedDispatchReturnsTaskToQueue(t *testing.T) {
	s := newTestCoordinator(t, testdb.New(t)) // no workers registered
	id := insertTask(t, s)
	s.executeAllScheduledTasks()
	check(t, s, id, "picked_at IS NULL AND retry_count = 0")
}
