package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/Vkartik-3/Fault-Tolerant-Distributed-Job-Scheduler/pkg/common"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	maxRequestBodyBytes = 64 * 1024 // 64 KB — prevents huge payloads
	maxCommandLength    = 4096      // characters
)

// CommandRequest represents the structure of the request body.
type CommandRequest struct {
	Command     string `json:"command"`
	ScheduledAt string `json:"scheduled_at"` // RFC3339 / ISO 8601
}

// Task mirrors the full tasks table row, including all lifecycle and ownership columns.
type Task struct {
	Id             string
	Command        string
	ScheduledAt    pgtype.Timestamptz
	PickedAt       pgtype.Timestamptz
	StartedAt      pgtype.Timestamptz
	ClaimExpiresAt pgtype.Timestamptz
	CompletedAt    pgtype.Timestamptz
	FailedAt       pgtype.Timestamptz
	WorkerID       pgtype.Text
	AttemptID      pgtype.Text
	RetryCount     int
	LastError      pgtype.Text
}

// SchedulerServer represents an HTTP server that manages tasks.
type SchedulerServer struct {
	serverPort         string
	dbConnectionString string
	dbPool             *pgxpool.Pool
	ctx                context.Context
	cancel             context.CancelFunc
	httpServer         *http.Server
}

// NewServer creates and returns a new SchedulerServer.
func NewServer(port string, dbConnectionString string) *SchedulerServer {
	ctx, cancel := context.WithCancel(context.Background())
	return &SchedulerServer{
		serverPort:         port,
		dbConnectionString: dbConnectionString,
		ctx:                ctx,
		cancel:             cancel,
	}
}

// Start initializes and starts the SchedulerServer.
func (s *SchedulerServer) Start() error {
	var err error
	s.dbPool, err = common.ConnectToDatabase(s.ctx, s.dbConnectionString)
	if err != nil {
		return err
	}

	s.httpServer = &http.Server{
		Addr:              s.serverPort,
		Handler:           s.routes(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	log.Printf("Starting scheduler server on %s\n", s.serverPort)

	go func() {
		if err := s.httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("Server error: %s\n", err)
		}
	}()

	return s.awaitShutdown()
}

func (s *SchedulerServer) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/schedule", s.handleScheduleTask)
	mux.HandleFunc("/status", s.handleGetTaskStatus)
	mux.HandleFunc("/healthz", s.handleHealthz)
	return withRequestID(mux)
}

// handleHealthz returns 200 if the HTTP server is up and the DB is reachable.
func (s *SchedulerServer) handleHealthz(w http.ResponseWriter, r *http.Request) {
	if err := s.dbPool.Ping(r.Context()); err != nil {
		log.Printf("request_id=%s healthz: %v", requestID(r), err)
		http.Error(w, "db unreachable", http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Write([]byte(`{"status":"ok"}`))
}

// handleScheduleTask handles POST requests to schedule new tasks.
//
// FIX 10: Limits request body size, rejects empty/oversized commands,
// and validates scheduled_at.
//
// FIX 11: Parses scheduled_at in UTC and stores as UTC. The 30-second
// coordinator lookahead means tasks may be dispatched slightly before
// scheduled_at; this is intentional for low-latency dispatch.
func (s *SchedulerServer) handleScheduleTask(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "only POST is allowed", http.StatusMethodNotAllowed)
		return
	}

	// Prevent excessively large request bodies.
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBodyBytes)

	var commandReq CommandRequest
	if err := json.NewDecoder(r.Body).Decode(&commandReq); err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
			return
		}
		http.Error(w, "invalid request body: must be a JSON object", http.StatusBadRequest)
		return
	}

	// Validate command.
	if commandReq.Command == "" {
		http.Error(w, "command must not be empty", http.StatusBadRequest)
		return
	}
	// PostgreSQL TEXT cannot store NUL, so reject it here as a client error.
	if strings.ContainsRune(commandReq.Command, 0) {
		http.Error(w, "command must not contain NUL characters", http.StatusBadRequest)
		return
	}
	if len(commandReq.Command) > maxCommandLength {
		http.Error(w, fmt.Sprintf("command exceeds max length of %d characters", maxCommandLength), http.StatusBadRequest)
		return
	}

	// Validate and normalize scheduled_at to UTC.
	if commandReq.ScheduledAt == "" {
		http.Error(w, "scheduled_at is required (RFC3339 format)", http.StatusBadRequest)
		return
	}
	scheduledTime, err := time.Parse(time.RFC3339, commandReq.ScheduledAt)
	if err != nil {
		http.Error(w, "invalid scheduled_at: must be RFC3339 format (e.g. 2024-01-01T00:00:00Z)", http.StatusBadRequest)
		return
	}
	scheduledUTC := scheduledTime.UTC()

	taskId, err := s.insertTaskIntoDB(r.Context(), Task{
		Command:     commandReq.Command,
		ScheduledAt: pgtype.Timestamptz{Time: scheduledUTC, Valid: true},
	})
	if err != nil {
		writeInternalError(w, r, "schedule: insert task", err)
		return
	}

	log.Printf("Schedule: task_id=%s command=%q scheduled_at=%s", taskId, commandReq.Command, scheduledUTC.Format(time.RFC3339))

	response := struct {
		Command     string `json:"command"`
		ScheduledAt string `json:"scheduled_at"`
		TaskID      string `json:"task_id"`
	}{
		Command:     commandReq.Command,
		ScheduledAt: scheduledUTC.Format(time.RFC3339),
		TaskID:      taskId,
	}

	jsonResponse, err := json.Marshal(response)
	if err != nil {
		writeInternalError(w, r, "marshal response", err)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	w.Write(jsonResponse)
}

// handleGetTaskStatus returns the full lifecycle state of a task, including
// all ownership and timing columns stored in PostgreSQL.
//
// FIX 4: All new columns (claim_expires_at, worker_id, attempt_id, retry_count,
// last_error) are now surfaced so the /status response reflects the complete
// DB state and makes lifecycle claims defensible.
func (s *SchedulerServer) handleGetTaskStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "only GET is allowed", http.StatusMethodNotAllowed)
		return
	}

	taskID := r.URL.Query().Get("task_id")
	if taskID == "" {
		http.Error(w, "task_id is required", http.StatusBadRequest)
		return
	}

	if _, err := uuid.Parse(taskID); err != nil {
		http.Error(w, "task_id must be a UUID", http.StatusBadRequest)
		return
	}

	var task Task
	err := s.dbPool.QueryRow(r.Context(), `
		SELECT id, command,
		       scheduled_at, picked_at, started_at,
		       claim_expires_at, completed_at, failed_at,
		       worker_id, attempt_id, retry_count, last_error
		FROM tasks WHERE id = $1`,
		taskID,
	).Scan(
		&task.Id, &task.Command,
		&task.ScheduledAt, &task.PickedAt, &task.StartedAt,
		&task.ClaimExpiresAt, &task.CompletedAt, &task.FailedAt,
		&task.WorkerID, &task.AttemptID, &task.RetryCount, &task.LastError,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		http.Error(w, "task not found", http.StatusNotFound)
		return
	}
	if err != nil {
		writeInternalError(w, r, "status: query task", err)
		return
	}

	// Use *string so absent fields serialize as JSON null rather than omitted.
	type statusResponse struct {
		TaskID         string  `json:"task_id"`
		Command        string  `json:"command"`
		ScheduledAt    *string `json:"scheduled_at"`
		PickedAt       *string `json:"picked_at"`
		StartedAt      *string `json:"started_at"`
		ClaimExpiresAt *string `json:"claim_expires_at"`
		CompletedAt    *string `json:"completed_at"`
		FailedAt       *string `json:"failed_at"`
		WorkerID       *string `json:"worker_id"`
		AttemptID      *string `json:"attempt_id"`
		RetryCount     int     `json:"retry_count"`
		LastError      *string `json:"last_error"`
	}

	resp := statusResponse{
		TaskID:     task.Id,
		Command:    task.Command,
		RetryCount: task.RetryCount,
	}

	tsPtr := func(t pgtype.Timestamptz) *string {
		if !t.Valid {
			return nil
		}
		s := t.Time.UTC().Format(time.RFC3339)
		return &s
	}
	txtPtr := func(t pgtype.Text) *string {
		if !t.Valid {
			return nil
		}
		return &t.String
	}

	resp.ScheduledAt = tsPtr(task.ScheduledAt)
	resp.PickedAt = tsPtr(task.PickedAt)
	resp.StartedAt = tsPtr(task.StartedAt)
	resp.ClaimExpiresAt = tsPtr(task.ClaimExpiresAt)
	resp.CompletedAt = tsPtr(task.CompletedAt)
	resp.FailedAt = tsPtr(task.FailedAt)
	resp.WorkerID = txtPtr(task.WorkerID)
	resp.AttemptID = txtPtr(task.AttemptID)
	resp.LastError = txtPtr(task.LastError)

	jsonResponse, err := json.Marshal(resp)
	if err != nil {
		writeInternalError(w, r, "marshal response", err)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.Write(jsonResponse)
}

// insertTaskIntoDB inserts a new task and returns the generated UUID.
func (s *SchedulerServer) insertTaskIntoDB(ctx context.Context, task Task) (string, error) {
	var insertedId string
	err := s.dbPool.QueryRow(ctx,
		"INSERT INTO tasks (command, scheduled_at) VALUES ($1, $2) RETURNING id",
		task.Command,
		task.ScheduledAt.Time,
	).Scan(&insertedId)
	if err != nil {
		return "", err
	}
	return insertedId, nil
}

func (s *SchedulerServer) awaitShutdown() error {
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	<-stop
	return s.Stop()
}

// Stop finishes in-flight HTTP requests, then closes the database pool they use.
func (s *SchedulerServer) Stop() error {
	defer s.cancel()
	var err error
	if s.httpServer != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		err = s.httpServer.Shutdown(ctx)
	}
	if s.dbPool != nil {
		s.dbPool.Close()
	}
	log.Println("Scheduler server and database pool stopped")
	return err
}
