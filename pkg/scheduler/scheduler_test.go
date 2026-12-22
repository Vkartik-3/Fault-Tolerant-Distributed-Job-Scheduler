package scheduler

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Vkartik-3/Fault-Tolerant-Distributed-Job-Scheduler/internal/testdb"
)

func newTestScheduler(t *testing.T) *SchedulerServer {
	t.Helper()
	s := NewServer(":0", testdb.New(t))
	pool, err := pgxpool.New(context.Background(), s.dbConnectionString)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	s.dbPool = pool
	return s
}

func do(s *SchedulerServer, method, target, body string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	s.routes().ServeHTTP(rec, httptest.NewRequest(method, target, strings.NewReader(body)))
	return rec
}

func TestDatabaseErrorsAreNotReturnedToClients(t *testing.T) {
	s := newTestScheduler(t)
	if _, err := s.dbPool.Exec(context.Background(), "DROP TABLE tasks"); err != nil {
		t.Fatal(err)
	}

	for name, rec := range map[string]*httptest.ResponseRecorder{
		"schedule": do(s, http.MethodPost, "/schedule", `{"command":"x","scheduled_at":"2024-01-01T00:00:00Z"}`),
		"status":   do(s, http.MethodGet, "/status?task_id="+uuid.NewString(), ""),
	} {
		if rec.Code != http.StatusInternalServerError {
			t.Errorf("%s: status %d, want 500", name, rec.Code)
		}
		var body map[string]string
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatalf("%s: body %q is not JSON: %v", name, rec.Body, err)
		}
		if len(body) != 2 || body["error"] != "internal server error" {
			t.Errorf("%s: unexpected body %v", name, body)
		}
		if body["request_id"] == "" || body["request_id"] != rec.Header().Get("X-Request-ID") {
			t.Errorf("%s: request_id %q does not match header %q", name, body["request_id"], rec.Header().Get("X-Request-ID"))
		}
	}
}

func TestClientErrorStatuses(t *testing.T) {
	s := newTestScheduler(t)
	big := `{"command":"` + strings.Repeat("a", maxRequestBodyBytes) + `","scheduled_at":"2024-01-01T00:00:00Z"}`
	long := `{"command":"` + strings.Repeat("a", maxCommandLength+1) + `","scheduled_at":"2024-01-01T00:00:00Z"}`

	for _, tc := range []struct {
		name, method, target, body string
		want                       int
	}{
		{"malformed task id", http.MethodGet, "/status?task_id=nope", "", http.StatusBadRequest},
		{"unknown task id", http.MethodGet, "/status?task_id=" + uuid.NewString(), "", http.StatusNotFound},
		{"missing task id", http.MethodGet, "/status", "", http.StatusBadRequest},
		{"malformed json", http.MethodPost, "/schedule", "{", http.StatusBadRequest},
		{"NUL in command", http.MethodPost, "/schedule", `{"command":"a\u0000b","scheduled_at":"2024-01-01T00:00:00Z"}`, http.StatusBadRequest},
		{"command too long", http.MethodPost, "/schedule", long, http.StatusBadRequest},
		{"body too large", http.MethodPost, "/schedule", big, http.StatusRequestEntityTooLarge},
		{"wrong method", http.MethodGet, "/schedule", "", http.StatusMethodNotAllowed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if rec := do(s, tc.method, tc.target, tc.body); rec.Code != tc.want {
				t.Errorf("status %d, want %d (body %q)", rec.Code, tc.want, rec.Body)
			}
		})
	}
}
