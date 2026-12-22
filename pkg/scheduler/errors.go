package scheduler

import (
	"context"
	"encoding/json"
	"log"
	"net/http"

	"github.com/google/uuid"
)

const requestIDHeader = "X-Request-ID"

type requestIDKey struct{}

// withRequestID gives every request a server-generated ID and returns it in a
// response header, so a client report can be matched to a log line.
func withRequestID(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := uuid.New().String()
		w.Header().Set(requestIDHeader, id)
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), requestIDKey{}, id)))
	})
}

func requestID(r *http.Request) string {
	id, _ := r.Context().Value(requestIDKey{}).(string)
	return id
}

// writeInternalError logs the real cause and sends the client only a generic
// message and the request ID. Database errors can expose schema details.
func writeInternalError(w http.ResponseWriter, r *http.Request, op string, err error) {
	id := requestID(r)
	log.Printf("request_id=%s %s: %v", id, op, err)

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusInternalServerError)
	json.NewEncoder(w).Encode(map[string]string{
		"error":      "internal server error",
		"request_id": id,
	})
}
