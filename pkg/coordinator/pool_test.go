package coordinator

import (
	"context"
	"fmt"
	"sync"
	"testing"

	pb "github.com/Vkartik-3/Fault-Tolerant-Distributed-Job-Scheduler/pkg/grpcapi"
)

func register(t *testing.T, s *CoordinatorServer, id uint32) {
	t.Helper()
	_, err := s.SendHeartbeat(context.Background(), &pb.HeartbeatRequest{
		WorkerId: id, Address: fmt.Sprintf("127.0.0.1:%d", 20000+id),
	})
	if err != nil {
		t.Errorf("heartbeat for worker %d: %v", id, err)
	}
}

// Worker selection, registration and eviction run on different goroutines in
// production. Run with -race: this fails if they do not share one lock.
func TestWorkerPoolConcurrentAccess(t *testing.T) {
	s := NewServer(":0", "")
	const iterations = 300

	var writers, readers sync.WaitGroup
	write := func(f func(i int)) {
		writers.Add(1)
		go func() {
			defer writers.Done()
			for i := 0; i < iterations; i++ {
				f(i)
			}
		}()
	}

	// Readers keep selecting workers for as long as the pool is changing.
	done := make(chan struct{})
	for r := 0; r < 4; r++ {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for {
				select {
				case <-done:
					return
				default:
					s.getNextWorker()
				}
			}
		}()
	}

	// Always-new IDs that never heartbeat again, so the pool gains and loses
	// members for the whole test instead of settling after the first few calls.
	write(func(i int) { register(t, s, uint32(i)) })
	write(func(i int) { register(t, s, uint32(1000+i)) })
	write(func(int) { s.removeInactiveWorkers() })

	writers.Wait()
	close(done)
	readers.Wait()
}
