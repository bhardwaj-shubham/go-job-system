package queue

import (
	"fmt"
	"sync/atomic"
	"testing"
	"time"
)

func BenchmarkJobStoreClaimUpdate(b *testing.B) {
	const totalJobs = 4096
	jobs := make([]Job, totalJobs)

	for i := range totalJobs {
		jobs[i] = Job{
			ID:      fmt.Sprintf("job-%d", i),
			Payload: "payload",
		}
	}

	store := NewJobStore(jobs...)
	fixedNow := time.Unix(1_700_000_000, 0)
	store.now = func() time.Time { return fixedNow }

	var idx atomic.Uint64

	b.ReportAllocs()
	b.ResetTimer()

	b.RunParallel(func(pb *testing.PB) {
		workerID := "bench-worker"
		for pb.Next() {
			n := idx.Add(1)
			id := fmt.Sprintf("job-%d", n%totalJobs)

			store.mu.Lock()
			st, ok := store.jobs[id]
			if ok {
				st.Status = JobPending
				st.Owner = ""
				st.LeaseExpiresAt = time.Time{}
				store.jobs[id] = st
			}
			store.mu.Unlock()

			claimed, claimedOK := store.Claim(id, workerID, 30*time.Second)
			if claimedOK {
				_ = store.Complete(id, workerID, claimed.Token)
			}
		}
	})
}

func BenchmarkBackoff(b *testing.B) {
	repo := &PostgresJobRepository{
		retryConfig: RetryConfig{
			MaxAttempts:  5,
			InitialDelay: 100 * time.Millisecond,
			MaxDelay:     time.Second,
		},
	}

	b.ReportAllocs()
	b.ResetTimer()

	for i := range b.N {
		_ = repo.backoff((i % 5) + 1)
	}
}
