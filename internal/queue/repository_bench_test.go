package queue

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

func setupBenchPool(b *testing.B) *pgxpool.Pool {
	b.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	pool, err := OpenDB(ctx)
	if err != nil {
		b.Fatalf("connect to database: %v", err)
	}

	b.Cleanup(func() {
		pool.Close()
	})

	return pool
}

func seedBenchJobs(b *testing.B, repo *PostgresJobRepository, prefix string, count int) {
	b.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	for i := range count {
		job := Job{
			ID:      fmt.Sprintf("%s-%08d", prefix, i),
			Payload: `{"task":"benchmark"}`,
		}
		if err := repo.CreateJob(ctx, job); err != nil {
			b.Fatalf("seed job %s: %v", job.ID, err)
		}
	}
}

func cleanupBenchJobs(b *testing.B, pool *pgxpool.Pool, prefix string) {
	b.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	if _, err := pool.Exec(ctx, "DELETE FROM jobs WHERE id LIKE $1", prefix+"-%"); err != nil {
		b.Errorf("cleanup bench jobs (%s): %v", prefix, err)
	}
}

type benchmarkFailure struct {
	once sync.Once
	err  error
}

func (f *benchmarkFailure) set(err error) {
	f.once.Do(func() {
		f.err = err
	})
}

func BenchmarkClaimNextJob(b *testing.B) {
	ctx := context.Background()
	pool := setupBenchPool(b)
	repo := NewPostgresJobRepository(pool)

	prefix := fmt.Sprintf("bench-claim-%d", time.Now().UnixNano())
	seedBenchJobs(b, repo, prefix, b.N)
	b.Cleanup(func() { cleanupBenchJobs(b, pool, prefix) })

	var workerSeq atomic.Uint64
	var claimed atomic.Uint64
	var failure benchmarkFailure

	b.ReportAllocs()
	b.ResetTimer()

	b.RunParallel(func(pb *testing.PB) {
		workerID := fmt.Sprintf("worker-%d", workerSeq.Add(1))

		for pb.Next() {
			_, ok, err := repo.ClaimNextJob(ctx, workerID, 30*time.Second)
			if err != nil {
				failure.set(fmt.Errorf("ClaimNextJob: %w", err))
				return
			}
			if !ok {
				failure.set(fmt.Errorf("ClaimNextJob: no eligible job"))
				return
			}

			claimed.Add(1)
		}
	})

	b.StopTimer()

	if err := failure.err; err != nil {
		b.Fatal(err)
	}

	if got := claimed.Load(); got != uint64(b.N) {
		b.Fatalf("claimed jobs = %d, want %d", got, b.N)
	}

	if elapsed := b.Elapsed().Seconds(); elapsed > 0 {
		b.ReportMetric(float64(claimed.Load())/elapsed, "claimed_jobs/s")
	}
}

func BenchmarkCompleteJob(b *testing.B) {
	ctx := context.Background()
	pool := setupBenchPool(b)
	repo := NewPostgresJobRepository(pool)

	prefix := fmt.Sprintf("bench-complete-%d", time.Now().UnixNano())
	total := b.N
	seedBenchJobs(b, repo, prefix, total)
	b.Cleanup(func() { cleanupBenchJobs(b, pool, prefix) })

	type workItem struct {
		id    string
		owner string
		token int64
	}

	items := make([]workItem, 0, total)
	for i := range total {
		jobID := fmt.Sprintf("%s-%08d", prefix, i)
		owner := fmt.Sprintf("worker-%d", i%16)
		claimed, ok, err := repo.ClaimJob(ctx, jobID, owner, 30*time.Second)

		if err != nil {
			b.Fatalf("pre-claim %s: %v", jobID, err)
		}
		if !ok {
			b.Fatalf("expected to claim %s", jobID)
		}
		items = append(items, workItem{
			id:    claimed.Job.ID,
			owner: claimed.Owner,
			token: claimed.FencingToken,
		})
	}

	var idx atomic.Uint64
	var completed atomic.Uint64
	var failure benchmarkFailure

	b.ReportAllocs()
	b.ResetTimer()

	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			i := int(idx.Add(1) - 1)
			item := items[i]

			ok, err := repo.CompleteJob(
				ctx,
				item.id,
				item.owner,
				item.token,
				"ok",
			)
			if err != nil {
				failure.set(fmt.Errorf("CompleteJob %s: %w", item.id, err))
				return
			}
			if !ok {
				failure.set(fmt.Errorf("CompleteJob %s: job was not completed", item.id))
				return
			}

			completed.Add(1)
		}
	})

	b.StopTimer()

	if err := failure.err; err != nil {
		b.Fatal(err)
	}

	if got := completed.Load(); got != uint64(b.N) {
		b.Fatalf("completed jobs = %d, want %d", got, b.N)
	}

	if elapsed := b.Elapsed().Seconds(); elapsed > 0 {
		b.ReportMetric(float64(completed.Load())/elapsed, "completed_jobs/s")
	}
}

func BenchmarkClaimAndComplete(b *testing.B) {
	ctx := context.Background()
	pool := setupBenchPool(b)
	repo := NewPostgresJobRepository(pool)

	prefix := fmt.Sprintf("bench-cycle-%d", time.Now().UnixNano())
	seedBenchJobs(b, repo, prefix, b.N)
	b.Cleanup(func() { cleanupBenchJobs(b, pool, prefix) })

	var workerSeq atomic.Uint64
	var completed atomic.Uint64
	var failure benchmarkFailure

	b.ReportAllocs()
	b.ResetTimer()

	b.RunParallel(func(pb *testing.PB) {
		workerID := fmt.Sprintf("worker-%d", workerSeq.Add(1))

		for pb.Next() {
			claimed, ok, err := repo.ClaimNextJob(ctx, workerID, 30*time.Second)
			if err != nil {
				failure.set(fmt.Errorf("ClaimNextJob: %w", err))
				return
			}
			if !ok {
				failure.set(fmt.Errorf("ClaimNextJob: no eligible job"))
				return
			}

			done, err := repo.CompleteJob(
				ctx,
				claimed.Job.ID,
				workerID,
				claimed.FencingToken,
				"ok",
			)
			if err != nil {
				failure.set(fmt.Errorf("CompleteJob: %w", err))
				return
			}
			if !done {
				failure.set(fmt.Errorf("CompleteJob: job %s was not completed", claimed.Job.ID))
				return
			}

			completed.Add(1)
		}
	})

	b.StopTimer()

	if err := failure.err; err != nil {
		b.Fatal(err)
	}

	if got := completed.Load(); got != uint64(b.N) {
		b.Fatalf("completed jobs = %d, want %d", got, b.N)
	}

	if elapsed := b.Elapsed().Seconds(); elapsed > 0 {
		b.ReportMetric(float64(completed.Load())/elapsed, "completed_jobs/s")
	}
}
