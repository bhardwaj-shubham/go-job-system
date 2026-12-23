package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"go-job-system/internal/queue"
)

func runPostgresWorkerDemo(
	ctx context.Context,
	pool *pgxpool.Pool,
	repo *queue.PostgresJobRepository,
	demoID int64,
	jobCount int,
) error {
	runCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	workerErrors := make(chan error, 3)

	for i := 1; i <= 3; i++ {
		worker := &queue.Worker{
			ID:            fmt.Sprintf("Worker-%d", i),
			Repo:          repo,
			LeaseDuration: 5 * time.Second,
			PollInterval:  100 * time.Millisecond,
			Logf:          log.Printf,
		}

		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := worker.Run(runCtx); err != nil &&
				!errors.Is(err, context.Canceled) &&
				!errors.Is(err, context.DeadlineExceeded) {
				workerErrors <- err
			}
		}()
	}

	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	pattern := fmt.Sprintf("demo-%d-%%", demoID)

	for {
		var completed int

		err := pool.QueryRow(
			runCtx,
			`SELECT COUNT(*)
			 FROM jobs
			 WHERE id LIKE $1
			 AND status = $2`,
			pattern,
			queue.JobCompleted,
		).Scan(&completed)
		if err != nil {
			cancel()
			wg.Wait()
			return fmt.Errorf("check demo job completion: %w", err)
		}

		if completed == jobCount {
			log.Printf("All %d demo jobs completed", jobCount)
			break
		}

		select {
		case err := <-workerErrors:
			cancel()
			wg.Wait()
			return err
		case <-ticker.C:
		case <-runCtx.Done():
			cancel()
			wg.Wait()
			return fmt.Errorf(
				"timed out writing for jobs: %d/%d completed",
				completed,
				jobCount,
			)
		}
	}

	cancel()
	wg.Wait()
	return nil
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	pool, err := queue.OpenDB(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()

	log.Println("Successfully connected to PostgreSQL")

	var databaseName string
	if err := pool.QueryRow(ctx, "SELECT current_database()").Scan(&databaseName); err != nil {
		log.Fatal(err)
	}
	log.Printf("Connected database: %s", databaseName)

	repo := queue.NewPostgresJobRepository(pool)

	const jobCount = 6
	demoID := time.Now().UnixNano()

	for i := 1; i <= jobCount; i++ {
		job := queue.Job{
			ID:      fmt.Sprintf("demo-%d-%d", demoID, i),
			Payload: fmt.Sprintf("task-%d", i),
		}

		if err := repo.CreateJob(ctx, job); err != nil {
			log.Fatalf("create job %s: %v", job.ID, err)
		}

		log.Printf("Created job %s", job.ID)
	}

	if err := runPostgresWorkerDemo(context.Background(), pool, repo, demoID, jobCount); err != nil {
		log.Fatal(err)
	}
}
