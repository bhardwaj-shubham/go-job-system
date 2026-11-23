package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"
)

type Job struct {
	ID      string
	Payload string
}

type JobResult struct {
	JobID  string
	Output string
}

func processJob(ctx context.Context, job Job) (JobResult, error) {
	ctx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()

	select {
	case <-ctx.Done():
		return JobResult{}, ctx.Err()
	case <-time.After(50 * time.Millisecond):
		return JobResult{
			JobID:  job.ID,
			Output: "processed: " + job.Payload,
		}, nil
	}
}

func runWorkerPool(ctx context.Context, workerCount, queueCapacity, jobCount int) {
	jobs := make(chan Job, queueCapacity)
	var wg sync.WaitGroup

	worker := func(id int) {
		defer wg.Done()

		for {
			select {
			case <-ctx.Done():
				fmt.Printf("Worker %d exiting: %v\n", id, ctx.Err())
				return

			case job, ok := <-jobs:
				if !ok {
					fmt.Printf("Channel is closed or drained, worker exiting!\n")
					return
				}

				if err := ctx.Err(); err != nil {
					fmt.Printf("Worker %d discarding job %s: %v\n",
						id, job.ID, err)
					return
				}

				fmt.Printf("Worker %d started job %s\n", id, job.ID)

				result, err := processJob(ctx, job)
				if err != nil {
					fmt.Printf("Worker %d failed job %s: %v\n", id, job.ID, err)
					continue
				}

				fmt.Printf("Worker %d completed job %s: %s\n", id, result.JobID, result.Output)
			}
		}
	}

	wg.Add(workerCount)
	for i := 1; i <= workerCount; i++ {
		go worker(i)
	}

submitJobLoop:
	for i := 1; i <= jobCount; i++ {
		job := Job{
			ID:      fmt.Sprintf("job-%d", i),
			Payload: fmt.Sprintf("task-%d", i),
		}

		start := time.Now()

		select {
		case jobs <- job:
			elapsed := time.Since(start)
			fmt.Printf("Producer submitted %s (send blocked for %v)\n", job.ID, elapsed)

		case <-ctx.Done():
			fmt.Printf("Producer stopping: %v\n", ctx.Err())
			break submitJobLoop
		}

	}

	close(jobs)
	wg.Wait()

	fmt.Println("Main: all workers finished")
}

func runPostgresWorkerDemo(
	repo *PostgresJobRepository,
	demoID int64,
) error {
	ctx, cancel := context.WithTimeout(
		context.Background(),
		10*time.Second,
	)
	defer cancel()

	var wg sync.WaitGroup
	workerErrors := make(chan error, 3)

	for i := 1; i <= 3; i++ {
		worker := &Worker{
			ID:            fmt.Sprintf("worker-%d", i),
			Repo:          repo,
			LeaseDuration: 5 * time.Second,
			PollInterval:  100 * time.Millisecond,
		}

		wg.Go(func() {
			if err := worker.Run(ctx); err != nil &&
				!errors.Is(err, context.Canceled) &&
				!errors.Is(err, context.DeadlineExceeded) {
				workerErrors <- err
			}
		})
	}

	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	pattern := fmt.Sprintf("demo-%d-%%", demoID)

	for {
		var completed int

		err := repo.pool.QueryRow(
			ctx,
			`SELECT COUNT(*)
			 FROM jobs
			 WHERE id LIKE $1
			 AND status = 'COMPLETED'`,
			pattern,
		).Scan(&completed)

		if err != nil {
			cancel()
			wg.Wait()
			return fmt.Errorf("check demo job completion: %w", err)
		}

		if completed == 6 {
			fmt.Println("All demo jobs completed")
			break
		}

		select {
		case err := <-workerErrors:
			cancel()
			wg.Wait()
			return err
		case <-ticker.C:
		case <-ctx.Done():
			cancel()
			wg.Wait()
			return fmt.Errorf(
				"timed out waiting for jobs: %d/6 completed",
				completed,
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

	// go func() {
	// 	time.Sleep(75 * time.Millisecond)
	// 	cancel()
	// }()
	//
	// runWorkerPool(ctx, 2, 1, 6)

	pool, err := openDB(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()

	fmt.Println("Successfully connected to PostgreSQL")

	var databaseName string

	err = pool.QueryRow(ctx, "SELECT current_database()").Scan(&databaseName)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("Connected database: %s\n", databaseName)

	repo := NewPostgresJobRepository(pool)

	demoID := time.Now().UnixNano()

	for i := 1; i <= 6; i++ {
		job := Job{
			ID:      fmt.Sprintf("demo-%d-%d", demoID, i),
			Payload: fmt.Sprintf("task-%d", i),
		}

		if err := repo.CreateJob(ctx, job); err != nil {
			log.Fatalf("create job %s: %v", job.ID, err)
		}

		fmt.Printf("Created job %s\n", job.ID)
	}

	if err := runPostgresWorkerDemo(repo, demoID); err != nil {
		log.Fatal(err)
	}
}
