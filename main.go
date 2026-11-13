package main

import (
	"context"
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
}
