package main

import "fmt"
import (
	"context"
	"fmt"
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
	job := Job{
		ID:      "job-1",
		Payload: "process application",
	}

	result := processJob(job)
	fmt.Printf("Job %s - %s\n", result.JobID, result.Output)

}
