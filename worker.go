package main

import (
	"context"
	"fmt"
	"time"
)

type Worker struct {
	ID            string
	Repo          *PostgresJobRepository
	LeaseDuration time.Duration
	PollInterval  time.Duration
}

func (w *Worker) Run(ctx context.Context) error {
	if w.ID == "" {
		return fmt.Errorf("worker ID cannot be empty")
	}
	if w.Repo == nil {
		return fmt.Errorf("worker repository cannot be nil")
	}
	if w.LeaseDuration <= 0 {
		return fmt.Errorf("worker lease duration must be positive")
	}
	if w.PollInterval <= 0 {
		return fmt.Errorf("worker poll interval must be positive")
	}

	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		claimed, ok, err := w.Repo.ClaimNextJob(
			ctx,
			w.ID,
			w.LeaseDuration,
		)
		if err != nil {
			return fmt.Errorf("worker %s claim job: %w", w.ID, err)
		}

		if !ok {
			if err := waitForRetry(ctx, w.PollInterval); err != nil {
				return err
			}
			continue
		}

		fmt.Printf(
			"Worker %s claimed job %s (fencing token: %d)\n",
			w.ID,
			claimed.Job.ID,
			claimed.FencingToken,
		)

		if err := w.process(ctx, claimed); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}

			fmt.Printf(
				"Worker %s failed job %s: %v\n",
				w.ID,
				claimed.Job.ID,
				err,
			)
		}
	}

}

func (w *Worker) process(
	ctx context.Context,
	claimed ClaimedJob,
) error {
	fmt.Printf(
		"Worker %s started job %s: %s\n",
		w.ID,
		claimed.Job.ID,
		claimed.Job.Payload,
	)

	// simulate actual work
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(500 * time.Millisecond):
	}

	result := fmt.Sprintf("processed: %s", claimed.Job.Payload)

	completed, err := w.Repo.CompleteJob(
		ctx,
		claimed.Job.ID,
		w.ID,
		claimed.FencingToken,
		result,
	)
	if err != nil {
		return fmt.Errorf("complete job %s: %w", claimed.Job.ID, err)
	}

	if !completed {
		return fmt.Errorf(
			"worker %s lost ownership before completing job %s",
			w.ID,
			claimed.Job.ID,
		)
	}

	fmt.Printf(
		"Worker %s completed job %s: %s\n",
		w.ID,
		claimed.Job.ID,
		result,
	)

	return nil
}
