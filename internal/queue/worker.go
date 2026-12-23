package queue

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
	Process       func(context.Context, ClaimedJob) (string, error)
	Logf          func(string, ...any)
}

func (w *Worker) logf(format string, args ...any) {
	if w.Logf != nil {
		w.Logf(format, args...)
	}
}

func defaultProcessJob(ctx context.Context, claimed ClaimedJob) (string, error) {
	timer := time.NewTimer(500 * time.Millisecond)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return "", ctx.Err()
	case <-timer.C:
		return "processed: " + claimed.Job.Payload, nil
	}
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

	processFn := w.Process
	if processFn == nil {
		processFn = defaultProcessJob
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

		w.logf(
			"Worker %s claimed job %s (fencing token: %d)\n",
			w.ID,
			claimed.Job.ID,
			claimed.FencingToken,
		)

		if err := w.runJob(ctx, claimed, processFn); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}

			w.logf(
				"Worker %s failed job %s: %v\n",
				w.ID,
				claimed.Job.ID,
				err,
			)
		}
	}
}

func (w *Worker) runJob(
	ctx context.Context,
	claimed ClaimedJob,
	processFn func(context.Context, ClaimedJob) (string, error),
) error {
	w.logf(
		"Worker %s started job %s: %s\n",
		w.ID,
		claimed.Job.ID,
		claimed.Job.Payload,
	)

	processCtx, cancelProcess := context.WithCancel(ctx)
	defer cancelProcess()

	renewCtx, cancelRenew := context.WithCancel(ctx)
	defer cancelRenew()

	renewInterval := w.LeaseDuration / 3
	if renewInterval <= 0 {
		renewInterval = w.LeaseDuration
	}

	// stopRenewal := make(chan struct{})
	renewalDone := make(chan struct{})
	renewalErr := make(chan error, 1)

	go func() {
		defer close(renewalDone)

		ticker := time.NewTicker(renewInterval)
		defer ticker.Stop()

		for {
			select {
			// case <-stopRenewal:
			// 	return
			case <-renewCtx.Done():
				return
			case <-ticker.C:
				renewed, err := w.Repo.RenewLease(
					renewCtx,
					claimed.Job.ID,
					w.ID,
					claimed.FencingToken,
					w.LeaseDuration,
				)

				if err != nil {
					if renewCtx.Err() != nil {
						return
					}

					renewalErr <- fmt.Errorf(
						"worker %s renew lease for job %s: %w",
						w.ID,
						claimed.Job.ID,
						err,
					)
					cancelProcess()
					return
				}

				if !renewed {
					renewalErr <- fmt.Errorf(
						"worker %s lost ownership of job %s during processing",
						w.ID,
						claimed.Job.ID,
					)
					cancelProcess()
					return
				}
			}
		}
	}()

	result, processErr := processFn(processCtx, claimed)

	// close(stopRenewal)
	cancelRenew()
	<-renewalDone

	if ctx.Err() != nil {
		return ctx.Err()
	}

	select {
	case err := <-renewalErr:
		return err
	default:
	}

	if processErr != nil {
		return processErr
	}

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

	w.logf(
		"Worker %s completed job %s: %s\n",
		w.ID,
		claimed.Job.ID,
		result,
	)

	return nil
}
