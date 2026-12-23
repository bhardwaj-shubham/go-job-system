package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"go-job-system/internal/queue"
)

type runVerification struct {
	Total       int
	Completed   int
	ClaimedOnce int
	Reclaimed   int
	Unfinished  int

	CompletedToken1    int
	CompletedTokenGT1  int
	CompletedToken0    int
	UnfinishedToken1   int
	UnfinishedTokenGT1 int
	UnfinishedToken0   int
}

func (v runVerification) validate(expected int) error {
	if v.Total != expected {
		return fmt.Errorf("expected %d jobs, found %d", expected, v.Total)
	}
	if v.Completed != expected {
		return fmt.Errorf("expected %d completed jobs, found %d", expected, v.Completed)
	}
	if v.ClaimedOnce != expected {
		return fmt.Errorf("expected %d jobs claimed once, found %d", expected, v.ClaimedOnce)
	}
	if v.Reclaimed != 0 {
		return fmt.Errorf("expected no reclaimed jobs, found %d", v.Reclaimed)
	}
	if v.Unfinished != 0 {
		return fmt.Errorf("expected no unfinished jobs, found %d", v.Unfinished)
	}

	return nil
}

type loadConfig struct {
	jobs      int
	workers   int
	lease     time.Duration
	poll      time.Duration
	workDelay time.Duration
	maxConns  int32
	timeout   time.Duration
	cleanup   bool
	runPrefix string
}

func parseFlags() loadConfig {
	var cfg loadConfig
	var maxConns int

	flag.IntVar(&cfg.jobs, "jobs", 1000, "total number of jobs to enqueue and process")
	flag.IntVar(&cfg.workers, "workers", 8, "number of concurrent workers")
	flag.DurationVar(&cfg.lease, "lease", 10*time.Second, "job lease duration")
	flag.DurationVar(&cfg.poll, "poll", 10*time.Millisecond, "worker poll interval when queue is empty")
	flag.DurationVar(&cfg.workDelay, "work-delay", 0, "simulated per-job processing delay")
	flag.IntVar(&maxConns, "max-conns", 0, "optional pgxpool MaxConns override (0 use default)")
	flag.DurationVar(&cfg.timeout, "timeout", 60*time.Second, "overall load test timeout")
	flag.BoolVar(&cfg.cleanup, "cleanup", true, "delete load-test jobs with this run prefix when finished")
	flag.Parse()

	if maxConns < 0 || int64(maxConns) > (1<<31)-1 {
		log.Fatalf("-max-conns must be between 0 and 2147483647")
	}
	cfg.maxConns = int32(maxConns)

	cfg.runPrefix = fmt.Sprintf("load-%d", time.Now().UnixNano())
	return cfg
}

func main() {
	if err := run(parseFlags()); err != nil {
		log.Printf("load test failed: %v", err)
		os.Exit(1)
	}
}

func run(cfg loadConfig) error {
	if cfg.jobs <= 0 {
		return errors.New("-jobs must be greater than 0")
	}
	if cfg.workers <= 0 {
		return errors.New("-workers must be greater than 0")
	}
	if cfg.lease <= 0 {
		return errors.New("-lease must be greater than 0")
	}
	if cfg.poll <= 0 {
		return errors.New("-poll must be greater than 0")
	}
	if cfg.timeout <= 0 {
		return errors.New("-timeout must be greater than 0")
	}
	if cfg.workDelay < 0 {
		return errors.New("-work-delay cannot be negative")
	}
	if cfg.maxConns < 0 {
		return errors.New("-max-conns cannot be negative")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	runCtx, cancel := context.WithTimeout(ctx, cfg.timeout)
	defer cancel()

	pool, err := queue.OpenDBWithConfig(runCtx, queue.PoolConfig{
		MaxConns: cfg.maxConns,
	})
	if err != nil {
		return fmt.Errorf("open db: %w", err)
	}
	defer pool.Close()

	// Register cleanup after pool.Close so cleanup executes first (defers are LIFO).
	if cfg.cleanup {
		defer func() {
			cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cleanCancel()
			if _, err := pool.Exec(cleanCtx, "DELETE FROM jobs WHERE id LIKE $1", cfg.runPrefix+"-%"); err != nil {
				log.Printf("cleanup failed for prefix %s: %v", cfg.runPrefix, err)
			}
		}()
	}

	repo := queue.NewPostgresJobRepository(pool)

	enqueueStart := time.Now()
	for i := range cfg.jobs {
		job := queue.Job{
			ID:      fmt.Sprintf("%s-%08d", cfg.runPrefix, i),
			Payload: `{"kind":"loadtest"}`,
		}
		if err := repo.CreateJob(runCtx, job); err != nil {
			return fmt.Errorf("create job %s: %w", job.ID, err)
		}
	}
	enqueueElapsed := time.Since(enqueueStart)
	log.Printf(
		"Enqueued %d jobs in %v (%.1f jobs/s)",
		cfg.jobs,
		enqueueElapsed.Round(time.Millisecond),
		float64(cfg.jobs)/enqueueElapsed.Seconds(),
	)

	var completedCount atomic.Int64
	workerErrs := make(chan error, cfg.workers)
	monitorErrs := make(chan error, 1)
	completedCh := make(chan struct{})

	processStart := time.Now()
	var wg sync.WaitGroup
	for w := 1; w <= cfg.workers; w++ {
		worker := &queue.Worker{
			ID:            fmt.Sprintf("load-worker-%d", w),
			Repo:          repo,
			LeaseDuration: cfg.lease,
			PollInterval:  cfg.poll,
			Process: func(pCtx context.Context, claimed queue.ClaimedJob) (string, error) {
				if cfg.workDelay > 0 {
					timer := time.NewTimer(cfg.workDelay)
					defer timer.Stop()
					select {
					case <-pCtx.Done():
						return "", pCtx.Err()
					case <-timer.C:
					}
				}
				return "ok: " + claimed.Job.ID, nil
			},
		}

		wg.Add(1)
		go func(wk *queue.Worker) {
			defer wg.Done()
			if err := wk.Run(runCtx); err != nil &&
				!errors.Is(err, context.Canceled) &&
				!errors.Is(err, context.DeadlineExceeded) {
				workerErrs <- err
			}
		}(worker)
	}

	pattern := cfg.runPrefix + "-%"
	monitorDone := make(chan struct{})
	go func() {
		defer close(monitorDone)
		monitorCompletion(
			runCtx,
			pool,
			pattern,
			cfg.jobs,
			25*time.Millisecond,
			&completedCount,
			completedCh,
			monitorErrs,
		)
	}()

	var runErr error
	select {
	case <-completedCh:
		// The monitor closes this channel only after observing every job completed.
	case err := <-workerErrs:
		runErr = fmt.Errorf("worker error: %w", err)
	case err := <-monitorErrs:
		runErr = err
	case <-runCtx.Done():
		// If completion was already confirmed, prefer that signal when both
		// channels became ready together. Otherwise treat cancellation as failure.
		select {
		case <-completedCh:
		default:
			if errors.Is(runCtx.Err(), context.DeadlineExceeded) {
				runErr = fmt.Errorf(
					"load test timed out: %d/%d completed",
					completedCount.Load(),
					cfg.jobs,
				)
			} else {
				runErr = fmt.Errorf("load test interrupted: %w", runCtx.Err())
			}
		}
	}

	// Stop workers and wait before querying the final count or cleaning up.
	cancel()
	wg.Wait()
	<-monitorDone
	processElapsed := time.Since(processStart)

	finalCountCtx, finalCountCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer finalCountCancel()

	result, err := verifyRun(finalCountCtx, pool, pattern)
	if err != nil {
		if runErr != nil {
			return errors.Join(
				runErr,
				fmt.Errorf("final verification query: %w", err),
			)
		}
		return fmt.Errorf("final verification query: %w", err)
	}

	if runErr != nil {
		return fmt.Errorf(
			"%w (final count: total=%d/%d, completed=%d, claimed_once=%d, reclaimed=%d, unfinished=%d)",
			runErr,
			result.Total,
			cfg.jobs,
			result.Completed,
			result.ClaimedOnce,
			result.Reclaimed,
			result.Unfinished,
		)
	}

	if err := result.validate(cfg.jobs); err != nil {
		log.Printf(
			"verification breakdown: completed(token=1:%d, token>1:%d, token=0:%d), "+
				"unfinished(token=1:%d, token>1:%d, token=0:%d)",
			result.CompletedToken1,
			result.CompletedTokenGT1,
			result.CompletedToken0,
			result.UnfinishedToken1,
			result.UnfinishedTokenGT1,
			result.UnfinishedToken0,
		)

		return fmt.Errorf("final verification failed: %w", err)
	}

	log.Printf(
		"Result: completed=%d, claimed_once=%d, reclaimed=%d, unfinished=%d out of total=%d with fencing_token=1 in %v (%.1f jobs/s) | workers=%d max_conns=%d",
		result.Completed,
		result.ClaimedOnce,
		result.Reclaimed,
		result.Unfinished,
		result.Total,
		processElapsed.Round(time.Millisecond),
		float64(result.Total)/processElapsed.Seconds(),
		cfg.workers,
		cfg.maxConns,
	)

	return nil
}

func verifyRun(
	ctx context.Context,
	pool *pgxpool.Pool,
	prefix string,
) (runVerification, error) {
	query := `
			SELECT
					COUNT(*) AS total,
					COUNT(*) FILTER (WHERE status = 'COMPLETED') AS completed,
					COUNT(*) FILTER (WHERE fencing_token = 1) AS claimed_once,
					COUNT(*) FILTER (WHERE fencing_token > 1) AS reclaimed,
					COUNT(*) FILTER (WHERE status <> 'COMPLETED') AS unfinished,

					COUNT(*) FILTER (
						WHERE status = 'COMPLETED' AND fencing_token = 1
					) AS completed_token_1,
					COUNT(*) FILTER (
						WHERE status = 'COMPLETED' AND fencing_token > 1
					) AS completed_token_gt_1,
					COUNT(*) FILTER (
						WHERE status = 'COMPLETED' AND fencing_token = 0
					) AS completed_token_0,
					COUNT(*) FILTER (
						WHERE status <> 'COMPLETED' AND fencing_token = 1
					) AS unfinished_token_1,
					COUNT(*) FILTER (
						WHERE status <> 'COMPLETED' AND fencing_token > 1
					) AS unfinished_token_gt_1,
					COUNT(*) FILTER (
						WHERE status <> 'COMPLETED' AND fencing_token = 0
					) AS unfinished_token_0

			FROM jobs
			WHERE id LIKE $1
	`

	var result runVerification
	err := pool.QueryRow(ctx, query, prefix).Scan(
		&result.Total,
		&result.Completed,
		&result.ClaimedOnce,
		&result.Reclaimed,
		&result.Unfinished,
		&result.CompletedToken1,
		&result.CompletedTokenGT1,
		&result.CompletedToken0,
		&result.UnfinishedToken1,
		&result.UnfinishedTokenGT1,
		&result.UnfinishedToken0,
	)
	if err != nil {
		return runVerification{}, fmt.Errorf("query job state: %w", err)
	}

	return result, nil
}

func monitorCompletion(
	ctx context.Context,
	pool *pgxpool.Pool,
	pattern string,
	total int,
	interval time.Duration,
	completedCount *atomic.Int64,
	completedCh chan<- struct{},
	monitorErrs chan<- error,
) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		var done int
		err := pool.QueryRow(
			ctx,
			`SELECT COUNT(*) FROM jobs WHERE id LIKE $1 AND status = $2`,
			pattern,
			queue.JobCompleted,
		).Scan(&done)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			monitorErrs <- fmt.Errorf("monitor completed jobs: %w", err)
			return
		}

		completedCount.Store(int64(done))
		if done >= total {
			close(completedCh)
			return
		}

		select {
		case <-ticker.C:
		case <-ctx.Done():
			return
		}
	}
}
