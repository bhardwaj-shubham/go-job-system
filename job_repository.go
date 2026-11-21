package main

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

var ErrJobAlreadyExists = errors.New("job already exists")
var ErrLockContention = errors.New(
	"job completion lock contention: retry budget exhausted",
)
var ErrAmbiguousCommit = errors.New("job completion commit outcome unknown")

type completionReconciliation int

const (
	completionUnknown completionReconciliation = iota
	completionAlreadyCommitted
	completionCanRetry
	completionRejected
)

type RetryConfig struct {
	MaxAttempts  int
	InitialDelay time.Duration
	MaxDelay     time.Duration
}

func defaultRetryConfig() RetryConfig {
	return RetryConfig{
		MaxAttempts:  5,
		InitialDelay: 100 * time.Millisecond,
		MaxDelay:     time.Second,
	}
}

type PostgresJobRepository struct {
	pool        *pgxpool.Pool
	retryConfig RetryConfig
	retryWait   func(context.Context, time.Duration) error
	beginTx     func(context.Context) (pgx.Tx, error)
}

type ClaimedJob struct {
	Job            Job
	Status         JobStatus
	Owner          string
	FencingToken   int64
	LeaseExpiresAt time.Time
}

func NewPostgresJobRepository(pool *pgxpool.Pool) *PostgresJobRepository {
	repo, err := NewPostgresJobRepositoryWithRetry(
		pool,
		defaultRetryConfig(),
	)
	if err != nil {
		panic(err)
	}
	return repo
}

func NewPostgresJobRepositoryWithRetry(
	pool *pgxpool.Pool,
	retryConfig RetryConfig,
) (*PostgresJobRepository, error) {
	if pool == nil {
		return nil, errors.New("postgres pool cannot be nil")
	}

	if retryConfig.MaxAttempts <= 0 {
		return nil, errors.New("max attempts must be greater than zero")
	}

	if retryConfig.InitialDelay <= 0 {
		return nil, errors.New("initial delay must be greater than zero")
	}

	if retryConfig.MaxDelay < retryConfig.InitialDelay {
		return nil, errors.New("max delay cannot be less than initial delay")
	}

	return &PostgresJobRepository{
		pool:        pool,
		retryConfig: retryConfig,
		retryWait:   waitForRetry,
		beginTx:     pool.Begin,
	}, nil
}

func (r *PostgresJobRepository) CreateJob(ctx context.Context, job Job) error {
	query := `
		INSERT INTO jobs(id, payload)
		VALUES ($1, $2)
	`

	_, err := r.pool.Exec(ctx, query, job.ID, job.Payload)
	if err != nil {
		var pgErr *pgconn.PgError

		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return fmt.Errorf("%w: %s", ErrJobAlreadyExists, job.ID)
		}

		return fmt.Errorf("create job %s: %w", job.ID, err)
	}

	return nil
}

func (r *PostgresJobRepository) ClaimJob(
	ctx context.Context,
	jobID string,
	workerID string,
	leaseDuration time.Duration,
) (ClaimedJob, bool, error) {
	if jobID == "" {
		return ClaimedJob{}, false, errors.New("job ID cannot be empty")
	}

	if workerID == "" {
		return ClaimedJob{}, false, errors.New("worker ID cannot be empty")
	}

	if leaseDuration.Microseconds() <= 0 {
		return ClaimedJob{}, false, errors.New("lease duration must be at least one microsecond")
	}

	query := `
			UPDATE jobs
			SET
					status = 'PROCESSING',
					owner = $2,
					fencing_token = fencing_token + 1,
					lease_expires_at = statement_timestamp()
							+ ($3 * INTERVAL '1 microsecond'),
					updated_at = statement_timestamp()
			WHERE id = $1
				AND (
					status = 'PENDING'
					OR (
						status = 'PROCESSING'
						AND lease_expires_at <= statement_timestamp()
					)
				)
			RETURNING
					id,
					payload,
					status,
					owner,
					fencing_token,
					lease_expires_at
	`

	var claimed ClaimedJob

	err := r.pool.QueryRow(
		ctx,
		query,
		jobID,
		workerID,
		leaseDuration.Microseconds(),
	).Scan(
		&claimed.Job.ID,
		&claimed.Job.Payload,
		&claimed.Status,
		&claimed.Owner,
		&claimed.FencingToken,
		&claimed.LeaseExpiresAt,
	)

	if errors.Is(err, pgx.ErrNoRows) {
		return ClaimedJob{}, false, nil
	}

	if err != nil {
		return ClaimedJob{}, false, fmt.Errorf(
			"claim job %s for worker %s: %w",
			jobID,
			workerID,
			err,
		)
	}

	return claimed, true, nil
}

func (r *PostgresJobRepository) ClaimNextJob(
	ctx context.Context,
	workerID string,
	leaseDuration time.Duration,
) (ClaimedJob, bool, error) {
	if workerID == "" {
		return ClaimedJob{}, false, errors.New("worker ID cannot be empty")
	}

	if leaseDuration.Microseconds() <= 0 {
		return ClaimedJob{}, false, errors.New("lease duration must be at least one microsecond")
	}

	query := `
			WITH candidate AS (
					SELECT id
					FROM jobs
					WHERE (
							status = 'PENDING'
							OR (
									status = 'PROCESSING'
									AND lease_expires_at <= statement_timestamp()
							)
					)
					ORDER BY created_at, id
					LIMIT 1
					FOR UPDATE SKIP LOCKED
			)
			UPDATE jobs
			SET
					status = 'PROCESSING',
					owner = $1,
					fencing_token = fencing_token + 1,
					lease_expires_at = statement_timestamp()
							+ ($2 * INTERVAL '1 microsecond'),
					updated_at = statement_timestamp()
			FROM candidate
			WHERE jobs.id = candidate.id
			RETURNING
					jobs.id,
					jobs.payload,
					jobs.status,
					jobs.owner,
					jobs.fencing_token,
					jobs.lease_expires_at;
	`

	var claimed ClaimedJob

	err := r.pool.QueryRow(
		ctx,
		query,
		workerID,
		leaseDuration.Microseconds(),
	).Scan(
		&claimed.Job.ID,
		&claimed.Job.Payload,
		&claimed.Status,
		&claimed.Owner,
		&claimed.FencingToken,
		&claimed.LeaseExpiresAt,
	)

	if errors.Is(err, pgx.ErrNoRows) {
		return ClaimedJob{}, false, nil
	}

	if err != nil {
		return ClaimedJob{}, false, fmt.Errorf(
			"claim jobs for worker %s: %w",
			workerID,
			err,
		)
	}

	return claimed, true, nil
}

func (r *PostgresJobRepository) CompleteJob(
	ctx context.Context,
	jobID string,
	workerID string,
	fencingToken int64,
	result string,
) (bool, error) {
	if jobID == "" {
		return false, errors.New("job ID cannot be empty")
	}

	if workerID == "" {
		return false, errors.New("worker ID cannot be empty")
	}

	if fencingToken <= 0 {
		return false, errors.New("fencing token must be positive")
	}

	maxAttempts := r.retryConfig.MaxAttempts
	reconciliationRetryUsed := false

	for attempt := 1; attempt <= maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return false, err
		}

		completed, err := r.completeJobAttempt(
			ctx,
			jobID,
			workerID,
			fencingToken,
			result,
		)

		if err == nil {
			return completed, nil
		}

		if errors.Is(err, ErrAmbiguousCommit) {
			if reconciliationRetryUsed {
				return false, err
			}

			state, reconcileErr := r.reconcileCompletion(
				ctx,
				jobID,
				workerID,
				fencingToken,
			)

			if reconcileErr != nil {
				return false, reconcileErr
			}

			switch state {
			case completionAlreadyCommitted:
				return true, nil

			case completionCanRetry:
				reconciliationRetryUsed = true

				// Preserve the existing retry budget. If it is exhausted,
				// allow exactly one additional attempt for reconciliation.
				if attempt == maxAttempts {
					maxAttempts++
				}
				continue

			case completionRejected:
				return false, fmt.Errorf(
					"job %s completion rejected after ambiguous commit",
					jobID,
				)

			default:
				return false, fmt.Errorf(
					"job %s completion outcome remains unknown",
					jobID,
				)
			}
		}

		if ctxErr := ctx.Err(); ctxErr != nil {
			return false, ctxErr
		}

		var pgErr *pgconn.PgError

		if !errors.As(err, &pgErr) || pgErr.Code != "55P03" {
			return false, err
		}

		if attempt == maxAttempts {
			return false, fmt.Errorf(
				"%w: job %s after %d attempts",
				ErrLockContention,
				jobID,
				attempt,
			)
		}

		delay := r.backoff(attempt)

		if err := r.retryWait(ctx, delay); err != nil {
			return false, err
		}
	}
	return false, ErrLockContention
}

func (r *PostgresJobRepository) completeJobAttempt(
	ctx context.Context,
	jobID string,
	workerID string,
	fencingToken int64,
	result string,
) (bool, error) {
	query1 := `
			SELECT id
			FROM jobs
			WHERE id = $1
			FOR UPDATE NOWAIT
	`
	query2 := `
			UPDATE jobs
			SET
					status = 'COMPLETED',
					result = $4,
					updated_at = statement_timestamp()
			WHERE id = $1
				AND status = 'PROCESSING'
				AND owner = $2
				AND fencing_token = $3
				AND lease_expires_at > clock_timestamp()
			RETURNING id
	`

	tx, err := r.beginTx(ctx)
	if err != nil {
		return false, fmt.Errorf("begin completion transaction: %w", err)
	}

	defer func() {
		_ = tx.Rollback(context.Background())
	}()

	var lockedID string

	// acquiring locks
	var pgErr *pgconn.PgError

	err = tx.QueryRow(ctx, query1, jobID).Scan(&lockedID)

	if errors.As(err, &pgErr) && pgErr.Code == "55P03" {
		return false, fmt.Errorf("locks contention: %w", err)
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("acquiring a locks: %w", err)
	}

	// try to write in database
	err = tx.QueryRow(
		ctx,
		query2,
		jobID,
		workerID,
		fencingToken,
		result,
	).Scan(&lockedID)

	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}

	if err != nil {
		return false, fmt.Errorf("completeJob: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf(
			"%w: %w",
			ErrAmbiguousCommit,
			err,
		)
	}

	return true, nil
}

func (r *PostgresJobRepository) maxBackoff(attempt int) time.Duration {
	delay := r.retryConfig.InitialDelay

	for i := 1; i < attempt; i++ {
		if delay >= r.retryConfig.MaxDelay/2 {
			return r.retryConfig.MaxDelay
		}
		delay *= 2
	}

	if delay > r.retryConfig.MaxDelay {
		return r.retryConfig.MaxDelay
	}
	return delay
}

func (r *PostgresJobRepository) backoff(attempt int) time.Duration {
	maxDelay := r.maxBackoff(attempt)

	return time.Duration(rand.Int64N(int64(maxDelay)))
}

func (r *PostgresJobRepository) reconcileCompletion(
	ctx context.Context,
	jobID string,
	workerID string,
	fencingToken int64,
) (completionReconciliation, error) {
	if jobID == "" {
		return completionRejected, errors.New("job ID cannot be empty")
	}

	if workerID == "" {
		return completionRejected, errors.New("worker ID cannot be empty")
	}

	if fencingToken <= 0 {
		return completionRejected, errors.New("fencing token must be positive")
	}

	query := `
			SELECT
					status,
					owner,
					fencing_token,
					COALESCE(
						lease_expires_at > clock_timestamp(),
						FALSE
					) AS lease_valid
			FROM jobs
			WHERE id = $1
	`

	var status, owner string
	var storedFencingToken int64
	var isLeaseValid bool

	err := r.pool.QueryRow(
		ctx,
		query,
		jobID,
	).Scan(
		&status,
		&owner,
		&storedFencingToken,
		&isLeaseValid,
	)

	if errors.Is(err, pgx.ErrNoRows) {
		return completionRejected, nil
	}

	if err != nil {
		return completionUnknown, fmt.Errorf(
			"reconcile job completion: %w",
			err,
		)
	}

	if owner != workerID || storedFencingToken != fencingToken {
		return completionRejected, nil
	}

	switch status {
	case string(JobCompleted):
		return completionAlreadyCommitted, nil

	case string(JobProcessing):
		if isLeaseValid {
			return completionCanRetry, nil
		}

		return completionRejected, nil

	default:
		return completionRejected, nil
	}
}

func waitForRetry(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (r *PostgresJobRepository) RenewLease(
	ctx context.Context,
	jobID string,
	workerID string,
	fencingToken int64,
	leaseDuration time.Duration,
) (bool, error) {
	if jobID == "" {
		return false, errors.New("job ID cannot be empty")
	}

	if workerID == "" {
		return false, errors.New("worker ID cannot be empty")
	}

	if fencingToken <= 0 {
		return false, errors.New("fencing token must be positive")
	}

	durationMicros := leaseDuration.Microseconds()
	if durationMicros <= 0 {
		return false, errors.New("lease duration must be at least one microsecond")
	}

	query := `
		UPDATE jobs
		SET
				lease_expires_at = statement_timestamp()
						+ ($4 * INTERVAL '1 microsecond'),
				updated_at = statement_timestamp()
		WHERE id = $1
			AND status = 'PROCESSING'
			AND owner = $2
			AND fencing_token = $3
			AND lease_expires_at > statement_timestamp()
		RETURNING id
	`

	var id string

	err := r.pool.QueryRow(
		ctx,
		query,
		jobID,
		workerID,
		fencingToken,
		durationMicros,
	).Scan(&id)

	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}

	if err != nil {
		return false, fmt.Errorf("lease renew for job %s by worker %s: %w", jobID, workerID, err)
	}

	return true, nil
}
