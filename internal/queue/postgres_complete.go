package queue

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type completionReconciliation int

const (
	completionUnknown completionReconciliation = iota
	completionAlreadyCommitted
	completionCanRetry
	completionRejected
)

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
				lease_expires_at = clock_timestamp()
						+ ($4 * INTERVAL '1 microsecond'),
				updated_at = statement_timestamp()
		WHERE id = $1
			AND status = 'PROCESSING'
			AND owner = $2
			AND fencing_token = $3
			AND lease_expires_at > clock_timestamp()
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
