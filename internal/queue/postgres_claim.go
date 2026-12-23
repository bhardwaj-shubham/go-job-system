package queue

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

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
					lease_expires_at = clock_timestamp()
							+ ($3 * INTERVAL '1 microsecond'),
					updated_at = statement_timestamp()
			WHERE id = $1
				AND (
					status = 'PENDING'
					OR (
						status = 'PROCESSING'
						AND lease_expires_at <= clock_timestamp()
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
									AND lease_expires_at <= clock_timestamp()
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
					lease_expires_at = clock_timestamp()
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
