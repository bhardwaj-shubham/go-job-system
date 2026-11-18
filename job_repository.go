package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

var ErrJobAlreadyExists = errors.New("job already exists")

type PostgresJobRepository struct {
	pool *pgxpool.Pool
}

type ClaimedJob struct {
	Job            Job
	Status         JobStatus
	Owner          string
	FencingToken   int64
	LeaseExpiresAt time.Time
}

func NewPostgresJobRepository(pool *pgxpool.Pool) *PostgresJobRepository {
	return &PostgresJobRepository{
		pool: pool,
	}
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

	query := `
			UPDATE jobs
			SET
					status = 'COMPLETED',
					result = $4,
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
		result,
	).Scan(&id)

	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}

	if err != nil {
		return false, fmt.Errorf("complete job %s by worker %s: %w", jobID, workerID, err)
	}

	return true, nil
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
