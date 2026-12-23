package queue

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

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

	if retryConfig.MaxDelay <= 0 {
		return nil, errors.New("max delay must be greater than zero")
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
