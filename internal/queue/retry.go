package queue

import (
	"context"
	"math/rand/v2"
	"time"
)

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
