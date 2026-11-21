package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestCreateJobPersistsPendingJob(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	pool, err := openDB(ctx)
	if err != nil {
		t.Fatalf("connect to database: %v", err)
	}

	repo := NewPostgresJobRepository(pool)

	t.Cleanup(func() {
		defer pool.Close()
	})

	job := Job{
		ID:      fmt.Sprintf("integration-test-%d", time.Now().UnixNano()),
		Payload: "test-payload",
	}

	t.Cleanup(func() {
		_, err := pool.Exec(
			context.Background(),
			"DELETE FROM jobs WHERE id = $1",
			job.ID,
		)

		if err != nil {
			t.Errorf("cleanup test job: %v", err)
		}
	})

	err = repo.CreateJob(ctx, job)
	if err != nil {
		t.Fatalf("create job: %v", err)
	}

	var (
		id           string
		payload      string
		status       string
		token        int64
		owner        *string
		leaseExpires *time.Time
	)

	query := `
		SELECT id, payload, status, fencing_token, owner, lease_expires_at
		FROM jobs
		WHERE id = $1
	`

	err = pool.QueryRow(ctx, query, job.ID).Scan(
		&id,
		&payload,
		&status,
		&token,
		&owner,
		&leaseExpires,
	)
	if err != nil {
		t.Fatalf("read persisted job: %v", err)
	}

	if id != job.ID {
		t.Errorf("expected ID %q, got %q", job.ID, id)
	}

	if payload != job.Payload {
		t.Errorf("expected payload %q, got %q", job.Payload, payload)
	}

	if status != "PENDING" {
		t.Errorf("expected status PENDING, got %s", status)
	}

	if token != 0 {
		t.Errorf("expected fencing token 0, got %d", token)
	}
}

func TestCreateJobRejectsDuplicateID(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	pool, err := openDB(ctx)
	if err != nil {
		t.Fatalf("connect to database: %v", err)
	}

	t.Cleanup(func() {
		pool.Close()
	})

	repo := NewPostgresJobRepository(pool)

	job := Job{
		ID:      fmt.Sprintf("duplicate-test-%d", time.Now().UnixNano()),
		Payload: "original-payload",
	}

	t.Cleanup(func() {
		_, err := pool.Exec(
			context.Background(),
			"DELETE FROM jobs WHERE id = $1",
			job.ID,
		)
		if err != nil {
			t.Errorf("cleanup test job: %v", err)
		}
	})

	if err := repo.CreateJob(ctx, job); err != nil {
		t.Fatalf("first job creation failed: %v", err)
	}

	duplicateJob := Job{
		ID:      job.ID,
		Payload: "different-payload",
	}

	err = repo.CreateJob(ctx, duplicateJob)

	if !errors.Is(err, ErrJobAlreadyExists) {
		t.Fatalf("expected ErrJobAlreadyExists, got %v", err)
	}

	var storedPayload string

	err = pool.QueryRow(
		ctx,
		"SELECT payload FROM jobs WHERE id = $1",
		job.ID,
	).Scan(&storedPayload)

	if err != nil {
		t.Fatalf("read existing job: %v", err)
	}

	if storedPayload != job.Payload {
		t.Errorf(
			"original payload changed: expected %q, got %q",
			job.Payload,
			storedPayload,
		)
	}
}

func TestClaimJobAllowsOnlyOneActiveOwner(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	pool, err := openDB(ctx)
	if err != nil {
		t.Fatalf("connect to database: %v", err)
	}

	t.Cleanup(func() {
		pool.Close()
	})

	repo := NewPostgresJobRepository(pool)

	job := Job{
		ID:      fmt.Sprintf("claim-test-%d", time.Now().UnixNano()),
		Payload: "claim test payload",
	}

	if err := repo.CreateJob(ctx, job); err != nil {
		t.Fatalf("create a job: %v", err)
	}

	t.Cleanup(func() {
		_, err := pool.Exec(
			context.Background(),
			"DELETE FROM jobs WHERE id = $1",
			job.ID,
		)
		if err != nil {
			t.Errorf("cleanup test job: %v", err)
		}
	})

	// Worker A claims the pending job
	claimed, ok, err := repo.ClaimJob(
		ctx,
		job.ID,
		"worker-A",
		time.Minute,
	)
	if err != nil {
		t.Fatalf("worker A claim: %v", err)
	}

	if !ok {
		t.Fatalf("worker A should successfully claim pending job")
	}

	if claimed.Owner != "worker-A" {
		t.Errorf("expected owner worker-A, got %s", claimed.Owner)
	}

	if claimed.Status != JobProcessing {
		t.Errorf("expected status PROCESSING, got %s", claimed.Status)
	}

	if claimed.FencingToken != 1 {
		t.Errorf("expected fencing token 1, got %d", claimed.FencingToken)
	}

	// Worker B attempts to claim the same job while A's lease is active
	_, ok, err = repo.ClaimJob(
		ctx,
		job.ID,
		"worker-B",
		time.Minute,
	)
	if err != nil {
		t.Fatalf("worker B claim: %v", err)
	}

	if ok {
		t.Fatal("worker B must not claim a job with an active lease")
	}

	// verify the failed claim did not modify the database row
	var (
		status string
		owner  string
		token  int64
	)

	err = pool.QueryRow(
		ctx,
		`SELECT status, owner, fencing_token
		 FROM jobs WHERE id = $1`,
		job.ID,
	).Scan(&status, &owner, &token)

	if err != nil {
		t.Fatalf("read stored job: %v", err)
	}

	if status != "PROCESSING" {
		t.Errorf("expected status PROCESSSING, got %s", status)
	}

	if owner != "worker-A" {
		t.Errorf("expected owner worker-A, got %s", owner)
	}

	if token != 1 {
		t.Errorf("expected fencing token 1, got %d", token)
	}
}

func TestClaimJobTransfersOwnershipAfterLeaseExpiry(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	pool, err := openDB(ctx)
	if err != nil {
		t.Fatalf("connect to database: %v", err)
	}

	t.Cleanup(func() {
		pool.Close()
	})

	repo := NewPostgresJobRepository(pool)

	job := Job{
		ID:      fmt.Sprintf("lease-test-%d", time.Now().UnixNano()),
		Payload: "lease expiry test",
	}

	if err := repo.CreateJob(ctx, job); err != nil {
		t.Fatalf("create job: %v", err)
	}

	t.Cleanup(func() {
		_, err := pool.Exec(
			context.Background(),
			"DELETE FROM jobs WHERE id = $1",
			job.ID,
		)
		if err != nil {
			t.Errorf("cleanup test job: %v", err)
		}
	})

	// Worker A claims the job.
	workerA, ok, err := repo.ClaimJob(
		ctx, job.ID, "worker-A", time.Minute,
	)
	if err != nil {
		t.Fatalf("worker A claim: %v", err)
	}
	if !ok {
		t.Fatal("worker A should claim pending job")
	}

	if workerA.FencingToken != 1 {
		t.Fatalf("expected token 1, got %d", workerA.FencingToken)
	}

	// Simulate lease expiry using the database clock.
	_, err = pool.Exec(
		ctx,
		`UPDATE jobs
		 SET lease_expires_at = statement_timestamp() - INTERVAL '1 second'
		 WHERE id = $1`,
		job.ID,
	)
	if err != nil {
		t.Fatalf("expire lease: %v", err)
	}

	// Worker B reclaims the expired job.
	workerB, ok, err := repo.ClaimJob(
		ctx, job.ID, "worker-B", time.Minute,
	)
	if err != nil {
		t.Fatalf("worker B claim: %v", err)
	}
	if !ok {
		t.Fatal("worker B should claim job after lease expiry")
	}

	if workerB.Owner != "worker-B" {
		t.Errorf("expected owner worker-B, got %s", workerB.Owner)
	}

	if workerB.Status != JobProcessing {
		t.Errorf("expected status PROCESSING, got %s", workerB.Status)
	}

	if workerB.FencingToken != 2 {
		t.Errorf("expected fencing token 2, got %d", workerB.FencingToken)
	}

	if !workerB.LeaseExpiresAt.After(time.Now()) {
		t.Error("expected new lease expiration to be in the future")
	}
}

func TestClaimJobTransfersOwnershipStaleWrite(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	pool, err := openDB(ctx)
	if err != nil {
		t.Fatalf("connect to database: %v", err)
	}

	t.Cleanup(func() {
		pool.Close()
	})

	repo := NewPostgresJobRepository(pool)

	job := Job{
		ID:      fmt.Sprintf("lease-test-%d", time.Now().UnixNano()),
		Payload: "lease expiry test",
	}

	if err := repo.CreateJob(ctx, job); err != nil {
		t.Fatalf("create job: %v", err)
	}

	t.Cleanup(func() {
		_, err := pool.Exec(
			context.Background(),
			"DELETE FROM jobs WHERE id = $1",
			job.ID,
		)
		if err != nil {
			t.Errorf("cleanup test job: %v", err)
		}
	})

	// Worker A claims the job.
	workerA, ok, err := repo.ClaimJob(
		ctx, job.ID, "worker-A", time.Minute,
	)
	if err != nil {
		t.Fatalf("worker A claim: %v", err)
	}
	if !ok {
		t.Fatal("worker A should claim pending job")
	}

	if workerA.FencingToken != 1 {
		t.Fatalf("expected token 1, got %d", workerA.FencingToken)
	}

	// Simulate lease expiry using the database clock.
	_, err = pool.Exec(
		ctx,
		`UPDATE jobs
		 SET lease_expires_at = statement_timestamp() - INTERVAL '1 second'
		 WHERE id = $1`,
		job.ID,
	)
	if err != nil {
		t.Fatalf("expire lease: %v", err)
	}

	// Worker B reclaims the expired job.
	workerB, ok, err := repo.ClaimJob(
		ctx, job.ID, "worker-B", time.Minute,
	)
	if err != nil {
		t.Fatalf("worker B claim: %v", err)
	}
	if !ok {
		t.Fatal("worker B should claim job after lease expiry")
	}

	if workerB.Owner != "worker-B" {
		t.Errorf("expected owner worker-B, got %s", workerB.Owner)
	}

	if workerB.Status != JobProcessing {
		t.Errorf("expected status PROCESSING, got %s", workerB.Status)
	}

	if workerB.FencingToken != 2 {
		t.Errorf("expected fencing token 2, got %d", workerB.FencingToken)
	}

	// Worker A tries to complete using its stale fencing token
	completed, err := repo.CompleteJob(
		ctx,
		job.ID,
		"worker-A",
		workerA.FencingToken,
		"worker A result",
	)
	if err != nil {
		t.Fatalf("worker A completion: %v", err)
	}

	if completed {
		t.Fatal("stale worker A must not complete the job")
	}

	// Worker B completes using its current fencing token
	completed, err = repo.CompleteJob(
		ctx,
		job.ID,
		"worker-B",
		workerB.FencingToken,
		"worker B result",
	)
	if err != nil {
		t.Fatalf("worker B completion: %v", err)
	}

	if !completed {
		t.Fatal("worker B should successfully complete the job")
	}

	// Verify persisted state and result
	var status, owner, storedResult string
	var token int64

	err = pool.QueryRow(
		ctx,
		`SELECT status, owner, fencing_token, result
		 FROM jobs WHERE id = $1`,
		job.ID,
	).Scan(&status, &owner, &token, &storedResult)

	if err != nil {
		t.Fatalf("read completed job: %v", err)
	}

	if status != "COMPLETED" {
		t.Errorf("expected COMPLETED, got %s", status)
	}
	if owner != "worker-B" {
		t.Errorf("expected worker-B, got %s", owner)
	}
	if token != 2 {
		t.Errorf("expected token 2, got %d", token)
	}
	if storedResult != "worker B result" {
		t.Errorf("expected worker B result, got %q", storedResult)
	}
}

func TestCompleteJobRejectsExpiredLease(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	pool, err := openDB(ctx)
	if err != nil {
		t.Fatalf("connect to database: %v", err)
	}

	t.Cleanup(func() {
		pool.Close()
	})

	repo := NewPostgresJobRepository(pool)

	job := Job{
		ID:      fmt.Sprintf("expired-completion-%d", time.Now().UnixNano()),
		Payload: "expired lease test",
	}

	if err := repo.CreateJob(ctx, job); err != nil {
		t.Fatalf("create job: %v", err)
	}

	t.Cleanup(func() {
		_, err := pool.Exec(
			context.Background(),
			"DELETE FROM jobs WHERE id = $1",
			job.ID,
		)
		if err != nil {
			t.Errorf("cleanup test job: %v", err)
		}
	})

	// Worker A claims the job.
	workerA, ok, err := repo.ClaimJob(
		ctx, job.ID, "worker-A", time.Minute,
	)
	if err != nil {
		t.Fatalf("worker A claim: %v", err)
	}
	if !ok {
		t.Fatal("worker A should claim pending job")
	}

	// Expire the lease without transferring ownership.
	_, err = pool.Exec(
		ctx,
		`UPDATE jobs
		 SET lease_expires_at = statement_timestamp() - INTERVAL '1 second'
		 WHERE id = $1`,
		job.ID,
	)
	if err != nil {
		t.Fatalf("expire lease: %v", err)
	}

	// Worker A still has the original owner and token,
	// but its lease has expired.
	completed, err := repo.CompleteJob(
		ctx,
		job.ID,
		"worker-A",
		workerA.FencingToken,
		"worker A result",
	)
	if err != nil {
		t.Fatalf("worker A completion: %v", err)
	}

	if completed {
		t.Fatal("worker A must not complete job after lease expiry")
	}

	// Verify that the job remains PROCESSING and unchanged.
	var (
		status string
		owner  string
		token  int64
		result *string
	)

	err = pool.QueryRow(
		ctx,
		`SELECT status, owner, fencing_token, result
		 FROM jobs WHERE id = $1`,
		job.ID,
	).Scan(&status, &owner, &token, &result)

	if err != nil {
		t.Fatalf("read stored job: %v", err)
	}

	if status != "PROCESSING" {
		t.Errorf("expected PROCESSING, got %s", status)
	}
	if owner != "worker-A" {
		t.Errorf("expected worker-A, got %s", owner)
	}
	if token != 1 {
		t.Errorf("expected token 1, got %d", token)
	}
	if result != nil {
		t.Errorf("expected NULL result, got %q", *result)
	}
}

func TestRenewLeaseExtendsActiveLease(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	pool, err := openDB(ctx)
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		pool.Close()
	})

	repo := NewPostgresJobRepository(pool)

	job := Job{
		ID:      fmt.Sprintf("renew-lease-%d", time.Now().UnixNano()),
		Payload: "renew lease test",
	}

	if err := repo.CreateJob(ctx, job); err != nil {
		t.Fatalf("create job: %v", err)
	}

	t.Cleanup(func() {
		_, err := pool.Exec(
			context.Background(),
			"DELETE FROM jobs WHERE id = $1",
			job.ID,
		)
		if err != nil {
			t.Errorf("cleanup test job: %v", err)
		}
	})

	claimed, ok, err := repo.ClaimJob(
		ctx, job.ID, "worker-A", 2*time.Second,
	)
	if err != nil {
		t.Fatalf("worker A claim: %v", err)
	}
	if !ok {
		t.Fatal("worker A failed to claim pending job")
	}

	renewed, err := repo.RenewLease(
		ctx, job.ID, "worker-A", claimed.FencingToken, 5*time.Second,
	)
	if err != nil {
		t.Fatalf("worker A try to renew lease: %v", err)
	}
	if !renewed {
		t.Fatal("expected worker A succeed to renew lease")
	}

	var owner string
	var token int64
	var expiresAt time.Time

	err = pool.QueryRow(ctx, `
		SELECT owner, fencing_token, lease_expires_at
		FROM jobs
		WHERE id = $1
	`, job.ID).Scan(&owner, &token, &expiresAt)

	if err != nil {
		t.Fatalf("fetching job owned by worker A: %v", err)
	}

	if owner != "worker-A" {
		t.Fatalf("expected owner worker-A, got %s", owner)
	}
	if token != claimed.FencingToken {
		t.Fatalf("expected token %d, got %d", claimed.FencingToken, token)
	}
	if !expiresAt.After(claimed.LeaseExpiresAt) {
		t.Fatalf("expected renewed expiry %s to be after original expiry %s",
			expiresAt, claimed.LeaseExpiresAt)
	}
}

func TestRenewLeaseRejectsStaleWorker(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	pool, err := openDB(ctx)
	if err != nil {
		t.Fatalf("connect to database: %v", err)
	}

	t.Cleanup(func() {
		pool.Close()
	})

	repo := NewPostgresJobRepository(pool)

	job := Job{
		ID:      fmt.Sprintf("lease-test-%d", time.Now().UnixNano()),
		Payload: "lease expiry test",
	}

	if err := repo.CreateJob(ctx, job); err != nil {
		t.Fatalf("create job: %v", err)
	}

	t.Cleanup(func() {
		_, err := pool.Exec(
			context.Background(),
			"DELETE FROM jobs WHERE id = $1",
			job.ID,
		)
		if err != nil {
			t.Errorf("cleanup test job: %v", err)
		}
	})

	// Worker A claims the job.
	workerA, ok, err := repo.ClaimJob(
		ctx, job.ID, "worker-A", time.Minute,
	)
	if err != nil {
		t.Fatalf("worker A claim: %v", err)
	}
	if !ok {
		t.Fatal("worker A should claim pending job")
	}

	if workerA.FencingToken != 1 {
		t.Fatalf("expected token 1, got %d", workerA.FencingToken)
	}

	// Simulate lease expiry using the database clock.
	_, err = pool.Exec(
		ctx,
		`UPDATE jobs
		 SET lease_expires_at = statement_timestamp() - INTERVAL '1 second'
		 WHERE id = $1`,
		job.ID,
	)
	if err != nil {
		t.Fatalf("expire lease: %v", err)
	}

	// Worker B reclaims the expired job.
	workerB, ok, err := repo.ClaimJob(
		ctx, job.ID, "worker-B", time.Minute,
	)
	if err != nil {
		t.Fatalf("worker B claim: %v", err)
	}
	if !ok {
		t.Fatal("worker B should claim job after lease expiry")
	}

	if workerB.Owner != "worker-B" {
		t.Errorf("expected owner worker-B, got %s", workerB.Owner)
	}

	if workerB.Status != JobProcessing {
		t.Errorf("expected status PROCESSING, got %s", workerB.Status)
	}

	if workerB.FencingToken != 2 {
		t.Errorf("expected fencing token 2, got %d", workerB.FencingToken)
	}

	// Worker A tries to extend lease for further ownership
	renewed, err := repo.RenewLease(
		ctx, job.ID, workerA.Owner, workerA.FencingToken, 5*time.Second,
	)

	if err != nil {
		t.Fatalf("worker A lease renewed: %v", err)
	}

	if renewed {
		t.Fatal("stale worker A must not renew the lease")
	}

	// verify presisted state and result
	var status, owner string
	var token int64
	var storedResult sql.NullString

	err = pool.QueryRow(
		ctx,
		`SELECT status, owner, fencing_token, result
		 FROM jobs WHERE id = $1`,
		job.ID,
	).Scan(&status, &owner, &token, &storedResult)

	if err != nil {
		t.Fatalf("read job: %v", err)
	}

	if status != string(JobProcessing) {
		t.Errorf("expected PROCESSING, got %s", status)
	}
	if owner != "worker-B" {
		t.Errorf("expected worker-B, got %s", owner)
	}
	if token != workerB.FencingToken {
		t.Errorf("expected token %d, got %d", workerB.FencingToken, token)
	}
	if storedResult.Valid {
		t.Errorf("expected NULL result, got %q", storedResult.String)
	}
}

func TestRenewLeaseRejectsExpiredLease(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	pool, err := openDB(ctx)
	if err != nil {
		t.Fatalf("connect to database: %v", err)
	}

	t.Cleanup(func() {
		pool.Close()
	})

	repo := NewPostgresJobRepository(pool)

	job := Job{
		ID:      fmt.Sprintf("expired-renewal-%d", time.Now().UnixNano()),
		Payload: "expired lease test",
	}

	if err := repo.CreateJob(ctx, job); err != nil {
		t.Fatalf("create job: %v", err)
	}

	t.Cleanup(func() {
		_, err := pool.Exec(
			context.Background(),
			"DELETE FROM jobs WHERE id = $1",
			job.ID,
		)
		if err != nil {
			t.Errorf("cleanup test job: %v", err)
		}
	})

	// Worker A claims the job.
	workerA, ok, err := repo.ClaimJob(
		ctx, job.ID, "worker-A", time.Minute,
	)
	if err != nil {
		t.Fatalf("worker A claim: %v", err)
	}
	if !ok {
		t.Fatal("worker A should claim pending job")
	}

	// Expire the lease without transferring ownership.
	_, err = pool.Exec(
		ctx,
		`UPDATE jobs
		 SET lease_expires_at = statement_timestamp() - INTERVAL '1 second'
		 WHERE id = $1`,
		job.ID,
	)
	if err != nil {
		t.Fatalf("expire lease: %v", err)
	}

	// Worker A still has the original owner and token,
	// but its lease has expired.
	renewed, err := repo.RenewLease(
		ctx,
		job.ID,
		workerA.Owner,
		workerA.FencingToken,
		5*time.Second,
	)
	if err != nil {
		t.Fatalf("worker A lease renewed: %v", err)
	}

	if renewed {
		t.Fatal("worker A must not renew lease after its expiry")
	}

	// Verify that the job remains PROCESSING and ownership is unchanged.
	var (
		status       string
		owner        string
		token        int64
		leaseExpired bool
	)

	err = pool.QueryRow(ctx, `
    SELECT
        status,
        owner,
        fencing_token,
        lease_expires_at <= statement_timestamp()
    FROM jobs
    WHERE id = $1
		`, job.ID).
		Scan(
			&status,
			&owner,
			&token,
			&leaseExpired,
		)
	if err != nil {
		t.Fatalf("read stored job: %v", err)
	}

	if status != string(JobProcessing) {
		t.Errorf("expected PROCESSING, got %s", status)
	}
	if owner != workerA.Owner {
		t.Errorf("expected owner %s, got %s", workerA.Owner, owner)
	}
	if token != workerA.FencingToken {
		t.Errorf("expected token %d, got %d", workerA.FencingToken, token)
	}
	if !leaseExpired {
		t.Error("expected lease to remain expired after rejected renewal")
	}
}

func TestClaimNextJobAssignsDistinctJobsToSequentialWorkers(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	pool, err := openDB(ctx)
	if err != nil {
		t.Fatalf("connect to database: %v", err)
	}

	t.Cleanup(func() {
		pool.Close()
	})

	repo := NewPostgresJobRepository(pool)

	job1 := Job{
		ID:      fmt.Sprintf("new-job-1-%d", time.Now().UnixNano()),
		Payload: "new job 1",
	}

	if err := repo.CreateJob(ctx, job1); err != nil {
		t.Fatalf("create job-1: %v", err)
	}

	job2 := Job{
		ID:      fmt.Sprintf("new-job-2-%d", time.Now().UnixNano()),
		Payload: "new job 2",
	}

	if err := repo.CreateJob(ctx, job2); err != nil {
		t.Fatalf("create job-2: %v", err)
	}

	t.Cleanup(func() {
		_, err := pool.Exec(
			context.Background(),
			"DELETE FROM jobs WHERE id = ANY($1)",
			[]string{job1.ID, job2.ID},
		)
		if err != nil {
			t.Errorf("cleanup test job: %v", err)
		}
	})

	// worker-A
	workerA, success, err := repo.ClaimNextJob(
		ctx, "worker-A", 30*time.Second,
	)
	if err != nil {
		t.Fatalf("worker A claim next job: %v", err)
	}
	if !success {
		t.Fatal("worker A failed to claim next job")
	}

	if workerA.Job.ID != job1.ID {
		t.Fatalf("expected worker %s for worker A, got %s", job1.ID, workerA.Job.ID)
	}
	if workerA.Job.Payload != job1.Payload {
		t.Fatalf("expected payload %s for worker A, got %s", job1.Payload, workerA.Job.Payload)
	}
	if workerA.Owner != "worker-A" {
		t.Fatalf("expected owner %s for worker A, got %s", "worker-A", workerA.Owner)
	}
	if workerA.Status != JobProcessing {
		t.Fatalf("expected job status %s for worker A, got %s", string(JobProcessing), workerA.Status)
	}
	if workerA.FencingToken != 1 {
		t.Fatalf("expected fencing token %d for worker A, got %d", 1, workerA.FencingToken)
	}
	if workerA.LeaseExpiresAt.IsZero() {
		t.Fatal("expected lease expiration timestamp, got zero value")
	}
	if !workerA.LeaseExpiresAt.After(time.Now()) {
		t.Fatalf("expected lease to be in the future, got %v", workerA.LeaseExpiresAt)
	}

	// worker-B
	workerB, success, err := repo.ClaimNextJob(
		ctx, "worker-B", 30*time.Second,
	)
	if err != nil {
		t.Fatalf("worker B claim next job: %v", err)
	}
	if !success {
		t.Fatal("worker B failed to claim next job")
	}

	if workerB.Job.ID != job2.ID {
		t.Fatalf("expected worker %s for worker B, got %s", job2.ID, workerB.Job.ID)
	}
	if workerB.Job.Payload != job2.Payload {
		t.Fatalf("expected payload %s for worker B, got %s", job2.Payload, workerB.Job.Payload)
	}
	if workerB.Owner != "worker-B" {
		t.Fatalf("expected owner %s for worker B, got %s", "worker-B", workerB.Owner)
	}
	if workerB.Status != JobProcessing {
		t.Fatalf("expected job status %s for worker B, got %s", string(JobProcessing), workerB.Status)
	}
	if workerB.FencingToken != 1 {
		t.Fatalf("expected fencing token %d for worker B, got %d", 1, workerB.FencingToken)
	}
	if workerB.LeaseExpiresAt.IsZero() {
		t.Fatal("expected lease expiration timestamp, got zero value")
	}
	if !workerB.LeaseExpiresAt.After(time.Now()) {
		t.Fatalf("expected lease to be in the future, got %v", workerB.LeaseExpiresAt)
	}
}

func TestClaimNextJobWorkersRunsConcurrently(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	pool, err := openDB(ctx)
	if err != nil {
		t.Fatalf("connect to database: %v", err)
	}

	t.Cleanup(func() {
		pool.Close()
	})

	repo := NewPostgresJobRepository(pool)

	job1 := Job{
		ID:      fmt.Sprintf("concurrent-job-1-%d", time.Now().UnixNano()),
		Payload: "job 1",
	}
	job2 := Job{
		ID:      fmt.Sprintf("concurrent-job-2-%d", time.Now().UnixNano()),
		Payload: "job 2",
	}

	for _, job := range []Job{job1, job2} {
		if err := repo.CreateJob(ctx, job); err != nil {
			t.Fatalf("create job %s: %v", job.ID, err)
		}
	}

	t.Cleanup(func() {
		_, err := pool.Exec(
			context.Background(),
			"DELETE FROM jobs WHERE id = ANY($1)",
			[]string{job1.ID, job2.ID},
		)
		if err != nil {
			t.Errorf("cleanup test jobs: %v", err)
		}
	})

	type ClaimResult struct {
		WorkerID string
		Claimed  ClaimedJob
		Success  bool
		Err      error
	}

	const workerCount = 2

	start := make(chan struct{})
	results := make(chan ClaimResult, workerCount)

	var wg sync.WaitGroup

	for i := 1; i <= workerCount; i++ {
		workerID := fmt.Sprintf("worker-%d", i)

		wg.Go(func() {

			<-start

			claimed, success, err := repo.ClaimNextJob(
				ctx,
				workerID,
				30*time.Second,
			)

			results <- ClaimResult{
				WorkerID: workerID,
				Claimed:  claimed,
				Success:  success,
				Err:      err,
			}
		})
	}

	// Release both workers.
	close(start)

	wg.Wait()
	close(results)

	claimedIDs := make(map[string]bool)

	for result := range results {
		if result.Err != nil {
			t.Fatalf(
				"worker %s failed: %v",
				result.WorkerID,
				result.Err,
			)
		}

		if !result.Success {
			t.Fatalf(
				"worker %s did not claim a job",
				result.WorkerID,
			)
		}

		claimed := result.Claimed

		// Each worker must own its claimed job.
		if claimed.Owner != result.WorkerID {
			t.Errorf(
				"expected owner %s, got %s",
				result.WorkerID,
				claimed.Owner,
			)
		}

		// Each job must be in PROCESSING state.
		if claimed.Status != JobProcessing {
			t.Errorf(
				"expected status %s, got %s",
				JobProcessing,
				claimed.Status,
			)
		}

		// Each job is claimed for the first time.
		if claimed.FencingToken != 1 {
			t.Errorf(
				"expected fencing token 1, got %d",
				claimed.FencingToken,
			)
		}

		// Lease must be valid.
		if claimed.LeaseExpiresAt.IsZero() ||
			!claimed.LeaseExpiresAt.After(time.Now()) {
			t.Errorf(
				"expected future lease expiration, got %v",
				claimed.LeaseExpiresAt,
			)
		}

		// No two workers should claim the same job.
		if claimedIDs[claimed.Job.ID] {
			t.Errorf(
				"job %s was claimed more than once",
				claimed.Job.ID,
			)
		}

		claimedIDs[claimed.Job.ID] = true
	}

	// Both jobs must have been claimed.
	if len(claimedIDs) != workerCount {
		t.Fatalf(
			"expected %d distinct claimed jobs, got %d",
			workerCount,
			len(claimedIDs),
		)
	}

	if !claimedIDs[job1.ID] || !claimedIDs[job2.ID] {
		t.Fatalf(
			"expected both test jobs to be claimed, got %v",
			claimedIDs,
		)
	}
}

func TestClaimNextJobSkipsLockedRows(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	pool, err := openDB(ctx)
	if err != nil {
		t.Fatalf("connect to database: %v", err)
	}

	t.Cleanup(func() {
		pool.Close()
	})

	repo := NewPostgresJobRepository(pool)

	job1 := Job{
		ID:      fmt.Sprintf("concurrent-transaction-job-1-%d", time.Now().UnixNano()),
		Payload: "job 1",
	}
	job2 := Job{
		ID:      fmt.Sprintf("concurrent-transaction-job-2-%d", time.Now().UnixNano()),
		Payload: "job 2",
	}

	for _, job := range []Job{job1, job2} {
		if err := repo.CreateJob(ctx, job); err != nil {
			t.Fatalf("create job %s: %v", job.ID, err)
		}
	}

	t.Cleanup(func() {
		_, err := pool.Exec(
			context.Background(),
			"DELETE FROM jobs WHERE id = ANY($1)",
			[]string{job1.ID, job2.ID},
		)
		if err != nil {
			t.Errorf("cleanup test jobs: %v", err)
		}
	})

	// Transaction A: deliberately lock eligible jobs except job2.
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin transaction: %v", err)
	}

	t.Cleanup(func() {
		if err := tx.Rollback(context.Background()); err != nil &&
			!errors.Is(err, pgx.ErrTxClosed) {
			t.Errorf("rollback transaction: %v", err)
		}
	})

	rows, err := tx.Query(ctx, `
			SELECT id
			FROM jobs
			WHERE id <> $1
				AND (
						status = 'PENDING'
						OR (
								status = 'PROCESSING'
								AND lease_expires_at <= statement_timestamp()
						)
				)
			FOR UPDATE
	`, job2.ID)

	if err != nil {
		t.Fatalf("lock eligible jobs: %v", err)
	}

	for rows.Next() {
		var lockedID string

		if err := rows.Scan(&lockedID); err != nil {
			rows.Close()
			t.Fatalf("scan locked job: %v", err)
		}
	}

	rows.Close()

	if err := rows.Err(); err != nil {
		t.Fatalf("iterate locked jobs: %v", err)
	}

	// Worker B: should skip locked job1 and claim job2.
	claimed, success, err := repo.ClaimNextJob(ctx, "worker-B", 30*time.Second)
	if err != nil {
		t.Fatalf("worker B claim next job: %v", err)
	}

	if !success {
		t.Fatal("worker B did not claim a job")
	}

	if claimed.Job.ID != job2.ID {
		t.Fatalf("worker B claimed job %s, want %s", claimed.Job.ID, job2.ID)
	}

	if claimed.Owner != "worker-B" {
		t.Fatalf("job owner = %s, want worker-B", claimed.Owner)
	}

	// Worker B tries again while Transaction A still holds its lock.
	_, success, err = repo.ClaimNextJob(ctx, "worker-B", 30*time.Second)
	if err != nil {
		t.Fatalf("worker B second claim: %v", err)
	}

	if success {
		t.Fatal("worker B claimed another job while all remaining eligible jobs were locked.")
	}

	// Release Transaction A's row locks.
	if err := tx.Rollback(ctx); err != nil {
		t.Fatalf("rollback transaction A: %v", err)
	}

	// After releasing Transaction A's lock, job1 becomes claimable.
	claimed, success, err = repo.ClaimNextJob(ctx, "worker-B", 30*time.Second)
	if err != nil {
		t.Fatalf("worker B claim after lock release: %v", err)
	}

	if !success {
		t.Fatal("expected worker B to claim a job after lock release")
	}

	if claimed.Job.ID != job1.ID {
		t.Fatalf("worker B claimed job %s, want %s", claimed.Job.ID, job1.ID)
	}

	if claimed.Owner != "worker-B" {
		t.Fatalf("job owner = %s, want worker-B", claimed.Owner)
	}

}

func createClaimedJobForCompletionTest(
	t *testing.T,
	ctx context.Context,
	repo *PostgresJobRepository,
	prefix string,
	lease time.Duration,
) (Job, int64) {
	t.Helper()

	job := Job{
		ID:      fmt.Sprintf("%s-%d", prefix, time.Now().UnixNano()),
		Payload: "test payload",
	}

	if err := repo.CreateJob(ctx, job); err != nil {
		t.Fatalf("create job: %v", err)
	}

	t.Cleanup(func() {
		_, err := repo.pool.Exec(
			context.Background(),
			"DELETE FROM jobs WHERE id = $1",
			job.ID,
		)
		if err != nil {
			t.Errorf("cleanup test job: %v", err)
		}
	})

	claimed, success, err := repo.ClaimJob(
		ctx,
		job.ID,
		"worker-A",
		lease,
	)
	if err != nil {
		t.Fatalf("claim job: %v", err)
	}

	if !success {
		t.Fatal("failed to claim job")
	}

	if claimed.Job.ID != job.ID {
		t.Fatalf(
			"claimed job = %s, want %s",
			claimed.Job.ID,
			job.ID,
		)
	}

	if claimed.FencingToken <= 0 {
		t.Fatalf("invalid fencing token: %d", claimed.FencingToken)
	}

	return job, claimed.FencingToken
}

func TestCompleteJobAttemptReturnsLockContention(t *testing.T) {
	ctx, cancel := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)
	defer cancel()

	pool, err := openDB(ctx)
	if err != nil {
		t.Fatalf("connect to database: %v", err)
	}
	t.Cleanup(func() {
		pool.Close()
	})

	repo := NewPostgresJobRepository(pool)

	job, fencingToken := createClaimedJobForCompletionTest(
		t,
		ctx,
		repo,
		"complete-nowait",
		30*time.Second,
	)

	// Transaction B acquires the row lock.
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin transaction B: %v", err)
	}

	t.Cleanup(func() {
		if err := tx.Rollback(context.Background()); err != nil &&
			!errors.Is(err, pgx.ErrTxClosed) {
			t.Errorf("rollback transaction B: %v", err)
		}
	})

	var lockedID string

	err = tx.QueryRow(ctx, `
		SELECT id
		FROM jobs
		WHERE id = $1
		FOR UPDATE
	`, job.ID).Scan(&lockedID)

	if err != nil {
		t.Fatalf("lock job: %v", err)
	}

	// Worker A attempts completion using NOWAIT.
	completed, err := repo.completeJobAttempt(
		ctx,
		job.ID,
		"worker-A",
		fencingToken,
		"test result",
	)

	if completed {
		t.Fatal("job completed despite another transaction holding its row lock")
	}

	if err == nil {
		t.Fatal("expected lock contention error, got nil")
	}

	var pgErr *pgconn.PgError

	if !errors.As(err, &pgErr) {
		t.Fatalf("expected PostgreSQL error, got: %v", err)
	}

	if pgErr.Code != "55P03" {
		t.Fatalf(
			"PostgreSQL error code = %s, want 55P03",
			pgErr.Code,
		)
	}
}

func TestCompleteJobAttemptRejectsExpiredLeaseAfterLockRelease(t *testing.T) {
	ctx, cancel := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)
	defer cancel()

	pool, err := openDB(ctx)
	if err != nil {
		t.Fatalf("connect to database: %v", err)
	}
	t.Cleanup(func() {
		pool.Close()
	})

	repo := NewPostgresJobRepository(pool)

	job, fencingToken := createClaimedJobForCompletionTest(
		t,
		ctx,
		repo,
		"complete-expired-lease",
		1*time.Second,
	)

	// Transaction B acquires the row lock.
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin transaction B: %v", err)
	}

	t.Cleanup(func() {
		if err := tx.Rollback(context.Background()); err != nil &&
			!errors.Is(err, pgx.ErrTxClosed) {
			t.Errorf("rollback transaction B: %v", err)
		}
	})

	var lockedID string

	err = tx.QueryRow(ctx, `
		SELECT id
		FROM jobs
		WHERE id = $1
		FOR UPDATE
	`, job.ID).Scan(&lockedID)

	if err != nil {
		t.Fatalf("lock job: %v", err)
	}

	// Wait until PostgreSQL confirms that the lease has expired.
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for {
		var expired bool

		err := pool.QueryRow(ctx, `
			SELECT lease_expires_at <= clock_timestamp()
			FROM jobs
			WHERE id = $1
		`, job.ID).Scan(&expired)

		if err != nil {
			t.Fatalf("check lease expiration: %v", err)
		}

		if expired {
			break
		}

		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatalf("waiting for lease expiration: %v", ctx.Err())
		}
	}

	// Release Transaction B's lock.
	if err := tx.Rollback(ctx); err != nil {
		t.Fatalf("release transaction B: %v", err)
	}

	// Worker A now acquires the lock, but its lease is expired.
	completed, err := repo.completeJobAttempt(
		ctx,
		job.ID,
		"worker-A",
		fencingToken,
		"test result",
	)

	if err != nil {
		t.Fatalf("completeJobAttempt returned unexpected error: %v", err)
	}

	if completed {
		t.Fatal("stale worker completed job after lease expiration")
	}

	// Verify that the job was not modified.
	var status string

	err = pool.QueryRow(ctx, `
		SELECT status
		FROM jobs
		WHERE id = $1
	`, job.ID).Scan(&status)

	if err != nil {
		t.Fatalf("read job status: %v", err)
	}

	if status != "PROCESSING" {
		t.Fatalf("job status = %s, want PROCESSING", status)
	}
}

func TestWaitForRetryCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())

	go func() {
		time.Sleep(50 * time.Millisecond)
		cancel()
	}()

	start := time.Now()

	err := waitForRetry(ctx, 5*time.Second)

	elapsed := time.Since(start)

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	if elapsed >= time.Second {
		t.Fatalf("waitForRetry took too long: %v", elapsed)
	}
}

func TestCompleteJobRetriesAfterLockContention(t *testing.T) {
	retryConfig := RetryConfig{
		MaxAttempts:  5,
		InitialDelay: 100 * time.Millisecond,
		MaxDelay:     200 * time.Millisecond,
	}

	ctx, cancel := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)
	defer cancel()

	pool, err := openDB(ctx)
	if err != nil {
		t.Fatalf("connect to database: %v", err)
	}
	t.Cleanup(func() {
		pool.Close()
	})

	repo, err := NewPostgresJobRepositoryWithRetry(pool, retryConfig)
	if err != nil {
		t.Fatal(err)
	}

	job, fencingToken := createClaimedJobForCompletionTest(
		t,
		ctx,
		repo,
		"complete-retry-success",
		30*time.Second,
	)

	// Transaction starts
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}

	defer tx.Rollback(context.Background())

	var lockedID string

	// holds locks by other transaction
	err = tx.QueryRow(
		ctx,
		`SELECT id FROM jobs WHERE id = $1 FOR UPDATE`,
		job.ID,
	).Scan(&lockedID)

	if err != nil {
		t.Fatal(err)
	}

	repo.retryWait = func(
		ctx context.Context,
		d time.Duration,
	) error {
		if err := tx.Rollback(ctx); err != nil {
			return fmt.Errorf("release competing transaction: %w", err)
		}

		return nil
	}

	// try to successfully completion after retry
	completed, err := repo.CompleteJob(
		ctx,
		job.ID,
		"worker-A",
		fencingToken,
		"job result",
	)

	if err != nil {
		t.Fatalf("complete job after retry: %v", err)
	}

	if !completed {
		t.Fatal("expected job completion to succeed after retry")
	}

	// check database state
	var status JobStatus
	var result string

	err = pool.QueryRow(
		ctx,
		`SELECT status, result FROM jobs WHERE id = $1`,
		job.ID,
	).Scan(&status, &result)

	if err != nil {
		t.Fatalf("query completed job: %v", err)
	}

	if status != JobCompleted {
		t.Fatalf("expected COMPLETED status, got %s", status)
	}

	if result != "job result" {
		t.Fatalf("expected result %s, got %s", "job result", result)
	}
}

func TestCompleteJobReturnsLockContentionAfterMaxAttempts(t *testing.T) {
	retryConfig := RetryConfig{
		MaxAttempts:  5,
		InitialDelay: 100 * time.Millisecond,
		MaxDelay:     200 * time.Millisecond,
	}

	ctx, cancel := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)
	defer cancel()

	pool, err := openDB(ctx)
	if err != nil {
		t.Fatalf("connect to database: %v", err)
	}
	t.Cleanup(func() {
		pool.Close()
	})

	repo, err := NewPostgresJobRepositoryWithRetry(pool, retryConfig)
	if err != nil {
		t.Fatal(err)
	}

	job, fencingToken := createClaimedJobForCompletionTest(
		t,
		ctx,
		repo,
		"retry-locks-contention",
		30*time.Second,
	)

	// Transaction starts
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}

	defer tx.Rollback(context.Background())

	var lockedID string

	// holds locks by other transaction
	err = tx.QueryRow(
		ctx,
		`SELECT id FROM jobs WHERE id = $1 FOR UPDATE`,
		job.ID,
	).Scan(&lockedID)

	if err != nil {
		t.Fatal(err)
	}

	retryCount := 0

	repo.retryWait = func(
		ctx context.Context,
		d time.Duration,
	) error {
		retryCount++
		return nil
	}

	// try to successfully completion after retry
	completed, err := repo.CompleteJob(
		ctx,
		job.ID,
		"worker-A",
		fencingToken,
		"job result",
	)

	if !errors.Is(err, ErrLockContention) {
		t.Fatalf("expected ErrLockContention, got %v", err)
	}

	if completed {
		t.Fatal("expected job completion to failed after retry")
	}

	expectedRetries := retryConfig.MaxAttempts - 1
	if retryCount != expectedRetries {
		t.Fatalf("expected %d retries, got %d", expectedRetries, retryCount)
	}

	// check database state
	var status JobStatus
	var result string

	err = pool.QueryRow(
		ctx,
		`SELECT status, COALESCE(result, '') FROM jobs WHERE id = $1`,
		job.ID,
	).Scan(&status, &result)

	if err != nil {
		t.Fatalf("query pending job: %v", err)
	}

	if status != JobProcessing {
		t.Fatalf("expected PROCESSING status, got %s", status)
	}

	if result != "" {
		t.Fatalf("expected empty result, got %s", result)
	}
}

// Ambiguous Commit
type ambiguousCommitTx struct {
	pgx.Tx
}

func (tx *ambiguousCommitTx) Commit(ctx context.Context) error {
	if err := tx.Tx.Commit(ctx); err != nil {
		return err
	}
	return errors.New("simulated lost commit acknowledgement")
}

func TestCompleteJobReconcilesCommittedAmbiguousOutcome(t *testing.T) {
	ctx, cancel := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)
	defer cancel()

	pool, err := openDB(ctx)
	if err != nil {
		t.Fatalf("connect to database: %v", err)
	}
	t.Cleanup(func() {
		pool.Close()
	})

	repo := NewPostgresJobRepository(pool)

	job, fencingToken := createClaimedJobForCompletionTest(
		t,
		ctx,
		repo,
		"ambiguous-committed",
		30*time.Second,
	)

	repo.beginTx = func(ctx context.Context) (pgx.Tx, error) {
		tx, err := pool.Begin(ctx)
		if err != nil {
			return nil, err
		}

		return &ambiguousCommitTx{Tx: tx}, nil
	}

	completed, err := repo.CompleteJob(
		ctx,
		job.ID,
		"worker-A",
		fencingToken,
		"test result",
	)

	if err != nil {
		t.Fatalf("CompleteJob returned error: %v", err)
	}

	if !completed {
		t.Fatal("CompleteJob returned false, want true")
	}

	var status, owner, result string
	var storedFencingToken int64

	err = pool.QueryRow(ctx, `
			SELECT status, owner, fencing_token, result
			FROM jobs
			WHERE id = $1
	`, job.ID).Scan(
		&status,
		&owner,
		&storedFencingToken,
		&result,
	)

	if err != nil {
		t.Fatalf("read completed job: %v", err)
	}

	if status != string(JobCompleted) {
		t.Fatalf("expected status = %s, got %s", JobCompleted, status)
	}

	if owner != "worker-A" {
		t.Fatalf("expected owner = worker-A, got %s", owner)
	}

	if storedFencingToken != fencingToken {
		t.Fatalf(
			"expected token = %d, got %d",
			fencingToken,
			storedFencingToken,
		)
	}

	if result != "test result" {
		t.Fatalf("expected result = %q, got %q", "test result", result)
	}
}

// simulate uncommitted ambiguous outcome
type uncommittedAmbiguousCommitTx struct {
	pgx.Tx
}

func (tx *uncommittedAmbiguousCommitTx) Commit(
	ctx context.Context,
) error {
	if err := tx.Tx.Rollback(ctx); err != nil {
		return err
	}

	return errors.New("simulated lost commit acknowledgement")
}

func TestCompleteJobRetriesAfterUncommittedAmbiguousOutcome(t *testing.T) {
	ctx, cancel := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)
	defer cancel()

	pool, err := openDB(ctx)
	if err != nil {
		t.Fatalf("connect to database: %v", err)
	}
	t.Cleanup(func() {
		pool.Close()
	})

	repo := NewPostgresJobRepository(pool)

	job, fencingToken := createClaimedJobForCompletionTest(
		t,
		ctx,
		repo,
		"ambiguous-uncommitted",
		30*time.Second,
	)

	var beginCalls atomic.Int32

	repo.beginTx = func(ctx context.Context) (pgx.Tx, error) {
		call := beginCalls.Add(1)

		tx, err := pool.Begin(ctx)
		if err != nil {
			return nil, err
		}

		if call == 1 {
			return &uncommittedAmbiguousCommitTx{Tx: tx}, nil
		}

		return tx, nil
	}

	completed, err := repo.CompleteJob(
		ctx,
		job.ID,
		"worker-A",
		fencingToken,
		"test result",
	)

	if err != nil {
		t.Fatalf("CompleteJob returned error: %v", err)
	}

	if !completed {
		t.Fatal("CompleteJob returned false, want true")
	}

	if got := beginCalls.Load(); got != 2 {
		t.Fatalf("transaction begin calls = %d, want 2", got)
	}

	var status, result string

	err = pool.QueryRow(ctx, `
			SELECT status, result
			FROM jobs
			WHERE id = $1
	`, job.ID).Scan(&status, &result)

	if err != nil {
		t.Fatalf("read completed job: %v", err)
	}

	if status != string(JobCompleted) {
		t.Fatalf("expected status = %s, got %s", JobCompleted, status)
	}

	if result != "test result" {
		t.Fatalf("expected result = %q, got %q", "test result", result)
	}
}

// change ownership custom commit wrapper
type ownershipChangingAmbiguousCommitTx struct {
	pgx.Tx
	pool  *pgxpool.Pool
	jobID string
}

func (tx *ownershipChangingAmbiguousCommitTx) Commit(
	ctx context.Context,
) error {
	if err := tx.Tx.Rollback(ctx); err != nil {
		return err
	}

	_, err := tx.pool.Exec(
		ctx,
		`
				UPDATE jobs
				SET
						owner = $2,
						fencing_token = fencing_token + 1,
						lease_expires_at = clock_timestamp() + interval '30 seconds'
				WHERE id = $1
		`,
		tx.jobID,
		"worker-B",
	)

	if err != nil {
		return err
	}

	return errors.New("simulated lost commit acknowledgement")
}

func TestCompleteJobRejectsOwnershipChangedAfterAmbiguousCommit(t *testing.T) {
	ctx, cancel := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)
	defer cancel()

	pool, err := openDB(ctx)
	if err != nil {
		t.Fatalf("connect to database: %v", err)
	}
	t.Cleanup(func() {
		pool.Close()
	})

	repo := NewPostgresJobRepository(pool)

	job, fencingToken := createClaimedJobForCompletionTest(
		t,
		ctx,
		repo,
		"ambiguous-ownership-change",
		30*time.Second,
	)

	var beginCalls atomic.Int32

	repo.beginTx = func(ctx context.Context) (pgx.Tx, error) {
		beginCalls.Add(1)

		tx, err := repo.pool.Begin(ctx)
		if err != nil {
			return nil, err
		}

		return &ownershipChangingAmbiguousCommitTx{
			Tx:    tx,
			pool:  repo.pool,
			jobID: job.ID,
		}, nil
	}

	completed, err := repo.CompleteJob(
		ctx,
		job.ID,
		"worker-A",
		fencingToken,
		"test result",
	)

	if err == nil {
		t.Fatal("expected completion to be rejected")
	}

	if completed {
		t.Fatal("expected completed to be false")
	}

	if got := beginCalls.Load(); got != 1 {
		t.Fatalf("expected exactly 1 transaction attempt, got %d", got)
	}

	var (
		status      JobStatus
		owner       string
		actualToken int64
		result      *string
	)

	err = repo.pool.QueryRow(ctx, `
			SELECT status, owner, fencing_token, result
			FROM jobs
			WHERE id = $1
	`, job.ID).Scan(&status, &owner, &actualToken, &result)

	if err != nil {
		t.Fatalf("query job after rejected completion: %v", err)
	}

	if status != JobProcessing {
		t.Fatalf("expected status PROCESSING, got %s", status)
	}

	if owner != "worker-B" {
		t.Fatalf("expected owner worker-B, got %s", owner)
	}

	if actualToken != fencingToken+1 {
		t.Fatalf(
			"expected fencing token %d, got %d",
			fencingToken+1,
			actualToken,
		)
	}

	if result != nil {
		t.Fatalf("expected result to remain nil, got %q", *result)
	}
}

// Cancelled context during ambiguous commit reconciliation.
type cancelledContextAmbiguousCommitTx struct {
	pgx.Tx
	cancel context.CancelFunc
}

func (tx *cancelledContextAmbiguousCommitTx) Commit(
	ctx context.Context,
) error {
	if err := tx.Tx.Rollback(ctx); err != nil {
		return err
	}

	tx.cancel()

	return errors.New("simulated lost commit acknowledgement")
}

func TestCompleteJobReturnsErrorWhenReconciliationReadFails(t *testing.T) {
	ctx, cancel := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)
	defer cancel()

	pool, err := openDB(ctx)
	if err != nil {
		t.Fatalf("connect to database: %v", err)
	}
	t.Cleanup(func() {
		pool.Close()
	})

	repo := NewPostgresJobRepository(pool)

	job, fencingToken := createClaimedJobForCompletionTest(
		t,
		ctx,
		repo,
		"ambiguous-reconciliation-failure",
		30*time.Second,
	)

	var beginCalls atomic.Int32

	repo.beginTx = func(ctx context.Context) (pgx.Tx, error) {
		beginCalls.Add(1)

		tx, err := repo.pool.Begin(ctx)
		if err != nil {
			return nil, err
		}

		return &cancelledContextAmbiguousCommitTx{
			Tx:     tx,
			cancel: cancel,
		}, nil
	}

	completed, err := repo.CompleteJob(
		ctx,
		job.ID,
		"worker-A",
		fencingToken,
		"test result",
	)

	if err == nil {
		t.Fatal("expected reconciliation to fail")
	}

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	if completed {
		t.Fatal("expected completed to be false")
	}

	if got := beginCalls.Load(); got != 1 {
		t.Fatalf("expected exactly 1 transaction attempt, got %d", got)
	}

	// The original context was cancelled, so use a new context for verification.
	verifyCtx, verifyCancel := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)
	defer verifyCancel()

	var (
		status      JobStatus
		owner       string
		actualToken int64
		result      *string
	)

	err = repo.pool.QueryRow(verifyCtx, `
			SELECT status, owner, fencing_token, result
			FROM jobs
			WHERE id = $1
	`, job.ID).Scan(&status, &owner, &actualToken, &result)

	if err != nil {
		t.Fatalf("query job after failed reconciliation: %v", err)
	}

	if status != JobProcessing {
		t.Fatalf("expected status PROCESSING, got %s", status)
	}

	if owner != "worker-A" {
		t.Fatalf("expected owner worker-A, got %s", owner)
	}

	if actualToken != fencingToken {
		t.Fatalf("expected fencing token %d, got %d", fencingToken, actualToken)
	}

	if result != nil {
		t.Fatalf("expected result to remain nil, got %q", *result)
	}
}
