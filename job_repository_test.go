package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"
	"time"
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
		Payload: "test-playload",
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
			job.ID,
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
		t.Errorf("expected status PROCESSSING, got %s", claimed.Status)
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

	// verify presisted state and result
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
