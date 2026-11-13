package main

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestProcessJob(t *testing.T) {
	job := Job{
		ID:      "job-1",
		Payload: "process application",
	}

	got, err := processJob(context.Background(), job)
	if err != nil {
		t.Errorf("processJob error: %v", err)
	}

	if got.JobID != job.ID {
		t.Fatalf("JobID = %q, want %q", got.JobID, job.ID)
	}

	want := "processed: " + job.Payload
	if got.Output != want {
		t.Fatalf("Output = %q, want %q", got.Output, want)
	}
}

func TestConcurrentClaimOnlyOneWorkerWins(t *testing.T) {
	store := NewJobStore(Job{
		ID:      "job-1",
		Payload: "process payment",
	})

	const workers = 2

	start := make(chan struct{})
	var wg sync.WaitGroup
	var mu sync.Mutex
	successes := 0

	wg.Add(workers)

	for i := 1; i <= workers; i++ {
		go func(workerID string) {
			defer wg.Done()

			<-start

			_, claimed := store.Claim("job-1", workerID, 5*time.Second)
			if claimed {
				mu.Lock()
				successes++
				mu.Unlock()
			}
		}(fmt.Sprintf("worker-%d", i))
	}

	close(start)
	wg.Wait()

	if successes != 1 {
		t.Fatalf("successful claims = %d, want 1", successes)
	}
}

func TestClaimOnlyPendingJob(t *testing.T) {
	store := NewJobStore(Job{
		ID:      "job-1",
		Payload: "process-payment",
	})

	// The first worker should claim the pending job.
	first, ok := store.Claim("job-1", "worker-1", 5*time.Second)
	if !ok {
		t.Fatal("first claim failed; want success")
	}

	if first.Status != JobProcessing {
		t.Fatalf("status = %q, want = %q", first.Status, JobProcessing)
	}

	if first.Owner != "worker-1" {
		t.Fatalf("owner = %q, want = worker-1", first.Owner)
	}

	// A second worker must not claim already processing job.
	if _, ok := store.Claim("job-1", "worker-2", 5*time.Second); ok {
		t.Fatal("second claim succeeded; want failure")
	}

	// A non-existent job must not be claimable.
	if _, ok := store.Claim("missing-job", "worker-2", 5*time.Second); ok {
		t.Fatal("claim for non-existent job succeeded; want failure")
	}
}

func TestClaimedJobRemainsProcessingAfterWorkerStops(t *testing.T) {
	store := NewJobStore(Job{
		ID:      "job-1",
		Payload: "process-payment",
	})

	// The first worker should claim the pending job.
	first, ok := store.Claim("job-1", "worker-1", 5*time.Second)
	if !ok {
		t.Fatal("first claim failed; want success")
	}

	if first.Status != JobProcessing {
		t.Fatalf("status = %q, want = %q", first.Status, JobProcessing)
	}

	if first.Owner != "worker-1" {
		t.Fatalf("owner = %q, want = worker-1", first.Owner)
	}

	// A claiming already processing job with other worker.
	_, ok = store.Claim("job-1", "worker-2", 5*time.Second)
	if ok {
		t.Fatal("second claim succeeded; want failure")
	}

	// Verify the job's actual stored state.
	stored, exists := store.Get("job-1")
	if !exists {
		t.Fatal("job not found; want it to exist")
	}

	if stored.Status != JobProcessing {
		t.Fatalf("job status = %v, want %q", stored.Status, JobProcessing)
	}

	if stored.Owner != "worker-1" {
		t.Fatalf("job owner = %q, want worker-1", stored.Owner)
	}
}

func TestExpiredLeaseAllowsOwnershipTransfer(t *testing.T) {
	now := time.Now()

	store := NewJobStore(Job{
		ID:      "job-1",
		Payload: "process-payment",
	})

	store.now = func() time.Time {
		return now
	}

	first, ok := store.Claim("job-1", "worker-1", 5*time.Second)
	if !ok {
		t.Fatal("worker-1 claim failed")
	}

	if first.Token != 1 {
		t.Fatalf("first token = %d, want 1", first.Token)
	}

	if _, ok = store.Claim("job-1", "worker-2", 5*time.Second); ok {
		t.Fatal("worker-2 claimed job with active lease")
	}

	now = now.Add(6 * time.Second)

	second, ok := store.Claim("job-1", "worker-2", 5*time.Second)
	if !ok {
		t.Fatal("worker-2 failed to claim expired job")
	}

	if second.Owner != "worker-2" {
		t.Fatalf("owner = %q, want worker-2", second.Owner)
	}

	if second.Token != 2 {
		t.Fatalf("second token = %d, want 2", second.Token)
	}
}

func TestStaleWorkerCannotCompleteReclaimedJob(t *testing.T) {
	now := time.Now()

	store := NewJobStore(Job{
		ID:      "job-1",
		Payload: "process-payment",
	})

	store.now = func() time.Time {
		return now
	}

	first, ok := store.Claim("job-1", "worker-1", 5*time.Second)
	if !ok {
		t.Fatal("worker-1 claim failed")
	}

	if first.Token != 1 {
		t.Fatalf("first token = %d, want 1", first.Token)
	}

	now = now.Add(6 * time.Second)

	second, ok := store.Claim("job-1", "worker-2", 5*time.Second)
	if !ok {
		t.Fatal("worker-2 failed to claim expired job")
	}

	if second.Owner != "worker-2" {
		t.Fatalf("owner = %q, want worker-2", second.Owner)
	}

	if second.Token != 2 {
		t.Fatalf("second token = %d, want 2", second.Token)
	}

	firstJobCompleted := store.Complete("job-1", "worker-1", first.Token)
	if firstJobCompleted {
		t.Fatal("job-1 marked completed by worker-1, want failure")
	}

	secondJobCompleted := store.Complete("job-1", "worker-2", second.Token)
	if !secondJobCompleted {
		t.Fatalf("job-1 not marked completed by worker-2, want successful completion")
	}

	jobStatus, exists := store.Get("job-1")
	if !exists {
		t.Fatal("job-1 not found")
	}

	if jobStatus.Status != JobCompleted {
		t.Fatalf("job-1 status = %q, want %q", jobStatus.Status, JobCompleted)
	}
}
