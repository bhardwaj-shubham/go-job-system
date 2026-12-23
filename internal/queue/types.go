package queue

import (
	"errors"
	"time"
)

type Job struct {
	ID      string
	Payload string
}

type JobResult struct {
	JobID  string
	Output string
}

type JobStatus string

const (
	JobPending    JobStatus = "PENDING"
	JobProcessing JobStatus = "PROCESSING"
	JobCompleted  JobStatus = "COMPLETED"
	JobFailed     JobStatus = "FAILED"
)

type ClaimedJob struct {
	Job            Job
	Status         JobStatus
	Owner          string
	FencingToken   int64
	LeaseExpiresAt time.Time
}

type RetryConfig struct {
	MaxAttempts  int
	InitialDelay time.Duration
	MaxDelay     time.Duration
}

var (
	ErrJobAlreadyExists = errors.New("job already exists")
	ErrLockContention   = errors.New("job completion lock contention: retry budget exhausted")
	ErrAmbiguousCommit  = errors.New("job completion commit outcome unknown")
)
