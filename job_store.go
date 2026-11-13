package main

import (
	"sync"
	"time"
)

type JobStatus string

const (
	JobPending    JobStatus = "PENDING"
	JobProcessing JobStatus = "PROCESSING"
	JobCompleted  JobStatus = "COMPLETED"
)

type StoredJob struct {
	Job            Job
	Status         JobStatus
	Owner          string
	Token          uint64
	LeaseExpiresAt time.Time
}

type JobStore struct {
	mu   sync.Mutex
	jobs map[string]StoredJob
	now  func() time.Time
}

func NewJobStore(jobs ...Job) *JobStore {
	store := &JobStore{
		jobs: make(map[string]StoredJob, len(jobs)),
		now:  time.Now,
	}

	for _, job := range jobs {
		store.jobs[job.ID] = StoredJob{
			Job:    job,
			Status: JobPending,
		}
	}

	return store
}

func (s *JobStore) Claim(jobID, workerID string, leaseDuration time.Duration) (StoredJob, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	job, exists := s.jobs[jobID]
	if !exists {
		return StoredJob{}, false
	}

	now := s.now()

	if job.Status == JobCompleted {
		return StoredJob{}, false
	}

	if job.Status == JobProcessing && now.Before(job.LeaseExpiresAt) {
		return StoredJob{}, false
	}

	job.Status = JobProcessing
	job.Owner = workerID
	job.Token++
	job.LeaseExpiresAt = now.Add(leaseDuration)

	s.jobs[jobID] = job

	return job, true
}

func (s *JobStore) Get(jobId string) (StoredJob, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	job, exists := s.jobs[jobId]
	return job, exists
}

func (s *JobStore) Complete(jobID, workerID string, token uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	job, exists := s.jobs[jobID]
	if !exists {
		return false
	}

	if job.Status != JobProcessing {
		return false
	}

	if job.Owner != workerID || job.Token != token {
		return false
	}

	if !s.now().Before(job.LeaseExpiresAt) {
		return false
	}

	job.Status = JobCompleted
	s.jobs[jobID] = job

	return true
}
