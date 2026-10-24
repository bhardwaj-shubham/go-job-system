package main

import "testing"

func TestProcessJob(t *testing.T) {
	job := Job{
		ID:      "job-1",
		Payload: "process application",
	}

	got := processJob(job)

	if got.JobID != job.ID {
		t.Fatalf("JobID = %q, want %q", got.JobID, job.ID)
	}

	want := "processed: " + job.Payload
	if got.Output != want {
		t.Fatalf("Output = %q, want %q", got.Output, want)
	}
}
