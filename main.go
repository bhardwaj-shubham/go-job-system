package main

import "fmt"

type Job struct {
	ID      string
	Payload string
}

type JobResult struct {
	JobID  string
	Output string
}

func processJob(job Job) JobResult {
	return JobResult{
		JobID:  job.ID,
		Output: "processed: " + job.Payload,
	}
}

func main() {
	job := Job{
		ID:      "job-1",
		Payload: "process application",
	}

	result := processJob(job)
	fmt.Printf("Job %s - %s\n", result.JobID, result.Output)

}
