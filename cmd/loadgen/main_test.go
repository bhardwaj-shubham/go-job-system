package main

import (
	"testing"
)

func TestRunVerificationValidate(t *testing.T) {
	tests := []struct {
		name     string
		result   runVerification
		expected int
		wantErr  bool
	}{
		{
			name: "all jobs completed and claimed once",
			result: runVerification{
				Total:       10,
				Completed:   10,
				ClaimedOnce: 10,
			},
			expected: 10,
			wantErr:  false,
		},
		{
			name: "one job pending",
			result: runVerification{
				Total:       10,
				Completed:   9,
				ClaimedOnce: 9,
				Unfinished:  1,
			},
			expected: 10,
			wantErr:  true,
		},
		{
			name: "one job processing",
			result: runVerification{
				Total:       10,
				Completed:   9,
				ClaimedOnce: 9,
				Unfinished:  1,
			},
			expected: 10,
			wantErr:  true,
		},
		{
			name: "one job reclaimed",
			result: runVerification{
				Total:       10,
				Completed:   10,
				ClaimedOnce: 9,
				Reclaimed:   1,
				Unfinished:  0,
			},
			expected: 10,
			wantErr:  true,
		},
		{
			name: "one job missing",
			result: runVerification{
				Total:       9,
				Completed:   9,
				ClaimedOnce: 9,
				Unfinished:  0,
			},
			expected: 10,
			wantErr:  true,
		},
		{
			name: "one unexpected extra job",
			result: runVerification{
				Total:       11,
				Completed:   11,
				ClaimedOnce: 11,
				Unfinished:  0,
			},
			expected: 10,
			wantErr:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.result.validate(tt.expected)

			if (err != nil) != tt.wantErr {
				t.Fatalf("validate() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}
