package http

import (
	"encoding/json"
	"fmt"

	"github.com/ofm-microservices/ofm-experiment-service/internal/application"
)

type jobDetailsPayload struct {
	RunID            string `json:"run_id"`
	State            string `json:"state"`
	Message          string `json:"message,omitempty"`
	DurationSeconds  int    `json:"duration_seconds,omitempty"`
	RemainingSeconds int    `json:"remaining_seconds,omitempty"`
}

type jobDetailsPayloadMapper struct{}

// NewJobDetailsPayloadMapper builds the presentation mapper for fields shown
// in a run's polled job details.
func NewJobDetailsPayloadMapper() JobDetailsPayloadMapper {
	return jobDetailsPayloadMapper{}
}

func (jobDetailsPayloadMapper) Map(job application.Job) (string, error) {
	payload := jobDetailsPayload{
		RunID:            job.RunID,
		State:            job.State,
		Message:          job.Message,
		DurationSeconds:  job.DurationSeconds,
		RemainingSeconds: job.RemainingSeconds,
	}
	data, err := json.MarshalIndent(payload, "", "  ")
	if err != nil {
		return "", fmt.Errorf("%w: %w", errMarshalJobDetailsPayload, err)
	}
	return string(data), nil
}
