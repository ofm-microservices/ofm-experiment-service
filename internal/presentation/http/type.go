package http

import "github.com/ofm-microservices/ofm-experiment-service/internal/application"

// JobDetailsPayloadMapper projects a Kubernetes job into the fields shown on
// the experiment detail page, excluding Kubernetes resource names.
type JobDetailsPayloadMapper interface {
	Map(application.Job) (string, error)
}

// ExperimentDetailsData is the presentation model shared by durable run
// records and live Kubernetes job details.
type ExperimentDetailsData struct {
	RunID        string
	State        string
	Summary      string
	DurationInfo string
	Payload      string
	PollURL      string
	StopURL      string
}
