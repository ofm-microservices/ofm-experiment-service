package kubernetes

import "context"

// RunIDGenerator allocates monotonically increasing numeric identifiers for
// experiment runs while keeping the counter durable across service restarts.
type RunIDGenerator interface {
	Next(context.Context) (string, error)
}
