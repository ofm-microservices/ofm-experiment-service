package kubernetes

import (
	"errors"
	"fmt"
)

var (
	errNilRunIDGeneratorClient = errors.New("run ID generator requires a Kubernetes client")
	errRunIDSequenceExhausted  = errors.New("experiment run ID sequence is exhausted")
	errRunIDSequenceInvalid    = errors.New("experiment run ID sequence is invalid")
	errRunIDSequenceContended  = errors.New("could not allocate an experiment run ID after repeated conflicts")
)

type kubernetesAPIError struct {
	code   int
	status string
	body   string
}

func (e *kubernetesAPIError) Error() string {
	return fmt.Sprintf("kubernetes %s: %s", e.status, e.body)
}
