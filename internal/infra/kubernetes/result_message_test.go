package kubernetes

import "testing"

func TestExperimentResultMessageFailsWhenFullSystemFlowsAbort(t *testing.T) {
	message := experimentResultMessage(map[string]any{
		"checks_failed":               float64(0),
		"projection_audit_pass":       true,
		"full_system_completed_flows": float64(24),
		"full_system_aborted_flows":   float64(4),
	})

	if message != "FAILED: 4 full-system business flows aborted" {
		t.Fatalf("experimentResultMessage() = %q, want failure for aborted flows", message)
	}
}

func TestExperimentResultMessagePassesWhenNoFlowsAbort(t *testing.T) {
	message := experimentResultMessage(map[string]any{
		"checks_failed":               float64(0),
		"projection_audit_pass":       true,
		"full_system_completed_flows": float64(24),
		"full_system_aborted_flows":   float64(0),
	})

	if message != "Experiment finished without reported k6 or projection failures" {
		t.Fatalf("experimentResultMessage() = %q, want pass message", message)
	}
}

func TestPersistedResultStateNeverPassesFailedKubernetesJob(t *testing.T) {
	tests := []struct {
		name    string
		job     string
		message string
		want    string
	}{
		{name: "failed job with missing-summary fallback message", job: "FAILED", message: "Experiment finished without reported k6 or projection failures", want: "FAILED"},
		{name: "failed job with no message", job: "FAILED", want: "FAILED"},
		{name: "successful job with failed experiment summary", job: "COMPLETED", message: "FAILED: 1 k6 checks failed", want: "FAILED"},
		{name: "successful job with clean summary", job: "COMPLETED", message: "Experiment finished without reported k6 or projection failures", want: "PASS"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := persistedResultState(test.job, test.message); got != test.want {
				t.Fatalf("persistedResultState(%q, %q) = %q, want %q", test.job, test.message, got, test.want)
			}
		})
	}
}

func TestFailedJobWithoutSummaryGetsActionableFailureMessage(t *testing.T) {
	message := resultMessageForJob("FAILED", "Experiment finished without reported k6 or projection failures")
	if message != "FAILED: Kubernetes Job failed; k6 summary unavailable" {
		t.Fatalf("resultMessageForJob() = %q, want explicit failed-job summary", message)
	}
}
