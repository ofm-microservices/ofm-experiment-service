package kubernetes

import "testing"

func TestFullSystemDrainStopsWorkloadAtLoadBoundaryAndKeepsProjectionGrace(t *testing.T) {
	env := fullSystemDrainEnvironment("120s")
	values := make(map[string]string, len(env))
	for _, item := range env {
		values[item["name"]] = item["value"]
	}

	if got := values["OFM_FULL_K6_DRAIN_TIMEOUT"]; got != "120s" {
		t.Fatalf("drain timeout = %q, want 120s", got)
	}
	if got := values["OFM_FULL_K6_GRACEFUL_STOP"]; got != "0s" {
		t.Fatalf("workload graceful stop = %q, want 0s so no business requests continue into projection grace", got)
	}
}
