package kubernetes

const defaultFullSystemDrainTimeout = "120s"

// fullSystemDrainEnvironment stops workload iterations at the configured load
// boundary and reserves a separate period for realtime observation and
// projection reconciliation. No business HTTP flow should continue in grace.
func fullSystemDrainEnvironment(timeout string) []map[string]string {
	return []map[string]string{
		{"name": "OFM_FULL_K6_GRACEFUL_STOP", "value": "0s"},
		{"name": "OFM_FULL_K6_DRAIN_TIMEOUT", "value": timeout},
	}
}
