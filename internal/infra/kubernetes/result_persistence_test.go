package kubernetes

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/ofm-microservices/ofm-experiment-service/internal/application"
)

func TestInsertResultPersistsRunAvailabilityFlags(t *testing.T) {
	var insertQuery string
	var persisted map[string]any
	clickhouse := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		insertQuery = r.URL.Query().Get("query")
		defer r.Body.Close()
		if err := json.NewDecoder(r.Body).Decode(&persisted); err != nil {
			t.Errorf("decode ClickHouse row: %v", err)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer clickhouse.Close()
	prometheus := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"status":"success","data":{"result":[{"value":[0,"123"]}]}}`))
	}))
	defer prometheus.Close()

	c := &client{clickhouse: clickhouse.URL, prometheus: prometheus.URL, http: prometheus.Client()}
	err := c.insertResult(context.Background(), "2026-12-05T19:00:00Z", "2026-12-05T19:05:00Z",
		application.Job{RunID: "run-availability", State: "COMPLETED"},
		map[string]string{
			"ofm.experiment.workload":            "resilience",
			"ofm.experiment.read_rps":            "10",
			"ofm.experiment.write_rps":           "3",
			"ofm.experiment.duration_seconds":    "300",
			"ofm.experiment.fault_outage_target": "gig-service",
			"ofm.experiment.fault_rate":          "5",
		},
		map[string]any{"checks_failed": 0, "http_requests": 100, "full_system_completed_flows": 1, "projection_audit_pass": true})
	if err != nil {
		t.Fatalf("insertResult() error = %v", err)
	}

	for _, column := range []string{"http_request_metrics_available", "run_parameters_available"} {
		if !strings.Contains(insertQuery, column) {
			t.Errorf("ClickHouse INSERT omits %q: %s", column, insertQuery)
		}
	}
	if got := persisted["http_request_metrics_available"]; got != float64(1) {
		t.Errorf("http_request_metrics_available = %v, want 1", got)
	}
	if got := persisted["run_parameters_available"]; got != float64(1) {
		t.Errorf("run_parameters_available = %v, want 1", got)
	}
}
