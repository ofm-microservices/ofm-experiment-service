package kubernetes

import (
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
)

func TestCollectFallbackMetricsWithEmptyHistogramRemainsPersistable(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		query := r.URL.Query().Get("query")
		value := "7"
		if strings.HasPrefix(query, "histogram_quantile") {
			value = "NaN"
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"status":"success","data":{"result":[{"metric":{},"value":[1,%q]}]}}`, value)
	}))
	defer server.Close()

	c := &client{prometheus: server.URL, http: server.Client()}
	annotations := map[string]string{"ofm.metrics.available": "true"}
	for name := range fallbackCounterQueries {
		annotations["ofm.metrics.baseline."+name] = strconv.Itoa(0)
	}
	metrics := c.collectFallbackMetrics(t.Context(), annotations, "2026-12-01T10:00:00Z", "2026-12-01T10:05:00Z")

	if !metrics.Available {
		t.Fatalf("counter metrics should remain available when the histogram has no samples: %s", metrics.Error)
	}
	if math.IsNaN(metrics.P95Millis) || math.IsInf(metrics.P95Millis, 0) {
		t.Fatalf("fallback p95 must be finite for ClickHouse JSON, got %v", metrics.P95Millis)
	}
	if metrics.Error == "" {
		t.Fatal("missing histogram samples should be recorded as a latency collection error")
	}
	if metrics.FaultInjected != 7 || metrics.Accepted != 7 || metrics.Requests != 14 {
		t.Fatalf("fallback counters were not preserved: %+v", metrics)
	}
	if _, err := json.Marshal(map[string]any{"fallback_p95_duration_ms": metrics.P95Millis}); err != nil {
		t.Fatalf("collected fallback metrics cannot be serialized for ClickHouse: %v", err)
	}
}

func TestFaultCounterMeasuresGatewayRequestsRatherThanBackendRPCAttempts(t *testing.T) {
	query := fallbackCounterQueries["fault"]
	if !strings.Contains(query, `service="api-gateway"`) {
		t.Fatalf("fault counter query must select gateway-observed requests, got %q", query)
	}
}
