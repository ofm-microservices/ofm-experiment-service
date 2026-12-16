package kubernetes

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

type prometheusValue struct {
	Value []any `json:"value"`
}

type prometheusResponse struct {
	Status string `json:"status"`
	Error  string `json:"error"`
	Data   struct {
		Result []prometheusValue `json:"result"`
	} `json:"data"`
}

type fallbackMetrics struct {
	FaultInjected uint64
	Accepted      uint64
	Requests      uint64
	ReadRequests  uint64
	WriteRequests uint64
	WriteAccepted uint64
	P95Millis     float64
	Available     bool
	Error         string
}

type httpRequestMetrics struct {
	MicroserviceRequests uint64
	MonolithRequests     uint64
	Version              int
	Available            bool
	Error                string
}

var httpRequestCounterQueries = map[string]string{
	"microservices": "sum(increase(ofm_gateway_backend_requests_total{service=\"api-gateway\",backend=\"microservice\",result=\"success\"}[%ds]))",
	"monolith":      "sum(increase(ofm_gateway_backend_requests_total{service=\"api-gateway\",backend=\"monolith\",result=\"success\"}[%ds]))",
}

var fallbackCounterQueries = map[string]string{
	"fault":          "sum(ofm_fault_injected_requests_total{service=\"api-gateway\"})",
	"accepted":       "sum(ofm_migration_fallback_requests_total{service=\"api-gateway\",result=\"accepted\"})",
	"failed":         "sum(ofm_migration_fallback_requests_total{service=\"api-gateway\",result=\"failed\"})",
	"read_accepted":  "sum(ofm_migration_fallback_requests_total{service=\"api-gateway\",kind=\"read\",result=\"accepted\"})",
	"read_failed":    "sum(ofm_migration_fallback_requests_total{service=\"api-gateway\",kind=\"read\",result=\"failed\"})",
	"write_accepted": "sum(ofm_migration_fallback_requests_total{service=\"api-gateway\",kind=\"write\",result=\"accepted\"})",
	"write_failed":   "sum(ofm_migration_fallback_requests_total{service=\"api-gateway\",kind=\"write\",result=\"failed\"})",
}

func (c *client) prometheusSnapshot(ctx context.Context) (map[string]float64, error) {
	if c.prometheus == "" {
		return nil, errors.New("Prometheus URL is not configured")
	}
	values := make(map[string]float64, len(fallbackCounterQueries))
	for name, query := range fallbackCounterQueries {
		value, err := c.prometheusQuery(ctx, query)
		if err != nil {
			return nil, fmt.Errorf("read %s counter: %w", name, err)
		}
		values[name] = value
	}
	return values, nil
}

func (c *client) collectFallbackMetrics(ctx context.Context, annotations map[string]string, started, finished string) fallbackMetrics {
	result := fallbackMetrics{}
	if annotations["ofm.metrics.available"] != "true" {
		result.Error = annotations["ofm.metrics.error"]
		if result.Error == "" {
			result.Error = "Prometheus baseline was unavailable"
		}
		return result
	}
	baseline := make(map[string]float64, len(fallbackCounterQueries))
	for name := range fallbackCounterQueries {
		baseline[name], _ = strconv.ParseFloat(annotations["ofm.metrics.baseline."+name], 64)
	}
	current, err := c.prometheusSnapshot(ctx)
	if err != nil {
		result.Error = err.Error()
		return result
	}
	delta := func(name string) uint64 {
		difference := current[name] - baseline[name]
		if difference < 0 {
			return 0
		}
		return uint64(difference + 0.5)
	}
	result.FaultInjected = delta("fault")
	result.Accepted = delta("accepted")
	result.Requests = result.Accepted + delta("failed")
	result.ReadRequests = delta("read_accepted") + delta("read_failed")
	result.WriteRequests = delta("write_accepted") + delta("write_failed")
	result.WriteAccepted = delta("write_accepted")
	// Counter collection succeeded. A missing/empty latency histogram should
	// not discard usable fallback counts or make the ClickHouse result row
	// impossible to serialize.
	result.Available = true
	startTime, startErr := time.Parse(time.RFC3339Nano, started)
	finishTime, finishErr := time.Parse(time.RFC3339Nano, finished)
	if startErr == nil && finishErr == nil && finishTime.After(startTime) {
		window := finishTime.Sub(startTime).Round(time.Second)
		p95Query := fmt.Sprintf("histogram_quantile(0.95, sum by (le) (increase(ofm_migration_fallback_duration_seconds_bucket{service=\"api-gateway\"}[%ds]))) * 1000", max(1, int(window.Seconds())))
		result.P95Millis, err = c.prometheusQuery(ctx, p95Query)
		if err != nil {
			result.Error = "fallback counters collected; latency query failed: " + err.Error()
			return result
		}
	}
	return result
}

func (c *client) collectHTTPRequestMetrics(ctx context.Context, started, finished string) httpRequestMetrics {
	result := httpRequestMetrics{}
	if c.prometheus == "" {
		result.Error = "Prometheus URL is not configured"
		return result
	}
	startTime, startErr := time.Parse(time.RFC3339Nano, started)
	finishTime, finishErr := time.Parse(time.RFC3339Nano, finished)
	if startErr != nil || finishErr != nil || !finishTime.After(startTime) {
		result.Error = "experiment start/end timestamps are unavailable"
		return result
	}
	windowSeconds := int(math.Ceil(finishTime.Sub(startTime).Seconds()))
	windowSeconds = max(windowSeconds, 1)
	finishAt := finishTime.UTC().Format(time.RFC3339Nano)
	for name, queryTemplate := range httpRequestCounterQueries {
		value, err := c.prometheusQueryAt(ctx, fmt.Sprintf(queryTemplate, windowSeconds), finishAt)
		if err != nil {
			result.Error = fmt.Sprintf("read %s HTTP request counter: %v", name, err)
			return result
		}
		count := uint64(math.Max(0, math.Round(value)))
		if name == "microservices" {
			result.MicroserviceRequests = count
		} else {
			result.MonolithRequests = count
		}
	}
	result.Available = true
	result.Version = 2
	return result
}

func (c *client) prometheusQuery(ctx context.Context, query string) (float64, error) {
	return c.prometheusQueryAt(ctx, query, "")
}

func (c *client) prometheusQueryAt(ctx context.Context, query, at string) (float64, error) {
	queryURL := url.Values{}
	queryURL.Set("query", query)
	if at != "" {
		queryURL.Set("time", at)
	}
	endpoint := strings.TrimRight(c.prometheus, "/") + "/api/v1/query?" + queryURL.Encode()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return 0, err
	}
	response, err := c.http.Do(request)
	if err != nil {
		return 0, err
	}
	defer response.Body.Close()
	if response.StatusCode >= http.StatusMultipleChoices {
		return 0, fmt.Errorf("Prometheus query returned %s", response.Status)
	}
	var decoded prometheusResponse
	if err := json.NewDecoder(response.Body).Decode(&decoded); err != nil {
		return 0, err
	}
	if decoded.Status != "success" {
		return 0, fmt.Errorf("Prometheus query failed: %s", decoded.Error)
	}
	if len(decoded.Data.Result) == 0 {
		return 0, nil
	}
	if len(decoded.Data.Result[0].Value) != 2 {
		return 0, errors.New("Prometheus returned an invalid sample")
	}
	text, ok := decoded.Data.Result[0].Value[1].(string)
	if !ok {
		return 0, errors.New("Prometheus returned a non-string sample value")
	}
	value, err := strconv.ParseFloat(text, 64)
	if err != nil {
		return 0, err
	}
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return 0, fmt.Errorf("Prometheus returned a non-finite sample %q", text)
	}
	return value, nil
}
