package kubernetes

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/ofm-microservices/ofm-experiment-service/internal/application"
	"github.com/ofm-microservices/ofm-experiment-service/internal/infra/projectionaudit"
)

type convergingProjectionAuditor struct {
	mu    sync.Mutex
	calls int
}

func (a *convergingProjectionAuditor) Audit(context.Context, string, string) (projectionaudit.Result, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.calls++
	if a.calls == 1 {
		return projectionaudit.Result{Entities: map[string]projectionaudit.EntityAudit{
			"user": {OutboxPending: 1},
		}, Pass: false}, nil
	}
	return projectionaudit.Result{Entities: map[string]projectionaudit.EntityAudit{
		"user": {MicroserviceCount: 1, MonolithCount: 1},
	}, Pass: true}, nil
}

func TestInsertResultWaitsForProjectionDrainWhenK6JobFailed(t *testing.T) {
	var persisted map[string]any
	clickhouse := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer r.Body.Close()
		if err := json.NewDecoder(r.Body).Decode(&persisted); err != nil {
			t.Errorf("decode persisted ClickHouse row: %v", err)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer clickhouse.Close()

	auditor := &convergingProjectionAuditor{}
	c := &client{
		clickhouse:                  clickhouse.URL,
		auditor:                     auditor,
		projectionAuditPollInterval: time.Millisecond,
	}
	err := c.insertResult(context.Background(), "2026-12-02T10:00:00Z", "2026-12-02T10:05:00Z",
		application.Job{RunID: "run-failed-k6", State: "FAILED"},
		map[string]string{"ofm.experiment.workload": "full-system"},
		map[string]any{"full_system_completed_flows": 1})
	if err != nil {
		t.Fatalf("insertResult() error = %v", err)
	}

	if auditor.calls != 2 {
		t.Fatalf("audit calls = %d, want 2 samples to observe CDC convergence", auditor.calls)
	}
	if persisted["projection_audit_pass"] != float64(1) {
		t.Errorf("persisted projection_audit_pass = %v, want 1", persisted["projection_audit_pass"])
	}
	if persisted["projection_pending"] != float64(0) {
		t.Errorf("persisted projection_pending = %v, want 0", persisted["projection_pending"])
	}
}
