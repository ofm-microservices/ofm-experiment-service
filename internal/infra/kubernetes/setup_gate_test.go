package kubernetes

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestWaitForIdentitySetupWaitsForK6ReadyMarker(t *testing.T) {
	var logReads atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/v1/namespaces/ofm/pods/run-k6/log":
			if logReads.Add(1) == 1 {
				_, _ = fmt.Fprint(w, "k6 setup still registering identities")
				return
			}
			// K6 console output is wrapped by the runtime as an escaped message.
			_, _ = fmt.Fprint(w, `time="2026-12-07T18:06:00Z" level=info msg="{\"event\":\"full-system.setup.identities_ready\"}" source=console`)
		case strings.HasPrefix(r.URL.Path, "/api/v1/namespaces/ofm/pods"):
			_, _ = fmt.Fprint(w, `{"items":[{"metadata":{"name":"run-k6"}}]}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	client := &client{namespace: "ofm", api: server.URL, token: "test-token", http: server.Client()}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.waitForIdentitySetup(ctx, "run"); err != nil {
		t.Fatalf("waitForIdentitySetup() error = %v", err)
	}
	if got := logReads.Load(); got < 2 {
		t.Fatalf("read k6 logs %d times, want at least 2 before readiness", got)
	}
}
