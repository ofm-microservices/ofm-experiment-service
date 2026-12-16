package kubernetes

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const (
	runIDSequenceConfigMap = "experiment-run-id-sequence"
	runIDSequenceKey       = "last_id"
	runIDSequenceAttempts  = 12
)

type runIDGenerator struct {
	client *client
}

type runIDSequence struct {
	Metadata struct {
		ResourceVersion string `json:"resourceVersion"`
	} `json:"metadata"`
	Data map[string]string `json:"data"`
}

func newRunIDGenerator(c *client) (RunIDGenerator, error) {
	if c == nil {
		return nil, errNilRunIDGeneratorClient
	}
	return &runIDGenerator{client: c}, nil
}

func (g *runIDGenerator) Next(ctx context.Context) (string, error) {
	collection := "/api/v1/namespaces/" + url.PathEscape(g.client.namespace) + "/configmaps"
	resource := collection + "/" + runIDSequenceConfigMap
	for attempt := 0; attempt < runIDSequenceAttempts; attempt++ {
		var sequence runIDSequence
		err := g.client.request(ctx, http.MethodGet, resource, nil, &sequence)
		if isKubernetesStatus(err, http.StatusNotFound) {
			lastID, err := g.maxPersistedRunID(ctx)
			if err != nil {
				return "", err
			}
			initial := map[string]any{
				"apiVersion": "v1",
				"kind":       "ConfigMap",
				"metadata": map[string]string{
					"name":      runIDSequenceConfigMap,
					"namespace": g.client.namespace,
				},
				"data": map[string]string{runIDSequenceKey: strconv.FormatInt(lastID, 10)},
			}
			err = g.client.request(ctx, http.MethodPost, collection, initial, nil)
			if isKubernetesStatus(err, http.StatusConflict) {
				if err := waitRunIDRetry(ctx, attempt); err != nil {
					return "", err
				}
				continue
			}
			if err != nil {
				return "", fmt.Errorf("create run ID sequence: %w", err)
			}
			continue
		}
		if err != nil {
			return "", fmt.Errorf("read run ID sequence: %w", err)
		}
		lastID, err := strconv.ParseInt(sequence.Data[runIDSequenceKey], 10, 64)
		if err != nil || lastID < 0 {
			return "", errRunIDSequenceInvalid
		}
		if lastID == math.MaxInt64 {
			return "", errRunIDSequenceExhausted
		}
		nextID := lastID + 1
		patch := map[string]any{
			"metadata": map[string]string{"resourceVersion": sequence.Metadata.ResourceVersion},
			"data":     map[string]string{runIDSequenceKey: strconv.FormatInt(nextID, 10)},
		}
		err = g.client.request(ctx, http.MethodPatch, resource, patch, nil)
		if isKubernetesStatus(err, http.StatusConflict) {
			if err := waitRunIDRetry(ctx, attempt); err != nil {
				return "", err
			}
			continue
		}
		if err != nil {
			return "", fmt.Errorf("advance run ID sequence: %w", err)
		}
		return strconv.FormatInt(nextID, 10), nil
	}
	return "", errRunIDSequenceContended
}

func (g *runIDGenerator) maxPersistedRunID(ctx context.Context) (int64, error) {
	if strings.TrimSpace(g.client.clickhouse) == "" {
		return 0, nil
	}
	query := "SELECT max(toUInt64OrZero(run_id)) FROM ofm_load_test_runs FORMAT TabSeparated"
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, g.client.clickhouse+"/?query="+url.QueryEscape(query), nil)
	if err != nil {
		return 0, err
	}
	if g.client.clickhouseUser != "" {
		request.SetBasicAuth(g.client.clickhouseUser, g.client.clickhousePassword)
	}
	response, err := g.client.http.Do(request)
	if err != nil {
		return 0, fmt.Errorf("read highest persisted run ID: %w", err)
	}
	defer response.Body.Close()
	if response.StatusCode >= http.StatusMultipleChoices {
		body, _ := io.ReadAll(io.LimitReader(response.Body, 4096))
		return 0, fmt.Errorf("read highest persisted run ID: ClickHouse returned %s: %s", response.Status, strings.TrimSpace(string(body)))
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, 128))
	if err != nil {
		return 0, fmt.Errorf("read highest persisted run ID: %w", err)
	}
	value := strings.TrimSpace(string(body))
	if value == "" {
		return 0, nil
	}
	lastID, err := strconv.ParseUint(value, 10, 64)
	if err != nil || lastID > math.MaxInt64 {
		return 0, errRunIDSequenceInvalid
	}
	return int64(lastID), nil
}

func isKubernetesStatus(err error, code int) bool {
	var apiErr *kubernetesAPIError
	return errors.As(err, &apiErr) && apiErr.code == code
}

func waitRunIDRetry(ctx context.Context, attempt int) error {
	timer := time.NewTimer(time.Duration(attempt+1) * 5 * time.Millisecond)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
