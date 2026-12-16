# OFM Experiment Service

Local experiment control plane. Starts k6 Kubernetes Jobs, records runs in ClickHouse and audits migration projections.

## Ownership and flow

HTTP UI/API → Kubernetes Job → k6 → API Gateway; ClickHouse and PostgreSQL/Kafka audit.

## Technologies and libraries

Go, Kubernetes clients, ClickHouse, pgx, kafka-go, Prometheus, OTel HTTP/OTLP, zap, templ, k6 JS.

| Library | Role |
|---|---|
| `pgx/v5` and `sqlx` | PostgreSQL driver and SQL convenience layer for the service-owned write model. |
| ClickHouse client | Persist and query experiment run history. |
| Kubernetes client libraries | Create and observe k6 Jobs through the Kubernetes API. |
| `segmentio/kafka-go` | Kafka consumer/producer integration for event, CDC, or recovery flows. |
| `go.uber.org/zap` / `ofm-common/pkg/logging` | Structured JSON application logs. |
| `prometheus/client_golang` / shared metrics | Counters, histograms and `/metrics` exposition. |
| OpenTelemetry SDK + OTLP | Distributed trace creation/export; HTTP/gRPC instrumentation where the service has those boundaries. |

## Environment variables

| Variable | Required / default | Purpose |
|---|---|---|
| `CLICKHOUSE_PASSWORD` | Optional; unset unless needed | Secret or credential. Supply through a local secret or deployment secret; do not commit real values. |
| `CLICKHOUSE_URL` | Optional; unset unless needed | ClickHouse run-history connection or credentials. |
| `CLICKHOUSE_USER` | Optional; unset unless needed | ClickHouse run-history connection or credentials. |
| `EXPERIMENT_URL` | Optional; default is configured in code | Endpoint or service URL. |
| `K6_FIXTURE_BUYER_ID` | Optional; unset unless needed | k6 image or optional experiment fixture input. |
| `K6_FIXTURE_GIG_ID` | Optional; unset unless needed | k6 image or optional experiment fixture input. |
| `K6_FIXTURE_ORDER_ID` | Optional; unset unless needed | k6 image or optional experiment fixture input. |
| `K6_FIXTURE_PASSWORD` | Optional; unset unless needed | Secret or credential. Supply through a local secret or deployment secret; do not commit real values. |
| `K6_FIXTURE_REVIEW_ORDER_ID` | Optional; unset unless needed | k6 image or optional experiment fixture input. |
| `K6_FIXTURE_USERNAME` | Optional; unset unless needed | k6 image or optional experiment fixture input. |
| `K6_IMAGE` | Optional; unset unless needed | k6 image or optional experiment fixture input. |
| `K6_ORDER_ID` | Optional; unset unless needed | k6 image or optional experiment fixture input. |
| `K6_PACKAGE_ID` | Optional; unset unless needed | k6 image or optional experiment fixture input. |
| `K6_USER_READ_USERNAME` | Optional; unset unless needed | k6 image or optional experiment fixture input. |
| `KAFKA_BROKERS` | Optional; unset unless needed | Comma-separated Kafka bootstrap broker addresses. |
| `MAX_VUS` | Optional; unset unless needed | Maximum virtual users allowed by the experiment runner. |
| `OFM_AUDIT_MONOLITH_URL` | Optional; unset unless needed | PostgreSQL connection used to audit projected data. |
| `OFM_AUDIT_GIG_URL` | Optional; unset unless needed | PostgreSQL connection used to audit the gig projection. |
| `OFM_AUDIT_ORDER_URL` | Optional; unset unless needed | PostgreSQL connection used to audit the order projection. |
| `OFM_AUDIT_PAYMENT_URL` | Optional; unset unless needed | PostgreSQL connection used to audit the payment projection. |
| `OFM_AUDIT_REVIEW_URL` | Optional; unset unless needed | PostgreSQL connection used to audit the review projection. |
| `OFM_AUDIT_USER_URL` | Optional; unset unless needed | PostgreSQL connection used to audit the user projection. |
| `OFM_AUDIT_AUTH_URL` | Optional; unset unless needed | PostgreSQL connection used to audit the auth projection. |
| `OFM_AUDIT_FILE_URL` | Optional; unset unless needed | PostgreSQL connection used to audit the file projection. |
| `OFM_AUDIT_CHAT_URL` | Optional; unset unless needed | PostgreSQL connection used to audit the chat projection. |
| `OFM_AUDIT_ORDER_SAGA_URL` | Optional; unset unless needed | PostgreSQL connection used to audit the order saga projection. |
| `OFM_AUDIT_REGISTRATION_URL` | Optional; unset unless needed | PostgreSQL connection used to audit the registration projection. |
| `OFM_PROJECTION_AUDIT_WAIT_SECONDS` | Optional; unset unless needed | Service-specific setting; see the owning config package for behavior. |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | Optional; unset unless needed | OpenTelemetry exporter endpoint or protocol. |
| `PORT` | Optional; default is configured in code | Listener port. |
| `PROMETHEUS_URL` | Optional; unset unless needed | Endpoint or service URL. |
| `RUNNER_NAMESPACE` | Optional; unset unless needed | Kubernetes namespace where experiment Jobs are created. |

The table follows the runtime configuration in `config/` (or `internal/config/`). See [`.env.example`](.env.example) for a local template. Never commit real credentials.

## Observability

Services use Uber `zap` structured JSON logs, Prometheus metrics and OpenTelemetry traces. Logs flow through Vector to ClickHouse/Grafana; Prometheus scrapes metrics; OTLP traces flow through the Collector to Tempo/Grafana. See observability configuration in [ofm-infra](https://github.com/ofm-microservices/ofm-infra).

## Tests

`go test ./...` runs Go unit tests; `node --test k6/*.test.js` runs the Node.js tests for k6 JavaScript modules. Ginkgo/Gomega are used in selected Go suites. Actual experiment execution is an infrastructure-backed system test that needs k3d/Kubernetes and the configured services.

## Run and deploy

```sh
go run ./cmd/load-test-service
go run ./cmd/capacity-controller
go test ./...
```

Build service/k6 images from their Dockerfiles and deploy via ofm-infra. Full experiments need Kubernetes, gateway, ClickHouse and audit dependencies.

## Related references

- Shared contracts: [ofm-common](https://github.com/ofm-microservices/ofm-common)
- Local infrastructure: [ofm-infra](https://github.com/ofm-microservices/ofm-infra)
