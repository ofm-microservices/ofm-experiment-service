FROM grafana/k6:latest
COPY k6/full-system.js /work/full-system.js
COPY k6/resilience.js /work/resilience.js
COPY k6/formdata.js /work/formdata.js
COPY k6/dispute_retry.js /work/dispute_retry.js
COPY k6/retry_policy.js /work/retry_policy.js
COPY k6/payment_flow.js /work/payment_flow.js
COPY k6/fault_target.js /work/fault_target.js
COPY k6/flow_identity.js /work/flow_identity.js
COPY k6/execution_context.js /work/execution_context.js
COPY k6/upload_url.js /work/upload_url.js
COPY k6/upload_status.js /work/upload_status.js
COPY k6/gig_draft.js /work/gig_draft.js
COPY k6/chat_message_flow.js /work/chat_message_flow.js
ENTRYPOINT ["k6"]
