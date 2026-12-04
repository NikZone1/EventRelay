# EventRelay project status

Verified: 2026-11-14 (Asia/Calcutta)

## Current state

Phase 5 implementation is complete. All eight Phase 5 milestones are implemented and verified to the extent possible in the current environment. One real HTTPS receiver verification item remains blocked by Avast Web/Mail Shield TLS interception. Phase 6 - Testing and Failure Scenarios - is next.

## Phase 5 completion handover

The eight Phase 5 milestones are complete:

1. Event ingestion API, authentication, validation, and tenant-scoped idempotency.
2. PostgreSQL event persistence and transactional outbox insertion.
3. Outbox leasing, retry scheduling, exponential backoff, and crash recovery.
4. Kafka producer reliability and at-least-once publication behavior.
5. Kafka consumer validation, persistence ordering, redelivery, and offset safety.
6. Delivery creation, leasing, webhook sending, retry handling, and persistence-failure recovery.
7. Dead-letter handling, replay, security controls, shutdown behavior, and operational configuration.
8. Integration and regression verification, including the isolated live API-to-Kafka-to-PostgreSQL pipeline.

The final regression rerun recorded 32 passing non-HTTPS scripts with zero failures. The real HTTPS receiver test remains available through `node scripts/test-http-transport.js`; it dynamically generates its matching certificate and private key and is ready to run in a clean environment.

Outstanding limitation: this Windows environment has Avast Web/Mail Shield interception on localhost TLS. Consequently, the HTTPS receiver test reports `UNABLE_TO_VERIFY_LEAF_SIGNATURE` and is not claimed as passed. TLS verification remains enabled.

Next phase: Phase 6 - Testing and Failure Scenarios.

EventRelay is an existing Node.js ES-module backend using Express, PostgreSQL, KafkaJS, a transactional outbox, delivery workers, retry/dead-letter handling, and replay support. The repository uses root-level `config`, `controllers`, `migrations`, `models`, `routes`, `services`, `workers`, and `scripts` directories; there is no `src` directory.

Milestones 0–7 are treated as complete based on the project context and existing implementation. Milestone 8.4 is complete; Milestone 8.5 is next.

## Verified repository facts

- `README.md` and `package.json` are present.
- `AGENTS.md` and this file now contain project guidance/status; both were empty before this inspection.
- The working tree contains pre-existing user changes. No application code was changed during this status inspection.
- Kafka producer reliability changes are present in `config/kafka.js`.
- Kafka consumer reliability code is present in `services/kafkaMessage.js` and `workers/delivery.js`; the associated unit test script is `scripts/test-kafka-message.js`.
- Outbox lease support is present in `models/outbox.js` and migration `1791958252573_add-outbox-publisher-leases.js`.
- Migration `1792700000000_add-outbox-retry-scheduling.js` exists in the repository and adds `outbox_events.next_attempt_at` plus a retry-claim index.

## Local migration ledger

The local PostgreSQL `pgmigrations` table was inspected read-only. It records these nine migrations, including the outbox retry-scheduling migration:

1. `202610110001_create_tenants_and_api_keys`
2. `202610110002_create_events_and_outbox`
3. `1791707475506_enforce-event-payload-object`
4. `1791958252573_add-outbox-publisher-leases`
5. `1792256130743_create-endpoints-subscriptions-deliveries`
6. `1792259015955_add-delivery-claim-leases`
7. `1792500000000_add-delivery-retry-policy`
8. `1792600000000_add-delivery-replay-audit`
9. `1792700000000_add-outbox-retry-scheduling`

No migration was run by this inspection.

## Milestone 8.4 implementation — complete

The schema migration is applied and outbox retry scheduling is integrated into application behavior:

- `claimOutboxEvents` selects only unpublished rows whose `next_attempt_at` is due; legacy `NULL` schedules are immediately due.
- `releaseOutboxClaim` clears the lease, records `last_error`, and persists the next retry timestamp.
- `publishOutboxBatch` uses full-jitter exponential backoff with a 5-second initial cap and a 15-minute maximum cap, with no retry-count limit.
- Lease expiration remains the crash-recovery mechanism.
- Kafka publication still happens before the database `published_at` update. If marking fails after Kafka acknowledgement, the record remains unpublished and can be published again, preserving at-least-once semantics.
- `scripts/test-outbox-retry.js` covers policy bounds, failed publishing, due filtering, lease recovery, and the Kafka-acknowledgement/mark-failure duplicate window.

## Verification

Passed assertions:

- `node --check models/outbox.js`
- `node --check services/outbox.js`
- `node --check scripts/test-outbox-retry.js`
- `node scripts/test-outbox-retry.js`

Passed isolated integration assertions:

- `node scripts/test-outbox-recovery.js`
- `node scripts/test-concurrent-claims.js`
- `node scripts/test-kafka-ack-crash.js`

Blocked Kafka integration tests:

- `node scripts/test-outbox-publisher.js` connected successfully but found no pending records (`claimed: 0`), so it did not exercise publication.

## Next task

Phase 6 - Testing and Failure Scenarios.

## Milestone 8.5 read-only delivery lifecycle review

Review date: 2026-11-14 (Asia/Calcutta)

### 1. Event ingestion API

- Routes: `routes/event.js` (`POST /v1/events`), authenticated by `authenticateApiKey`.
- Controller: `controllers/event.js:createEvent` reads the tenant, `Idempotency-Key`, event type, and object payload.
- Service: `services/event.js:ingestEvent` validates input, hashes the normalized request, starts a PostgreSQL transaction, checks the tenant-scoped idempotency key, and inserts the event and outbox row.
- Protection: `events (tenant_id, idempotency_key)` is unique; `createEvent` uses `ON CONFLICT DO NOTHING`. A concurrent request re-reads the existing event and returns the same event only when the request hash matches; a different payload returns a conflict.
- Failure behavior: any insert or outbox failure rolls back the event transaction. A committed event always has its transactional outbox row.
- Resume behavior: a client retry with the same key safely resumes through the existing event; an uncommitted transaction leaves no event to process.

### 2. PostgreSQL event and transactional outbox insertion

- Models: `models/event.js:createEvent` and `createOutboxEvent`.
- State transition: event is inserted, then `outbox_events.event_id` is inserted, then the transaction commits. The outbox starts unpublished with attempts zero and a nullable `next_attempt_at`; nullable schedules are treated as immediately due.
- Protection: foreign keys and the event/outbox transaction prevent an event without its outbox record.
- Failure behavior: rollback removes both records. The API returns an error and no publisher work is lost because no partial commit exists.

### 3. Outbox publisher and Kafka production

- Models/service: `models/outbox.js:claimOutboxEvents`, `markOutboxPublished`, and `releaseOutboxClaim`; `services/outbox.js:publishOutboxBatch`; `workers/outbox.js:runOutboxPublisher`.
- State transitions: due unpublished rows are claimed with `locked_by`, `locked_until`, and incremented attempts; Kafka is published with idempotent producer settings and `acks: -1`; only then is `published_at` set.
- Protection: `FOR UPDATE SKIP LOCKED` and leases prevent concurrent claims. Retry scheduling uses full jitter with a five-second initial cap and fifteen-minute maximum cap. There is no retry-count limit.
- Acknowledgement/database failure: if Kafka accepts a message but marking fails, the row remains unpublished. A lost claim is allowed to expire and be republished; a database exception is released and scheduled when possible. This is intentionally at-least-once and can duplicate Kafka messages.
- Failure behavior: Kafka failure never calls `markOutboxPublished`; the claim is released with `last_error` and a future retry timestamp. If release also fails, lease expiry permits later recovery.
- Resume behavior: Kafka outage leaves rows unpublished and due/future-scheduled for the next publisher cycle.

### 4. Kafka consumer and message validation

- Worker/service: `workers/delivery.js:runDeliveryWorker`; `services/kafkaMessage.js:parseEventMessage` and `processDeliveryMessage`.
- Validation: JSON, message version, required fields, UUID format, object shape, and array rejection are checked before event processing.
- State transition: valid messages call `createDeliveriesForEvent`; the Kafka offset is committed only after the database transaction completes.
- Invalid or missing-event messages: a dead-letter message is published, then the source offset is committed. If either operation fails, the offset remains uncommitted and Kafka redelivers.
- Database failure: processing throws before offset commit, so redelivery is safe.
- Duplicate/redelivery protection: delivery creation uses `ON CONFLICT (event_id, endpoint_id) DO NOTHING` inside a transaction, so a committed delivery set is not duplicated when the same Kafka message is processed again.

### 5. Delivery creation in PostgreSQL

- Service/model: `services/delivery.js:createDeliveriesForEvent`; `models/delivery.js:createDelivery` is the lower-level equivalent.
- State transition: the event is verified for the tenant; subscriptions are joined to active endpoints; each matching delivery starts as `pending` with `next_attempt_at = NOW()`.
- Protection: tenant-scoped event lookup, active endpoint filtering, and unique `(event_id, endpoint_id)` prevent cross-tenant or duplicate logical deliveries.
- Failure behavior: the entire delivery-creation transaction rolls back. The Kafka offset is not committed because the consumer waits for the service to return.
- Endpoint deactivation: endpoints disabled before this query are excluded. A later deactivation does not remove an existing delivery.

### 6. Delivery sender and webhook HTTP request

- Worker: `workers/deliverySender.js:runDeliverySender` claims due deliveries through `models/delivery.js:claimDueDeliveries`.
- Transport: `services/sendDelivery.js:sendDelivery` rechecks processing status, lease ownership, lease expiry, endpoint activity, decrypts the secret, signs the payload, and calls `postWebhook`.
- State transition: claim changes `pending`/`retrying` to `processing`, assigns a lease, sets `processing_started_at`, and increments `attempt_count`.
- Crash/recovery: if the sender crashes during HTTP work, the lease expires. Another sender can reclaim the processing delivery. The original HTTP request may still complete, so external webhook side effects are at-least-once and may duplicate.
- Endpoint deactivation: deactivation after claim but before the request causes the send-time active check to fail with `DELIVERY_LEASE_LOST`; deactivation after the request begins cannot cancel the request. A successful in-flight request may still be persisted if the lease remains valid.

### 7. Delivery success persistence

- Model: `models/delivery.js:completeDelivery`, called by `sendDelivery`.
- State transition: owned, unexpired `processing` delivery becomes `succeeded`, response status/body and completion time are stored, and the lease is cleared.
- Protection: update requires delivery ID, `processing` status, matching worker ID, and an unexpired lease. A stale worker cannot complete a delivery after recovery.
- Failure behavior: a null update becomes `DELIVERY_LEASE_LOST`; the sender does not record a failure for a lease it no longer owns. A successful webhook with a lost lease can therefore be sent again by the recovery worker.

### 8. Retry scheduling and failure persistence

- Worker/policy/model: `workers/deliverySender.js`, `services/retryPolicy.js:getRetryDecision`, and `models/delivery.js:recordDeliveryFailure`.
- Retry decisions classify retryable HTTP/network failures, honor `Retry-After`, apply exponential full jitter, and enforce ten attempts and a 24-hour window.
- State transition: owned `processing` delivery becomes `retrying`, stores response/error/failure code, schedules `next_attempt_at`, and clears its lease. Non-retryable or exhausted failures become `dead`.
- Lease protection: failure persistence requires the same worker and an unexpired lease. A stale worker cannot overwrite a recovered worker's result.
- Recovery: claim-time maintenance moves exhausted or expired-window deliveries to `dead`; due retrying deliveries are then claimable if their endpoint remains active.

### 9. Dead-letter transition and manual replay

- Transition: `claimDueDeliveries` performs dead-letter maintenance; `recordDeliveryFailure` persists terminal failure details and `dead_at`.
- API: `routes/event.js` and `controllers/event.js:replayDelivery`; model `models/delivery.js:replayDeadDelivery`.
- Protection: replay is tenant-scoped, locks the delivery row, requires `dead` status, inserts an audit row, resets attempt/window/error/response fields, and commits the replay atomically.
- Failure behavior: audit or update failure rolls back both replay changes. A non-dead delivery returns a conflict and cannot be replayed.
- Resume behavior: a committed replay becomes an immediately due retry, but the sender will not claim it while the endpoint is disabled.

## Confirmed issues or missing protections

1. Fixed reliability issue: PostgreSQL exceptions from `completeDelivery` are now identified as `DELIVERY_PERSISTENCE_ERROR`, preserved as `cause`, and left for lease recovery instead of being classified as terminal webhook failures.
2. Expected at-least-once limitation: an HTTP request can complete after the delivery lease expires and another worker reclaims the row. The webhook protocol has no remote idempotency key enforcement in this code, so external endpoints must tolerate duplicate delivery or use the supplied event/delivery identifiers.
3. Endpoint deactivation is checked both at claim and send time, but does not cancel an already-started HTTP request. This is consistent with lease-based processing but should be explicit in operational expectations.
4. Core Kafka integration is now verified by `scripts/test-live-pipeline.js`. The remaining live scenarios are failure injection, crash-window redelivery, invalid-message quarantine, and real HTTPS receiver verification.

## Existing test coverage

- Ingestion/idempotency and concurrent event tests: `test-concurrent-events.js`, `test-tenant.js`, and related delivery tests.
- Outbox claims, lease recovery, retry scheduling, failed publication, and mark-failure duplicate window: `test-outbox-retry.js`, `test-outbox-recovery.js`, `test-concurrent-claims.js`, `test-kafka-ack-crash.js`, and `test-outbox-publisher.js`.
- Kafka parsing, dead-letter ordering, offset commit ordering, and failure-before-commit behavior: `test-kafka-message.js`.
- Delivery creation, claims, lease recovery, sender success/failure, retry policy, shutdown, exhaustion, endpoint filtering, replay, rollback, and replay API: `test-delivery.js`, `test-delivery-claims.js`, `test-send-delivery.js`, `test-retry-policy.js`, `test-delivery-shutdown.js`, `test-delivery-exhaustion.js`, `test-endpoint-secret-filter.js`, `test-delivery-replay.js`, `test-delivery-replay-rollback.js`, and `test-delivery-replay-api.js`.
- The live pipeline test passed with Docker Kafka running. Legacy scripts that depend on arbitrary pending records still require isolated-data hardening before they can be treated as meaningful integration tests.

## Required integration scenarios

1. Start PostgreSQL and Kafka, create an active endpoint/subscription, ingest an event, and verify one committed event, one outbox row, one Kafka message, one delivery, one webhook request, and a succeeded delivery.
2. Repeat ingestion with the same idempotency key and identical payload; verify no second event/outbox row. Repeat with a different payload; verify the conflict response.
3. Stop or make Kafka unavailable after ingestion; verify the outbox remains unpublished, records failure/backoff, and publishes after Kafka returns.
4. Simulate Kafka acknowledgement followed by a database mark failure; allow lease expiry, verify republish, and verify consumer redelivery creates no duplicate delivery.
5. Fail consumer delivery creation before offset commit; verify Kafka redelivery and idempotent delivery creation after recovery.
6. Crash the delivery sender during an HTTP request; wait for lease expiry, verify reclaim, and verify stale-worker completion/failure cannot overwrite the recovered owner.
7. Return retryable HTTP/network failures and `Retry-After`; verify retry timestamps, attempt counts, lease clearing, and eventual recovery.
8. Exhaust attempts and retry window; verify the delivery becomes dead with a failure code and timestamp.
9. Replay a dead delivery, including an injected audit failure; verify atomic rollback, audit preservation, reset attempt state, and successful reprocessing.
10. Deactivate an endpoint before claim and between claim/request; verify it is not newly claimed, while documenting the behavior of an already-started request.

## Milestone 8.5 persistence-failure fix

- `services/sendDelivery.js:sendDelivery` now wraps exceptions from `completeDelivery` as `DELIVERY_PERSISTENCE_ERROR` and preserves the original PostgreSQL error as `cause`. A successful HTTP response is not converted into a webhook failure.
- `workers/deliverySender.js:runDeliverySender` recognizes `DELIVERY_PERSISTENCE_ERROR`, does not call `recordDeliveryFailure`, does not dead-letter the delivery, and leaves the processing lease intact for expiry and recovery.
- `scripts/test-delivery-persistence-failure.js` simulates a successful HTTP response followed by completion persistence failure, checks the original error, verifies no dead-letter transition or response overwrite, waits for lease recovery, and verifies eventual success.
- Existing retry policies and lease ownership predicates remain unchanged.

### Failure behavior before and after

- Before: a PostgreSQL exception from `completeDelivery` had no delivery-specific error code. Unknown errors were classified as terminal by `classifyDeliveryFailure`; if failure persistence succeeded, the delivery could be incorrectly marked `dead` even though the webhook had returned success.
- After: completion persistence exceptions are classified separately. The sender leaves the row in `processing` with its lease, does not overwrite response/error fields, and allows lease expiry to expose the delivery to another worker. The recovered worker can retry the webhook and persist the eventual success.
- If the completion update returns no row because ownership or lease validity was lost, the existing `DELIVERY_LEASE_LOST` behavior is unchanged.

### Milestone 8.5 verification results

Passed assertions:

- `node --check services/sendDelivery.js`
- `node --check workers/deliverySender.js`
- `node --check scripts/test-delivery-persistence-failure.js`
- `node scripts/test-delivery-persistence-failure.js`
- `node scripts/test-send-delivery.js`
- `node scripts/test-retry-policy.js`
- `node scripts/test-delivery-claims.js`
- `node scripts/test-delivery-exhaustion.js`
- `node scripts/test-delivery-shutdown.js`
- `node scripts/test-live-pipeline.js`
- `node scripts/test-kafka-failure-recovery.js`
- `node scripts/test-consumer-db-failure-recovery.js`
- `node scripts/test-concurrent-events.js`
- `node scripts/test-payload-limit.js`
- `node scripts/test-api-shutdown.js`
- `node scripts/test-kafka-producer.js`
- `node scripts/test-outbox-publisher.js` (Kafka connected; batch was empty, so no publication assertion was exercised)
- `node scripts/test-kafka-failure-recovery.js`

The new regression output confirmed: `PASS: successful webhook survives completion persistence failure and lease recovery`.

Kafka was available at `localhost:9092` for the live pipeline run. The real HTTPS receiver remains environment-blocked as documented in the Phase 5 handover; further failure-scenario expansion belongs to Phase 6.

The full regression sweep also found these environment prerequisites:

- The API regressions now create isolated temporary API keys and passed without requiring `EVENTRELAY_API_KEY`.

## Final HTTPS receiver investigation and fixture cleanup

The HTTPS transport blocker was investigated without changing production TLS behavior or disabling certificate verification.

- `scripts/test-http-transport.js` starts an HTTPS receiver on `127.0.0.1` and the injected resolver pins requests to `127.0.0.1`; the URL hostname used for TLS/SAN verification is `localhost`.
- The harness no longer depends on stale PEM files. `scripts/test-http-certificate.js` generates a fresh PKCS#12 bundle containing the matching private key and certificate, exports the certificate as the trust anchor, and removes the temporary files after the test.
- A separately generated valid local PKCS#12 certificate with `localhost` and `127.0.0.1` SANs was tested directly. With both `127.0.0.1` and `localhost`, Node's peer certificate issuer was `Avast Web/Mail Shield`, with `CN=Avast Web/Mail Shield Self-signed Root` (the earlier chained test similarly reported `Avast Web/Mail Shield Untrusted Root`). This proves the observed `UNABLE_TO_VERIFY_LEAF_SIGNATURE` is caused by Avast Web/Mail Shield interception of local TLS, not only by the test CA chain.
- Proxy environment variables point to an unavailable local proxy at `127.0.0.1:9`, but the receiver test uses a pinned direct lookup and the peer certificate inspection still identifies Avast interception. Avast processes are running in the environment.
- `node scripts/test-http-security.js` passed all URL rejection and SSRF assertions. `node scripts/test-http-transport.js` reaches the TLS handshake with the regenerated matching fixture but remains environment-blocked by Avast; no TLS verification bypass was used.

The valid local CA/server setup and direct loopback binding cannot provide a trustworthy successful HTTPS assertion while Avast replaces the peer certificate. The real HTTPS receiver criterion therefore remains blocked by the host environment.

## Live pipeline verification

`scripts/test-live-pipeline.js` was added as an isolated, repeatable live pipeline test. It creates a temporary tenant, API key, endpoint, subscription, event, outbox row, and delivery, then removes only those records during cleanup. It verifies:

- API event creation and tenant-scoped idempotency replay.
- Idempotency conflict for a changed payload.
- Exactly one event and outbox row.
- Real outbox publication to Kafka.
- Real Kafka consumer delivery creation.
- Duplicate Kafka message redelivery without duplicate delivery creation.
- Delivery claiming and successful response persistence.
- Lease clearing after success.

Result: `node scripts/test-live-pipeline.js` passed all assertions with Docker Kafka running. The test uses an injected transport response for the final webhook step; live HTTPS receiver verification remains part of the remaining integration work.

The Kafka broker was started with `docker compose up -d` and was reachable at `localhost:9092` during this verification.

## Milestone 8.7–8.10 review progress

- Logging review found no production logs containing API keys, authorization headers, webhook secrets, or raw webhook payloads. Existing logs identify component failures and relevant record IDs; Kafka consumer logs include processing outcomes.
- API startup and graceful shutdown are implemented in `app.js`: SIGINT/SIGTERM stop accepting new connections, close the listener with a ten-second bound, and close the PostgreSQL pool. Worker shutdown paths retain lease recovery and Kafka disconnect behavior.
- `config/env.js:validateRuntimeConfig` now fails startup for missing/invalid webhook encryption configuration or empty Kafka topic/broker configuration. No defaults were weakened and no secrets are printed.
- `README.md` now documents Kafka startup, all worker commands, the DLQ environment variable, startup validation, live pipeline testing, and known at-least-once limitations.
- A process-level API shutdown test was attempted but is blocked on this Windows environment: `child.kill(SIGINT/SIGTERM)` terminates the child without delivering the signal to the Node handler. Existing in-process delivery shutdown tests pass; the API shutdown implementation remains covered by code inspection only.
- Windows-compatible controlled verification now passes via `scripts/test-api-shutdown.js`, which invokes the actual exported API shutdown handler and verifies health availability before shutdown and listener closure afterward. Child-process signal delivery remains platform-limited, but the production handler itself is exercised.

## Final-state categories

### Verified

- Outbox retry scheduling, full jitter, lease recovery, concurrent claims, failed publication, and Kafka acknowledgement crash-window recovery.
- Kafka producer reliability and consumer validation/offset-safety unit tests.
- Isolated live API → outbox → Kafka → consumer → PostgreSQL delivery pipeline.
- Duplicate Kafka redelivery without duplicate logical delivery creation.
- Delivery success, retry, exhaustion, dead-letter transition, replay, tenant isolation, endpoint filtering, and persistence-failure recovery.
- API graceful shutdown through the actual shutdown handler.
- Startup configuration validation, secret encryption, webhook signatures, SSRF/security checks, and replay API.
- README, AGENTS.md, and PROJECT_STATUS.md updates.

### Partially verified

- `test-outbox-publisher.js` connected to Kafka but had an empty batch, so no publication assertion was exercised.
- The live pipeline used an injected final transport response rather than a real HTTPS receiver.
- Consumer database-failure and DLQ-failure ordering are verified with injected unit scenarios, not a live PostgreSQL outage.
- Endpoint deactivation behavior is verified for claim filtering; cancellation of an already-started request remains an at-least-once operational limitation.
- API child-process signal delivery is platform-limited on Windows, but the actual shutdown handler was directly exercised.

### Blocked

- `test-http-transport.js`: blocked by host TLS interception. With the regenerated matching PKCS#12 fixture, the failure is `UNABLE_TO_VERIFY_LEAF_SIGNATURE` against an Avast Web/Mail Shield issuer. TLS verification was not disabled.
- Full live HTTPS receiver and live infrastructure-outage injection remain incomplete.

## Final regression classification

Final rerun: 32 non-HTTPS-transport scripts passed with zero failures on
2026-11-14. `test-http-transport.js` remains separately classified as
environment-blocked because of Avast Web/Mail Shield interception.

### Passed

- All applicable database, API, delivery, retry, replay, Kafka, outbox, signature, security, shutdown, payload-limit, concurrency, and live-pipeline scripts completed successfully in the final sweep, including `test-api-shutdown.js`, `test-concurrent-claims.js`, `test-concurrent-events.js`, `test-consumer-db-failure-recovery.js`, `test-db.js`, the `test-delivery*.js` scripts, `test-endpoint-secret-filter.js`, `test-http-security.js`, the `test-kafka*.js` scripts, `test-live-pipeline.js`, `test-outbox-recovery.js`, `test-outbox-retry.js`, `test-payload-limit.js`, `test-retry-policy.js`, `test-secret.js`, `test-send-delivery.js`, `test-tenant.js`, and `test-webhook-signature.js`.
- The HTTPS certificate generator and transport test syntax checks passed, and the receiver now starts with a matching certificate/private key before TLS verification is attempted.

### Failed

- None of the applicable tests failed due to an EventRelay assertion or regression.

### Skipped

- None. All scripts discovered under `scripts/test-*.js` were invoked.
- `test-outbox-claim.js` and `test-outbox-publisher.js` completed successfully but had no pending records to publish; their publication assertions were not meaningfully exercised.

### Environment-blocked

- `test-http-transport.js` failed with `UNABLE_TO_VERIFY_LEAF_SIGNATURE` after Avast Web/Mail Shield replaced the locally generated certificate on loopback. Direct checks identified Avast as the peer issuer for both `localhost` and `127.0.0.1`.
- Real HTTPS success, signature-header delivery, hostname verification under the intercepted connection, and persistence through that real receiver remain blocked. TLS verification was not weakened.

Milestone 8 acceptance criteria are not fully satisfied: the application and test fixture are ready, but the real HTTPS receiver criterion remains explicitly blocked by host antivirus interception. No production TLS behavior was changed.
