# EventRelay Phase 6.2 Postman collection

This directory contains an importable Postman Collection v2.1 for the currently implemented EventRelay API.

## Import

1. Open Postman.
2. Select **Import**.
3. Choose `EventRelay-Phase-6.2.postman_collection.json`.
4. Configure the collection variables before sending requests.

No real credentials, tenant IDs, webhook secrets, or delivery IDs are included.

## Collection variables

Configure these variables in the collection's **Variables** tab:

| Variable | Required value |
|---|---|
| `baseUrl` | `http://localhost:3000/api/eventRelay` unless the API uses another host or port |
| `apiKey` | The raw API key created for the isolated manual-test tenant |
| `idempotencyKey` | A unique value such as `phase6-manual-event-001` |
| `eventType` | An event type with an active subscription, such as `phase6.manual.created` |
| `eventPayload` | A JSON object encoded as a variable string, for example `{"orderId":"manual-order-001","source":"postman"}` |
| `deliveryId` | A dead delivery UUID, only for the delivery replay request |
| `eventId` | Automatically populated after the first ingestion request |

The API key must be supplied without the `Bearer ` prefix; Postman applies Bearer authentication to protected requests.

## Recommended execution order

1. **Health → Health check**
2. **Authentication → Get current tenant**
3. **Event ingestion and idempotency → 1 - Ingest event**
4. **Event ingestion and idempotency → 2 - Replay identical event**
5. **Event ingestion and idempotency → 3 - Reject conflicting payload**
6. **Delivery replay → Replay dead delivery**, only after setting `deliveryId` to a dead delivery belonging to the configured tenant.

The first ingestion request stores the returned event ID in the `eventId` collection variable. The next two requests reuse the same `idempotencyKey` automatically.

## Expected results

- Health check: HTTP `200`, with `status: "ok"` and `service: "EventRelay"`.
- Get current tenant: HTTP `200`, with `tenantId` and `apiKeyId`.
- First event ingestion: HTTP `201`, with `idempotentReplay: false`.
- Identical event replay: HTTP `200`, with `idempotentReplay: true` and the original event ID.
- Modified payload with the same key: HTTP `409`, with error code `IDEMPOTENCY_KEY_REUSED`.
- Dead delivery replay: HTTP `202`, with message `Delivery queued for replay.`.

Event ingestion creates the event and transactional outbox record. The outbox publisher, Kafka delivery worker, and delivery sender must be running separately for the event to progress to webhook delivery.

## Troubleshooting

- `401`: confirm `apiKey` is the raw active API key and that Bearer authentication is enabled.
- `400`: check that `eventType`, `payload`, `Content-Type`, and `Idempotency-Key` are present and valid.
- `409`: the same `idempotencyKey` was previously used with a different request. Use a new key for a new event.
- Connection failure: confirm the API is running and `baseUrl` matches its configured port.
- The event is accepted but no delivery appears: confirm the outbox publisher, Kafka consumer, and delivery sender are running, and that `eventType` has an active subscription.
- Replay returns `404` or `409`: confirm `deliveryId` belongs to the configured tenant and is currently dead.

The collection does not test endpoint or subscription management because those public APIs are not currently implemented. Endpoint and subscription setup must be performed separately using the existing database models and controlled test setup.
