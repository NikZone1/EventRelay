## EventRelay development instructions

- Preserve the existing root-level structure; do not introduce a `src` directory.
- Use Node.js ES modules, Express, PostgreSQL parameterized SQL, and KafkaJS as already established.
- Inspect existing files before changing them and preserve existing behavior.
- Do not add dependencies unless the task requires them.
- Keep migrations ordered and reversible. Do not run migrations unless explicitly requested.
- Run relevant existing scripts after implementation changes and report only tests that were actually run.
- Treat the transactional outbox as at-least-once: Kafka acknowledgement followed by a lost database update may cause duplicate publication, but an unpublished event must not be discarded.
- Keep retry scheduling bounded and deterministic in policy: full jitter, 5-second initial delay, and a 15-minute maximum for outbox retries.

## Current repository state

- Milestones 0–7 are complete according to the inspected project history.
- Kafka producer reliability changes are present in the working tree.
- Kafka consumer reliability code is present, including `services/kafkaMessage.js` and `scripts/test-kafka-message.js`.
- Milestone 8.4 (outbox reliability) is complete.
- Milestone 8.5 persistence-failure handling is implemented; live delivery-pipeline verification remains in progress.
- Live Kafka pipeline verification is available through `scripts/test-live-pipeline.js`; it uses isolated tenant data and cleans it up.
- `1792700000000_add-outbox-retry-scheduling.js` exists and is recorded as applied in the local `pgmigrations` table.
- `scripts/test-http-transport.js` dynamically generates a matching PKCS#12 certificate/private-key pair with `localhost` and `127.0.0.1` SANs; TLS verification remains enabled.
- Real HTTPS receiver verification is environment-blocked on this Windows host because Avast Web/Mail Shield intercepts localhost TLS and replaces the peer certificate.
- Do not bypass TLS verification or set `NODE_TLS_REJECT_UNAUTHORIZED=0` to make the HTTPS test pass.
