# EpochValve

EpochValve collects events from devices that restart and reuse sequence numbers. Each registration gives a boot token a durable device epoch. The old and new layouts store every accepted identity, including arrivals from retired epochs. The gateway exposes the head of the active epoch.

## Run in Docker

Use Linux, Docker Engine, Compose v2, the standard Bash utilities and a fresh project name beginning with `ev133-`.

```sh
bash bin/topology verify ev133-smoke01
bash bin/topology status ev133-smoke01
bash bin/topology logs ev133-smoke01
bash bin/topology down ev133-smoke01
```

`verify` uses fresh dedicated PostgreSQL instances, a durable RabbitMQ exchange with four partitions, one gateway, a publisher, one consumer, an HTTP verifier and two separate HTTP writer containers. The verifier starts writers before requesting the switch, holds the consumer until approval has refused an incomplete target, then observes both writers at the target and rollback route revisions. It reads the actual rows from both PostgreSQL containers at the end. Runtime and verifier logs are available locally under `.epochvalve/<project>/`. `up` initializes a separate topology without any scenarios. `down` checks the local ownership file and removes the named Compose project's containers, networks and volumes. Use a new name for each attempt.

The private networks expose no host ports. The deployed topology handles synthetic trusted clients. To use the HTTP API, run a client container on the project's storage network. The existing Python verifier image includes the standard library HTTP client. Scope access to the topology network. Per-run passwords are generated from system entropy, shared through Compose secret mounts and excluded from the build context.

## Event and route contracts

The stable event key represents (tenant, source, epoch, sequence). Register using the currently active epoch as the expected predecessor. Retrying the same boot registration returns the existing epoch. A retired boot token still resolves to its old epoch, including for subsequent historical arrivals. Within an epoch, repeating a sequence and canonical sample returns the original commit. Reusing a sequence with a different sample returns a conflict. An atomic batch returns one acknowledgment per submitted event, or rolls back the entire batch.

A gap-free primary commit number comes from a transactional counter held until commit. Legacy columns, accepted events and queue outbox commit together. The target database commits its JSONB event, head update and matching receipt in one transaction. The publisher uses RabbitMQ confirmations. The consumer acknowledges after observing a committed target outcome or storing a rejection. Clients can read the durable receipt separately. For projection lag the gateway can serve the authoritative head from the legacy layout, verified against the accepted event.

The route request freezes a primary commit boundary. Approval to target checks contiguous matching target receipts through that boundary. Approval to legacy uses the synchronous legacy write path. Requests carry the expected route revision and a retryable request ID. Approval and cancellation are idempotent for a previously resolved request with the same decision. A route change never stops dual writes. A new generation with no admitted frame has an empty current head.

## Public endpoints

| Operation | Method and path |
| --- | --- |
| Register a boot | POST `/v1/epochs` with tenant, source, boot, previous_epoch and agent |
| Post a frame | POST `/v1/events` with tenant, source, boot, sequence and body |
| Submit atomically | POST `/v1/events/batch` with an events array of up to 50 frames |
| Read current | GET `/v1/devices/{tenant}/{source}/current` |
| Read accepted history | GET `/v1/devices/{tenant}/{source}/events` with optional epoch, after, through and limit |
| Read a specific event | GET `/v1/devices/{tenant}/{source}/events/{epoch}/{sequence}` |
| Review boot assignment | GET `/v1/devices/{tenant}/{source}/epochs` or `/boots/{boot}` on the same device |
| List registered devices | GET `/v1/devices/{tenant}` |
| Inspect shipping | GET `/v1/transport/status`, `/v1/transport/outbox`, `/v1/transport/commits/{commit}`, `/v1/transport/rejections` |
| Inspect a target receipt | GET `/v1/receipts/{commit}` |
| Read route state and history | GET `/v1/routes` and `/v1/routes/history` |
| Request a transition | POST `/v1/routes/changes` with id, expected_revision, destination and reason |
| Apply or cancel | POST `/v1/routes/changes/{id}/approve` or `/cancel` |
| Query how much has caught up | GET `/v1/routes/changes/{id}/coverage` |
| Inspect both physical layouts | GET `/v1/audit` with an exclusive after and optional inclusive through |
| Check device heads and epoch cohorts | GET `/v1/audit/heads/{tenant}/{source}` and `/v1/audit/epochs/{tenant}/{source}` |
| Compare physical frontiers | GET `/v1/audit/frontier` |
| Export accepted evidence | GET `/v1/export` with after, through and optional tenant |
| Plan or apply a bounded outbox replay | POST `/v1/transport/replay` with id, after, through, reason and apply |
| Read the replay journal | GET `/v1/transport/replay/{id}` |
| Backfill missing legacy facts from confirmed target evidence | POST `/v1/repair/legacy-backfill` with id, after, through, optional tenant/source, reason and apply |
| Read a backfill confirmation journal | GET `/v1/repair/legacy-backfill/{id}` |

Supply `Content-Type: application/json` with JSON requests. Files under `fixtures/` show both boot registrations and original frames. `epochvalve ingest` accepts NDJSON frames on stdin and emits the resulting receipts. `epochvalve queues` reports real per-partition broker state. The NDJSON export has a window record, event records and a terminal complete record. A failed or interrupted export may end with an incomplete record or no terminal record. Compare the commit window and preserve the terminal record when retaining evidence.

The range reconciler computes content fingerprints from both physical layouts and checks the target receipt key. With concurrent writes, each scan page uses one primary snapshot and one later independent target snapshot. Keep the returned through value when continuing a scan. Physical events projected while the page is being read may appear as either outstanding or materialized depending on the target snapshot. Counts and frontier samples can guide investigation. The range reconciler gives per-event evidence.

## Restoring a lost legacy fact from target evidence

Before a rollback drill the legacy layout may be found missing an event that was already accepted and confirmed: the target `projected_frames` row and the matching `projection_receipts` row still prove it. `epochvalve backfill-legacy` repairs exactly those genuinely missing old-library records for one selected commit scope, without changing the normal write path.

```sh
# Plan only: classify every confirmed target event in (after, through].
/tmp/epochvalve backfill-legacy --after 0 --through 11 --plan

# Apply the repair (default). --id defaults to a deterministic scope id, so
# repeating the same scope reuses the same confirmation journal.
/tmp/epochvalve backfill-legacy --id drill-s05 --after 0 --through 11 \
  --reason "restore confirmed legacy facts before rollback drill"
```

Flags: `--after` (exclusive, default 0), `--through` (inclusive; 0 resolves to the current primary watermark), `--tenant`/`--source` (optional paired device filter), `--id` (request id, pattern `[a-z0-9][a-z0-9.-]{0,63}`), `--reason` (required for apply), `--plan` (report without writes), `--fail-on-conflict` (exit 3 when the scope contains conflicts). The window is at most 4096 commits; page larger ranges by continuing with the returned boundary.

Semantics:

- The repair universe is the intersection of target events and target receipts inside the scope (the confirmed evidence). Each candidate is matched to the legacy library by the stable identity `(tenant, source, epoch, sequence)` / derived `event_id`, and by the original `commit_no`.
- A missing legacy fact is restored in one transaction per event with its original commit number, content digest, route revision and `accepted_at`: the `admissions` authority row, the denormalized `legacy_frames` row, and a conditional `accepted_heads` upsert that never regresses a newer head. The acceptance clock is not advanced, the outbox is not re-staged, and the target database is only read.
- If the old library already holds the same event identity but different content (or the commit/event is occupied by another identity), the run reports a `conflict` with both fingerprints and the existing commit, and leaves the original row untouched. Conflicts do not block the other missing records.
- The collector keeps writing during the run: planning uses one target snapshot and one later primary snapshot, apply re-checks each row inside its own transaction, and a scope-scoped advisory lock serializes competing repairs without touching the admission clock lock.
- Every applied run appends to `backfill_requests` / `backfill_items` (migration `005-legacy-backfill`, applied by `epochvalve init`). Item rows are keyed by `(request_id, commit_no)` and inserted with `ON CONFLICT DO NOTHING`; re-running the same scope restores nothing twice and never updates or deletes the original confirmations. A new request id over the same scope performs data-level idempotent checks and records a fresh execution journal.

The same operation is available over HTTP with the replay-style contract: `POST /v1/repair/legacy-backfill` with `{"id","after","through","tenant","source","reason","apply"}` (plan when `apply` is false, `202` when applied) and `GET /v1/repair/legacy-backfill/{id}` for the journal.
