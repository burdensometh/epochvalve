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

### Degraded boundary reads during a primary outage

A successful approval to `target` durably records a cutover boundary certificate in the target database (`cutover_boundaries`): the frozen fence, the route revision, the change id and the verified matched count. The certificate is written before the primary route revision flips and is idempotent by change id.

If the primary authority becomes unreachable after the cutover, the gateway falls back to the independent target store for the read endpoints:

- `GET /v1/devices/{tenant}/{source}/events` serves the confirmed prefix `commit <= fence` with the same `events` / `through_commit` / `next_after` pagination shape. The response adds `"degraded": true`, a `"boundary"` certificate object, `"boundary_fence"` and a `"confirmation"` block whose `state` is one of `boundary_prefix_served`, `request_extends_beyond_boundary` (the requested `through` exceeds the fence; the page is clamped and later commits are omitted), or `window_entirely_beyond_boundary` (the `after` cursor is already at/after the fence; the page is empty but the response explicitly says the window is unconfirmed instead of looking like no data). Response headers `X-EpochValve-Degraded`, `X-EpochValve-Boundary-Fence` and `X-EpochValve-Confirmation` carry the same signal.
- `GET /v1/devices/{tenant}/{source}/current` returns the device head reconstructed at the fence (`boundary_head_confirmed`, pinned to the greatest `(epoch, sequence)` at or below the fence) or an explicit `boundary_empty_head` with `event: null` and `confirmation.live_head = "unconfirmed"` when the confirmed prefix has no frame for the device. Rows physically present beyond the fence are reported as `beyond_boundary_frames` / `beyond_boundary_max_commit` but are not presented as the live head.
- `GET /v1/devices/{tenant}/{source}/events/{epoch}/{sequence}` returns a boundary-confirmed event with the same marker, or HTTP `409` with code `boundary_unconfirmed` when the key is beyond the fence or absent from the target, so an unconfirmable event is never reported as a plain not-found.
- If no cutover boundary certificate exists and the primary is down, reads fail with HTTP `503` code `degraded_boundary_unavailable` rather than inventing a boundary.

Every degraded read is appended to the target-side `degraded_read_journal` with the endpoint, window parameters, the boundary used, the confirmation outcome and the returned count. The journal and certificates are reviewable at `GET /v1/degraded/reads` (cursor `after` is the journal id; optional `tenant`/`source` filters) and `GET /v1/degraded/boundaries` (cursor `after` is the route revision); `GET /v1/degraded/status` reports the live primary probe, current mode (`normal` or `degraded_boundary`), the latest certificate and the journal count. The same handlers are aliased under `/v1/routes/degraded`, `/v1/routes/degraded-reads` and `/v1/routes/boundaries`. These evidence endpoints read only the target and stay available during the outage; after the primary recovers the ordinary read path resumes automatically (no restart) and the journal remains queryable. Degraded read counters are exposed on `/metrics` as `degraded_history_reads`, `degraded_current_reads` and `degraded_event_reads`.

The workspace guide documents a local TCP relay (`/home/node/.epochvalve-fixture/primary-local-link.py`) that fronts the primary on `127.0.0.1:5432`; stopping that relay simulates a brief primary loss for this degradation path.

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
| Degraded boundary status and evidence | GET `/v1/degraded/status`, `/v1/degraded/reads`, `/v1/degraded/boundaries` (aliases `/v1/routes/degraded`, `/v1/routes/degraded-reads`, `/v1/routes/boundaries`) |
| Request a transition | POST `/v1/routes/changes` with id, expected_revision, destination and reason |
| Apply or cancel | POST `/v1/routes/changes/{id}/approve` or `/cancel` |
| Query how much has caught up | GET `/v1/routes/changes/{id}/coverage` |
| Inspect both physical layouts | GET `/v1/audit` with an exclusive after and optional inclusive through |
| Check device heads and epoch cohorts | GET `/v1/audit/heads/{tenant}/{source}` and `/v1/audit/epochs/{tenant}/{source}` |
| Compare physical frontiers | GET `/v1/audit/frontier` |
| Export accepted evidence | GET `/v1/export` with after, through and optional tenant |
| Plan or apply a bounded outbox replay | POST `/v1/transport/replay` with id, after, through, reason and apply |
| Read the replay journal | GET `/v1/transport/replay/{id}` |

Supply `Content-Type: application/json` with JSON requests. Files under `fixtures/` show both boot registrations and original frames. `epochvalve ingest` accepts NDJSON frames on stdin and emits the resulting receipts. `epochvalve queues` reports real per-partition broker state. The NDJSON export has a window record, event records and a terminal complete record. A failed or interrupted export may end with an incomplete record or no terminal record. Compare the commit window and preserve the terminal record when retaining evidence.

The range reconciler computes content fingerprints from both physical layouts and checks the target receipt key. With concurrent writes, each scan page uses one primary snapshot and one later independent target snapshot. Keep the returned through value when continuing a scan. Physical events projected while the page is being read may appear as either outstanding or materialized depending on the target snapshot. Counts and frontier samples can guide investigation. The range reconciler gives per-event evidence.
