<!-- Copyright (C) 2026 NereidAI; SPDX-License-Identifier: Apache-2.0 -->

# Agentic Foundation v0.0.1 — NereidEdge Integration Handoff

Date: 2026-12-26 (Asia/Shanghai; implementation verified on 2026-12-27)
Owner: NereidEdge. This note records the Edge side of the Link → Edge → Agent
operation/media path and the exact cross-repository items that cannot be
proven from an isolated Edge checkout.

## 1. Git state and merge/rebase readiness

- Working branch: `feat/gateway-operation-forwards`.
- Baseline commit (unchanged during this implementation): `0230fcb`
  `feat(gateway): config-driven operation forwards`, already DCO-signed.
- Local `main`: `9e74771` (`docs: add Go Report Card and pkg.go.dev badges to
  the README`). Local `main` and the feature branch have **no common
  ancestor** (`git merge-base --all main HEAD` returns nothing). It appears
  local `main` was rewritten/sanitized independently while this feature
  branch descends from the older history.
- `origin/main`: `26c9af1` (`Merge pull request #10 from
  NereidAI/feat/gateway-operation-forwards`) already contains `0230fcb`; a
  merge of `origin/main` with HEAD is clean:
  `git merge-tree --write-tree --name-only origin/main HEAD` exits 0 with no
  conflicts.
- Against local `main`: `git merge-tree --write-tree main HEAD` refuses with
  `fatal: refusing to merge unrelated histories`. With
  `--allow-unrelated-histories` it reports **187 add/add conflicts**. This is
  not a semantic conflict in the forward feature: 180+ of those paths differ
  only because local `main` carries a rewritten header/history, while the
  feature-specific overlapping paths are `.env.example`,
  `cmd/nereid-edge/main.go`, `docker-compose.yaml`, `internal/config/config.go`,
  `internal/gatewayoperation/catalog.go`, `internal/gatewayoperation/handler.go`,
  and `res/configuration.yaml` (plus the files touched in this revision).
  The full exact 187-path conflict set from
  `git merge-tree --write-tree --allow-unrelated-histories --name-only main HEAD`
  is recorded in Appendix A.
- Owner action: do not rebase/force-push/merge automatically. Merge through
  the PR path against the authoritative `main` (or reconcile the unrelated
  local `main` history first). Preserve DCO sign-off and re-run `make verify`
  after any rebase.

## 2. Local targets and network topology

| Topology | Edge target URLs | Notes |
|---|---|---|
| Docker Compose on `edgex_edgex-network` | `http://nereid-agent:59751/api/v3/agent/delivery` (`agent.plan`, `agent.mission`), `http://nereid-agent:59751/api/v3/agent/plan` (`agent.plan` legacy wrapper only), `http://nereid-agent:59751/api/v3/agent/ping` (`agent.ping`) | Uses NereidAgent Compose service/container DNS name on the shared external network. Verified port is 59751, not the old placeholder 59999. |
| Bare metal / shared host network namespace | `http://127.0.0.1:59751/...` via `NEREIDEDGE_OPERATIONS_FORWARDS_<OP>_TARGETURL` / `..._LEGACYTARGETURL` overrides | Loopback only; documented in `.env.example` and Compose override example. |
| Production non-loopback hop | Private/local service DNS that still passes the local-target guard | Requires TLS or network policy plus the shared bearer secret; never expose Agent publicly. |

Edge validates targets at startup (loopback/private IP, `localhost`,
`*.localhost`, `*.edgex-network`, or single-label Docker service name). It
rejects public hostnames, embedded credentials, non-HTTP(S) schemes and does
not follow HTTP redirects or use environment proxies.

## 3. Auth header and token mechanism

- Edge sends `Authorization: Bearer <token>` from `TokenFile` (preferred, read
  from a mounted secret at startup; trailing whitespace trimmed) or `Token`
  (secret-injected runtime fallback). The token is never logged. Committed
  config keeps `TokenFile: ""` and no token value; `.gitignore` excludes
  `/secrets/`.
- Expected NereidAgent secret: `NEREIDAGENT_EDGE_TOKEN`. NereidAgent's
  `EdgeTokenAuthenticator` trusts loopback peers unless
  `NEREIDAGENT_TRUST_LOOPBACK=false`, and requires the matching bearer token
  from non-loopback peers (constant-time compare).
- Production requirement: same token on both sides, TokenFile mount read-only,
  file permissions restricted (for example `0400`), Agent bind restricted to
  loopback/EdgeX network, TLS or network policy for any non-loopback target.
- Edge also sends `Content-Type: application/json` for non-GET forwards and
  `Accept: application/json`.

## 4. Wire operations, timeouts, and limits

| Operation | Route (Compose DNS) | Method | Interaction | Timeout | Risk advertised |
|---|---|---|---|---|---|
| `agent.plan` | `http://nereid-agent:59751/api/v3/agent/delivery` (envelope); legacy `{"plan":...}` → `/api/v3/agent/plan` via `LegacyTargetURL` | POST | request-response | 30000 ms | normal (`Risk: write`) |
| `agent.mission` | `http://nereid-agent:59751/api/v3/agent/delivery` | POST | request-response | 10000 ms | normal (`Risk: write`) |
| `agent.ping` (optional) | `http://nereid-agent:59751/api/v3/agent/ping` | GET | request-response | 3000 ms | read |

- Request body: complete operation `params` JSON object forwarded verbatim for
  `nereid.delivery/v1`; no `{"params":...}` or `{"plan":...}` re-wrap. Max
  request body 64 KiB; max response body 64 KiB (both match Link operation
  frame limits). Empty 2xx body becomes `{}`.
- Transport validation only: JSON object, delivery version (when present)
  equals `nereid.delivery/v1`, envelope `operation` (when present) equals the
  invoked operation name, size, and timeout. Business schema validation stays
  in NereidAgent.
- Legacy compatibility: exact `{"plan":{...}}` without delivery envelope is
  accepted only on `agent.plan`, forwarded unchanged to
  `LegacyTargetURL`/`TargetURL`, and logged with `legacy_plan_wrapper=true`.
  `agent.mission` rejects it with `forward_legacy_plan_forbidden` before HTTP.
- Mission submission is a short accepted/persisted call (10 s bound). Agent
  must persist and return accepted (for example HTTP 202) quickly; execution
  results return through the Agent event/outbox path, not a long HTTP wait.
- Error codes in `OperationResult.error`: `forward_target_rejected (4xx)`,
  `forward_target_error (5xx/3xx)`, `forward_timeout`, `forward_unreachable`,
  `forward_invalid_response`, `forward_response_too_large`,
  `forward_request_too_large`, `forward_envelope_mismatch`,
  `forward_legacy_plan_forbidden`, `forward_read_failed`,
  `forward_invalid_request`.
- Idempotency: Edge caches invoke-id results for 10 minutes (4096 bounded) and
  replays the cached result for duplicate frames without repeating HTTP; no
  automatic retries of non-idempotent POSTs. Link/NATS redelivery is safe via
  the envelope `message_id`/`idempotency_key` and Agent durable idempotency.
  One-way operations ack only after local HTTP 2xx.

## 5. Topics and gateway transport

- Operation invoke (Link → Edge): `v1/gateway/operations/invoke`.
- Operation result (Edge → Link): `v1/gateway/operations/result`.
- Hello advert catalog: Edge advertises only configured forwards through
  `operations[]`; Link must compile/upsert `agent.plan`, `agent.mission`, and
  optional `agent.ping` into its catalog.
- Gateway telemetry (Edge → Link): `v1/gateway/telemetry` (existing; includes
  `blob://` media markers).
- Link baseline currently refuses machine (service-account) callers on gateway
  operation invoke with `OPERATION_HUMAN_ONLY` at every risk level, and offline
  gateways fail immediately with `NOT_CONNECTED` (operations are never queued).
  Required Link changes:
  - remove the machine refusal for seeded agent operations while keeping
    dangerous/human-only protections for other operations;
  - seed catalog entries with exact scopes: `agent.plan` →
    `agent.plan.invoke`, `agent.mission` → `agent.mission.invoke`,
    `agent.event` → `agent.event.write`, `artifact.upload` →
    `artifact.write`;
  - define the Link-facing versioned Agent event topic/API. Existing
    `v1/me/events` is the direct-device MQTT surface and is not yet verified
    for gateway-principal `agent.event` frames; proposed contract is a
    Link-owned topic/route (for example gateway `agent.event` ingestion) with
    `event_id` idempotency and per-aggregate `seq` ordering.
- Failure to deliver result while link drops is logged by Edge; there is no
  Edge result replay queue. Link should keep its own operation task timeout.

## 6. Event and artifact transport contract (Agent outbox → Edge → Link)

Edge does not own durable Mission state. NereidAgent owns its SQLite outbox
and filesystem artifact spool. The following is the minimum reliable bridge
contract for the next Agent/Link slices; Edge currently ships the telemetry
marker size guard and this documented boundary (no speculative Link-specific
uploader is enabled until the Agent export files and Link event/chunk APIs are
frozen).

### 6.1 Spool mount and stable files

- Agent export spool: host/Agent path (recommended
  `$NEREIDAGENT_SPOOL`, default `/app/data/outbox-export`) mounted **read-only**
  into Edge at `/app/agent-spool` (for example
  `./agent-outbox:/app/agent-spool:ro`).
- Edge ack directory: separate writable shared volume at `/app/agent-ack`
  (for example a named volume shared with Agent). Edge never writes to the
  read-only spool.
- Layout:
  - events: `/app/agent-spool/events/<aggregate>/<seq>-<event_id>.json` where
    `<aggregate>` is `mission-<mission_id>` when `mission_id` is present,
    otherwise `agent-<edge_id>`;
  - artifacts: `/app/agent-spool/artifacts/<artifact_id>/manifest.json` and
    the content-addressed bytes at
    `/app/agent-spool/artifacts/<artifact_id>/<sha256>.bin` (matching
    Agent's existing `ArtifactSpool` path shape).
- Agent writes `*.tmp` and atomically renames the stable manifest into place
  only after fsync; Edge ignores `*.tmp*`/partial files.
- Manifests: event body is `nereid.event/v1` (contract §8) with max 64 KiB
  canonical JSON and no inline byte fields; artifact manifest is
  `nereid.artifact/v1` (contract §9) with `artifact_id`, `kind`,
  `content_type`, `size_bytes`, `sha256`, correlation ids and storage metadata.

### 6.2 Publish, ack, retry, ordering

- Events: Edge validates version/size/no inline bytes, publishes to the
  Link-facing event topic/API using QoS1 / authenticated POST with
  `event_id` preserved, and waits for broker/API acceptance. Ordering is
  per aggregate by `seq`; Edge never advances past an unacknowledged earlier
  sequence for that aggregate. On success Edge atomically writes
  `/app/agent-ack/events/<event_id>.ack` (message id, timestamp); Agent marks
  the outbox row acked/compacts it after retention. Duplicates are safe:
  Link dedupes by `event_id` (and Agent keeps the row until ack).
- Artifacts: Edge validates manifest, resolves the `.bin` path inside the
  spool (path traversal rejected), re-streams the file while recomputing
  SHA-256 and size. If size/hash does not match the manifest, Edge does not
  upload; it writes `.failed` ack with the mismatch so Agent can re-spool or
  surface an audit error. On match, Edge uploads raw bytes (never MQTT
  base64) to Link `POST /v1/me/blob?key=<measurement-key>` (or the future
  Link chunked artifact API) with device credentials (`Authorization: Bearer`
  or `Basic`), `Content-Type: <manifest content_type>` and streaming body.
  Link's current default is 10 MiB per object and `image/*` allowlist; larger
  video/log/rosbag artifacts require Link `blob.media_max_bytes`/type policy
  or the chunked artifact API. Edge validates the Link 202 response
  `{published,key,uri,size}` and that `size` equals manifest
  `size_bytes`; on success writes
  `/app/agent-ack/artifacts/<artifact_id>.ack.json` (key/uri/size/sha256/
  timestamp) for Agent to mark uploaded/delete per retention. If Link return
  semantics cannot guarantee idempotence, uploads are at-least-once and
  duplicates are reconciled by artifact id/hash metadata in the event.
- Retry: transient network/5xx/timeout failures retry with exponential
  backoff (initial 1 s, factor 2, max 60 s, jitter); 4xx validation/scope
  errors are surfaced via `.failed` ack without unbounded retry. Edge
  processes bounded batches (for example 100 events / 2 concurrent uploads)
  and keeps per-aggregate order.
- Backpressure and disk limits (proposed defaults; owner may tune):
  Agent spool quota 512 MiB total; Agent pauses new artifact acceptance and
  signals backpressure at 90 % (460.8 MiB) and resumes at 75 % (384 MiB); Edge
  also refuses new work while ack backlog exceeds 10 000 entries or spool
  files are missing/unreadable. Single event JSON limit 65 536 bytes; single
  inline telemetry marker limit `NereidEdge.MediaMaxBytes` = 10 485 760 bytes
  (10 MiB decoded, matching Link default). Edge never buffers whole large
  artifacts in memory; upload streams from file.
- Required Agent work for this bridge: export event/artifact manifests as
  stable files under the spool (current WIP stores manifests in SQLite and
  bytes under `<artifact_id>/<sha256>.bin`), honor ack files for compaction,
  and expose match of the contract fields. Required Link work: event
  topic/API + `agent.event.write`/`artifact.write` scopes and chunked artifact
  endpoints for >10 MiB/non-image artifacts.

## 7. NereidAgent route/version expectations

- Base URL/port: `http://nereid-agent:59751` on `edgex_edgex-network` or
  `http://127.0.0.1:59751` on shared host/loopback.
- `POST /api/v3/agent/delivery`: `nereid.delivery/v1` handler for
  `agent.plan` and `agent.mission`; validates envelope, scope
  (`agent.plan.invoke`/`agent.mission.invoke`), expiry, operation, idempotency
  pair (`message_id`/`idempotency_key`), and rejects Mission wrappers.
  `agent.mission` must persist before execution and return accepted/persisted
  promptly (HTTP 202 in current WIP); redelivery returns prior accepted result
  with `replayed: true`.
- `POST /api/v3/agent/plan`: legacy direct Plan route used only for Edge's
  explicit `{"plan": {...}}` compatibility path; new envelope callers use
  `/api/v3/agent/delivery`.
- `GET` (or `POST`) `/api/v3/agent/ping`: optional health probe.
- Auth: `Authorization: Bearer <NEREIDAGENT_EDGE_TOKEN>` for non-loopback
  peers; loopback trust is lab-only unless network isolation is guaranteed.
- Payload contracts: delivery envelope `nereid.delivery/v1`, payload types
  `agent.plan/v1` and `agent.mission/v1`, Mission `mission/v1`; events
  `nereid.event/v1`; artifacts `nereid.artifact/v1`.
- Existing Agent WIP route inspection: `main.py` registers
  `/api/v3/agent/delivery`, `/api/v3/agent/plan`,
  `/api/v3/agent/missions/status`, `/api/v3/agent/missions/cancel`, and
  `/api/v3/agent/ping` (GET/POST). The Edge profile intentionally uses the
  common delivery route for both enveloped operations.

## 8. Live integration evidence still required

Local Edge verification covers config validation, envelope verbatim forwarding,
legacy routing, token header injection, status/timeout/size/unreachable
mapping, duplicate invoke replay, one-way ack, catalog collision and media
marker limits using `httptest`/unit tests. Not available in this isolated
repo/run and therefore recorded as missing live S0 evidence:

1. real NereidLink machine token with `agent.plan.invoke` / `agent.mission.invoke`
   (and `agent.event.write` / `artifact.write`) executing operation invoke over
   MQTT against a running Link;
2. real Edge forward → running NereidAgent delivery route with shared
   `NEREIDAGENT_EDGE_TOKEN`, confirming accepted/persisted Mission response and
   Agent idempotent replay;
3. real Agent event/artifact outbox replay to Link event/artifact endpoints and
   Link `/v1/me/blob` 202 response verification;
4. Link catalog seed/operation policy change removing `OPERATION_HUMAN_ONLY` for
   machine principals on the seeded agent operations.

## Appendix A — Exact conflict set: local `main` (`9e74771`) vs HEAD

Command:
`git merge-tree --write-tree --allow-unrelated-histories --name-only main HEAD`
reported 187 add/add conflicts (all paths below):

```text
.dockerignore
.env.example
.github/dependabot.yml
.github/workflows/ci.yml
.github/workflows/dco.yml
.github/workflows/publish-dev.yml
.github/workflows/release.yml
.gitignore
.gitleaks.toml
CODE_OF_CONDUCT.md
CONTRIBUTING.md
Dockerfile
MILESTONES.md
Makefile
NODE_CONNECTOR_DESIGN.md
NOTICE
README.md
SECURITY.md
bin/test-oci-image.sh
cmd/nereid-edge/camera_profiles.go
cmd/nereid-edge/gateway_tls.go
cmd/nereid-edge/gateway_tls_test.go
cmd/nereid-edge/inference_cred_wiring.go
cmd/nereid-edge/inference_diag_test.go
cmd/nereid-edge/inference_presence.go
cmd/nereid-edge/main.go
docker-compose.override.yaml.example
docker-compose.yaml
docker/entrypoint.sh
docs/deployment.md
docs/edge-inference.md
docs/logging.md
docs/research/2026-10-04-edgex-sdk-selection.md
docs/research/edgex-connection-credentials.md
docs/research/edgex-device-services-compat.md
docs/research/edgex-sdk-go-analysis.md
docs/research/nereidlink-integration-surface.md
docs/roadmap.md
go.mod
go.sum
internal/attributes/filler.go
internal/attributes/filler_test.go
internal/binding/resolver.go
internal/binding/resolver_test.go
internal/cameraprofiles/cameraprofiles.go
internal/cameraprofiles/cameraprofiles_test.go
internal/command/handler.go
internal/command/handler_test.go
internal/config/config.go
internal/connector/alias.go
internal/connector/applier.go
internal/connector/applier_queue_test.go
internal/connector/edge_handler.go
internal/connector/exportmqtt_handler.go
internal/connector/handler.go
internal/connector/inference_cred_test.go
internal/connector/inference_handler.go
internal/connector/inference_handler_test.go
internal/connector/inference_health_test.go
internal/connector/inference_pipeline_test.go
internal/connector/inference_reject_test.go
internal/connector/manager_resource.go
internal/connector/manager_resource_handler.go
internal/connector/manager_resource_test.go
internal/connector/northbound_filter_handler.go
internal/connector/northbound_filter_handler_test.go
internal/connector/registry.go
internal/connector/registry_test.go
internal/connector/secret.go
internal/connector/secret_test.go
internal/connector/status.go
internal/corecmd/client.go
internal/corecmd/client_test.go
internal/gateway/client_profiles.go
internal/gateway/gateway.go
internal/gateway/gateway_test.go
internal/gateway/gateway_tls_test.go
internal/gateway/manager.go
internal/gateway/manager_models_test.go
internal/gateway/mapper.go
internal/gateway/mapper_test.go
internal/gateway/reconnector.go
internal/gateway/reconnector_test.go
internal/gatewayoperation/admin.go
internal/gatewayoperation/catalog.go
internal/gatewayoperation/diag.go
internal/gatewayoperation/handler.go
internal/gatewayoperation/handler_test.go
internal/gatewayoperation/sys_linux.go
internal/gatewayoperation/util.go
internal/health/health.go
internal/healthmonitor/legacy.go
internal/healthmonitor/monitor.go
internal/healthmonitor/monitor_test.go
internal/healthmonitor/probe.go
internal/inferencebridge/bridge.go
internal/inferencebridge/bridge_test.go
internal/inferencecred/cred.go
internal/inferencecred/cred_test.go
internal/linkwatch/watch.go
internal/linkwatch/watch_test.go
internal/metrics/metrics.go
internal/metrics/metrics_test.go
internal/onvifbind/onvif.go
internal/onvifbind/onvif_test.go
internal/pipeline/export.go
internal/pipeline/export_runtime.go
internal/pipeline/export_runtime_test.go
internal/pipeline/export_stage.go
internal/pipeline/export_test.go
internal/pipeline/nereid.go
internal/pipeline/telemetry.go
internal/pipeline/telemetry_test.go
internal/pipeline/uplink_filter.go
internal/pipeline/uplink_filter_test.go
internal/probe/handler.go
internal/probe/handler_test.go
internal/profile/downlink.go
internal/profile/downlink_edgex.go
internal/profile/downlink_edgex_test.go
internal/profile/downlink_store.go
internal/profile/downlink_store_test.go
internal/profile/downlink_test.go
internal/profile/fetcher.go
internal/profile/profile_test.go
internal/profile/publisher.go
internal/profile/sync.go
internal/profile/sync_test.go
internal/profile/watcher.go
internal/profile/watcher_test.go
internal/secrets/binder.go
internal/secrets/catalog.go
internal/secrets/catalog_test.go
internal/secrets/codec.go
internal/secrets/codec_test.go
internal/secrets/handler.go
internal/secrets/handler_test.go
internal/secrets/key.go
internal/secrets/key_test.go
internal/secrets/store.go
internal/secrets/store_test.go
internal/settings/settings.go
internal/settings/settings_test.go
internal/shadow/handler.go
internal/shadow/handler_test.go
local.mk.example
res/configuration.yaml
third_party/nereidlink/LICENSE
third_party/nereidlink/NOTICE
third_party/nereidlink/THIRD_PARTY_NOTICES
third_party/nereidlink/sdk/device/go/README.md
third_party/nereidlink/sdk/device/go/attributes.go
third_party/nereidlink/sdk/device/go/command.go
third_party/nereidlink/sdk/device/go/connector.go
third_party/nereidlink/sdk/device/go/credentials.go
third_party/nereidlink/sdk/device/go/devicehttp/client.go
third_party/nereidlink/sdk/device/go/devicehttp/client_test.go
third_party/nereidlink/sdk/device/go/devicemqtt/broker_test.go
third_party/nereidlink/sdk/device/go/devicemqtt/client.go
third_party/nereidlink/sdk/device/go/devicemqtt/device.go
third_party/nereidlink/sdk/device/go/devicemqtt/device_test.go
third_party/nereidlink/sdk/device/go/devicemqtt/tls_internal_test.go
third_party/nereidlink/sdk/device/go/devicemqtt/will.go
third_party/nereidlink/sdk/device/go/discovery.go
third_party/nereidlink/sdk/device/go/doc.go
third_party/nereidlink/sdk/device/go/edge.go
third_party/nereidlink/sdk/device/go/errors.go
third_party/nereidlink/sdk/device/go/events.go
third_party/nereidlink/sdk/device/go/examples/gateway/main.go
third_party/nereidlink/sdk/device/go/examples/simple/main.go
third_party/nereidlink/sdk/device/go/frames_test.go
third_party/nereidlink/sdk/device/go/gateway.go
third_party/nereidlink/sdk/device/go/gateway/gateway.go
third_party/nereidlink/sdk/device/go/gateway/gateway_test.go
third_party/nereidlink/sdk/device/go/gateway/surface.go
third_party/nereidlink/sdk/device/go/inference_test.go
third_party/nereidlink/sdk/device/go/operations.go
third_party/nereidlink/sdk/device/go/ota.go
third_party/nereidlink/sdk/device/go/probe.go
third_party/nereidlink/sdk/device/go/profiles.go
third_party/nereidlink/sdk/device/go/profiles_downlink.go
third_party/nereidlink/sdk/device/go/profiles_downlink_test.go
third_party/nereidlink/sdk/device/go/profiles_test.go
third_party/nereidlink/sdk/device/go/secrets.go
third_party/nereidlink/sdk/device/go/shadow.go
third_party/nereidlink/sdk/device/go/telemetry.go
third_party/nereidlink/sdk/device/go/topics.go
```
