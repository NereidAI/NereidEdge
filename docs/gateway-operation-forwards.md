<!-- Copyright (C) 2026 NereidAI; SPDX-License-Identifier: Apache-2.0 -->

# Gateway Operation Forwards

Config-driven forwards turn a NereidLink gateway operation into a verbatim
HTTP forward to a local service, without adding operation-specific code to
NereidEdge. Each configured forward is advertised in hello, invoked through
`v1/gateway/operations/invoke`, and answered on
`v1/gateway/operations/result`.

The reviewed profile forwards the Agentic Foundation operation catalog to
NereidAgent. The mechanism remains generic: any operation name, local target,
and JSON payload shape works; NereidEdge validates only transport concerns and
the explicit legacy-plan compatibility path.

## Supported reviewed operations

| Operation | Local target (Compose DNS) | Method | Interaction | Risk | Timeout |
|---|---|---|---|---|---|
| `agent.plan` | `http://nereid-agent:59751/api/v3/agent/delivery` | POST | request-response | write → advertised `normal` | 30000 ms |
| `agent.mission` | `http://nereid-agent:59751/api/v3/agent/delivery` | POST | request-response | write → advertised `normal` | 10000 ms |
| `agent.ping` (optional) | `http://nereid-agent:59751/api/v3/agent/ping` | GET | request-response | read | 3000 ms |

`agent.plan` also carries an optional `LegacyTargetURL`
(`http://nereid-agent:59751/api/v3/agent/plan`) for the explicit legacy
`{"plan": {...}}` compatibility path described below. NereidAgent selects
`agent.plan` versus `agent.mission` from the delivery envelope's `operation`
field on the shared `/api/v3/agent/delivery` route.

Mission submission is intentionally bounded to a short accepted/persisted
call. NereidAgent must persist the Mission and return its accepted response
(for example HTTP 202) quickly; execution progress and artifacts return through
the Agent event/artifact outbox, not through a long synchronous HTTP wait.

## Configuration

Under `NereidEdge.Operations.Forwards` in `res/configuration.yaml`, keyed by
operation name — one entry per forward:

```yaml
NereidEdge:
  # Explicit Edge-side binary/base64 telemetry marker cap (decoded bytes).
  # 10485760 (10 MiB) matches NereidLink's default blob.media_max_bytes.
  MediaMaxBytes: 10485760
  Operations:
    Forwards:
      agent.plan:
        TargetURL: "http://nereid-agent:59751/api/v3/agent/delivery"
        LegacyTargetURL: "http://nereid-agent:59751/api/v3/agent/plan"
        Method: POST
        Interaction: request-response
        Risk: write
        TimeoutMs: 30000
        TokenFile: ""
      agent.mission:
        TargetURL: "http://nereid-agent:59751/api/v3/agent/delivery"
        Method: POST
        Interaction: request-response
        Risk: write
        TimeoutMs: 10000
        TokenFile: ""
      agent.ping:
        TargetURL: "http://nereid-agent:59751/api/v3/agent/ping"
        Method: GET
        Interaction: request-response
        Risk: read
        TimeoutMs: 3000
        TokenFile: ""
```

Each field is a scalar leaf, so it can be overridden per operation with
`NEREIDEDGE_OPERATIONS_FORWARDS_<OPERATION>_<FIELD>`, for example
`NEREIDEDGE_OPERATIONS_FORWARDS_AGENT_PLAN_TARGETURL` or
`NEREIDEDGE_OPERATIONS_FORWARDS_AGENT_MISSION_TOKENFILE` (pass these through
`docker-compose.override.yaml`). `LegacyTargetURL` is accepted only for
`agent.plan`; setting it on `agent.mission` fails startup validation.

Defaults applied by `ResolveForwards`: method `POST`, interaction
`request-response`, risk `normal`, timeout `15000` ms, and timeout range
`100..60000` ms. Invalid entries fail startup before the first hello so an
unusable advertised operation never shadows a native one. Duplicate forward
names and collisions with native operations (including conditional
`service.restart`, `inference.diag`, and `camera.profiles`) are rejected.
`Risk: write` advertises as protocol `normal` (the SDK has no `write` risk
level); `Risk: read` advertises as read-only.

### Auth token: TokenFile or secret mount

`TokenFile` (or `Token` via secret injection in a non-committed runtime source)
is sent as `Authorization: Bearer <token>` and is never logged. Production
deployments must use `TokenFile` pointing at a mounted secret, for example:

```yaml
volumes:
  - ./secrets/nereid-agent-forward-token:/run/secrets/nereid-agent-forward-token:ro
environment:
  - NEREIDEDGE_OPERATIONS_FORWARDS_AGENT_PLAN_TOKENFILE=/run/secrets/nereid-agent-forward-token
  - NEREIDEDGE_OPERATIONS_FORWARDS_AGENT_MISSION_TOKENFILE=/run/secrets/nereid-agent-forward-token
  - NEREIDEDGE_OPERATIONS_FORWARDS_AGENT_PING_TOKENFILE=/run/secrets/nereid-agent-forward-token
```

Committed configuration keeps `TokenFile: ""` and `Token` empty; never commit
a real token. The matching secret on NereidAgent is
`NEREIDAGENT_EDGE_TOKEN` (its delivery authenticator accepts a loopback peer
or `Authorization: Bearer <NEREIDAGENT_EDGE_TOKEN>` for non-loopback peers).
Restrict token file permissions to the service account, for example `0400`.

## Lab versus production deployment

| Deployment | Target URLs | Auth and network guidance |
|---|---|---|
| Docker Compose on `edgex_edgex-network` (lab or production) | `http://nereid-agent:59751/...` using the NereidAgent service name | Same external EdgeX network. Lab bring-up may temporarily use loopback trust; production must configure `TokenFile` + `NEREIDAGENT_EDGE_TOKEN`. |
| Bare metal or shared host/network namespace (lab) | Override to `http://127.0.0.1:59751/...` (including `LEGACYTARGETURL` for `agent.plan`) | Loopback only. Production still requires the bearer token `TokenFile`; never expose Agent's port publicly. |
| Production / non-loopback Edge→Agent hop | Local private address or service DNS that still passes the local-target guard | Required: bearer token via secret mount, Agent bind restricted to the local/EdgeX network, TLS or a network policy for any non-loopback path, and minimum token-file permissions. |

NereidAgent listens on port **59751** (verified in
`NereidAgent/res/configuration.yaml` and `NereidAgent/docker-compose.yaml`);
the old `59999` example was a placeholder and has been removed. All sample
targets resolve locally.

### SSRF / local-target guard

Targets are restricted to localhost / the local `edgex-network`: loopback and
private IPs (including IPv6 loopback), `localhost`/`*.localhost`, addresses
ending in `.edgex-network`, and single-label Docker service names such as
`nereid-agent`. Public hostnames, embedded URL credentials, and non-HTTP(S)
schemes are rejected at startup. Forward HTTP requests never follow redirects
(a 3xx is a target error) and never use environment proxies, so a local target
cannot bounce Edge to an arbitrary public endpoint.

## Delivery envelope forwarding

The Link operation `params` document for a versioned Agent delivery must be
the complete `nereid.delivery/v1` envelope. Edge forwards that object as the
HTTP JSON body unchanged (no `{"params": ...}`, no `{"plan": ...}`, and no
second wrapping). Business schema validation (required fields, expiry, scope,
payload version, Mission/Plan contents) belongs to NereidAgent.

Example `params` for `agent.mission` (also the exact HTTP body Edge sends):

```json
{
  "delivery_version": "nereid.delivery/v1",
  "message_id": "00000000-0000-4000-8000-000000000001",
  "idempotency_key": "mission-0001",
  "issued_at": "2026-12-26T10:00:00+08:00",
  "expires_at": "2026-12-26T10:05:00+08:00",
  "tenant_id": "tenant-1",
  "gateway_id": "gateway-1",
  "device_id": "device-1",
  "operation": "agent.mission",
  "correlation": {
    "session_id": "",
    "run_id": "",
    "work_request_id": "",
    "work_set_id": "",
    "job_id": "",
    "mission_id": "mission-1",
    "plan_id": ""
  },
  "payload_type": "agent.mission/v1",
  "payload_version": "1.0.0",
  "payload": {
    "mission_schema_version": "mission/v1",
    "mission_id": "mission-1"
  },
  "auth": {
    "mode": "link_machine_bearer",
    "scope": "agent.mission.invoke",
    "cloud_decision_ref": "sage-decision:v1"
  }
}
```

`agent.ping` uses GET with no request body. Forward transport checks:

- JSON object parameters (missing params become `{}` for non-GET methods);
- request body at most 64 KiB (matching the Link operation params cap);
- when present on an `agent.*` operation, `delivery_version` must be
  `nereid.delivery/v1`;
- when `operation` is present on an `agent.*` operation, it must equal the
  invoked operation name;
- response body at most 64 KiB (matching the Link result cap) and valid JSON;
- timeout from the descriptor, optionally shortened by the invoke
  `timeout_ms` and clamped to `100..60000` ms.

### Legacy `{"plan": {...}}` compatibility path

The old nested `{"plan": {...}}` body is accepted **only** for `agent.plan` as
an explicit compatibility path during migration. When detected:

1. Edge forwards the body unchanged to `LegacyTargetURL` (or `TargetURL` when
   no separate legacy route is configured);
2. Edge logs `legacy_plan_wrapper=true` with the operation name;
3. the body is still forwarded without an additional wrapper.

`agent.mission` rejects a legacy plan wrapper before any HTTP call with
`forward_legacy_plan_forbidden`; the new Mission path never accepts the old
nested wrapper. Callers should migrate `agent.plan` to the complete
`nereid.delivery/v1` envelope as well.

## Idempotency, retries, and result semantics

- Edge caches results by invoke id for 10 minutes (bounded to 4096 entries). A
  duplicate frame returns the cached result and does not repeat the HTTP call;
  a duplicate arriving while the first call is still in flight waits for the
  first result and replays it.
- `one-way` forwards send the Success ack only after the local HTTP target
  returns 2xx. A non-2xx, timeout, invalid response, oversized result, or
  unreachable target produces a failure frame instead.
- `request-response` forwards return the target's JSON body on 2xx; empty 2xx
  bodies become `{}`.
- Edge does **not** automatically retry non-idempotent POST forwards. Link/NATS
  redelivery is safe because the delivery envelope carries `message_id` and
  `idempotency_key`, and NereidAgent deduplicates them; Edge's invoke-id cache
  adds a local dedupe layer for MQTT redelivery. The in-memory invoke cache is
  lost on process restart, so Agent's durable idempotency remains authoritative.
- Each invoke runs on its own goroutine, so a slow local target never blocks
  MQTT dispatch.

### Error mapping

`OperationResult.error` carries a stable transport-safe code prefix:

| Code | Meaning |
|---|---|
| 2xx (no error; `result` = Agent JSON) | Agent accepted/returned the call; for one-way this is the acceptance ack. |
| `forward_target_rejected (status=4xx)` | Agent rejected validation/auth/scope (4xx). |
| `forward_target_error (status=5xx or 3xx)` | Agent failed (5xx) or redirected (3xx, not followed). |
| `forward_timeout` | Local HTTP call or response read exceeded the operation deadline. |
| `forward_unreachable` | Edge could not connect to the local Agent target. |
| `forward_invalid_response` | 2xx response body was not valid JSON. |
| `forward_response_too_large` | 2xx response exceeded the 64 KiB result cap. |
| `forward_request_too_large` | Request JSON exceeded the 64 KiB params cap. |
| `forward_envelope_mismatch` | Envelope version or operation name did not match the invoked transport operation. |
| `forward_legacy_plan_forbidden` | Legacy `{"plan": ...}` wrapper sent to `agent.mission`. |
| `forward_read_failed` | Response body read/close failed outside a timeout. |
| `forward_invalid_request` | Request construction or JSON encoding failed. |

Gateway offline is a Link-side condition: when the gateway MQTT session is
offline, Link refuses operation invokes immediately (`NOT_CONNECTED`) and never
queues them, so Edge receives no frame. If the link drops while Edge is
publishing a result, `RespondOperation` fails and Edge logs the publish error;
there is no local result replay queue.

## Relationship to NereidLink machine policy

NereidEdge advertises configured forwards through the standard hello
`operations[]` catalog and enforces only local transport/auth/SSRF rules. It
cannot grant Link permissions. In the inspected Link baseline, machine
(service-account) callers are refused for gateway operations at every risk
level with `OPERATION_HUMAN_ONLY`. The Link slice must remove that machine
refusal for the seeded agent operations and add the catalog entries and
machine scopes from `00-contract.md` §7:

- `agent.plan` → `agent.plan.invoke`
- `agent.mission` → `agent.mission.invoke`
- `agent.event` → `agent.event.write`
- `artifact.upload` → `artifact.write`

Until those Link changes and the Agent route/auth changes land, a live
machine-principal Link→Edge→Agent S0 run is blocked and is recorded as a
handoff item. Edge's own forward tests use local `httptest` targets.

## Events, media markers, and large artifacts

Edge does not own Mission state or the Agent durable outbox. The minimum
transport boundary is documented in
[agentic-foundation-edge-handoff.md](agentic-foundation-edge-handoff.md):
versioned `nereid.event/v1` events go to a Link-facing event topic/API with
at-least-once replay and idempotency by `event_id`; large artifacts stream to
NereidLink's `/v1/me/blob` or chunked artifact API, never MQTT base64.

For small telemetry media, the existing `frame` → `image/jpeg` fallback is
preserved. Explicit `mediaType` content types and an optional reading tag
`filename` (sanitized) are carried in the structured marker; when `filename` is
absent, the sanitized reading id/origin plus media-type extension is used.
`NereidEdge.MediaMaxBytes` caps one decoded binary/base64 marker (default
`10485760` = 10 MiB, matching Link's default `blob.media_max_bytes`). An
oversized reading is skipped before base64 encoding; larger artifacts must use
the blob upload path.

## Troubleshooting

| Symptom | Likely cause and fix |
|---|---|
| `forward_unreachable` / connection refused | Wrong host/port. Compose on `edgex_edgex-network` uses `nereid-agent:59751`; bare metal uses `127.0.0.1:59751`. Confirm Edge and Agent share the network/host namespace. |
| `forward_target_rejected (status=401/403)` | Agent auth/scope failure. Mount `TokenFile` read-only and set the matching `NEREIDAGENT_EDGE_TOKEN`; use loopback only for trusted lab bring-up. |
| `forward_timeout` on `agent.mission` | Agent did not return accepted/persisted quickly (10 s bound). Check Agent Mission store/migration and make intake return 202 before long execution; full execution results belong on events. |
| `forward_response_too_large` or `forward_request_too_large` | Payload exceeds the 64 KiB operation frame cap; keep operation params/results as envelopes and move bulk data/artifacts to Link event/blob APIs. |
| `forward_envelope_mismatch` | Envelope `operation` does not match the invoked operation, or `delivery_version` is not `nereid.delivery/v1`. |
| `forward_legacy_plan_forbidden` | Caller wrapped an `agent.mission` request as `{"plan": ...}`; send the full `nereid.delivery/v1` envelope instead. |
| Log shows `legacy_plan_wrapper=true` | An `agent.plan` caller still uses the old nested wrapper; it was forwarded to the legacy route. Migrate the caller to the delivery envelope. |
| Startup fails with `invalid operations.forwards` | Fix target URL/local guard, token file path, timeout/method/interaction/risk values, or remove native-operation collisions before hello. |
