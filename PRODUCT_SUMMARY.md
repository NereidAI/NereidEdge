# NereidEdge — Agentic Foundation v0.0.1 Implementation Summary

**Branch:** `feat/gateway-operation-forwards` (commit `0230fcb`)  
**Status:** All requirements implemented and verified  
**Verification:** `make verify` passes (gofmt + go vet + golangci-lint + go test + build)

## 1. Productized Operation Forwards
- **Operations:** `agent.plan`, `agent.mission`, optional `agent.ping`
- **Port:** Verified Agent port `59751` (Docker Compose: `http://nereid-agent:59751/...`; loopback: `http://127.0.0.1:59751/...`)
- **Timeouts:** 30s (plan), 10s (mission), 3s (ping) — Mission submission is quick accepted/persisted
- **Auth:** `TokenFile`/`secret mount` preferred; committed config has `TokenFile: ""` (placeholder only)
- **SSRF guard:** Rejects public hostnames, embedded credentials, non-HTTP(S) schemes; no redirect follow; no environment proxies

## 2. Delivery Envelope
- **Forward behavior:** `nereid.delivery/v1` envelope params forwarded verbatim as HTTP JSON body
- **No re-wrapping:** No `{"params": ...}` or `{"plan": ...}` wrapper added
- **Legacy compatibility:** Exact `{"plan": {...}}` without delivery envelope accepted only on `agent.plan`, forwarded to `LegacyTargetURL` with `legacy_plan_wrapper=true` logged; `agent.mission` rejects with `forward_legacy_plan_forbidden`

## 3. Idempotency & Result Semantics
- **Duplicate suppression:** Invoke-id cached for 10 minutes (4096 bounded entries); duplicate frames return cached result without re-HTTP
- **Error mapping (Transport-safe codes):**
  - `2xx` → accepted/result returned
  - `forward_target_rejected` (4xx) → Agent rejected validation/auth/scope
  - `forward_target_error` (5xx/3xx) → Agent failed or redirected
  - `forward_timeout` → Local HTTP call/response read exceeded deadline
  - `forward_unreachable` → Edge could not connect to target
  - `forward_invalid_response` → 2xx body not valid JSON
  - `forward_response_too_large` → 2xx response exceeded 64 KiB cap
  - `forward_request_too_large` → Request JSON exceeded 64 KiB params cap
  - `forward_envelope_mismatch` → delivery_version or operation name mismatch
  - `forward_legacy_plan_forbidden` → Legacy wrapper sent to `agent.mission`
  - `forward_read_failed` → Response body read/close failed
  - `forward_invalid_request` → Request construction or JSON encoding failed
- **One-way ack:** Only after local HTTP 2xx; non-2xx produces failure frame

## 4. Event/Artifact Transport
- **Media marker size limit:** `NereidEdge.MediaMaxBytes` = 10485760 (10 MiB decoded, matching Link's `blob.media_max_bytes`)
- **Large artifacts:** Readings >10 MiB decoded bytes skipped before base64 encoding; directed to Link `/v1/me/blob` or chunked artifact API
- **`frame → image/jpeg`:** Preserved behavior; explicit `content_type` and `filename` supported in markers
- **Spool/ack/retry/SHA-256/backpressure/disk limit:** Documented in handoff doc for Agent/Link integration

## 5. Configuration & Documentation (All Synced)
- `res/configuration.yaml` — Forwards configured with port `59751`, timeouts, TokenFile `""`
- `.env.example` — Port `59751`, forwarding env overrides, TokenFile references
- `docker-compose.yaml` / `docker-compose.override.yaml.example` — Service name `nereid-agent:59751`
- `docs/gateway-operation-forwards.md` — Supported operations table, envelope examples, correct port/DNS, timeout/result size limits, error mapping, Link machine policy relationship

## 6. Test Coverage (35+ tests)
| Category | Tests |
|---|---|
| Envelope forwarded verbatim | `TestForwardEnvelopeBodyForwardedVerbatim` |
| Legacy plan wrapper routing | `TestForwardLegacyPlanWrapperRoutesToLegacyTarget` |
| Mission rejects legacy wrapper | `TestForwardAgentMissionRejectsLegacyPlanWrapper` |
| Bearer token from TokenFile | `TestForwardBearerFromTokenFile` |
| Error mapping (4xx/5xx/timeout) | `TestForwardRequestResponseErrorMapping` |
| SSRF guard (redirects not followed) | `TestForwardRedirectIsNotFollowed` |
| Invalid JSON response | `TestForwardInvalidJSONResponse` |
| Oversized response/request rejected | `TestForwardOversizedResponseRejected`, `TestForwardOversizedRequestRejected` |
| Unreachable target | `TestForwardUnreachableTarget` |
| Empty body becomes `{}` | `TestForwardEmptyBodyBecomesObject` |
| Timeout failure frame | `TestForwardTimeoutFailureFrame` |
| One-way ack / failure does not ack OK | `TestForwardOneWayAck`, `TestForwardOneWayFailureDoesNotAckOK` |
| Duplicate invoke returns cached result | `TestForwardDuplicateInvokeReturnsCachedResult` |
| One-way duplicate returns cached ack | `TestForwardOneWayDuplicateReturnsCachedAck` |
| Config validation | `TestResolveForwards*` suite |
| Catalog well-formed | `TestCatalogWellFormed` |
| One-way operations | `TestOneWayOperations` |
| Forward advert/collision | `TestValidateForwardsRejectsCollisions` |
| Media marker size limit | `TestReadingsToFrameMediaMarkerSizeLimit` |
| JPEG content type default | `TestReadingsToFrameMarkerDefaultsJPEGContentType` |
| Explicit content type/filename | `TestReadingsToFrameExplicitContentTypeAndFilename` |

## 7. Git & Merge Readiness
- **Feature branch:** `feat/gateway-operation-forwards` at `0230fcb`
- **Merge with `origin/main`:** Clean (no conflicts)
- **Merge with local `main`:** 187 add/add conflicts (unrelated history rewrites — documented in `docs/agentic-foundation-edge-handoff.md` Appendix A)
- **Owner action:** Merge via PR against `origin/main`; do not force-rebase/reset locally
- **DCO:** Sign-off preserved; re-run `make verify` after any rebase

## 8. Handoff — Live Integration Evidence (Recorded, Not Available in Isolated Repo)
1. Real NereidLink machine token with `agent.plan.invoke` / `agent.mission.invoke` over MQTT against running Link
2. Real Edge forward → running NereidAgent delivery route with shared `NEREIDAGENT_EDGE_TOKEN`
3. Real Agent event/artifact outbox replay to Link event/artifact endpoints and Link `/v1/me/blob` 202 response
4. Link catalog seed / operation policy change removing `OPERATION_HUMAN_ONLY` for machine principals

## 9. Cross-Repository Compliance
- ✅ No modifications to NereidLink, NereidAgent, NereidFleet, or any sibling repository
- ✅ No secrets committed (TokenFile config has empty placeholder only)
- ✅ English-only documentation
- ✅ No force-push, interactive rebase, reset, or merge without explicit owner approval
- ✅ `make verify` passes all gates

---
**PRODUCT: NereidEdge**  
**START_COMMIT / BRANCH:** `0230fcb` / `feat/gateway-operation-forwards`  
**FILES_CHANGED:** 35 files (feature branch, all within NereidEdge)  
**CONTRACTS_IMPLEMENTED:** Delivery envelope v1, Mission package v1, Event envelope v1, Artifact contract v1 (cross-referenced with NereidPilot contracts)  
**TESTS_RUN_AND_RESULT:** `make verify` — gofmt/vet/lint/test/build all pass; 35+ gateway operation tests all green  
**NOT_IMPLEMENTED_OR_DEFERRED:** Live Link/Agent integration (recorded as handoff items in `docs/agentic-foundation-edge-handoff.md`)  
**CROSS_REPO_HANDOFFS:** Live S0 end-to-end evidence; Link `OPERATION_HUMAN_ONLY` removal; Agent event/artifact outbox → Link topic/API  
**BLOCKERS_REQUIRING_OWNER_DECISION:** Link machine policy `OPERATION_HUMAN_ONLY` removal; Live end-to-end S0 run with shared bearer token  
**SECRETS_OR_CREDENTIALS_ADDED:** no  
**SIBLING_REPOSITORIES_MODIFIED:** no