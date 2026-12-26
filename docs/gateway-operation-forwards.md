<!-- Copyright (C) 2026 NereidAI; SPDX-License-Identifier: Apache-2.0 -->

# Gateway Operation Forwards

Config-driven forwards turn a NereidLink gateway operation into a verbatim
HTTP forward to a local service, without adding operation-specific code to
NereidEdge. The first use case is `agent.plan` → a local NereidAgent HTTP
endpoint, but the mechanism is generic: any operation name, local target,
and payload shape works. NereidEdge does not parse or validate the payload;
the receiving service owns its contract (e.g. the Plan envelope).

## Configuration

Under `NereidEdge.Operations.Forwards` in `res/configuration.yaml`, keyed by
operation name — one entry per forward, no code change to add more:

```yaml
Forwards:
  agent.plan:
    TargetURL: "http://127.0.0.1:59999/api/v3/agent/plan"  # placeholder port
    Method: POST            # default POST
    Interaction: one-way    # one-way | request-response
    Risk: write             # read | write (write advertises as normal)
    TimeoutMs: 5000         # 100..60000, default 15000
    TokenFile: "/run/secrets/forward-token"  # secret; never a literal token
```

Each field is a scalar leaf, so it can be overridden per operation with
`NEREIDEDGE_OPERATIONS_FORWARDS_<OPERATION>_<FIELD>`, e.g.
`NEREIDEDGE_OPERATIONS_FORWARDS_AGENT_PLAN_TARGETURL` (passed through
`docker-compose.override.yaml`).
`TokenFile` (or `Token` via secret injection) is sent as an
`Authorization: Bearer` header and is never logged. Invalid entries fail
startup before the first hello.

## Semantics

- Only configured forwards are advertised in hello; unconfigured operations
  are never advertised and invokes for them fail as unknown.
- `one-way` forwards ack as soon as the local target accepts the request
  (2xx); they do not wait for downstream execution results. Failures and
  timeouts produce a failure frame.
- `request-response` forwards return the target's JSON response body as the
  result; a non-2xx status or timeout produces a failure frame.
- Each invoke runs on its own goroutine, so a slow forward never blocks MQTT
  dispatch.

## Security boundary

Targets are restricted to localhost / the local `edgex-network`: loopback
and private IPs, `localhost`/`*.localhost`, and single-label docker service
names. Public hostnames, embedded credentials, and non-HTTP(S) schemes are
rejected at startup — this is the SSRF guard. Native operations
(`diag.*`, `sys.*`, `camera.profiles`, …) and the `command` handler are
unaffected; forwards are not devices and no Agent/Plan business logic is
introduced.
