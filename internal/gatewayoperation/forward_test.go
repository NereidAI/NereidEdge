// Copyright (C) 2026 NereidAI
// SPDX-License-Identifier: Apache-2.0

package gatewayoperation

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/edgexfoundry/go-mod-core-contracts/v4/clients/logger"

	"github.com/nereidai/nereidedge/internal/config"
	device "github.com/nereidai/nereidlink/sdk/device/go"
)

// captureLogger embeds the mock logger and records Infof lines for assertions.
type captureLogger struct {
	logger.LoggingClient
	mu    sync.Mutex
	infos []string
}

func (c *captureLogger) Infof(format string, args ...interface{}) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.infos = append(c.infos, fmt.Sprintf(format, args...))
}

func (c *captureLogger) contains(substr string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, line := range c.infos {
		if strings.Contains(line, substr) {
			return true
		}
	}
	return false
}

func TestForwardAdvertisedOnlyWhenConfigured(t *testing.T) {
	if _, ok := New(Config{}).catalog["agent.plan"]; ok {
		t.Fatal("agent.plan must not be advertised without configuration")
	}
	h := New(Config{Options: Options{Forwards: []Forward{{
		Operation: "agent.plan", TargetURL: "http://127.0.0.1:59751/api/v3/agent/delivery", Interaction: "one-way", Risk: "write", TimeoutMs: 5000,
	}}}})
	advert, ok := h.catalog["agent.plan"]
	if !ok {
		t.Fatal("agent.plan must be advertised when configured")
	}
	if advert.Interaction != device.OperationInteractionOneWay || advert.Risk != device.OperationRiskNormal {
		t.Fatalf("unexpected advert: %+v", advert)
	}
}

func TestForwardAgentProfileAdverts(t *testing.T) {
	h := New(Config{Options: Options{Forwards: []Forward{
		{Operation: OperationAgentPlan, TargetURL: "http://nereid-agent:59751/api/v3/agent/delivery", Method: "POST", Interaction: "request-response", Risk: "write", TimeoutMs: 30000},
		{Operation: OperationAgentMission, TargetURL: "http://nereid-agent:59751/api/v3/agent/delivery", Method: "POST", Interaction: "request-response", Risk: "normal", TimeoutMs: 10000},
		{Operation: OperationAgentPing, TargetURL: "http://nereid-agent:59751/api/v3/agent/ping", Method: "GET", Interaction: "request-response", Risk: "read", TimeoutMs: 3000},
	}}})
	for op, want := range map[string]struct {
		timeout int
		risk    string
	}{
		OperationAgentPlan:    {30000, device.OperationRiskNormal},
		OperationAgentMission: {10000, device.OperationRiskNormal},
		OperationAgentPing:    {3000, device.OperationRiskRead},
	} {
		advert, ok := h.catalog[op]
		if !ok {
			t.Fatalf("%s not advertised", op)
		}
		if advert.TimeoutMs != want.timeout || advert.Risk != want.risk || advert.Interaction != device.OperationInteractionRequestResponse {
			t.Fatalf("%s advert mismatch: %+v", op, advert)
		}
	}
}

func TestValidateForwardsRejectsCollisions(t *testing.T) {
	if err := ValidateForwards([]Forward{{Operation: "diag.ping"}}); err == nil {
		t.Fatal("collision with native operation must be rejected")
	}
	for _, op := range []string{OperationServiceRestart, OperationInferenceDiag, OperationCameraProfiles} {
		if err := ValidateForwards([]Forward{{Operation: op}}); err == nil {
			t.Fatalf("conditional native operation %q collision must be rejected", op)
		}
	}
	if err := ValidateForwards([]Forward{{Operation: "custom.op"}, {Operation: "custom.op"}}); err == nil {
		t.Fatal("duplicate forward operation must be rejected")
	}
	if err := ValidateForwards([]Forward{{Operation: ""}}); err == nil {
		t.Fatal("empty forward operation must be rejected")
	}
	if err := ValidateForwards([]Forward{{Operation: "custom.op"}}); err != nil {
		t.Fatalf("custom operation must be accepted: %v", err)
	}
}

func TestForwardEnvelopeBodyForwardedVerbatim(t *testing.T) {
	var gotBody, gotAuth, gotContentType string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		gotBody, gotAuth, gotContentType = string(b), r.Header.Get("Authorization"), r.Header.Get("Content-Type")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"accepted":true}`))
	}))
	defer srv.Close()
	fake := &fakeGateway{}
	h := New(Config{Gateway: fake, Options: Options{Forwards: []Forward{{
		Operation: OperationAgentMission, TargetURL: srv.URL + "/api/v3/agent/delivery",
		Method: "POST", Interaction: "request-response", TimeoutMs: 5000, Token: "sekret",
	}}}})
	envelope := map[string]any{
		"delivery_version": "nereid.delivery/v1",
		"message_id":       "msg-1",
		"idempotency_key":  "idem-1",
		"issued_at":        "2026-12-26T10:00:00+08:00",
		"expires_at":       "2026-12-26T10:05:00+08:00",
		"tenant_id":        "tenant-1",
		"gateway_id":       "gateway-1",
		"device_id":        "device-1",
		"operation":        "agent.mission",
		"correlation":      map[string]any{"mission_id": "mission-1"},
		"payload_type":     "agent.mission/v1",
		"payload_version":  "1.0.0",
		"payload":          map[string]any{"mission_id": "mission-1", "steps": []any{}},
		"auth":             map[string]any{"mode": "link_machine_bearer", "scope": "agent.mission.invoke", "cloud_decision_ref": "sage:v1"},
	}
	h.Handle(device.OperationInvoke{ID: "env-1", Operation: OperationAgentMission, Params: envelope})
	if len(fake.results) != 1 || !fake.results[0].OK {
		t.Fatalf("want one OK result, got %+v", fake.results)
	}
	var got map[string]any
	if err := json.Unmarshal([]byte(gotBody), &got); err != nil {
		t.Fatalf("forwarded body not JSON: %v body=%q", err, gotBody)
	}
	if !reflect.DeepEqual(got, envelope) {
		t.Fatalf("forwarded envelope changed:\n got=%#v\nwant=%#v", got, envelope)
	}
	for _, wrapper := range []string{"params", "plan"} {
		if _, ok := got[wrapper]; ok {
			t.Fatalf("forwarded envelope wrapped under %q: %s", wrapper, gotBody)
		}
	}
	if gotAuth != "Bearer sekret" {
		t.Fatalf("authorization = %q", gotAuth)
	}
	if gotContentType != "application/json" {
		t.Fatalf("content-type = %q", gotContentType)
	}
}

func TestForwardLegacyPlanWrapperRoutesToLegacyTarget(t *testing.T) {
	var deliveryCalls, legacyCalls atomic.Int32
	var legacyBody string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		switch r.URL.Path {
		case "/delivery":
			deliveryCalls.Add(1)
		case "/legacy":
			legacyCalls.Add(1)
			legacyBody = string(b)
		}
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()
	capLog := &captureLogger{LoggingClient: logger.NewMockClient()}
	h := New(Config{Gateway: &fakeGateway{}, Logger: capLog, Options: Options{Forwards: []Forward{{
		Operation: OperationAgentPlan, TargetURL: srv.URL + "/delivery", LegacyTargetURL: srv.URL + "/legacy",
		Method: "POST", Interaction: "request-response", TimeoutMs: 5000,
	}}}})
	legacy := map[string]any{"plan": map[string]any{"schema_version": float64(1), "plan_id": "plan-1"}}
	h.Handle(device.OperationInvoke{ID: "legacy-1", Operation: OperationAgentPlan, Params: legacy})
	if deliveryCalls.Load() != 0 || legacyCalls.Load() != 1 {
		t.Fatalf("legacy wrapper routing delivery=%d legacy=%d", deliveryCalls.Load(), legacyCalls.Load())
	}
	var got map[string]any
	if err := json.Unmarshal([]byte(legacyBody), &got); err != nil || !reflect.DeepEqual(got, legacy) {
		t.Fatalf("legacy body changed: %q err=%v", legacyBody, err)
	}
	if !capLog.contains("legacy_plan_wrapper=true") {
		t.Fatalf("missing legacy_plan_wrapper=true log; logs=%v", capLog.infos)
	}
}

func TestForwardAgentPlanEnvelopeUsesDeliveryTarget(t *testing.T) {
	var deliveryCalls, legacyCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/delivery":
			deliveryCalls.Add(1)
		case "/legacy":
			legacyCalls.Add(1)
		}
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()
	h := New(Config{Gateway: &fakeGateway{}, Options: Options{Forwards: []Forward{{
		Operation: OperationAgentPlan, TargetURL: srv.URL + "/delivery", LegacyTargetURL: srv.URL + "/legacy",
		Method: "POST", Interaction: "request-response", TimeoutMs: 5000,
	}}}})
	envelope := map[string]any{"delivery_version": "nereid.delivery/v1", "operation": "agent.plan", "payload_type": "agent.plan/v1", "payload": map[string]any{}}
	h.Handle(device.OperationInvoke{ID: "plan-env-1", Operation: OperationAgentPlan, Params: envelope})
	if deliveryCalls.Load() != 1 || legacyCalls.Load() != 0 {
		t.Fatalf("envelope routing delivery=%d legacy=%d", deliveryCalls.Load(), legacyCalls.Load())
	}
}

func TestForwardAgentMissionRejectsLegacyPlanWrapper(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()
	fake := &fakeGateway{}
	h := New(Config{Gateway: fake, Options: Options{Forwards: []Forward{{
		Operation: OperationAgentMission, TargetURL: srv.URL, Method: "POST", TimeoutMs: 5000,
	}}}})
	h.Handle(device.OperationInvoke{ID: "mission-legacy", Operation: OperationAgentMission, Params: map[string]any{"plan": map[string]any{"plan_id": "p"}}})
	if calls.Load() != 0 {
		t.Fatalf("legacy wrapper must not reach HTTP target for agent.mission, calls=%d", calls.Load())
	}
	if len(fake.results) != 1 || fake.results[0].OK || !strings.Contains(fake.results[0].Error, forwardErrLegacyPlanForbidden) {
		t.Fatalf("legacy wrapper rejection mismatch: %+v", fake.results)
	}
}

func TestForwardEnvelopeTransportMismatchRejected(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		_, _ = w.Write([]byte(`{}`))
	}))
	defer srv.Close()
	fake := &fakeGateway{}
	h := New(Config{Gateway: fake, Options: Options{Forwards: []Forward{{
		Operation: OperationAgentMission, TargetURL: srv.URL, Method: "POST", TimeoutMs: 5000,
	}}}})
	h.Handle(device.OperationInvoke{ID: "mismatch-op", Operation: OperationAgentMission, Params: map[string]any{
		"delivery_version": "nereid.delivery/v1", "operation": "agent.plan",
	}})
	h.Handle(device.OperationInvoke{ID: "mismatch-version", Operation: OperationAgentMission, Params: map[string]any{
		"delivery_version": "nereid.delivery/v2", "operation": "agent.mission",
	}})
	if calls.Load() != 0 {
		t.Fatalf("transport mismatches must be rejected before HTTP, calls=%d", calls.Load())
	}
	if len(fake.results) != 2 {
		t.Fatalf("want 2 failure results, got %+v", fake.results)
	}
	for _, r := range fake.results {
		if r.OK || !strings.Contains(r.Error, forwardErrEnvelopeMismatch) {
			t.Fatalf("want envelope mismatch error, got %+v", r)
		}
	}
}

func TestForwardBearerFromTokenFile(t *testing.T) {
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("file-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	resolved, err := (config.OperationsConfig{Forwards: map[string]config.ForwardConfig{
		OperationAgentPlan: {
			TargetURL:       "http://127.0.0.1:59751/api/v3/agent/delivery",
			LegacyTargetURL: "http://127.0.0.1:59751/api/v3/agent/plan",
			TokenFile:       tokenFile,
		},
	}}).ResolveForwards()
	if err != nil {
		t.Fatal(err)
	}
	var gotAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()
	h := New(Config{Gateway: &fakeGateway{}, Options: Options{Forwards: []Forward{{
		Operation: resolved[0].Operation, TargetURL: srv.URL, LegacyTargetURL: srv.URL + "/legacy",
		Method: resolved[0].Method, Interaction: resolved[0].Interaction, Risk: resolved[0].Risk,
		TimeoutMs: resolved[0].TimeoutMs, Token: resolved[0].Token,
	}}}})
	h.Handle(device.OperationInvoke{ID: "token-file-1", Operation: OperationAgentPlan, Params: map[string]any{
		"delivery_version": "nereid.delivery/v1", "operation": "agent.plan",
	}})
	if gotAuth != "Bearer file-token" {
		t.Fatalf("token file bearer not injected: %q", gotAuth)
	}
}

func TestForwardRequestResponseErrorMapping(t *testing.T) {
	cases := []struct {
		name   string
		status int
		want   string
	}{
		{"rejected400", http.StatusBadRequest, forwardErrTargetRejected},
		{"rejected413", http.StatusRequestEntityTooLarge, forwardErrTargetRejected},
		{"error503", http.StatusServiceUnavailable, forwardErrTargetError},
		{"error500", http.StatusInternalServerError, forwardErrTargetError},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(`{"error":"x"}`))
			}))
			defer srv.Close()
			fake := &fakeGateway{}
			h := New(Config{Gateway: fake, Options: Options{Forwards: []Forward{{
				Operation: "test.status", TargetURL: srv.URL, TimeoutMs: 5000,
			}}}})
			h.Handle(device.OperationInvoke{ID: tc.name, Operation: "test.status", Params: map[string]any{}})
			if len(fake.results) != 1 || fake.results[0].OK || !strings.Contains(fake.results[0].Error, tc.want) {
				t.Fatalf("%s: unexpected result %+v", tc.name, fake.results)
			}
		})
	}
}

func TestForwardRedirectIsNotFollowed(t *testing.T) {
	var redirected atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		redirected.Add(1)
		_, _ = w.Write([]byte(`{}`))
	}))
	defer target.Close()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusFound)
	}))
	defer srv.Close()
	fake := &fakeGateway{}
	h := New(Config{Gateway: fake, Options: Options{Forwards: []Forward{{
		Operation: "test.redirect", TargetURL: srv.URL, TimeoutMs: 5000,
	}}}})
	h.Handle(device.OperationInvoke{ID: "redirect-1", Operation: "test.redirect", Params: map[string]any{}})
	if redirected.Load() != 0 {
		t.Fatal("forward must not follow redirects (SSRF guard bypass)")
	}
	if len(fake.results) != 1 || fake.results[0].OK || !strings.Contains(fake.results[0].Error, forwardErrTargetError) {
		t.Fatalf("redirect must map to target error: %+v", fake.results)
	}
}

func TestForwardInvalidJSONResponse(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`not-json`))
	}))
	defer srv.Close()
	fake := &fakeGateway{}
	h := New(Config{Gateway: fake, Options: Options{Forwards: []Forward{{
		Operation: "test.invalid", TargetURL: srv.URL, TimeoutMs: 5000,
	}}}})
	h.Handle(device.OperationInvoke{ID: "invalid-1", Operation: "test.invalid", Params: map[string]any{}})
	if len(fake.results) != 1 || fake.results[0].OK || !strings.Contains(fake.results[0].Error, forwardErrInvalidResponse) {
		t.Fatalf("invalid JSON must map to invalid response: %+v", fake.results)
	}
}

func TestForwardOversizedResponseRejected(t *testing.T) {
	big := `{"data":"` + strings.Repeat("x", maxForwardResponseBytes) + `"}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(big))
	}))
	defer srv.Close()
	fake := &fakeGateway{}
	h := New(Config{Gateway: fake, Options: Options{Forwards: []Forward{{
		Operation: "test.big", TargetURL: srv.URL, TimeoutMs: 5000,
	}}}})
	h.Handle(device.OperationInvoke{ID: "big-1", Operation: "test.big", Params: map[string]any{}})
	if len(fake.results) != 1 || fake.results[0].OK || !strings.Contains(fake.results[0].Error, forwardErrResponseTooLarge) {
		t.Fatalf("oversized response must map to response too large: %+v", fake.results)
	}
	if len(fake.results[0].Result) != 0 {
		t.Fatalf("oversized response must not be returned: %s", fake.results[0].Result)
	}
}

func TestForwardOversizedRequestRejected(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		_, _ = w.Write([]byte(`{}`))
	}))
	defer srv.Close()
	fake := &fakeGateway{}
	h := New(Config{Gateway: fake, Options: Options{Forwards: []Forward{{
		Operation: "test.bigreq", TargetURL: srv.URL, TimeoutMs: 5000,
	}}}})
	h.Handle(device.OperationInvoke{ID: "bigreq-1", Operation: "test.bigreq", Params: map[string]any{
		"blob": strings.Repeat("y", maxForwardRequestBytes),
	}})
	if calls.Load() != 0 {
		t.Fatalf("oversized request must be rejected before HTTP, calls=%d", calls.Load())
	}
	if len(fake.results) != 1 || fake.results[0].OK || !strings.Contains(fake.results[0].Error, forwardErrRequestTooLarge) {
		t.Fatalf("oversized request result mismatch: %+v", fake.results)
	}
}

func TestForwardUnreachableTarget(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	url := srv.URL
	srv.Close()
	fake := &fakeGateway{}
	h := New(Config{Gateway: fake, Options: Options{Forwards: []Forward{{
		Operation: "test.unreachable", TargetURL: url, TimeoutMs: 5000,
	}}}})
	h.Handle(device.OperationInvoke{ID: "unreachable-1", Operation: "test.unreachable", Params: map[string]any{}})
	if len(fake.results) != 1 || fake.results[0].OK || !strings.Contains(fake.results[0].Error, forwardErrUnreachable) {
		t.Fatalf("unreachable target must map to unreachable: %+v", fake.results)
	}
}

func TestForwardEmptyBodyBecomesObject(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()
	fake := &fakeGateway{}
	h := New(Config{Gateway: fake, Options: Options{Forwards: []Forward{{
		Operation: "test.empty", TargetURL: srv.URL, TimeoutMs: 5000,
	}}}})
	h.Handle(device.OperationInvoke{ID: "empty-1", Operation: "test.empty"})
	if len(fake.results) != 1 || !fake.results[0].OK || string(fake.results[0].Result) != "{}" {
		t.Fatalf("empty 2xx body must become {}: %+v", fake.results)
	}
}

func TestForwardTimeoutFailureFrame(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Sleep past the 100ms forward budget, then return so Close() unblocks.
		time.Sleep(2 * time.Second)
	}))
	defer srv.Close()
	fake := &fakeGateway{}
	h := New(Config{Gateway: fake, Options: Options{Forwards: []Forward{{
		Operation: "test.slow", TargetURL: srv.URL, TimeoutMs: 100,
	}}}})
	h.Handle(device.OperationInvoke{ID: "slow-1", Operation: "test.slow", Params: map[string]any{}})
	if len(fake.results) != 1 || fake.results[0].OK || !strings.Contains(fake.results[0].Error, forwardErrTimeout) {
		t.Fatalf("timeout must produce a timeout failure frame, got %+v", fake.results)
	}
}

func TestForwardOneWayAck(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{}`))
	}))
	defer srv.Close()
	fake := &fakeGateway{}
	h := New(Config{Gateway: fake, Options: Options{Forwards: []Forward{{
		Operation: "test.oneway", TargetURL: srv.URL, Method: "POST", Interaction: "one-way", TimeoutMs: 5000,
	}}}})
	h.Handle(device.OperationInvoke{ID: "2", Operation: "test.oneway", Params: map[string]any{"k": "v"}})
	if len(fake.results) != 1 || !fake.results[0].OK {
		t.Fatalf("one-way forward must ack with OK result, got %+v", fake.results)
	}
}

func TestForwardOneWayFailureDoesNotAckOK(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer srv.Close()
	fake := &fakeGateway{}
	h := New(Config{Gateway: fake, Options: Options{Forwards: []Forward{{
		Operation: "test.oneway.bad", TargetURL: srv.URL, Method: "POST", Interaction: "one-way", TimeoutMs: 5000,
	}}}})
	h.Handle(device.OperationInvoke{ID: "oneway-bad", Operation: "test.oneway.bad", Params: map[string]any{}})
	if len(fake.results) != 1 || fake.results[0].OK || !strings.Contains(fake.results[0].Error, forwardErrTargetRejected) {
		t.Fatalf("one-way non-2xx must produce failure frame, got %+v", fake.results)
	}
}

func TestForwardDuplicateInvokeReturnsCachedResult(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		_, _ = w.Write([]byte(`{"accepted":true}`))
	}))
	defer srv.Close()
	fake := &fakeGateway{}
	h := New(Config{Gateway: fake, Options: Options{Forwards: []Forward{{
		Operation: OperationAgentMission, TargetURL: srv.URL, Method: "POST", Interaction: "request-response", TimeoutMs: 5000,
	}}}})
	inv := device.OperationInvoke{ID: "dup-forward", Operation: OperationAgentMission, Params: map[string]any{
		"delivery_version": "nereid.delivery/v1", "operation": "agent.mission",
	}}
	h.Handle(inv)
	h.Handle(inv)
	if calls.Load() != 1 {
		t.Fatalf("duplicate frame must not repeat HTTP call, calls=%d", calls.Load())
	}
	if len(fake.results) != 2 || !fake.results[0].OK || !fake.results[1].OK {
		t.Fatalf("duplicate frame must return cached OK result twice: %+v", fake.results)
	}
	if string(fake.results[0].Result) != string(fake.results[1].Result) {
		t.Fatalf("cached result mismatch: %q vs %q", fake.results[0].Result, fake.results[1].Result)
	}
}

func TestForwardOneWayDuplicateReturnsCachedAck(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		_, _ = w.Write([]byte(`{}`))
	}))
	defer srv.Close()
	fake := &fakeGateway{}
	h := New(Config{Gateway: fake, Options: Options{Forwards: []Forward{{
		Operation: "test.oneway.dup", TargetURL: srv.URL, Method: "POST", Interaction: "one-way", TimeoutMs: 5000,
	}}}})
	inv := device.OperationInvoke{ID: "oneway-dup", Operation: "test.oneway.dup", Params: map[string]any{"k": "v"}}
	h.Handle(inv)
	h.Handle(inv)
	if calls.Load() != 1 {
		t.Fatalf("duplicate one-way must not repeat HTTP call, calls=%d", calls.Load())
	}
	if len(fake.results) != 2 || !fake.results[0].OK || !fake.results[1].OK {
		t.Fatalf("duplicate one-way must replay cached ack: %+v", fake.results)
	}
}
