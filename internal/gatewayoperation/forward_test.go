// Copyright (C) 2026 NereidAI
// SPDX-License-Identifier: Apache-2.0

package gatewayoperation

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	device "github.com/nereidai/nereidlink/sdk/device/go"
)

func TestForwardAdvertisedOnlyWhenConfigured(t *testing.T) {
	if _, ok := New(Config{}).catalog["agent.plan"]; ok {
		t.Fatal("agent.plan must not be advertised without configuration")
	}
	h := New(Config{Options: Options{Forwards: []Forward{{
		Operation: "agent.plan", TargetURL: "http://127.0.0.1:59999/plan", Interaction: "one-way", Risk: "write", TimeoutMs: 5000,
	}}}})
	advert, ok := h.catalog["agent.plan"]
	if !ok {
		t.Fatal("agent.plan must be advertised when configured")
	}
	if advert.Interaction != device.OperationInteractionOneWay || advert.Risk != device.OperationRiskNormal {
		t.Fatalf("unexpected advert: %+v", advert)
	}
}

func TestValidateForwardsRejectsCollisions(t *testing.T) {
	if err := ValidateForwards([]Forward{{Operation: "diag.ping"}}); err == nil {
		t.Fatal("collision with native operation must be rejected")
	}
	if err := ValidateForwards([]Forward{{Operation: "custom.op"}}); err != nil {
		t.Fatalf("custom operation must be accepted: %v", err)
	}
}

func TestForwardRequestResponse(t *testing.T) {
	var mu sync.Mutex
	var gotBody, gotAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		gotBody, gotAuth = string(b), r.Header.Get("Authorization")
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"accepted":true}`))
	}))
	defer srv.Close()
	fake := &fakeGateway{}
	h := New(Config{Gateway: fake, Options: Options{Forwards: []Forward{{
		Operation: "test.forward", TargetURL: srv.URL + "/hook", Method: "POST", Interaction: "request-response", TimeoutMs: 5000, Token: "sekret",
	}}}})
	h.Handle(device.OperationInvoke{ID: "1", Operation: "test.forward", Params: map[string]any{"plan": "x", "n": float64(1)}})
	if len(fake.results) != 1 || !fake.results[0].OK {
		t.Fatalf("want one OK result, got %+v", fake.results)
	}
	var res map[string]any
	if err := json.Unmarshal(fake.results[0].Result, &res); err != nil || res["accepted"] != true {
		t.Fatalf("result mismatch: %s", fake.results[0].Result)
	}
	if !strings.Contains(gotBody, `"plan":"x"`) || gotAuth != "Bearer sekret" {
		t.Fatalf("forward mismatch body=%q auth=%q", gotBody, gotAuth)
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
	h.Handle(device.OperationInvoke{ID: "3", Operation: "test.slow", Params: map[string]any{}})
	if len(fake.results) != 1 || fake.results[0].OK || fake.results[0].Error == "" {
		t.Fatalf("timeout must produce a failure frame, got %+v", fake.results)
	}
}

func TestForwardFailureStatus(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer srv.Close()
	fake := &fakeGateway{}
	h := New(Config{Gateway: fake, Options: Options{Forwards: []Forward{{
		Operation: "test.bad", TargetURL: srv.URL, TimeoutMs: 5000,
	}}}})
	h.Handle(device.OperationInvoke{ID: "4", Operation: "test.bad", Params: map[string]any{}})
	if len(fake.results) != 1 || fake.results[0].OK {
		t.Fatalf("non-2xx must produce a failure frame, got %+v", fake.results)
	}
}
