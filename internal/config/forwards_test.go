// Copyright (C) 2026 NereidAI
// SPDX-License-Identifier: Apache-2.0

package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestResolveForwardsDefaultsAndTokenFile(t *testing.T) {
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("  sek\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	out, err := (OperationsConfig{Forwards: map[string]ForwardConfig{
		"agent.plan": {
			TargetURL:       "http://nereid-agent:59751/api/v3/agent/delivery",
			LegacyTargetURL: "http://nereid-agent:59751/api/v3/agent/plan",
			TokenFile:       tokenFile,
		},
	}}).ResolveForwards()
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != 1 || out[0].Operation != "agent.plan" ||
		out[0].TargetURL != "http://nereid-agent:59751/api/v3/agent/delivery" ||
		out[0].LegacyTargetURL != "http://nereid-agent:59751/api/v3/agent/plan" ||
		out[0].Method != "POST" || out[0].Interaction != "request-response" ||
		out[0].TimeoutMs != 15000 || out[0].Token != "sek" {
		t.Fatalf("unexpected resolved forward: %+v", out)
	}
}

func TestResolveForwardsAgentProfile(t *testing.T) {
	out, err := (OperationsConfig{Forwards: map[string]ForwardConfig{
		"agent.plan": {
			TargetURL:       "http://nereid-agent:59751/api/v3/agent/delivery",
			LegacyTargetURL: "http://127.0.0.1:59751/api/v3/agent/plan",
			Method:          "POST",
			Interaction:     "request-response",
			Risk:            "write",
			TimeoutMs:       30000,
		},
		"agent.mission": {
			TargetURL:   "http://nereid-agent:59751/api/v3/agent/delivery",
			Method:      "POST",
			Interaction: "request-response",
			Risk:        "write",
			TimeoutMs:   10000,
		},
		"agent.ping": {
			TargetURL:   "http://nereid-agent:59751/api/v3/agent/ping",
			Method:      "GET",
			Interaction: "request-response",
			Risk:        "read",
			TimeoutMs:   3000,
		},
	}}).ResolveForwards()
	if err != nil {
		t.Fatalf("agent profile must resolve: %v", err)
	}
	if len(out) != 3 {
		t.Fatalf("want 3 forwards, got %d", len(out))
	}
	byOp := make(map[string]ResolvedForward, len(out))
	for _, f := range out {
		byOp[f.Operation] = f
	}
	if f := byOp["agent.plan"]; f.TimeoutMs != 30000 || f.LegacyTargetURL == "" || f.Risk != "write" {
		t.Fatalf("agent.plan mismatch: %+v", f)
	}
	if f := byOp["agent.mission"]; f.TimeoutMs != 10000 || f.Method != "POST" || f.TargetURL == "" {
		t.Fatalf("agent.mission mismatch: %+v", f)
	}
	if f := byOp["agent.ping"]; f.TimeoutMs != 3000 || f.Method != "GET" || f.Risk != "read" {
		t.Fatalf("agent.ping mismatch: %+v", f)
	}
}

func TestResolveForwardsLiteralTokenAndTokenFilePrecedence(t *testing.T) {
	out, err := (OperationsConfig{Forwards: map[string]ForwardConfig{
		"x": {TargetURL: "http://localhost:8080/hook", Token: "literal-token"},
	}}).ResolveForwards()
	if err != nil {
		t.Fatal(err)
	}
	if out[0].Token != "literal-token" {
		t.Fatalf("literal token = %q", out[0].Token)
	}

	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("file-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	out, err = (OperationsConfig{Forwards: map[string]ForwardConfig{
		"x": {TargetURL: "http://localhost:8080/hook", Token: "literal-token", TokenFile: tokenFile},
	}}).ResolveForwards()
	if err != nil {
		t.Fatal(err)
	}
	if out[0].Token != "file-token" {
		t.Fatalf("token file must take precedence over literal token: %q", out[0].Token)
	}
}

func TestResolveForwardsMissingTokenFileFails(t *testing.T) {
	if _, err := (OperationsConfig{Forwards: map[string]ForwardConfig{
		"agent.plan": {TargetURL: "http://127.0.0.1:59751/api/v3/agent/delivery", TokenFile: "/no/such/token"},
	}}).ResolveForwards(); err == nil {
		t.Fatal("missing token file must fail startup resolution")
	}
}

func TestResolveForwardsEmptyIsNoForward(t *testing.T) {
	out, err := (OperationsConfig{}).ResolveForwards()
	if err != nil || len(out) != 0 {
		t.Fatalf("empty forwards must resolve cleanly: %+v %v", out, err)
	}
}

func TestResolveForwardsRejectsNonLocal(t *testing.T) {
	for _, target := range []string{
		"https://example.com/hook",
		"http://8.8.8.8:8080/hook",
		"ftp://localhost/hook",
		"http://user@localhost:8080/hook",
		"http://example.com:59751/api/v3/agent/delivery",
	} {
		if _, err := (OperationsConfig{Forwards: map[string]ForwardConfig{
			"x": {TargetURL: target},
		}}).ResolveForwards(); err == nil {
			t.Fatalf("target %q must be rejected", target)
		}
	}
}

func TestResolveForwardsAcceptsLocal(t *testing.T) {
	for _, target := range []string{
		"http://localhost:8080/hook",
		"http://app.localhost:8080/hook",
		"http://nereid-agent:59751/api/v3/agent/delivery",
		"http://agent.edgex-network:59751/hook",
		"http://127.0.0.1:59751/api/v3/agent/plan",
		"http://10.0.0.5:8080/hook",
		"http://[::1]:8080/hook",
	} {
		if _, err := (OperationsConfig{Forwards: map[string]ForwardConfig{
			"x": {TargetURL: target},
		}}).ResolveForwards(); err != nil {
			t.Fatalf("target %q must be accepted: %v", target, err)
		}
	}
}

func TestResolveForwardsLegacyTargetOnlyForAgentPlan(t *testing.T) {
	if _, err := (OperationsConfig{Forwards: map[string]ForwardConfig{
		"agent.mission": {
			TargetURL:       "http://127.0.0.1:59751/api/v3/agent/delivery",
			LegacyTargetURL: "http://127.0.0.1:59751/api/v3/agent/plan",
		},
	}}).ResolveForwards(); err == nil {
		t.Fatal("legacy_target_url on agent.mission must be rejected")
	}
	if _, err := (OperationsConfig{Forwards: map[string]ForwardConfig{
		"agent.plan": {
			TargetURL:       "http://127.0.0.1:59751/api/v3/agent/delivery",
			LegacyTargetURL: "https://example.com/api/v3/agent/plan",
		},
	}}).ResolveForwards(); err == nil {
		t.Fatal("non-local legacy target must be rejected by the SSRF guard")
	}
}

func TestResolveForwardsRejectsInvalidFields(t *testing.T) {
	cases := []ForwardConfig{
		{TargetURL: "http://localhost:8080/hook", Method: "TRACE"},
		{TargetURL: "http://localhost:8080/hook", Interaction: "stream"},
		{TargetURL: "http://localhost:8080/hook", Risk: "nuclear"},
		{TargetURL: "http://localhost:8080/hook", TimeoutMs: 99},
		{TargetURL: "http://localhost:8080/hook", TimeoutMs: 60001},
	}
	for _, cfg := range cases {
		if _, err := (OperationsConfig{Forwards: map[string]ForwardConfig{"x": cfg}}).ResolveForwards(); err == nil {
			t.Fatalf("invalid forward config must be rejected: %+v", cfg)
		}
	}
}

func TestShippedConfigurationUsesVerifiedAgentPortAndNoTokenValue(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "res", "configuration.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	config := string(raw)
	for _, want := range []string{"agent.plan:", "agent.mission:", "agent.ping:", ":59751"} {
		if !strings.Contains(config, want) {
			t.Fatalf("res/configuration.yaml missing %q", want)
		}
	}
	if strings.Contains(config, "59999") {
		t.Fatal("res/configuration.yaml still carries placeholder port 59999")
	}
	if strings.Contains(config, "Token:") {
		t.Fatal("res/configuration.yaml must not carry a literal forward token value")
	}
}
