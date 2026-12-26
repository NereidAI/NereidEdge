// Copyright (C) 2026 NereidAI
// SPDX-License-Identifier: Apache-2.0

package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestResolveForwardsDefaultsAndTokenFile(t *testing.T) {
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("  sek\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	out, err := (OperationsConfig{Forwards: map[string]ForwardConfig{
		"agent.plan": {TargetURL: "http://127.0.0.1:59999/api/v3/agent/plan", TokenFile: tokenFile},
	}}).ResolveForwards()
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != 1 || out[0].Operation != "agent.plan" || out[0].Method != "POST" || out[0].Interaction != "request-response" || out[0].TimeoutMs != 15000 || out[0].Token != "sek" {
		t.Fatalf("unexpected resolved forward: %+v", out)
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
		"http://nereid-agent:59999/hook",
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
