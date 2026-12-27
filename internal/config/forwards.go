// Copyright (C) 2026 NereidAI
// SPDX-License-Identifier: Apache-2.0

package config

import (
	"fmt"
	"net"
	"net/url"
	"os"
	"sort"
	"strings"
)

// ResolvedForward is a ForwardConfig with defaults applied and its token
// read from TokenFile when present. Token is secret material: never log it.
type ResolvedForward struct {
	Operation       string
	TargetURL       string
	LegacyTargetURL string
	Method          string
	Interaction     string
	Risk            string
	TimeoutMs       int
	Token           string
}

// ResolveForwards resolves every entry in the Forwards map, in sorted
// operation-name order for determinism. Any invalid entry is a startup
// error: forwards are advertised in hello, so a bad target must fail
// before the first hello rather than silently accepting invokes it cannot
// deliver. The map key is the operation name, so duplicates are impossible
// by construction and each scalar field stays env-overridable as
// NEREIDEDGE_OPERATIONS_FORWARDS_<OPERATION>_<FIELD>.
func (c OperationsConfig) ResolveForwards() ([]ResolvedForward, error) {
	keys := make([]string, 0, len(c.Forwards))
	for k := range c.Forwards {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]ResolvedForward, 0, len(keys))
	for _, k := range keys {
		resolved, err := resolveOne("operations.forwards."+k, k, c.Forwards[k])
		if err != nil {
			return nil, err
		}
		out = append(out, resolved)
	}
	return out, nil
}

func resolveOne(name, operation string, f ForwardConfig) (ResolvedForward, error) {
	if operation == "" {
		return ResolvedForward{}, fmt.Errorf("%s: operation is required", name)
	}
	if f.TargetURL == "" {
		return ResolvedForward{}, fmt.Errorf("%s %q: target URL is required", name, operation)
	}
	if err := validateLocalTarget(f.TargetURL); err != nil {
		return ResolvedForward{}, fmt.Errorf("%s %q: %w", name, operation, err)
	}
	legacyTarget := strings.TrimSpace(f.LegacyTargetURL)
	if legacyTarget != "" {
		// The legacy {"plan": {...}} wrapper is an explicit compatibility
		// path owned by agent.plan only; accepting it on other operations
		// (especially agent.mission) would silently reintroduce the old
		// nested wrapper into the versioned delivery contract.
		if operation != "agent.plan" {
			return ResolvedForward{}, fmt.Errorf("%s %q: legacy_target_url is only supported for operation %q", name, operation, "agent.plan")
		}
		if err := validateLocalTarget(legacyTarget); err != nil {
			return ResolvedForward{}, fmt.Errorf("%s %q legacy target: %w", name, operation, err)
		}
	}
	token := f.Token
	if f.TokenFile != "" {
		raw, err := os.ReadFile(f.TokenFile)
		if err != nil {
			return ResolvedForward{}, fmt.Errorf("%s %q: read token file: %w", name, operation, err)
		}
		token = strings.TrimSpace(string(raw))
	}
	method := strings.ToUpper(strings.TrimSpace(f.Method))
	if method == "" {
		method = "POST"
	}
	switch method {
	case "GET", "POST", "PUT", "PATCH", "DELETE":
	default:
		return ResolvedForward{}, fmt.Errorf("%s %q: unsupported method %q", name, operation, f.Method)
	}
	interaction := strings.TrimSpace(f.Interaction)
	if interaction == "" {
		interaction = "request-response"
	}
	switch interaction {
	case "one-way", "request-response":
	default:
		return ResolvedForward{}, fmt.Errorf("%s %q: unsupported interaction %q", name, operation, f.Interaction)
	}
	risk := strings.TrimSpace(f.Risk)
	switch risk {
	case "", "read", "write", "normal", "dangerous":
	default:
		return ResolvedForward{}, fmt.Errorf("%s %q: unsupported risk %q", name, operation, f.Risk)
	}
	timeout := f.TimeoutMs
	if timeout == 0 {
		timeout = 15000
	}
	if timeout < 100 || timeout > 60000 {
		return ResolvedForward{}, fmt.Errorf("%s %q: timeout_ms %d outside 100..60000", name, operation, f.TimeoutMs)
	}
	return ResolvedForward{
		Operation:       operation,
		TargetURL:       f.TargetURL,
		LegacyTargetURL: legacyTarget,
		Method:          method,
		Interaction:     interaction,
		Risk:            risk,
		TimeoutMs:       timeout,
		Token:           token,
	}, nil
}

// validateLocalTarget rejects non-HTTP(S) URLs and any target outside
// localhost / the local edgex-network: loopback and private IPs, localhost
// and *.localhost, and single-label service names (docker-network DNS).
// Multi-label public hostnames are rejected; this is a syntactic SSRF
// guard, not DNS resolution.
func validateLocalTarget(raw string) error {
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("invalid target URL %q: %w", raw, err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return fmt.Errorf("target %q must use http or https", raw)
	}
	if u.User != nil {
		return fmt.Errorf("target %q must not embed credentials", raw)
	}
	host := u.Hostname()
	if host == "" {
		return fmt.Errorf("target %q has no host", raw)
	}
	if ip := net.ParseIP(host); ip != nil {
		if ip.IsLoopback() || ip.IsPrivate() || ip.IsUnspecified() {
			return nil
		}
		return fmt.Errorf("target host %q is a non-local IP", host)
	}
	lower := strings.ToLower(host)
	if lower == "localhost" || strings.HasSuffix(lower, ".localhost") {
		return nil
	}
	if strings.HasSuffix(lower, ".edgex-network") {
		return nil
	}
	// Single-label names only: docker service names on the local network
	// (e.g. "nereid-agent"). Anything dotted is a public hostname.
	if !strings.Contains(lower, ".") {
		return nil
	}
	return fmt.Errorf("target host %q is not localhost or a local-network address", host)
}
