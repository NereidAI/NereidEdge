// Copyright (C) 2026 NereidAI
// SPDX-License-Identifier: Apache-2.0

package gatewayoperation

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	device "github.com/nereidai/nereidlink/sdk/device/go"
)

// Forward is one resolved config-driven gateway-operation forward. It is
// generic: the handler forwards invoke params verbatim to TargetURL and
// never parses the payload, so no operation-specific (Agent/Plan) business
// logic lives here.
type Forward struct {
	Operation   string
	TargetURL   string
	Method      string
	Interaction string
	Risk        string
	TimeoutMs   int
	Token       string
}

// ValidateForwards rejects duplicate operation names and collisions with
// the native operation catalog. Called at startup so a misconfigured
// forward fails before hello instead of shadowing a native operation.
func ValidateForwards(forwards []Forward) error {
	seen := make(map[string]bool, len(forwards))
	for _, f := range forwards {
		if f.Operation == "" {
			return fmt.Errorf("forward: operation is required")
		}
		if seen[f.Operation] {
			return fmt.Errorf("forward: duplicate operation %q", f.Operation)
		}
		seen[f.Operation] = true
	}
	native := make(map[string]bool)
	for _, a := range Adverts(Options{}) {
		native[a.Operation] = true
	}
	for _, f := range forwards {
		if native[f.Operation] {
			return fmt.Errorf("forward: operation %q collides with a native operation", f.Operation)
		}
	}
	return nil
}

// forwardAdvert builds the hello advert for one forward, or reports it
// invalid. Risk "write" advertises as normal (the SDK has no "write"
// level); "read" stays read-only.
func forwardAdvert(f Forward) (device.OperationAdvert, bool) {
	if f.Operation == "" || f.TargetURL == "" {
		return device.OperationAdvert{}, false
	}
	timeout := f.TimeoutMs
	if timeout <= 0 {
		timeout = 15000
	}
	if timeout < 100 || timeout > 60000 {
		return device.OperationAdvert{}, false
	}
	interaction := f.Interaction
	if interaction == "" {
		interaction = device.OperationInteractionRequestResponse
	}
	if interaction != device.OperationInteractionOneWay && interaction != device.OperationInteractionRequestResponse {
		return device.OperationAdvert{}, false
	}
	risk := f.Risk
	switch risk {
	case "write":
		risk = device.OperationRiskNormal
	case "read":
		risk = device.OperationRiskRead
	case "dangerous":
		risk = device.OperationRiskDangerous
	case "":
		risk = device.OperationRiskNormal
	default:
		return device.OperationAdvert{}, false
	}
	return device.OperationAdvert{
		Operation:   f.Operation,
		TypeVersion: "1",
		DisplayName: map[string]string{"en": "Forwarded operation", "zh": "转发操作"},
		Description: map[string]string{
			"en": "Config-driven forward to a local HTTP target; params are forwarded verbatim.",
			"zh": "配置驱动的本地 HTTP 转发；参数原样转发。",
		},
		Interaction: interaction,
		TimeoutMs:   timeout,
		Risk:        risk,
		ParamSchema: json.RawMessage(`{
			` + schemaPreamble + `
			"type": "object"
		}`),
		ResultSchema: json.RawMessage(`{
			` + schemaPreamble + `
			"type": "object"
		}`),
	}, true
}

// runForward forwards invoke params verbatim to the local target. A 2xx
// response is success; the body is returned as the result for
// request-response operations. One-way operations ack on acceptance only:
// the handler treats a returned result as "accepted" and does not wait for
// downstream execution. The caller bounds ctx with opTimeout, so a slow
// target yields a failure frame instead of blocking the dispatch.
func runForward(ctx context.Context, f Forward, params map[string]any) (json.RawMessage, error) {
	body, err := json.Marshal(params)
	if err != nil {
		return nil, fmt.Errorf("encode params: %w", err)
	}
	if body == nil {
		body = []byte("{}")
	}
	method := strings.ToUpper(f.Method)
	if method == "" {
		method = http.MethodPost
	}
	if method == http.MethodGet {
		body = nil
	}
	req, err := http.NewRequestWithContext(ctx, method, f.TargetURL, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	if method != http.MethodGet {
		req.Header.Set("Content-Type", "application/json")
	}
	if f.Token != "" {
		req.Header.Set("Authorization", "Bearer "+f.Token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	respBody, err := io.ReadAll(io.LimitReader(resp.Body, maxResultBytes+1))
	closeErr := resp.Body.Close()
	if err == nil {
		err = closeErr
	}
	if err != nil {
		return nil, fmt.Errorf("read response: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return nil, fmt.Errorf("target returned status %d", resp.StatusCode)
	}
	if len(respBody) == 0 {
		return json.RawMessage(`{}`), nil
	}
	if !json.Valid(respBody) {
		return nil, fmt.Errorf("target returned non-JSON response")
	}
	return json.RawMessage(respBody), nil
}
