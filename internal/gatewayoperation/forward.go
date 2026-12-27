// Copyright (C) 2026 NereidAI
// SPDX-License-Identifier: Apache-2.0

package gatewayoperation

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"

	"github.com/edgexfoundry/go-mod-core-contracts/v4/clients/logger"

	device "github.com/nereidai/nereidlink/sdk/device/go"
)

const (
	// deliveryEnvelopeVersion is the only transport-level delivery envelope
	// version Edge validates. Business schema validation stays with the
	// receiving Agent.
	deliveryEnvelopeVersion = "nereid.delivery/v1"

	// maxForwardRequestBytes bounds one forwarded params document. The Link
	// operation protocol caps params at 64 KiB; Edge rejects an oversized
	// local request before dialing the target.
	maxForwardRequestBytes = 64 * 1024

	// maxForwardResponseBytes mirrors the 64 KiB operation result cap so a
	// target response can never grow Edge memory or be truncated silently.
	maxForwardResponseBytes = maxResultBytes

	defaultForwardTimeoutMs = 15000

	forwardErrInvalidRequest      = "forward_invalid_request"
	forwardErrRequestTooLarge     = "forward_request_too_large"
	forwardErrEnvelopeMismatch    = "forward_envelope_mismatch"
	forwardErrLegacyPlanForbidden = "forward_legacy_plan_forbidden"
	forwardErrTimeout             = "forward_timeout"
	forwardErrUnreachable         = "forward_unreachable"
	forwardErrTargetRejected      = "forward_target_rejected"
	forwardErrTargetError         = "forward_target_error"
	forwardErrInvalidResponse     = "forward_invalid_response"
	forwardErrResponseTooLarge    = "forward_response_too_large"
	forwardErrReadFailed          = "forward_read_failed"
)

// forwardError carries a stable transport-safe error code so Link and
// operators can distinguish Agent 4xx rejection, 5xx failure, timeout, and
// unreachability without parsing target-specific prose.
type forwardError struct {
	code   string
	status int
	detail string
}

func (e *forwardError) Error() string {
	if e.status != 0 && e.detail != "" {
		return fmt.Sprintf("%s (status=%d): %s", e.code, e.status, e.detail)
	}
	if e.status != 0 {
		return fmt.Sprintf("%s (status=%d)", e.code, e.status)
	}
	if e.detail != "" {
		return e.code + ": " + e.detail
	}
	return e.code
}

func newForwardError(code, detail string) error {
	return &forwardError{code: code, detail: detail}
}

func newForwardStatusError(code string, status int, detail string) error {
	return &forwardError{code: code, status: status, detail: detail}
}

// newForwardHTTPClient builds the local-only HTTP client. Proxies are
// disabled because every target is a validated loopback/private/edgex-network
// address; redirects are never followed so a local target cannot bounce Edge
// to an arbitrary public host. A 3xx becomes a non-2xx target error instead.
func newForwardHTTPClient() *http.Client {
	var transport *http.Transport
	if base, ok := http.DefaultTransport.(*http.Transport); ok {
		transport = base.Clone()
	} else {
		transport = &http.Transport{}
	}
	transport.Proxy = nil
	return &http.Client{
		Transport: transport,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

var forwardHTTPClient = newForwardHTTPClient()

// Forward is one resolved config-driven gateway-operation forward. It is
// generic: params are forwarded verbatim as the HTTP JSON body to TargetURL
// without an extra wrapper. Only the transport envelope operation/version
// match and the explicit legacy-plan compatibility path are inspected.
type Forward struct {
	Operation       string
	TargetURL       string
	LegacyTargetURL string
	Method          string
	Interaction     string
	Risk            string
	TimeoutMs       int
	Token           string
}

// ValidateForwards rejects duplicate operation names and collisions with
// every native operation, including conditional ones (service.restart,
// inference.diag, camera.profiles). Called at startup so a misconfigured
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
	reservedOps := Options{
		Services: map[string]string{"reserved": "reserved.service"},
		InferenceDiag: func(context.Context, map[string]any) (json.RawMessage, error) {
			return nil, nil
		},
		CameraProfiles: func(context.Context, map[string]any) (json.RawMessage, error) {
			return nil, nil
		},
	}
	for _, a := range Adverts(reservedOps) {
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
		timeout = defaultForwardTimeoutMs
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
	risk := strings.TrimSpace(f.Risk)
	switch risk {
	case "write", "normal", "":
		risk = device.OperationRiskNormal
	case "read":
		risk = device.OperationRiskRead
	case "dangerous":
		risk = device.OperationRiskDangerous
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
func runForward(ctx context.Context, f Forward, params map[string]any, lc logger.LoggingClient) (json.RawMessage, error) {
	if params == nil {
		params = map[string]any{}
	}
	if err := validateForwardTransport(f.Operation, params); err != nil {
		return nil, err
	}
	target := f.TargetURL
	if f.Operation == OperationAgentPlan && isLegacyPlanWrapper(params) {
		if f.LegacyTargetURL != "" {
			target = f.LegacyTargetURL
		}
		if lc != nil {
			lc.Infof("gateway operation %s forwarded legacy_plan_wrapper=true", f.Operation)
		}
	}
	body, err := json.Marshal(params)
	if err != nil {
		return nil, newForwardError(forwardErrInvalidRequest, "encode params: "+err.Error())
	}
	if body == nil {
		body = []byte("{}")
	}
	if len(body) > maxForwardRequestBytes {
		return nil, newForwardError(forwardErrRequestTooLarge,
			fmt.Sprintf("request body %d bytes exceeds %d-byte limit", len(body), maxForwardRequestBytes))
	}
	method := strings.ToUpper(strings.TrimSpace(f.Method))
	if method == "" {
		method = http.MethodPost
	}
	if method == http.MethodGet {
		body = nil
	}
	req, err := http.NewRequestWithContext(ctx, method, target, bytes.NewReader(body))
	if err != nil {
		return nil, newForwardError(forwardErrInvalidRequest, err.Error())
	}
	if method != http.MethodGet {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Accept", "application/json")
	if f.Token != "" {
		req.Header.Set("Authorization", "Bearer "+f.Token)
	}
	resp, err := forwardHTTPClient.Do(req)
	if err != nil {
		return nil, classifyForwardTransportError(err)
	}
	respBody, readErr := io.ReadAll(io.LimitReader(resp.Body, maxForwardResponseBytes+1))
	closeErr := resp.Body.Close()
	if readErr != nil {
		return nil, classifyForwardReadError(readErr)
	}
	if closeErr != nil {
		return nil, newForwardError(forwardErrReadFailed, "close response: "+closeErr.Error())
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		if resp.StatusCode >= 400 && resp.StatusCode <= 499 {
			return nil, newForwardStatusError(forwardErrTargetRejected, resp.StatusCode, "target rejected request")
		}
		return nil, newForwardStatusError(forwardErrTargetError, resp.StatusCode, "target returned failure status")
	}
	if len(respBody) > maxForwardResponseBytes {
		return nil, newForwardError(forwardErrResponseTooLarge,
			fmt.Sprintf("response body exceeds %d-byte limit", maxForwardResponseBytes))
	}
	if len(respBody) == 0 {
		return json.RawMessage(`{}`), nil
	}
	if !json.Valid(respBody) {
		return nil, newForwardError(forwardErrInvalidResponse, "target returned non-JSON response")
	}
	return json.RawMessage(respBody), nil
}

// validateForwardTransport checks only transport-level concerns; Agent owns
// the business schema of the delivery envelope and payload.
func validateForwardTransport(operation string, params map[string]any) error {
	if operation == OperationAgentMission && hasLegacyPlanBody(params) {
		return newForwardError(forwardErrLegacyPlanForbidden,
			"agent.mission must carry the delivery envelope, not a legacy plan wrapper")
	}
	if !strings.HasPrefix(operation, "agent.") {
		return nil
	}
	if v, ok := params["delivery_version"]; ok {
		version, ok := v.(string)
		if !ok || version != deliveryEnvelopeVersion {
			return newForwardError(forwardErrEnvelopeMismatch,
				fmt.Sprintf("unsupported delivery_version; expected %q", deliveryEnvelopeVersion))
		}
	}
	if v, ok := params["operation"]; ok {
		op, ok := v.(string)
		if !ok || op != operation {
			return newForwardError(forwardErrEnvelopeMismatch,
				fmt.Sprintf("delivery envelope operation does not match %q", operation))
		}
	}
	return nil
}

// isLegacyPlanWrapper reports the exact legacy agent.plan body shape
// {"plan": {...}} without the versioned delivery envelope. It is accepted
// only as an explicit compatibility route on agent.plan.
func isLegacyPlanWrapper(params map[string]any) bool {
	if len(params) != 1 {
		return false
	}
	plan, ok := params["plan"]
	if !ok {
		return false
	}
	_, ok = plan.(map[string]any)
	return ok
}

// hasLegacyPlanBody reports a top-level plan wrapper when no versioned
// delivery envelope is present. agent.mission rejects this shape outright.
func hasLegacyPlanBody(params map[string]any) bool {
	if _, ok := params["delivery_version"]; ok {
		return false
	}
	_, ok := params["plan"]
	return ok
}

// classifyForwardTransportError maps dial/TLS/timeout errors to stable
// transport codes without retrying non-idempotent POSTs.
func classifyForwardTransportError(err error) error {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return newForwardError(forwardErrTimeout, "target request timed out")
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return newForwardError(forwardErrTimeout, "target request timed out")
	}
	return newForwardError(forwardErrUnreachable, err.Error())
}

func classifyForwardReadError(err error) error {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return newForwardError(forwardErrTimeout, "target response timed out")
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return newForwardError(forwardErrTimeout, "target response timed out")
	}
	return newForwardError(forwardErrReadFailed, "read response: "+err.Error())
}
