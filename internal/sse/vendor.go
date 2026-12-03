// SPDX-FileCopyrightText: SAP SE or an SAP affiliate company and IronCore contributors
// SPDX-License-Identifier: Apache-2.0

// Package sse implements SSE connection management for Redfish BMC telemetry.
package sse

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	bmctls "github.com/SAP-cloud-infrastructure/metal-telemetry-operator/internal/tls"
)

// Mode describes how SSE telemetry is available on a BMC.
type Mode string

const (
	ModeSSE          Mode = "SSE"
	ModeMetricReport Mode = "MetricReport"
	ModeUnsupported  Mode = "Unsupported"
)

// FilterSyntax describes the SSE filter URL encoding required by this BMC vendor.
type FilterSyntax string

const (
	FilterSyntaxQuoted   FilterSyntax = "Quoted"
	FilterSyntaxUnquoted FilterSyntax = "Unquoted"
)

// VendorConfig holds the result of an EventService probe.
type VendorConfig struct {
	Mode           Mode
	SSEURI         string
	FilterSyntax   FilterSyntax
	ServiceEnabled bool
}

// SSEURL returns the full SSE URL with the MetricReport filter applied.
func (vc VendorConfig) SSEURL() string {
	if vc.Mode != ModeSSE {
		return ""
	}
	switch vc.FilterSyntax {
	case FilterSyntaxQuoted:
		return vc.SSEURI + "?$filter=EventFormatType%20eq%20%27MetricReport%27"
	default:
		return vc.SSEURI + "?$filter=EventFormatType%20eq%20MetricReport"
	}
}

// AlertSSEURL returns the full SSE URL with the Event (alerts) filter applied.
func (vc VendorConfig) AlertSSEURL() string {
	if vc.Mode != ModeSSE {
		return ""
	}
	switch vc.FilterSyntax {
	case FilterSyntaxQuoted:
		return vc.SSEURI + "?$filter=EventFormatType%20eq%20%27Event%27"
	default:
		return vc.SSEURI + "?$filter=EventFormatType%20eq%20Event"
	}
}

// buildHTTPClient returns an HTTP client whose transport uses the given TLSProvider
// to dial TLS connections. The serverName is used for SNI; pass the BMC host name.
// When provider is nil, the default transport (platform root CAs) is used.
func buildHTTPClient(provider bmctls.TLSProvider, serverName string) *http.Client {
	if provider == nil {
		return &http.Client{}
	}
	return &http.Client{
		Transport: &http.Transport{
			DialTLSContext: provider.DialTLSFunc(serverName),
		},
	}
}

// eventServiceResponse is the subset of the Redfish EventService we need.
type eventServiceResponse struct {
	ODataType                    string `json:"@odata.type"`
	ServerSentEventURI           string `json:"ServerSentEventUri"`
	ServiceEnabled               bool   `json:"ServiceEnabled"`
	SSEFilterPropertiesSupported *struct {
		EventFormatType bool `json:"EventFormatType"`
	} `json:"SSEFilterPropertiesSupported"`
}

// ProbeEventService fetches /redfish/v1/EventService from the given BMC host
// and returns the vendor configuration for SSE collection.
func ProbeEventService(ctx context.Context, host, username, password string, provider bmctls.TLSProvider) (VendorConfig, error) {
	client := buildHTTPClient(provider, host)
	url := fmt.Sprintf("https://%s/redfish/v1/EventService", host)

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return VendorConfig{}, fmt.Errorf("build request: %w", err)
	}
	req.SetBasicAuth(username, password)
	req.Header.Set("Accept", "application/json")

	resp, err := client.Do(req)
	if err != nil {
		return VendorConfig{}, fmt.Errorf("GET EventService: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return VendorConfig{}, fmt.Errorf("EventService returned HTTP %d", resp.StatusCode)
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<16))
	if err != nil {
		return VendorConfig{}, fmt.Errorf("read body: %w", err)
	}

	var es eventServiceResponse
	if err := json.Unmarshal(body, &es); err != nil {
		return VendorConfig{}, fmt.Errorf("parse EventService: %w", err)
	}

	return detectVendor(es), nil
}

func detectVendor(es eventServiceResponse) VendorConfig {
	// Case 1: no SSE URI — check if EventService is enabled for push (MetricReport) mode.
	if es.ServerSentEventURI == "" {
		if es.ServiceEnabled {
			return VendorConfig{Mode: ModeMetricReport, ServiceEnabled: true}
		}
		return VendorConfig{Mode: ModeUnsupported}
	}

	// Case 2: @odata.type contains v1_11_0 → Dell iDRAC10 (quoted filter)
	if strings.Contains(es.ODataType, "v1_11_0") {
		return VendorConfig{
			Mode:         ModeSSE,
			SSEURI:       es.ServerSentEventURI,
			FilterSyntax: FilterSyntaxQuoted,
		}
	}

	// Case 3: standardised /redfish/v1/SSE path → newer Dell iDRAC9 firmware.
	// These require unquoted OData filter syntax.
	if strings.HasSuffix(es.ServerSentEventURI, "/SSE") {
		return VendorConfig{
			Mode:         ModeSSE,
			SSEURI:       es.ServerSentEventURI,
			FilterSyntax: FilterSyntaxUnquoted,
		}
	}

	// Case 4: vendor-specific SSE path + SSEFilterPropertiesSupported → older Dell iDRAC9
	// (e.g. /redfish/v1/EventService/ServerSentEvent on v1_7_2/v1_8_0 firmware).
	// These require the quoted OData filter form.
	if es.SSEFilterPropertiesSupported != nil {
		return VendorConfig{
			Mode:         ModeSSE,
			SSEURI:       es.ServerSentEventURI,
			FilterSyntax: FilterSyntaxQuoted,
		}
	}

	// Case 5: SSE URI present, none of the above → oldest firmware (unquoted)
	return VendorConfig{
		Mode:         ModeSSE,
		SSEURI:       es.ServerSentEventURI,
		FilterSyntax: FilterSyntaxUnquoted,
	}
}
