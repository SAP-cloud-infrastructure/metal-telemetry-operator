// SPDX-FileCopyrightText: SAP SE or an SAP affiliate company and IronCore contributors
// SPDX-License-Identifier: Apache-2.0

package sse

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/http"
	"strings"
	"time"

	"github.com/go-logr/logr"

	telemetryv1alpha1 "github.com/SAP-cloud-infrastructure/metal-telemetry-operator/api/v1alpha1"
	"github.com/SAP-cloud-infrastructure/metal-telemetry-operator/internal/sink"
	bmctls "github.com/SAP-cloud-infrastructure/metal-telemetry-operator/internal/tls"
)

const (
	initialBackoff = 5 * time.Second
	maxBackoff     = 5 * time.Minute
	backoffFactor  = 2.0
)

// StreamConnectionRecorder records per-stream Prometheus connection status from the SSE goroutine.
// Implementations must be safe for concurrent use. May be nil to disable recording.
type StreamConnectionRecorder interface {
	RecordStreamStatus(bmcName, streamType, reason string)
}

// streamTypeLabel maps a StreamKind to its stream_type label value.
func streamTypeLabel(k telemetryv1alpha1.StreamKind) string {
	switch k {
	case telemetryv1alpha1.StreamKindMetrics:
		return "metrics"
	case telemetryv1alpha1.StreamKindAlerts:
		return "alerts"
	default:
		return strings.ToLower(string(k))
	}
}

// ConnConfig holds the parameters needed to open and maintain one SSE connection.
type ConnConfig struct {
	BMCName       string
	Host          string
	Username      string
	Password      string
	Vendor        VendorConfig
	TLSProvider   bmctls.TLSProvider
	TLSGeneration uint64
	StreamKind    telemetryv1alpha1.StreamKind
	// EventSink receives decoded Redfish alert events from the alerts SSE stream.
	// If nil, alert events are silently discarded.
	EventSink sink.EventSink
	// TestFilter identifies and consumes in-flight SubmitTestEvent heartbeats.
	// If nil, all events are treated as real hardware events.
	TestFilter ConsumeIfTest
	// TestRecorder records pipeline health-check results when a test event
	// completes a round-trip. If nil, results are silently discarded.
	TestRecorder TestResultRecorder
}

// StatusWriter updates BMCTelemetry status from the SSE goroutine.
// Implementations must be safe for concurrent use.
type StatusWriter interface {
	SetConnected(ctx context.Context, bmcName string, streamKind telemetryv1alpha1.StreamKind, connected bool) error
	IncrReconnectCount(ctx context.Context, bmcName string, streamKind telemetryv1alpha1.StreamKind) error
	SetLastEventTime(ctx context.Context, bmcName string, streamKind telemetryv1alpha1.StreamKind, t time.Time) error
}

// sseConn manages one long-lived SSE connection to a BMC.
type sseConn struct {
	cfg          ConnConfig
	sink         sink.MetricReportSink
	sw           StatusWriter
	recorder     StreamConnectionRecorder
	eventSink    sink.EventSink
	testFilter   ConsumeIfTest
	testRecorder TestResultRecorder
	log          logr.Logger
	cancel       context.CancelFunc
	done         chan struct{}
}

// start launches the SSE goroutine. Call stop() to terminate it.
func startConn(ctx context.Context, cfg ConnConfig, s sink.MetricReportSink, sw StatusWriter, recorder StreamConnectionRecorder) *sseConn {
	connCtx, cancel := context.WithCancel(ctx)
	c := &sseConn{
		cfg:          cfg,
		sink:         s,
		sw:           sw,
		recorder:     recorder,
		eventSink:    cfg.EventSink,
		testFilter:   cfg.TestFilter,
		testRecorder: cfg.TestRecorder,
		log:          logr.FromContextOrDiscard(ctx).WithValues("bmc", cfg.BMCName),
		cancel:       cancel,
		done:         make(chan struct{}),
	}
	go c.run(connCtx)
	return c
}

func (c *sseConn) stop() {
	c.cancel()
	<-c.done
}

func (c *sseConn) run(ctx context.Context) {
	defer close(c.done)

	backoff := initialBackoff
	for {
		err := c.stream(ctx)
		if ctx.Err() != nil {
			return
		}
		c.log.Error(err, "SSE stream ended, reconnecting", "backoff", backoff)
		if c.sw != nil {
			_ = c.sw.SetConnected(ctx, c.cfg.BMCName, c.cfg.StreamKind, false)
			_ = c.sw.IncrReconnectCount(ctx, c.cfg.BMCName, c.cfg.StreamKind)
		}
		if c.recorder != nil {
			c.recorder.RecordStreamStatus(c.cfg.BMCName, streamTypeLabel(c.cfg.StreamKind), "disconnected")
		}
		// Add jitter (±25% of backoff)
		jitter := time.Duration(float64(backoff) * (0.75 + rand.Float64()*0.5)) //nolint:gosec
		select {
		case <-ctx.Done():
			return
		case <-time.After(jitter):
		}
		backoff = min(time.Duration(float64(backoff)*backoffFactor), maxBackoff)
	}
}

func (c *sseConn) stream(ctx context.Context) error {
	var url string
	if c.cfg.StreamKind == telemetryv1alpha1.StreamKindAlerts {
		url = c.cfg.Vendor.AlertSSEURL()
	} else {
		url = c.cfg.Vendor.SSEURL()
	}
	// If the SSEURI is a path, prepend the host.
	if strings.HasPrefix(url, "/") {
		url = fmt.Sprintf("https://%s%s", c.cfg.Host, url)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return fmt.Errorf("build request: %w", err)
	}
	req.SetBasicAuth(c.cfg.Username, c.cfg.Password)
	req.Header.Set("Accept", "text/event-stream")

	client := buildHTTPClient(c.cfg.TLSProvider, c.cfg.Host)
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("SSE endpoint returned HTTP %d", resp.StatusCode)
	}

	if c.sw != nil {
		_ = c.sw.SetConnected(ctx, c.cfg.BMCName, c.cfg.StreamKind, true)
	}
	if c.recorder != nil {
		c.recorder.RecordStreamStatus(c.cfg.BMCName, streamTypeLabel(c.cfg.StreamKind), "connected")
	}
	c.log.Info("SSE stream connected")

	// SSE parsing: accumulate data: lines between blank lines.
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 64*1024), 4*1024*1024)
	var dataBuf strings.Builder
	var lastEvent time.Time

	for scanner.Scan() {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		line := scanner.Text()

		if line == "" {
			// End of SSE event — dispatch what we have.
			if dataBuf.Len() > 0 {
				c.handleEvent(ctx, dataBuf.String(), &lastEvent)
				dataBuf.Reset()
			}
			continue
		}

		if data, ok := strings.CutPrefix(line, "data:"); ok {
			dataBuf.WriteString(strings.TrimSpace(data))
		}
		// id:, event:, retry: and comments (:) are ignored.
	}
	if err := scanner.Err(); err != nil {
		return err
	}
	return fmt.Errorf("stream closed unexpectedly")
}

// eventEnvelope is the minimal SSE event wrapper to check @odata.type.
type eventEnvelope struct {
	ODataType string `json:"@odata.type"`
}

func (c *sseConn) handleEvent(ctx context.Context, data string, lastEvent *time.Time) {
	var env eventEnvelope
	if err := json.Unmarshal([]byte(data), &env); err != nil {
		return
	}

	if strings.HasPrefix(env.ODataType, "#MetricReport.") {
		samples, err := ParseMetricReport([]byte(data))
		if err != nil {
			c.log.Error(err, "Failed to parse MetricReport")
			return
		}
		if len(samples) == 0 {
			return
		}
		if err := c.sink.PublishSamples(ctx, c.cfg.BMCName, samples); err != nil {
			c.log.Error(err, "Failed to publish samples")
			return
		}
		now := time.Now()
		// Rate-limit status updates to once per minute to reduce API server load.
		if c.sw != nil && now.Sub(*lastEvent) >= time.Minute {
			_ = c.sw.SetLastEventTime(ctx, c.cfg.BMCName, c.cfg.StreamKind, now)
			*lastEvent = now
		}
		return
	}

	if c.cfg.StreamKind == telemetryv1alpha1.StreamKindAlerts && strings.HasPrefix(env.ODataType, "#Event.") {
		c.handleAlertEvent(ctx, data, lastEvent)
	}
	// All other event types are silently discarded.
}

func (c *sseConn) handleAlertEvent(ctx context.Context, data string, lastEvent *time.Time) {
	var env alertEnvelope
	if err := json.Unmarshal([]byte(data), &env); err != nil {
		c.log.Error(err, "Failed to parse alert event")
		return
	}
	events := env.flatten()
	if len(events) == 0 {
		return
	}

	real := events[:0]
	for _, e := range events {
		if c.testFilter != nil && c.testFilter.ConsumeIfTest(c.cfg.BMCName, e.MessageID) {
			if c.testRecorder != nil {
				c.testRecorder.RecordTestResult(c.cfg.BMCName, "success")
			}
			continue
		}
		real = append(real, e)
	}

	if len(real) == 0 || c.eventSink == nil {
		return
	}

	if err := c.eventSink.PublishEvents(ctx, c.cfg.BMCName, real); err != nil {
		c.log.Error(err, "Failed to publish alert events")
		return
	}

	now := time.Now()
	// Rate-limit status updates to once per minute to reduce API server load.
	if c.sw != nil && now.Sub(*lastEvent) >= time.Minute {
		_ = c.sw.SetLastEventTime(ctx, c.cfg.BMCName, c.cfg.StreamKind, now)
		*lastEvent = now
	}
}
