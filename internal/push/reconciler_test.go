// SPDX-FileCopyrightText: SAP SE or an SAP affiliate company and IronCore contributors
// SPDX-License-Identifier: Apache-2.0

package push_test

import (
	"context"
	"sync"
	"testing"

	metalv1alpha1 "github.com/ironcore-dev/metal-operator/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	telemetryv1alpha1 "github.com/SAP-cloud-infrastructure/metal-telemetry-operator/api/v1alpha1"
	"github.com/SAP-cloud-infrastructure/metal-telemetry-operator/internal/push"
)

// ---------------------------------------------------------------------------
// Fake Redfish client
// ---------------------------------------------------------------------------

type fakeRedfishClient struct {
	mu   sync.Mutex
	subs []push.Subscription

	createCalls     []createCall
	deleteCalls     []string
	createErr       error
	createErrByType map[string]error
	listErr         error
}

type createCall struct {
	destination     string
	eventFormatType string
}

func (f *fakeRedfishClient) ListEventSubscriptions(_ context.Context) ([]push.Subscription, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.listErr != nil {
		return nil, f.listErr
	}
	cp := make([]push.Subscription, len(f.subs))
	copy(cp, f.subs)
	return cp, nil
}

func (f *fakeRedfishClient) CreateEventSubscription(_ context.Context, destination, eventFormatType string, _ map[string]string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.createErrByType != nil {
		if err := f.createErrByType[eventFormatType]; err != nil {
			return "", err
		}
	}
	if f.createErr != nil {
		return "", f.createErr
	}
	f.createCalls = append(f.createCalls, createCall{destination: destination, eventFormatType: eventFormatType})
	uri := "/redfish/v1/EventService/Subscriptions/" + eventFormatType
	f.subs = append(f.subs, push.Subscription{URI: uri, Destination: destination, EventFormat: eventFormatType})
	return uri, nil
}

func (f *fakeRedfishClient) DeleteEventSubscription(_ context.Context, uri string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deleteCalls = append(f.deleteCalls, uri)
	filtered := f.subs[:0]
	for _, s := range f.subs {
		if s.URI != uri {
			filtered = append(filtered, s)
		}
	}
	f.subs = filtered
	return nil
}

func (f *fakeRedfishClient) SubmitTestEvent(_ context.Context, _ push.TestEventParams) error {
	return nil
}

func (f *fakeRedfishClient) Close() {}

type fakeFactory struct {
	mu         sync.Mutex
	client     *fakeRedfishClient
	dialedHost []string // host arg recorded on each NewClient call
}

func (ff *fakeFactory) NewClient(_ context.Context, host, _, _ string) (push.Client, error) {
	ff.mu.Lock()
	defer ff.mu.Unlock()
	ff.dialedHost = append(ff.dialedHost, host)
	return ff.client, nil
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

func newTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := metalv1alpha1.AddToScheme(s); err != nil {
		t.Fatalf("AddToScheme metal: %v", err)
	}
	if err := telemetryv1alpha1.AddToScheme(s); err != nil {
		t.Fatalf("AddToScheme telemetry: %v", err)
	}
	return s
}

func testBMC(name, ip string) *metalv1alpha1.BMC {
	return &metalv1alpha1.BMC{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: metalv1alpha1.BMCSpec{
			BMCSecretRef: corev1.LocalObjectReference{Name: name + "-secret"},
			Protocol: metalv1alpha1.Protocol{
				Name: metalv1alpha1.ProtocolRedfish,
				Port: 443,
			},
		},
		Status: metalv1alpha1.BMCStatus{
			IP: metalv1alpha1.MustParseIP(ip),
		},
	}
}

func testBMCSecret(name string) *metalv1alpha1.BMCSecret {
	return &metalv1alpha1.BMCSecret{
		ObjectMeta: metav1.ObjectMeta{Name: name + "-secret"},
		Data: map[string][]byte{
			metalv1alpha1.BMCSecretUsernameKeyName: []byte("admin"),
			metalv1alpha1.BMCSecretPasswordKeyName: []byte("pass"),
		},
	}
}

func testBMCWithHostname(name, ip, hostname string) *metalv1alpha1.BMC {
	b := testBMC(name, ip)
	b.Spec.Hostname = &hostname
	return b
}

func testBMCTelemetry(name string, mode telemetryv1alpha1.TelemetryMode) *telemetryv1alpha1.BMCTelemetry {
	bt := &telemetryv1alpha1.BMCTelemetry{
		ObjectMeta: metav1.ObjectMeta{Name: name},
	}
	bt.Status.Mode = mode
	return bt
}

func newReconciler(t *testing.T, ff *fakeFactory, receiverURL, subscriberID string, objs ...runtime.Object) *push.SubscriptionReconciler {
	t.Helper()
	s := newTestScheme(t)
	b := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&telemetryv1alpha1.BMCTelemetry{})
	for _, o := range objs {
		b = b.WithRuntimeObjects(o)
	}
	fakeClient := b.Build()
	return push.NewSubscriptionReconciler(fakeClient, push.ReconcilerConfig{
		ReceiverURL:  receiverURL,
		SubscriberID: subscriberID,
		Factory:      ff,
	})
}

func reconcileOnce(t *testing.T, r *push.SubscriptionReconciler, name string) (ctrl.Result, error) {
	t.Helper()
	req := ctrl.Request{}
	req.Name = name
	return r.Reconcile(context.Background(), req)
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

func TestSubscriptionReconciler_createsSubscriptionsOnFirstReconcile(t *testing.T) {
	fc := &fakeRedfishClient{}
	ff := &fakeFactory{client: fc}
	b := testBMC("node1", "10.0.0.1")
	bt := testBMCTelemetry("node1-metrics", telemetryv1alpha1.TelemetryModeMetricReport)
	sec := testBMCSecret("node1")

	r := newReconciler(t, ff, "http://receiver:9093", "sub1", b, bt, sec)
	_, err := reconcileOnce(t, r, "node1")
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}

	fc.mu.Lock()
	calls := fc.createCalls
	fc.mu.Unlock()

	if len(calls) != 2 {
		t.Fatalf("expected 2 CreateEventSubscription calls, got %d: %+v", len(calls), calls)
	}
	hasMetrics, hasAlerts := false, false
	for _, c := range calls {
		if c.eventFormatType == testEventFormatMetrics {
			hasMetrics = true
		}
		if c.eventFormatType == testEventFormatAlerts {
			hasAlerts = true
		}
	}
	if !hasMetrics {
		t.Error("expected MetricReport subscription to be created")
	}
	if !hasAlerts {
		t.Error("expected Event (alerts) subscription to be created")
	}
}

func TestSubscriptionReconciler_doesNotDuplicateExistingSubscriptions(t *testing.T) {
	const receiverURL = "http://receiver:9093"
	const subID = "sub1"
	const bmcName = "node2"

	// Pre-populate the fake client with subscriptions matching our receiver.
	fc := &fakeRedfishClient{
		subs: []push.Subscription{
			{
				URI:         testSubscriptionURI1,
				Destination: receiverURL + "/serverevents/" + subID + "/metricsreport/" + bmcName,
				EventFormat: testEventFormatMetrics,
			},
			{
				URI:         "/redfish/v1/EventService/Subscriptions/2",
				Destination: receiverURL + "/serverevents/" + subID + "/alerts/" + bmcName,
				EventFormat: testEventFormatAlerts,
			},
		},
	}
	ff := &fakeFactory{client: fc}

	b := testBMC(bmcName, "10.0.0.2")
	bt := testBMCTelemetry(bmcName+"-metrics", telemetryv1alpha1.TelemetryModeMetricReport)
	sec := testBMCSecret(bmcName)

	r := newReconciler(t, ff, receiverURL, subID, b, bt, sec)
	_, err := reconcileOnce(t, r, bmcName)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}

	fc.mu.Lock()
	calls := fc.createCalls
	fc.mu.Unlock()

	if len(calls) != 0 {
		t.Errorf("expected no CreateEventSubscription calls (subs already exist), got %d: %+v", len(calls), calls)
	}
}

func TestSubscriptionReconciler_deletesSubscriptionsWhenModeNotMetricReport(t *testing.T) {
	const receiverURL = "http://receiver:9093"
	const subID = "sub1"
	const bmcName = "node3"

	fc := &fakeRedfishClient{
		subs: []push.Subscription{
			{
				URI:         testSubscriptionURI1,
				Destination: receiverURL + "/serverevents/" + subID + "/metricsreport/" + bmcName,
				EventFormat: testEventFormatMetrics,
			},
			{
				URI:         "/redfish/v1/EventService/Subscriptions/2",
				Destination: receiverURL + "/serverevents/" + subID + "/alerts/" + bmcName,
				EventFormat: testEventFormatAlerts,
			},
		},
	}
	ff := &fakeFactory{client: fc}

	b := testBMC(bmcName, "10.0.0.3")
	bt := testBMCTelemetry(bmcName+"-metrics", telemetryv1alpha1.TelemetryModeSSE) // not MetricReport
	sec := testBMCSecret(bmcName)

	r := newReconciler(t, ff, receiverURL, subID, b, bt, sec)
	_, err := reconcileOnce(t, r, bmcName)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}

	fc.mu.Lock()
	deletes := fc.deleteCalls
	fc.mu.Unlock()

	if len(deletes) != 2 {
		t.Errorf("expected 2 DeleteEventSubscription calls, got %d: %+v", len(deletes), deletes)
	}
}

func TestSubscriptionReconciler_deletesStaleAndCreatesNew(t *testing.T) {
	const newURL = "http://new-receiver:9093"
	const oldURL = "http://old-receiver:9093"
	const subID = "sub1"
	const bmcName = "node4"

	// Stale subscription from the old receiver instance.
	fc := &fakeRedfishClient{
		subs: []push.Subscription{
			{
				URI:         "/redfish/v1/EventService/Subscriptions/old",
				Destination: oldURL + "/serverevents/" + subID + "/metricsreport/" + bmcName,
				EventFormat: testEventFormatMetrics,
			},
		},
	}
	ff := &fakeFactory{client: fc}

	b := testBMC(bmcName, "10.0.0.4")
	bt := testBMCTelemetry(bmcName+"-metrics", telemetryv1alpha1.TelemetryModeMetricReport)
	sec := testBMCSecret(bmcName)

	r := newReconciler(t, ff, newURL, subID, b, bt, sec)
	_, err := reconcileOnce(t, r, bmcName)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}

	fc.mu.Lock()
	deletes := fc.deleteCalls
	creates := fc.createCalls
	fc.mu.Unlock()

	if len(deletes) != 1 || deletes[0] != "/redfish/v1/EventService/Subscriptions/old" {
		t.Errorf("expected stale subscription deleted, got: %v", deletes)
	}
	if len(creates) != 2 {
		t.Errorf("expected 2 new subscriptions created, got %d: %+v", len(creates), creates)
	}
	for _, c := range creates {
		if !containsStr(c.destination, newURL) {
			t.Errorf("created destination should point to new receiver: %q", c.destination)
		}
	}
}

func TestSubscriptionReconciler_skipWhenBMCTelemetryNotFound(t *testing.T) {
	fc := &fakeRedfishClient{}
	ff := &fakeFactory{client: fc}
	b := testBMC("node5", "10.0.0.5")
	sec := testBMCSecret("node5")
	// No BMCTelemetry — omit from objects.

	r := newReconciler(t, ff, "http://receiver:9093", "sub1", b, sec)
	_, err := reconcileOnce(t, r, "node5")
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}

	fc.mu.Lock()
	creates := fc.createCalls
	fc.mu.Unlock()

	if len(creates) != 0 {
		t.Errorf("expected no Redfish calls when BMCTelemetry absent, got %d", len(creates))
	}
}

func TestSubscriptionReconciler_skipWhenBMCNotFound(t *testing.T) {
	fc := &fakeRedfishClient{}
	ff := &fakeFactory{client: fc}
	// No BMC object — empty fake client.

	r := newReconciler(t, ff, "http://receiver:9093", "sub1")
	_, err := reconcileOnce(t, r, "node6")
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}

	fc.mu.Lock()
	creates := fc.createCalls
	fc.mu.Unlock()

	if len(creates) != 0 {
		t.Errorf("expected no Redfish calls when BMC absent, got %d", len(creates))
	}
}

func TestSubscriptionReconciler_slotsFullRequeues(t *testing.T) {
	fc := &fakeRedfishClient{
		createErr: push.ErrSubscriptionSlotsFull,
	}
	ff := &fakeFactory{client: fc}
	b := testBMC("node7", "10.0.0.7")
	bt := testBMCTelemetry("node7-metrics", telemetryv1alpha1.TelemetryModeMetricReport)
	sec := testBMCSecret("node7")

	r := newReconciler(t, ff, "http://receiver:9093", "sub1", b, bt, sec)
	result, err := reconcileOnce(t, r, "node7")
	if err != nil {
		t.Fatalf("expected no error when slots are full, got: %v", err)
	}
	if result.RequeueAfter == 0 {
		t.Error("expected RequeueAfter > 0 when subscription slots are exhausted")
	}
}

func TestSubscriptionReconciler_dialHostnameNotIP(t *testing.T) {
	const ip = "10.0.0.1"
	const hostname = "bmc-hostname.example.com"

	cases := []struct {
		name     string
		bmc      func() *metalv1alpha1.BMC
		wantHost string
	}{
		{
			name:     "hostname set — dials hostname not IP",
			bmc:      func() *metalv1alpha1.BMC { return testBMCWithHostname("node1", ip, hostname) },
			wantHost: hostname,
		},
		{
			name:     "hostname absent — falls back to IP",
			bmc:      func() *metalv1alpha1.BMC { return testBMC("node1", ip) },
			wantHost: ip,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fc := &fakeRedfishClient{}
			ff := &fakeFactory{client: fc}
			bt := testBMCTelemetry("node1-metrics", telemetryv1alpha1.TelemetryModeMetricReport)
			sec := testBMCSecret("node1")

			r := newReconciler(t, ff, "http://receiver:9093", "sub1", tc.bmc(), bt, sec)
			if _, err := reconcileOnce(t, r, "node1"); err != nil {
				t.Fatalf("Reconcile: %v", err)
			}

			ff.mu.Lock()
			hosts := append([]string(nil), ff.dialedHost...)
			ff.mu.Unlock()

			if len(hosts) == 0 {
				t.Fatal("expected NewClient to be called at least once")
			}
			for _, h := range hosts {
				if h != tc.wantHost {
					t.Errorf("NewClient dialed %q, want %q", h, tc.wantHost)
				}
			}
		})
	}
}

func TestDeleteSubscriptions_dialHostnameNotIP(t *testing.T) {
	const ip = "10.0.0.1"
	const hostname = "bmc-hostname.example.com"
	const receiverURL = "http://receiver:9093"
	const subID = "sub1"
	const bmcName = "node1"

	existingSubs := []push.Subscription{
		{
			URI:         testSubscriptionURI1,
			Destination: receiverURL + "/serverevents/" + subID + "/metricsreport/" + bmcName,
			EventFormat: testEventFormatMetrics,
		},
	}

	cases := []struct {
		name     string
		bmc      func() *metalv1alpha1.BMC
		wantHost string
	}{
		{
			name:     "hostname set — dials hostname not IP",
			bmc:      func() *metalv1alpha1.BMC { return testBMCWithHostname(bmcName, ip, hostname) },
			wantHost: hostname,
		},
		{
			name:     "hostname absent — falls back to IP",
			bmc:      func() *metalv1alpha1.BMC { return testBMC(bmcName, ip) },
			wantHost: ip,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fc := &fakeRedfishClient{subs: append([]push.Subscription(nil), existingSubs...)}
			ff := &fakeFactory{client: fc}
			// SSE mode — no MetricReport BMCTelemetry — triggers deletion of existing subs.
			bt := testBMCTelemetry(bmcName+"-metrics", telemetryv1alpha1.TelemetryModeSSE)
			sec := testBMCSecret(bmcName)

			r := newReconciler(t, ff, receiverURL, subID, tc.bmc(), bt, sec)
			if _, err := reconcileOnce(t, r, bmcName); err != nil {
				t.Fatalf("Reconcile: %v", err)
			}

			ff.mu.Lock()
			hosts := append([]string(nil), ff.dialedHost...)
			ff.mu.Unlock()

			if len(hosts) == 0 {
				t.Fatal("expected NewClient to be called at least once during deletion")
			}
			for _, h := range hosts {
				if h != tc.wantHost {
					t.Errorf("NewClient dialed %q, want %q", h, tc.wantHost)
				}
			}
		})
	}
}

// ---------------------------------------------------------------------------
// classify tests
// ---------------------------------------------------------------------------

func TestClassify_currentAndStale(t *testing.T) {
	const newURL = "http://new:9093"
	const oldURL = "http://old:9093"
	const subID = "s"
	const bmcName = "bmc1"

	fc := &fakeRedfishClient{}
	ff := &fakeFactory{client: fc}
	b := testBMC(bmcName, "10.0.0.1")
	bt := testBMCTelemetry(bmcName+"-metrics", telemetryv1alpha1.TelemetryModeMetricReport)
	sec := testBMCSecret(bmcName)

	// Put two stale + two current subscriptions on the fake client.
	fc.subs = []push.Subscription{
		{URI: "/r/old1", Destination: oldURL + "/serverevents/" + subID + "/metricsreport/" + bmcName, EventFormat: testEventFormatMetrics},
		{URI: "/r/old2", Destination: oldURL + "/serverevents/" + subID + "/alerts/" + bmcName, EventFormat: testEventFormatAlerts},
		{URI: "/r/new1", Destination: newURL + "/serverevents/" + subID + "/metricsreport/" + bmcName, EventFormat: testEventFormatMetrics},
		{URI: "/r/new2", Destination: newURL + "/serverevents/" + subID + "/alerts/" + bmcName, EventFormat: testEventFormatAlerts},
		// Foreign subscription — should be ignored.
		{URI: "/r/other", Destination: "http://other-system/webhook", EventFormat: testEventFormatAlerts},
	}

	r := newReconciler(t, ff, newURL, subID, b, bt, sec)
	_, err := reconcileOnce(t, r, bmcName)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}

	fc.mu.Lock()
	deletes := fc.deleteCalls
	creates := fc.createCalls
	fc.mu.Unlock()

	// Old ones should be deleted, new ones kept (no create needed).
	if len(deletes) != 2 {
		t.Errorf("expected 2 stale deletions, got %d: %v", len(deletes), deletes)
	}
	if len(creates) != 0 {
		t.Errorf("expected 0 creates (current already present), got %d: %+v", len(creates), creates)
	}
}

// ---------------------------------------------------------------------------
// EnqueueBMC: no panic when called before SetupWithManager
// ---------------------------------------------------------------------------

func TestEnqueueBMC_beforeSetup_noPanic(t *testing.T) {
	r := push.NewSubscriptionReconciler(nil, push.ReconcilerConfig{
		ReceiverURL:  "http://r:9093",
		SubscriberID: "s",
	})
	// Must not panic even though eventsCh is nil.
	r.EnqueueBMC("node1")
}

func TestSubscriptionReconciler_perStreamConnectionState(t *testing.T) {
	const receiverURL = "http://receiver:9093"
	const subID = "sub1"
	const bmcName = "nodeA"

	cases := []struct {
		name             string
		createErrByType  map[string]error
		wantMetricsState telemetryv1alpha1.ConnectionState
		wantAlertsState  telemetryv1alpha1.ConnectionState
		wantRequeue      bool
	}{
		{
			name:             "both succeed",
			wantMetricsState: telemetryv1alpha1.ConnectionStateSubscriptionActive,
			wantAlertsState:  telemetryv1alpha1.ConnectionStateSubscriptionActive,
			wantRequeue:      true,
		},
		{
			name:             "metrics slots full",
			createErrByType:  map[string]error{testEventFormatMetrics: push.ErrSubscriptionSlotsFull},
			wantMetricsState: telemetryv1alpha1.ConnectionStateSlotsFull,
			wantRequeue:      true,
		},
		{
			name:             "alerts slots full",
			createErrByType:  map[string]error{testEventFormatAlerts: push.ErrSubscriptionSlotsFull},
			wantMetricsState: telemetryv1alpha1.ConnectionStateSubscriptionActive,
			wantAlertsState:  telemetryv1alpha1.ConnectionStateSlotsFull,
			wantRequeue:      true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fc := &fakeRedfishClient{createErrByType: tc.createErrByType}
			ff := &fakeFactory{client: fc}
			b := testBMC(bmcName, "10.0.0.9")
			metricsTel := testBMCTelemetry(bmcName+"-metrics", telemetryv1alpha1.TelemetryModeMetricReport)
			alertsTel := testBMCTelemetry(bmcName+"-alerts", telemetryv1alpha1.TelemetryModeMetricReport)
			sec := testBMCSecret(bmcName)

			r := newReconciler(t, ff, receiverURL, subID, b, metricsTel, alertsTel, sec)
			result, err := reconcileOnce(t, r, bmcName)
			if err != nil {
				t.Fatalf("Reconcile: %v", err)
			}

			if tc.wantRequeue && result.RequeueAfter == 0 {
				t.Error("expected RequeueAfter > 0")
			}
			if !tc.wantRequeue && result.RequeueAfter != 0 {
				t.Errorf("expected no requeue, got RequeueAfter=%v", result.RequeueAfter)
			}

			gotMetrics := &telemetryv1alpha1.BMCTelemetry{}
			if err := r.Get(context.Background(), types.NamespacedName{Name: bmcName + "-metrics"}, gotMetrics); err != nil {
				t.Fatalf("Get metrics: %v", err)
			}
			if tc.wantMetricsState != "" && gotMetrics.Status.ConnectionState != tc.wantMetricsState {
				t.Errorf("metrics ConnectionState: got %q, want %q", gotMetrics.Status.ConnectionState, tc.wantMetricsState)
			}

			if tc.wantAlertsState != "" {
				gotAlerts := &telemetryv1alpha1.BMCTelemetry{}
				if err := r.Get(context.Background(), types.NamespacedName{Name: bmcName + "-alerts"}, gotAlerts); err != nil {
					t.Fatalf("Get alerts: %v", err)
				}
				if gotAlerts.Status.ConnectionState != tc.wantAlertsState {
					t.Errorf("alerts ConnectionState: got %q, want %q", gotAlerts.Status.ConnectionState, tc.wantAlertsState)
				}
			}
		})
	}
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

func containsStr(s, sub string) bool {
	return len(s) >= len(sub) && (s == sub || len(sub) == 0 || func() bool {
		for i := 0; i+len(sub) <= len(s); i++ {
			if s[i:i+len(sub)] == sub {
				return true
			}
		}
		return false
	}())
}

// ---------------------------------------------------------------------------
// ConsumeIfTest tests
// ---------------------------------------------------------------------------

// fakeTestRecorder captures RecordTestResult calls.
type fakeTestRecorder struct {
	mu      sync.Mutex
	results map[string]string // bmcName → last result
}

func (r *fakeTestRecorder) RecordTestResult(bmcName, result string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.results == nil {
		r.results = make(map[string]string)
	}
	r.results[bmcName] = result
}

func (r *fakeTestRecorder) last(bmcName string) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.results[bmcName]
}

func newReconcilerForTest(t *testing.T) (*push.SubscriptionReconciler, *fakeTestRecorder) {
	t.Helper()
	fc := fake.NewClientBuilder().WithScheme(newTestScheme(t)).Build()
	rec := &fakeTestRecorder{}
	r := push.NewSubscriptionReconciler(fc, push.ReconcilerConfig{
		ReceiverURL:  "http://localhost:9093",
		SubscriberID: "test",
	})
	r.TestRecorder = rec
	return r, rec
}

func TestConsumeIfTest_ReturnsTrueForTrackedMessageId(t *testing.T) {
	r, rec := newReconcilerForTest(t)

	// Simulate what maybeRunTestEvent stores via a SubmitTestEvent round-trip.
	// We call the exported ConsumeIfTest before any pending entry exists.
	if r.ConsumeIfTest("bmc-a", "Base.1.0.TestMessage") {
		t.Fatal("expected false for untracked bmc, got true")
	}

	// Seed a pending entry directly by calling the exported test helper.
	r.SetTestPending("bmc-a", "Base.1.0.TestMessage", 30)

	if !r.ConsumeIfTest("bmc-a", "Base.1.0.TestMessage") {
		t.Fatal("expected true for tracked MessageId, got false")
	}
	if got := rec.last("bmc-a"); got != "success" {
		t.Errorf("want result=success, got %q", got)
	}
	// Consuming again returns false (entry was deleted).
	if r.ConsumeIfTest("bmc-a", "Base.1.0.TestMessage") {
		t.Fatal("expected false after entry consumed, got true")
	}
}

func TestConsumeIfTest_ReturnsFalseForUntrackedMessageId(t *testing.T) {
	r, _ := newReconcilerForTest(t)
	r.SetTestPending("bmc-b", "Base.1.0.TestMessage", 30)

	// Wrong BMC.
	if r.ConsumeIfTest("bmc-c", "Base.1.0.TestMessage") {
		t.Fatal("expected false for wrong BMC, got true")
	}
	// Wrong MessageId.
	if r.ConsumeIfTest("bmc-b", "Base.1.0.Other") {
		t.Fatal("expected false for wrong MessageId, got true")
	}
}

func TestConsumeIfTest_RecordsTimeoutWhenDeadlineExpired(t *testing.T) {
	r, rec := newReconcilerForTest(t)
	// Set deadline in the past (negative seconds).
	r.SetTestPending("bmc-d", "Base.1.0.TestMessage", -1)

	if !r.ConsumeIfTest("bmc-d", "Base.1.0.TestMessage") {
		t.Fatal("expected true, got false")
	}
	if got := rec.last("bmc-d"); got != "timeout" {
		t.Errorf("want result=timeout, got %q", got)
	}
}
