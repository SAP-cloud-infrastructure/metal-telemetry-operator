// SPDX-FileCopyrightText: SAP SE or an SAP affiliate company and IronCore contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"flag"
	"fmt"
	"os"

	_ "k8s.io/client-go/plugin/pkg/client/auth"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	metalv1alpha1 "github.com/ironcore-dev/metal-operator/api/v1alpha1"

	telemetryv1alpha1 "github.com/SAP-cloud-infrastructure/metal-telemetry-operator/api/v1alpha1"
	"github.com/SAP-cloud-infrastructure/metal-telemetry-operator/internal/controller"
	"github.com/SAP-cloud-infrastructure/metal-telemetry-operator/internal/push"
	prometheusSink "github.com/SAP-cloud-infrastructure/metal-telemetry-operator/internal/sink/prometheus"
	// +kubebuilder:scaffold:imports
)

var (
	scheme   = runtime.NewScheme()
	setupLog = ctrl.Log.WithName("setup")
)

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(metalv1alpha1.AddToScheme(scheme))
	utilruntime.Must(telemetryv1alpha1.AddToScheme(scheme))
	// +kubebuilder:scaffold:scheme
}

func main() {
	var metricsAddr string
	var enableLeaderElection bool
	var leaderElectionNamespace string
	var probeAddr string
	var maxConcurrentConnects int
	var metricsSecure bool
	var pushReceiverURL string
	var pushEventsAddr string
	var pushSubscriberID string
	var bmcConfigName string
	var bmcConfigNamespace string
	var pushSharedSecretName string
	var bmcInsecureTLS bool
	var bmcCABundleFile string
	tlsOpts := make([]func(*tls.Config), 0, 1)

	flag.StringVar(&metricsAddr, "metrics-bind-address", ":8080", "The address the metrics endpoint binds to.")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "The address the probe endpoint binds to.")
	flag.BoolVar(&enableLeaderElection, "leader-elect", true,
		"Enable leader election for controller manager.")
	flag.StringVar(&leaderElectionNamespace, "leader-election-namespace", "",
		"Namespace used for leader election. Defaults to the pod namespace when running in-cluster.")
	flag.IntVar(&maxConcurrentConnects, "max-concurrent-connects", 50,
		"Maximum number of simultaneous in-flight SSE connect attempts.")
	flag.BoolVar(&metricsSecure, "metrics-secure", true,
		"If set, the metrics endpoint is served securely via HTTPS.")
	flag.StringVar(&pushReceiverURL, "push-receiver-url", "",
		"Base URL that BMCs POST MetricReports to (e.g. http://10.0.0.5:9093). Required for push mode.")
	flag.StringVar(&pushEventsAddr, "push-events-addr", ":9093",
		"HTTP listen address for the push MetricReport receiver.")
	flag.StringVar(&pushSubscriberID, "push-subscriber-id", "",
		"Subscriber ID used to scope EventDestination paths. Should be unique per deployment.")
	flag.StringVar(&bmcConfigName, "bmc-config-name", "",
		"Name of the ConfigMap holding BMC telemetry overrides and test alert config.")
	flag.StringVar(&bmcConfigNamespace, "bmc-config-namespace", "",
		"Namespace of the BMC config ConfigMap.")
	flag.StringVar(&pushSharedSecretName, "push-events-shared-secret-name", "",
		"Name of a Kubernetes Secret (in bmc-config-namespace) holding a 32-byte shared key "+
			"used to authenticate incoming Redfish event POSTs. The Secret is created automatically "+
			"on first start if it does not exist. When set, BMCs must include "+
			"\"Authorization: Bearer <hex(key)>\" in every event POST. "+
			"When empty, the receiver accepts unauthenticated POSTs.")
	flag.BoolVar(&bmcInsecureTLS, "bmc-insecure-tls", false,
		"Disable TLS certificate verification for all outbound BMC connections (SSE probe, SSE stream, push subscriptions). "+
			"Use only in test environments with self-signed certificates.")
	flag.StringVar(&bmcCABundleFile, "bmc-ca-bundle-file", "/etc/ssl/bmc-certs/ca-bundle.pem",
		"Path to a PEM CA bundle to use as the trust anchor for all outbound BMC TLS connections. "+
			"If absent, the platform root CA store is used. Loaded once at startup.")

	// Disable HTTP/2 to avoid stream cancellation CVEs.
	disableHTTP2 := func(c *tls.Config) {
		c.NextProtos = []string{"http/1.1"}
	}
	tlsOpts = append(tlsOpts, disableHTTP2)

	opts := zap.Options{
		Development: true,
	}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))

	// Build the unified *tls.Config for all outbound BMC connections.
	bmcTLSConfig, err := buildBMCTLSConfig(bmcInsecureTLS, bmcCABundleFile)
	if err != nil {
		setupLog.Error(err, "Failed to build BMC TLS config")
		os.Exit(1)
	}

	// When push mode is configured, restrict the ConfigMap informer to the push
	// config namespace. Without this, GetInformer registers a cluster-scoped watch
	// requiring cluster-wide list/watch RBAC that the operator does not have.
	cacheOpts := cache.Options{}
	if bmcConfigNamespace != "" {
		cacheOpts.ByObject = map[client.Object]cache.ByObject{
			&corev1.ConfigMap{}: {
				Namespaces: map[string]cache.Config{bmcConfigNamespace: {}},
			},
		}
	}

	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme: scheme,
		Metrics: metricsserver.Options{
			BindAddress:   metricsAddr,
			SecureServing: metricsSecure,
			TLSOpts:       tlsOpts,
		},
		HealthProbeBindAddress:  probeAddr,
		LeaderElection:          enableLeaderElection,
		LeaderElectionID:        "metal-telemetry-operator.metal.ironcore.dev",
		LeaderElectionNamespace: leaderElectionNamespace,
		Cache:                   cacheOpts,
	})
	if err != nil {
		setupLog.Error(err, "Failed to start manager")
		os.Exit(1)
	}

	// Build the push config loader when config coordinates are provided.
	var pushLoader *push.ConfigLoader
	if bmcConfigName != "" && bmcConfigNamespace != "" {
		pushLoader = &push.ConfigLoader{
			Cache:     mgr.GetCache(),
			Client:    mgr.GetClient(),
			Namespace: bmcConfigNamespace,
			Name:      bmcConfigName,
			Log:       setupLog.WithName("push-config"),
		}
		if err := mgr.Add(pushLoader); err != nil {
			setupLog.Error(err, "Failed to register push ConfigLoader")
			os.Exit(1)
		}
	}

	// Create the shared Prometheus sink once. Both the SSE reconciler and the
	// push receiver register to the same gauge; creating it twice would fail.
	sharedSink, err := prometheusSink.New(ctrlmetrics.Registry)
	if err != nil {
		setupLog.Error(err, "Failed to create shared prometheus sink")
		os.Exit(1)
	}

	bmcReconciler := &controller.BMCReconciler{
		Client:                mgr.GetClient(),
		Scheme:                mgr.GetScheme(),
		MaxConcurrentConnects: maxConcurrentConnects,
		TLSConfig:             bmcTLSConfig,
		ConfigLoader:          pushLoader,
		Sink:                  sharedSink,
	}
	if err := bmcReconciler.SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "BMC")
		os.Exit(1)
	}

	if pushEventsAddr != "" && pushReceiverURL != "" {
		var sseTestFilter push.ConsumeIfTest
		var sseFirer func(ctx context.Context, bmcName, host, username, password, vendor, model string) error
		if err := push.AddTo(mgr, &push.Options{
			ReceiverURL:        pushReceiverURL,
			EventsAddr:         pushEventsAddr,
			SubscriberID:       pushSubscriberID,
			BmcConfigName:      bmcConfigName,
			BmcConfigNamespace: bmcConfigNamespace,
			SharedSecretName:   pushSharedSecretName,
			TLSConfig:          bmcTLSConfig,
			Sink:               sharedSink,
			EventSink:          bmcReconciler.AlertEventSink,
			StatusWriter:       bmcReconciler,
			TestRecorder:       bmcReconciler.TestSink(),
			StatusRecorder:     bmcReconciler.StatusSink(),
			ConsumeIfTestOut:   &sseTestFilter,
			SSETestFirerOut:    &sseFirer,
			ConfigLoader:       pushLoader,
		}); err != nil {
			setupLog.Error(err, "Failed to set up push pipeline")
			os.Exit(1)
		}
		bmcReconciler.SetSSETestFilter(sseTestFilter)
		if sseFirer != nil {
			bmcReconciler.SetSSETestFirer(sseFirer)
		}
	}
	// +kubebuilder:scaffold:builder

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "Failed to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		setupLog.Error(err, "Failed to set up ready check")
		os.Exit(1)
	}

	setupLog.Info("Starting manager")
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "Failed to run manager")
		os.Exit(1)
	}
}

// buildBMCTLSConfig constructs the *tls.Config used for all outbound BMC connections.
// Three states:
//   - insecure=true  → {InsecureSkipVerify: true}
//   - bundle loaded  → {RootCAs: pool}
//   - otherwise      → nil (platform root CAs, standard validation)
func buildBMCTLSConfig(insecure bool, bundleFile string) (*tls.Config, error) {
	if insecure {
		return &tls.Config{InsecureSkipVerify: true}, nil //nolint:gosec
	}
	_, err := os.Stat(bundleFile)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("stat BMC CA bundle %q: %w", bundleFile, err)
	}
	pem, err := os.ReadFile(bundleFile)
	if err != nil {
		return nil, fmt.Errorf("read BMC CA bundle %q: %w", bundleFile, err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("BMC CA bundle %q contains no valid PEM certificates", bundleFile)
	}
	return &tls.Config{RootCAs: pool}, nil
}
