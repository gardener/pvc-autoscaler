// SPDX-FileCopyrightText: Contributors to the Gardener project
//
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"crypto/tls"
	"flag"
	"fmt"
	"os"
	"time"

	"k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/dynamic"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	_ "k8s.io/client-go/plugin/pkg/client/auth"
	"k8s.io/client-go/rest"
	scaleclient "k8s.io/client-go/scale"
	"k8s.io/utils/clock"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/webhook"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	"github.com/gardener/pvc-autoscaler/api/autoscaling/v1alpha1"
	"github.com/gardener/pvc-autoscaler/internal/common"
	"github.com/gardener/pvc-autoscaler/internal/controller/offlineresize"
	"github.com/gardener/pvc-autoscaler/internal/healthcheck"
	_ "github.com/gardener/pvc-autoscaler/internal/metrics"
	"github.com/gardener/pvc-autoscaler/internal/metrics/source"
	"github.com/gardener/pvc-autoscaler/internal/metrics/source/prometheus"
	"github.com/gardener/pvc-autoscaler/internal/periodic"
	"github.com/gardener/pvc-autoscaler/internal/target/pvcfetcher"
	"github.com/gardener/pvc-autoscaler/internal/target/selectorfetcher"
	podwebhook "github.com/gardener/pvc-autoscaler/internal/webhook/pod"
)

var (
	scheme   = runtime.NewScheme()
	setupLog = ctrl.Log.WithName("setup")
)

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))

	utilruntime.Must(v1alpha1.AddToScheme(scheme))
	//+kubebuilder:scaffold:scheme
}

// RBAC for the manager ClusterRole (config/rbac/role.yaml)
// +kubebuilder:rbac:groups="*",resources="*/scale",verbs=get
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch
// +kubebuilder:rbac:groups="",resources=persistentvolumeclaims,verbs=get;list;watch;patch
// +kubebuilder:rbac:groups="",resources=persistentvolumeclaims/status,verbs=get
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch;patch
// +kubebuilder:rbac:groups="",resources=pods/eviction,verbs=create
// +kubebuilder:rbac:groups=autoscaling.gardener.cloud,resources=persistentvolumeclaimautoscalers,verbs=get;list;watch;patch
// +kubebuilder:rbac:groups=autoscaling.gardener.cloud,resources=persistentvolumeclaimautoscalers/status,verbs=get;patch
// +kubebuilder:rbac:groups=storage.k8s.io,resources=storageclasses,verbs=get;list;watch

func main() {
	var metricsAddr string
	var enableLeaderElection bool
	var leaderElectionID string
	var probeAddr string
	var secureMetrics bool
	var enableHTTP2 bool
	var interval time.Duration
	var prometheusAddress string
	var metricsAvailableBytesQuery string
	var metricsCapacityBytesQuery string
	var metricsAvailableInodesQuery string
	var metricsCapacityInodesQuery string
	var autoscalerName string

	flag.StringVar(&metricsAddr, "metrics-bind-address", ":8080", "The address the metric endpoint binds to.")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "The address the probe endpoint binds to.")
	flag.StringVar(&prometheusAddress, "prometheus-address", "http://localhost:9090", "The Prometheus instance address")
	flag.StringVar(&metricsAvailableBytesQuery, "metrics-available-bytes-query", source.KubeletVolumeStatsAvailableBytes, "The Prometheus query for available bytes metric")
	flag.StringVar(&metricsCapacityBytesQuery, "metrics-capacity-bytes-query", source.KubeletVolumeStatsCapacityBytes, "The Prometheus query for capacity bytes metric")
	flag.StringVar(&metricsAvailableInodesQuery, "metrics-available-inodes-query", source.KubeletVolumeStatsInodesFree, "The Prometheus query for available inodes metric")
	flag.StringVar(&metricsCapacityInodesQuery, "metrics-capacity-inodes-query", source.KubeletVolumeStatsInodes, "The Prometheus query for capacity inodes metric")

	flag.BoolVar(&enableLeaderElection, "leader-elect", false,
		"Enable leader election for controller manager. "+
			"Enabling this will ensure there is only one active controller manager.")
	flag.StringVar(&leaderElectionID, "leader-election-id", "2b09b108.gardener.cloud",
		"The name of the resource that leader election will use for holding the leader lock")
	flag.BoolVar(&secureMetrics, "metrics-secure", false,
		"If set the metrics endpoint is served securely")
	flag.BoolVar(&enableHTTP2, "enable-http2", false,
		"If set, HTTP/2 will be enabled for the metrics and webhook servers")

	flag.DurationVar(&interval, "interval", 5*time.Minute, "The interval at which to run the periodic check")
	flag.StringVar(&autoscalerName, "autoscaler-name", "", "Only reconcile PVCAs with this autoscalerName value. An empty value (default) reconciles PVCAs with no autoscalerName set.")

	opts := zap.Options{
		Development: true,
	}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))

	// if the enable-http2 flag is false (the default), http/2 should be disabled
	// due to its vulnerabilities. More specifically, disabling http/2 will
	// prevent from being vulnerable to the HTTP/2 Stream Cancelation and
	// Rapid Reset CVEs. For more information see:
	// - https://github.com/advisories/GHSA-qppj-fm5r-hxr3
	// - https://github.com/advisories/GHSA-4374-p667-p6c8
	disableHTTP2 := func(c *tls.Config) {
		setupLog.Info("disabling http/2")
		c.NextProtos = []string{"http/1.1"}
	}

	tlsOpts := []func(*tls.Config){}
	if !enableHTTP2 {
		tlsOpts = append(tlsOpts, disableHTTP2)
	}

	webhookServer := webhook.NewServer(webhook.Options{
		TLSOpts: tlsOpts,
	})

	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme: scheme,
		Metrics: metricsserver.Options{
			BindAddress:   metricsAddr,
			SecureServing: secureMetrics,
			TLSOpts:       tlsOpts,
		},
		WebhookServer:          webhookServer,
		HealthProbeBindAddress: probeAddr,
		LeaderElection:         enableLeaderElection,
		LeaderElectionID:       leaderElectionID,
		// LeaderElectionReleaseOnCancel defines if the leader should step down voluntarily
		// when the Manager ends. This requires the binary to immediately end when the
		// Manager is stopped, otherwise, this setting is unsafe. Setting this significantly
		// speeds up voluntary leader transitions as the new leader don't have to wait
		// LeaseDuration time first.
		//
		// In the default scaffold provided, the program ends immediately after
		// the manager stops, so would be fine to enable this option. However,
		// if you are doing or is intended to do any operation such as perform cleanups
		// after the manager stops then its usage might be unsafe.
		// LeaderElectionReleaseOnCancel: true,
	})
	if err != nil {
		setupLog.Error(err, "unable to start manager")
		os.Exit(1)
	}

	ctx := ctrl.SetupSignalHandler()

	if err := v1alpha1.AddAutoscalerNameFieldIndexer(ctx, mgr.GetFieldIndexer()); err != nil {
		setupLog.Error(err, "unable to set up autoscaler name field indexer", "controller", common.ControllerName)
		os.Exit(1)
	}

	if err := v1alpha1.AddVolumeRecommendationFieldIndexer(ctx, mgr.GetFieldIndexer()); err != nil {
		setupLog.Error(err, "unable to set up volume recommendation field indexer", "controller", common.ControllerName)
		os.Exit(1)
	}

	prometheusOpts := []prometheus.Option{
		prometheus.WithAddress(prometheusAddress),
		prometheus.WithAvailableBytesQuery(metricsAvailableBytesQuery),
		prometheus.WithCapacityBytesQuery(metricsCapacityBytesQuery),
		prometheus.WithAvailableInodesQuery(metricsAvailableInodesQuery),
		prometheus.WithCapacityInodesQuery(metricsCapacityInodesQuery),
	}

	metricsSource, err := prometheus.New(prometheusOpts...)
	if err != nil {
		setupLog.Error(err, "unable to create metrics source", "controller", common.ControllerName)
		os.Exit(1)
	}

	pvcFetcher, kubernetesVersion, err := newPVCFetcher(mgr.GetRESTMapper(), mgr.GetConfig(), mgr.GetClient())
	if err != nil {
		setupLog.Error(err, "unable to create PersistentVolumeClaim fetcher", "controller", common.ControllerName)
		os.Exit(1)
	}

	heartbeat := healthcheck.NewHeartbeat(interval*5, clock.RealClock{})

	// Add the periodic runner
	runner, err := periodic.New(
		periodic.WithClient(mgr.GetClient()),
		periodic.WithInterval(interval),
		periodic.WithMetricsSource(metricsSource),
		periodic.WithEventRecorder(mgr.GetEventRecorderFor(common.ControllerName)),
		periodic.WithPVCFetcher(pvcFetcher),
		periodic.WithHeartbeat(heartbeat),
		periodic.WithAutoscalerName(autoscalerName),
		periodic.WithKubernetesVersion(kubernetesVersion),
	)
	if err != nil {
		setupLog.Error(err, "unable to create periodic runner", "controller", common.ControllerName)
		os.Exit(1)
	}

	if err := mgr.Add(runner); err != nil {
		setupLog.Error(err, "unable to add periodic runner to manager", "controller", common.ControllerName)
		os.Exit(1)
	}

	// Add the offline-resize recovery controller
	offlineResizeReconciler, err := offlineresize.New(
		offlineresize.WithClient(mgr.GetClient()),
		offlineresize.WithEventRecorder(mgr.GetEventRecorderFor(offlineresize.ControllerName)),
		offlineresize.WithAutoscalerName(autoscalerName),
	)
	if err != nil {
		setupLog.Error(err, "unable to create offline-resize reconciler", "controller", offlineresize.ControllerName)
		os.Exit(1)
	}

	if err := offlineResizeReconciler.SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "unable to set up offline-resize reconciler with manager", "controller", offlineresize.ControllerName)
		os.Exit(1)
	}

	if os.Getenv("ENABLE_WEBHOOKS") != "false" {
		if err = (&v1alpha1.PersistentVolumeClaimAutoscaler{}).SetupWebhookWithManager(mgr); err != nil {
			setupLog.Error(err, "unable to create webhook", "controller", common.ControllerName)
			os.Exit(1)
		}

		podMutator := podwebhook.NewMutator(mgr.GetClient(), admission.NewDecoder(mgr.GetScheme()), autoscalerName)
		if err = podMutator.SetupWebhookWithManager(mgr); err != nil {
			setupLog.Error(err, "unable to create webhook", "webhook", "pod")
			os.Exit(1)
		}
	}
	//+kubebuilder:scaffold:builder

	if err := mgr.AddHealthzCheck("healthz", heartbeat.Check); err != nil {
		setupLog.Error(err, "unable to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		setupLog.Error(err, "unable to set up ready check")
		os.Exit(1)
	}

	setupLog.Info("starting manager")

	if err := mgr.Start(ctx); err != nil {
		setupLog.Error(err, "problem running manager")
		os.Exit(1)
	}
}

func newPVCFetcher(restMapper meta.RESTMapper, config *rest.Config, c client.Client) (pvcfetcher.Fetcher, string, error) {
	scalesClient, kubernetesVersion, err := newScalesClient(restMapper, config)
	if err != nil {
		return nil, "", fmt.Errorf("unable to create scales client: %w", err)
	}

	selectorFetcher, err := selectorfetcher.New(
		selectorfetcher.WithRESTMapper(restMapper),
		selectorfetcher.WithScaleClient(scalesClient),
	)
	if err != nil {
		return nil, "", fmt.Errorf("unable to create selector fetcher: %w", err)
	}

	fetcher, err := pvcfetcher.New(
		pvcfetcher.WithClient(c),
		pvcfetcher.WithSelectorFetcher(selectorFetcher),
	)
	if err != nil {
		return nil, "", err
	}

	return fetcher, kubernetesVersion, nil
}

func newScalesClient(restMapper meta.RESTMapper, config *rest.Config) (scaleclient.ScalesGetter, string, error) {
	clientSet, err := clientset.NewForConfig(config)
	if err != nil {
		return nil, "", fmt.Errorf("failed to create new clientset: %w", err)
	}

	serverVersion, err := clientSet.Discovery().ServerVersion()
	if err != nil {
		return nil, "", fmt.Errorf("failed to discover Kubernetes server version: %w", err)
	}

	// we don't use cached discovery because DiscoveryScaleKindResolver does its own caching,
	// so we want to re-fetch every time when we actually ask for it
	scaleKindResolver := scaleclient.NewDiscoveryScaleKindResolver(clientSet.Discovery())
	scaleClient, err := scaleclient.NewForConfig(config, restMapper, dynamic.LegacyAPIPathResolverFunc, scaleKindResolver)
	if err != nil {
		return nil, "", fmt.Errorf("failed to create new scale client: %w", err)
	}

	return scaleClient, serverVersion.GitVersion, nil
}
