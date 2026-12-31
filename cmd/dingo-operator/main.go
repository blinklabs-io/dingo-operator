// Copyright 2026 Blink Labs Software
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"crypto/tls"
	"flag"
	"os"
	"slices"
	"strings"
	"time"

	dingov1alpha1 "github.com/blinklabs-io/dingo-operator/api/v1alpha1"
	"github.com/blinklabs-io/dingo-operator/internal/controller"
	"github.com/blinklabs-io/dingo-operator/internal/forgestatus"
	"github.com/blinklabs-io/dingo-operator/internal/onchain"
	"github.com/blinklabs-io/dingo-operator/internal/version"
	_ "go.uber.org/automaxprocs"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	utilversion "k8s.io/apimachinery/pkg/util/version"
	k8sversion "k8s.io/apimachinery/pkg/version"
	"k8s.io/client-go/discovery"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/metrics/filters"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

var (
	scheme   = runtime.NewScheme()
	setupLog = ctrl.Log.WithName("setup")
)

func init() {
	utilRuntimeMust(clientgoscheme.AddToScheme(scheme))
	utilRuntimeMust(dingov1alpha1.AddToScheme(scheme))
}

func main() {
	var (
		metricsAddr          string
		probeAddr            string
		enableLeaderElection bool
		secureMetrics        bool
		tipStallThreshold    time.Duration
		keyNamespaces        string
		fenceNamespaces      string
	)
	flag.StringVar(
		&metricsAddr,
		"metrics-bind-address",
		":8080",
		"Address the metric endpoint binds to.",
	)
	flag.StringVar(
		&probeAddr,
		"health-probe-bind-address",
		":8081",
		"Address the probe endpoint binds to.",
	)
	flag.BoolVar(
		&enableLeaderElection,
		"leader-elect",
		false,
		"Enable leader election for controller manager.",
	)
	flag.BoolVar(
		&secureMetrics,
		"metrics-secure",
		true,
		"Serve metrics over HTTPS.",
	)
	flag.DurationVar(
		&tipStallThreshold,
		"tip-stall-threshold",
		10*time.Minute,
		"How long a node's tip slot may stay unchanged before "+
			"LedgerPipelineHealthy reports TipNotAdvancing. 0 disables.",
	)
	flag.StringVar(
		&keyNamespaces,
		"key-namespaces",
		"",
		"Comma-separated namespaces of block-producer key Secrets. When "+
			"set, the operator watches Secret metadata there (it needs list "+
			"and watch on Secrets in each) so a delivered key bundle applies "+
			"at once; unset, it applies on the periodic requeue.",
	)
	flag.StringVar(
		&fenceNamespaces,
		"forger-fence-namespaces",
		"",
		"Comma-separated namespaces trusted to fence each other. When two "+
			"block producers of one pool are in namespaces that are both "+
			"listed, the newer is refused and scaled to zero as within one "+
			"namespace. Across unlisted namespaces a claim that names only "+
			"the pool ID does not stop a producer: a pool ID is public. List "+
			"only namespaces one party controls.",
	)
	opts := zap.Options{Development: false}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))
	setupLog.Info(
		"starting dingo-operator",
		"version",
		version.GetVersionString(),
	)

	watchNamespaces := splitNamespaces(keyNamespaces)
	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme: scheme,
		Cache:  controller.KeyBundleCacheOptions(watchNamespaces),
		Metrics: metricsserver.Options{
			BindAddress:    metricsAddr,
			FilterProvider: filters.WithAuthenticationAndAuthorization,
			SecureServing:  secureMetrics,
			TLSOpts: []func(*tls.Config){
				func(c *tls.Config) { c.MinVersion = tls.VersionTLS12 },
			},
		},
		HealthProbeBindAddress: probeAddr,
		LeaderElection:         enableLeaderElection,
		LeaderElectionID:       "dingo-operator.blinklabs.io",
	})
	if err != nil {
		setupLog.Error(err, "unable to start manager")
		os.Exit(1)
	}

	dc, err := discovery.NewDiscoveryClientForConfig(mgr.GetConfig())
	if err != nil {
		setupLog.Error(err, "unable to create discovery client")
		os.Exit(1)
	}
	preStopSleep, err := preStopSleepAvailable(dc)
	if err != nil {
		setupLog.Error(err, "unable to read the API server version")
		os.Exit(1)
	}

	certManager := certManagerInstalled(mgr)
	reconciler := &controller.DingoNodeReconciler{
		Client:        mgr.GetClient(),
		APIReader:     mgr.GetAPIReader(),
		Scheme:        mgr.GetScheme(),
		Recorder:      mgr.GetEventRecorder("dingonode-controller"),
		ForgeStatus:   forgestatus.NewHTTPFetcher(),
		OnChain:       onchain.NewNtCFetcher(),
		PodMonitorCRD: podMonitorInstalled(mgr),
		PreStopSleep:  preStopSleep,

		CertManagerCRD: certManager,

		TipStallThreshold: tipStallThreshold,
		WatchKeyBundles:   len(watchNamespaces) > 0,
		FenceNamespaces:   splitNamespaces(fenceNamespaces),
	}
	if err := reconciler.SetupWithManager(mgr); err != nil {
		setupLog.Error(
			err,
			"unable to create controller",
			"controller",
			"DingoNode",
		)
		os.Exit(1)
	}

	if err := (&controller.DingoClientReconciler{
		Client:         mgr.GetClient(),
		CertManagerCRD: certManager,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(
			err,
			"unable to create controller",
			"controller",
			"DingoClient",
		)
		os.Exit(1)
	}

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "unable to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		setupLog.Error(err, "unable to set up ready check")
		os.Exit(1)
	}

	setupLog.Info("starting manager")
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "problem running manager")
		os.Exit(1)
	}
}

// podMonitorInstalled reports whether the Prometheus Operator PodMonitor CRD is
// present, so the operator can create PodMonitors only when they are supported.
func podMonitorInstalled(mgr ctrl.Manager) bool {
	gk := schema.GroupKind{Group: "monitoring.coreos.com", Kind: "PodMonitor"}
	_, err := mgr.GetRESTMapper().RESTMapping(gk, "v1")
	if err != nil {
		setupLog.Info(
			"PodMonitor CRD not detected; PodMonitor creation disabled",
		)
		return false
	}
	return true
}

// certManagerInstalled reports whether cert-manager's Certificate CRD is
// present, so the operator requests certificates only when it can.
func certManagerInstalled(mgr ctrl.Manager) bool {
	gk := schema.GroupKind{Group: "cert-manager.io", Kind: "Certificate"}
	_, err := mgr.GetRESTMapper().RESTMapping(gk, "v1")
	if err != nil {
		setupLog.Info(
			"cert-manager Certificate CRD not detected; certificate " +
				"requests disabled",
		)
		return false
	}
	return true
}

// preStopSleepAvailable reports whether the API server keeps the native preStop
// sleep action. An older one drops it and leaves an empty handler that the
// pods of the StatefulSet then fail validation on. A failed read is an error,
// not "unsupported": the answer changes every relay's pod template, so a
// transient failure must not roll them.
func preStopSleepAvailable(dc discovery.ServerVersionInterface) (bool, error) {
	info, err := dc.ServerVersion()
	if err != nil {
		return false, err
	}
	if !sleepActionSupported(info) {
		setupLog.Info(
			"API server predates the preStop sleep action; "+
				"connection drain disabled",
			"version", info.GitVersion,
		)
		return false, nil
	}
	return true, nil
}

// sleepActionSupported reports whether a server version has the preStop sleep
// action on by default, which it is from Kubernetes 1.30. GitVersion is parsed
// rather than Minor, which managed distributions report as "29+".
func sleepActionSupported(info *k8sversion.Info) bool {
	v, err := utilversion.ParseGeneric(info.GitVersion)
	if err != nil {
		return false
	}
	return v.AtLeast(utilversion.MajorMinor(1, 30))
}

func utilRuntimeMust(err error) {
	if err != nil {
		setupLog.Error(err, "scheme setup failed")
		os.Exit(1)
	}
}

// splitNamespaces parses a comma-separated namespace list, dropping blanks and
// duplicates.
func splitNamespaces(list string) []string {
	var out []string
	for ns := range strings.SplitSeq(list, ",") {
		ns = strings.TrimSpace(ns)
		if ns != "" && !slices.Contains(out, ns) {
			out = append(out, ns)
		}
	}
	return out
}
