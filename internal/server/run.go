// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package server

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"errors"
	"github.com/KarakoramDev/Karakoram/internal/agentpush"
	"github.com/KarakoramDev/Karakoram/internal/agentrollout"
	"github.com/KarakoramDev/Karakoram/internal/auth"
	"github.com/KarakoramDev/Karakoram/internal/certificates"
	"github.com/KarakoramDev/Karakoram/internal/cpbackup"
	"github.com/KarakoramDev/Karakoram/internal/datamcp/companion"
	"github.com/KarakoramDev/Karakoram/internal/domain"
	"github.com/KarakoramDev/Karakoram/internal/drills"
	"github.com/KarakoramDev/Karakoram/internal/engine"
	"github.com/KarakoramDev/Karakoram/internal/engine/openbao"
	"github.com/KarakoramDev/Karakoram/internal/events"
	"github.com/KarakoramDev/Karakoram/internal/infra"
	"github.com/KarakoramDev/Karakoram/internal/monitoring"
	"github.com/KarakoramDev/Karakoram/internal/namespaces"
	"github.com/KarakoramDev/Karakoram/internal/notify"
	"github.com/KarakoramDev/Karakoram/internal/oauth"
	"github.com/KarakoramDev/Karakoram/internal/orphanvolumes"
	"github.com/KarakoramDev/Karakoram/internal/pgbinding"
	"github.com/KarakoramDev/Karakoram/internal/rbac"
	"github.com/KarakoramDev/Karakoram/internal/reconciler"
	"github.com/KarakoramDev/Karakoram/internal/scheduler"
	"github.com/KarakoramDev/Karakoram/internal/secrets"
	"github.com/KarakoramDev/Karakoram/internal/store"
	"github.com/KarakoramDev/Karakoram/internal/version"
	"log/slog"
	"net"
	"net/http"
	"os"
	"sync"
	"time"
)

// Run opens sealed persistence, initializes PKI/auth, then runs both listeners and controllers.
// Cancellation gracefully stops HTTP traffic before closing the database.
func Run(ctx context.Context, c Config, logger *slog.Logger) error {
	ctx = infra.WithRequestCaller(ctx, infra.CallerController)
	if err := c.Validate(); err != nil {
		return err
	}
	if logger == nil {
		logger = slog.Default()
	}
	if err := os.MkdirAll(c.DataDir, 0700); err != nil {
		return err
	}
	sealer, err := secrets.FromEnv()
	if err != nil {
		return err
	}
	st, err := openState(ctx, c.DatabasePath(), sealer, logger, 5*time.Second)
	if err != nil {
		return err
	}
	defer st.Close()
	if _, err := st.EnsureInstallationID(ctx); err != nil {
		return err
	}
	a, err := auth.New(auth.Options{Store: st, Sealer: sealer, Issuer: c.PublicURL, PublicURL: c.PublicURL, SecureCookies: len(c.PublicURL) >= 8 && c.PublicURL[:8] == "https://", Logger: logger})
	if err != nil {
		return err
	}
	if c.RecoveryPassword != "" {
		if _, err = a.RecoverAdmin(ctx, c.RecoveryAccount, c.RecoveryPassword, os.Getenv("KARAKORAM_MASTER_KEY")); err != nil {
			return err
		}
	} else {
		generated, err := a.Bootstrap(ctx, c.AdminPassword)
		if err != nil {
			return err
		}
		if generated != "" {
			logger.Warn("Initial Karakoram administrator password; change it after login", "password", generated)
		}
	}
	policy, err := rbac.New(st)
	if err != nil {
		return err
	}
	relayHostname := envDefault("KARAKORAM_RELAY_HOSTNAME", namespaces.RelayHostname(c.Hostname))
	tlsConfig, ca, err := internalTLS(ctx, st, sealer, c.Hostname, relayHostname)
	if err != nil {
		return err
	}
	backends, err := backendRegistry(c)
	if err != nil {
		return err
	}
	target, err := c.defaultTarget(backends)
	if err != nil {
		return err
	}
	backend, err := backends.New(target)
	if err != nil {
		return err
	}
	logTokenCapability(ctx, logger, backend)
	var bindingServer *Server
	bindings := pgbinding.New(pgbinding.Options{Store: st, Source: func(ctx context.Context, ref domain.ClusterRef) (*engine.Context, pgbinding.Access, error) {
		if bindingServer == nil {
			return nil, nil, engine.ErrUnavailable
		}
		return bindingServer.bindingSource(ctx, ref)
	}, Trigger: func(ref domain.ClusterRef) {
		if bindingServer != nil && bindingServer.Trigger != nil {
			bindingServer.Trigger.Trigger(ref)
		}
	}})
	providers := engineProviders(engineOptions{ControlPlaneURL: c.AdvertiseURL, InternalCAPEM: ca, Store: st, Logger: logger, Bindings: bindings, MySQLAutoReplaceLostVolumes: c.MySQLAutoReplaceLostVolumes, Targets: func(ctx context.Context, ref domain.ClusterRef) (openbao.Target, error) {
		if bindingServer == nil {
			return openbao.Target{}, engine.ErrUnavailable
		}
		return bindingServer.openbaoConnectionTarget(ctx, ref)
	}})
	registry, err := engine.NewRegistry(providers...)
	if err != nil {
		return err
	}
	hub := events.NewHub(128)
	recorder := events.NewRecorder(st, hub)
	companionController := &companion.Controller{Registry: registry, InternalCAPEM: ca}
	relayTargets := func(c *domain.Cluster) []string {
		p, err := registry.Get(c.Spec.Provider)
		if err != nil {
			return nil
		}
		targets := companionController.RelayTargets(c)
		if p, ok := p.(engine.RelayTargeter); ok {
			targets = append(targets, p.RelayTargets(c)...)
		}
		return targets
	}
	namespaceRegistry, err := namespaces.New(ctx, namespaces.Options{Store: st, DefaultBackend: backend, Backends: backends, DefaultTarget: target, PublicURL: c.PublicURL, AdvertiseURL: c.AdvertiseURL, RelayHostname: relayHostname, Events: recorder, Logger: logger, RelayTargets: relayTargets})
	if err != nil {
		return err
	}
	defer namespaceRegistry.Close()
	push := agentpush.NewStore(nil)
	dialer := NewAgentDialer(st, namespaceRegistry, push)
	defer dialer.Close()
	// Generate provenance once, before either the observer or API starts.
	rc := engine.Context{Namespace: domain.DefaultNamespace, AgentURL: c.AdvertiseURL, Backend: backend, Secrets: st, Store: st, Events: recorder, Agents: dialer, Artifact: engine.ExecutableArtifact{}, Logger: logger, Clock: engine.RealClock{}, ObservationEpoch: rand.Text()}
	rc.Encryption = st
	manager, err := reconciler.New(reconciler.Options{Store: st, Registry: registry, Namespaces: namespaceRegistry, Context: rc, Companion: companionController, AgentPush: push})
	if err != nil {
		return err
	}
	push.OnIdentityChange(func(key agentpush.MemberKey) {
		if backend, err := namespaceRegistry.Backend(key.Namespace); err == nil {
			if snapshots, ok := backend.(infra.PlatformSnapshotter); ok {
				snapshots.PlatformSnapshot().Invalidate()
			}
		}
		manager.Trigger(domain.ClusterRef{Namespace: key.Namespace, Name: key.Cluster})
	})
	schedules, err := scheduler.New(scheduler.Options{Store: st, Registry: registry, Trigger: manager, Events: recorder, Logger: logger})
	if err != nil {
		return err
	}
	janitor := orphanvolumes.New(orphanvolumes.Options{Store: st, Namespaces: namespaceRegistry, Events: recorder, Logger: logger, Now: time.Now})
	var vocabulary []domain.MetricDescriptor
	for _, p := range providers {
		if p, ok := p.(engine.MetricsCatalog); ok {
			vocabulary = append(vocabulary, p.Metrics()...)
		}
	}
	collector := monitoring.New(monitoring.Options{Store: st, Dialer: dialer, Logger: logger, Vocabulary: vocabulary, Targets: func(ctx context.Context) ([]monitoring.Target, error) {
		clusters, err := st.ListClusters(ctx, "")
		if err != nil {
			var damaged *store.ClusterDataError
			if !errors.As(err, &damaged) {
				return nil, err
			}
			logger.Error("isolating unreadable clusters from monitoring", "error", err)
		}
		out := []monitoring.Target{}
		for _, c := range clusters {
			if !c.Spec.Monitoring.Enabled {
				continue
			}
			for _, m := range c.Status.Members {
				out = append(out, monitoring.Target{Namespace: domain.NormalizedNamespace(c.Namespace), Cluster: c.Name, Member: m.Name})
			}
		}
		return out, nil
	}})
	var oauthServer *oauth.Service
	if c.OAuth == "on" {
		oauthServer = oauth.New(oauth.Options{Store: st, Auth: a, PublicURL: c.PublicURL, DCR: c.OAuthDCR == "on", ClientHosts: c.OAuthClientHosts})
	}
	server, err := New(Options{Store: st, AgentPush: push, Auth: a, RBAC: policy, Registry: registry, Backends: backends, Namespaces: namespaceRegistry, RelayHandler: namespaceRegistry.Hub.Handler(), Context: rc, Trigger: manager, Hub: hub, Monitoring: collector, PublicURL: c.PublicURL, Logger: logger, MCPMode: c.MCP, MCPOutputSchemas: c.MCPOutputSchemas, MCPSealer: sealer, OAuth: oauthServer, Bindings: bindings})
	if err != nil {
		return err
	}
	defer server.Close()
	bindingServer = server
	drillController, err := drills.New(drills.Options{Store: st, Create: server.createDrillTarget, Delete: server.deleteDrillTarget, Clock: rc.Clock, Logger: logger, Record: recorder.Record})
	if err != nil {
		return err
	}
	publicListener, err := net.Listen("tcp", c.PublicListen)
	if err != nil {
		return err
	}
	defer publicListener.Close()
	internalListener, err := net.Listen("tcp", c.InternalListen)
	if err != nil {
		return err
	}
	defer internalListener.Close()
	public := &http.Server{Handler: server.Handler(), ReadHeaderTimeout: 10 * time.Second, ReadTimeout: 30 * time.Second, IdleTimeout: 60 * time.Second, MaxHeaderBytes: 32 << 10}
	internal := &http.Server{Handler: server.InternalHandler(), ReadHeaderTimeout: 10 * time.Second, ReadTimeout: 30 * time.Second, WriteTimeout: 30 * time.Second, IdleTimeout: 60 * time.Second, MaxHeaderBytes: 8 << 10, TLSConfig: tlsConfig}
	child, cancel := context.WithCancel(ctx)
	defer cancel()
	public.BaseContext = func(net.Listener) context.Context { return child }
	internal.BaseContext = func(net.Listener) context.Context { return child }
	runners := []func() error{
		func() error { return public.Serve(publicListener) },
		func() error { return internal.Serve(tls.NewListener(internalListener, tlsConfig)) },
		func() error { return internal.Serve(tls.NewListener(namespaceRegistry.Hub.Listener(), tlsConfig)) },
		func() error { return namespaceRegistry.Run(child) },
		func() error {
			push.Run(child)
			return nil
		},
		func() error { return manager.Run(child) },
		func() error { return schedules.Run(child) },
		func() error { return drillController.Run(child) },
		func() error {
			return agentrollout.New(agentrollout.Options{Store: st, Registry: registry, Trigger: manager, Hub: hub, Logger: logger}).Run(child)
		},
		func() error { return notify.New(notify.Options{Store: st, Hub: hub}).Run(child) },
		func() error {
			return certificates.New(certificates.Options{Store: st, Hub: hub, Logger: logger}).Run(child)
		},
		func() error {
			return cpbackup.New(cpbackup.Options{Store: st, Sealer: sealer, DataDir: c.DataDir, Events: recorder, Version: version.Version, Commit: version.Commit, Logger: logger}).Run(child)
		},
		func() error { return janitor.Run(child) },
		func() error { return collector.Run(child) },
		func() error { return server.runIdempotencyPurge(child) },
	}
	// Every runner can report once without blocking shutdown.
	results := make(chan error, len(runners))
	var workers sync.WaitGroup
	for _, run := range runners {
		workers.Add(1)
		go func() { defer workers.Done(); results <- run() }()
	}
	logger.Info("Karakoram server listening", "public", c.PublicListen, "internal", c.InternalListen)
	var runErr error
	select {
	case <-ctx.Done():
	case runErr = <-results:
	}
	cancel()
	shutdown, stop := context.WithTimeout(context.Background(), 15*time.Second)
	defer stop()
	_ = public.Shutdown(shutdown)
	_ = internal.Shutdown(shutdown)
	_ = public.Close()
	_ = internal.Close()
	_ = namespaceRegistry.Close()
	workers.Wait()
	if errors.Is(runErr, http.ErrServerClosed) || errors.Is(runErr, context.Canceled) {
		return nil
	}
	return runErr
}

// openState retries without replacing authoritative state. In particular,
// SQLite's read-only fallback must be reopened after write access is restored.
func openState(ctx context.Context, path string, sealer *secrets.Sealer, logger *slog.Logger, retryInterval time.Duration) (*store.Store, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		st, err := store.Open(path, sealer)
		if err == nil {
			return st, nil
		}
		logger.Error("Control-plane state unavailable; startup remains unready and will retry without replacing state", "error", err)
		timer := time.NewTimer(retryInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
}

// logTokenCapability reports, without blocking startup, whether the Zerops
// token is in sudo mode. Karakoram works either way; sudo is not recommended.
func logTokenCapability(ctx context.Context, logger *slog.Logger, backend infra.Backend) {
	probeBackend, ok := backend.(interface {
		SudoMode(context.Context) (bool, error)
	})
	if !ok {
		return
	}
	go func() {
		probe, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
		sudo, err := probeBackend.SudoMode(probe)
		switch {
		case err != nil:
			logger.Info("Zerops token capability check unavailable", "error", err.Error())
		case sudo:
			logger.Info("Zerops token is in sudo mode; Karakoram does not need it and a token without sudo mode is recommended")
		default:
			logger.Info("Zerops token is not in sudo mode; sensitive variables are masked and Karakoram does not need to read them")
		}
	}()
}
