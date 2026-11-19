// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors
package mysql

import (
	"context"
	"encoding/json"
	"github.com/KarakoramDev/Karakoram/internal/agentapi"
	"github.com/KarakoramDev/Karakoram/internal/engine"
	"github.com/KarakoramDev/Karakoram/internal/engine/mysql/myspec"
	"github.com/KarakoramDev/Karakoram/internal/engine/nativeartifacts"
	"github.com/KarakoramDev/Karakoram/internal/infra"
	"path"
	"slices"
	"strings"
)

// PrepareCommands verifies and installs the locked server and matching backup tools.
func PrepareCommands(version, owner string) ([]string, error) {
	return New(Options{}).prepareCommands(version, owner)
}
func (p *Core) prepareCommands(version, owner string) ([]string, error) {
	server, backup, err := p.artifactPins(version)
	if err != nil {
		return nil, err
	}
	commands := []string{"sudo apt-get update && sudo apt-get install -y ca-certificates curl python3 xz-utils libaio1t64 libnuma1 libev4t64 libtirpc3t64"}
	if p.Name() == "pxc" {
		commands[0] += " socat openssl"
	}
	for _, name := range []string{server, backup} {
		a, e := nativeartifacts.Get(name)
		if e != nil {
			return nil, e
		}
		u, e := nativeartifacts.ResolveURL(a)
		if e != nil {
			return nil, e
		}
		commands = append(commands, nativeartifacts.PrepareCommands(a, u, artifactRoot(a), owner)...)
	}
	return commands, nil
}
func artifactRoot(a nativeartifacts.Artifact) string {
	// Percona catalog keys already include the pinned release.
	return "/opt/karakoram/" + a.Name
}
func artifactDir(name string) (string, error) {
	a, err := nativeartifacts.Get(name)
	if err != nil {
		return "", err
	}
	top := strings.TrimSuffix(strings.TrimSuffix(a.File, ".tar.gz"), ".tar.xz")
	return path.Join(artifactRoot(a), top), nil
}
func (p *Core) runtimeSpec(rc *engine.Context, m *member) (infra.RuntimeSpec, error) {
	prepare, err := p.prepareCommands(m.Version, rc.Backend.Layout().User)
	if err != nil {
		return infra.RuntimeSpec{}, err
	}
	if m.Role == "proxy" {
		a, e := nativeartifacts.Get("proxysql")
		if e != nil {
			return infra.RuntimeSpec{}, e
		}
		u, e := nativeartifacts.ResolveURL(a)
		if e != nil {
			return infra.RuntimeSpec{}, e
		}
		prepare = []string{"sudo apt-get update && sudo apt-get install -y ca-certificates curl", "printf '#!/bin/sh\\nexit 101\\n' | sudo tee /usr/sbin/policy-rc.d >/dev/null && sudo chmod 0755 /usr/sbin/policy-rc.d"}
		prepare = append(prepare, nativeartifacts.PrepareCommands(a, u, "/opt/karakoram", rc.Backend.Layout().User)...)
		prepare = append(prepare, "if [ -d /run/systemd/system ]; then sudo systemctl disable --now proxysql.service && sudo systemctl mask proxysql.service; fi")
	}
	ports := []infra.Port{{Port: 3306, Protocol: "tcp"}, {Port: 9443, Protocol: "tcp"}}
	if p.Name() == "pxc" && m.Role == "data" {
		ports = append(ports, infra.Port{Port: myspec.PortGalera, Protocol: "tcp"}, infra.Port{Port: myspec.PortGalera, Protocol: "udp"}, infra.Port{Port: myspec.PortGaleraIST, Protocol: "tcp"}, infra.Port{Port: myspec.PortGaleraSST, Protocol: "tcp"})
	}
	o, err := ParseOptions(rc.Cluster.Spec.EngineOptions)
	if err != nil {
		return infra.RuntimeSpec{}, err
	}
	if m.Role == "proxy" && o.Proxy.ReaderPort {
		ports = append(ports, infra.Port{Port: 3307, Protocol: "tcp"})
	}
	agentURL := rc.AgentURL
	if agentURL == "" {
		agentURL = p.options.ControlPlaneURL
	}
	runtime := engine.AgentRuntime{Cluster: rc.Cluster.Name, Member: m.Name, Engine: "mysql", Volume: m.Volume, AgentURL: agentURL, InternalCAPEM: p.options.InternalCAPEM, Ports: ports, Prepare: prepare}
	// Agent transport readiness is independent of GR quorum and clone completion.
	spec := runtime.Spec(rc.Backend.Layout())
	if m.Role == "proxy" {
		spec.Env["KARAKORAM_PROXY_SERVING_PROBE"] = "1"
	}
	return spec, nil
}

func mysqlListenHost(rc *engine.Context) string {
	if !slices.Contains(rc.AgentConfigCapabilities, agentapi.ConfigCapabilityMySQLListenHost) {
		return ""
	}
	if rc.Backend.Layout().PrivateAddressFamily == infra.AddressFamilyIPv4 {
		return "0.0.0.0"
	}
	return "::"
}

func (p *Core) MemberConfig(ctx context.Context, rc *engine.Context, name string) (agentapi.MemberConfig, error) {
	s, err := load(rc.Cluster)
	if err != nil {
		return agentapi.MemberConfig{}, err
	}
	m := s.find(name)
	if m == nil {
		return agentapi.MemberConfig{}, engine.ErrNotFound
	}
	revision, revisionErr := accessRevision(ctx, rc)
	if revisionErr != nil {
		return agentapi.MemberConfig{}, revisionErr
	}
	configVersion := max(m.ConfigVersion, revision)
	o, err := ParseOptions(rc.Cluster.Spec.EngineOptions)
	if err != nil {
		return agentapi.MemberConfig{}, err
	}
	get := func(key string) string {
		if err != nil {
			return ""
		}
		var b []byte
		b, err = secret(ctx, rc, key)
		return string(b)
	}
	cert := func(kind string) *myspec.Certificate {
		return &myspec.Certificate{CertPEM: get("tls/" + kind + "/" + name + ".crt"), KeyPEM: get("tls/" + kind + "/" + name + ".key")}
	}
	credential := func(name string) myspec.Credentials {
		return myspec.Credentials{Username: name, Password: get("users/" + name)}
	}
	version := m.Version
	if version == "" {
		version = rc.Cluster.Spec.Version
	}
	server, backup, e := p.artifactPins(version)
	if e != nil {
		return agentapi.MemberConfig{}, e
	}
	serverDir, e := artifactDir(server)
	if e != nil {
		return agentapi.MemberConfig{}, e
	}
	backupDir, e := artifactDir(backup)
	if e != nil {
		return agentapi.MemberConfig{}, e
	}
	ram := m.Resources.MinRAM
	if ram <= 0 {
		ram = rc.Cluster.Spec.Components.Engine.Resources.MinRAM
	}
	// Leave a fixed floor for mysqld's non-pool allocations, the agent and
	// concurrent physical-backup processes, including on 1 GiB singletons.
	memory := int64(ram * float64(1<<30))
	buffer := max(int64(128<<20), min(memory/2, memory-(768<<20)))
	// Small clustered data members also share their budget with replication.
	if m.Role == "data" && (s.Topology == "group" || s.Topology == "cluster") && memory <= 2<<30 {
		buffer = min(buffer, int64(768<<20))
	}
	o.Parameters = memberParameters(m, o.Parameters)
	sp := myspec.Spec{Member: name, Role: m.Role, Topology: s.Topology, Ordinal: m.Index, Version: version, ServerDir: serverDir, XtraBackupDir: backupDir, BufferPoolBytes: buffer, MaxConnections: 200, Parameters: o.Parameters, CAPEM: get("tls/ca.crt"), ServerCert: cert("servers"), Superuser: credential("root"), Agent: credential("kk_agent"), Replication: credential("kk_repl"), Monitor: credential("kk_monitor"), BackupUser: credential("kk_backup"), AllowInitialize: m.Role == "data" && !m.Initialized && !m.CloneReplacesData && !s.Formation.reforming()}
	sp.Encrypted = m.Role == "data" && rc.Cluster.Spec.Encryption != nil
	sp.ListenHost = mysqlListenHost(rc)
	sp.SlowShutdown = m.SlowShutdown
	sp.Admin = credential("admin")
	for _, peer := range s.data() {
		sp.Peers = append(sp.Peers, myspec.Peer{Name: peer.Name, Host: peer.Name, Port: 3306})
	}
	desired := []string{"mysqld"}
	if m.Role == "data" && s.Topology == "group" {
		g := &myspec.GroupReplication{GroupName: s.Formation.GroupName, FormationEpoch: s.Formation.FormationEpoch, Seeds: sp.Peers, Consistency: o.GroupReplication.Consistency, UnreachableMajorityTimeoutSeconds: o.GroupReplication.UnreachableMajorityTimeout, AutorejoinTries: 3, MemberWeight: 50}
		g.Bootstrap = name == s.Formation.Seed && s.Formation.State == "bootstrapping" && (s.Formation.Adopting || s.Formation.reforming() || !m.Initialized)
		// The seed can be formed while restored followers still await cloning.
		// Destructive permission belongs to that member's outstanding receipt.
		if m.CloneReplacesData && !m.Initialized && !m.CloneDone && m.Clone != nil {
			g.Reclone, g.RecloneReceipt = true, m.Clone.Receipt
		}
		if name != s.Formation.Seed && !m.Initialized {
			for _, peer := range s.data() {
				st, e := donorStatus(ctx, rc, peer)
				if e == nil && onlinePrimary(st) {
					g.CloneDonor = &myspec.Peer{Name: peer.Name, Host: peer.Name, Port: 3306}
					break
				}
			}
		}
		sp.GroupReplication = g
	}
	if m.Role == "data" && s.Topology == "cluster" {
		g := &myspec.Galera{ClusterName: s.Formation.GroupName, FormationEpoch: s.Formation.FormationEpoch, GaleraPort: myspec.PortGalera, ISTPort: myspec.PortGaleraIST, SSTPort: myspec.PortGaleraSST, GCacheSize: "128M"}
		g.RestoreFence, g.SSTDonor = s.RestoreGTIDFence != "" || m.GaleraJoinFence, m.GaleraSSTDonor
		if g.SSTDonor != "" {
			donor := s.find(g.SSTDonor)
			if donor == nil {
				return agentapi.MemberConfig{}, engine.ErrUnavailable
			}
			if err := donorRuntimePresent(ctx, rc, donor); err != nil {
				return agentapi.MemberConfig{}, err
			}
		}
		if slices.Contains(rc.AgentConfigCapabilities, agentapi.ConfigCapabilityGaleraListenHost) {
			g.ListenHost = "::"
			if rc.Backend.Layout().PrivateAddressFamily == infra.AddressFamilyIPv4 {
				g.ListenHost = "0.0.0.0"
			}
		}
		g.TrafficCert = &myspec.Certificate{CertPEM: get(galeraTrafficBase + ".crt"), KeyPEM: get(galeraTrafficBase + ".key")}
		g.TrafficCAPEM = get(galeraTrafficCA + ".crt")
		// Retirement still reloads the stopped member's local identity. Keep
		// that entry in its own config, but not in other members' join peers.
		for _, peer := range s.data() {
			if !peer.Removing || peer.Name == name {
				if peer.Name != name && peer.ServiceID != "" {
					absent, err := infra.ConfirmServiceAbsent(ctx, rc.Backend, peer.Name, peer.ServiceID)
					if err != nil {
						return agentapi.MemberConfig{}, err
					}
					if absent {
						continue
					}
				}
				g.Peers = append(g.Peers, myspec.Peer{Name: peer.Name, Host: peer.Name, Port: myspec.PortGalera})
			}
		}
		g.Bootstrap = name == s.Formation.Seed && s.Formation.State == "bootstrapping"
		if name == s.Formation.Seed {
			g.StartPosition = s.Formation.StartPosition
		}
		sp.Galera = g
		// A joined receipt is current-formation Synced evidence, not a GTID
		// mapping certificate. Release only the next unjoined identity while
		// leaving already joined members running through ordinary restarts.
		if !pxcJoinAllowed(s, m) {
			desired = []string{}
		}
	}
	if m.Role == "proxy" {
		desired = []string{"proxysql"}
		sp.Proxy = &myspec.Proxy{Monitor: credential("kk_monitor"), Admin: credential("kk_proxy_admin"), ReadWriteSplit: o.Proxy.ReadWriteSplit, ReaderPort: o.Proxy.ReaderPort, MaxConnections: 200}
		if s.Topology == "cluster" {
			sp.Proxy.Mode = "galera"
		}
		for _, peer := range s.data() {
			if peer.Stage == "joined" && !peer.Removing && !peer.ConfirmedVolumeLost && !peer.ProxyDraining && !pxcJoinRoutingFenced(s, peer) {
				sp.Proxy.Backends = append(sp.Proxy.Backends, myspec.Peer{Name: peer.Name, Host: peer.Name, Port: 3306})
			}
		}
		if len(sp.Proxy.Backends) == 0 && s.Topology == "cluster" {
			bs, e := loadBackupState(rc.Cluster)
			if e != nil {
				return agentapi.MemberConfig{}, e
			}
			seed := s.find(s.Formation.Seed)
			// Restore and formation certification can temporarily have no joined
			// backend. Keep a stopped proxy's image valid using only its admitted
			// initialized seed; monitoring, not this candidate, proves readiness.
			restoreOwned := bs.RestoreOperation != nil && restoreOperation(bs.RestoreOperation)
			certification := s.Formation.GTIDCertification
			formationOwned := certification != nil && certification.Owner != "" && certification.Owner == s.RestoreGTIDFence
			if seed != nil && seed.Role == "data" && seed.ServiceID != "" &&
				seed.Initialized && seed.Stage == "deployed" && !seed.Removing && !pxcJoinRoutingFenced(s, seed) &&
				(restoreOwned || formationOwned && !seed.Offline) {
				sp.Proxy.Backends = append(sp.Proxy.Backends, myspec.Peer{Name: seed.Name, Host: seed.Name, Port: 3306})
			}
		}
		users, e := p.proxyUsers(ctx, rc)
		if e != nil {
			return agentapi.MemberConfig{}, e
		}
		sp.Proxy.Users = users
	}
	if m.Role == "data" && rc.Cluster.Spec.Backup.Storage != "" {
		bs, e := loadBackupState(rc.Cluster)
		if e != nil {
			return agentapi.MemberConfig{}, e
		}
		storage, e := p.backupStorage(ctx, rc, "", rc.Cluster.Ref().Namespace)
		if e != nil {
			return agentapi.MemberConfig{}, e
		}
		repo, e := repository(storage, repoPrefix(storage, rc.Cluster, s, bs.Generation))
		if e != nil {
			return agentapi.MemberConfig{}, e
		}
		activeRepository := bs.RestoreOperation == nil
		if bs.RestoreOperation != nil {
			var cp backupCheckpoint
			if e := json.Unmarshal(bs.RestoreOperation.Checkpoint, &cp); e != nil {
				return agentapi.MemberConfig{}, e
			}
			activeRepository = cp.Step == "activate" && cp.Generation == bs.Generation
		}
		enabled := rc.Cluster.Spec.Backup.PITR.Enabled && activeRepository && s.RestoreGTIDFence == "" && !m.GaleraJoinFence && (rc.Cluster.Spec.DataSource == nil || bs.CloneComplete)
		sp.Backup = &myspec.Backup{Repository: repo, Binlog: myspec.Binlog{Enabled: enabled, RotateIntervalSeconds: o.Binlog.ArchiveInterval, ExpireSeconds: o.Binlog.ExpireSeconds}}
	}
	if m.Offline || m.ConfirmedVolumeLost {
		desired = []string{}
	}
	if m.Role == "proxy" && s.RestoreGTIDFence != "" {
		desired = []string{}
	}
	agentCert := cert("agents")
	if err != nil {
		return agentapi.MemberConfig{}, err
	}
	var memberEncryption *agentapi.EncryptionConfig
	if m.Role == "data" && rc.Cluster.Spec.Encryption != nil {
		if rc.Encryption == nil {
			return agentapi.MemberConfig{}, engine.Invalid("encryption configuration source unavailable")
		}
		memberEncryption, err = rc.Encryption.MemberEncryption(ctx, rc.Cluster)
		if err != nil {
			return agentapi.MemberConfig{}, err
		}
		if memberEncryption == nil {
			return agentapi.MemberConfig{}, engine.Invalid("encryption configuration unavailable")
		}
	}
	raw, err := json.Marshal(sp)
	if err != nil {
		return agentapi.MemberConfig{}, err
	}
	var volume *agentapi.VolumeIdentity
	if m.Role == "data" && m.VolumeID != "" {
		volume = &agentapi.VolumeIdentity{ClusterUID: s.UID, Member: m.Name, Volume: m.Volume, VolumeID: m.VolumeID, Initialized: m.Initialized}
	}
	return agentapi.MemberConfig{ResolutionTombstonesPresent: true, ResolutionTombstones: resolutionTombstoneHosts(s, m), Cluster: rc.Cluster.Name, Member: name, Engine: "mysql", EngineSpec: raw, Role: m.Role, Port: 3306, EngineVersion: version, ConfigVersion: configVersion, DesiredProcesses: desired, Volume: volume, Encryption: memberEncryption, AgentTLS: agentapi.Certificate{CertPEM: agentCert.CertPEM, KeyPEM: agentCert.KeyPEM}}, nil
}

func (*Core) RequiresFreshMemberConfig(_ context.Context, rc *engine.Context, name string) (bool, error) {
	s, err := load(rc.Cluster)
	if err != nil {
		return true, err
	}
	m := s.find(name)
	// An initializing GR member chooses a clone donor from live native status.
	return m == nil || m.Role == "data" && s.Topology == "group" && !m.Initialized, nil
}

// MemberConfigNoticeContent uses only persisted configuration inputs. Initial
// GR donor selection needs native evidence and deliberately remains conservative.
func (p *Core) MemberConfigNoticeContent(ctx context.Context, rc *engine.Context, name string) (string, error) {
	fresh, err := p.RequiresFreshMemberConfig(ctx, rc, name)
	if err != nil || fresh {
		return "", err
	}
	canonical := *rc
	canonical.AgentConfigCapabilities = nil
	cfg, err := p.MemberConfig(ctx, &canonical, name)
	if err != nil {
		return "", err
	}
	return engine.MemberConfigContentRevision(cfg)
}
