// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors
package postgres

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"slices"
	"strings"

	"github.com/KarakoramDev/Karakoram/internal/agentapi"
	"github.com/KarakoramDev/Karakoram/internal/engine"
	"github.com/KarakoramDev/Karakoram/internal/engine/nativeartifacts"
	"github.com/KarakoramDev/Karakoram/internal/engine/postgres/pgspec"
	"github.com/KarakoramDev/Karakoram/internal/infra"
)

// PrepareCommands installs only pinned native packages and suppresses distro daemons.
func PrepareCommands(version string) []string {
	m := major(version)
	bootstrap := nativeartifacts.Artifact{
		Name: "percona-release", File: "percona-release.deb",
		SHA256: "10a419065480e4cd4ad6d1036e742832203e79ff537461115361ec2f7ff62e36",
	}
	return []string{
		"sudo apt-get update && sudo apt-get install -y ca-certificates curl gnupg lsb-release",
		nativeartifacts.PrepareCommands(bootstrap, "https://repo.percona.com/apt/percona-release_latest.noble_all.deb", "", "")[0],
		fmt.Sprintf("sudo percona-release setup -y ppg-%d", m),
		// Later profile/dependency installs must not select a newer server.
		// Keep each major separate so offline upgrades can install both releases.
		fmt.Sprintf("printf 'Package: percona-postgresql-%d\\nPin: version %s\\nPin-Priority: 1001\\n' | sudo tee /etc/apt/preferences.d/karakoram-postgresql-%d >/dev/null", m, packagePins[version], m),
		"printf '#!/bin/sh\\nexit 101\\n' | sudo tee /usr/sbin/policy-rc.d >/dev/null && sudo chmod 0755 /usr/sbin/policy-rc.d && sudo apt-get install -y postgresql-common && printf 'create_main_cluster = false\\n' | sudo tee /etc/postgresql-common/createcluster.conf >/dev/null",
		fmt.Sprintf("sudo env DEBIAN_FRONTEND=noninteractive apt-get install -y percona-postgresql-%d='%s' percona-postgresql-contrib='1:293-1.noble' percona-patroni='1:4.1.5-1.noble' percona-pgbackrest='1:2.59.1-1.noble' etcd-server='1:3.5.33-1.noble' etcd-client='1:3.5.33-1.noble' python3-etcd3gw python3-psycopg2", m, packagePins[version]),
	}
}

func guardServerDowngrade(member, observed, requested string) error {
	if observed != "" && observed != requested && !upgradeAllowed(observed, requested) {
		return engine.Invalid("PostgreSQL member %s version drift: observed %s, requested %s; automatic downgrade is blocked; verify SQL versions, take a backup, and explicitly select the observed or a newer supported catalog release", member, observed, requested)
	}
	return nil
}
func (p *Core) runtimeSpec(rc *engine.Context, m *member) (infra.RuntimeSpec, error) {
	// A prepared runtime must never replace an observed newer server with the
	// older assigned release, including during an otherwise agent-only rollout.
	if m.Role == "data" {
		if err := guardServerDowngrade(m.Name, m.VersionDrift, rc.Cluster.Spec.Version); err != nil {
			return infra.RuntimeSpec{}, err
		}
		for _, observed := range rc.Cluster.Status.Members {
			if observed.Name == m.Name {
				if err := guardServerDowngrade(m.Name, observed.Version, rc.Cluster.Spec.Version); err != nil {
					return infra.RuntimeSpec{}, err
				}
			}
		}
	}
	prepare := PrepareCommands(rc.Cluster.Spec.Version)
	s, err := load(rc.Cluster)
	if err != nil {
		return infra.RuntimeSpec{}, err
	}
	if m.Role == "data" && s.Upgrade != nil && s.Upgrade.Stage != "finalize" {
		// Install the old release last: shared client wrappers stay compatible
		// until the offline upgrade switches the data directory to the new major.
		prepare = append(prepare, PrepareCommands(s.Upgrade.From)...)
	}
	if rc.Cluster.Spec.Encryption != nil {
		if err := (&Core{}).ValidateEncryption(rc.Cluster.Spec); err != nil {
			return infra.RuntimeSpec{}, err
		}
		for i := range prepare {
			prepare[i] = strings.ReplaceAll(prepare[i], "percona-pgbackrest='1:2.59.1-1.noble'", "percona-pgbackrest='1:2.60.0-1+4.7.noble'")
		}
		if major(rc.Cluster.Spec.Version) == 18 {
			// PostgreSQL 18.6.1 does not bundle pg_tde in the server package.
			// Native bootstrap/seed/restore qualification uses pg_tde SQL 2.2,
			// packaged as 1:2.2.2-1.noble with matching physical-copy/WAL tools.
			pin := qualifiedEncryption18[rc.Cluster.Spec.Version]
			prepare = append(prepare, "sudo env DEBIAN_FRONTEND=noninteractive apt-get install -y percona-pg-tde18='"+pin+"' percona-pg-tde18-client='"+pin+"'")
		}
	}
	if m.Role == "proxy" {
		a, err := nativeartifacts.Get("proxysql")
		if err != nil {
			return infra.RuntimeSpec{}, err
		}
		u, err := nativeartifacts.ResolveURL(a)
		if err != nil {
			return infra.RuntimeSpec{}, err
		}
		prepare = []string{
			"sudo apt-get update && sudo apt-get install -y ca-certificates curl",
			"printf '#!/bin/sh\\nexit 101\\n' | sudo tee /usr/sbin/policy-rc.d >/dev/null && sudo chmod 0755 /usr/sbin/policy-rc.d",
		}
		prepare = append(prepare, nativeartifacts.PrepareCommands(a, u, "/opt/karakoram", rc.Backend.Layout().User)...)
		// The package enables its systemd unit directly, bypassing policy-rc.d.
		// Only the member agent may supervise the proxy and own its listeners.
		prepare = append(prepare, "if [ -d /run/systemd/system ]; then sudo systemctl disable --now proxysql.service && sudo systemctl mask proxysql.service; fi")
	} else {
		profiles, err := p.profiles(rc.Cluster.Spec.EngineOptions, major(rc.Cluster.Spec.Version))
		if err != nil {
			return infra.RuntimeSpec{}, err
		}
		for _, profile := range profiles {
			extra, err := profile.PrepareCommands(rc.Backend.Layout(), major(rc.Cluster.Spec.Version))
			if err != nil {
				return infra.RuntimeSpec{}, err
			}
			prepare = append(prepare, extra...)
			if profile.UpgradeRules().InstallBothMajors && m.Role == "data" && s.Upgrade != nil && major(s.Upgrade.From) != major(rc.Cluster.Spec.Version) && s.Upgrade.Stage != "finalize" {
				old, err := profile.PrepareCommands(rc.Backend.Layout(), major(s.Upgrade.From))
				if err != nil {
					return infra.RuntimeSpec{}, err
				}
				prepare = append(prepare, old...)
			}
		}
	}
	if m.Role == "data" && rc.Cluster.Spec.Topology.Type == "distributed" {
		a, err := p.citusArtifact("citus", major(rc.Cluster.Spec.Version))
		if err != nil {
			return infra.RuntimeSpec{}, err
		}
		u, err := nativeartifacts.ResolveURL(a)
		if err != nil {
			return infra.RuntimeSpec{}, err
		}
		prepare = append(prepare, nativeartifacts.PrepareCommands(a, u, "/", "root")...)
	}
	ports := []infra.Port{{Port: 5432, Protocol: "tcp"}, {Port: 9443, Protocol: "tcp"}}
	if m.Role == "data" && patroniTopology(rc.Cluster.Spec.Topology.Type) {
		for _, port := range []int{8008, 2379, 2380} {
			ports = append(ports, infra.Port{Port: port, Protocol: "tcp"})
		}
	}
	o, err := p.parseOptions(rc.Cluster.Spec.EngineOptions)
	if err != nil {
		return infra.RuntimeSpec{}, err
	}
	if m.Role == "proxy" && o.Proxy.ReaderPort {
		ports = append(ports, infra.Port{Port: 5433, Protocol: "tcp"})
	}
	agentURL := rc.AgentURL
	if agentURL == "" {
		agentURL = p.options.ControlPlaneURL
	}
	runtime := engine.AgentRuntime{
		Cluster: rc.Cluster.Name, Member: m.Name, Engine: "postgres", Volume: m.Volume,
		AgentURL: agentURL, InternalCAPEM: p.options.InternalCAPEM,
		Ports: ports, Prepare: prepare,
	}
	if m.Role == "proxy" {
		runtime.ReadinessArgs = engine.StatelessReadiness(rc, m.Name, &m.NativeReadiness, "--engine=postgres", "--data-dir="+rc.Backend.Layout().DataDir(m.Volume))
	}
	spec := runtime.Spec(rc.Backend.Layout())
	if m.Role == "proxy" {
		if spec.Env == nil {
			spec.Env = make(map[string]string)
		}
		spec.Env["KARAKORAM_PROXY_SERVING_PROBE"] = "1"
	}
	return spec, nil
}

// MemberConfig renders secret-bearing configuration only for an allocated member.
func (p *Core) MemberConfig(ctx context.Context, rc *engine.Context, name string) (agentapi.MemberConfig, error) {
	return p.memberConfig(ctx, rc, name, true)
}

// MemberConfigNoticeContent tracks local generation/content without platform
// reads. Scoped listing dependencies are added by the notification transport.
func (p *Core) MemberConfigNoticeContent(ctx context.Context, rc *engine.Context, name string) (string, error) {
	canonical := *rc
	canonical.AgentConfigCapabilities = nil
	cfg, err := p.memberConfig(ctx, &canonical, name, false)
	if err != nil {
		return "", err
	}
	if cfg.Role != "proxy" {
		return engine.MemberConfigContentRevision(cfg)
	}
	raw, err := json.Marshal(struct {
		Config     *agentapi.MemberConfig
		Generation int64
	}{&cfg, rc.Cluster.Generation})
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

func (p *Core) memberConfig(ctx context.Context, rc *engine.Context, name string, validatePeers bool) (agentapi.MemberConfig, error) {
	s, err := load(rc.Cluster)
	if err != nil {
		return agentapi.MemberConfig{}, err
	}
	m := s.find(name)
	if m == nil {
		return agentapi.MemberConfig{}, engine.ErrNotFound
	}
	o, err := p.parseOptions(m.Options)
	if err != nil {
		return agentapi.MemberConfig{}, err
	}
	if m.Role == "data" && s.Rolling != nil && s.Rolling.Phase < len(s.Rolling.Phases) {
		o, err = ParseOptions(s.Rolling.Phases[s.Rolling.Phase].Options)
		if err != nil {
			return agentapi.MemberConfig{}, err
		}
	}
	get := func(k string) string {
		if err != nil {
			return ""
		}
		var b []byte
		b, err = secret(ctx, rc, k)
		return string(b)
	}
	cert := func(kind string) *pgspec.Certificate {
		return &pgspec.Certificate{CertPEM: get("tls/" + kind + "/" + name + ".crt"), KeyPEM: get("tls/" + kind + "/" + name + ".key")}
	}
	credential := func(name string) pgspec.Credentials {
		return pgspec.Credentials{Username: name, Password: get("users/" + name)}
	}
	version := m.Version
	if version == "" {
		version = rc.Cluster.Spec.Version
	}
	sp := pgspec.Spec{
		Role: m.Role, Topology: m.Topology, Flavour: "postgres",
		Scope: rc.Cluster.Name + "-" + s.UID,
		Major: major(version), BinDir: fmt.Sprintf("/usr/lib/postgresql/%d/bin", major(version)),
		Version: version, Member: name,
		Retiring: retirementTagsDesired(m),
		CAPEM:    get("tls/ca.crt"), ServerCert: cert("servers"),
	}
	sp.ListenHost = "::"
	if rc.Backend.Layout().PrivateAddressFamily == infra.AddressFamilyIPv4 {
		sp.ListenHost = "0.0.0.0"
	}
	if sp.Topology == "" {
		sp.Topology = rc.Cluster.Spec.Topology.Type
	}
	if sp.Topology == "distributed" && m.Role == "data" {
		sp.Citus = &pgspec.Citus{Group: m.Group, Database: o.citusOptions().Database}
	}
	if p.options.Flavour != nil {
		sp.Flavour = p.options.Flavour.Name()
	}
	agentCert := cert("agents")
	var runtimes map[string]infra.Service
	if targeted, ok := rc.Backend.(infra.RuntimeStateReader); ok && validatePeers && m.Role == "proxy" {
		var names []string
		for _, peer := range s.data() {
			if sp.Topology == "distributed" && peer.Group != 0 {
				continue
			}
			if !peer.Removing && peer.ServiceID != "" && (peer.Stage == "joined" || peer.Stage == "deployed" && peer.ProxyReady) {
				names = append(names, peer.Name)
			}
		}
		runtimes, err = targeted.RuntimeStates(ctx, names)
		if err != nil {
			return agentapi.MemberConfig{}, err
		}
	}
	for _, peer := range s.data() {
		if sp.Topology == "distributed" && (m.Role == "proxy" && peer.Group != 0 || m.Role == "data" && peer.Group != m.Group) {
			continue
		}
		if m.Role == "proxy" {
			// Planned and deploying identities may not have a resolvable
			// runtime yet. Publishing them can block ProxySQL's shared
			// monitor on DNS and remove an unrelated healthy writer.
			joined := peer.Stage == "joined" || peer.Stage == "deployed" && peer.ProxyReady
			if peer.Removing || !joined || peer.ServiceID == "" {
				continue
			}
			if validatePeers {
				var runtime *infra.Service
				if runtimes != nil {
					if current, ok := runtimes[peer.Name]; ok {
						runtime = &current
					}
				} else {
					runtime, err = rc.Backend.GetService(ctx, peer.Name)
					if err != nil {
						return agentapi.MemberConfig{}, err
					}
				}
				if runtime == nil || runtimes != nil && runtime.ID != peer.ServiceID ||
					runtime.Status != infra.StatusRunning && runtime.Status != infra.StatusActive {
					continue
				}
			}
		}
		etcd := ""
		if patroniTopology(sp.Topology) && peer.Group == 0 {
			etcd = "voter"
			if peer.EtcdLearner {
				etcd = "learner"
			}
		}
		sp.Peers = append(sp.Peers, pgspec.Peer{Name: peer.Name, Host: peer.Name, Etcd: etcd})
	}
	desired := []string{"postgres"}
	if m.Role == "data" {
		sp.Superuser = credential("postgres")
		sp.LocalPeerAuth = slices.Contains(rc.AgentConfigCapabilities, agentapi.ConfigCapabilityPostgresLocalPeer)
		if slices.Contains(rc.AgentConfigCapabilities, agentapi.ConfigCapabilityPostgresEtcdMemberAuthority) {
			// Until Sync first creates the key, agents keep the legacy protocol.
			authority, authorityErr := etcdMemberAuthority(ctx, rc, false)
			if authorityErr == nil {
				sp.EtcdMemberAuthority = pgspec.EncodeEtcdMemberAuthority(authority.Public().(ed25519.PublicKey))
			} else if !missing(authorityErr) {
				return agentapi.MemberConfig{}, authorityErr
			}
		}
		rotation, rotationErr := readAdminRotation(ctx, rc)
		if rotationErr != nil {
			return agentapi.MemberConfig{}, rotationErr
		}
		if rotation != nil && (rotation.Stage == "transition" || rotation.Stage == "native" || rotation.Stage == "publish") {
			alternate := rotation.Password
			if sp.Superuser.Password == rotation.Password {
				alternate = rotation.Previous
			}
			sp.AlternateSuperuser = &pgspec.Credentials{Username: "postgres", Password: alternate}
		}
		sp.Replication = credential("kk_replicator")
		sp.Rewind = credential("kk_rewind")
		sp.Monitor = credential("kk_monitor")
		sp.DataAccess, err = p.dataRoles(ctx, rc)
		if err != nil {
			return agentapi.MemberConfig{}, err
		}
		sp.PatroniREST = credential("kk_admin")
		// IPv6-capable service DNS can also publish A records. Match the
		// dual-family PostgreSQL listener rather than treating the backend's
		// preferred private family as its only possible client source family.
		cidrs := []string{"0.0.0.0/0", "::/0"}
		if rc.Backend.Layout().PrivateAddressFamily == infra.AddressFamilyIPv4 {
			cidrs = []string{"0.0.0.0/0"}
		}
		sp.Postgres = &pgspec.Postgres{Parameters: o.Parameters, RequireTLS: rc.Cluster.Spec.TLS.Mode == "requireTLS", ClientCIDRs: cidrs, Synchronous: o.SynchronousMode}
		parameters, err := p.profileParameters(m.Options)
		if err != nil {
			return agentapi.MemberConfig{}, err
		}
		for k, v := range parameters {
			if sp.Postgres.Parameters == nil {
				sp.Postgres.Parameters = map[string]string{}
			}
			sp.Postgres.Parameters[k] = v
		}
		if rc.Cluster.Spec.Encryption != nil {
			if _, explicit := sp.Postgres.Parameters["max_slot_wal_keep_size"]; !explicit {
				// Use acknowledged volume bounds, not runtime bounds or a
				// requested resize. New members without a volume checkpoint
				// use their desired data-volume minimum.
				diskGB := m.Disk.MinDisk
				if diskGB <= 0 {
					diskGB = desiredComponent(rc, m).Resources.MinDisk
				}
				if sp.Postgres.Parameters == nil {
					sp.Postgres.Parameters = map[string]string{}
				}
				sp.Postgres.Parameters["max_slot_wal_keep_size"] = fmt.Sprintf("%dMB", max(int64(1024), int64(diskGB*1024/5)))
			}
		}
		// Supabase historically selected preloads from desired wrapper options,
		// even while core member options were still on an applied rolling phase.
		preloadOptions := m.Options
		if p.options.Flavour != nil {
			preloadOptions = rc.Cluster.Spec.EngineOptions
		}
		sp.Postgres.SharedPreloadLibraries, err = p.profilePreloads(preloadOptions, sp.Major)
		if err != nil {
			return agentapi.MemberConfig{}, err
		}
		if p.options.Flavour == nil {
			sp.Profiles = o.Profiles
		}
		if sp.Citus != nil {
			if sp.Postgres.Parameters == nil {
				sp.Postgres.Parameters = map[string]string{}
			}
			sp.Postgres.Parameters["wal_level"] = "logical"
			sp.Postgres.SharedPreloadLibraries = append([]string{"citus"}, sp.Postgres.SharedPreloadLibraries...)
		}
		sp.Bootstrap = &pgspec.Bootstrap{Method: "initdb", AllowInitDB: !s.group(m.Group).formed() && !engine.InitialDataSourceUnproven(rc.Cluster), Generation: s.BootstrapGeneration}
		if !s.Formed {
			sp.Bootstrap.SeedMember = s.ConversionSeed
		}
		if patroniTopology(sp.Topology) {
			entries := []string{}
			for _, peer := range s.group(0).data() {
				entries = append(entries, peer.Name+"=https://"+net.JoinHostPort(peer.Name, "2380"))
			}
			sp.Etcd = &pgspec.Etcd{InitialCluster: strings.Join(entries, ","), State: m.EtcdState, Token: s.UID}
			if m.InitialCluster != "" {
				sp.Etcd.InitialCluster = m.InitialCluster
			}
			desired = []string{"etcd", "patroni"}
			if sp.Citus != nil && m.Group != 0 {
				for _, peer := range s.group(0).data() {
					if !peer.Removing && !peer.EtcdLearner {
						sp.Etcd.Endpoints = append(sp.Etcd.Endpoints, net.JoinHostPort(peer.Name, "2379"))
					}
				}
				sp.Etcd.InitialCluster, sp.Etcd.State = "", ""
				desired = []string{"patroni"}
			}
		}
		if storageName := rc.Cluster.Spec.Backup.Storage; storageName != "" {
			storage, err := p.backupStorage(ctx, rc, storageName, rc.Cluster.Ref().Namespace)
			if err != nil {
				return agentapi.MemberConfig{}, err
			}
			prefix := repoPrefix(storage, rc.Cluster, s)
			if s.Topology == "distributed" {
				prefix = groupRepoPrefix(storage, rc.Cluster, s, m.Group)
			}
			repo, err := repository(storage, prefix)
			if err != nil {
				return agentapi.MemberConfig{}, err
			}
			timeout := 60
			if rc.Cluster.Spec.Backup.PITR.Enabled && rc.Cluster.Spec.Backup.PITR.OplogSpanMinutes > 0 {
				timeout = rc.Cluster.Spec.Backup.PITR.OplogSpanMinutes * 60
			}
			sp.Backup = &pgspec.Backup{Repository: repo, ArchiveTimeoutSeconds: timeout}
		}
		if err := p.configureBackup(ctx, rc, s, &sp); err != nil {
			return agentapi.MemberConfig{}, err
		}
	} else {
		maxConnections, e := p.proxyConnectionLimit(rc, s, m)
		if e != nil {
			return agentapi.MemberConfig{}, e
		}
		desired = []string{"proxysql"}
		sp.Proxy = &pgspec.Proxy{
			Monitor: credential("kk_monitor"), Admin: credential("kk_proxy_admin"),
			ReadWriteSplit: o.Proxy.ReadWriteSplit, ReaderPort: o.Proxy.ReaderPort,
			BackendTLS: true, Threads: 2, MaxConnections: maxConnections,
			Users: []pgspec.ProxyUser{{
				Username: "postgres", Password: get("users/postgres"),
				RequireTLS: rc.Cluster.Spec.TLS.Mode == "requireTLS",
			}},
		}
		users, e := p.proxyUsers(ctx, rc)
		if e != nil {
			return agentapi.MemberConfig{}, e
		}
		sp.Proxy.Users = append(sp.Proxy.Users, users...)
		bs, err := loadBackupState(rc.Cluster)
		if err != nil {
			return agentapi.MemberConfig{}, err
		}
		if bs.ManagedRolesHeld {
			sp.Proxy.Users = nil
		}
		for _, peer := range sp.Peers {
			sp.Proxy.Servers = append(sp.Proxy.Servers, peer.Host)
		}
		if rc.Cluster.Spec.TLS.Mode != "disabled" {
			sp.Proxy.ServerCert = sp.ServerCert
		}
	}
	if m.Role == "data" && m.Offline {
		desired = []string{}
		if patroniTopology(sp.Topology) && m.Group == 0 {
			desired = []string{"etcd"}
		}
	}
	if err != nil {
		return agentapi.MemberConfig{}, err
	}
	var volume *agentapi.VolumeIdentity
	if m.Role == "data" && m.VolumeID != "" {
		initialized := m.RuntimeRecovery.Initialized || m.Stage == "joined"
		if sp.Bootstrap != nil && sp.Bootstrap.Method == "restore" {
			// Only a durable restore generation authorizes writing replacement
			// data. Ordinary config pulls never adopt an empty initialized volume.
			initialized = false
		}
		volume = &agentapi.VolumeIdentity{ClusterUID: s.UID, Member: m.Name, Volume: m.Volume, VolumeID: m.VolumeID, Initialized: initialized}
	}
	raw, err := json.Marshal(sp)
	if err != nil {
		return agentapi.MemberConfig{}, err
	}
	configVersion := m.ConfigVersion
	if m.TLSReloadPending {
		configVersion = m.TLSReloadVersion
	}
	var encryptionConfig *agentapi.EncryptionConfig
	if m.Role == "data" && rc.Cluster.Spec.Encryption != nil {
		if rc.Encryption == nil {
			return agentapi.MemberConfig{}, engine.ErrUnavailable
		}
		encryptionConfig, err = rc.Encryption.MemberEncryption(ctx, rc.Cluster)
		if err != nil {
			return agentapi.MemberConfig{}, err
		}
		if encryptionConfig == nil {
			return agentapi.MemberConfig{}, engine.ErrUnavailable
		}
	}
	return agentapi.MemberConfig{
		Encryption: encryptionConfig,
		Cluster:    rc.Cluster.Name, Member: name, Engine: "postgres", EngineSpec: raw,
		Role: m.Role, Port: 5432, EngineVersion: version,
		ConfigVersion: configVersion, DesiredProcesses: desired,
		Volume:                volume,
		AgentTLS:              agentapi.Certificate{CertPEM: agentCert.CertPEM, KeyPEM: agentCert.KeyPEM},
		CertificateReloadOnly: m.TLSReloadOnly,
	}, nil
}
