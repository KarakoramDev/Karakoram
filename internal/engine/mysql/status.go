// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors
package mysql

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/agentapi"
	"github.com/KarakoramDev/Karakoram/internal/domain"
	"github.com/KarakoramDev/Karakoram/internal/encryption"
	"github.com/KarakoramDev/Karakoram/internal/engine"
	"github.com/KarakoramDev/Karakoram/internal/engine/mysql/myspec"
	"github.com/KarakoramDev/Karakoram/internal/infra"
	"net"
	"net/url"
)

func connectionMember(rc *engine.Context, s *state) string {
	if rc.Cluster.Spec.Components.Extra["proxy"].Replicas > 0 {
		return rc.Cluster.Name + "mx"
	}
	if data := s.data(); len(data) > 0 {
		return data[0].Name
	}
	return rc.Cluster.Name + "m0"
}
func discovery(rc *engine.Context, s *state) domain.Connection {
	host := net.JoinHostPort(connectionMember(rc, s), "3306")
	u := url.URL{Scheme: "mysql", Host: host}
	q := u.Query()
	q.Set("tls", "true")
	u.RawQuery = q.Encode()
	return domain.Connection{Hosts: []string{host}, URI: u.String(), PublicHosts: []string{}, Endpoints: []domain.Endpoint{{Name: "mysql", URL: u.String()}}}
}
func publicConnection(ctx context.Context, rc *engine.Context, conn domain.Connection) (domain.Connection, error) {
	if !rc.Cluster.Spec.Exposure.Public {
		return conn, nil
	}
	project, err := rc.Backend.ProjectInfo(ctx)
	if err != nil {
		return conn, err
	}
	host := project.PublicIPv6
	if rc.Cluster.Spec.Exposure.IPType == "IPV4" {
		host = project.PublicIPv4
	}
	if host == "" {
		return conn, nil
	}
	address := net.JoinHostPort(host, "3306")
	conn.PublicHosts = []string{address}
	u, err := url.Parse(conn.URI)
	if err != nil {
		return conn, err
	}
	u.Host = address
	conn.Endpoints = append(conn.Endpoints, domain.Endpoint{Name: "mysql-public", URL: u.String(), Public: true})
	return conn, nil
}
func (*Core) ObservationReceiptPending(rc *engine.Context) bool {
	s, err := load(rc.Cluster)
	if err != nil {
		return false
	}
	if s.Pending != nil {
		return true
	}
	if rolling := s.Rolling; rolling != nil && rolling.Op != nil {
		switch rolling.Stage {
		case "scaled", "resource-scaled", "stopped", "disk", "resources", "replicas", "deployed":
			return true
		}
	}
	return false
}

func (p *Core) Status(ctx context.Context, rc *engine.Context) (status domain.ClusterStatus, err error) {
	ctx = normalMySQLReads(ctx)
	if engine.ObservationPassCache(ctx) == nil {
		ctx = engine.WithObservationPass(ctx)
	}
	defer func() { engine.ApplyDeploymentStatus(rc, &status) }()
	s, err := load(rc.Cluster)
	if err != nil {
		return status, err
	}
	defer func() {
		applyResolutionTombstoneStatus(rc, s, &status)
		if replacement := deployVersion(p.Name(), rc.Cluster.Spec.Version); replacement != rc.Cluster.Spec.Version {
			status.Conditions = append(status.Conditions, domain.Condition{Type: "VersionWithdrawn", Status: "True", Reason: "UpstreamArtifactWithdrawn", Message: "Percona withdrew spec.version " + rc.Cluster.Spec.Version + "; new and replaced data members run " + replacement + ". Set spec.version: " + replacement + "; upgrade-agents is blocked while any data member still runs the withdrawn build", LastTransitionTime: now(rc)})
		}
		p.applyMySQLRuntimeRecoveryStatus(&status, s, now(rc))
		if cp := s.Replacement; cp != nil {
			if next := s.find(cp.New); next != nil && next.ImportAmbiguity != "" {
				status.Message = next.ImportAmbiguity
				status.Conditions = append(status.Conditions, domain.Condition{Type: "ReplacementWaiting", Status: "True", Reason: "ImportOutcomeUnknown", Message: next.ImportAmbiguity, LastTransitionTime: now(rc)})
			}
		}
	}()
	status = domain.ClusterStatus{Phase: domain.PhaseCreating, Version: rc.Cluster.Spec.Version, ObservedAt: now(rc), ObservedGeneration: rc.Cluster.Status.ObservedGeneration, Members: []domain.MemberStatus{}, Conditions: []domain.Condition{}, Connection: discovery(rc, s), Placement: domain.Placement{Groups: map[string][]string{}}}
	if s.Suspended {
		status.Phase = domain.PhaseSuspended
		return status, nil
	}
	var observed []memberObservation
	var quorumErr error
	if rc.Cluster.Spec.Provider == "pxc" {
		// Overlap raw quorum RPCs with readiness, but do not certify or write
		// the journal until this sweep's platform identity evidence is known.
		readRC, readCluster := *rc, *rc.Cluster
		readRC.Cluster = &readCluster
		required := make(chan []memberObservation, 1)
		go func() { required <- observeStatusMembers(ctx, &readRC, s.Members) }()
		lockWait, cancel := context.WithTimeout(ctx, time.Second)
		mu := gtidObservationMutex(rc)
		if mu.LockContext(lockWait) == nil {
			samplePXCQuorumGTIDs(context.WithValue(ctx, mysqlQuorumReadKey{}, true), rc, s, false, nil)
			mu.Unlock()
		}
		cancel()
		observed = <-required
		quorumErr = checkPXCQuorumGTIDs(ctx, rc, s)
	} else {
		observed = observeStatusMembers(ctx, rc, s.Members)
	}
	// Use this sweep's existing platform reads, even if later status assembly
	// returns early. This is a current condition, not a deduplicated event.
	// Only established members count: creation, restore joins and lost,
	// removing or retiring members are not a full outage.
	established := func(m *member) bool {
		return m.Role == "data" && m.Stage == "joined" && !m.ConfirmedVolumeLost && !m.Removing && m.Retirement == ""
	}
	dataObserved := false
	dataMembers := false
	for i, m := range s.Members {
		if !established(m) {
			continue
		}
		dataMembers = true
		o := observed[i]
		if o.agentObserved || o.nativeObserved {
			dataObserved = true
			break
		}
	}
	if dataMembers && !dataObserved && rc.Cluster.Status.Phase != domain.PhaseCreating {
		var unreachable []string
		for i, m := range s.Members {
			if !established(m) {
				continue
			}
			description := m.Name
			if service := observed[i].infrastructure.service; service != nil {
				description += " (runtime " + string(service.Status) + ")"
			}
			unreachable = append(unreachable, description)
		}
		defer func() {
			status.Conditions = append(status.Conditions, domain.Condition{Type: "DataMembersReachable", Status: "False", Reason: "AllDataMembersUnreachable", Message: strings.Join(unreachable, ", ") + ": no data member is observable; Karakoram restarts platform-stopped runtimes and re-forms a PXC/GR cluster after a full outage; see docs/mysql/operations.md full-outage recovery", LastTransitionTime: now(rc)})
		}()
	}
	// Automatic full-outage recovery requires no membership change in flight.
	// While a member is mid-join or mid-retirement and every other remaining
	// data member was observed and none is ONLINE, name the change instead of
	// waiting silently. Failed observations prove nothing and raise nothing.
	if clustered(s.Topology) && s.Formation.State == "formed" && !s.Formation.reforming() {
		if changing := membershipChangeBlocking(s); len(changing) > 0 {
			changingName := map[string]bool{}
			for _, entry := range changing {
				changingName[strings.SplitN(entry, " ", 2)[0]] = true
			}
			stopped, observedAny := true, false
			for i, m := range s.Members {
				if m.Role != "data" || leftOutOfReformation(m) {
					continue
				}
				o := observed[i]
				if o.nativeObserved && o.status.MemberState == "ONLINE" {
					stopped = false
					break
				}
				if changingName[m.Name] {
					continue
				}
				if !o.agentObserved && !o.nativeObserved {
					stopped = false
					break
				}
				observedAny = true
			}
			if stopped && observedAny {
				message := "automatic full-outage recovery is paused while a membership change is in flight: " + strings.Join(changing, ", ") + "; " + reformationRestoreHint + ". Cancelling the in-flight replace-member or scale operation completes only once the surviving members are back online"
				defer func() {
					status.Conditions = append(status.Conditions, domain.Condition{Type: "GroupReformationBlocked", Status: "True", Reason: "ReformationMembershipChange", Message: message, LastTransitionTime: now(rc)})
				}()
			}
		}
	}
	if deferred, deferredErr, ok := deferredMySQLObservation(rc, s, observed); ok {
		return deferred, deferredErr
	}
	healthy := len(s.data()) == rc.Cluster.Spec.Components.Engine.Replicas && len(s.Members) > 0
	writer := false
	primary := ""
	nativeDiagnosticPublished := false
	for i, m := range s.Members {
		o := observed[i]
		member := domain.MemberStatus{Name: m.Name, Set: "mysql", Role: "unknown", State: "UNREACHABLE", Version: m.Version}
		member.EncryptionExcluded = m.RuntimeRecovery.VolumeLost || m.Removing || m.Retirement != "" ||
			(m.Stage == "planned" || m.Stage == "imported") && !m.RuntimeRecovery.Deployed && !m.RuntimeRecovery.Initialized
		if m.Role == "data" {
			version := m.Version
			if o.err == nil && o.status.Version != "" {
				version = o.status.Version
				member.Version = version
			}
			if version != "" && (status.Version == "" || upgradeAllowed(version, status.Version)) {
				status.Version = version
			}
		}
		if o.agentObserved {
			member.Agent = domain.AgentStatus{Version: o.agent.Agent.Version, Commit: o.agent.Agent.Commit, Build: o.agent.Agent.Build, Healthy: true, ConfigVersion: o.agent.ConfigVersion, LastSeen: o.agentAt}
			member.Uptime = o.agent.UptimeSeconds
			member.Resources = engine.MemberResources(o.agent.Resources, &m.Resources)
		}
		if o.agentObserved && o.err != nil {
			// Only structured, bounded agent diagnostics cross into public status.
			// A successful transport probe is not native database readiness.
			var remote *agentapi.HTTPError
			if !nativeDiagnosticPublished && errors.As(o.err, &remote) && remote.Message != "" {
				nativeDiagnosticPublished = true
				status.Conditions = append(status.Conditions, domain.Condition{Type: "NativeObservationFailed", Status: "True", Reason: "AgentNativeStatusError", Message: m.Name + ": " + remote.Message, LastTransitionTime: now(rc)})
			}
		}
		if o.err == nil {
			member.State = o.status.MemberState
			member.Role = o.status.MemberRole
			if member.State == "" {
				member.State = "OFFLINE"
			}
			if m.Role == "proxy" {
				member.Set = "proxy"
				member.Role = "proxy"
				member.State = "ONLINE"
			}
			member.Health = member.State == "ONLINE" && o.agent.ConfigVersion >= m.ConfigVersion && m.Stage == "joined"
		}
		service := o.infrastructure.service
		if o.infrastructureErr != nil {
			return status, o.infrastructureErr
		}
		if o.err == nil && o.status.GaleraEvicted {
			member.State, member.Health = "EVICTED", false
			message := m.Name + " evicted by Galera for inconsistency; replace-member requires all other data members Synced in the Primary component"
			if status.Message != "" {
				status.Message += "; "
			}
			status.Message += message
			status.Conditions = append(status.Conditions, domain.Condition{Type: "GaleraMemberEvicted/" + m.Name, Status: "True", Reason: "GaleraInconsistent", Message: message, LastTransitionTime: now(rc)})
		}
		if o.infrastructure.absent {
			status.Conditions = append(status.Conditions, domain.Condition{Type: "MemberRuntimeAbsent", Key: m.Name, Status: "True", Reason: "RuntimeNotFound", Message: "member " + m.Name + " runtime is absent; recover retained storage or replace the member after verifying healthy survivors", LastTransitionTime: now(rc)})
		}
		if service == nil || service.Status != infra.StatusRunning && service.Status != infra.StatusActive {
			member.Health = false
		}
		// Native ONLINE is not sufficient while an encrypted member lacks keys.
		// Fence after all native health assignments, including missing/unknown
		// encryption reports from older or restarting agents.
		engine.ApplyAgentEncryption(&member, o.agent.Encryption)
		encryptionReady := m.Role != "data" || rc.Cluster.Spec.Encryption == nil || member.Agent.Encryption == encryption.StateUnlocked
		if !encryptionReady {
			member.Health = false
		}
		if encryptionReady && o.err == nil && m.Role == "data" && (s.Topology == "single" && member.State == "ONLINE" || onlinePrimary(o.status)) {
			writer = true
			primary = m.Name
		}
		// Planned members, including the proxy waiting for its first writer,
		// have no infrastructure identity yet. Observe them as unavailable
		// without asking the backend for containers of a nonexistent service.
		if service != nil {
			containers := o.infrastructure.containers
			for _, container := range containers {
				if container.PlacementGroup != "" {
					member.PlacementGroup = container.PlacementGroup
					status.Placement.Groups[container.PlacementGroup] = append(status.Placement.Groups[container.PlacementGroup], m.Name)
					break
				}
			}
		}
		if !member.Health {
			healthy = false
		}
		status.Members = append(status.Members, member)
	}
	status.Conditions = append(status.Conditions, domain.Condition{Type: "WriterReady", Status: boolCondition(writer), Reason: "PrimaryObservation", Message: primary, LastTransitionTime: now(rc)})
	if rc.Cluster.Spec.Provider == "pxc" {
		condition := domain.Condition{Type: "GTIDHistorySafe", Status: "True", Reason: "QuorumHistoryCompatible", LastTransitionTime: now(rc)}
		if e := quorumErr; e != nil {
			healthy = false
			condition.Status, condition.Reason, condition.Message = "Unknown", "QuorumComparisonUnavailable", e.Error()
			if _, comparison := e.(*myspec.GTIDQuorumError); !comparison {
				condition.Reason = "GTIDHistoryPersistenceUnavailable"
				condition.Message = "GTID history journal, state or audit persistence unavailable; continuity cannot be certified until persistence recovers"
				if _, persistence := e.(*gtidHistoryPersistenceError); persistence {
					condition.Message = e.Error()
				}
			}
			if conflict, ok := e.(*myspec.GTIDQuorumError); ok && conflict.Diverged {
				condition.Status, condition.Reason = "False", "GTIDHistoryDiverged"
				for i := range status.Members {
					for _, name := range conflict.Members {
						if status.Members[i].Name == name {
							status.Members[i].Health = false
						}
					}
				}
			}
		}
		if incident := activeGTIDIncident(s); incident != nil {
			healthy = false
			condition.Status, condition.Reason, condition.Message = "False", "GTIDHistoryDiscontinuityLatched", incident.message()
		}
		status.Conditions = append(status.Conditions, condition)
		if s.RestoreGTIDBlocked != "" {
			healthy = false
			status.Conditions = append(status.Conditions, domain.Condition{Type: "RestoreGTIDCertified", Status: "False", Reason: "GTIDMappingCertificationBlocked", Message: s.RestoreGTIDBlocked + "; restore again or delete; restart/backup blocked until certified", LastTransitionTime: now(rc)})
		} else if s.RestoreGTIDUnavailable != "" {
			status.Conditions = append(status.Conditions, domain.Condition{Type: "RestoreGTIDCertified", Status: "Unknown", Reason: "RestoreCertificationUnavailable", Message: s.RestoreGTIDUnavailable, LastTransitionTime: now(rc)})
		} else if s.RestoreGTIDFence != "" && (s.Formation.GTIDCertification == nil || s.Formation.GTIDCertification.Owner != s.RestoreGTIDFence) {
			healthy = false
			status.Conditions = append(status.Conditions, domain.Condition{Type: "RestoreGTIDCertified", Status: "Unknown", Reason: "GTIDMappingCertificationInProgress", Message: "Client SQL is fenced while the restored PXC formation certifies replicated GTID mapping", LastTransitionTime: now(rc)})
		}
		mappingCondition, mappingReady := pxcFormationMappingCondition(s)
		mappingCondition.LastTransitionTime = now(rc)
		status.Conditions = append(status.Conditions, mappingCondition)
		if !mappingReady {
			healthy = false
		}
	}
	if r := s.Formation.Reformation; r != nil && r.Blocked != "" {
		healthy = false
		reason := "UnsafeOfflineGTID"
		if r.LeftOutBlocked {
			reason = "ReformationMajorityLost"
		}
		status.Conditions = append(status.Conditions, domain.Condition{Type: "GroupReformationBlocked", Status: "True", Reason: reason, Message: r.Blocked, LastTransitionTime: now(rc)})
	}
	if s.Formation.Blocked != "" {
		healthy = false
		status.Conditions = append(status.Conditions, domain.Condition{Type: "GroupReformationBlocked", Status: "True", Reason: "BootstrapEpochConsumed", Message: s.Formation.Blocked, LastTransitionTime: now(rc)})
	}
	if healthy && writer && (!clustered(s.Topology) || s.Formation.State == "formed") {
		status.Phase = domain.PhaseReady
	} else if s.Formation.State == "formed" || s.Formation.reforming() {
		// Full-outage re-formation re-bootstraps an existing cluster: it is
		// degraded, never Creating again, even while the new epoch bootstraps.
		status.Phase = domain.PhaseDegraded
	}
	if s.Rolling != nil {
		status.Phase = domain.PhaseUpdating
		if s.Rolling.From != s.Rolling.To {
			status.Phase = domain.PhaseUpgrading
		}
		status.Conditions = append(status.Conditions, domain.Condition{Type: "MySQLMaintenance", Status: "True", Reason: "RollingMaintenance", Message: s.Rolling.Stage, LastTransitionTime: now(rc)})
		if s.Rolling.Stage == "scale-failed" {
			status.Phase = domain.PhaseDegraded
			status.Conditions = append(status.Conditions, domain.Condition{Type: "MySQLProxyScale", Status: "False", Reason: "ScaleFailed", Message: "ProxySQL scale operation failed; observing surviving replicas and waiting for backend-proven recovery or a superseding desired count", LastTransitionTime: now(rc)})
		}
	}
	if s.ProxyAdmissionWait != "" {
		status.Conditions = append(status.Conditions, domain.Condition{Type: "MySQLProxyAdmission", Status: "False", Reason: "WaitingForProxyAdmission", Message: s.ProxyAdmissionWait, LastTransitionTime: now(rc)})
	}
	if s.Replacement != nil || s.TLSRotation != nil || s.GaleraTLS != nil {
		status.Phase = domain.PhaseUpdating
	}
	for _, m := range s.data() {
		if m.Retirement != "" {
			status.Phase = domain.PhaseScaling
		}
	}
	if clustered(s.Topology) {
		var voters []string
		for _, m := range s.data() {
			if m.Stage == "joined" && !m.Removing && m.Retirement == "" {
				voters = append(voters, m.Name)
			}
		}
		// Placement is part of the same read-only pass as member inventory.
		// Reuse its platform snapshot and absolute observation deadline.
		probe, cancel := mysqlReadContext(ctx, rc)
		defer cancel()
		if err = engine.ObserveFailureDomains(probe, rc, &status, voters); err != nil {
			return status, err
		}
	}
	if err = p.backupStatus(ctx, rc, &status); err != nil {
		return status, err
	}
	status.Connection, err = publicConnection(ctx, rc, status.Connection)
	return status, err
}
func boolCondition(v bool) string {
	if v {
		return "True"
	}
	return "False"
}

func deferredMySQLObservation(rc *engine.Context, s *state, observed []memberObservation) (domain.ClusterStatus, error, bool) {
	deferred := false
	for _, observation := range observed {
		deferred = deferred || errors.Is(observation.err, engine.ErrObservationBudgetExhausted) || errors.Is(observation.infrastructureErr, engine.ErrObservationBudgetExhausted)
	}
	if !deferred {
		return domain.ClusterStatus{}, nil, false
	}
	status := engine.DeferredObservation(rc.Cluster.Status, now(rc))
	result := &engine.ObservationBudgetError{}
	var causes []error
	for i, observation := range observed {
		metadataCause := observedFailureCause(observation.metadataErr)
		nativeCause := observedFailureCause(observation.nativeErr)
		platformCause := observedFailureCause(observation.infrastructureErr)
		metadataFailure := metadataCause != nil
		nativeFailure := nativeCause != nil
		platformFailure := platformCause != nil
		for _, err := range [3]error{metadataCause, nativeCause, platformCause} {
			if err != nil {
				causes = append(causes, err)
			}
		}
		negative := metadataFailure || nativeFailure || platformFailure
		if observation.nativeObserved && s.Members[i].Role != "proxy" && observation.status.MemberState != "ONLINE" {
			negative = true
		}
		if observation.agentObserved && observation.agent.ConfigVersion < s.Members[i].ConfigVersion {
			negative = true
		}
		if observation.infrastructureObserved {
			service := observation.infrastructure.service
			negative = negative || service == nil || service.Status != infra.StatusRunning && service.Status != infra.StatusActive
		}
		if negative {
			result.Failures = append(result.Failures, engine.ObservationFailure{Member: s.Members[i].Name, Agent: metadataFailure})
		}
	}
	for _, failure := range result.Failures {
		for i := range status.Members {
			if status.Members[i].Name == failure.Member {
				status.Members[i].Health = false
				if failure.Agent {
					status.Members[i].Agent.Healthy = false
				}
			}
		}
	}
	result.Cause = errors.Join(causes...)
	if incident := activeGTIDIncident(s); incident != nil {
		condition := domain.Condition{Type: "GTIDHistorySafe", Status: "False", Reason: "GTIDHistoryDiscontinuityLatched", Message: incident.message(), LastTransitionTime: now(rc)}
		replaced := false
		for i := range status.Conditions {
			if status.Conditions[i].Type == condition.Type {
				status.Conditions[i] = condition
				replaced = true
			}
		}
		if !replaced {
			status.Conditions = append(status.Conditions, condition)
		}
	}
	return status, result, true
}

// Strip only budget deferrals from joined failures; a concurrent HTTP/platform
// failure must not disappear merely because another component ran out of time.
func observedFailureCause(err error) error {
	if err == nil || err == engine.ErrObservationBudgetExhausted {
		return nil
	}
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		var causes []error
		for _, cause := range joined.Unwrap() {
			if actual := observedFailureCause(cause); actual != nil {
				causes = append(causes, actual)
			}
		}
		return errors.Join(causes...)
	}
	if wrapped, ok := err.(interface{ Unwrap() error }); ok && errors.Is(err, engine.ErrObservationBudgetExhausted) {
		return observedFailureCause(wrapped.Unwrap())
	}
	return err
}
