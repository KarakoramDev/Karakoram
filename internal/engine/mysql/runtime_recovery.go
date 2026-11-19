// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors
package mysql

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/agentapi"
	"github.com/KarakoramDev/Karakoram/internal/domain"
	"github.com/KarakoramDev/Karakoram/internal/engine"
	"github.com/KarakoramDev/Karakoram/internal/engine/mysql/myspec"
	"github.com/KarakoramDev/Karakoram/internal/infra"
)

// Runtime repair never imports storage. Intentional stops remain owned by their
// lifecycle operation; a lost member remains fenced throughout replacement.
func (p *Core) recoverRuntimes(ctx context.Context, rc *engine.Context, s *state) (bool, error) {
	observing := s.Formation.Reformation != nil && s.Formation.Reformation.State == "observing"
	if s.Suspended || rc.Cluster.Deleting || s.Pending != nil || s.Rolling != nil || s.Formation.State != "formed" || s.Formation.Reformation != nil && s.Formation.Reformation.State != "formed" && !observing {
		return false, nil
	}
	bs, err := loadBackupState(rc.Cluster)
	if err != nil {
		return true, err
	}
	if bs.RestoreOperation != nil || s.GaleraTLS != nil || s.TLSRotation != nil {
		return false, nil
	}
	// Prefer the shared pass cache. Unreachable agents can exhaust its budget
	// before runtime discovery; only that failed read gets a fresh bounded retry.
	readService := func(ctx context.Context, name string) (*infra.Service, error) {
		service, err := mysqlReadService(ctx, rc, name)
		if ctx.Err() == nil && (errors.Is(err, context.DeadlineExceeded) || errors.Is(err, engine.ErrObservationBudgetExhausted)) {
			service, err = mysqlReadService(freshMySQLReads(ctx), rc, name)
		}
		if m := s.find(name); m != nil && m.Role == "proxy" && service != nil {
			desired := desiredComponent(rc, m)
			if engine.ProxyRolloutSuperseded(err, m.Name, desired.Replicas, desired.Resources) {
				// Runtime recovery verifies identity only; keep StatusFailed
				// and let the ordinary rolling plan own serving admission.
				return service, nil
			}
		}
		return service, err
	}
	readStatus := func(ctx context.Context, name string) (agentapi.Status, error) {
		status, _, err := mysqlAgentStatus(ctx, rc, name)
		return status, err
	}
	members := make([]*member, 0, len(s.Members))
	var reads sync.WaitGroup
	for _, m := range s.Members {
		if m.Offline && !(observing && m.Role == "data") || m.Removing || m.ConfirmedVolumeLost || m.RuntimeRecovery.VolumeLost || m.Stage != "joined" {
			continue
		}
		members = append(members, m)
		if m.Volume != "" {
			reads.Go(func() { _, _ = readService(ctx, m.Volume) })
		}
	}
	// Overlap runtime/storage inventory with agent/native probes instead of
	// adding a sequential timeout for every healthy member before ordinary Sync.
	observations := observeStatusMembers(ctx, rc, members)
	reads.Wait()
	// Retain successful native cuts, including an empty executed set. Failed
	// samples never overwrite previously persisted evidence.
	for i, m := range members {
		st := observations[i].status
		if m.Role == "data" && observations[i].nativeObserved && st.MemberState == "ONLINE" {
			if _, err := parseGTIDSet(st.GTIDExecuted); err == nil {
				m.LastGTIDExecuted = st.GTIDExecuted
			}
		}
	}
	for _, m := range s.Members {
		if m.Removing || m.Offline && !(observing && m.Role == "data") || m.Retirement != "" || m.Stage != "joined" && !m.RuntimeRecovery.Initialized || desiredComponent(rc, m).Replicas == 0 {
			continue
		}
		if s.Replacement != nil && s.Replacement.Old == m.Name && m.ConfirmedVolumeLost {
			continue
		}
		m.RuntimeRecovery.Initialized = m.Initialized || m.Stage == "joined"
		if m.RuntimeRecovery.Initialized {
			m.RuntimeRecovery.Deployed = true
		}
		tok, err := rc.Secrets.GetAgentToken(ctx, rc.Cluster.Ref(), m.Name)
		if err != nil {
			return true, err
		}
		if tok == nil {
			return true, engine.ErrNotFound
		}
		var out engine.RuntimeRecoveryResult
		if !m.ConfirmedVolumeLost {
			out, err = engine.ReconcileRuntime(ctx, rc, engine.RuntimeMember{MemberService: engine.MemberService{Cluster: rc.Cluster.Name, Member: m.Name, Token: tok.Token, Volume: m.Volume, Resources: m.Resources, Containers: max(1, m.Replicas)}, ServiceID: &m.ServiceID, VolumeID: m.VolumeID, Recovery: &m.RuntimeRecovery, ReadService: readService, ReadStatus: readStatus})
			if err != nil {
				return true, fmt.Errorf("runtime recovery for member %s: %w", m.Name, err)
			}
		}
		if out.Busy || out.Imported || out.VolumeLost {
			invalidateMySQLReadObservation(ctx, rc)
		}
		if out.VolumeLost {
			m.ConfirmedVolumeLost = true
		}
		if m.ConfirmedVolumeLost {
			if m.Stage != "joined" {
				fenced, err := fenceLostRuntime(ctx, rc, m)
				if err != nil {
					// Hold only this member's claim gate. Other members'
					// runtime recovery and later Sync stages, including
					// full-outage re-formation, must not wait on it.
					m.RuntimeRecoveryReason = fmt.Sprintf("fencing lost member %s runtime: %v", m.Name, err)
					continue
				}
				if !fenced {
					return true, nil
				}
			}
			replicated := clustered(s.Topology) && m.Role == "data"
			if replicated && !p.options.AutoReplaceLostVolumes {
				m.RuntimeRecoveryReason = fmt.Sprintf("member %s lost durable volume %s; automatic replacement is disabled for MySQL and PXC; verify that the surviving members are healthy, then run 'karactl clusters replace-member %s %s --wait' (set KARAKORAM_MYSQL_AUTO_REPLACE_LOST_VOLUMES=true to enable the experimental automatic replacement)", m.Name, m.Volume, rc.Cluster.Name, m.Name)
				if err := save(rc.Cluster, s); err != nil {
					return true, err
				}
				// Do not hold ordinary Sync or explicit replacement admission.
				// The persisted loss fence keeps this member unrouted and Degraded.
				continue
			}
			// Discover loss before orphan settlement (which cannot wait for a
			// lost member's health), but settle all rollout withdrawals before
			// selecting donors or queueing replacement.
			for _, peer := range s.Members {
				if peer.ProxyDraining || peer.ProxyDrainOperation != "" {
					return false, nil
				}
			}
			if replicated {
				if _, err = preflightIdentityBarrier(ctx, rc, s, m.Name, true); err != nil {
					return true, err
				}
				if err = p.volumeRecoverySafe(ctx, rc, s, m); err != nil {
					m.RuntimeRecoveryReason = err.Error()
					return true, err
				}
			}
			// Save donor selection and loss evidence before publishing the operation.
			if err = save(rc.Cluster, s); err != nil {
				return true, err
			}
			err = engine.RecoverLostVolume(ctx, rc, m.Name, m.Volume, m.VolumeID, replicated)
			m.RuntimeRecoveryReason = ""
			if err != nil {
				m.RuntimeRecoveryReason = err.Error()
			}
			return true, err
		}
		if out.Imported {
			m.Stage = "imported"
			m.DeployOp = nil
			m.Public = false
		}
		if out.Busy {
			return true, nil
		}
	}
	return false, nil
}

// A recovered runtime must be fenced before its abandoned deployment can stop
// holding operation admission. Keep this receipt independent of retirement.
func fenceLostRuntime(ctx context.Context, rc *engine.Context, m *member) (bool, error) {
	if lostRuntimeFenced(m) {
		return true, nil
	}
	fence := m.LostRuntimeFence
	id := m.ServiceID
	if id == "" {
		m.LostRuntimeFence = nil
		return false, fmt.Errorf("lost runtime %s identity is unknown: %w", m.Name, engine.ErrConflict)
	}
	if fence != nil && fence.Complete {
		fence, m.LostRuntimeFence = nil, nil
	}
	runtime, err := engine.ObserveRetiringService(ctx, rc.Backend, m.Name, id, m.Volume, m.VolumeID, true)
	if err != nil {
		return false, err
	}
	if runtime != nil && runtime.ID != id {
		m.LostRuntimeFence = nil
		return false, fmt.Errorf("lost runtime %s identity changed: %w", m.Name, engine.ErrConflict)
	}
	if fence != nil && fence.ServiceID == id && fence.Op == nil && !fence.Complete {
		// A persisted intent precedes deletion. An ambiguous submission may
		// have removed the agent before returning its operation receipt.
		absent, err := infra.ConfirmServiceAbsent(ctx, rc.Backend, m.Name, id)
		if err != nil {
			return false, err
		}
		if absent {
			m.ServiceID, m.DeployOp = "", nil
			fence.Complete = true
			return true, nil
		}
	}
	newIntent := fence == nil || fence.ServiceID != id
	if fence == nil || fence.ServiceID != id {
		fence = &lostRuntimeFence{ServiceID: id}
		m.LostRuntimeFence = fence
	}
	// An accepted exact-identity delete already owns fresh loss evidence.
	// Resume it without depending on the agent being deleted to answer again.
	if fence.Op == nil {
		if err := confirmLostRuntimeVolume(ctx, rc, m); err != nil {
			if newIntent {
				m.LostRuntimeFence = nil
			}
			return false, err
		}
		if newIntent {
			// Let the reconciler commit confirmed-loss deletion intent before
			// submission, just like the runtime recovery import plan.
			return false, nil
		}
	} else {
		status, err := rc.Backend.OpStatus(ctx, *fence.Op)
		if err != nil {
			return false, err
		}
		if status.Failed {
			fence.Op = nil
			return false, nil
		}
		if !status.Done {
			return false, nil
		}
	}
	absent, err := infra.ConfirmServiceAbsent(ctx, rc.Backend, m.Name, id)
	if err != nil {
		return false, err
	}
	if absent {
		m.ServiceID, m.DeployOp = "", nil
		fence.Complete = true
		return true, nil
	}
	if fence.Op != nil {
		return false, nil
	}
	// Exact deletion supersedes deployments, including retained failed receipts,
	// and cannot stop a foreign runtime that races into the same hostname.
	op, err := rc.Backend.DeleteServiceByID(ctx, m.Name, id)
	if err != nil {
		return false, err
	}
	fence.Op = &op
	return false, nil
}

func confirmLostRuntimeVolume(ctx context.Context, rc *engine.Context, m *member) error {
	volume, err := rc.Backend.GetService(ctx, m.Volume)
	if engine.ConfirmedVolumeLoss(err, m.Volume, m.VolumeID) {
		return nil
	}
	if err != nil {
		return err
	}
	if volume == nil {
		absent, err := infra.ConfirmServiceAbsent(ctx, rc.Backend, m.Volume, m.VolumeID)
		if err != nil {
			return err
		}
		if absent {
			return nil
		}
	} else if volume.ID == m.VolumeID && rc.Agents != nil {
		probe, cancel := context.WithTimeout(ctx, engine.ObservationTimeout)
		defer cancel()
		status, err := lostAgentStatus(probe, rc, m.Name)
		var answered *agentapi.HTTPError
		if err != nil && !errors.As(err, &answered) {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			// Runtime recovery never restarts a confirmed-lost member, so its
			// stopped agent cannot answer again. ConfirmedVolumeLost is only
			// set from loss evidence matched to this member, volume and
			// volume ID, and that volume incarnation is unchanged. A transport
			// failure alone is not proof: the exact recorded runtime must be
			// platform-stopped (or gone) and the agent must never have
			// reported this volume intact since. The fence deletes only that
			// runtime ID, never the volume. An answering agent must confirm.
			runtime, err := exactRuntime(ctx, rc.Backend, m.Name, m.ServiceID)
			if err != nil {
				return err
			}
			if runtime == nil {
				// Nothing runs under the recorded identity; the fence only
				// records that absence and deletes nothing.
				return nil
			}
			if m.LostVolumeVerified {
				return lostVolumeContradicted(m)
			}
			if runtime.Status != infra.StatusStopped {
				return fmt.Errorf("lost member %s agent is unreachable while its runtime is %s: %w", m.Name, runtime.Status, engine.ErrConflict)
			}
			return nil
		}
		if status.Volume != nil {
			identity := status.Volume.Identity
			matched := identity.Member == m.Name && identity.Volume == m.Volume && identity.VolumeID == m.VolumeID
			if status.Volume.Lost && matched {
				return nil
			}
			if matched && status.Volume.Verified {
				// Never clear the latch automatically: the earlier loss was
				// identity-matched evidence too. Ask the operator to decide.
				m.LostVolumeVerified = true
				return lostVolumeContradicted(m)
			}
		}
	}
	return fmt.Errorf("lost volume %s is not confirmed absent: %w", m.Volume, engine.ErrConflict)
}

// lostVolumeContradicted explains a confirmed loss that the member's own agent
// later contradicted. The latch stays; this text becomes the member's runtime
// recovery reason (VolumeReplacementSafe=False) with the operator's options.
func lostVolumeContradicted(m *member) error {
	return fmt.Errorf("member %s volume %s was confirmed lost but its agent later reported the volume intact; the loss stays latched and its runtime is not fenced automatically. Inspect the volume; to proceed with 'replace-member', delete runtime %s (service ID %s) on the platform, after which its fence completes without further deletion: %w", m.Name, m.Volume, m.Name, m.ServiceID, engine.ErrConflict)
}

func lostAgentStatus(ctx context.Context, rc *engine.Context, name string) (agentapi.Status, error) {
	a, err := rc.Agents.Dial(ctx, rc.Cluster.Ref(), name)
	if err != nil {
		return agentapi.Status{}, err
	}
	defer a.Close()
	return a.Status(ctx)
}

// exactRuntime reads a runtime by its recorded identity, bypassing the
// observation pass cache. A nil service proves that identity absent.
func exactRuntime(ctx context.Context, b infra.Backend, name, id string) (*infra.Service, error) {
	var service *infra.Service
	var err error
	if lookup, ok := b.(infra.ServiceIdentityLookup); ok {
		service, err = lookup.GetServiceByID(ctx, name, id)
	} else {
		service, err = b.GetService(ctx, name)
	}
	if err != nil {
		return nil, err
	}
	if _, err = infra.ServiceIdentityAbsent(service, name, id); err != nil {
		return nil, err
	}
	return service, nil
}

func (p *Core) volumeRecoverySafe(ctx context.Context, rc *engine.Context, s *state, lost *member) error {
	refuse := func(reason string) error {
		return fmt.Errorf("%w: member %s lost volume %s; automatic replacement refused: %s; preserve retained data or restore a backup", engine.ErrConflict, lost.Name, lost.Volume, reason)
	}
	ctx = freshMySQLReads(ctx)
	count, donor := 0, ""
	primary, group := false, ""
	pxc := rc.Cluster.Spec.Provider == "pxc"
	var histories map[string]myspec.GaleraStatusResponse
	seedQualified := false
	if pxc {
		histories = make(map[string]myspec.GaleraStatusResponse)
		if err := loadGTIDJournal(ctx, rc, s); err != nil {
			return refuse("PXC history-continuity journal is unknown")
		}
		if activeGTIDIncident(s) != nil {
			return refuse("PXC history-continuity divergence is latched")
		}
	}
	for _, m := range s.data() {
		if m.Name == lost.Name {
			continue
		}
		if m.Removing || m.Offline || m.ConfirmedVolumeLost || m.RuntimeRecovery.VolumeLost || m.ProxyDraining || m.ProxyDrainOperation != "" || m.Stage != "joined" || pxcJoinRoutingFenced(s, m) {
			return refuse("survivor " + m.Name + " is not an admitted online data member")
		}
		if err := donorRuntimePresent(ctx, rc, m); err != nil {
			return refuse("survivor " + m.Name + " runtime identity is unavailable")
		}
		var gtid string
		if pxc {
			st, err := galeraStatus(ctx, rc, m.Name)
			if err != nil || !st.Eligible() || !myspec.ValidUUID(st.StateUUID) {
				return refuse("survivor " + m.Name + " lacks fresh Primary/Synced/ready/connected PXC evidence")
			}
			if group != "" && group != st.StateUUID {
				return refuse("PXC survivors have different state UUIDs")
			}
			group, gtid = st.StateUUID, st.GTIDExecuted
			histories[m.Name] = st
		} else {
			st, err := live(ctx, rc, m.Name)
			if err != nil || st.MemberState != "ONLINE" || st.GroupName == "" || st.GroupName != s.Formation.GroupName {
				return refuse("survivor " + m.Name + " lacks fresh ONLINE same-group GR evidence (agent upgrade may be required)")
			}
			if group != "" && group != st.GroupName {
				return refuse("GR survivors belong to different groups")
			}
			group, gtid = st.GroupName, st.GTIDExecuted
			primary = primary || onlinePrimary(st)
		}
		count++
		if gtid == "" {
			return refuse("survivor " + m.Name + " has unknown executed GTIDs")
		}
		contains, err := myspec.GTIDContains(gtid, lost.LastGTIDExecuted)
		if err != nil {
			return refuse("survivor " + m.Name + " has invalid executed GTIDs")
		}
		if contains && m.Name == s.Formation.Seed {
			seedQualified = true
		}
		if contains && donor == "" {
			donor = m.Name
		}
	}
	if count <= rc.Cluster.Spec.Components.Engine.Replicas/2 {
		return refuse("surviving ONLINE data members do not form a majority of configured membership")
	}
	if !pxc && !primary {
		return refuse("GR survivors have no writable primary")
	}
	if donor == "" {
		return refuse("no qualified donor contains the lost member's last known GTID set")
	}
	if pxc {
		if err := myspec.CheckGTIDQuorum(histories); err != nil {
			return refuse("PXC survivor executed histories are incompatible or unknown")
		}
		// Existing join certification uses Formation.Seed to pin and fence SST;
		// changing the authoritative donor here does not grant certification.
		changed := !seedQualified
		if changed {
			s.Formation.Seed = donor
		}
		for _, m := range s.Members {
			if m.GaleraSSTDonor == lost.Name {
				m.GaleraSSTDonor = donor
				changed = true
			}
		}
		if changed {
			publishRevision(s)
		}
	}
	return nil
}

func (p *Core) applyMySQLRuntimeRecoveryStatus(status *domain.ClusterStatus, s *state, at time.Time) {
	for _, m := range s.Members {
		engine.ApplyRuntimeRecoveryStatus(status, m.Name, m.Volume, m.RuntimeRecovery, at)
		if m.RuntimeRecovery.VolumeLost && m.RuntimeRecoveryReason != "" {
			status.Message = m.RuntimeRecoveryReason
			reason := "NativeDataProofMissing"
			if m.ConfirmedVolumeLost && clustered(s.Topology) && m.Role == "data" && !p.options.AutoReplaceLostVolumes {
				reason = "AutomaticReplacementDisabled"
			}
			status.Conditions = append(status.Conditions, domain.Condition{Type: "VolumeReplacementSafe", Status: "False", Reason: reason, Message: m.RuntimeRecoveryReason, LastTransitionTime: at})
		}
	}
}
