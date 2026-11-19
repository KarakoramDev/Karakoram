// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors
package mysql

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/KarakoramDev/Karakoram/internal/agentapi"
	"github.com/KarakoramDev/Karakoram/internal/domain"
	"github.com/KarakoramDev/Karakoram/internal/engine"
	"github.com/KarakoramDev/Karakoram/internal/store"
	"time"
)

func (*Core) CanClaimOperation(c *domain.Cluster) (bool, error) {
	s, err := load(c)
	if err != nil {
		return false, err
	}
	bs, err := loadBackupState(c)
	if err != nil {
		return false, err
	}
	return canClaimOperation(s, bs), nil
}

// OperationClaimWaitReason explains native ownership from persisted state only.
func (*Core) OperationClaimWaitReason(c *domain.Cluster) (string, error) {
	s, err := load(c)
	if err != nil {
		return "", err
	}
	bs, err := loadBackupState(c)
	if err != nil {
		return "", err
	}
	switch {
	case bs.RestoreOperation != nil:
		return fmt.Sprintf("Waiting for restore %s to finish", bs.RestoreOperation.ID), nil
	case s.RestoreGTIDBlocked != "":
		return "Waiting for restore GTID certification to settle", nil
	case s.Formation.GTIDCertification != nil && pxcFormationMappingPending(s):
		return "Waiting for formation GTID certification to settle", nil
	case s.Replacement != nil:
		return fmt.Sprintf("Waiting for member replacement %s (stage %s) to finish", s.Replacement.Operation, s.Replacement.Stage), nil
	case s.TLSRotation != nil:
		return fmt.Sprintf("Waiting for TLS rotation %s (stage %s) to finish", s.TLSRotation.Operation, s.TLSRotation.Stage), nil
	case s.GaleraTLS != nil:
		return fmt.Sprintf("Waiting for Galera TLS rotation (stage %s) to finish", s.GaleraTLS.Stage), nil
	case s.Rolling != nil && s.Rolling.Stage != "backup":
		return fmt.Sprintf("Waiting for rolling maintenance (stage %s) to finish", s.Rolling.Stage), nil
	case s.Pending != nil:
		return "Waiting for member deployment or scale maintenance to finish", nil
	case s.Suspended:
		return "Waiting for the cluster to resume", nil
	case s.Formation.State != "formed":
		return "Waiting for cluster formation to finish", nil
	}
	for _, m := range s.Members {
		if m.ConfirmedVolumeLost && m.Stage != "joined" && !lostRuntimeFenced(m) {
			if m.ServiceID == "" {
				return fmt.Sprintf("Waiting for lost member %s's unknown runtime identity to be recovered", m.Name), nil
			}
			return fmt.Sprintf("Waiting for lost member %s's re-imported runtime to be fenced", m.Name), nil
		}
		if memberHoldsOperationClaim(m) {
			return "Waiting for member convergence or rollout drain to finish", nil
		}
	}
	return "", nil
}

func canClaimOperation(s *state, bs backupState) bool {
	if bs.RestoreOperation != nil || s.RestoreGTIDBlocked != "" {
		return false
	}
	if mapping := s.Formation.GTIDCertification; mapping != nil && pxcFormationMappingPending(s) {
		return false
	}
	if s.Pending != nil || s.GaleraTLS != nil || s.Suspended || s.Formation.State != "formed" || s.Replacement != nil || s.TLSRotation != nil || s.Rolling != nil && s.Rolling.Stage != "backup" {
		return false
	}
	for _, m := range s.Members {
		if memberHoldsOperationClaim(m) {
			return false
		}
	}
	return true
}

func memberHoldsOperationClaim(m *member) bool {
	// Sync cannot converge a confirmed-lost member; replacement must retire it.
	// Its abandoned deployment releases admission only after runtime fencing.
	return m.Stage != "joined" && !(m.ConfirmedVolumeLost && lostRuntimeFenced(m)) || m.ImportBatch != nil || m.ProxyDraining || m.ProxyDrainOperation != ""
}

func lostRuntimeFenced(m *member) bool {
	return m.LostRuntimeFence != nil && m.LostRuntimeFence.Complete && m.LostRuntimeFence.ServiceID != "" && m.ServiceID == ""
}

// A fully cleaned, terminal certification failure has completed native restore.
// It is not the pre-certification frozen recovery owner, which remains exclusive.
func terminalBlockedRestore(ctx context.Context, rc *engine.Context, bs backupState) (*domain.Operation, error) {
	if rc.Cluster.Spec.Provider != "pxc" || rc.Store == nil {
		return nil, nil
	}
	if bs.RestoreOperation == nil {
		return nil, nil
	}
	var cp backupCheckpoint
	if err := json.Unmarshal(bs.RestoreOperation.Checkpoint, &cp); err != nil {
		return nil, err
	}
	c := cp.GTIDCertification
	if cp.Step != "certify-blocked" || c == nil || !c.CleanupComplete || c.CleanupPending || c.RecoveryCleanupPending || c.LegacyCleanupPending || c.FencesOwned {
		return nil, nil
	}
	s, err := load(rc.Cluster)
	if err != nil {
		return nil, err
	}
	if s.RestoreGTIDFence != "" {
		return nil, nil
	}
	queued, err := rc.Store.GetOperation(ctx, bs.RestoreOperation.ID)
	if errors.Is(err, store.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if queued.Kind != domain.OperationRestore || queued.Cluster != rc.Cluster.Name || domain.NormalizedNamespace(queued.Namespace) != domain.NormalizedNamespace(rc.Cluster.Namespace) {
		return nil, nil
	}
	if queued.Phase != domain.PhaseFailed && queued.Phase != domain.PhaseCancelled {
		return nil, nil
	}
	return bs.RestoreOperation, nil
}

func (*Core) RecoveryOperationKind(ctx context.Context, rc *engine.Context) (string, error) {
	if rc.Cluster.Spec.Provider != "pxc" || rc.Store == nil {
		return "", nil
	}
	bs, err := loadBackupState(rc.Cluster)
	if err != nil {
		return "", err
	}
	owner, err := terminalBlockedRestore(ctx, rc, bs)
	if err != nil {
		return "", err
	}
	if owner != nil {
		return domain.OperationRestore, nil
	}
	// An untouched rejected remedy can have no native recovery checkpoint.
	// The durable unresolved-certification latch still admits restore only.
	if bs.RestoreOperation == nil {
		s, err := load(rc.Cluster)
		if err != nil {
			return "", err
		}
		if mapping := s.Formation.GTIDCertification; mapping != nil && mapping.Blocked != "" && pxcFormationCleanupComplete(s, mapping) {
			return domain.OperationRestore, nil
		}
		if s.RestoreGTIDBlocked != "" && s.RestoreGTIDFence == "" {
			return domain.OperationRestore, nil
		}
	}
	return "", nil
}

// Hand off only after the new Running restore has resolved its immutable source.
// Replace the backup-state owner atomically; retain both the old queue record
// and the sealed GTID incident rather than acknowledging or erasing evidence.
func handoffBlockedRestore(ctx context.Context, rc *engine.Context, op *domain.Operation, cp *backupCheckpoint) error {
	bs, err := loadBackupState(rc.Cluster)
	if err != nil {
		return err
	}
	owner, err := terminalBlockedRestore(ctx, rc, bs)
	if err != nil {
		return err
	}
	if owner == nil || owner.ID == op.ID || op.Kind != domain.OperationRestore || cp.Step != "preflight" || cp.Source == nil || cp.Request == nil ||
		cp.StopBoundary != "" && cp.StopBoundary != restoreStopUntouched {
		return engine.ErrConflict
	}
	queued, err := rc.Store.GetOperation(ctx, op.ID)
	if err != nil {
		return err
	}
	if queued.Phase != domain.PhaseRunning || queued.Kind != domain.OperationRestore || queued.Cluster != rc.Cluster.Name || domain.NormalizedNamespace(queued.Namespace) != domain.NormalizedNamespace(rc.Cluster.Namespace) {
		return engine.ErrConflict
	}
	previous := *owner
	cp.StopBoundary = restoreStopUntouched
	cp.PreviousBlockedRestore = &previous
	copy := *op
	copy.Checkpoint, copy.Step = backupResult(*cp, false).Checkpoint, cp.Step
	bs.RestoreOperation = &copy
	invalidateMySQLReadObservation(ctx, rc)
	return saveBackupState(rc.Cluster, bs)
}

// RunOperation's closed dispatch prevents unsupported maintenance from mutating data.
func (p *Core) RunOperation(ctx context.Context, rc *engine.Context, op *domain.Operation) (result engine.OpResult, err error) {
	lock, err := p.mutations.acquire(ctx, rc.Cluster.Ref())
	if err != nil {
		return result, err
	}
	defer p.mutations.release(lock)
	ctx = freshMySQLReads(ctx)
	invalidateMySQLReadObservation(ctx, rc)
	defer invalidateMySQLReadObservation(ctx, rc)
	previousOperation := rc.Operation
	rc.Operation = op
	defer func() { rc.Operation = previousOperation }()
	if err := p.finishPendingAccess(ctx, rc); err != nil {
		return engine.OpResult{}, err
	}
	switch op.Kind {
	case domain.OperationUpgradeAgents:
		return p.upgradeAgents(ctx, rc, op, false)
	case "recover-quorum":
		if p.Name() != "pxc" {
			return engine.OpResult{}, engine.ErrNotSupported
		}
		return p.recoverGaleraQuorum(ctx, rc, op)
	case domain.OperationBackup, domain.OperationDeleteBackup, domain.OperationRestore, "initial-restore":
		return p.runBackupOperation(ctx, rc, op)
	case domain.OperationReplaceMember:
		return p.replaceMember(ctx, rc, op)
	case domain.OperationRotateTLS:
		return p.rotateTLS(ctx, rc, op)
	case domain.OperationRestart:
	default:
		return engine.OpResult{}, engine.ErrNotSupported
	}
	s, err := load(rc.Cluster)
	if err != nil {
		return engine.OpResult{}, err
	}
	defer func() {
		if e := save(rc.Cluster, s); err == nil {
			err = e
		}
	}()
	if err := maintenanceAllowed(ctx, rc, s); err != nil {
		return engine.OpResult{}, err
	}
	if s.Rolling != nil || s.Replacement != nil || s.TLSRotation != nil || s.GaleraTLS != nil || s.Pending != nil {
		return engine.OpResult{}, engine.ErrUnavailable
	}
	var cp struct {
		Order         []string `json:"order"`
		Index         int      `json:"index"`
		Waiting       bool     `json:"waiting"`
		HandoffTarget string   `json:"handoffTarget,omitempty"`
	}
	if len(op.Checkpoint) > 0 {
		if err = json.Unmarshal(op.Checkpoint, &cp); err != nil {
			return engine.OpResult{}, err
		}
	}
	if len(cp.Order) == 0 {
		primary := ""
		for _, m := range s.Members {
			if m.Role == "proxy" {
				cp.Order = append(cp.Order, m.Name)
				continue
			}
			st, e := live(ctx, rc, m.Name)
			if e != nil || st.MemberState != "ONLINE" {
				return engine.OpResult{}, engine.ErrUnavailable
			}
			if onlinePrimary(st) {
				primary = m.Name
			} else {
				cp.Order = append(cp.Order, m.Name)
			}
		}
		if primary != "" {
			cp.Order = append(cp.Order, primary)
		}
		raw, e := json.Marshal(cp)
		return engine.OpResult{Checkpoint: raw, Step: "restart", RequeueAfter: 2 * time.Second}, e
	}
	if cp.Index >= len(cp.Order) {
		return engine.OpResult{Done: true}, nil
	}
	m := s.find(cp.Order[cp.Index])
	if m == nil {
		return engine.OpResult{}, engine.ErrNotFound
	}
	if cp.Waiting {
		ok, e := ready(ctx, rc, m)
		if e != nil {
			return engine.OpResult{}, e
		}
		if ok && clustered(s.Topology) && m.Role == "data" {
			if e := proxyRejoinReady(ctx, rc, s, m.Name); e != nil {
				return engine.OpResult{}, e
			}
		}
		if ok {
			cp.Index++
			cp.Waiting = false
			cp.HandoffTarget = ""
		}
	} else {
		if wait := rc.WaitForWindow(); wait.RequeueAfter > 0 {
			raw, err := json.Marshal(cp)
			return engine.OpResult{Checkpoint: raw, Step: "restart", Message: "Waiting for maintenance window", RequeueAfter: wait.RequeueAfter}, err
		}
		a, e := rc.Agents.Dial(ctx, rc.Cluster.Ref(), m.Name)
		if e != nil {
			return engine.OpResult{}, e
		}
		if s.Topology == "group" && m.Role == "data" {
			st, e := live(ctx, rc, m.Name)
			if e != nil {
				return engine.OpResult{}, e
			}
			if onlinePrimary(st) {
				if e := switchAway(ctx, rc, s, m.Name, &cp.HandoffTarget); e != nil {
					return engine.OpResult{}, e
				}
				raw, e := json.Marshal(cp)
				return engine.OpResult{Checkpoint: raw, Step: "switchover", RequeueAfter: 2 * time.Second}, e
			}
		}
		if clustered(s.Topology) && m.Role == "data" {
			if e := proxyHandoffReady(ctx, rc, s, m.Name, &cp.HandoffTarget); e != nil {
				if errors.Is(e, errProxyWriterChanged) {
					raw, err := json.Marshal(cp)
					return engine.OpResult{Checkpoint: raw, Step: "proxy-admission", Message: s.ProxyAdmissionWait, RequeueAfter: 2 * time.Second}, err
				}
				return engine.OpResult{}, e
			}
		}
		if s.Topology == "cluster" && m.Role == "data" {
			if e := survivorsOnline(ctx, rc, s, m.Name); e != nil {
				return engine.OpResult{}, e
			}
		}
		process := "mysqld"
		if m.Role == "proxy" {
			process = "proxysql"
		}
		if e = a.Process(ctx, agentapi.ProcessAction{Process: process, Action: "restart", RequestID: op.ID + "/restart/" + m.Name}); e != nil {
			return engine.OpResult{}, e
		}
		cp.Waiting = true
	}
	raw, err := json.Marshal(cp)
	return engine.OpResult{Checkpoint: raw, Step: "restart", RequeueAfter: 2 * time.Second}, err
}
