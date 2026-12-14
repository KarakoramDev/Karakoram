// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package postgres

import (
	"context"
	"errors"
	"fmt"
	"net/url"

	"github.com/KarakoramDev/Karakoram/internal/engine"
	"github.com/KarakoramDev/Karakoram/internal/engine/postgres/pgspec"
	"github.com/KarakoramDev/Karakoram/internal/infra"
)

// fenceRetirement is shared by replacement and scale-in. Each transition lives
// in cluster state; no membership or infrastructure removal may precede stopped.
func fenceRetirement(ctx context.Context, rc *engine.Context, s *state, m *member) (bool, error) {
	switch m.Retirement {
	case "":
		return publishRetirement(ctx, rc, s, m, "switchover")
	case "switchover", "untag":
		// A primary must remain failover-eligible: Patroni suppresses member
		// replication slots on a nofailover primary. This also recovers an old
		// checkpoint which already tagged a member that later became leader.
		if err := reloadRetirement(ctx, rc, s, m); err != nil {
			return retirementRuntimeFallback(ctx, rc, s, m, err)
		}
		st, err := live(ctx, rc, m.Name)
		if err != nil {
			return retirementRuntimeFallback(ctx, rc, s, m, err)
		}
		if !st.Running && !retirementLeader(st, m.Name) {
			return retirementRuntimeFallback(ctx, rc, s, m, nil)
		}
		if !st.RetirementTagsCleared {
			return false, nil
		}
		if retirementLeader(st, m.Name) {
			return false, switchAway(ctx, rc, s, m.Name)
		}
		if !retirementReplica(st, m.Name) {
			return false, nil
		}
		return publishRetirement(ctx, rc, s, m, "tags")
	case "tags", "stop":
		st, err := live(ctx, rc, m.Name)
		if err != nil {
			return retirementRuntimeFallback(ctx, rc, s, m, err)
		}
		if st.RetirementStopped && !st.Running && !retirementLeader(st, m.Name) {
			m.Retirement = "stopped"
			return false, nil
		}
		if !st.Running && !retirementLeader(st, m.Name) {
			return retirementRuntimeFallback(ctx, rc, s, m, nil)
		}
		// Recheck before publishing/reloading tags and before stopping. If
		// leadership changed, first remove tags durably, then switch away.
		if retirementLeader(st, m.Name) {
			return publishRetirement(ctx, rc, s, m, "untag")
		}
		if !retirementReplica(st, m.Name) {
			return false, nil
		}
		if m.Retirement == "tags" {
			if err := reloadRetirement(ctx, rc, s, m); err != nil {
				return retirementRuntimeFallback(ctx, rc, s, m, err)
			}
			st, err = live(ctx, rc, m.Name)
			if err != nil {
				return retirementRuntimeFallback(ctx, rc, s, m, err)
			}
			if retirementLeader(st, m.Name) {
				return publishRetirement(ctx, rc, s, m, "untag")
			}
			if st.FailoverFenced && retirementReplica(st, m.Name) {
				m.Retirement = "stop"
			}
			return false, nil
		}
		if !st.FailoverFenced {
			return publishRetirement(ctx, rc, s, m, "switchover")
		}
		if err := pgAction(ctx, rc, m.Name, pgspec.ActionRetireStop, struct{}{}, nil); err != nil {
			return false, err
		}
		st, err = live(ctx, rc, m.Name)
		if err != nil {
			return false, err
		}
		if st.RetirementStopped && !st.Running && !retirementLeader(st, m.Name) {
			m.Retirement = "stopped"
		}
		return false, nil
	case "stopped", "removed-etcd":
		if m.RetirementOp != nil {
			return retirementRuntimeStopped(ctx, rc, s, m)
		}
		st, err := live(ctx, rc, m.Name)
		if err != nil {
			return retirementRuntimeFallback(ctx, rc, s, m, err)
		}
		if !st.RetirementStopped || st.Running || retirementLeader(st, m.Name) {
			return publishRetirement(ctx, rc, s, m, "untag")
		}
		return survivingPrimary(ctx, rc, s, m.Name)
	case "runtime-stop":
		if ok, err := survivingPrimary(ctx, rc, s, m.Name); err != nil || !ok {
			return false, err
		}
		// Stopping a runtime can remove its DNS registration. Drain proxies
		// before stopping, not merely before deleting the infrastructure.
		if drained, err := drainProxyBackend(ctx, rc, s, m); err != nil || !drained {
			return false, err
		}
		if err := verifyMember(ctx, rc, m); err != nil {
			return false, err
		}
		runtime, err := engine.ObserveRetiringService(ctx, rc.Backend, m.Name, m.ServiceID, m.Volume, m.VolumeID, m.RuntimeRecovery.VolumeLost)
		if err != nil {
			return false, err
		}
		if runtime == nil {
			absent, err := infra.ConfirmServiceAbsent(ctx, rc.Backend, m.Name, m.ServiceID)
			if err != nil {
				return false, err
			}
			if !absent {
				return false, engine.ErrUnavailable
			}
			// An already absent backend runtime cannot reschedule. Preserve
			// the infrastructure-fence path for later checkpoint rechecks.
			m.RetirementOp = &infra.Op{}
			m.Retirement = "runtime-stopped"
			return false, nil
		}
		if m.RuntimeRecovery.VolumeLost && runtime.Status == infra.StatusReadyToDeploy {
			// Runtime recovery re-imported this runtime before its volume was
			// lost, and it was never successfully deployed. Backends refuse
			// to stop it (Zerops: serviceStackIsReadyToDeploy), so fence it by
			// deleting its exact recorded identity instead, while its agent
			// can't be reached. Persist the intent first so a lost delete
			// response resumes rather than repeats.
			if err := lostRuntimeDeletable(ctx, rc, m, runtime); err != nil {
				return false, err
			}
			m.RetirementOp = nil
			m.Retirement = "runtime-delete"
			return false, nil
		}
		op, err := rc.Backend.Stop(ctx, m.Name)
		if err != nil {
			return false, err
		}
		m.RetirementOp = &op
		m.Retirement = "runtime-wait"
		return false, nil
	case "runtime-wait":
		if m.RetirementOp == nil {
			return false, fmt.Errorf("missing retirement stop receipt")
		}
		st, err := rc.Backend.OpStatus(ctx, *m.RetirementOp)
		if err != nil {
			return false, err
		}
		if st.Failed {
			m.RetirementOp = nil
			m.Retirement = "runtime-stop"
			return false, fmt.Errorf("retirement runtime stop failed")
		}
		if !st.Done {
			return false, nil
		}
		if stopped, err := retirementRuntimeStopped(ctx, rc, s, m); err != nil || !stopped {
			return false, err
		}
		m.Retirement = "runtime-stopped"
		return false, nil
	case "runtime-delete":
		return deleteLostRuntime(ctx, rc, s, m)
	case "runtime-stopped":
		return retirementRuntimeStopped(ctx, rc, s, m)
	default:
		return false, fmt.Errorf("unknown retirement checkpoint %q", m.Retirement)
	}
}

// An engine action failure or demotion alone does not select the backend fence.
// An unreachable agent, lost data, or an explicitly stopped/failed Patroni
// supervisor can select it, but none proves stopped: removal still requires an
// authoritative runtime Stop receipt, terminal observation and surviving writer.
func retirementRuntimeFallback(ctx context.Context, rc *engine.Context, s *state, m *member, cause error) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if m.RuntimeRecovery.VolumeLost {
		if ok, err := survivingPrimary(ctx, rc, s, m.Name); err != nil || !ok {
			return false, err
		}
		m.Retirement = "runtime-stop"
		return false, nil
	}
	if rc.Agents == nil {
		return false, errors.Join(cause, engine.ErrUnavailable)
	}
	a, err := rc.Agents.Dial(ctx, rc.Cluster.Ref(), m.Name)
	if err == nil {
		status, statusErr := engine.ObserveAgentStatus(ctx, a, "PostgreSQL", m.Name)
		err = statusErr
		if err == nil {
			process, known := status.Processes["patroni"]
			if !known || process.PID != 0 || process.State != "stopped" && process.State != "failed" {
				return false, cause
			}
		}
		if err != nil {
			var transport *url.Error
			if !errors.As(err, &transport) {
				return false, errors.Join(cause, err)
			}
		}
	}
	if ok, err := survivingPrimary(ctx, rc, s, m.Name); err != nil || !ok {
		return false, err
	}
	m.Retirement = "runtime-stop"
	return false, nil
}

// deleteLostRuntime completes the exact-identity deletion fence of a lost
// member's never-deployed runtime. Completion requires the recorded identity
// confirmed absent; the result is the same fence as a stopped runtime.
func deleteLostRuntime(ctx context.Context, rc *engine.Context, s *state, m *member) (bool, error) {
	if ok, err := survivingPrimary(ctx, rc, s, m.Name); err != nil || !ok {
		return false, err
	}
	runtime, err := engine.ObserveRetiringService(ctx, rc.Backend, m.Name, m.ServiceID, m.Volume, m.VolumeID, m.RuntimeRecovery.VolumeLost)
	if err != nil {
		return false, err
	}
	if runtime == nil {
		absent, err := infra.ConfirmServiceAbsent(ctx, rc.Backend, m.Name, m.ServiceID)
		if err != nil {
			return false, err
		}
		if !absent {
			return false, engine.ErrUnavailable
		}
		if m.RetirementOp == nil {
			m.RetirementOp = &infra.Op{}
		}
		m.Retirement = "runtime-stopped"
		return false, nil
	}
	if runtime.ID != m.ServiceID {
		return false, foreignLostRuntime(m, runtime)
	}
	if m.RetirementOp != nil {
		st, err := rc.Backend.OpStatus(ctx, *m.RetirementOp)
		if err != nil {
			return false, err
		}
		if st.Failed {
			m.RetirementOp = nil
			return false, fmt.Errorf("deleting never-deployed runtime %s (service ID %s) of lost member failed; retrying", m.Name, m.ServiceID)
		}
		if st.Done && m.RetirementOp.ServiceID != "" && m.RetirementOp.ServiceID != runtime.ID {
			// This receipt deleted an earlier incarnation; re-admit the
			// current one through every deletion check.
			m.RetirementOp = nil
			return false, nil
		}
		if st.Done && runtime.Status != infra.StatusDeleting {
			return false, fmt.Errorf("%w: deleted runtime %s (service ID %s) of lost member %s is still listed as %s; waiting for its absence", engine.ErrUnavailable, m.Name, m.ServiceID, m.Name, runtime.Status)
		}
		// Accepted: wait until the recorded identity is confirmed absent.
		return false, nil
	}
	switch runtime.Status {
	case infra.StatusReadyToDeploy:
	case infra.StatusDeleting:
		// A submission whose receipt was lost is already deleting it.
		return false, nil
	case infra.StatusActive, infra.StatusRunning, infra.StatusStopped:
		// Deployed since the intent: fence it through the regular stop.
		m.Retirement = "runtime-stop"
		return false, nil
	default:
		return false, fmt.Errorf("%w: runtime %s (service ID %s) of lost member %s is %s; waiting before deleting it", engine.ErrUnavailable, m.Name, m.ServiceID, m.Name, runtime.Status)
	}
	if err := lostRuntimeDeletable(ctx, rc, m, runtime); err != nil {
		return false, err
	}
	if err := rc.Backend.DeletePublicPorts(ctx, m.Name); err != nil {
		return false, err
	}
	// The backend deletes only while the hostname still has this ID.
	op, err := rc.Backend.DeleteServiceByID(ctx, m.Name, m.ServiceID)
	if err != nil {
		return false, err
	}
	m.RetirementOp = &op
	return false, nil
}

// lostRuntimeDeletable admits deletion of a lost member's runtime only for
// its exact recorded identity, with the volume loss freshly reconfirmed
// against the recorded volume identity, and while a transport-level failure
// shows that the member's own agent can't be reached.
func lostRuntimeDeletable(ctx context.Context, rc *engine.Context, m *member, runtime *infra.Service) error {
	if m.ServiceID == "" || m.VolumeID == "" {
		return fmt.Errorf("%w: lost member %s runtime or volume identity is unknown; refusing to delete runtime %s. Verify that it belongs to this cluster and delete it on the platform; the replacement then continues", engine.ErrConflict, m.Name, m.Name)
	}
	if runtime.ID != m.ServiceID || runtime.Hostname != m.Name || runtime.Kind != infra.KindRuntime {
		return foreignLostRuntime(m, runtime)
	}
	if err := reconfirmVolumeLoss(ctx, rc, m); err != nil {
		return err
	}
	if rc.Agents == nil {
		return fmt.Errorf("%w: cannot verify that lost member %s agent is unreachable", engine.ErrUnavailable, m.Name)
	}
	probe, cancel := context.WithTimeout(ctx, engine.ObservationTimeout)
	defer cancel()
	client, err := rc.Agents.Dial(probe, rc.Cluster.Ref(), m.Name)
	if err == nil {
		defer client.Close()
		_, err = client.Status(probe)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	var transport *url.Error
	if err == nil {
		return fmt.Errorf("%w: lost member %s agent still answers while runtime %s exists; waiting before deleting it", engine.ErrUnavailable, m.Name, m.ServiceID)
	}
	if !errors.As(err, &transport) && !errors.Is(err, engine.ErrUnavailable) {
		// An HTTP answer, a local credential failure or an undecodable
		// response proves nothing about the agent being gone.
		return fmt.Errorf("lost member %s agent reachability is unproven; waiting before deleting runtime %s: %w", m.Name, m.ServiceID, err)
	}
	return nil
}

func foreignLostRuntime(m *member, runtime *infra.Service) error {
	return fmt.Errorf("%w: runtime %s now has service ID %s, not the recorded %s of lost member %s; refusing to delete it. Inspect that service on the platform", engine.ErrConflict, m.Name, runtime.ID, m.ServiceID, m.Name)
}

func retirementRuntimeStopped(ctx context.Context, rc *engine.Context, s *state, m *member) (bool, error) {
	runtime, err := engine.ObserveRetiringService(ctx, rc.Backend, m.Name, m.ServiceID, m.Volume, m.VolumeID, m.RuntimeRecovery.VolumeLost)
	if err != nil {
		return false, err
	}
	if runtime != nil {
		if runtime.ID != m.ServiceID {
			return false, infra.ErrConflict
		}
		if runtime.Status != infra.StatusStopped {
			m.Retirement = "runtime-stop"
			m.RetirementOp = nil
			return false, nil
		}
	}
	if runtime == nil {
		absent, err := infra.ConfirmServiceAbsent(ctx, rc.Backend, m.Name, m.ServiceID)
		if err != nil {
			return false, err
		}
		if !absent {
			return false, engine.ErrUnavailable
		}
	}
	return survivingPrimary(ctx, rc, s, m.Name)
}

func survivingPrimary(ctx context.Context, rc *engine.Context, s *state, old string) (bool, error) {
	for _, m := range s.memberGroup(old).data() {
		if m.Name == old || m.Removing || m.Retirement != "" {
			continue
		}
		st, err := live(ctx, rc, m.Name)
		if err == nil && st.Running && st.Role == "primary" && st.Leader == m.Name && st.EtcdHealthy {
			return true, nil
		}
	}
	return false, engine.ErrUnavailable
}

func retirementLeader(st pgspec.StatusResponse, name string) bool {
	return st.Role == "primary" || st.Leader == name
}

func retirementReplica(st pgspec.StatusResponse, name string) bool {
	return st.Running && st.Role == "replica" && st.Streaming && st.Leader != "" && st.Leader != name
}

func retirementTagsDesired(m *member) bool {
	switch m.Retirement {
	case "tags", "stop":
		return true
	case "stopped", "removed-etcd":
		return m.RetirementOp == nil
	}
	return false
}

func publishRetirement(ctx context.Context, rc *engine.Context, s *state, m *member, stage string) (bool, error) {
	m.Retirement = stage
	s.ConfigVersion++
	m.ConfigVersion = s.ConfigVersion
	return false, save(rc.Cluster, s)
}

func reloadRetirement(ctx context.Context, rc *engine.Context, s *state, m *member) error {
	if err := reloadPublished(ctx, rc, s, m); err != nil {
		return err
	}
	return pgAction(ctx, rc, m.Name, pgspec.ActionRetireFence, struct{}{}, nil)
}
