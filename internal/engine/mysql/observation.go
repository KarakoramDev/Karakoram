// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors
package mysql

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/agentapi"
	"github.com/KarakoramDev/Karakoram/internal/engine"
	"github.com/KarakoramDev/Karakoram/internal/engine/mysql/myspec"
	"github.com/KarakoramDev/Karakoram/internal/infra"
)

type memberObservation struct {
	status                 myspec.StatusResponse
	agent                  agentapi.Status
	agentAt                time.Time
	agentObserved          bool
	err                    error
	metadataErr            error
	nativeErr              error
	nativeObserved         bool
	infrastructure         memberInfrastructure
	infrastructureErr      error
	infrastructureObserved bool
}

type memberInfrastructure struct {
	service    *infra.Service
	containers []infra.Container
	absent     bool
}

// donorStatus excludes missing platform identities before consulting logical
// endpoints, which can still answer with stale positive replication state.
func donorStatus(ctx context.Context, rc *engine.Context, m *member) (myspec.StatusResponse, error) {
	if err := donorRuntimePresent(ctx, rc, m); err != nil {
		return myspec.StatusResponse{}, err
	}
	return live(ctx, rc, m.Name)
}

func donorRuntimePresent(ctx context.Context, rc *engine.Context, m *member) error {
	absent, err := infra.ConfirmServiceAbsent(ctx, rc.Backend, m.Name, m.ServiceID)
	if err != nil {
		return err
	}
	if absent {
		return engine.ErrUnavailable
	}
	return nil
}

func live(ctx context.Context, rc *engine.Context, name string) (myspec.StatusResponse, error) {
	var out myspec.StatusResponse
	err := mysqlAction(ctx, rc, name, myspec.ActionStatus, struct{}{}, &out)
	if err == nil && rc.Cluster.Spec.Provider == "pxc" {
		err = observeGalera(ctx, rc, name, &out)
	}
	return out, err
}
func onlinePrimary(st myspec.StatusResponse) bool {
	return st.WriterEligible(false)
}

func intentionallyStoppedRetiree(m *member) bool {
	return m.Removing && (m.Retirement == "stop" || m.Retirement == "delete" || m.Retirement == "credentials")
}
func observeStatusMembers(ctx context.Context, rc *engine.Context, members []*member) []memberObservation {
	out := make([]memberObservation, len(members))
	var wg sync.WaitGroup
	limit := make(chan struct{}, infra.ObservationConcurrency)
	for i, m := range members {
		if m.ServiceID == "" || m.Stage == "planned" || m.Stage == "imported" {
			out[i].err = engine.ErrUnavailable
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			select {
			case limit <- struct{}{}:
			case <-ctx.Done():
				out[i].err = ctx.Err()
				return
			}
			defer func() { <-limit }()
			var batch sync.WaitGroup
			var metadataErr, nativeErr error
			// These checkpoints intentionally have no serving agent. Probing
			// their vanished DNS can consume the shared pre-Status/Sync budget
			// before runtime discovery reads healthy survivors' volumes.
			// Keep platform observation, and report native/agent unavailability;
			// retirement still requires fresh receipt and survivor proofs.
			stoppedRetiree := intentionallyStoppedRetiree(m)
			batch.Add(3)
			go func() {
				defer batch.Done()
				if stoppedRetiree {
					metadataErr = engine.ErrUnavailable
					return
				}
				out[i].agent, out[i].agentAt, metadataErr = mysqlAgentStatus(ctx, rc, m.Name)
				out[i].agentObserved = metadataErr == nil
			}()
			go func() {
				defer batch.Done()
				if stoppedRetiree {
					nativeErr = engine.ErrUnavailable
					return
				}
				if m.Role == "proxy" {
					var healthy bool
					healthy, nativeErr = proxyApplied(ctx, rc, m)
					if nativeErr == nil && !healthy {
						nativeErr = engine.ErrUnavailable
					}
				} else {
					out[i].status, nativeErr = live(ctx, rc, m.Name)
				}
				out[i].nativeObserved = nativeErr == nil
			}()
			go func() {
				defer batch.Done()
				out[i].infrastructure, _, out[i].infrastructureErr = mysqlReadValue(ctx, rc, m.Name, "platform-status", func(probe context.Context) (memberInfrastructure, error) {
					var value memberInfrastructure
					// Service/storage validation and task inventory are independent
					// reads; overlap them within the shared absolute pass deadline.
					var serviceErr, containersErr error
					var reads sync.WaitGroup
					reads.Add(2)
					go func() {
						defer reads.Done()
						value.service, serviceErr = mysqlReadService(probe, rc, m.Name)
						if m.Role == "proxy" && value.service != nil {
							desired := desiredComponent(rc, m)
							if engine.ProxyRolloutSuperseded(serviceErr, m.Name, desired.Replicas, desired.Resources) {
								// Retain StatusFailed; a corrected target is
								// allowed to plan, not to claim serving health.
								serviceErr = nil
							}
						}
					}()
					go func() {
						defer reads.Done()
						value.containers, containersErr = rc.Backend.Containers(probe, m.Name)
					}()
					reads.Wait()
					if errors.Is(containersErr, infra.ErrNotFound) && serviceErr == nil && value.service == nil {
						value.absent, serviceErr = infra.ConfirmServiceAbsent(probe, rc.Backend, m.Name, m.ServiceID)
						if value.absent && serviceErr == nil {
							value.containers, containersErr = nil, nil
						}
					}
					return value, errors.Join(serviceErr, containersErr)
				})
				out[i].infrastructureObserved = out[i].infrastructureErr == nil
			}()
			batch.Wait()
			if out[i].infrastructure.absent {
				// A stale endpoint must not supply writer/quorum evidence for a
				// runtime the platform has confirmed absent in this sweep.
				out[i].status = myspec.StatusResponse{}
				out[i].agent = agentapi.Status{}
				out[i].agentObserved, out[i].nativeObserved = false, false
				metadataErr, nativeErr = engine.ErrUnavailable, engine.ErrUnavailable
			}
			out[i].metadataErr, out[i].nativeErr = metadataErr, nativeErr
			out[i].err = errors.Join(metadataErr, nativeErr)
		}()
	}
	wg.Wait()
	return out
}
func ready(ctx context.Context, rc *engine.Context, m *member) (bool, error) {
	if m.Role == "proxy" {
		applied, err := proxyApplied(ctx, rc, m)
		if errors.Is(err, errProxyConfigPending) {
			_, _, err = engine.VisitLiveInstancesConcurrent(ctx, rc, m.Name, func(a *agentapi.Client) (bool, error) {
				status, _, e := mysqlReadClientStatus(ctx, rc, m.Name, a)
				if e != nil {
					return false, e
				}
				if status.ConfigVersion < m.ConfigVersion {
					invalidateMySQLReadObservation(ctx, rc)
					return false, a.Reload(ctx)
				}
				return true, nil
			})
			return false, err
		}
		return applied, err
	}
	st, _, err := mysqlAgentStatus(ctx, rc, m.Name)
	if err != nil {
		return false, nil
	}
	if st.ConfigVersion < m.ConfigVersion {
		invalidateMySQLReadObservation(ctx, rc)
		a, err := rc.Agents.Dial(ctx, rc.Cluster.Ref(), m.Name)
		if err != nil {
			return false, err
		}
		return false, a.Reload(ctx)
	}
	native, err := live(ctx, rc, m.Name)
	if err != nil || native.MemberState != "ONLINE" {
		return false, nil
	}
	if native.ServerUUID != "" {
		m.ServerUUID = native.ServerUUID
	}
	if native.DataIdentity.Initialized {
		m.Initialized = true
	}
	return true, nil
}

func configApplied(ctx context.Context, rc *engine.Context, m *member) (bool, error) {
	status, _, err := mysqlAgentStatus(ctx, rc, m.Name)
	if err != nil {
		return false, err
	}
	if status.ConfigVersion < m.ConfigVersion {
		invalidateMySQLReadObservation(ctx, rc)
		a, err := rc.Agents.Dial(ctx, rc.Cluster.Ref(), m.Name)
		if err != nil {
			return false, err
		}
		return false, a.Reload(ctx)
	}
	return true, nil
}
