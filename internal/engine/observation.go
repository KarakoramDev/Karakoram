// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package engine

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/agentapi"
	"github.com/KarakoramDev/Karakoram/internal/domain"
	"github.com/KarakoramDev/Karakoram/internal/infra"
)

// ObservationTimeout includes cold namespace/TLS setup and the native response.
// Keep headroom inside the sweep without extending the persisted readiness lease.
const ObservationTimeout = 4 * time.Second

// ErrObservationBudgetExhausted means no new health proof was obtained because
// this pass's remaining read budget ended after an observation was invalidated.
// It is not evidence of member failure and must never renew an old sample.
var ErrObservationBudgetExhausted = errors.New("observation deferred: pass read budget exhausted")

// ObservationFailure carries only fresh negative facts from an otherwise
// deferred sweep. Agent is true when agent reachability itself was disproved.
type ObservationFailure struct {
	Member string
	Agent  bool
}

type ObservationBudgetError struct {
	Failures []ObservationFailure
	Cause    error
}

func (e *ObservationBudgetError) Error() string {
	if e.Cause != nil {
		return ErrObservationBudgetExhausted.Error() + ": " + e.Cause.Error()
	}
	return ErrObservationBudgetExhausted.Error()
}
func (e *ObservationBudgetError) Unwrap() error { return e.Cause }
func (e *ObservationBudgetError) Is(target error) bool {
	return target == ErrObservationBudgetExhausted
}

// ObserveAgentStatus bounds a short configuration/process observation without
// shortening the caller's subsequent administration or engine operations.
func ObserveAgentStatus(ctx context.Context, client *agentapi.Client, engineName, member string) (agentapi.Status, error) {
	readCtx, cancel := context.WithTimeout(ctx, ObservationTimeout)
	defer cancel()
	status, err := client.Status(readCtx)
	if errors.Is(err, context.DeadlineExceeded) {
		return status, fmt.Errorf("%s generic status read exceeded %s budget: inspect member %s responsiveness/connectivity: %w", engineName, ObservationTimeout, member, err)
	}
	return status, err
}

// A sweep gets five seconds and one immediate retry, except while a durable
// platform receipt is pending. Never carry a failed sample across cycles to
// suppress flapping: only successful fresh reads may restore readiness.
const ObservationSweepTimeout = 5 * time.Second
const ReadinessInterval = 5 * time.Second

// Request-count harnesses exercise real transports under arbitrarily slow race
// instrumentation. Let their test clocks separate the sweep's deadline from
// the traffic being measured without making the production budget configurable.
// Production clocks do not implement this test-only structural interface.
func observationSweepTimeout(clock Clock) time.Duration {
	if testClock, ok := clock.(interface{ ObservationSweepTimeoutForTest() time.Duration }); ok {
		return testClock.ObservationSweepTimeoutForTest()
	}
	return ObservationSweepTimeout
}

// InitialDataSourceObserver reports durable native restore completion, not
// process health or the desired generation observed by an earlier operation.
// A provider supporting dataSource must implement this fail-closed contract.
type InitialDataSourceObserver interface {
	InitialDataSourceApplied(*domain.Cluster) (bool, error)
}

// InitialDataSourceMigrator upgrades validated pre-marker native receipts before
// historical convergence-tracker retirement is interpreted as an aborted restore.
// It must not enqueue, replay native work, or infer success from process health.
type InitialDataSourceMigrator interface {
	MigrateInitialDataSource(context.Context, *Context) error
}

// InitialDataSourceRecoveryPolicy permits only an already-owned, frozen native
// recovery journal to progress through Sync after its queue operation retired.
// Providers must return before ordinary convergence while this policy is true.
type InitialDataSourceRecoveryPolicy interface {
	InitialDataSourceRecoveryPending(*domain.Cluster) (bool, error)
}

// InitialDataSourceUnproven marks only a legacy superseded create without any
// native restore receipt. Runtime management must continue, but initial data
// recovery must never be replayed against a database that may now be in use.
func InitialDataSourceUnproven(c *domain.Cluster) bool {
	if state := c.Status.InitialDataSource; state != nil && state.AbortMessage != "" {
		return false
	}
	unproven := false
	if c.Spec.DataSource != nil {
		for _, condition := range c.Status.Conditions {
			if condition.Type == "InitialDataSource" && condition.Reason == "RestoreAborted" && condition.Status == "False" {
				return false
			}
			if condition.Type == "InitialDataSource" && condition.Reason == "LegacyRestoreUnproven" && condition.Status == "False" {
				unproven = true
			}
		}
	}
	return unproven
}

// ApplyInitialDataSourceStatus prevents an empty but healthy target from being
// published as Ready after supersession, cancellation or control-plane restart.
func ApplyInitialDataSourceStatus(p Provider, c *domain.Cluster, status *domain.ClusterStatus) error {
	status.InitialDataSource = c.Status.InitialDataSource
	if c.Spec.DataSource == nil || c.Deleting || status.Phase == domain.PhaseSuspended {
		return nil
	}
	applied := false
	var err error
	if observer, ok := p.(InitialDataSourceObserver); ok {
		applied, err = observer.InitialDataSourceApplied(c)
	}
	for _, condition := range c.Status.Conditions {
		if condition.Type == "InitialDataSource" && condition.Reason == "RestoreAborted" && condition.Status == "False" {
			applied, err = false, errors.New(condition.Message)
		}
	}
	if state := c.Status.InitialDataSource; state != nil && state.AbortMessage != "" {
		applied, err = false, errors.New(state.AbortMessage)
		abort := domain.Condition{Type: "InitialDataSource", Status: "False", Reason: "RestoreAborted", Message: state.AbortMessage}
		found := false
		for i := range status.Conditions {
			if status.Conditions[i].Type == abort.Type {
				status.Conditions[i] = abort
				found = true
			}
		}
		if !found {
			status.Conditions = append(status.Conditions, abort)
		}
	}
	if applied && err == nil {
		return nil
	}
	message := "Initial data source has not completed; healthy database processes do not prove that the requested data was restored"
	reason := "RestoreIncomplete"
	if status.Phase != domain.PhaseFailed && status.Phase != domain.PhaseRestoring {
		status.Phase = domain.PhaseCreating
	}
	if err != nil {
		status.Phase, message = domain.PhaseFailed, err.Error()
	}
	for _, condition := range c.Status.Conditions {
		if condition.Type == "InitialDataSource" && condition.Reason == "RestoreAborted" && condition.Status == "False" {
			status.Phase, message = domain.PhaseFailed, condition.Message
			found := false
			for _, next := range status.Conditions {
				found = found || next.Type == "InitialDataSource"
			}
			if !found {
				status.Conditions = append(status.Conditions, condition)
			}
		}
	}
	if InitialDataSourceUnproven(c) {
		status.Phase, reason, err = domain.PhaseDegraded, "LegacyRestoreUnproven", nil
		for _, condition := range c.Status.Conditions {
			if condition.Type == "InitialDataSource" && condition.Reason == reason {
				message = condition.Message
				found := false
				for _, next := range status.Conditions {
					found = found || next.Type == condition.Type
				}
				if !found {
					status.Conditions = append(status.Conditions, condition)
				}
				break
			}
		}
	}
	status.Message = message
	status.ObservedGeneration = c.Status.ObservedGeneration
	found := false
	for i := range status.Conditions {
		condition := &status.Conditions[i]
		if condition.Type == "Ready" {
			condition.Status, condition.Reason, condition.Message = "False", reason, message
			found = true
		}
	}
	if !found {
		status.Conditions = append(status.Conditions, domain.Condition{Type: "Ready", Status: "False", Reason: reason, Message: message})
	}
	return err
}

const ReadinessMaxAge = ReadinessInterval + 2*ObservationSweepTimeout

func readinessCondition(c domain.Condition) bool {
	switch c.Type {
	case "Healthy", "Ready", "ClusterHealth", "ComponentsReady", "Quorum",
		"EtcdQuorum", "EtcdMembers", "Failover", "Replication", "ReplicationSlots",
		"WALCapacity", "WALArchive", "ProxyWriter", "CredentialsPublished", "PITR", "NamespaceReady":
		return true
	}
	return strings.HasPrefix(c.Type, "Replication/") || strings.HasPrefix(c.Type, "Router/") || c.Reason == "WritablePrimary"
}

// ApplyAgentDiagnostic keeps engine configuration failures in control-plane
// health, not platform deployment readiness. A running old process must not hide
// an Apply failure or make a member/cluster Ready.
func ApplyAgentDiagnostic(member *domain.MemberStatus, diagnostic string) {
	if diagnostic == "" {
		return
	}
	member.Health = false
	if strings.Contains(member.Agent.Message, diagnostic) {
		return
	}
	if member.Agent.Message != "" {
		member.Agent.Message += "; "
	}
	member.Agent.Message += "Configuration apply: " + diagnostic
}

// DeferredObservation retains last-published member facts and their original
// lease. Overall readiness is Unknown, not a new positive or negative sample.
// FreshStatus still expires these historical facts at the normal lease limit.
func DeferredObservation(status domain.ClusterStatus, at time.Time) domain.ClusterStatus {
	status.Conditions = slices.Clone(status.Conditions)
	status.Members = slices.Clone(status.Members)
	if status.Phase == domain.PhaseReady {
		status.Phase = domain.PhaseDegraded
	}
	found := false
	for i := range status.Conditions {
		condition := &status.Conditions[i]
		if readinessCondition(*condition) && (condition.Status == "True" || condition.Type == "Healthy") {
			found = found || condition.Type == "Healthy"
			condition.Status, condition.Reason, condition.Message, condition.LastTransitionTime = "Unknown", "ObservationBudgetExhausted", "Read budget exhausted; the previous observation was not renewed", at
		}
	}
	if !found {
		status.Conditions = append(status.Conditions, domain.Condition{Type: "Healthy", Status: "Unknown", Reason: "ObservationBudgetExhausted", Message: "Read budget exhausted; the previous observation was not renewed", LastTransitionTime: at})
	}
	status.Message = "Availability observation deferred; previous health facts retain their original lease"
	return status
}

// RebaseDeferredObservation prevents a deferred worker snapshot from overwriting
// a newer publication made during Sync. Only fresh negative facts and durable
// safety failures cross the rebase; no invalidated positive proof is reused.
func RebaseDeferredObservation(latest, partial domain.ClusterStatus, failures []ObservationFailure, at time.Time) domain.ClusterStatus {
	status := DeferredObservation(latest, at)
	if partial.Phase == domain.PhaseFailed || partial.Phase == domain.PhaseError {
		status.Phase = partial.Phase
	}
	if partial.InitialDataSource != nil {
		status.InitialDataSource = partial.InitialDataSource
	}
	for _, condition := range partial.Conditions {
		if condition.Status != "False" || readinessCondition(condition) {
			continue
		}
		found := false
		for i := range status.Conditions {
			if status.Conditions[i].Type == condition.Type {
				found = true
				if condition.LastTransitionTime.After(status.Conditions[i].LastTransitionTime) {
					status.Conditions[i] = condition
				}
				break
			}
		}
		if !found {
			status.Conditions = append(status.Conditions, condition)
		}
	}
	for _, failure := range failures {
		for i := range status.Members {
			if status.Members[i].Name == failure.Member {
				status.Members[i].Health = false
				if failure.Agent {
					status.Members[i].Agent.Healthy = false
				}
			}
		}
	}
	return status
}

// UnknownObservation retains diagnostics, but withdraws positive availability
// claims. Clone slices because API projections must not mutate stored snapshots.
func UnknownObservation(status domain.ClusterStatus, at time.Time, reason string) domain.ClusterStatus {
	status.Conditions = slices.Clone(status.Conditions)
	status.Members = slices.Clone(status.Members)
	if status.Phase == domain.PhaseReady {
		status.Phase = domain.PhaseDegraded
	}
	found := false
	for i := range status.Conditions {
		c := &status.Conditions[i]
		if readinessCondition(*c) {
			found = found || c.Type == "Healthy"
			if c.Status == "True" {
				c.Status, c.Reason, c.Message, c.LastTransitionTime = "Unknown", reason, "Fresh availability observation required", at
			}
		}
	}
	if !found {
		status.Conditions = append(status.Conditions, domain.Condition{Type: "Healthy", Status: "Unknown", Reason: reason, Message: "Fresh availability observation required", LastTransitionTime: at})
	}
	for i := range status.Members {
		status.Members[i].Health = false
		status.Members[i].Agent.Healthy = false
		if status.Members[i].Agent.Message == "" {
			status.Members[i].Agent.Message = "Fresh availability observation required"
		}
	}
	status.Message = "Availability observation unavailable or stale; inspect member reachability"
	ObserveAgentVersions(&status, CurrentAgentBuild(), at)
	refreshEncryption(&status, at)
	return status
}

// FreshStatus applies a lease to a persisted observation, including legacy
// snapshots with no sample timestamp. Transition times are not sample times.
func FreshStatus(status domain.ClusterStatus, at time.Time) domain.ClusterStatus {
	status.Conditions = slices.Clone(status.Conditions)
	ObserveAgentVersions(&status, CurrentAgentBuild(), at)
	refreshEncryption(&status, at)
	active := status.Phase == domain.PhaseReady || status.Phase == domain.PhaseDegraded
	for _, condition := range status.Conditions {
		active = active || readinessCondition(condition) && condition.Status == "True"
	}
	for _, member := range status.Members {
		active = active || member.Health || member.Agent.Healthy
	}
	if !active || status.Phase == domain.PhaseSuspended || status.Phase == domain.PhaseDeleting {
		return status
	}
	if status.ObservedAt.IsZero() || status.ObservedAt.After(at) || at.Sub(status.ObservedAt) > ReadinessMaxAge {
		return UnknownObservation(status, at, "ObservationStale")
	}
	return status
}

// PendingInfrastructureObserver identifies durable, nonterminal platform work.
// Expected intermediate health does not benefit from an immediate second sweep.
// Idle and terminal observations retain their fresh retry against false negatives.
type PendingInfrastructureObserver interface {
	ObservationReceiptPending(*Context) bool
}

// ObserveStatus obtains a bounded fresh snapshot independently of recovery work.
// Providers must honor context cancellation; read-only probes must never inherit
// the much longer engine-mutation timeout.
func ObserveStatus(ctx context.Context, p Provider, rc *Context) (status domain.ClusterStatus, err error) {
	defer func() {
		var keys []domain.KeyringEntry
		if rc.Cluster.Spec.Encryption != nil {
			if source, ok := p.(interface {
				DataMembers(*domain.Cluster) []string
			}); ok {
				for _, name := range source.DataMembers(rc.Cluster) {
					found := false
					for i := range status.Members {
						member := &status.Members[i]
						if member.Name == name {
							found = true
						}
						if member.Name == name && !encryptionMemberExcluded(&status, member) && (member.Agent.Encryption == "" || !member.Agent.Healthy) {
							member.Agent.Encryption = "Unknown"
							member.Agent.EncryptionSession = ""
							member.Health = false
						}
					}
					if !found {
						status.Members = append(status.Members, domain.MemberStatus{Name: name, Role: "data", Agent: domain.AgentStatus{Encryption: "Unknown"}})
					}
				}
			}
			if source, ok := rc.Encryption.(encryptionKeyringSource); ok {
				var keyErr error
				keys, keyErr = source.EncryptionKeyring(ctx, rc.Cluster)
				err = errors.Join(err, keyErr)
			}
		}
		at := time.Now()
		if rc.Clock != nil {
			at = rc.Clock.Now()
		}
		ObserveEncryption(&status, rc.Cluster, keys, at)
	}()
	clock := rc.Clock
	if clock == nil {
		clock = RealClock{}
	}
	// Status may return only an early partial result, or mutate its input while
	// probing. Capture the inspected lifecycle/inventory before either attempt:
	// an observation error cannot establish new provisioning progress or remove
	// durable member identities.
	previous := rc.Cluster.Status
	previous.Members = slices.Clone(previous.Members)
	previous.Conditions = slices.Clone(previous.Conditions)
	if SteadyEligible(ctx) {
		if steady, accepted := observeSteady(ctx, p, rc, clock); accepted {
			return steady, nil
		}
	}
	ctx = infra.WithoutSteadyObservation(ctx)
	attempts := 2
	if pending, ok := p.(PendingInfrastructureObserver); ok && pending.ObservationReceiptPending(rc) {
		attempts = 1
	}
	for attempt := range attempts {
		started := clock.Now()
		probe, cancel := context.WithTimeout(ctx, observationSweepTimeout(clock))
		// First attempts may share platform facts across pre/post Sync. Opted-in
		// backends invalidate on mutation; retries always obtain a new snapshot.
		cache := observationPlatformCache(ctx, rc.Backend)
		shared := cache != nil && attempt == 0
		if cache == nil || attempt > 0 {
			if cache != nil {
				cache.Clear()
			}
			cache = new(sync.Map)
		}
		if shared {
			ObservationPassStart(ctx, started)
			probe = infra.WithPassObservationCache(infra.ObservationContext(probe), cache)
		} else {
			probe = infra.WithObservationCache(infra.ObservationContext(probe), cache)
		}
		status, err = p.Status(probe, rc)
		if errors.Is(err, ErrObservationBudgetExhausted) {
			cancel()
			var deferred *ObservationBudgetError
			if !errors.As(err, &deferred) {
				deferred = &ObservationBudgetError{Cause: err}
				if err == ErrObservationBudgetExhausted {
					deferred.Cause = nil
				}
			}
			deferred.Cause = errors.Join(deferred.Cause, ApplyInitialDataSourceStatus(p, rc.Cluster, &status))
			status.ObservedAt, status.ObservationEpoch = previous.ObservedAt, previous.ObservationEpoch
			status.ObservedGeneration = previous.ObservedGeneration
			return status, deferred
		}
		err = errors.Join(err, ApplyInitialDataSourceStatus(p, rc.Cluster, &status))
		err = errors.Join(err, observePlacementFailures(probe, rc, &status, attempt == 0))
		err = errors.Join(err, ObserveRuntimeStops(probe, rc, &status, attempt == 0))
		err = errors.Join(err, probe.Err())
		cancel()
		// Opted-in providers may reuse immutable samples born in this pass.
		// Validate against that original boundary and publish it conservatively;
		// a retry must never relabel cached metadata as a newer observation.
		if passStarted, ok := ObservationPassStartedAt(ctx); ok && passStarted.Before(started) {
			started = passStarted
		}
		status.ObservedAt = started
		// A tagged result belongs to a completed/cached sweep, not a newly
		// observed provider result. Never relabel it as this process's sample.
		failed := err != nil || status.Phase == "" || status.ObservationEpoch != ""
		retry := status.Phase == domain.PhaseDegraded
		for _, condition := range status.Conditions {
			if readinessCondition(condition) && (condition.Status == "Unknown" || condition.Reason == "Unreachable" || condition.Reason == "NoWritablePrimary") {
				retry = true
			}
		}
		for _, member := range status.Members {
			if member.Agent.Healthy {
				// Only positive samples need a current observation timestamp.
				// A fresh negative read is useful even when no agent replied.
				if member.Agent.LastSeen.IsZero() || member.Agent.LastSeen.Before(started) {
					failed = true
				}
			} else {
				retry = true
				// Contradictory positive claims still cannot renew readiness.
				if member.Health || status.Phase == domain.PhaseReady {
					failed = true
				}
			}
		}
		if !failed && (!retry || attempt == attempts-1) {
			status.ObservationEpoch = rc.ObservationEpoch
			ObserveAgentVersions(&status, CurrentAgentBuild(), clock.Now())
			return status, nil
		}
		if attempt == attempts-1 || ctx.Err() != nil {
			if err != nil {
				// Failure/abort owners may deliberately publish a terminal
				// lifecycle with an error. Do not turn that safety fence back
				// into the previously serving phase.
				if previous.Phase != "" && status.Phase != domain.PhaseFailed && status.Phase != domain.PhaseError {
					status.Phase = previous.Phase
				}
				if len(previous.Members) > 0 {
					status.Members = previous.Members
				}
				status.ObservedGeneration = previous.ObservedGeneration
				if len(status.Conditions) == 0 {
					status.Conditions = previous.Conditions
				}
			} else if status.Phase == "" {
				status = previous
			}
			status = UnknownObservation(status, clock.Now(), "ObservationFailed")
			// Failed samples never renew a previously successful readiness lease.
			status.ObservedAt = time.Time{}
			status.ObservationEpoch = ""
			return status, err
		}
	}
	panic("unreachable")
}
