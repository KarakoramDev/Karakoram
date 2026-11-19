// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors
package mysql

import (
	"context"
	"fmt"
	"strings"

	"github.com/KarakoramDev/Karakoram/internal/engine"
	"github.com/KarakoramDev/Karakoram/internal/engine/mysql/myspec"
	"github.com/KarakoramDev/Karakoram/internal/infra"
)

// reforming distinguishes an active recovery fence from its retained receipt.
// A completed journal must not forbid new member identities or access requests.
func (f formation) reforming() bool {
	return f.Reformation != nil && f.Reformation.State != "formed"
}

// reformationLostRuntimesBlocked proves with fresh platform reads that no
// confirmed-lost member left out of a re-formation can still run or commit:
// its lost-runtime fence completed, or its exact recorded runtime is absent or
// stopped. A loss flag alone is not that proof; a member still running beside
// a bootstrapped majority would be a second formation.
func reformationLostRuntimesBlocked(ctx context.Context, rc *engine.Context, s *state) string {
	for _, m := range s.data() {
		if !m.ConfirmedVolumeLost || lostRuntimeFenced(m) {
			continue
		}
		state := "its runtime identity is unknown"
		if m.ServiceID != "" {
			runtime, err := exactRuntime(ctx, rc.Backend, m.Name, m.ServiceID)
			switch {
			case err != nil:
				state = "its runtime cannot be observed"
			case runtime == nil || runtime.Status == infra.StatusStopped:
				continue
			default:
				state = "its runtime is " + string(runtime.Status)
			}
		}
		return fmt.Sprintf("automatic full-outage re-formation cannot leave out lost member %s: %s, so it is not proven stopped and could still commit; stop or delete runtime %s, or %s", m.Name, state, m.Name, reformationRestoreHint)
	}
	return ""
}

// detectFullOutage starts re-formation observation once every remaining data
// member of a formed cluster is joined and stopped. Confirmed-lost members are
// never restarted for this cut; re-formation decides whether the rest can prove
// the latest committed history. Any member mid-join or retiring at any stage,
// including after its runtime stop, prevents detection; status names it
// (membershipChangeBlocking).
func detectFullOutage(ctx context.Context, rc *engine.Context, s *state) bool {
	if !clustered(s.Topology) || s.Formation.State != "formed" || s.Formation.Reformation != nil && s.Formation.Reformation.State != "formed" {
		return false
	}
	// A retiree is not removed from the cluster until its retirement finishes,
	// and re-forming around one would leave that retirement unable to finish.
	if len(membershipChangeBlocking(s)) > 0 {
		return false
	}
	remaining := s.reformationMembers()
	if len(remaining) == 0 {
		return false
	}
	for _, m := range remaining {
		if m.Stage != "joined" {
			return false
		}
		if s.Topology == "cluster" {
			if !galeraStopped(ctx, rc, m.Name) {
				return false
			}
		} else if st, err := live(ctx, rc, m.Name); err != nil || st.MemberState != "OFFLINE" && st.MemberState != "ERROR" {
			return false
		}
	}
	s.Formation.Reformation = &reformation{State: "observing"}
	for _, m := range remaining {
		m.Offline = true
	}
	publishRevision(s)
	return true
}

// leftOutOfReformation reports a data member that is provably not running and
// so cannot be required to report a stopped position. Runtime recovery never
// restarts a confirmed-lost member. A retiree counts only once its exact
// runtime stop completed or its runtime is gone (delete/credentials follow
// both). Every other retiring member, including handoff/drain members that may
// still be the writer, must report stopped and is fenced like any survivor.
func leftOutOfReformation(m *member) bool {
	if m.ConfirmedVolumeLost {
		return true
	}
	switch m.Retirement {
	case "delete", "credentials":
		return true
	case "stop":
		return m.RetirementFenceComplete
	}
	return false
}

// reformationMembers returns the data members whose stopped positions full
// outage detection and re-formation observe, fence and rewrite.
func (s *state) reformationMembers() []*member {
	out := []*member{}
	for _, m := range s.data() {
		if !leftOutOfReformation(m) {
			out = append(out, m)
		}
	}
	return out
}

// membershipChangeBlocking names the members whose in-flight membership change
// prevents automatic full-outage recovery: a member retiring at any stage
// (including after its runtime stop completed or its runtime is gone, until it
// is removed from the cluster) or a member mid-join (not joined, not confirmed
// lost). Automatic recovery requires no membership change in flight; it is
// decided from persisted stages alone, without any agent answering.
func membershipChangeBlocking(s *state) []string {
	var out []string
	for _, m := range s.data() {
		switch {
		case m.Retirement != "" || m.Removing:
			stage := m.Retirement
			if stage == "" {
				stage = "removing"
			}
			out = append(out, m.Name+" (retiring: "+stage+")")
		case leftOutOfReformation(m):
		case m.Stage != "joined":
			out = append(out, m.Name+" (joining: "+m.Stage+")")
		}
	}
	return out
}

const reformationRestoreHint = "restore a verified backup into a new cluster (see docs/mysql/operations.md, full-outage recovery)"

// reformationMajorityBlocked explains why an automatic re-formation must not
// proceed without the left-out members' evidence. A strict majority of
// initialized remaining members is necessary but not sufficient: groups shrink
// when members leave cleanly, so commits need only a majority of the current
// view. reformationHistoryBlocked additionally checks the chosen seed.
func reformationMajorityBlocked(s *state) string {
	var left []string
	remaining := 0
	for _, m := range s.data() {
		if leftOutOfReformation(m) {
			left = append(left, m.Name)
		} else if m.Initialized || m.Stage == "joined" {
			remaining++
		}
	}
	if len(left) == 0 || remaining > len(left) {
		return ""
	}
	return fmt.Sprintf("automatic full-outage re-formation needs a strict majority of the %d data members: %s cannot report a position (confirmed volume loss or completed retirement stop) and only %d remaining members can be compared; %s", remaining+len(left), strings.Join(left, ", "), remaining, reformationRestoreHint)
}

// reformationHistoryBlocked requires the selected seed's executed GTID set to
// contain every confirmed-lost member's last recorded set, as lost-volume
// replacement does. Unknown sets block. Completed retirees are not compared:
// each left the group only after membership removal or with every survivor
// online, so their history is already on the remaining members.
func reformationHistoryBlocked(s *state, seed, seedGTID string) string {
	for _, m := range s.data() {
		if !m.ConfirmedVolumeLost {
			continue
		}
		reason := ""
		switch {
		case m.LastGTIDExecuted == "":
			reason = "its last executed GTID set is unknown"
		case seedGTID == "":
			reason = "the executed GTID set of seed " + seed + " is unknown"
		default:
			contains, err := myspec.GTIDContains(seedGTID, m.LastGTIDExecuted)
			if err != nil {
				reason = "the GTID sets cannot be compared"
			} else if !contains {
				reason = "seed " + seed + " does not contain its last executed GTID set"
			}
		}
		if reason != "" {
			return fmt.Sprintf("automatic full-outage re-formation cannot prove that the remaining members hold every transaction committed by lost member %s: %s; %s", m.Name, reason, reformationRestoreHint)
		}
	}
	return ""
}
