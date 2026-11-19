// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors
package mysql

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/agentapi"
	"github.com/KarakoramDev/Karakoram/internal/domain"
	"github.com/KarakoramDev/Karakoram/internal/engine"
	"github.com/KarakoramDev/Karakoram/internal/engine/mysql/myspec"
	"github.com/KarakoramDev/Karakoram/internal/infra"
)

func TestPXCFullOutageHoldsJoinsUntilReformation(t *testing.T) {
	p, rc, b := setupPXC(t)
	converge(t, p, rc, b)
	s, err := load(rc.Cluster)
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range s.data() {
		st := b.native[m.Name]
		st.MemberState = "OFFLINE"
		b.native[m.Name] = st
	}
	starts := 0
	original := b.action
	b.action = func(w http.ResponseWriter, r *http.Request, name string) bool {
		if r.URL.Path == "/v1/processes/mysqld/start" {
			starts++
		}
		if r.URL.Path == "/v1/mysql/galera-status" {
			http.Error(w, "mysqld stopped", http.StatusServiceUnavailable)
			return true
		}
		return original(w, r, name)
	}
	if _, err := p.reconcileGaleraFormation(t.Context(), rc, s); err != nil {
		t.Fatal(err)
	}
	if starts != 0 {
		t.Fatalf("released %d joins without a Primary component", starts)
	}
	if _, err := p.Sync(t.Context(), rc); err != nil {
		t.Fatal(err)
	}
	s, err = load(rc.Cluster)
	if err != nil {
		t.Fatal(err)
	}
	if s.Formation.Reformation == nil || s.Formation.Reformation.State != "observing" {
		t.Fatalf("full outage did not enter observation: %+v", s.Formation)
	}
	if starts != 0 {
		t.Fatal("Sync released a held join during full outage")
	}
}

// A confirmed-lost member awaiting explicit replacement is never restarted, so
// it cannot report itself stopped. The remaining members must still re-form
// when they can prove the latest committed history; otherwise re-formation
// waits and says why.
func TestPXCFullOutageWithConfirmedLostMember(t *testing.T) {
	const history = "11111111-2222-3333-4444-555555555555"
	for _, tc := range []struct {
		name               string
		lost               int
		lostRunning        bool
		lostGTID, seedGTID string
		blocked            string
	}{
		{name: "lost=1", lost: 1, lostGTID: history + ":1-10", seedGTID: history + ":1-20"},
		{name: "lost=1/history-unknown", lost: 1, seedGTID: history + ":1-20", blocked: "last executed GTID set is unknown"},
		{name: "lost=1/history-newer", lost: 1, lostGTID: history + ":1-30", seedGTID: history + ":1-20", blocked: "does not contain its last executed GTID set"},
		// A falsely latched member may still run and commit past its recorded
		// set; the recorded set alone would pass.
		{name: "lost=1/runtime-running", lost: 1, lostRunning: true, lostGTID: history + ":1-10", seedGTID: history + ":1-20", blocked: "not proven stopped"},
		{name: "lost=2", lost: 2, lostGTID: history + ":1-10", seedGTID: history + ":1-20", blocked: "strict majority"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, rc, b := setupPXC(t)
			converge(t, p, rc, b)
			s, err := load(rc.Cluster)
			if err != nil {
				t.Fatal(err)
			}
			lost := map[string]bool{}
			for i, m := range s.data() {
				m.LastGTIDExecuted = tc.seedGTID
				if i >= len(s.data())-tc.lost {
					m.ConfirmedVolumeLost, m.LastGTIDExecuted = true, tc.lostGTID
					lost[m.Name] = true
					if !tc.lostRunning {
						b.services[m.Name].Status = infra.StatusStopped
					}
				}
				st := b.native[m.Name]
				st.MemberState = "OFFLINE"
				b.native[m.Name] = st
			}
			if err := save(rc.Cluster, s); err != nil {
				t.Fatal(err)
			}
			var bootstraps, recovered []string
			original := b.action
			b.action = func(w http.ResponseWriter, r *http.Request, name string) bool {
				if lost[name] {
					http.Error(w, "runtime stopped", http.StatusServiceUnavailable)
					return true
				}
				switch r.URL.Path {
				case "/v1/mysql/galera-status":
					http.Error(w, "mysqld stopped", http.StatusServiceUnavailable)
					return true
				case "/v1/mysql/galera-bootstrap":
					bootstraps = append(bootstraps, name)
				case "/v1/mysql/wsrep-recover":
					recovered = append(recovered, name)
				}
				return original(w, r, name)
			}
			if _, err := p.Sync(t.Context(), rc); err != nil {
				t.Fatal(err)
			}
			s, err = load(rc.Cluster)
			if err != nil {
				t.Fatal(err)
			}
			r := s.Formation.Reformation
			if r == nil || r.State != "observing" {
				t.Fatalf("full outage did not enter observation: %+v", s.Formation)
			}
			for _, m := range s.data() {
				if m.Offline == lost[m.Name] {
					t.Fatalf("member %s offline=%v; lost=%v", m.Name, m.Offline, lost[m.Name])
				}
				// Survivors have pulled the observation revision.
				b.applied[m.Name] = int64(m.ConfigVersion)
			}
			if _, err := p.reconcileFormation(t.Context(), rc, s); err != nil {
				t.Fatal(err)
			}
			for _, name := range recovered {
				if lost[name] {
					t.Fatalf("recovered a lost member's position: %v", recovered)
				}
			}
			if tc.blocked != "" {
				if r.State != "observing" || len(bootstraps) != 0 || s.Formation.State != "formed" || !r.LeftOutBlocked || !strings.Contains(r.Blocked, tc.blocked) {
					t.Fatalf("re-formed without proof: recovered=%v bootstraps=%v formation=%+v reformation=%+v", recovered, bootstraps, s.Formation, *r)
				}
				for name := range lost {
					if !strings.Contains(r.Blocked, name) || !strings.Contains(r.Blocked, "restore a verified backup") {
						t.Fatalf("blocked reason does not name %s and the operator path: %q", name, r.Blocked)
					}
				}
				if err := save(rc.Cluster, s); err != nil {
					t.Fatal(err)
				}
				status, err := p.Status(t.Context(), rc)
				if err != nil {
					t.Fatal(err)
				}
				found := false
				for _, c := range status.Conditions {
					found = found || c.Type == "GroupReformationBlocked" && c.Reason == "ReformationMajorityLost"
				}
				if !found {
					t.Fatalf("status lacks majority-lost reason: %+v", status.Conditions)
				}
				return
			}
			if r.State != "bootstrapping" || r.Blocked != "" || len(recovered) != 2 || lost[s.Formation.Seed] || s.Formation.Seed == "" {
				t.Fatalf("remaining members did not re-form: recovered=%v formation=%+v reformation=%+v", recovered, s.Formation, *r)
			}
			for _, m := range s.data() {
				if lost[m.Name] && (m.Offline || m.Stage != "joined") {
					t.Fatalf("lost member %s was rewritten: offline=%v stage=%s", m.Name, m.Offline, m.Stage)
				}
				b.applied[m.Name] = int64(m.ConfigVersion)
			}
			if _, err := p.reconcileFormation(t.Context(), rc, s); err != nil {
				t.Fatal(err)
			}
			if len(bootstraps) != 1 || bootstraps[0] != s.Formation.Seed {
				t.Fatalf("bootstraps=%v; want remaining seed %s", bootstraps, s.Formation.Seed)
			}
		})
	}
}

// A retiring member in handoff/drain may still be running, even as the writer.
// It must report stopped like any survivor; re-formation without it could
// bootstrap a second group beside it.
func TestFullOutageReformationWaitsForRunningRetiree(t *testing.T) {
	p, rc, b := setup(t, "group")
	converge(t, p, rc, b)
	s, err := load(rc.Cluster)
	if err != nil {
		t.Fatal(err)
	}
	retiree := s.data()[2]
	retiree.Removing, retiree.Retirement = true, "drain"
	s.Formation.Reformation = &reformation{State: "observing"}
	for _, m := range s.data() {
		m.Offline = true
		st := b.native[m.Name]
		if m.Name != retiree.Name {
			st.MemberState = "OFFLINE"
		}
		b.native[m.Name] = st
		// One shared history: without the retiree the others would form a
		// valid superset and bootstrap.
		b.offline[m.Name] = myspec.OfflineGTIDResponse{Stopped: m.Name != retiree.Name, ServerUUID: st.ServerUUID, GTIDExecuted: "11111111-2222-3333-4444-555555555555:1-9", DataIdentity: myspec.DataIdentity{Initialized: true}}
	}
	if err := save(rc.Cluster, s); err != nil {
		t.Fatal(err)
	}
	bootstraps := 0
	original := b.action
	b.action = func(w http.ResponseWriter, r *http.Request, name string) bool {
		switch {
		case r.URL.Path == "/v1/mysql/bootstrap":
			bootstraps++
		case name == retiree.Name && r.URL.Path == "/v1/status":
			json.NewEncoder(w).Encode(agentapi.Status{Agent: b.agentBuild, ConfigVersion: b.applied[name], Processes: map[string]agentapi.ProcessStatus{"mysqld": {PID: 1}}})
			return true
		}
		return original != nil && original(w, r, name)
	}
	if _, err := p.reconcileFormation(t.Context(), rc, s); err != nil {
		t.Fatal(err)
	}
	r := s.Formation.Reformation
	if r.State != "observing" || bootstraps != 0 || !strings.Contains(r.Blocked, retiree.Name) || !strings.Contains(r.Blocked, "not stopped") {
		t.Fatalf("re-formation proceeded beside a running retiree: bootstraps=%d formation=%+v reformation=%+v", bootstraps, s.Formation, *r)
	}
}

// The loss flag alone does not prove a member stopped. A falsely latched member
// whose runtime still runs may commit past its recorded GTID set, so GR
// re-formation without it waits until its exact runtime is stopped or gone.
func TestGRFullOutageLostMemberRuntimeMustBeStopped(t *testing.T) {
	const history = "11111111-2222-3333-4444-555555555555"
	for _, running := range []bool{true, false} {
		t.Run(fmt.Sprintf("running=%t", running), func(t *testing.T) {
			p, rc, b := setup(t, "group")
			converge(t, p, rc, b)
			s, err := load(rc.Cluster)
			if err != nil {
				t.Fatal(err)
			}
			lost := s.data()[2]
			lost.ConfirmedVolumeLost, lost.LastGTIDExecuted = true, history+":1-5"
			if !running {
				b.services[lost.Name].Status = infra.StatusStopped
			}
			s.Formation.Reformation = &reformation{State: "observing"}
			for _, m := range s.data() {
				st := b.native[m.Name]
				if m.Name != lost.Name {
					m.Offline = true
					st.MemberState = "OFFLINE"
				}
				b.native[m.Name] = st
				b.offline[m.Name] = myspec.OfflineGTIDResponse{Stopped: true, ServerUUID: st.ServerUUID, GTIDExecuted: history + ":1-9", DataIdentity: myspec.DataIdentity{Initialized: true}}
			}
			if err := save(rc.Cluster, s); err != nil {
				t.Fatal(err)
			}
			if _, err := p.reconcileFormation(t.Context(), rc, s); err != nil {
				t.Fatal(err)
			}
			r := s.Formation.Reformation
			if running {
				if r.State != "observing" || !r.LeftOutBlocked || !strings.Contains(r.Blocked, lost.Name) || !strings.Contains(r.Blocked, "not proven stopped") {
					t.Fatalf("re-formed beside a possibly live lost member: formation=%+v reformation=%+v", s.Formation, *r)
				}
				return
			}
			if r.State != "bootstrapping" || s.Formation.Seed == lost.Name {
				t.Fatalf("stopped lost member blocked re-formation: formation=%+v reformation=%+v", s.Formation, *r)
			}
		})
	}
}

// Automatic full-outage recovery requires no membership change in flight. A
// member mid-join or retiring at any stage, including a retiree whose runtime
// stop already completed, prevents detection; status names it and the operator
// path instead of leaving the cluster silently held.
func TestFullOutageMembershipChangeIsVisible(t *testing.T) {
	for _, scenario := range []string{"pxc/joining", "group/retiring", "group/retiring-unobserved", "group/retiring-delete", "pxc/retiring-stop", "pxc/joining-survivors-online"} {
		t.Run(scenario, func(t *testing.T) {
			p, rc, b := setup(t, "group")
			if strings.HasPrefix(scenario, "pxc/") {
				p, rc, b = setupPXC(t)
			}
			converge(t, p, rc, b)
			s, err := load(rc.Cluster)
			if err != nil {
				t.Fatal(err)
			}
			changing := s.data()[2]
			want := changing.Name + " (joining: deployed)"
			retiring := strings.Contains(scenario, "/retiring")
			pastStop := strings.HasSuffix(scenario, "-delete") || strings.HasSuffix(scenario, "-stop")
			if retiring {
				changing.Removing, changing.Retirement = true, "drain"
				want = changing.Name + " (retiring: "
				if pastStop {
					// Runtime stop completed (fenced); a stopped or deleted
					// retiree is left out of re-formation but is still a
					// membership change until it is removed from the cluster.
					receipt, err := b.Stop(t.Context(), changing.Name)
					if err != nil {
						t.Fatal(err)
					}
					changing.Retirement = scenario[strings.LastIndex(scenario, "-")+1:]
					changing.RetirementOp, changing.RetirementFenceID, changing.RetirementFenceComplete = &receipt, changing.ServiceID, true
					want = changing.Name + " (retiring: " + changing.Retirement + ")"
				}
			} else {
				// Interrupted mid-SST/clone: deployed, never initialized.
				changing.Initialized, changing.Stage, changing.ServerUUID = false, "deployed", ""
			}
			if scenario != "pxc/joining-survivors-online" {
				for _, m := range s.data() {
					st := b.native[m.Name]
					st.MemberState = "OFFLINE"
					b.native[m.Name] = st
				}
			}
			if err := save(rc.Cluster, s); err != nil {
				t.Fatal(err)
			}
			original := b.action
			b.action = func(w http.ResponseWriter, r *http.Request, name string) bool {
				// A draining retiree is still joined and answers OFFLINE; a
				// joiner's or stopped retiree's runtime is down. Unobserved:
				// nothing answers.
				if name == changing.Name && (!retiring || pastStop) || scenario == "group/retiring-unobserved" {
					http.Error(w, "runtime stopped", http.StatusServiceUnavailable)
					return true
				}
				return original != nil && original(w, r, name)
			}
			// Every remaining member is joined and stopped; a retiree at any
			// stage must still prevent detection.
			if detectFullOutage(t.Context(), rc, s) {
				t.Fatalf("full outage detected during a membership change: %+v", s.Formation)
			}
			// A membership-step error is acceptable; re-formation must not start.
			_, _ = p.Sync(t.Context(), rc)
			if s, err = load(rc.Cluster); err != nil {
				t.Fatal(err)
			}
			if s.Formation.Reformation != nil && s.Formation.Reformation.State != "formed" {
				t.Fatalf("re-formation started during a membership change: %+v", s.Formation)
			}
			status, err := p.Status(t.Context(), rc)
			if err != nil {
				t.Fatal(err)
			}
			var condition *domain.Condition
			for i := range status.Conditions {
				if status.Conditions[i].Reason == "ReformationMembershipChange" {
					condition = &status.Conditions[i]
				}
			}
			if scenario == "pxc/joining-survivors-online" || scenario == "group/retiring-unobserved" {
				// Serving survivors, or failed observations, prove no outage.
				if condition != nil {
					t.Fatalf("membership change reported as an outage blocker without stopped survivors: %+v", *condition)
				}
				return
			}
			if condition == nil || condition.Type != "GroupReformationBlocked" || condition.Status != "True" || !strings.Contains(condition.Message, want) || !strings.Contains(condition.Message, "restore a verified backup") || !strings.Contains(condition.Message, "completes only once the surviving members are back online") {
				t.Fatalf("membership-change wedge is silent or unclear: %+v", status.Conditions)
			}
		})
	}
}

// Positive control: ordinary single-member rejoin must still work with a Primary.
func TestPXCHeldJoinReleasedWithPrimaryPeer(t *testing.T) {
	p, rc, b := setupPXC(t)
	converge(t, p, rc, b)
	s, err := load(rc.Cluster)
	if err != nil {
		t.Fatal(err)
	}
	m := s.data()[2]
	st := b.native[m.Name]
	st.MemberState = "OFFLINE"
	b.native[m.Name] = st
	var starts []string
	original := b.action
	b.action = func(w http.ResponseWriter, r *http.Request, name string) bool {
		if r.URL.Path == "/v1/processes/mysqld/start" {
			starts = append(starts, name)
		}
		return original(w, r, name)
	}
	if _, err := p.reconcileGaleraFormation(t.Context(), rc, s); err != nil {
		t.Fatal(err)
	}
	if len(starts) != 1 || starts[0] != m.Name {
		t.Fatalf("starts=%v; want held member %s", starts, m.Name)
	}
}

type fullOutageBackend struct {
	*fakeBackend
	starts  []string
	failing string
}

func (b *fullOutageBackend) GetService(ctx context.Context, name string) (*infra.Service, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if name == b.failing {
		return nil, infra.ErrConflict
	}
	return b.fakeBackend.GetService(ctx, name)
}

func (b *fullOutageBackend) Start(_ context.Context, name string) (infra.Op, error) {
	b.starts = append(b.starts, name)
	return infra.Op{}, nil
}

func TestPXCFullOutageRuntimeRecovery(t *testing.T) {
	for _, mode := range []string{"exhausted pass", "observing offline", "read failure"} {
		t.Run(mode, func(t *testing.T) {
			p, rc, b := setupPXC(t)
			converge(t, p, rc, b)
			s, err := load(rc.Cluster)
			if err != nil {
				t.Fatal(err)
			}
			m := s.data()[0]
			b.services[m.Name].Status = infra.StatusStopped
			backend := &fullOutageBackend{fakeBackend: b}
			rc.Backend = backend
			events := &gtidEvents{}
			rc.Events = events
			ctx := engine.WithObservationPass(t.Context())
			if mode == "observing offline" {
				s.Formation.Reformation = &reformation{State: "observing"}
				for _, peer := range s.data() {
					peer.Offline = true
				}
				if err := save(rc.Cluster, s); err != nil {
					t.Fatal(err)
				}
			} else if mode == "exhausted pass" {
				scope := mysqlObservationScope(ctx, rc)
				scope.mu.Lock()
				scope.deadline = time.Now().Add(-time.Second)
				scope.mu.Unlock()
			}
			if mode == "read failure" {
				backend.failing = m.Name
			}
			busy, err := p.recoverRuntimes(ctx, rc, s)
			if mode == "read failure" {
				if err == nil || !strings.Contains(err.Error(), "runtime recovery for member "+m.Name) || len(backend.starts) != 0 {
					t.Fatalf("busy=%v error=%v starts=%v", busy, err, backend.starts)
				}
				return
			}
			if err != nil || !busy || len(backend.starts) != 1 || backend.starts[0] != m.Name {
				t.Fatalf("busy=%v error=%v starts=%v", busy, err, backend.starts)
			}
			if m.RuntimeRecovery.Op == nil || m.RuntimeRecovery.Action != "start" {
				t.Fatalf("start receipt missing: %+v", m.RuntimeRecovery)
			}
			found := false
			for _, event := range events.events {
				found = found || event.Reason == "RuntimeRecovery" && event.Resource == m.Name
			}
			if !found {
				t.Fatal("runtime start did not record RuntimeRecovery event")
			}
		})
	}
}

func TestFullOutageDataMembersReachableCondition(t *testing.T) {
	for _, provider := range []string{"mysql", "pxc"} {
		t.Run(provider, func(t *testing.T) {
			p, rc, b := setup(t, "group")
			if provider == "pxc" {
				p, rc, b = setupPXC(t)
			}
			converge(t, p, rc, b)
			s, err := load(rc.Cluster)
			if err != nil {
				t.Fatal(err)
			}
			data := map[string]bool{}
			for _, m := range s.data() {
				data[m.Name] = true
				b.services[m.Name].Status = infra.StatusStopped
			}
			original := b.action
			observable := ""
			b.action = func(w http.ResponseWriter, r *http.Request, name string) bool {
				if data[name] && name != observable && (r.URL.Path == "/v1/status" || strings.HasPrefix(r.URL.Path, "/v1/mysql/")) {
					http.Error(w, "runtime stopped", http.StatusServiceUnavailable)
					return true
				}
				return original != nil && original(w, r, name)
			}
			for _, allUnreachable := range []bool{true, true, false} {
				if !allUnreachable {
					observable = s.data()[0].Name
				}
				status, err := p.Status(t.Context(), rc)
				if err != nil {
					t.Fatal(err)
				}
				found := false
				for _, condition := range status.Conditions {
					if condition.Type != "DataMembersReachable" {
						continue
					}
					found = true
					if condition.Status != "False" || condition.Reason != "AllDataMembersUnreachable" || !strings.Contains(condition.Message, "docs/mysql/operations.md") {
						t.Fatalf("condition=%+v", condition)
					}
					for name := range data {
						if !strings.Contains(condition.Message, name+" (runtime "+string(infra.StatusStopped)+")") {
							t.Fatalf("missing runtime state for %s: %s", name, condition.Message)
						}
					}
				}
				if found != allUnreachable {
					t.Fatalf("condition present=%v; all unreachable=%v", found, allUnreachable)
				}
			}
		})
	}
}

// Only established members express a full outage: creation, restore joins and
// lost members neither raise the condition nor suppress it.
func TestDataMembersReachableConditionScope(t *testing.T) {
	for _, scenario := range []string{"creating", "planned", "lost-answers"} {
		t.Run(scenario, func(t *testing.T) {
			p, rc, b := setupPXC(t)
			converge(t, p, rc, b)
			s, err := load(rc.Cluster)
			if err != nil {
				t.Fatal(err)
			}
			lost := s.data()[0]
			switch scenario {
			case "creating":
				rc.Cluster.Status.Phase = domain.PhaseCreating
			case "planned":
				for _, m := range s.data() {
					m.Stage = "planned"
				}
			case "lost-answers":
				lost.ConfirmedVolumeLost = true
			}
			if err := save(rc.Cluster, s); err != nil {
				t.Fatal(err)
			}
			original := b.action
			b.action = func(w http.ResponseWriter, r *http.Request, name string) bool {
				if m := s.find(name); m != nil && m.Role == "data" && (scenario != "lost-answers" || name != lost.Name) && (r.URL.Path == "/v1/status" || strings.HasPrefix(r.URL.Path, "/v1/mysql/")) {
					http.Error(w, "runtime stopped", http.StatusServiceUnavailable)
					return true
				}
				return original(w, r, name)
			}
			status, err := p.Status(t.Context(), rc)
			if err != nil {
				t.Fatal(err)
			}
			var condition *domain.Condition
			for i := range status.Conditions {
				if status.Conditions[i].Type == "DataMembersReachable" {
					condition = &status.Conditions[i]
				}
			}
			if scenario != "lost-answers" {
				if condition != nil {
					t.Fatalf("non-established members raised a full-outage condition: %+v", *condition)
				}
				return
			}
			if condition == nil || strings.Contains(condition.Message, lost.Name+" ") {
				t.Fatalf("lost member's agent suppressed or joined the condition: %+v", condition)
			}
			for _, m := range s.data()[1:] {
				if !strings.Contains(condition.Message, m.Name) {
					t.Fatalf("condition does not name survivor %s: %s", m.Name, condition.Message)
				}
			}
		})
	}
}

func TestPXCRollingOnlineStartsHeldMemberAfterNativeStatusError(t *testing.T) {
	testRollingOnlineNativeStatusError(t, true)
}

func TestGRRollingOnlinePreservesNativeStatusError(t *testing.T) {
	testRollingOnlineNativeStatusError(t, false)
}

func testRollingOnlineNativeStatusError(t *testing.T, pxc bool) {
	t.Helper()
	var p *Core
	var rc *engine.Context
	var b *fakeBackend
	if pxc {
		p, rc, b = setupPXC(t)
	} else {
		p, rc, b = setup(t, "group")
	}
	converge(t, p, rc, b)
	s, err := load(rc.Cluster)
	if err != nil {
		t.Fatal(err)
	}
	m := s.data()[2]
	st := b.native[m.Name]
	st.MemberState = "OFFLINE"
	b.native[m.Name] = st
	s.Rolling = &rollingState{
		From:    rc.Cluster.Spec.Version,
		To:      rc.Cluster.Spec.Version,
		Order:   []string{m.Name},
		Stage:   "online",
		Targets: map[string]domain.ComponentSpec{m.Name: desiredComponent(rc, m)},
	}
	if err := save(rc.Cluster, s); err != nil {
		t.Fatal(err)
	}
	var starts []string
	original := b.action
	b.action = func(w http.ResponseWriter, r *http.Request, name string) bool {
		if r.URL.Path == "/v1/processes/mysqld/start" {
			starts = append(starts, name)
		}
		if name == m.Name && r.URL.Path == "/v1/mysql/status" {
			http.Error(w, "native status unavailable while held", http.StatusServiceUnavailable)
			return true
		}
		return original != nil && original(w, r, name)
	}
	busy, err := p.reconcileRolling(t.Context(), rc, s)
	if !busy {
		t.Fatal("rolling online checkpoint was not reconciled")
	}
	if pxc {
		if err != nil || len(starts) != 1 || starts[0] != m.Name {
			t.Fatalf("held PXC member was not released: error=%v starts=%v", err, starts)
		}
	} else {
		if err == nil || !strings.Contains(err.Error(), "/v1/mysql/status: HTTP 503") || len(starts) != 0 {
			t.Fatalf("GR native error was not preserved: error=%v starts=%v", err, starts)
		}
	}
	if s.Rolling == nil || s.Rolling.Stage != "online" || s.Rolling.Index != 0 {
		t.Fatal("native error advanced the rolling checkpoint")
	}
}
