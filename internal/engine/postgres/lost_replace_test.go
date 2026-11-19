// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package postgres

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/KarakoramDev/Karakoram/internal/agentapi"
	"github.com/KarakoramDev/Karakoram/internal/domain"
	"github.com/KarakoramDev/Karakoram/internal/engine"
	"github.com/KarakoramDev/Karakoram/internal/engine/postgres/pgspec"
	"github.com/KarakoramDev/Karakoram/internal/infra"
	"github.com/KarakoramDev/Karakoram/internal/store"
)

// strictEtcd models membership independently of CP state: a successful RPC
// survives restoring a stale CP checkpoint. IDs use etcd's hexadecimal wire form.
type strictEtcd struct {
	mu              sync.Mutex
	peers           map[string]pgspec.EtcdMember
	dead            map[string]bool
	next            int
	backend         *fakeBackend
	loseAddResponse bool
	t               *testing.T
	rc              *engine.Context
}

func (e *strictEtcd) serve(w http.ResponseWriter, r *http.Request) {
	e.mu.Lock()
	defer e.mu.Unlock()
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	s, err := load(e.rc.Cluster)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	receiver := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	members := make([]pgspec.EtcdMember, 0, len(e.peers))
	for _, peer := range e.peers {
		members = append(members, peer)
	}
	req, diagnostic := e.backend.etcdAuth.authorize(e.t, e.rc, s, receiver, raw, members)
	if diagnostic != "" {
		w.WriteHeader(http.StatusConflict)
		json.NewEncoder(w).Encode(agentapi.ErrorResponse{Error: diagnostic})
		return
	}
	target := ""
	if req.Op == "add-learner" {
		target = req.Name
	}
	e.backend.actions = append(e.backend.actions, req.Op+":"+target+":"+req.MemberID)
	reject := func() {
		w.WriteHeader(http.StatusConflict)
		json.NewEncoder(w).Encode(agentapi.ErrorResponse{Error: "etcdserver: unhealthy cluster"})
	}
	switch req.Op {
	case "add", "add-learner":
		for _, peer := range e.peers {
			if !peer.Learner && e.dead[peer.Name] {
				reject()
				return
			}
		}
		e.next++
		id := fmt.Sprintf("%x", e.next)
		e.peers[id] = pgspec.EtcdMember{
			ID: id, Name: req.Name, PeerURL: []string{req.PeerURL}, Learner: req.Op == "add-learner",
		}
		if req.Op == "add-learner" && e.loseAddResponse {
			e.loseAddResponse = false
			w.WriteHeader(http.StatusServiceUnavailable)
			json.NewEncoder(w).Encode(agentapi.ErrorResponse{Error: "add-learner response lost after commit"})
			return
		}
	case "remove":
		target, ok := e.peers[req.MemberID]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			json.NewEncoder(w).Encode(agentapi.ErrorResponse{Error: "etcdserver: member not found"})
			return
		}
		if !target.Learner {
			voters, connected := 0, 0
			for id, peer := range e.peers {
				if id != req.MemberID && !peer.Learner {
					voters++
					if !e.dead[peer.Name] {
						connected++
					}
				}
			}
			if connected < voters/2+1 {
				reject()
				return
			}
		}
		delete(e.peers, req.MemberID)
	case "promote":
		peer := e.peers[req.MemberID]
		peer.Learner = false
		e.peers[req.MemberID] = peer
	}
	response := pgspec.EtcdMemberResponse{}
	var entries []string
	for _, peer := range e.peers {
		if req.Op == "list" && peer.Learner && !e.backend.deployed[peer.Name] {
			peer.Name = ""
		}
		response.Members = append(response.Members, peer)
		entries = append(entries, peer.Name+"="+peer.PeerURL[0])
	}
	slices.Sort(entries)
	if req.Op == "add-learner" {
		response.InitialCluster = strings.Join(entries, ",")
	}
	if req.Op == "list" {
		response.Challenge = e.backend.etcdAuth.issue(receiver)
		response.Membership = pgspec.EtcdMembershipDigest(response.Members)
	}
	json.NewEncoder(w).Encode(response)
}

type lostReplaceBackend struct {
	*fakeBackend
	lost string
}

func (b *lostReplaceBackend) GetService(ctx context.Context, name string) (*infra.Service, error) {
	service, err := b.fakeBackend.GetService(ctx, name)
	if name == b.lost && service == nil {
		b.actions = append(b.actions, "backend-absent:"+name)
	}
	return service, err
}

func (b *lostReplaceBackend) ImportServices(ctx context.Context, specs []infra.ServiceSpec) (infra.Op, error) {
	for _, spec := range specs {
		b.actions = append(b.actions, "import:"+spec.Hostname)
	}
	return b.fakeBackend.ImportServices(ctx, specs)
}

func (b *lostReplaceBackend) Start(_ context.Context, name string) (infra.Op, error) {
	b.actions = append(b.actions, "runtime-start:"+name)
	b.services[name].Status = infra.StatusRunning
	return infra.Op{Kind: "runtime-start", Hostname: name}, nil
}

type lostReplaceFixture struct {
	p     *Core
	rc    *engine.Context
	b     *lostReplaceBackend
	etcd  *strictEtcd
	op    *domain.Operation
	oldID string
}

func newLostReplaceFixture(t *testing.T, encrypted bool) *lostReplaceFixture {
	t.Helper()
	p, rc, base := setup(t, "ha")
	if encrypted {
		rc.Cluster.Spec.Encryption = &domain.EncryptionSpec{}
		rc.Encryption = postgresEncryptionSource{}
		base.unlockedEncryption = true
	}
	s := converge(t, p, rc)
	if !s.Formed || len(s.data()) != 3 {
		t.Fatal("fixture is not a formed three-member HA cluster")
	}
	e := &strictEtcd{
		peers: map[string]pgspec.EtcdMember{}, dead: map[string]bool{}, next: 0x10, backend: base, t: t, rc: rc,
	}
	for i, m := range s.data() {
		if m.Stage != "joined" {
			t.Fatal("fixture member not joined", m.Name)
		}
		id := fmt.Sprintf("%x", i+1)
		m.EtcdID = id
		e.peers[id] = pgspec.EtcdMember{
			ID: id, Name: m.Name, PeerURL: []string{"https://" + m.Name + ":2380"},
		}
	}
	if err := save(rc.Cluster, s); err != nil {
		t.Fatal(err)
	}
	// Reuse the full agent harness, intercepting only native membership and
	// member IDs in status. All deployment, encryption and retirement receipts
	// still come from the existing fake agent.
	original := rc.Agents.(fakeAgents)
	target, err := url.Parse(original.url)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM(original.ca)
	transport := &http.Transport{
		TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12},
	}
	t.Cleanup(transport.CloseIdleConnections)
	proxy := httputil.NewSingleHostReverseProxy(target)
	proxy.Transport = transport
	proxy.ModifyResponse = func(response *http.Response) error {
		if response.Request.URL.Path != "/v1/postgres/status" || response.StatusCode != http.StatusOK {
			return nil
		}
		var status pgspec.StatusResponse
		if err := json.NewDecoder(response.Body).Decode(&status); err != nil {
			return err
		}
		response.Body.Close()
		name := strings.TrimPrefix(response.Request.Header.Get("Authorization"), "Bearer ")
		e.mu.Lock()
		for _, peer := range e.peers {
			if peer.Name == name {
				status.EtcdMemberID = peer.ID
			}
		}
		e.mu.Unlock()
		body, err := json.Marshal(status)
		if err != nil {
			return err
		}
		response.Body = io.NopCloser(bytes.NewReader(body))
		response.ContentLength = int64(len(body))
		response.Header.Del("Content-Length")
		return nil
	}
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/postgres/etcd-member" {
			e.serve(w, r)
			return
		}
		proxy.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	rc.Agents = fakeAgents{
		url: server.URL,
		ca:  pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw}),
	}
	b := &lostReplaceBackend{fakeBackend: base, lost: "demop1"}
	rc.Backend = b
	base.actions = nil
	return &lostReplaceFixture{p: p, rc: rc, b: b, etcd: e, oldID: s.find(b.lost).EtcdID}
}

func (f *lostReplaceFixture) lose(t *testing.T) {
	t.Helper()
	s, err := load(f.rc.Cluster)
	if err != nil {
		t.Fatal(err)
	}
	delete(f.b.services, f.b.lost)
	delete(f.b.services, s.find(f.b.lost).Volume)
	f.etcd.dead[f.b.lost] = true
	f.rc.Agents = retirementAgents{AgentDialer: f.rc.Agents, unreachable: f.b.lost}
	busy, err := f.p.recoverRuntimes(t.Context(), f.rc, s)
	if err != nil || !busy || !s.find(f.b.lost).RuntimeRecovery.VolumeLost {
		t.Fatalf("automatic physical-loss recovery not admitted: busy=%v err=%v", busy, err)
	}
	if err := save(f.rc.Cluster, s); err != nil {
		t.Fatal(err)
	}
	ops, err := f.rc.Store.(*store.Store).ListOperations(t.Context(), f.rc.Cluster.Ref())
	if err != nil {
		t.Fatal(err)
	}
	for _, op := range ops {
		if op.Kind == domain.OperationReplaceMember && strings.HasPrefix(op.ID, "volume-recovery-") {
			if f.op != nil {
				t.Fatal("duplicate recovery operation")
			}
			f.op = &op
		}
	}
	if f.op == nil {
		t.Fatal("RecoverLostVolume did not enqueue system replacement")
	}
}

func (f *lostReplaceFixture) tick(t *testing.T) (engine.OpResult, error) {
	t.Helper()
	f.p = New(f.p.options) // Each tick resumes only durable CP state.
	before, err := load(f.rc.Cluster)
	if err != nil {
		t.Fatal(err)
	}
	actionStart := len(f.b.actions)
	result, err := f.p.RunOperation(t.Context(), f.rc, f.op)
	for _, action := range f.b.actions[actionStart:] {
		if action == "remove::"+f.oldID {
			old := before.find(f.b.lost)
			if old == nil || old.Retirement != "runtime-stopped" || old.RetirementOp == nil {
				t.Fatal("etcd removal lacked persisted infrastructure fence")
			}
		}
	}
	if err != nil {
		return result, err
	}
	f.op.Checkpoint = result.Checkpoint
	if !result.Done && f.p.SyncDuringOperation(f.op) {
		_, err = f.p.Sync(t.Context(), f.rc)
	}
	return result, err
}

func (f *lostReplaceFixture) finish(t *testing.T) {
	t.Helper()
	for range 200 {
		result, err := f.tick(t)
		if err != nil {
			t.Fatalf("replacement failed: %v; actions=%v", err, f.b.actions)
		}
		if result.Done {
			return
		}
	}
	s, _ := load(f.rc.Cluster)
	t.Fatalf("replacement stuck: %+v; actions=%v", s.Replacement, f.b.actions)
}

func (f *lostReplaceFixture) assertFinished(t *testing.T) {
	t.Helper()
	s, err := load(f.rc.Cluster)
	if err != nil {
		t.Fatal(err)
	}
	if s.find(f.b.lost) != nil || s.Replacement != nil {
		t.Fatal("predecessor was not retired")
	}
	if len(f.etcd.peers) != 3 {
		t.Fatalf("final membership: %+v", f.etcd.peers)
	}
	replacement := ""
	for _, peer := range f.etcd.peers {
		if peer.Learner || peer.Name == f.b.lost {
			t.Fatalf("unexpected final peer: %+v", peer)
		}
		if peer.Name != "demop0" && peer.Name != "demop2" {
			replacement = peer.Name
		}
	}
	if replacement == "" {
		t.Fatal("replacement missing from final membership")
	}
	remove := slices.Index(f.b.actions, "remove::"+f.oldID)
	add := slices.Index(f.b.actions, "add-learner:"+replacement+":")
	provision := slices.Index(f.b.actions, "import:"+replacement)
	deploy := slices.Index(f.b.actions, "deploy:"+replacement)
	fence := slices.Index(f.b.actions, "backend-absent:"+f.b.lost)
	if fence < 0 || remove <= fence || provision < 0 || add <= provision || add <= remove || deploy <= add {
		t.Fatalf("unsafe fence/remove/provision/add/deploy ordering: %v", f.b.actions)
	}
	removes := 0
	for i, action := range f.b.actions {
		if action == "remove::"+f.oldID {
			removes++
		}
		if i > deploy && (action == "runtime-stop:"+f.b.lost || action == "retire-fence:"+f.b.lost || action == "retire-stop:"+f.b.lost) {
			t.Fatal("predecessor fenced again after replacement join", f.b.actions)
		}
	}
	if removes != 1 {
		t.Fatalf("predecessor removed %d times", removes)
	}
}

func TestLostReplaceReplica(t *testing.T) {
	f := newLostReplaceFixture(t, false)
	f.lose(t)
	f.finish(t)
	f.assertFinished(t)
	auth := f.b.etcdAuth
	if len(auth.rejected) != 0 || len(auth.legacyChanges) != 0 || !slices.Contains(auth.authorized, "remove:demop0:"+f.b.lost) {
		t.Fatalf("evict-lost removal must be control-plane authorized: authorized=%v rejected=%v legacy=%v", auth.authorized, auth.rejected, auth.legacyChanges)
	}
}

func TestLostReplaceEncryptedReplica(t *testing.T) {
	f := newLostReplaceFixture(t, true)
	f.lose(t)
	f.finish(t)
	f.assertFinished(t)
}

// Lost-member replacement keeps working while member agents predate
// authorized membership changes.
func TestLostReplaceReplicaLegacyAgents(t *testing.T) {
	f := newLostReplaceFixture(t, false)
	f.b.etcdAuth.legacy = true
	f.lose(t)
	f.finish(t)
	f.assertFinished(t)
	if !slices.Contains(f.b.etcdAuth.legacyChanges, "remove:demop0") || len(f.b.etcdAuth.authorized) != 0 {
		t.Fatalf("legacy agents: legacy=%v authorized=%v", f.b.etcdAuth.legacyChanges, f.b.etcdAuth.authorized)
	}
}

func TestLostReplaceQuorumGuard(t *testing.T) {
	f := newLostReplaceFixture(t, false)
	f.lose(t)
	f.etcd.dead["demop2"] = true
	f.b.statusOverrides = map[string]pgspec.StatusResponse{
		"demop2": {Role: "stopped", EtcdHealthy: false},
	}
	waiting := false
	for range 30 {
		_, err := f.tick(t)
		if err != nil {
			if !errors.Is(err, engine.ErrUnavailable) {
				t.Fatal(err)
			}
			waiting = true
		}
	}
	s, _ := load(f.rc.Cluster)
	if !waiting || s.Replacement == nil || s.Replacement.Stage != "evict-lost" {
		t.Fatalf("unsafe quorum not waiting: %+v", s.Replacement)
	}
	for _, action := range f.b.actions {
		if strings.HasPrefix(action, "remove:") || strings.HasPrefix(action, "add-learner:") {
			t.Fatal("unsafe membership RPC sent", f.b.actions)
		}
	}
}

func TestLostReplaceWaitsForRuntimeStop(t *testing.T) {
	f := newLostReplaceFixture(t, false)
	s, _ := load(f.rc.Cluster)
	s.find(f.b.lost).RuntimeRecovery.VolumeLost = true
	delete(f.b.services, s.find(f.b.lost).Volume)
	if err := save(f.rc.Cluster, s); err != nil {
		t.Fatal(err)
	}
	f.rc.Agents = retirementAgents{AgentDialer: f.rc.Agents, unreachable: f.b.lost}
	f.etcd.dead[f.b.lost] = true
	f.b.runtimeStopBusy = true
	payload, _ := json.Marshal(map[string]string{"member": f.b.lost})
	f.op = &domain.Operation{ID: "lost-running", Kind: domain.OperationReplaceMember, Payload: payload}
	for range 25 {
		if _, err := f.tick(t); err != nil {
			t.Fatal(err)
		}
	}
	if !slices.Contains(f.b.actions, "runtime-stop:"+f.b.lost) {
		t.Fatal("backend Stop was not issued")
	}
	if slices.Contains(f.b.actions, "remove::"+f.oldID) {
		t.Fatal("removed voter before stop confirmation")
	}
	f.b.runtimeStopBusy = false
	f.finish(t)
}

func TestLostReplaceRemoveSurvivesCPRestart(t *testing.T) {
	f := newLostReplaceFixture(t, false)
	f.lose(t)
	removed := false
	for range 40 {
		before, err := load(f.rc.Cluster)
		if err != nil {
			t.Fatal(err)
		}
		checkpoint := slices.Clone(f.op.Checkpoint)
		if _, err := f.tick(t); err != nil {
			t.Fatal(err)
		}
		if _, exists := f.etcd.peers[f.oldID]; !exists {
			// The RPC committed, but neither cluster state nor op checkpoint did.
			if err := save(f.rc.Cluster, before); err != nil {
				t.Fatal(err)
			}
			f.op.Checkpoint = checkpoint
			removed = true
			break
		}
	}
	if !removed {
		t.Fatal("never reached remove crash window")
	}
	f.finish(t)
	f.assertFinished(t)
}

func TestLostReplaceLegacyJoin(t *testing.T) {
	f := newLostReplaceFixture(t, false)
	f.lose(t)
	s, _ := load(f.rc.Cluster)
	next := s.newGroupMember(f.rc.Cluster, 0)
	next.ReplacesVolume = s.find(f.b.lost).Volume
	s.Replacement = &replacementState{Operation: f.op.ID, Old: f.b.lost, New: next.Name, Stage: "join"}
	f.op.Checkpoint = mustReplacementCheckpoint(s.Replacement)
	if err := save(f.rc.Cluster, s); err != nil {
		t.Fatal(err)
	}
	// Resume the exact old join checkpoint with the dead voter still present.
	f.finish(t)
	f.assertFinished(t)
}

func TestLostReplaceCancelAndRetry(t *testing.T) {
	for _, stage := range []string{"evict-lost", "join"} {
		t.Run(stage, func(t *testing.T) {
			f := newLostReplaceFixture(t, false)
			f.lose(t)
			reached := false
			for range 30 {
				if _, err := f.tick(t); err != nil {
					t.Fatal(err)
				}
				s, _ := load(f.rc.Cluster)
				if s.Replacement != nil && s.Replacement.Stage == stage {
					reached = true
					break
				}
			}
			if !reached {
				t.Fatal("did not reach cancellation stage", stage)
			}
			result, err := f.p.CancelOperation(t.Context(), f.rc, f.op)
			if err != nil || !result.Done {
				t.Fatal("cancel failed", err)
			}
			s, _ := load(f.rc.Cluster)
			if s.Replacement.Recovery != "rollback" {
				t.Fatal("cancellation did not choose rollback")
			}
			for range 30 {
				if _, err := f.p.Sync(t.Context(), f.rc); err != nil {
					t.Fatal(err)
				}
				s, _ = load(f.rc.Cluster)
				if s.Replacement == nil {
					break
				}
			}
			if s.Replacement != nil || s.find("demop3") != nil {
				t.Fatal("cancelled replacement did not roll back")
			}
			_, predecessorPresent := f.etcd.peers[f.oldID]
			if predecessorPresent != (stage == "evict-lost") {
				t.Fatal("rollback changed predecessor membership")
			}
			if stage == "evict-lost" {
				for _, action := range f.b.actions {
					if action == "remove::"+f.oldID {
						t.Fatal("cancel touched predecessor", f.b.actions)
					}
				}
			}
			payload, _ := json.Marshal(map[string]string{"member": f.b.lost})
			f.op = &domain.Operation{
				ID: "retry-lost-replacement", Kind: domain.OperationReplaceMember, Payload: payload,
			}
			f.finish(t)
			f.assertFinished(t)
		})
	}
}

func TestLostReplaceRejectsHealthyAgentAfterBackendFence(t *testing.T) {
	f := newLostReplaceFixture(t, false)
	f.lose(t)
	if _, err := f.tick(t); err != nil {
		t.Fatal(err)
	}
	s, _ := load(f.rc.Cluster)
	old := s.find(f.b.lost)
	old.Retirement = "runtime-stopped"
	old.RetirementOp = &infra.Op{}
	if err := save(f.rc.Cluster, s); err != nil {
		t.Fatal(err)
	}
	// Backend absence is confirmed, but an identity-bound agent contradicts
	// that fence by still serving a healthy etcd member.
	f.rc.Agents = f.rc.Agents.(retirementAgents).AgentDialer
	f.etcd.dead[f.b.lost] = false
	f.b.statusOverrides = map[string]pgspec.StatusResponse{
		f.b.lost: {Role: "stopped", Running: false, EtcdHealthy: true},
	}
	for range 5 {
		if _, err := f.tick(t); !errors.Is(err, engine.ErrUnavailable) {
			t.Fatalf("contradictory live agent did not block eviction: %v", err)
		}
	}
	for _, action := range f.b.actions {
		if strings.HasPrefix(action, "remove:") || strings.HasPrefix(action, "add-learner:") {
			t.Fatal("contradictory fence allowed membership change", f.b.actions)
		}
	}
}

func TestLostReplaceScaleProvisionBeforeLearner(t *testing.T) {
	f := newLostReplaceFixture(t, false)
	f.rc.Cluster.Spec.Components.Engine.Replicas = 4
	f.rc.Cluster.Generation++
	s := converge(t, f.p, f.rc)
	if len(s.data()) != 4 || len(f.etcd.peers) != 4 {
		t.Fatal("scale-up did not converge")
	}
	provision := slices.Index(f.b.actions, "import:demop3")
	add := slices.Index(f.b.actions, "add-learner:demop3:")
	deploy := slices.Index(f.b.actions, "deploy:demop3")
	if provision < 0 || add <= provision || deploy <= add {
		t.Fatal("scale-up admission ordering", f.b.actions)
	}
	for _, peer := range f.etcd.peers {
		if peer.Learner {
			t.Fatal("scale-up learner not promoted")
		}
	}
}

func TestLostReplaceLostLearnerResponseInitialCluster(t *testing.T) {
	f := newLostReplaceFixture(t, false)
	f.lose(t)
	f.etcd.loseAddResponse = true
	lostResponse := false
	for range 40 {
		if _, err := f.tick(t); err != nil {
			if !strings.Contains(err.Error(), "add-learner response lost after commit") {
				t.Fatal(err)
			}
			lostResponse = true
			break
		}
	}
	if !lostResponse || f.etcd.loseAddResponse {
		t.Fatal("did not lose the committed learner admission response")
	}
	s, err := load(f.rc.Cluster)
	if err != nil {
		t.Fatal(err)
	}
	next := s.find(s.Replacement.New)
	if next.EtcdState != "pending" || next.InitialCluster != "" {
		t.Fatal("failed admission response was checkpointed as successful")
	}
	if _, exists := f.etcd.peers[f.oldID]; exists || len(f.etcd.peers) != 3 {
		t.Fatal("unexpected membership after committed learner admission", f.etcd.peers)
	}
	if _, err := f.tick(t); err != nil {
		t.Fatal(err)
	}
	s, err = load(f.rc.Cluster)
	if err != nil {
		t.Fatal(err)
	}
	next = s.find(next.Name)
	want := []string{
		"demop0=https://demop0:2380",
		"demop2=https://demop2:2380",
		next.Name + "=https://" + next.Name + ":2380",
	}
	slices.Sort(want)
	actual := make([]string, 0, len(f.etcd.peers))
	for _, peer := range f.etcd.peers {
		for _, peerURL := range peer.PeerURL {
			actual = append(actual, peer.Name+"="+peerURL)
		}
	}
	slices.Sort(actual)
	if !slices.Equal(actual, want) {
		t.Fatalf("actual membership = %v, want %v", actual, want)
	}
	persisted := strings.Split(next.InitialCluster, ",")
	slices.Sort(persisted)
	if next.EtcdState != "existing" || !slices.Equal(persisted, actual) {
		t.Fatalf("recovered durable initial cluster = %q, want exactly %v", next.InitialCluster, actual)
	}
	config, err := f.p.memberConfig(t.Context(), f.rc, next.Name, false)
	if err != nil {
		t.Fatal(err)
	}
	var spec pgspec.Spec
	if err := json.Unmarshal(config.EngineSpec, &spec); err != nil {
		t.Fatal(err)
	}
	if spec.Etcd == nil {
		t.Fatal("replacement has no rendered etcd configuration")
	}
	rendered := strings.Split(spec.Etcd.InitialCluster, ",")
	slices.Sort(rendered)
	if len(rendered) != len(f.etcd.peers) || !slices.Equal(rendered, actual) {
		t.Fatalf("rendered initial cluster = %q, actual etcd membership = %v", spec.Etcd.InitialCluster, actual)
	}
	adds := 0
	for _, action := range f.b.actions {
		if action == "add-learner:"+next.Name+":" {
			adds++
		}
	}
	if adds != 1 {
		t.Fatalf("committed learner admission repeated %d times", adds)
	}
	f.finish(t)
	f.assertFinished(t)
}

func TestLostReplaceReconfirmsVolumeLossBeforeFence(t *testing.T) {
	f := newLostReplaceFixture(t, false)
	s, err := load(f.rc.Cluster)
	if err != nil {
		t.Fatal(err)
	}
	old := s.find(f.b.lost)
	old.RuntimeRecovery.VolumeLost = true
	if f.b.services[old.Volume] == nil || f.b.services[old.Volume].ID != old.VolumeID {
		t.Fatal("fixture must retain the original volume incarnation")
	}
	if err := save(f.rc.Cluster, s); err != nil {
		t.Fatal(err)
	}
	payload, _ := json.Marshal(map[string]string{"member": f.b.lost})
	f.op = &domain.Operation{ID: "transient-false-loss", Kind: domain.OperationReplaceMember, Payload: payload}
	for range 5 {
		if _, err := f.tick(t); !errors.Is(err, engine.ErrUnavailable) {
			t.Fatalf("unconfirmed volume loss did not block eviction: %v", err)
		}
	}
	s, _ = load(f.rc.Cluster)
	if s.find(f.b.lost).Retirement != "" {
		t.Fatal("transient loss entered retirement before fresh loss evidence")
	}
	for _, action := range f.b.actions {
		if strings.HasPrefix(action, "runtime-stop:") || strings.HasPrefix(action, "retire-") ||
			strings.HasPrefix(action, "remove:") || strings.HasPrefix(action, "add-learner:") {
			t.Fatal("transient loss allowed fencing or membership change", f.b.actions)
		}
	}
}

func TestLostReplaceRejectsStalePredecessorEtcdID(t *testing.T) {
	f := newLostReplaceFixture(t, false)
	f.lose(t)
	s, err := load(f.rc.Cluster)
	if err != nil {
		t.Fatal(err)
	}
	s.find(f.b.lost).EtcdID = s.find("demop0").EtcdID
	if err := save(f.rc.Cluster, s); err != nil {
		t.Fatal(err)
	}
	conflict := false
	for range 30 {
		if _, err := f.tick(t); err != nil {
			if !errors.Is(err, engine.ErrConflict) {
				t.Fatal(err)
			}
			conflict = true
			break
		}
	}
	if !conflict || len(f.etcd.peers) != 3 {
		t.Fatal("stale predecessor ID did not preserve membership")
	}
	for _, action := range f.b.actions {
		if strings.HasPrefix(action, "remove:") || strings.HasPrefix(action, "add-learner:") {
			t.Fatal("stale predecessor ID allowed membership change", f.b.actions)
		}
	}
}

func TestLostReplaceSentinelCancelKeepsRuntimeFenced(t *testing.T) {
	f := newLostReplaceFixture(t, false)
	s, err := load(f.rc.Cluster)
	if err != nil {
		t.Fatal(err)
	}
	old := s.find(f.b.lost)
	volume := f.b.services[old.Volume]
	if volume == nil || volume.ID != old.VolumeID || f.b.services[old.Name].Status != infra.StatusRunning {
		t.Fatal("sentinel fixture must retain the original volume and running runtime")
	}
	sentinel := agentapi.Status{
		ConfigVersion: old.ConfigVersion,
		Volume: &agentapi.VolumeStatus{
			Lost: true,
			Identity: agentapi.VolumeIdentity{
				ClusterUID: s.UID, Member: old.Name, Volume: old.Volume,
				VolumeID: old.VolumeID, Initialized: true,
			},
		},
	}
	f.b.genericOverrides = map[string]agentapi.Status{old.Name: sentinel}
	f.b.statusFailures = map[string]int{old.Name: 1000}
	f.etcd.dead[old.Name] = true
	busy, err := f.p.recoverRuntimes(t.Context(), f.rc, s)
	if err != nil || !busy || !old.RuntimeRecovery.VolumeLost {
		t.Fatalf("agent sentinel loss did not enqueue recovery: busy=%v err=%v", busy, err)
	}
	if err := save(f.rc.Cluster, s); err != nil {
		t.Fatal(err)
	}
	ops, err := f.rc.Store.(*store.Store).ListOperations(t.Context(), f.rc.Cluster.Ref())
	if err != nil {
		t.Fatal(err)
	}
	for _, op := range ops {
		if op.Kind == domain.OperationReplaceMember && strings.HasPrefix(op.ID, "volume-recovery-") {
			f.op = &op
		}
	}
	if f.op == nil {
		t.Fatal("sentinel loss did not create a replacement operation")
	}
	f.b.runtimeStopBusy = true
	stopped := false
	for range 30 {
		s, _ = load(f.rc.Cluster)
		sentinel.ConfigVersion = s.find(f.b.lost).ConfigVersion
		f.b.genericOverrides[f.b.lost] = sentinel
		if _, err := f.tick(t); err != nil {
			t.Fatal(err)
		}
		s, _ = load(f.rc.Cluster)
		if s.find(f.b.lost).Retirement == "runtime-wait" {
			stopped = true
			break
		}
	}
	if !stopped || !slices.Contains(f.b.actions, "runtime-stop:"+f.b.lost) {
		t.Fatal("eviction did not issue the infrastructure Stop")
	}
	// The stopped agent can no longer supply a sentinel; its persisted
	// retirement fence, not a fresh agent report, must retain stop ownership.
	f.rc.Agents = retirementAgents{AgentDialer: f.rc.Agents, unreachable: f.b.lost}
	result, err := f.p.CancelOperation(t.Context(), f.rc, f.op)
	if err != nil || !result.Done {
		t.Fatal("cancel failed", err)
	}
	s, _ = load(f.rc.Cluster)
	if s.Replacement.Recovery != "rollback" {
		t.Fatal("eviction cancellation did not choose rollback")
	}
	for range 30 {
		if _, err := f.p.Sync(t.Context(), f.rc); err != nil {
			t.Fatal(err)
		}
		s, _ = load(f.rc.Cluster)
		if s.Replacement == nil {
			break
		}
	}
	if s.Replacement != nil {
		t.Fatal("cancelled sentinel replacement did not roll back")
	}
	for range 4 {
		if _, err := f.p.Sync(t.Context(), f.rc); err != nil && !errors.Is(err, engine.ErrUnavailable) {
			t.Fatal(err)
		}
		s, _ = load(f.rc.Cluster)
		old = s.find(f.b.lost)
		if f.b.services[f.b.lost].Status != infra.StatusStopped ||
			old.RuntimeRecovery.Op != nil || old.RuntimeRecovery.ImportPlan != nil {
			t.Fatal("cancelled lost predecessor runtime was restarted or scheduled for recovery", f.b.actions)
		}
		for _, action := range f.b.actions {
			if action == "runtime-start:"+f.b.lost || action == "import:"+f.b.lost ||
				strings.HasPrefix(action, "remove:") {
				t.Fatal("cancelled eviction restarted or removed its predecessor", f.b.actions)
			}
		}
	}
	f.b.runtimeStopBusy = false
	payload, _ := json.Marshal(map[string]string{"member": f.b.lost})
	f.op = &domain.Operation{
		ID: "retry-sentinel-loss", Kind: domain.OperationReplaceMember, Payload: payload,
	}
	f.finish(t)
	s, _ = load(f.rc.Cluster)
	if s.find(f.b.lost) != nil || s.Replacement != nil || len(f.etcd.peers) != 3 {
		t.Fatal("sentinel replacement retry did not complete")
	}
	for _, peer := range f.etcd.peers {
		if peer.Name == f.b.lost || peer.Learner {
			t.Fatal("unexpected final sentinel replacement membership", f.etcd.peers)
		}
	}
	removes, stops := 0, 0
	for _, action := range f.b.actions {
		if action == "remove::"+f.oldID {
			removes++
		}
		if action == "runtime-stop:"+f.b.lost {
			stops++
		}
		if action == "runtime-start:"+f.b.lost || action == "import:"+f.b.lost {
			t.Fatal("replacement retry restarted its fenced predecessor", f.b.actions)
		}
	}
	if removes != 1 || stops != 1 {
		t.Fatalf("sentinel retry sent %d removes and %d stops, want one each", removes, stops)
	}
}
