// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package postgres

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/engine/postgres/pgspec"
)

// fakeEtcd serves the etcd v3 JSON gateway membership API over the test CA.
type fakeEtcd struct {
	mu        sync.Mutex
	next      uint64
	members   []fakeEtcdMember
	mutations []string
}

type fakeEtcdMember struct {
	ID       string   `json:"ID"`
	Name     string   `json:"name"`
	PeerURLs []string `json:"peerURLs"`
	Learner  bool     `json:"isLearner"`
}

func (f *fakeEtcd) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var in struct {
		ID       string   `json:"ID"`
		PeerURLs []string `json:"peerURLs"`
		Learner  bool     `json:"isLearner"`
	}
	_ = json.NewDecoder(r.Body).Decode(&in)
	op := strings.TrimPrefix(r.URL.Path, "/v3/cluster/member/")
	if op != "list" {
		f.mutations = append(f.mutations, op+":"+in.ID+strings.Join(in.PeerURLs, ","))
	}
	switch op {
	case "add":
		f.next++
		f.members = append(f.members, fakeEtcdMember{ID: strconv.FormatUint(f.next, 10), PeerURLs: in.PeerURLs, Learner: in.Learner})
	case "remove", "promote":
		for i, m := range f.members {
			if m.ID == in.ID {
				if op == "remove" {
					f.members = append(f.members[:i], f.members[i+1:]...)
				} else {
					f.members[i].Learner = false
				}
				break
			}
		}
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"members": f.members})
}

type etcdAuthorityHarness struct {
	runner *Runner
	spec   pgspec.Spec
	key    ed25519.PrivateKey
	etcd   *fakeEtcd
	clock  time.Time
}

func newEtcdAuthorityHarness(t *testing.T) *etcdAuthorityHarness {
	t.Helper()
	ca, cert := testTLS(t)
	pair, err := tls.X509KeyPair([]byte(cert.CertPEM), []byte(cert.KeyPEM))
	if err != nil {
		t.Fatal(err)
	}
	etcd := &fakeEtcd{next: 0x30, members: []fakeEtcdMember{
		{ID: strconv.FormatUint(0x10, 10), Name: "member0", PeerURLs: []string{"https://member0:2380"}},
		{ID: strconv.FormatUint(0x11, 10), Name: "member1", PeerURLs: []string{"https://member1:2380"}},
		{ID: strconv.FormatUint(0x12, 10), Name: "member2", PeerURLs: []string{"https://member2:2380"}},
	}}
	server := httptest.NewUnstartedServer(etcd)
	server.TLS = &tls.Config{Certificates: []tls.Certificate{pair}}
	server.StartTLS()
	t.Cleanup(server.Close)
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	s := testSpec()
	s.Topology, s.Member, s.CAPEM, s.ServerCert = pgspec.TopologyHA, "member0", ca, cert
	s.Etcd = &pgspec.Etcd{Endpoints: []string{strings.TrimPrefix(server.URL, "https://")}}
	s.EtcdMemberAuthority = pgspec.EncodeEtcdMemberAuthority(public)
	h := &etcdAuthorityHarness{runner: New(), spec: s, key: private, etcd: etcd, clock: time.Now()}
	h.runner.etcdChallenges.clock = func() time.Time { return h.clock }
	return h
}

func (h *etcdAuthorityHarness) list(t *testing.T) pgspec.EtcdMemberResponse {
	t.Helper()
	listed, err := h.runner.etcdMemberAction(t.Context(), h.spec, pgspec.EtcdMemberRequest{Op: "list"})
	if err != nil || listed.Challenge == "" || listed.Membership != pgspec.EtcdMembershipDigest(listed.Members) {
		t.Fatalf("list must issue a challenge for the listed membership: %+v %v", listed, err)
	}
	return listed
}

// signed lists membership and signs r as the control plane would.
func (h *etcdAuthorityHarness) signed(t *testing.T, r pgspec.EtcdMemberRequest) pgspec.EtcdMemberRequest {
	t.Helper()
	listed := h.list(t)
	if err := pgspec.SignEtcdMemberRequest(h.key, h.spec.Scope, h.spec.Member, listed.Challenge, listed.Membership, &r); err != nil {
		t.Fatal(err)
	}
	return r
}

func (h *etcdAuthorityHarness) mutations() int {
	h.etcd.mu.Lock()
	defer h.etcd.mu.Unlock()
	return len(h.etcd.mutations)
}

func remove(name, id string) pgspec.EtcdMemberRequest {
	return pgspec.EtcdMemberRequest{Op: "remove", Name: name, PeerURL: pgspec.EtcdPeerURL(name), MemberID: id}
}

func TestEtcdMemberBearerAloneCannotChangeMembership(t *testing.T) {
	h := newEtcdAuthorityHarness(t)
	for _, r := range []pgspec.EtcdMemberRequest{
		{Op: "remove", MemberID: "11"},
		remove("member1", "11"),
		{Op: "promote", MemberID: "11"},
		{Op: "add-learner", Name: "member3", PeerURL: "https://member3:2380"},
		{Op: "add-learner", Name: "intruder", PeerURL: "https://10.0.0.9:2380"},
	} {
		if _, err := h.runner.etcdMemberAction(t.Context(), h.spec, r); err == nil || !strings.Contains(err.Error(), "authorization") {
			t.Fatalf("unauthorized %+v: %v", r, err)
		}
	}
	if h.mutations() != 0 {
		t.Fatalf("unauthorized request reached etcd: %v", h.etcd.mutations)
	}
}

func TestEtcdMemberControlPlaneAuthorizationChangesMembership(t *testing.T) {
	h := newEtcdAuthorityHarness(t)
	add := h.signed(t, pgspec.EtcdMemberRequest{Op: "add-learner", Name: "member3", PeerURL: "https://member3:2380"})
	added, err := h.runner.etcdMemberAction(t.Context(), h.spec, add)
	if err != nil || len(added.Members) != 4 || !strings.Contains(added.InitialCluster, "member3=https://member3:2380") {
		t.Fatalf("authorized add-learner: %+v %v", added, err)
	}
	if _, err := h.runner.etcdMemberAction(t.Context(), h.spec, add); err == nil || !strings.Contains(err.Error(), "already used") {
		t.Fatalf("replayed authorization: %v", err)
	}
	learner := strconv.FormatUint(0x31, 16)
	promote := h.signed(t, pgspec.EtcdMemberRequest{Op: "promote", Name: "member3", PeerURL: "https://member3:2380", MemberID: learner})
	if _, err := h.runner.etcdMemberAction(t.Context(), h.spec, promote); err != nil {
		t.Fatalf("authorized promote: %v", err)
	}
	removed, err := h.runner.etcdMemberAction(t.Context(), h.spec, h.signed(t, remove("member1", "11")))
	if err != nil || len(removed.Members) != 3 {
		t.Fatalf("authorized remove: %+v %v", removed, err)
	}
	if h.mutations() != 3 {
		t.Fatalf("mutations: %v", h.etcd.mutations)
	}
}

func TestEtcdMemberAuthorizationIsBoundToIntent(t *testing.T) {
	_, otherKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	for name, test := range map[string]struct {
		request func(*testing.T, *etcdAuthorityHarness) pgspec.EtcdMemberRequest
		want    string
	}{
		"foreign key": {func(t *testing.T, h *etcdAuthorityHarness) pgspec.EtcdMemberRequest {
			listed := h.list(t)
			r := remove("member1", "11")
			_ = pgspec.SignEtcdMemberRequest(otherKey, h.spec.Scope, h.spec.Member, listed.Challenge, listed.Membership, &r)
			return r
		}, "not authorized"},
		"other receiver": {func(t *testing.T, h *etcdAuthorityHarness) pgspec.EtcdMemberRequest {
			listed := h.list(t)
			r := remove("member1", "11")
			_ = pgspec.SignEtcdMemberRequest(h.key, h.spec.Scope, "member2", listed.Challenge, listed.Membership, &r)
			return r
		}, "not authorized"},
		"other cluster": {func(t *testing.T, h *etcdAuthorityHarness) pgspec.EtcdMemberRequest {
			listed := h.list(t)
			r := remove("member1", "11")
			_ = pgspec.SignEtcdMemberRequest(h.key, "other-scope", h.spec.Member, listed.Challenge, listed.Membership, &r)
			return r
		}, "not authorized"},
		"altered target": {func(t *testing.T, h *etcdAuthorityHarness) pgspec.EtcdMemberRequest {
			r := h.signed(t, remove("member1", "11"))
			r.MemberID, r.Name, r.PeerURL = "12", "member2", "https://member2:2380"
			return r
		}, "not authorized"},
		"challenge from another agent process": {func(t *testing.T, h *etcdAuthorityHarness) pgspec.EtcdMemberRequest {
			r := remove("member1", "11")
			other := New()
			_ = pgspec.SignEtcdMemberRequest(h.key, h.spec.Scope, h.spec.Member, other.etcdChallenges.issue(), pgspec.EtcdMembershipDigest(h.list(t).Members), &r)
			return r
		}, "not issued by this agent"},
		"expired challenge": {func(t *testing.T, h *etcdAuthorityHarness) pgspec.EtcdMemberRequest {
			r := h.signed(t, remove("member1", "11"))
			h.clock = h.clock.Add(etcdChallengeTTL + time.Second)
			return r
		}, "expired"},
		"stale membership": {func(t *testing.T, h *etcdAuthorityHarness) pgspec.EtcdMemberRequest {
			r := h.signed(t, remove("member1", "11"))
			h.etcd.members = h.etcd.members[:2]
			return r
		}, "membership changed"},
		"naked member ID": {func(t *testing.T, h *etcdAuthorityHarness) pgspec.EtcdMemberRequest {
			return h.signed(t, pgspec.EtcdMemberRequest{Op: "remove", MemberID: "11"})
		}, "own peer URL"},
		"ID of another member": {func(t *testing.T, h *etcdAuthorityHarness) pgspec.EtcdMemberRequest {
			return h.signed(t, remove("member1", "12"))
		}, "same member"},
		"unknown member": {func(t *testing.T, h *etcdAuthorityHarness) pgspec.EtcdMemberRequest {
			return h.signed(t, remove("member9", "99"))
		}, "exactly one live member"},
		"arbitrary peer URL": {func(t *testing.T, h *etcdAuthorityHarness) pgspec.EtcdMemberRequest {
			return h.signed(t, pgspec.EtcdMemberRequest{Op: "add-learner", Name: "member3", PeerURL: "https://10.0.0.9:2380"})
		}, "own peer URL"},
		"existing member as learner": {func(t *testing.T, h *etcdAuthorityHarness) pgspec.EtcdMemberRequest {
			return h.signed(t, pgspec.EtcdMemberRequest{Op: "add-learner", Name: "member2", PeerURL: "https://member2:2380"})
		}, "already a member"},
		"promote a voter": {func(t *testing.T, h *etcdAuthorityHarness) pgspec.EtcdMemberRequest {
			return h.signed(t, pgspec.EtcdMemberRequest{Op: "promote", Name: "member1", PeerURL: "https://member1:2380", MemberID: "11"})
		}, "not a learner"},
		"remove the receiver": {func(t *testing.T, h *etcdAuthorityHarness) pgspec.EtcdMemberRequest {
			return h.signed(t, remove("member0", "10"))
		}, "own etcd member"},
	} {
		t.Run(name, func(t *testing.T) {
			h := newEtcdAuthorityHarness(t)
			r := test.request(t, h)
			if _, err := h.runner.etcdMemberAction(t.Context(), h.spec, r); err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("got %v, want %q", err, test.want)
			}
			if h.mutations() != 0 {
				t.Fatalf("refused request reached etcd: %v", h.etcd.mutations)
			}
		})
	}
}

// An older control plane publishes no authority; its unsigned changes keep
// working on upgraded agents so rollouts and rollbacks never lock out.
func TestEtcdMemberLegacyControlPlaneKeepsWorking(t *testing.T) {
	h := newEtcdAuthorityHarness(t)
	h.spec.EtcdMemberAuthority = ""
	removed, err := h.runner.etcdMemberAction(t.Context(), h.spec, pgspec.EtcdMemberRequest{Op: "remove", MemberID: "11"})
	if err != nil || len(removed.Members) != 2 || h.mutations() != 1 {
		t.Fatalf("legacy control-plane remove: %+v %v", removed, err)
	}
}

func TestEtcdMemberListAcceptsNoTarget(t *testing.T) {
	h := newEtcdAuthorityHarness(t)
	if _, err := h.runner.etcdMemberAction(t.Context(), h.spec, pgspec.EtcdMemberRequest{Op: "list", MemberID: "11"}); err == nil {
		t.Fatal("list accepted a target")
	}
}

func TestEtcdMemberAuthorityValidation(t *testing.T) {
	ca, cert := testTLS(t)
	s := testSpec()
	s.CAPEM, s.ServerCert = ca, cert
	s.EtcdMemberAuthority = "not-a-key"
	if err := validate(s); err == nil {
		t.Fatal("malformed authority accepted")
	}
	public, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	s.EtcdMemberAuthority = pgspec.EncodeEtcdMemberAuthority(public)
	if err := validate(s); err != nil {
		t.Fatal(err)
	}
}
