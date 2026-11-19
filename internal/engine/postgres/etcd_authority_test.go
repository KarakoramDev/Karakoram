// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors
package postgres

import (
	"bytes"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/KarakoramDev/Karakoram/internal/agentapi"
	"github.com/KarakoramDev/Karakoram/internal/engine"
	"github.com/KarakoramDev/Karakoram/internal/engine/postgres/pgspec"
)

// fakeEtcdAuthority models the agent side of authorized membership changes:
// capable agents issue single-use challenges with each listing and accept a
// change only with a valid control-plane signature over its whole target.
// Legacy agents issue none and strictly decode the original request.
type fakeEtcdAuthority struct {
	legacy        bool
	legacyMembers map[string]bool
	issued        int
	open          map[string]string
	authorized    []string
	legacyChanges []string
	rejected      []string
}

func (a *fakeEtcdAuthority) isLegacy(member string) bool {
	return a.legacy || a.legacyMembers[member]
}

func (a *fakeEtcdAuthority) issue(member string) string {
	if a.isLegacy(member) {
		return ""
	}
	a.issued++
	challenge := "challenge-" + strconv.Itoa(a.issued)
	if a.open == nil {
		a.open = map[string]string{}
	}
	a.open[challenge] = member
	return challenge
}

func (b *fakeBackend) authorizeEtcd(t *testing.T, rc *engine.Context, s *state, receiver string, raw []byte) (pgspec.EtcdMemberRequest, string) {
	members := make([]pgspec.EtcdMember, 0, len(b.etcd))
	for _, peer := range b.etcd {
		members = append(members, peer)
	}
	return b.etcdAuth.authorize(t, rc, s, receiver, raw, members)
}

// authorize decodes one etcd-member request as the receiving agent would and
// returns a refusal diagnostic for an unauthorized change against members.
func (a *fakeEtcdAuthority) authorize(t *testing.T, rc *engine.Context, s *state, receiver string, raw []byte, members []pgspec.EtcdMember) (pgspec.EtcdMemberRequest, string) {
	var r pgspec.EtcdMemberRequest
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if a.isLegacy(receiver) {
		var legacy struct {
			Op       string `json:"op"`
			Name     string `json:"name,omitempty"`
			PeerURL  string `json:"peerUrl,omitempty"`
			MemberID string `json:"memberId,omitempty"`
		}
		if err := d.Decode(&legacy); err != nil {
			t.Errorf("legacy agent cannot decode %s: %v", raw, err)
			return r, "invalid etcd member payload"
		}
		if legacy.Op != "list" {
			a.legacyChanges = append(a.legacyChanges, legacy.Op+":"+receiver)
		}
		return pgspec.EtcdMemberRequest{Op: legacy.Op, Name: legacy.Name, PeerURL: legacy.PeerURL, MemberID: legacy.MemberID}, ""
	}
	if err := d.Decode(&r); err != nil {
		t.Errorf("agent cannot decode %s: %v", raw, err)
		return r, "invalid etcd member payload"
	}
	if r.Op == "list" {
		return r, ""
	}
	reject := func(reason string) (pgspec.EtcdMemberRequest, string) {
		a.rejected = append(a.rejected, r.Op+":"+receiver+":"+reason)
		return r, reason
	}
	key, err := etcdMemberAuthority(t.Context(), rc, false)
	if err != nil {
		return reject("authority unavailable: " + err.Error())
	}
	if err := pgspec.VerifyEtcdMemberRequest(key.Public().(ed25519.PublicKey), rc.Cluster.Name+"-"+s.UID, receiver, r); err != nil {
		return reject(err.Error())
	}
	if a.open[r.Authorization.Challenge] != receiver {
		return reject("challenge not open on this agent")
	}
	delete(a.open, r.Authorization.Challenge)
	if r.Authorization.Membership != pgspec.EtcdMembershipDigest(members) {
		return reject("membership changed")
	}
	if r.Name == "" || r.PeerURL != pgspec.EtcdPeerURL(r.Name) {
		return reject("incomplete target")
	}
	if r.Op != "add-learner" {
		i := slices.IndexFunc(members, func(m pgspec.EtcdMember) bool { return m.ID == r.MemberID })
		if i < 0 || !slices.Equal(members[i].PeerURL, []string{r.PeerURL}) {
			return reject("target mismatch")
		}
	}
	a.authorized = append(a.authorized, r.Op+":"+receiver+":"+r.Name)
	return r, ""
}

func scaleOutAndIn(t *testing.T, p *Core, rc *engine.Context, b *fakeBackend, between func()) {
	t.Helper()
	converge(t, p, rc)
	rc.Cluster.Spec.Components.Engine.Replicas = 5
	rc.Cluster.Generation++
	if s := converge(t, p, rc); len(s.data()) != 5 || len(b.etcd) != 5 {
		t.Fatalf("scale-out did not create five voters: %+v", b.etcd)
	}
	if between != nil {
		between()
	}
	rc.Cluster.Spec.Components.Engine.Replicas = 3
	rc.Cluster.Generation++
	if s := converge(t, p, rc); len(s.data()) != 3 || len(b.etcd) != 3 {
		t.Fatalf("scale-in did not leave three voters: %+v", b.etcd)
	}
	var mutations []string
	for _, action := range b.actions {
		if strings.HasPrefix(action, "add-learner:") || strings.HasPrefix(action, "promote:") || strings.HasPrefix(action, "remove:") {
			mutations = append(mutations, action)
		}
	}
	want := []string{"add-learner:demop3:", "promote::demop3-etcd", "add-learner:demop4:", "promote::demop4-etcd"}
	if len(mutations) != 6 || !reflect.DeepEqual(mutations[:4], want) {
		t.Fatalf("membership flow changed: %v", mutations)
	}
}

func TestEtcdMembershipChangesAreAuthorizedOnCapableAgents(t *testing.T) {
	p, rc, b := setup(t, "ha")
	scaleOutAndIn(t, p, rc, b, nil)
	if len(b.etcdAuth.rejected) != 0 || len(b.etcdAuth.legacyChanges) != 0 {
		t.Fatalf("authorized flow was refused or downgraded: %v %v", b.etcdAuth.rejected, b.etcdAuth.legacyChanges)
	}
	if len(b.etcdAuth.authorized) != 6 {
		t.Fatalf("every change must be authorized: %v", b.etcdAuth.authorized)
	}
	for _, change := range b.etcdAuth.authorized {
		if strings.Count(change, ":") != 2 || strings.HasSuffix(change, ":") {
			t.Fatalf("change without a named target: %q", change)
		}
	}
}

// A new control plane keeps rolling legacy agents, which reject unknown
// request fields, and signs as soon as the selected voter is upgraded.
func TestEtcdMembershipMixedAgentVersions(t *testing.T) {
	t.Run("all legacy", func(t *testing.T) {
		p, rc, b := setup(t, "ha")
		b.etcdAuth.legacy = true
		scaleOutAndIn(t, p, rc, b, nil)
		if len(b.etcdAuth.legacyChanges) != 6 || len(b.etcdAuth.authorized) != 0 {
			t.Fatalf("legacy agents must receive legacy changes: %v %v", b.etcdAuth.legacyChanges, b.etcdAuth.authorized)
		}
	})
	t.Run("upgraded during rollout", func(t *testing.T) {
		p, rc, b := setup(t, "ha")
		b.etcdAuth.legacyMembers = map[string]bool{"demop0": true, "demop1": true, "demop2": true}
		scaleOutAndIn(t, p, rc, b, func() { b.etcdAuth.legacyMembers = nil })
		if len(b.etcdAuth.legacyChanges) != 4 || len(b.etcdAuth.authorized) != 2 || len(b.etcdAuth.rejected) != 0 {
			t.Fatalf("mixed rollout: legacy=%v authorized=%v rejected=%v", b.etcdAuth.legacyChanges, b.etcdAuth.authorized, b.etcdAuth.rejected)
		}
	})
}

func TestEtcdMemberAuthorityPublishedOnlyToCapableDataMembers(t *testing.T) {
	p, rc, _ := setup(t, "ha")
	converge(t, p, rc)
	key, err := etcdMemberAuthority(t.Context(), rc, false)
	if err != nil {
		t.Fatal(err)
	}
	want := pgspec.EncodeEtcdMemberAuthority(key.Public().(ed25519.PublicKey))
	render := func(capabilities ...string) pgspec.Spec {
		t.Helper()
		capable := *rc
		capable.AgentConfigCapabilities = capabilities
		cfg, err := p.MemberConfig(t.Context(), &capable, "demop1")
		if err != nil {
			t.Fatal(err)
		}
		var spec pgspec.Spec
		if err := json.Unmarshal(cfg.EngineSpec, &spec); err != nil {
			t.Fatal(err)
		}
		return spec
	}
	if got := render(agentapi.ConfigCapabilityPostgresEtcdMemberAuthority).EtcdMemberAuthority; got != want {
		t.Fatalf("capable agent got authority %q, want %q", got, want)
	}
	if got := render().EtcdMemberAuthority; got != "" {
		t.Fatal("legacy agent received an authority its strict decoder rejects")
	}
	stored, err := secret(t.Context(), rc, etcdAuthoritySecret)
	if err != nil || string(stored) != hex.EncodeToString(key.Seed()) {
		t.Fatalf("stored authority does not hold the signing seed: %v", err)
	}
	rendered := mustJSON(render(agentapi.ConfigCapabilityPostgresEtcdMemberAuthority))
	for _, encoded := range []string{string(stored), base64.StdEncoding.EncodeToString(key.Seed()), base64.StdEncoding.EncodeToString(key)} {
		if bytes.Contains(rendered, []byte(encoded)) {
			t.Fatal("member configuration must never carry the signing key")
		}
	}
}

// A recorded etcd ID naming another member's peer URL is never acted on.
func TestEtcdMembershipRefusesStaleRecordedID(t *testing.T) {
	p, rc, b := setup(t, "ha")
	s := converge(t, p, rc)
	m := s.find("demop2")
	m.EtcdID = "demop1-etcd"
	if err := removeEtcdMember(t.Context(), rc, s, m); !errors.Is(err, engine.ErrConflict) {
		t.Fatalf("stale recorded ID: %v", err)
	}
	if err := p.promoteLearner(t.Context(), rc, s, m); !errors.Is(err, engine.ErrConflict) {
		t.Fatalf("stale recorded ID on promote: %v", err)
	}
	if _, ok := b.etcd["demop1-etcd"]; !ok || len(b.etcd) != 3 {
		t.Fatalf("membership changed: %+v", b.etcd)
	}
}
