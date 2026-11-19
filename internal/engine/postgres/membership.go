// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors
package postgres

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/KarakoramDev/Karakoram/internal/agentapi"
	"github.com/KarakoramDev/Karakoram/internal/engine"
	"github.com/KarakoramDev/Karakoram/internal/engine/postgres/pgspec"
	"github.com/KarakoramDev/Karakoram/internal/infra"
)

// etcdAuthoritySecret holds the hex Ed25519 seed authorizing etcd membership
// changes. Only its public key is published to members.
const etcdAuthoritySecret = "etcd/member-authority.key"

// etcdMemberAuthority loads the cluster's membership signing key, creating it
// when create is set.
func etcdMemberAuthority(ctx context.Context, rc *engine.Context, create bool) (ed25519.PrivateKey, error) {
	encoded, err := secret(ctx, rc, etcdAuthoritySecret)
	if missing(err) && create {
		_, key, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			return nil, err
		}
		if err := putSecret(ctx, rc, etcdAuthoritySecret, []byte(hex.EncodeToString(key.Seed()))); err != nil {
			return nil, err
		}
		return key, nil
	}
	if err != nil {
		return nil, err
	}
	seed, err := hex.DecodeString(string(encoded))
	if err != nil || len(seed) != ed25519.SeedSize {
		return nil, errors.New("invalid etcd membership authority key")
	}
	return ed25519.NewKeyFromSeed(seed), nil
}

// etcdSession is one voter's agent and the membership it listed. Changes go
// to the same agent, authorized against that listing.
type etcdSession struct {
	client *agentapi.Client
	member string
	listed pgspec.EtcdMemberResponse
}

// change sends one membership change naming its complete target. An agent
// that issued a challenge receives it signed by the membership authority;
// legacy agents issue none and receive the unchanged legacy request.
func (v *etcdSession) change(ctx context.Context, rc *engine.Context, s *state, r pgspec.EtcdMemberRequest, out any) error {
	if v.listed.Challenge != "" {
		key, err := etcdMemberAuthority(ctx, rc, true)
		if err != nil {
			return err
		}
		if err := pgspec.SignEtcdMemberRequest(key, rc.Cluster.Name+"-"+s.UID, v.member, v.listed.Challenge, v.listed.Membership, &r); err != nil {
			return err
		}
	}
	return v.client.Engine(ctx, "postgres", "etcd-member", r, out)
}

// etcdTarget resolves m's live etcd member by its own peer URL. A recorded ID
// naming another member's URL is stale and refused rather than guessed.
func etcdTarget(response pgspec.EtcdMemberResponse, m *member) (*pgspec.EtcdMember, error) {
	var byURL, byID *pgspec.EtcdMember
	for i, peer := range response.Members {
		if slices.Contains(peer.PeerURL, pgspec.EtcdPeerURL(m.Name)) {
			if byURL != nil {
				return nil, fmt.Errorf("%w: several etcd members use the peer URL of %s", engine.ErrConflict, m.Name)
			}
			byURL = &response.Members[i]
		}
		if m.EtcdID != "" && peer.ID == m.EtcdID {
			byID = &response.Members[i]
		}
	}
	if byID != nil && byID != byURL {
		return nil, fmt.Errorf("%w: recorded etcd ID of %s identifies a different member", engine.ErrConflict, m.Name)
	}
	return byURL, nil
}

// etcdVoter requires a successful membership RPC, not just a constructed agent
// client. A replacement's predecessor may be unreachable but still be joined.
func etcdVoter(ctx context.Context, rc *engine.Context, s *state, exclude string) (*etcdSession, pgspec.EtcdMemberResponse, error) {
	lastErr := engine.ErrUnavailable
	for _, m := range s.group(0).data() {
		if m.Name == exclude || m.Removing || m.EtcdLearner || m.Stage != "joined" || s.Replacement != nil && m.Name == s.Replacement.Old {
			continue
		}
		if err := ctx.Err(); err != nil {
			return nil, pgspec.EtcdMemberResponse{}, err
		}
		a, err := rc.Agents.Dial(ctx, rc.Cluster.Ref(), m.Name)
		if err != nil {
			lastErr = err
			continue
		}
		var response pgspec.EtcdMemberResponse
		if err := a.Engine(ctx, "postgres", "etcd-member", pgspec.EtcdMemberRequest{Op: "list"}, &response); err != nil {
			lastErr = err
			continue
		}
		return &etcdSession{client: a, member: m.Name, listed: response}, response, nil
	}
	return nil, pgspec.EtcdMemberResponse{}, lastErr
}
func (p *Core) addLearner(ctx context.Context, rc *engine.Context, s *state, m *member) error {
	if m.Group != 0 {
		return nil
	}
	a, response, err := etcdVoter(ctx, rc, s, m.Name)
	if err != nil {
		return err
	}
	peerURL := pgspec.EtcdPeerURL(m.Name)
	found := false
	for _, peer := range response.Members {
		for _, u := range peer.PeerURL {
			if u == peerURL {
				m.EtcdID = peer.ID
				found = true
			}
		}
	}
	if found {
		// The add-learner response was lost. A list carries no initial
		// cluster, and the persisted member set may still name a lost voter
		// that already left etcd, so rebuild it from authoritative membership.
		var initial []string
		for _, peer := range response.Members {
			name := peer.Name
			if name == "" && slices.Contains(peer.PeerURL, peerURL) {
				name = m.Name
			}
			if name == "" {
				return fmt.Errorf("%w: etcd member %s has not started; its initial cluster entry is unknown", engine.ErrUnavailable, peer.ID)
			}
			for _, u := range peer.PeerURL {
				initial = append(initial, name+"="+u)
			}
		}
		response.InitialCluster = strings.Join(initial, ",")
	} else {
		if err = a.change(ctx, rc, s, pgspec.EtcdMemberRequest{Op: "add-learner", Name: m.Name, PeerURL: peerURL}, &response); err != nil {
			return err
		}
		for _, peer := range response.Members {
			for _, u := range peer.PeerURL {
				if u == peerURL {
					m.EtcdID = peer.ID
				}
			}
		}
	}
	if m.EtcdID == "" {
		return engine.ErrUnavailable
	}
	m.EtcdLearner = true
	m.EtcdState = "existing"
	m.InitialCluster = response.InitialCluster
	s.ConfigVersion++
	return nil
}
func (p *Core) promoteLearner(ctx context.Context, rc *engine.Context, s *state, m *member) error {
	if m.Group != 0 {
		return nil
	}
	a, response, err := etcdVoter(ctx, rc, s, m.Name)
	if err != nil {
		return err
	}
	peer, err := etcdTarget(response, m)
	if err != nil {
		return err
	}
	if peer == nil {
		return engine.ErrUnavailable
	}
	// Recover the authoritative ID from a voter even if a learner's local
	// status could not report it before this checkpoint was persisted.
	m.EtcdID = peer.ID
	if peer.Learner {
		if err = a.change(ctx, rc, s, pgspec.EtcdMemberRequest{Op: "promote", Name: m.Name, PeerURL: pgspec.EtcdPeerURL(m.Name), MemberID: peer.ID}, nil); err != nil {
			return err
		}
	}
	m.EtcdLearner = false
	s.ConfigVersion++
	return nil
}

// removeEtcdMember observes membership first so a crash after the removal RPC
// does not turn its retry into an unrecoverable member-not-found response.
func removeEtcdMember(ctx context.Context, rc *engine.Context, s *state, m *member) error {
	if m.Group != 0 {
		return nil
	}
	a, response, err := etcdVoter(ctx, rc, s, m.Name)
	if err != nil {
		return err
	}
	peer, err := etcdTarget(response, m)
	if err != nil {
		return err
	}
	if peer != nil {
		if err := a.change(ctx, rc, s, pgspec.EtcdMemberRequest{Op: "remove", Name: m.Name, PeerURL: pgspec.EtcdPeerURL(m.Name), MemberID: peer.ID}, nil); err != nil {
			return err
		}
	}
	m.EtcdID = ""
	return nil
}

// lostEtcdPredecessor reports whether a replacement's learner admission must
// wait for its predecessor's removal. etcd's strict reconfiguration check
// refuses every member add while any voter is disconnected, so a predecessor
// with confirmed volume loss would otherwise block its own replacement.
func lostEtcdPredecessor(old, next *member) bool {
	return old != nil && next != nil && old.Group == 0 && next.EtcdState == "pending" &&
		old.RuntimeRecovery.VolumeLost && old.Retirement != "removed-etcd"
}

// evictLostPredecessor fences a predecessor whose volume is confirmed lost
// through the infrastructure fallback (stopped or absent runtime plus a
// surviving quorum-backed primary) and only then removes its etcd voter.
func evictLostPredecessor(ctx context.Context, rc *engine.Context, s *state, old *member) (bool, error) {
	if old.Retirement == "" {
		// Durable loss may stem from one earlier observation. Re-establish it
		// before the first fence step stops a runtime ahead of its successor.
		if err := reconfirmVolumeLoss(ctx, rc, old); err != nil {
			return false, err
		}
	}
	fenced, err := fenceRetirement(ctx, rc, s, old)
	if err != nil || !fenced {
		return false, err
	}
	if err := removeLostEtcdVoter(ctx, rc, s, old); err != nil {
		return false, err
	}
	old.Removing = true
	old.Retirement = "removed-etcd"
	return true, nil
}

// reconfirmVolumeLoss accepts only fresh, identity-bound loss evidence: the
// recorded volume incarnation confirmed absent or lost by the backend, or the
// member's own agent reporting its retained volume identity as lost.
func reconfirmVolumeLoss(ctx context.Context, rc *engine.Context, m *member) error {
	volume, err := rc.Backend.GetService(ctx, m.Volume)
	if err != nil {
		if engine.ConfirmedVolumeLoss(err, m.Volume, m.VolumeID) {
			return nil
		}
		return err
	}
	if volume == nil {
		if m.VolumeID == "" {
			return nil // Legacy record: the hostname read is the only identity.
		}
		absent, err := infra.ConfirmServiceAbsent(ctx, rc.Backend, m.Volume, m.VolumeID)
		if err != nil || absent {
			return err
		}
	} else if rc.Agents != nil {
		probeCtx, cancel := context.WithTimeout(ctx, engine.ObservationTimeout)
		defer cancel()
		if client, err := rc.Agents.Dial(probeCtx, rc.Cluster.Ref(), m.Name); err == nil {
			defer client.Close()
			status, err := client.Status(probeCtx)
			if err == nil && status.Volume != nil && status.Volume.Lost {
				identity := status.Volume.Identity
				if identity.Member == m.Name && identity.Volume == m.Volume && identity.VolumeID == m.VolumeID {
					return nil
				}
			}
		}
	}
	return fmt.Errorf("%w: loss of volume %s for member %s is not reconfirmed; refusing to fence it before its replacement joins", engine.ErrUnavailable, m.Volume, m.Name)
}

// removeLostEtcdVoter removes a fenced predecessor only while it no longer
// answers as a running member and the remaining voters, each verified by its
// own linearizable DCS probe, keep a quorum.
func removeLostEtcdVoter(ctx context.Context, rc *engine.Context, s *state, old *member) error {
	a, response, err := etcdVoter(ctx, rc, s, old.Name)
	if err != nil {
		return err
	}
	target, err := etcdTarget(response, old)
	if err != nil {
		return err
	}
	var remaining []pgspec.EtcdMember
	for i, peer := range response.Members {
		if &response.Members[i] != target && !peer.Learner {
			remaining = append(remaining, peer)
		}
	}
	if target == nil {
		old.EtcdID = ""
		return nil
	}
	// The infrastructure fence proved the runtime stopped or absent; an
	// identity-bound agent still reporting PostgreSQL or etcd contradicts it.
	if st, err := live(ctx, rc, old.Name); err == nil && (st.Running || st.EtcdHealthy || st.EtcdMemberID != "") {
		return fmt.Errorf("%w: lost member %s still reports a running PostgreSQL or etcd member; refusing to remove its etcd voter", engine.ErrUnavailable, old.Name)
	}
	if !target.Learner {
		healthy := 0
		for _, peer := range remaining {
			m := s.find(peer.Name)
			if m == nil || m.Name == old.Name || m.Group != 0 || m.Role != "data" {
				continue
			}
			st, err := live(ctx, rc, m.Name)
			if err == nil && st.EtcdHealthy && (st.EtcdMemberID == "" || st.EtcdMemberID == peer.ID) {
				healthy++
			}
		}
		if quorum := len(remaining)/2 + 1; len(remaining) == 0 || healthy < quorum {
			return fmt.Errorf("%w: removing lost etcd voter %s requires %d healthy remaining voters, verified %d of %d", engine.ErrUnavailable, old.Name, quorum, healthy, len(remaining))
		}
	}
	if err := a.change(ctx, rc, s, pgspec.EtcdMemberRequest{Op: "remove", Name: old.Name, PeerURL: pgspec.EtcdPeerURL(old.Name), MemberID: target.ID}, nil); err != nil {
		return err
	}
	old.EtcdID = ""
	return nil
}
