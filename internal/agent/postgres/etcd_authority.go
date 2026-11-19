// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package postgres

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/engine/postgres/pgspec"
)

// etcdChallengeTTL bounds the list-to-change window of one control-plane
// membership step, including its live quorum probes.
const etcdChallengeTTL = 2 * time.Minute

// etcdChallenges issues stateless, single-use challenges bound to this agent
// process. Issuing stores nothing, so callers holding only the member bearer
// cannot evict a control-plane challenge; only verified changes are recorded.
type etcdChallenges struct {
	once  sync.Once
	key   []byte
	mu    sync.Mutex
	used  map[string]time.Time
	clock func() time.Time
}

func (c *etcdChallenges) init() {
	c.once.Do(func() {
		c.key = make([]byte, 32)
		if _, err := rand.Read(c.key); err != nil {
			panic(err)
		}
		c.used = map[string]time.Time{}
		if c.clock == nil {
			c.clock = time.Now
		}
	})
}

func (c *etcdChallenges) mac(data []byte) []byte {
	h := hmac.New(sha256.New, c.key)
	h.Write(data)
	return h.Sum(nil)[:16]
}

func (c *etcdChallenges) issue() string {
	c.init()
	raw := make([]byte, 24, 40)
	binary.BigEndian.PutUint64(raw, uint64(c.clock().UnixNano()))
	if _, err := rand.Read(raw[8:]); err != nil {
		panic(err)
	}
	return base64.RawURLEncoding.EncodeToString(append(raw, c.mac(raw)...))
}

// redeem accepts a challenge issued by this process within the TTL, once.
func (c *etcdChallenges) redeem(challenge string) error {
	c.init()
	raw, err := base64.RawURLEncoding.DecodeString(challenge)
	if err != nil || len(raw) != 40 || !hmac.Equal(c.mac(raw[:24]), raw[24:]) {
		return errors.New("etcd membership challenge was not issued by this agent")
	}
	issued := time.Unix(0, int64(binary.BigEndian.Uint64(raw)))
	now := c.clock()
	if now.Before(issued) || now.Sub(issued) > etcdChallengeTTL {
		return errors.New("etcd membership challenge expired; list membership again")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for used, at := range c.used {
		if now.Sub(at) > etcdChallengeTTL {
			delete(c.used, used)
		}
	}
	if _, replayed := c.used[challenge]; replayed {
		return errors.New("etcd membership challenge was already used")
	}
	c.used[challenge] = issued
	return nil
}

// etcdMemberAction serves the etcd-member route. Listing stays available to
// the member bearer and returns a challenge for one authorized change. With a
// configured authority, a change must carry the control plane's signature over
// its complete intent and still match live membership and its exact target.
// Without one (an older control plane) the legacy protocol is retained.
func (e *Runner) etcdMemberAction(ctx context.Context, s pgspec.Spec, r pgspec.EtcdMemberRequest) (pgspec.EtcdMemberResponse, error) {
	if r.Op == "list" {
		if r.Name != "" || r.PeerURL != "" || r.MemberID != "" || r.Authorization != nil {
			return pgspec.EtcdMemberResponse{}, errors.New("etcd membership list accepts no target")
		}
		response, err := etcdMembers(ctx, s, r)
		if err != nil {
			return response, err
		}
		response.Challenge = e.etcdChallenges.issue()
		response.Membership = pgspec.EtcdMembershipDigest(response.Members)
		return response, nil
	}
	if s.EtcdMemberAuthority == "" {
		r.Authorization = nil
		return etcdMembers(ctx, s, r)
	}
	authority, err := pgspec.ParseEtcdMemberAuthority(s.EtcdMemberAuthority)
	if err != nil {
		return pgspec.EtcdMemberResponse{}, err
	}
	if err := pgspec.VerifyEtcdMemberRequest(authority, s.Scope, s.Member, r); err != nil {
		return pgspec.EtcdMemberResponse{}, err
	}
	if err := e.etcdChallenges.redeem(r.Authorization.Challenge); err != nil {
		return pgspec.EtcdMemberResponse{}, err
	}
	current, err := etcdMembers(ctx, s, pgspec.EtcdMemberRequest{Op: "list"})
	if err != nil {
		return current, err
	}
	if pgspec.EtcdMembershipDigest(current.Members) != r.Authorization.Membership {
		return pgspec.EtcdMemberResponse{}, errors.New("etcd membership changed since it was listed; list membership again")
	}
	if err := authorizedEtcdTarget(s, current.Members, r); err != nil {
		return pgspec.EtcdMemberResponse{}, err
	}
	r.Authorization = nil
	return etcdMembers(ctx, s, r)
}

// authorizedEtcdTarget accepts only a complete, self-consistent target: the
// named member at its own peer URL, absent for add-learner, and for promote
// or remove the single live member whose ID, peer URL and name all agree.
func authorizedEtcdTarget(s pgspec.Spec, members []pgspec.EtcdMember, r pgspec.EtcdMemberRequest) error {
	if !identifier.MatchString(r.Name) || r.PeerURL != pgspec.EtcdPeerURL(r.Name) {
		return errors.New("etcd membership target must name a member at its own peer URL")
	}
	var byURL []pgspec.EtcdMember
	for _, m := range members {
		if slices.Contains(m.PeerURL, r.PeerURL) || m.Name == r.Name {
			byURL = append(byURL, m)
		}
	}
	switch r.Op {
	case "add-learner":
		if r.MemberID != "" {
			return errors.New("add-learner accepts no member ID")
		}
		if len(byURL) != 0 {
			return errors.New("etcd learner target is already a member")
		}
		return nil
	case "promote", "remove":
		id, err := strconv.ParseUint(r.MemberID, 16, 64)
		if err != nil || id == 0 {
			return errors.New("invalid etcd member ID")
		}
		if len(byURL) != 1 {
			return errors.New("etcd membership target is not exactly one live member")
		}
		target := byURL[0]
		observed, err := strconv.ParseUint(target.ID, 16, 64)
		if err != nil || observed != id || !slices.Equal(target.PeerURL, []string{r.PeerURL}) || target.Name != "" && target.Name != r.Name {
			return errors.New("etcd member ID, name and peer URL do not identify the same member")
		}
		if r.Op == "promote" && !target.Learner {
			return errors.New("etcd promote target is not a learner")
		}
		if r.Op == "remove" && r.Name == s.Member {
			return errors.New("an agent never removes its own etcd member")
		}
		return nil
	}
	return errors.New("unsupported etcd membership action")
}
