// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package pgspec

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"strings"
)

// etcdMemberPurpose separates membership signatures from any other use of
// the authority key.
const etcdMemberPurpose = "karakoram/postgres/etcd-member/v1"

// EtcdPeerURL is the only peer URL the control plane assigns to a member.
func EtcdPeerURL(member string) string { return "https://" + member + ":2380" }

// EtcdMembershipDigest identifies a membership snapshot by member IDs, peer
// URLs and learner flags. Names are excluded: an added learner reports its
// name only once it starts.
func EtcdMembershipDigest(members []EtcdMember) string {
	entries := make([]string, 0, len(members))
	for _, m := range members {
		urls := slices.Clone(m.PeerURL)
		slices.Sort(urls)
		entries = append(entries, strings.ToLower(m.ID)+"|"+strconv.FormatBool(m.Learner)+"|"+strings.Join(urls, ","))
	}
	slices.Sort(entries)
	sum := sha256.Sum256([]byte(strings.Join(entries, "\n")))
	return hex.EncodeToString(sum[:])
}

// EncodeEtcdMemberAuthority renders the public key published to agents.
func EncodeEtcdMemberAuthority(key ed25519.PublicKey) string {
	return base64.StdEncoding.EncodeToString(key)
}

// ParseEtcdMemberAuthority decodes a published authority public key.
func ParseEtcdMemberAuthority(authority string) (ed25519.PublicKey, error) {
	key, err := base64.StdEncoding.DecodeString(authority)
	if err != nil || len(key) != ed25519.PublicKeySize {
		return nil, errors.New("invalid etcd membership authority")
	}
	return ed25519.PublicKey(key), nil
}

// etcdMemberIntent is the exact signed statement: which cluster incarnation
// (Patroni scope) and receiving member may perform which change on which
// target, against which listed membership and agent challenge.
func etcdMemberIntent(scope, receiver string, r EtcdMemberRequest) ([]byte, error) {
	if r.Authorization == nil {
		return nil, errors.New("etcd membership change requires control-plane authorization")
	}
	return json.Marshal(struct {
		Purpose    string `json:"purpose"`
		Scope      string `json:"scope"`
		Receiver   string `json:"receiver"`
		Op         string `json:"op"`
		Name       string `json:"name"`
		PeerURL    string `json:"peerUrl"`
		MemberID   string `json:"memberId"`
		Challenge  string `json:"challenge"`
		Membership string `json:"membership"`
	}{etcdMemberPurpose, scope, receiver, r.Op, r.Name, r.PeerURL, r.MemberID, r.Authorization.Challenge, r.Authorization.Membership})
}

// SignEtcdMemberRequest authorizes r for one use on receiver, which issued
// challenge with its listing of membership.
func SignEtcdMemberRequest(key ed25519.PrivateKey, scope, receiver, challenge, membership string, r *EtcdMemberRequest) error {
	r.Authorization = &EtcdMemberAuthorization{Challenge: challenge, Membership: membership}
	intent, err := etcdMemberIntent(scope, receiver, *r)
	if err != nil {
		return err
	}
	r.Authorization.Signature = base64.StdEncoding.EncodeToString(ed25519.Sign(key, intent))
	return nil
}

// VerifyEtcdMemberRequest checks only the signature over r's complete intent.
// The receiver separately validates the challenge, membership and target.
func VerifyEtcdMemberRequest(authority ed25519.PublicKey, scope, receiver string, r EtcdMemberRequest) error {
	intent, err := etcdMemberIntent(scope, receiver, r)
	if err != nil {
		return err
	}
	signature, err := base64.StdEncoding.DecodeString(r.Authorization.Signature)
	if err != nil || !ed25519.Verify(authority, intent, signature) {
		return errors.New("etcd membership change is not authorized by the control plane")
	}
	return nil
}
